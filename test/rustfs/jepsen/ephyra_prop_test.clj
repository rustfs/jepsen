(ns rustfs.jepsen.ephyra-prop-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as tools-cli]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.ephyra-prop :as eprop]
            [rustfs.jepsen.ephyra-workloads :as ework]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net ConnectException InetSocketAddress SocketTimeoutException]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.time Instant]
           [java.util Base64]
           [software.amazon.awssdk.awscore.exception AwsErrorDetails]
           [software.amazon.awssdk.core.exception ApiCallTimeoutException SdkClientException]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(defn- with-mock-s3
  [handler-fn test-fn]
  (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        requests (atom [])]
    (.createContext server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (with-open [^HttpExchange exchange exchange]
                          (let [req-body (with-open [in (.getRequestBody exchange)]
                                           (.readAllBytes in))
                                req {:method (.getRequestMethod exchange)
                                     :path (.getPath (.getRequestURI exchange))
                                     :query (.getQuery (.getRequestURI exchange))
                                     :body req-body
                                     :headers (into {} (map (fn [[k v]] [(str/lower-case k) (vec v)])
                                                            (.getRequestHeaders exchange)))}
                                attempt (count (swap! requests conj req))]
                            (handler-fn exchange req attempt))))))
    (.start server)
    (try
      (with-open [client (s3/make-client {:endpoint (str "http://127.0.0.1:" (.getPort (.getAddress server)))
                                          :access-key "test-ak"
                                          :secret-key "test-sk"
                                          :timeout-ms 3000})]
        (test-fn client requests))
      (finally
        (.stop server 0)))))

(defn- md5-hex
  ^String [^bytes raw]
  (let [md (MessageDigest/getInstance "MD5")]
    (apply str (map #(format "%02x" (bit-and % 0xff)) (.digest md raw)))))

(defn- send-response!
  [^HttpExchange exchange status content-type ^bytes body & [extra-headers]]
  (let [hdrs (.getResponseHeaders exchange)]
    (when content-type
      (.set hdrs "Content-Type" content-type))
    (doseq [[k v] extra-headers]
      (.set hdrs (str k) (str v)))
    (let [head? (= "HEAD" (.getRequestMethod exchange))
          len (cond
                (= 204 status) -1
                head? -1
                (zero? (alength body)) -1
                :else (long (alength body)))]
      (.sendResponseHeaders exchange (int status) len)
      (when (and (not head?) (pos? len))
        (with-open [out (.getResponseBody exchange)]
          (.write out body))))))

;; ---------------------------------------------------------------------------
;; 1. SSE-C Header Derivation & Wire Verification (s3.clj)
;; ---------------------------------------------------------------------------

(deftest ssec-header-derivation-and-wire-test
  (testing "ssec-params computes exact AES256 base64 key and base64 MD5"
    (let [raw-key (s3/deterministic-ssec-key 42)
          params (s3/ssec-params raw-key)
          enc (Base64/getEncoder)
          expected-b64 (.encodeToString enc raw-key)
          expected-md5 (.encodeToString enc (.digest (MessageDigest/getInstance "MD5") raw-key))]
      (is (= 32 (alength raw-key)))
      (is (= "AES256" (:algorithm params)))
      (is (= expected-b64 (:key-b64 params)))
      (is (= expected-md5 (:key-md5 params)))
      ;; String base64 key round-trips identically
      (is (= params (s3/ssec-params expected-b64)))))

  (testing "put-object!, get-object! (range), create-multipart-upload!, upload-part!, complete-multipart-upload! send SSE-C and checksum headers"
    (let [key-bytes (s3/deterministic-ssec-key 7)
          expected-ssec (s3/ssec-params key-bytes)
          payload (.getBytes "ephyra-ssec-payload-0123456789" StandardCharsets/UTF_8)]
      (with-mock-s3
        (fn [exchange {:keys [method query headers]} _]
          (cond
            (and (= "PUT" method) (str/includes? (str query) "partNumber=1"))
            (send-response! exchange 200 "application/xml" (byte-array 0)
                            {"ETag" "\"part1-etag\""
                             "x-amz-checksum-crc32" (first (get headers "x-amz-checksum-crc32"))})

            (= "PUT" method)
            (send-response! exchange 200 "application/xml" (byte-array 0)
                            {"ETag" "\"put-etag\""
                             "x-amz-version-id" "v-ssec-1"
                             "x-amz-server-side-encryption-customer-algorithm" "AES256"
                             "x-amz-server-side-encryption-customer-key-MD5" (:key-md5 expected-ssec)})

            (= "GET" method)
            (let [slice (java.util.Arrays/copyOfRange payload 7 15)]
              (send-response! exchange 206 "application/octet-stream" slice
                              {"ETag" "\"put-etag\""
                               "Content-Range" "bytes 7-14/30"
                               "x-amz-server-side-encryption-customer-algorithm" "AES256"
                               "x-amz-server-side-encryption-customer-key-MD5" (:key-md5 expected-ssec)}))

            (and (= "POST" method) (str/includes? (str query) "uploads"))
            (send-response! exchange 200 "application/xml"
                            (.getBytes "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>uid-1</UploadId></InitiateMultipartUploadResult>"
                                       StandardCharsets/UTF_8))

            (and (= "POST" method) (str/includes? (str query) "uploadId=uid-1"))
            (if (contains? headers "x-amz-server-side-encryption-customer-algorithm")
              (send-response! exchange 200 "application/xml"
                              (.getBytes "<CompleteMultipartUploadResult><ETag>\"mpu-etag\"</ETag></CompleteMultipartUploadResult>"
                                         StandardCharsets/UTF_8)
                              {"x-amz-version-id" "v-mpu-1"})
              (send-response! exchange 400 "application/xml"
                              (.getBytes "<Error><Code>InvalidRequest</Code><Message>SSE-C multipart uploads with additional checksums require the customer key for completion.</Message></Error>"
                                         StandardCharsets/UTF_8)))

            :else
            (send-response! exchange 404 "application/xml"
                            (.getBytes "<Error><Code>NoSuchKey</Code></Error>" StandardCharsets/UTF_8))))
        (fn [client requests]
          (let [put-res (s3/put-object! client "b" "k" payload :ssec-key key-bytes)
                get-res (s3/get-object! client "b" "k" :range [7 14] :ssec-key key-bytes)
                uid (s3/create-multipart-upload! client "b" "mpu-k" :ssec-key key-bytes :checksum-algorithm "CRC32")
                part (s3/upload-part! client "b" "mpu-k" uid 1 payload :ssec-key key-bytes :checksum-crc32 :auto)
                keyless-err (try
                              (s3/complete-multipart-upload! client "b" "mpu-k" uid [part]
                                                             :checksum-crc32 (:checksum-crc32 part))
                              nil
                              (catch S3Exception e (s3/classify-exception e)))
                ok-complete (s3/complete-multipart-upload! client "b" "mpu-k" uid [part] :ssec-key key-bytes)]
            (is (= "v-ssec-1" (:version-id put-res)))
            (is (= "AES256" (:ssec-algorithm put-res)))
            (is (= 206 (:status get-res)))
            (is (= "bytes 7-14/30" (:content-range get-res)))
            (is (= "ssec-pay" (:body get-res)))
            (is (= "uid-1" uid))
            (is (= (s3/crc32-base64 payload) (:checksum-crc32 part)))
            (is (= 400 (:status keyless-err)))
            (is (= "InvalidRequest" (:code keyless-err)))
            (is (= "mpu-etag" (:etag ok-complete)))
            (is (= 6 (count @requests)))
            (doseq [idx [0 1 2 3 5]]
              (let [hdrs (:headers (nth @requests idx))]
                (is (= ["AES256"] (get hdrs "x-amz-server-side-encryption-customer-algorithm")))
                (is (= [(:key-b64 expected-ssec)] (get hdrs "x-amz-server-side-encryption-customer-key")))
                (is (= [(:key-md5 expected-ssec)] (get hdrs "x-amz-server-side-encryption-customer-key-md5")))))
            (is (= ["bytes=7-14"] (get-in (nth @requests 1) [:headers "range"])))))))))

(deftest list-objects-delimiter-and-start-after-wire-test
  (testing "list-objects! returns a single truncated page when :max-keys is passed without :paginate? true"
    (with-mock-s3
      (fn [exchange {:keys [query]} attempt]
        (cond
          (= 1 attempt)
          (send-response! exchange 200 "application/xml"
                          (.getBytes (str "<ListBucketResult><IsTruncated>true</IsTruncated>"
                                          "<NextContinuationToken>tok-2</NextContinuationToken>"
                                          "<Contents><Key>dir2/a/leaf</Key><Size>12</Size></Contents>"
                                          "<CommonPrefixes><Prefix>dir2/a/b/</Prefix></CommonPrefixes>"
                                          "</ListBucketResult>")
                                     StandardCharsets/UTF_8))

          :else
          (send-response! exchange 500 "application/xml"
                          (.getBytes "<Error><Code>UnexpectedSecondPage</Code></Error>"
                                     StandardCharsets/UTF_8))))
      (fn [client requests]
        (let [res (s3/list-objects! client "bkt"
                                    :prefix "dir2/a/"
                                    :delimiter "/"
                                    :start-after "dir2/a/a"
                                    :max-keys 2)]
          (is (= ["dir2/a/leaf"] (:keys res)))
          (is (= ["dir2/a/b/"] (:common-prefixes res)))
          (is (true? (:truncated? res)))
          (is (= "tok-2" (:next-continuation-token res)))
          (is (= 1 (:pages res)))
          (is (= 1 (count @requests)))
          (is (str/includes? (:query (first @requests)) "delimiter=/"))
          (is (str/includes? (:query (first @requests)) "start-after=dir2/a/a"))
          (is (str/includes? (:query (first @requests)) "max-keys=2"))))))

  (testing "list-objects! with :max-keys alone also returns single page map with :truncated? and token"
    (with-mock-s3
      (fn [exchange _ _]
        (send-response! exchange 200 "application/xml"
                        (.getBytes (str "<ListBucketResult><IsTruncated>true</IsTruncated>"
                                        "<NextContinuationToken>tok-single</NextContinuationToken>"
                                        "<Contents><Key>k1</Key><Size>4</Size></Contents>"
                                        "</ListBucketResult>")
                                   StandardCharsets/UTF_8)))
      (fn [client requests]
        (let [res (s3/list-objects! client "bkt" :max-keys 1)]
          (is (map? res))
          (is (= ["k1"] (:keys res)))
          (is (true? (:truncated? res)))
          (is (= "tok-single" (:next-continuation-token res)))
          (is (= 1 (:pages res)))
          (is (= 1 (count @requests)))))))

  (testing "list-objects! with explicit :paginate? true paginates all pages even when :max-keys is set"
    (with-mock-s3
      (fn [exchange {:keys [query]} attempt]
        (cond
          (= 1 attempt)
          (send-response! exchange 200 "application/xml"
                          (.getBytes (str "<ListBucketResult><IsTruncated>true</IsTruncated>"
                                          "<NextContinuationToken>tok-2</NextContinuationToken>"
                                          "<Contents><Key>dir2/a/leaf</Key><Size>12</Size></Contents>"
                                          "<CommonPrefixes><Prefix>dir2/a/b/</Prefix></CommonPrefixes>"
                                          "</ListBucketResult>")
                                     StandardCharsets/UTF_8))

          (= 2 attempt)
          (send-response! exchange 200 "application/xml"
                          (.getBytes (str "<ListBucketResult><IsTruncated>false</IsTruncated>"
                                          "<CommonPrefixes><Prefix>dir2/a/z/</Prefix></CommonPrefixes>"
                                          "</ListBucketResult>")
                                     StandardCharsets/UTF_8))))
      (fn [client requests]
        (let [res (s3/list-objects! client "bkt"
                                    :prefix "dir2/a/"
                                    :delimiter "/"
                                    :start-after "dir2/a/a"
                                    :max-keys 2
                                    :paginate? true)]
          (is (= ["dir2/a/leaf"] (:keys res)))
          (is (= ["dir2/a/b/" "dir2/a/z/"] (:common-prefixes res)))
          (is (false? (:truncated? res)))
          (is (= 2 (:pages res)))
          (is (= 2 (count @requests)))
          (is (not (str/includes? (:query (second @requests)) "start-after="))))
        (reset! requests [])
        (let [objs (s3/list-objects! client "bkt" :max-keys 2 :paginate? true)]
          (is (vector? objs))
          (is (= ["dir2/a/leaf"] (mapv :key objs))))))))

;; ---------------------------------------------------------------------------
;; 2. Seed Determinism, Oracle Semantics & ddmin Shrinker (ephyra_prop.clj)
;; ---------------------------------------------------------------------------

(deftest deterministic-generator-and-replay-test
  (let [ops-a (eprop/generate-ops 20261208 :iteration 0 :length 24)
        ops-b (eprop/generate-ops 20261208 :iteration 0 :length 24)
        ops-c (eprop/generate-ops 20261208 :iteration 1 :length 24)]
    (is (= 24 (count ops-a)))
    (is (= ops-a ops-b))
    (is (not= ops-a ops-c))
    (is (= {:mode :seed :seed 4728111709203348496 :iteration 0}
           (eprop/parse-replay-spec "4728111709203348496:0")))
    (is (= {:mode :seed :seed 202612083 :iteration 56}
           (eprop/parse-replay-spec "202612083:56")))
    (is (= {:mode :ops :ops [{:op :put :key "k" :size 0}]}
           (eprop/parse-replay-spec "[{:op :put :key \"k\" :size 0}]")))))

(deftest s3-state-machine-oracle-test
  (testing "version stacks, DeleteMarkers, and hard-delete non-resurrection"
    (let [m0 (eprop/initial-model :versioned? true)
          [m1 p1] (eprop/step-model m0 {:op :put :key "k1" :payload-seed 1 :size 64})
          [m2 p2] (eprop/step-model m1 {:op :put :key "k1" :payload-seed 2 :size 64})
          [m3 dm] (eprop/step-model m2 {:op :delete :key "k1"})
          [_ g-latest] (eprop/step-model m3 {:op :get :key "k1"})
          [_ g-old] (eprop/step-model m3 {:op :get :key "k1" :version-id (:version-id p1)})
          [m4 _] (eprop/step-model m3 {:op :delete :key "k1" :version-id (:version-id dm)})
          [_ g-after-dm-del] (eprop/step-model m4 {:op :get :key "k1"})
          [m5 _] (eprop/step-model m4 {:op :delete :key "k1" :version-id (:version-id p1)})
          [_ g-purged] (eprop/step-model m5 {:op :get :key "k1" :version-id (:version-id p1)})]
      (is (= 404 (:status g-latest)))
      (is (= 200 (:status g-old)))
      (is (= (:sha256 p1) (:sha256 g-old)))
      (is (= 200 (:status g-after-dm-del)))
      (is (= (:sha256 p2) (:sha256 g-after-dm-del)))
      (is (= 404 (:status g-purged)))))

  (testing "0-byte suffix range returns 416 InvalidRange"
    (let [m0 (eprop/initial-model :versioned? false)
          [m1 _] (eprop/step-model m0 {:op :put :key "empty" :size 0})
          [_ r416] (eprop/step-model m1 {:op :get-range :key "empty" :suffix-bytes 16})]
      (is (= {:status 416 :code "InvalidRange"} r416))))

  (testing "SSE-C key validation, keyless SSE-C+checksum 400 gate, and cross-part MPU range slices"
    (let [m0 (eprop/initial-model :versioned? true)
          parts [{:part-number 1 :payload-seed 10 :size 100}
                 {:part-number 2 :payload-seed 20 :size 60}]
          [m1 rejected] (eprop/step-model m0 {:op :mpu-complete :key "mpu-bad" :parts parts
                                              :ssec-key-id :k1 :checksum-algorithm "CRC32"
                                              :complete-with-ssec? false})
          [m2 ok-mpu] (eprop/step-model m1 {:op :mpu-complete :key "mpu-ok" :parts parts
                                            :reverse-order? true :ssec-key-id :k1
                                            :checksum-algorithm "CRC32" :complete-with-ssec? true})
          [_ missing-k] (eprop/step-model m2 {:op :get :key "mpu-ok"})
          [_ wrong-k] (eprop/step-model m2 {:op :get :key "mpu-ok" :ssec-key-id :wrong-key})
          [_ seam-ok] (eprop/step-model m2 {:op :get-range :key "mpu-ok"
                                            :range-spec [90 109] :ssec-key-id :k1})
          expected-seam (java.util.Arrays/copyOfRange (eprop/mpu-assembled-bytes parts) 90 110)]
      (is (= {:status 400 :code "InvalidRequest"} rejected))
      (is (nil? (get-in m1 [:objects "mpu-bad"])))
      (is (= 200 (:status ok-mpu)))
      (is (= 160 (:size ok-mpu)))
      (is (= {:status 400 :code "InvalidRequest"} missing-k))
      (is (= #{400 403} (:accepted-statuses wrong-k)))
      (is (= #{"InvalidRequest" "AccessDenied"} (:accepted-codes wrong-k)))
      (is (true? (:ok? (eprop/observed-matches? {:op :get :key "mpu-ok" :ssec-key-id :wrong-key}
                                                wrong-k {:status 400 :code "InvalidRequest"}))))
      (is (true? (:ok? (eprop/observed-matches? {:op :get :key "mpu-ok" :ssec-key-id :wrong-key}
                                                wrong-k {:status 403 :code "AccessDenied"}))))
      (is (false? (:ok? (eprop/observed-matches? {:op :get :key "mpu-ok" :ssec-key-id :wrong-key}
                                                 wrong-k {:status 200 :sha256 "bad"}))))
      (is (false? (:ok? (eprop/observed-matches? {:op :get :key "mpu-ok" :ssec-key-id :wrong-key}
                                                 wrong-k {:status 400 :code "NoSuchKey"}))))
      (is (= 206 (:status seam-ok)))
      (is (= "bytes 90-109/160" (:content-range seam-ok)))
      (is (= (s3/sha256-hex expected-seam) (:sha256 seam-ok)))))

  (testing "verify-trace accepts HTTP 400 InvalidRequest and 403 AccessDenied on mismatched SSE-C key"
    (let [m0 (eprop/initial-model :versioned? true)
          base-put {:op {:op :put :key "ssec-k" :payload-seed 3 :size 64 :ssec-key-id :k1}
                    :observed {:status 200 :version-id "v-1"}}
          trace-400 [base-put
                     {:op {:op :get :key "ssec-k" :ssec-key-id :wrong-key}
                      :observed {:status 400 :code "InvalidRequest"}}
                     {:op {:op :get-range :key "ssec-k" :range-spec [0 15] :ssec-key-id :k2}
                      :observed {:status 400 :code "InvalidRequest"}}]
          trace-403 [base-put
                     {:op {:op :get :key "ssec-k" :ssec-key-id :wrong-key}
                      :observed {:status 403 :code "AccessDenied"}}]
          trace-bad-code [base-put
                          {:op {:op :get :key "ssec-k" :ssec-key-id :wrong-key}
                           :observed {:status 400 :code "NoSuchKey"}}]]
      (is (true? (:valid? (eprop/verify-trace m0 trace-400))))
      (is (true? (:valid? (eprop/verify-trace m0 trace-403))))
      (is (false? (:valid? (eprop/verify-trace m0 trace-bad-code))))
      (is (= :error-code-mismatch (:reason (first (:failures (eprop/verify-trace m0 trace-bad-code))))))))

  (testing "versioned :batch-delete pushes 2 DeleteMarkers for 2 duplicate unversioned entries in :list-versions"
    (let [m0 (eprop/initial-model :versioned? true)
          trace-ok [{:op {:op :put :key "k1" :body "v1"}
                     :observed {:status 200 :version-id "v-1"}}
                    {:op {:op :batch-delete :entries [{:key "k1"} {:key "k1"}]}
                     :observed {:status 200 :errors []}}
                    {:op {:op :list-versions :prefix "k1"}
                     :observed {:status 200
                                :versions [{:key "k1" :version-id "v-1" :latest? false}]
                                :delete-markers [{:key "k1" :version-id "dm-a" :latest? false}
                                                 {:key "k1" :version-id "dm-b" :latest? true}]}}]
          res-ok (eprop/verify-trace m0 trace-ok)
          [m-after _] (eprop/step-model
                       (first (eprop/step-model m0 {:op :put :key "k1" :body "v1"} {:version-id "v-1"}))
                       {:op :batch-delete :entries [{:key "k1"} {:key "k1"}]})
          listed (eprop/expected-list-versions m-after {:prefix "k1"})
          [m-vid-del _] (eprop/step-model
                         (first (eprop/step-model m0 {:op :put :key "k2" :body "v2"} {:version-id "v-2"}))
                         {:op :batch-delete :entries [{:key "k2" :version-id "v-2"}
                                                      {:key "k2" :version-id "v-2"}]})
          listed-vid (eprop/expected-list-versions m-vid-del {:prefix "k2"})]
      (is (true? (:valid? res-ok)))
      (is (= 2 (count (:delete-markers listed))))
      (is (= [false true] (mapv :latest? (:delete-markers listed))))
      (is (empty? (:versions listed-vid)))
      (is (empty? (:delete-markers listed-vid)))))

  (testing "ListObjectsV2 folds CommonPrefixes BEFORE filtering by StartAfter (Round 5 Section 3.2)"
    (let [m0 (eprop/initial-model :versioned? false)
          m1 (reduce (fn [m k] (first (eprop/step-model m {:op :put :key k :body k})))
                     m0
                     ["dir2/a/leaf" "dir2/a/b/c/deep2" "dir2/a/z/item" "dir2/b/item"])
          res-deep (eprop/expected-list-v2 m1 {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/b/c/deep"})
          res-a (eprop/expected-list-v2 m1 {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/a"})
          res-all (eprop/expected-list-v2 m1 {:prefix "dir2/a/" :delimiter "/"})]
      ;; "dir2/a/b/" < "dir2/a/b/c/deep", so "dir2/a/b/" is skipped; "dir2/a/leaf" and "dir2/a/z/" remain!
      (is (= ["dir2/a/leaf"] (:keys res-deep)))
      (is (= ["dir2/a/z/"] (:common-prefixes res-deep)))
      (is (= ["dir2/a/leaf"] (:keys res-a)))
      (is (= ["dir2/a/b/" "dir2/a/z/"] (:common-prefixes res-a)))
      (is (= ["dir2/a/b/" "dir2/a/z/"] (:common-prefixes res-all)))))

  (testing "verify-trace detects model divergence and passes matching traces"
    (let [m0 (eprop/initial-model :versioned? false)
          trace-ok [{:op {:op :put :key "k1" :payload-seed 5 :size 0}
                     :observed {:status 200 :version-id "null"}}
                    {:op {:op :get-range :key "k1" :suffix-bytes 8}
                     :observed {:status 416 :code "InvalidRange"}}
                    {:op {:op :batch-delete :entries [{:key "k1"} {:key "k1"} {:key "absent"}]}
                     :observed {:status 200 :errors []}}]
          trace-bug (assoc-in trace-ok [1 :observed] {:status 200 :length 0})
          v-ok (eprop/verify-trace m0 trace-ok)
          v-bug (eprop/verify-trace m0 trace-bug)]
      (is (true? (:valid? v-ok)))
      (is (false? (:valid? v-bug)))
      (is (= :status-mismatch (:reason (first (:failures v-bug))))))))

(deftest ddmin-shrinker-minimality-test
  (testing "ddmin shrinks noisy 24-op trace with a 2-op zero-byte suffix range bug to exact 2 ops"
    (let [noise (vec (remove #(= :get-range (:op %)) (eprop/generate-ops 99 :length 40)))
          noise (subvec noise 0 22)
          trigger [{:op :put :key "zero-target" :size 0}
                   {:op :get-range :key "zero-target" :suffix-bytes 10}]
          full-ops (vec (concat (subvec noise 0 10)
                                [(first trigger)]
                                (subvec noise 10 18)
                                [(second trigger)]
                                (subvec noise 18)))
          bug-pred (fn [cand]
                     ;; Simulate buggy server returning 200 instead of 416 on 0-byte suffix range.
                     (loop [present #{} [op & more] cand]
                       (when op
                         (case (:op op)
                           :put (recur (if (zero? (long (:size op 0)))
                                         (conj present (:key op))
                                         (disj present (:key op)))
                                       more)
                           (:delete :batch-delete) (recur (disj present (:key op)) more)
                           :get-range (if (and (:suffix-bytes op) (contains? present (:key op)))
                                        true
                                        (recur present more))
                           (recur present more)))))
          res (eprop/shrink-ops-with-stats full-ops bug-pred)]
      (is (= 24 (:initial-count res)))
      (is (= 2 (:final-count res)))
      (is (= trigger (:minimal-ops res)))
      (is (> (:reduction-ratio res) 0.9))))

  (testing "ddmin shrinks duplicate batch-delete BUG-NEW-1 trace to single offending op"
    (let [noise (eprop/generate-ops 7 :length 19)
          dup-op {:op :batch-delete :entries [{:key "k1"} {:key "k2"} {:key "k1"}]}
          full-ops (vec (concat (subvec noise 0 8) [dup-op] (subvec noise 8)))
          has-dup-batch? (fn [cand]
                           (boolean
                            (some (fn [op]
                                    (and (= :batch-delete (:op op))
                                         (let [ks (map :key (:entries op))]
                                           (not= (count ks) (count (distinct ks))))))
                                  cand)))
          shrunk (eprop/shrink-ops full-ops has-dup-batch?)]
      (is (= [dup-op] shrunk)))))

;; ---------------------------------------------------------------------------
;; 3. Ephyra Workloads, CLI Options & Checkers (ephyra_workloads.clj / core.clj)
;; ---------------------------------------------------------------------------

(deftest ephyra-cli-and-128node-workload-construction-test
  (testing "--ephyra-seed and --ephyra-replay CLI options parse cleanly"
    (let [{:keys [options errors]} (tools-cli/parse-opts
                                    ["--topology" "128x4"
                                     "-w" "ephyra-ssec-mpu-versions"
                                     "--ephyra-seed" "12345"
                                     "--ephyra-replay" "12345:7"
                                     "--host-template" "n%03d"]
                                    core/cli-opts)]
      (is (nil? errors))
      (is (= :128x4 (:topology options)))
      (is (= 12345 (:ephyra-seed options)))
      (is (= "12345:7" (:ephyra-replay options)))))

  (testing "all 3 Ephyra workloads instantiate cleanly across :32x2, :64x2, :128x2, and :128x4"
    (doseq [[topo expected-n] [[:32x2 32] [:64x2 64] [:128x2 128] [:128x4 128]]
            w [:ephyra-ssec-mpu-versions
               :ephyra-batch-delete-folded-list
               :ephyra-obs-restart-gate]]
      (let [t (core/rustfs-test {:topology topo
                                 :workload w
                                 :nodes topo/default-jepsen-nodes
                                 :host-template "n%03d"
                                 :pools 1
                                 :rate 10
                                 :time-limit 10
                                 :faults #{:kill}
                                 :bucket "ephyra-bkt"
                                 :s3-port 9000
                                 :access-key "rustfsadmin"
                                 :secret-key "rustfsadmin"
                                 :ephyra-seed 20261208})]
        (is (= (str "rustfs-" (name topo) "-" (name w)) (:name t)))
        (is (= expected-n (count (:nodes t))))
        (is (= "n001" (first (:nodes t))))
        (is (some? (:client t)))
        (is (some? (:checker t)))
        (is (some? (:generator t))))))

  (testing "--suite ephyra includes all 3 Ephyra workloads"
    (is (= [:ephyra-batch-delete-folded-list
            :ephyra-obs-restart-gate
            :ephyra-ssec-mpu-versions]
           (core/suite-workloads :ephyra)))
    (is (every? #(contains? workloads/workloads %) (core/suite-workloads :ephyra)))))

(deftest ephyra-checkers-and-obs-auditors-test
  (testing "ssec-mpu-versions-checker positive, negative, and anti-vacuous"
    (let [chk (ework/ssec-mpu-versions-checker)]
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :invoke :process 0 :f :ssec-put}
                                                              {:type :ok :process 0 :f :ssec-put}]) {}))))
      (is (true? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :ssec-put}
                                                             {:type :ok :process 0 :f :ssec-range-get}
                                                             {:type :ok :process 0 :f :final-verify}]) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :ssec-put}
                                                              {:type :ok :process 0 :f :ssec-range-get}
                                                              {:type :fail :process 0 :f :final-verify :error :lost-marker}]) {}))))))

  (testing "batch-delete-folded-list-checker positive, BUG-NEW-1 deadlock rejection, and anti-vacuous"
    (let [chk (ework/batch-delete-folded-list-checker)]
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :folded-list}]) {}))))
      (is (true? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :duplicate-batch-delete :value {:duration-ms 45}}
                                                             {:type :ok :process 0 :f :folded-list}
                                                             {:type :ok :process 0 :f :final-verify}]) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :fail :process 0 :f :duplicate-batch-delete :error {:reason :batch-lock-deadlock-timeout :duration-ms 10002}}
                                                              {:type :ok :process 0 :f :folded-list}
                                                              {:type :ok :process 0 :f :final-verify}]) {}))))))

  (testing "BUG-NEW-2 log scanner and BUG-NEW-3 sub-second histogram bucket auditor"
    (let [bad-log (str "INFO startup ok\n"
                       "ERROR Failed to persist compression total to backend: Lock error: Lock acquisition timeout for resource '.rustfs.sys/buckets/.compression.json@latest' after 8s\n"
                       "ERROR Failed to persist compression total to backend: Namespace lock quorum unavailable for write lock on .rustfs.sys/buckets/.compression.json\n")
          clean-log "INFO startup ok\nINFO shutdown clean\n"
          good-prom (str "# TYPE rustfs_io_disk_permit_wait_duration_seconds histogram\n"
                         "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"0.0001\"} 100\n"
                         "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"0.005\"} 150\n"
                         "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"+Inf\"} 150\n")
          bad-prom (str "# TYPE rustfs_io_disk_permit_wait_duration_seconds histogram\n"
                        "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"5\"} 150\n"
                        "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"10\"} 150\n"
                        "rustfs_io_disk_permit_wait_duration_seconds_bucket{le=\"+Inf\"} 150\n")]
      (let [bad-scan (ework/scan-compression-lock-errors bad-log)
            clean-scan (ework/scan-compression-lock-errors clean-log)
            good-hist (ework/audit-seconds-histograms good-prom)
            bad-hist (ework/audit-seconds-histograms bad-prom)]
        (is (= 2 (:total-errors bad-scan)))
        (is (= 1 (:lock-timeout-count bad-scan)))
        (is (= 1 (:quorum-unavailable-count bad-scan)))
        (is (zero? (:total-errors clean-scan)))
        (is (true? (:ok? good-hist)))
        (is (= 1 (:histogram-count good-hist)))
        (is (false? (:ok? bad-hist)))
        (is (= "rustfs_io_disk_permit_wait_duration_seconds"
               (:metric (first (:missing-subsecond-buckets bad-hist))))))))

  (testing "obs-restart-gate-checker positive, negative, and anti-vacuous"
    (let [chk (ework/obs-restart-gate-checker)]
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :obs-put}]) {}))))
      (is (true? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :obs-put}
                                                             {:type :ok :process 0 :f :obs-restart-audit}]) {}))))
      (is (false? (:valid? (checker/check chk {} (mk-history [{:type :ok :process 0 :f :obs-put}
                                                              {:type :fail :process 0 :f :obs-restart-audit :error :missing-subsecond-buckets}]) {}))))))

  (testing "ObsRestartGateClient :obs-restart-audit fails closed on BUG-NEW-2 or BUG-NEW-3"
    (let [state (atom {:objects {"obs-k-0" (s3/sha256-hex "hello")}})
          c (ework/->ObsRestartGateClient nil nil "http://n001:9000" "jepsen" state)]
      (with-redefs [s3/get-object! (fn [_ _ _] {:sha256 (s3/sha256-hex "hello")})
                    ework/inspect-compression-logs! (fn [_] {:logs-inspected? true :total-errors 0})
                    admin/scrape-prometheus-metrics
                    (fn [_] {:ok? true
                              :body (str "rustfs_commit_lock_wait_seconds_bucket{le=\"0.0005\"} 5\n"
                                         "rustfs_commit_lock_wait_seconds_bucket{le=\"+Inf\"} 5\n")})]
        (let [res (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit})]
          (is (= :ok (:type res)))))
      (with-redefs [s3/get-object! (fn [_ _ _] {:sha256 (s3/sha256-hex "hello")})
                    ework/inspect-compression-logs! (fn [_] {:logs-inspected? true :total-errors 3 :lock-timeout-count 3})
                    admin/scrape-prometheus-metrics
                    (fn [_] {:ok? true
                              :body "rustfs_commit_lock_wait_seconds_bucket{le=\"0.0005\"} 5\n"})]
        (let [res (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit})]
          (is (= :fail (:type res))))))))

(defn- s3-err
  [status code msg]
  (-> (S3Exception/builder)
      (.statusCode (int status))
      (.message msg)
      (.awsErrorDetails (-> (AwsErrorDetails/builder)
                            (.errorCode code)
                            (.errorMessage msg)
                            (.build)))
      (.build)))

(deftest observed-matches-verifies-truncated-flag-test
  (let [m0 (eprop/initial-model :versioned? false)
        trace-base [{:op {:op :put :key "dir2/a/1" :body "a"}
                     :observed {:status 200 :version-id "null"}}
                    {:op {:op :put :key "dir2/a/2" :body "b"}
                     :observed {:status 200 :version-id "null"}}
                    {:op {:op :list-v2 :prefix "dir2/a/" :delimiter "/" :max-keys 1}
                     :observed {:status 200 :keys ["dir2/a/1"] :common-prefixes [] :truncated? true}}]
        v-ok (eprop/verify-trace m0 trace-base)
        v-wrong-trunc (eprop/verify-trace m0 (assoc-in trace-base [2 :observed :truncated?] false))
        v-missing-trunc (eprop/verify-trace m0 (update-in trace-base [2 :observed] dissoc :truncated?))]
    (is (true? (:valid? v-ok)))
    (is (false? (:valid? v-wrong-trunc)))
    (is (= :list-v2-mismatch (:reason (first (:failures v-wrong-trunc)))))
    (is (false? (:valid? v-missing-trunc)))
    (is (= :list-v2-mismatch (:reason (first (:failures v-missing-trunc)))))))

(deftest batch-delete-put-clears-deleted-keys-and-catches-info-timeouts-test
  (testing ":put-batch-key clears :deleted-batch-keys so re-created keys never trigger false :ghost-deleted-keys"
    (let [state (atom {:live-batch-keys {} :deleted-batch-keys #{} :in-flight-puts {} :last-put-seq {} :op-seq 0})
          c (ework/->BatchDeleteFoldedListClient nil "bkt" 8000 state)
          live-keys (atom #{})]
      (with-redefs [s3/put-object! (fn [_ _ k _]
                                     (swap! live-keys conj k)
                                     {:etag (str "etag-" k)})
                    s3/delete-objects! (fn [_ _ entries & _]
                                         (doseq [{:keys [key]} entries]
                                           (swap! live-keys disj key))
                                         {:deleted (mapv #(hash-map :key (:key %)) entries)
                                          :errors []})
                    s3/list-objects! (fn [_ _ & {:keys [prefix delimiter start-after max-keys]}]
                                       (if (= "batch/" prefix)
                                         (mapv #(hash-map :key %) (sort @live-keys))
                                         (let [ref-model (reduce (fn [m k]
                                                                   (first (eprop/step-model m {:op :put :key k :body (str "val-" k)})))
                                                                 (eprop/initial-model :versioned? false)
                                                                 ["dir2/a/leaf" "dir2/a/b/c/deep1" "dir2/a/b/c/deep2" "dir2/a/z/item" "dir2/b/item"])]
                                           (eprop/expected-list-v2 ref-model {:prefix prefix
                                                                              :delimiter delimiter
                                                                              :start-after start-after
                                                                              :max-keys max-keys}))))]
        (is (= :ok (:type (client/invoke! c {} {:type :invoke :f :put-batch-key :value {:key "batch/k-0"}}))))
        (is (= :ok (:type (client/invoke! c {} {:type :invoke :f :duplicate-batch-delete
                                                :value {:entries [{:key "batch/k-0"} {:key "batch/k-0"}]}}))))
        (is (contains? (:deleted-batch-keys @state) "batch/k-0"))
        (is (= :ok (:type (client/invoke! c {} {:type :invoke :f :put-batch-key :value {:key "batch/k-0"}}))))
        (is (not (contains? (:deleted-batch-keys @state) "batch/k-0")))
        (let [fv (client/invoke! c {} {:type :invoke :f :final-verify})]
          (is (= :ok (:type fv))))
        ;; Now delete without re-PUT, simulate ghost surviving on server -> final-verify MUST catch it
        (is (= :ok (:type (client/invoke! c {} {:type :invoke :f :duplicate-batch-delete
                                                :value {:entries [{:key "batch/k-0"}]}}))))
        (swap! live-keys conj "batch/k-0")
        (let [fv-ghost (client/invoke! c {} {:type :invoke :f :final-verify})]
          (is (= :fail (:type fv-ghost)))
          (is (= ["batch/k-0"] (get-in fv-ghost [:error :ghost-deleted-keys])))))))

  (testing "BatchDeleteFoldedListClient classifies timeouts as :info :timeout? true and checker fails closed on :info timeouts"
    (let [state (atom {:live-batch-keys {} :deleted-batch-keys #{} :in-flight-puts {} :last-put-seq {} :op-seq 0})
          c (ework/->BatchDeleteFoldedListClient nil "bkt" 8000 state)
          chk (ework/batch-delete-folded-list-checker)]
      (with-redefs [s3/delete-objects! (fn [& _]
                                         (throw (-> (ApiCallTimeoutException/builder)
                                                    (.message "Client execution did not complete before the specified timeout configuration: 8000 millis")
                                                    (.build))))]
        (let [res (client/invoke! c {} {:type :invoke :f :duplicate-batch-delete
                                        :value {:entries [{:key "batch/k-0"} {:key "batch/k-0"}]}})]
          (is (= :info (:type res)))
          (is (true? (get-in res [:error :timeout?])))
          (let [verdict (checker/check chk {} (mk-history [res
                                                           {:type :ok :process 0 :f :folded-list}
                                                           {:type :ok :process 0 :f :final-verify}]) {})]
            (is (false? (:valid? verdict)))
            (is (= 1 (count (:batch-timeouts verdict)))))))
      ;; Bare :info or SocketTimeoutException without :deadlock-suspected? also fails checker
      (is (false? (:valid? (checker/check chk {}
                                          (mk-history [{:type :info :process 0 :f :duplicate-batch-delete
                                                        :error {:duration-ms 5001
                                                                :classified {:class :indeterminate :code "SdkClientException" :message "Read timed out"}}}
                                                       {:type :ok :process 0 :f :folded-list}
                                                       {:type :ok :process 0 :f :final-verify}])
                                          {}))))
      ;; Immediate 503 ServiceUnavailable chaos on :duplicate-batch-delete/:folded-list/:put-batch-key is tolerated, while 500 fails
      (is (true? (:valid? (checker/check chk {}
                                         (mk-history [{:type :info :process 0 :f :duplicate-batch-delete
                                                       :error {:duration-ms 12 :timeout? false :deadlock-suspected? false
                                                               :classified {:class :indeterminate :status 503 :code "ServiceUnavailable"}}}
                                                      {:type :info :process 0 :f :folded-list
                                                       :error [:indeterminate 503 "ServiceUnavailable" "busy"]}
                                                      {:type :ok :process 0 :f :duplicate-batch-delete :value {:duration-ms 25}}
                                                      {:type :ok :process 0 :f :folded-list}
                                                      {:type :ok :process 0 :f :final-verify}])
                                         {}))))
      (is (false? (:valid? (checker/check chk {}
                                          (mk-history [{:type :fail :process 0 :f :put-batch-key :error [:definite-fail 400 "InvalidRequest" "bad"]}
                                                       {:type :ok :process 0 :f :duplicate-batch-delete :value {:duration-ms 25}}
                                                       {:type :ok :process 0 :f :folded-list}
                                                       {:type :ok :process 0 :f :final-verify}])
                                          {})))))))

(defn- sim-invocations
  ([gen-expr]
   (sim-invocations {:nodes ["n001"] :concurrency 1} gen-expr))
  ([test-map gen-expr]
   (let [test-map (merge {:nodes ["n001"] :concurrency (max 1 (count (:nodes test-map)))} test-map)
         complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000)))
         events (gtest/simulate test-map (gen/context test-map) gen-expr complete)]
     (vec (gtest/invocations events)))))

(deftest ssec-zero-byte-warmup-and-checker-gates-test
  (testing "ssec-mpu-versions-workload warmup reads unencrypted 0-byte without SSE-C and SSE-C 0-byte with SSE-C (never 400 InvalidRequest)"
    (let [w (ework/ssec-mpu-versions-workload {:ephyra-seed 42})
          warmup-ops (sim-invocations (gen/clients (:warmup-generator w)))
          zero-puts (filter #(= :ssec-put (:f %)) warmup-ops)
          zero-gets (filter #(and (= :ssec-range-get (:f %))
                                  (= :zero-byte-suffix-416 (get-in % [:value :mode])))
                            warmup-ops)
          c (:client w)]
      (is (some #(nil? (get-in % [:value :ssec-key-id])) zero-puts))
      (is (= (count zero-puts) (count zero-gets)))
      (with-mock-s3
        (fn [exchange {:keys [method body headers]} _]
          (cond
            (= "PUT" method)
            (let [ssec? (contains? headers "x-amz-server-side-encryption-customer-algorithm")]
              (swap! (:state c) assoc-in [:mock-ssec (.getPath (.getRequestURI exchange))] ssec?)
              (send-response! exchange 200 "application/xml" (byte-array 0)
                              {"ETag" (str "\"" (md5-hex body) "\"")
                               "x-amz-version-id" "v-z-1"}))

            (= "GET" method)
            (let [stored-ssec? (get-in @(:state c) [:mock-ssec (.getPath (.getRequestURI exchange))])
                  req-ssec? (contains? headers "x-amz-server-side-encryption-customer-algorithm")]
              (if (not= (boolean stored-ssec?) (boolean req-ssec?))
                (send-response! exchange 400 "application/xml"
                                (.getBytes "<Error><Code>InvalidRequest</Code></Error>" StandardCharsets/UTF_8))
                (send-response! exchange 416 "application/xml"
                                (.getBytes "<Error><Code>InvalidRange</Code></Error>" StandardCharsets/UTF_8))))))
        (fn [client _]
          (let [c-live (assoc c :conn client)]
            (doseq [op (concat zero-puts zero-gets)]
              (let [res (client/invoke! c-live {} op)]
                (is (= :ok (:type res)) (str "Expected :ok for " op ", got " res)))))))))

  (testing "ssec-mpu-versions-checker verifies :ssec-put, :ssec-mpu-complete (keyless 400 gate), :delete-marker, and tolerates transient chaos reads"
    (let [chk (ework/ssec-mpu-versions-checker)
          base-ok [{:type :ok :process 0 :f :ssec-put}
                   {:type :ok :process 0 :f :ssec-range-get}
                   {:type :ok :process 0 :f :final-verify}]]
      (doseq [bad-op [{:type :fail :process 0 :f :ssec-put :error [:definite-fail 400 "InvalidRequest" "put failed"]}
                      {:type :fail :process 0 :f :ssec-mpu-complete :error {:reason :expected-400-keyless-ssec-checksum-complete}}
                      {:type :fail :process 0 :f :delete-marker :error [:definite-fail 403 "AccessDenied" "del failed"]}
                      {:type :info :process 0 :f :ssec-range-get :error [:indeterminate 500 "InternalError" "500"]}
                      {:type :fail :process 0 :f :ssec-range-get :error {:reason :expected-416-on-zero-byte-suffix :status 200}}]]
        (is (false? (:valid? (checker/check chk {} (mk-history (cons bad-op base-ok)) {})))
            (str "Checker must reject " bad-op)))
      (is (true? (:valid? (checker/check chk {}
                                         (mk-history (concat [{:type :info :process 0 :f :ssec-range-get
                                                               :error [:indeterminate 503 "ServiceUnavailable" "chaos"]}
                                                              {:type :info :process 0 :f :get-version
                                                               :error [:indeterminate nil "SdkClientException" "Connection refused"]}]
                                                             base-ok))
                                         {})))))))

(deftest obs-restart-gate-seeding-once-log-audit-and-since-test
  (testing "obs-restart-gate-workload seeds ALL obs-k-0..5 in warmup and inspects cluster logs ONCE with bounded journalctl --since"
    (let [w (ework/obs-restart-gate-workload {:bucket "obs-bkt"})
          nodes ["n001" "n002" "n003" "n004"]
          warmup-ops (sim-invocations {:nodes nodes} (gen/clients (:warmup-generator w)))
          final-ops (sim-invocations {:nodes nodes} (gen/clients (:final-generator w)))
          seeded-keys (set (map #(get-in % [:value :key]) warmup-ops))
          log-audit-ops (filter #(= :obs-log-audit (:f %)) final-ops)
          restart-audit-ops (filter #(= :obs-restart-audit (:f %)) final-ops)]
      (is (= #{"obs-k-0" "obs-k-1" "obs-k-2" "obs-k-3" "obs-k-4" "obs-k-5"} seeded-keys))
      (is (= 1 (count log-audit-ops)))
      (is (= 4 (count restart-audit-ops)))
      (let [calls (atom 0)
            c (:client w)
            test-map {:nodes nodes
                      :test-start-time (Instant/parse "2026-12-09T14:00:00Z")}]
        (with-redefs [s3/put-object! (fn [_ _ k body] {:sha256 (s3/sha256-hex body)})
                      s3/get-object! (fn [_ _ k]
                                       (let [idx (Long/parseLong (subs k 6))
                                             body (str/join "\n" (repeat 64 (str "rustfs-obs-compressible-" idx "-" k)))]
                                         {:sha256 (s3/sha256-hex body)}))
                      ework/inspect-compression-logs! (fn [_]
                                                        (swap! calls inc)
                                                        {:logs-inspected? true :total-errors 0})
                      admin/scrape-prometheus-metrics (fn [_]
                                                        {:ok? true
                                                         :body "rustfs_commit_lock_wait_seconds_bucket{le=\"0.001\"} 1\n"})]
          (doseq [op warmup-ops]
            (is (= :ok (:type (client/invoke! c test-map op)))))
          (doseq [op final-ops]
            (let [node (nth nodes (mod (long (:process op 0)) (count nodes)))]
              (is (= :ok (:type (client/invoke! (assoc c :node node) test-map op))))))
          (is (= 1 @calls))))))

  (testing "inspect-compression-logs! passes UTC --since derived from :test-start-time to journalctl"
    (let [captured-cmds (atom [])]
      (with-redefs [c/on-nodes (fn [_ nodes f]
                                  (into {} (map (fn [n] [n (f {} n)]) nodes)))
                    c/exec (fn [& args]
                             (swap! captured-cmds conj args)
                             "INFO clean\n")]
        (let [res (ework/inspect-compression-logs!
                   {:nodes ["n001" "n002"]
                    :test-start-time (Instant/parse "2026-12-09T14:15:44Z")})]
          (is (true? (:logs-inspected? res)))
          (is (= "2026-12-09 14:15:44 UTC" (:since res)))
          (is (= 2 (count @captured-cmds)))
          (is (every? #(str/includes? (last %) "--since '2026-12-09 14:15:44 UTC'") @captured-cmds))))))

  (testing "ObsRestartGateClient & checker classify transient 503/network reads as :info and 500/404/mismatch as :fail"
    (let [state (atom {:objects {"obs-k-0" (s3/sha256-hex "good")}})
          c (ework/->ObsRestartGateClient nil nil "http://n001:9000" "jepsen" state)
          chk (ework/obs-restart-gate-checker)]
      (with-redefs [s3/get-object! (fn [& _] (throw (s3-err 503 "ServiceUnavailable" "busy")))]
        (is (= :info (:type (client/invoke! c {} {:type :invoke :f :obs-get :value {:key "obs-k-0"}})))))
      (with-redefs [s3/get-object! (fn [& _] (throw (SdkClientException/create "refused" (ConnectException. "refused"))))]
        (is (= :info (:type (client/invoke! c {} {:type :invoke :f :obs-get :value {:key "obs-k-0"}})))))
      (with-redefs [s3/get-object! (fn [& _] (throw (SdkClientException/create "timeout" (SocketTimeoutException. "Read timed out"))))]
        (is (= :info (:type (client/invoke! c {} {:type :invoke :f :obs-get :value {:key "obs-k-0"}})))))
      (with-redefs [s3/get-object! (fn [& _] (throw (s3-err 500 "InternalError" "panic")))]
        (is (= :fail (:type (client/invoke! c {} {:type :invoke :f :obs-get :value {:key "obs-k-0"}})))))
      (with-redefs [s3/get-object! (fn [& _] (throw (s3-err 404 "NoSuchKey" "missing")))]
        (is (= :fail (:type (client/invoke! c {} {:type :invoke :f :obs-get :value {:key "obs-k-0"}})))))
      (is (true? (:valid? (checker/check chk {}
                                         (mk-history [{:type :ok :process 0 :f :obs-put}
                                                      {:type :info :process 0 :f :obs-get :error [:indeterminate 503 "ServiceUnavailable" "busy"]}
                                                      {:type :ok :process 0 :f :obs-log-audit}
                                                      {:type :ok :process 0 :f :obs-restart-audit :value {:inspect-logs? false}}])
                                         {}))))
      (is (false? (:valid? (checker/check chk {}
                                          (mk-history [{:type :ok :process 0 :f :obs-put}
                                                       {:type :fail :process 0 :f :obs-get :error [:indeterminate 500 "InternalError" "panic"]}
                                                       {:type :ok :process 0 :f :obs-log-audit}
                                                       {:type :ok :process 0 :f :obs-restart-audit :value {:inspect-logs? false}}])
                                          {}))))))

  (testing "ObsRestartGateClient tracks :in-flight-puts and :last-put-seq under concurrent overlapping :obs-put calls"
    (let [state (atom {:objects {} :valid-shas {} :ambiguous-shas {}
                       :in-flight-puts {} :overlapped-puts {} :last-put-seq {} :put-seq 0})
          c (ework/->ObsRestartGateClient nil nil "http://n001:9000" "jepsen" state)
          payload-1 (str/join "\n" (repeat 64 "rustfs-obs-compressible-1-obs-k-0"))
          payload-2 (str/join "\n" (repeat 64 "rustfs-obs-compressible-2-obs-k-0"))
          payload-3 (str/join "\n" (repeat 64 "rustfs-obs-compressible-3-obs-k-0"))
          sha-1 (s3/sha256-hex payload-1)
          sha-2 (s3/sha256-hex payload-2)
          sha-3 (s3/sha256-hex payload-3)
          put1-entered (promise)
          allow-put1-finish (promise)
          current-server-sha (atom sha-1)]
      (with-redefs [s3/put-object!
                    (fn [_ _ _ body]
                      (cond
                        (= body payload-1)
                        (do (deliver put1-entered true)
                            (deref allow-put1-finish 2000 :timeout)
                            {:sha256 sha-1})

                        (= body payload-2)
                        {:sha256 sha-2}

                        :else
                        {:sha256 (s3/sha256-hex body)}))
                    s3/get-object! (fn [_ _ _] {:sha256 @current-server-sha})
                    ework/inspect-compression-logs! (fn [_] {:logs-inspected? true :total-errors 0})
                    admin/scrape-prometheus-metrics
                    (fn [_] {:ok? true
                              :body "rustfs_commit_lock_wait_seconds_bucket{le=\"0.0005\"} 5\n"})]
        (let [f1 (future (client/invoke! c {:nodes ["n001"]}
                                         {:type :invoke :f :obs-put :value {:key "obs-k-0" :seed 1}}))]
          (is (true? (deref put1-entered 2000 false)))
          (is (= 1 (count (get-in @state [:in-flight-puts "obs-k-0"]))))
          ;; Launch overlapping PUT #2 while PUT #1 is still in-flight, and finish #2 first.
          (let [r2 (client/invoke! c {:nodes ["n001"]}
                                   {:type :invoke :f :obs-put :value {:key "obs-k-0" :seed 2}})]
            (is (= :ok (:type r2))))
          ;; Now allow PUT #1 (older seq) to complete out-of-order.
          (deliver allow-put1-finish true)
          (let [r1 (deref f1 2000 nil)]
            (is (= :ok (:type r1))))
          (is (empty? (get-in @state [:in-flight-puts "obs-k-0"])))
          (is (= 2 (get-in @state [:last-put-seq "obs-k-0"])))
          (is (contains? (get-in @state [:ambiguous-shas "obs-k-0"]) sha-1))
          (is (contains? (get-in @state [:ambiguous-shas "obs-k-0"]) sha-2))
          ;; Either concurrent winner passes :obs-restart-audit without false :corrupt-keys.
          (reset! current-server-sha sha-1)
          (is (= :ok (:type (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit :value {:inspect-logs? false}}))))
          (reset! current-server-sha sha-2)
          (is (= :ok (:type (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit :value {:inspect-logs? false}}))))
          ;; Genuinely corrupted bytes still fail :obs-restart-audit.
          (reset! current-server-sha (s3/sha256-hex "corrupted-bytes"))
          (let [bad-res (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit :value {:inspect-logs? false}})]
            (is (= :fail (:type bad-res)))
            (is (= 1 (count (get-in bad-res [:error :corrupt-keys])))))
          ;; Sequential non-overlapping PUT #3 clears ambiguity so stale sha-1 is rejected.
          (let [r3 (client/invoke! c {:nodes ["n001"]}
                                   {:type :invoke :f :obs-put :value {:key "obs-k-0" :seed 3}})]
            (is (= :ok (:type r3)))
            (is (= 3 (get-in @state [:last-put-seq "obs-k-0"])))
            (is (empty? (get-in @state [:ambiguous-shas "obs-k-0"])))
            (reset! current-server-sha sha-3)
            (is (= :ok (:type (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit :value {:inspect-logs? false}}))))
            (reset! current-server-sha sha-1)
            (is (= :fail (:type (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit :value {:inspect-logs? false}})))))))
        ;; Overlapping PUT #5 (starts, paused) + PUT #6 (overlaps and fails :info), then PUT #5 completes :ok:
        ;; PUT #5 must NOT clear sha-6 from :ambiguous-shas!
        (let [put5-entered (promise)
              allow-put5-finish (promise)
              payload-5 (str/join "\n" (repeat 64 "rustfs-obs-compressible-5-obs-k-0"))
              payload-6 (str/join "\n" (repeat 64 "rustfs-obs-compressible-6-obs-k-0"))
              sha-5 (s3/sha256-hex payload-5)
              sha-6 (s3/sha256-hex payload-6)]
          (with-redefs [s3/put-object!
                        (fn [_ _ _ body]
                          (cond
                            (= body payload-5)
                            (do (deliver put5-entered true)
                                (deref allow-put5-finish 2000 :timeout)
                                {:sha256 sha-5})

                            (= body payload-6)
                            (throw (s3-err 503 "ServiceUnavailable" "chaos"))

                            :else
                            {:sha256 (s3/sha256-hex body)}))
                        s3/get-object! (fn [_ _ _] {:sha256 @current-server-sha})
                        admin/scrape-prometheus-metrics
                        (fn [_] {:ok? true
                                  :body "rustfs_commit_lock_wait_seconds_bucket{le=\"0.0005\"} 5\n"})]
            (let [f5 (future (client/invoke! c {:nodes ["n001"]}
                                             {:type :invoke :f :obs-put :value {:key "obs-k-0" :seed 5}}))]
              (is (true? (deref put5-entered 2000 false)))
              (let [r6 (client/invoke! c {:nodes ["n001"]}
                                       {:type :invoke :f :obs-put :value {:key "obs-k-0" :seed 6}})]
                (is (= :info (:type r6))))
              (deliver allow-put5-finish true)
              (is (= :ok (:type (deref f5 2000 nil))))
              (is (contains? (get-in @state [:ambiguous-shas "obs-k-0"]) sha-6))
              (reset! current-server-sha sha-6)
              (is (= :ok (:type (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit :value {:inspect-logs? false}})))))))
        ;; Failed/timed-out sequential PUT removes itself from :in-flight-puts and preserves sha in :ambiguous-shas.
        (with-redefs [s3/put-object! (fn [& _] (throw (s3-err 500 "InternalError" "crash")))
                      s3/get-object! (fn [_ _ _] {:sha256 @current-server-sha})
                      admin/scrape-prometheus-metrics
                      (fn [_] {:ok? true
                                :body "rustfs_commit_lock_wait_seconds_bucket{le=\"0.0005\"} 5\n"})]
          (let [r4 (client/invoke! c {:nodes ["n001"]}
                                   {:type :invoke :f :obs-put :value {:key "obs-k-0" :seed 4}})
                sha-4 (s3/sha256-hex (str/join "\n" (repeat 64 "rustfs-obs-compressible-4-obs-k-0")))]
            (is (= :fail (:type r4)))
            (is (empty? (get-in @state [:in-flight-puts "obs-k-0"])))
            (is (contains? (get-in @state [:ambiguous-shas "obs-k-0"]) sha-4))
            (reset! current-server-sha sha-4)
            (is (= :ok (:type (client/invoke! c {:nodes ["n001"]} {:type :invoke :f :obs-restart-audit :value {:inspect-logs? false}})))))))))

(defn- stateful-mock-s3-handler
  [state buggy-zero-range?]
  (fn [exchange {:keys [method query body headers]} _]
    (let [path (.getPath (.getRequestURI exchange))
          parts (remove str/blank? (str/split path #"/"))
          bkt (first parts)
          obj-key (when (> (count parts) 1) (str/join "/" (rest parts)))
          q (str query)]
      (cond
        (= "HEAD" method)
        (if (contains? (:buckets @state) bkt)
          (send-response! exchange 200 "application/xml" (byte-array 0))
          (send-response! exchange 404 "application/xml"
                          (.getBytes "<Error><Code>NoSuchBucket</Code></Error>" StandardCharsets/UTF_8)))

        (and (= "PUT" method) (nil? obj-key))
        (do (swap! state update :buckets (fnil conj #{}) bkt)
            (send-response! exchange 200 "application/xml" (byte-array 0)))

        (and (= "PUT" method) (str/includes? q "versioning"))
        (send-response! exchange 200 "application/xml" (byte-array 0))

        (= "PUT" method)
        (let [seq-n (swap! state update :seq (fnil inc 0))
              vid (str "v-" (:seq seq-n))
              etag (str "\"" (md5-hex body) "\"")]
          (swap! state assoc-in [:objects [bkt obj-key]] {:bytes body :version-id vid :etag etag})
          (send-response! exchange 200 "application/xml" (byte-array 0)
                          {"ETag" etag "x-amz-version-id" vid}))

        (and (= "GET" method) (nil? obj-key) (str/includes? q "versions"))
        (send-response! exchange 200 "application/xml"
                        (.getBytes "<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>"
                                   StandardCharsets/UTF_8))

        (and (= "GET" method) (nil? obj-key))
        (let [items (for [[[b k] _] (:objects @state) :when (= b bkt)] k)
              xml (str "<ListBucketResult><IsTruncated>false</IsTruncated>"
                       (apply str (map #(str "<Contents><Key>" % "</Key><Size>1</Size></Contents>") (sort items)))
                       "</ListBucketResult>")]
          (send-response! exchange 200 "application/xml" (.getBytes xml StandardCharsets/UTF_8)))

        (= "GET" method)
        (if-let [{:keys [bytes version-id etag]} (get-in @state [:objects [bkt obj-key]])]
          (if (contains? headers "range")
            (if (zero? (alength ^bytes bytes))
              (if buggy-zero-range?
                (send-response! exchange 200 "application/octet-stream" (byte-array 0)
                                {"ETag" etag "x-amz-version-id" version-id})
                (send-response! exchange 416 "application/xml"
                                (.getBytes "<Error><Code>InvalidRange</Code></Error>" StandardCharsets/UTF_8)))
              (send-response! exchange 206 "application/octet-stream" bytes
                              {"ETag" etag "Content-Range" (str "bytes 0-" (dec (alength ^bytes bytes)) "/" (alength ^bytes bytes))}))
            (send-response! exchange 200 "application/octet-stream" bytes
                            {"ETag" etag "x-amz-version-id" version-id}))
          (send-response! exchange 404 "application/xml"
                          (.getBytes "<Error><Code>NoSuchKey</Code></Error>" StandardCharsets/UTF_8)))

        (and (= "DELETE" method) (nil? obj-key))
        (do (swap! state update :buckets (fnil disj #{}) bkt)
            (send-response! exchange 204 nil (byte-array 0)))

        (= "DELETE" method)
        (do (swap! state update :objects dissoc [bkt obj-key])
            (send-response! exchange 204 nil (byte-array 0)
                            {"x-amz-version-id" "dm-1" "x-amz-delete-marker" "true"}))

        :else
        (send-response! exchange 404 "application/xml" (byte-array 0))))))

(deftest ephyra-replay-verify-trace-and-shrink-ops-e2e-test
  (testing "core/rustfs-test wires --ephyra-replay (:ops plan) through :ephyra-op and :ephyra-verify-trace"
    (let [replay-ops [{:op :put :key "ephyra/zero" :size 0}
                      {:op :get-range :key "ephyra/zero" :suffix-bytes 16}]
          t (core/rustfs-test {:topology :4x4
                               :workload :ephyra-ssec-mpu-versions
                               :nodes topo/default-jepsen-nodes
                               :host-template "n%d"
                               :pools 1
                               :rate 10
                               :time-limit 10
                               :faults #{:kill}
                               :bucket "ephyra-replay-bkt"
                               :s3-port 9000
                               :access-key "rustfsadmin"
                               :secret-key "rustfsadmin"
                               :ephyra-replay (pr-str replay-ops)})
          ops (sim-invocations t (:generator t))]
      (is (true? (get-in t [:ephyra-plan :replay?])))
      (is (= replay-ops (get-in t [:ephyra-plan :ops])))
      (is (= [:ephyra-op :ephyra-op :ephyra-verify-trace] (mapv :f ops)))))

  (testing "replay executes (:ops plan) against mock S3, detects 0-byte 200 bug via verify-trace, and invokes shrink-ops"
    (let [full-ops [{:op :put :key "noise-1" :payload-seed 1 :size 32}
                    {:op :get :key "noise-1"}
                    {:op :put :key "ephyra/zero" :size 0}
                    {:op :put :key "noise-2" :payload-seed 2 :size 64}
                    {:op :delete :key "noise-1"}
                    {:op :get-range :key "ephyra/zero" :suffix-bytes 16}
                    {:op :get :key "noise-2"}]
          t (core/rustfs-test {:topology :4x4
                               :workload :ephyra-ssec-mpu-versions
                               :nodes topo/default-jepsen-nodes
                               :host-template "n%d"
                               :pools 1
                               :rate 10
                               :time-limit 10
                               :faults #{}
                               :bucket "ephyra-bkt"
                               :s3-port 9000
                               :access-key "rustfsadmin"
                               :secret-key "rustfsadmin"
                               :ephyra-replay (pr-str full-ops)})
          scheduled-ops (sim-invocations t (:generator t))
          chk (ework/ssec-mpu-versions-checker)
          mock-state (atom {:buckets #{"ephyra-bkt"} :objects {} :seq 0})]
      (with-mock-s3
        (stateful-mock-s3-handler mock-state true)
        (fn [client _]
          (let [c (assoc (:client t) :conn client)
                history (mapv #(client/invoke! c {} %) scheduled-ops)
                verify-res (last history)
                verdict (checker/check chk {} (mk-history history) {})]
            (is (= :ephyra-verify-trace (:f verify-res)))
            (is (= :fail (:type verify-res)))
            (is (= [{:op :put :key "ephyra/zero" :size 0}
                    {:op :get-range :key "ephyra/zero" :suffix-bytes 16}]
                   (get-in verify-res [:error :minimal-ops])))
            (is (false? (:valid? verdict)))
            (is (= :ephyra-replay-invariant-violation (:reason verdict)))
            (is (= [{:op :put :key "ephyra/zero" :size 0}
                    {:op :get-range :key "ephyra/zero" :suffix-bytes 16}]
                   (:minimal-ops verdict)))))))

    (let [clean-ops [{:op :put :key "ephyra/zero" :size 0}
                     {:op :get-range :key "ephyra/zero" :suffix-bytes 16}]
          t (core/rustfs-test {:topology :4x4
                               :workload :ephyra-ssec-mpu-versions
                               :nodes topo/default-jepsen-nodes
                               :host-template "n%d"
                               :pools 1
                               :rate 10
                               :time-limit 10
                               :faults #{}
                               :bucket "ephyra-bkt"
                               :s3-port 9000
                               :access-key "rustfsadmin"
                               :secret-key "rustfsadmin"
                               :ephyra-replay (pr-str clean-ops)})
          scheduled-ops (sim-invocations t (:generator t))
          chk (ework/ssec-mpu-versions-checker)
          mock-state (atom {:buckets #{"ephyra-bkt"} :objects {} :seq 0})]
      (with-mock-s3
        (stateful-mock-s3-handler mock-state false)
        (fn [client _]
          (let [c (assoc (:client t) :conn client)
                history (mapv #(client/invoke! c {} %) scheduled-ops)
                verdict (checker/check chk {} (mk-history history) {})]
            (is (true? (:valid? verdict)))
            (is (true? (:replay? verdict)))
            (is (= 2 (:steps verdict))))))))

  (testing "replay-and-shrink! also shrinks batch-delete BUG-NEW-1 failure on :ephyra-batch-delete-folded-list"
    (let [dup-op {:op :batch-delete :entries [{:key "batch/k-0"} {:key "batch/k-1"} {:key "batch/k-0"}]}
          full-ops [{:op :put :key "batch/k-0" :body "v0"}
                    {:op :put :key "batch/k-1" :body "v1"}
                    dup-op
                    {:op :put :key "batch/k-2" :body "v2"}]
          t (core/rustfs-test {:topology :4x4
                               :workload :ephyra-batch-delete-folded-list
                               :nodes topo/default-jepsen-nodes
                               :host-template "n%d"
                               :pools 1
                               :rate 10
                               :time-limit 10
                               :faults #{}
                               :bucket "ephyra-batch-bkt"
                               :s3-port 9000
                               :access-key "rustfsadmin"
                               :secret-key "rustfsadmin"
                               :ephyra-replay (pr-str full-ops)})
          scheduled-ops (sim-invocations t (:generator t))
          chk (ework/batch-delete-folded-list-checker)
          bug-pred (fn [conn _bkt op & _]
                     (case (:op op)
                       :put {:status 200 :version-id "null" :etag "e" :sha256 (s3/sha256-hex (eprop/op-payload-bytes op))}
                       :batch-delete (let [ks (map :key (:entries op))]
                                       (if (not= (count ks) (count (distinct ks)))
                                         {:status nil :code "ApiCallTimeoutException" :deadlock-suspected? true :duration-ms 8002}
                                         {:status 200 :errors [] :deleted-keys (set ks) :deadlock-suspected? false}))
                       {:status 200}))]
      (with-redefs [s3/ensure-bucket! (constantly :ok)
                    s3/purge-and-delete-bucket! (constantly {:delete-bucket-ok? true})
                    ework/execute-prop-op! bug-pred]
        (let [c (assoc (:client t) :conn :mock)
              history (mapv #(client/invoke! c {} %) scheduled-ops)
              verdict (checker/check chk {} (mk-history history) {})]
          (is (false? (:valid? verdict)))
          (is (= :ephyra-replay-invariant-violation (:reason verdict)))
          (is (= [dup-op] (:minimal-ops verdict))))))))
