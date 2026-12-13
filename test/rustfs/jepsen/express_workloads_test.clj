(ns rustfs.jepsen.express-workloads-test
  "Comprehensive unit tests, live HTTP wire-protocol tests, and positive +
  negative counterexample proofs for the S3 Express client (`s3-express`) and
  all 6 mandatory S3 Express Jepsen workloads & checkers (`JEP-01..JEP-06`)."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as tools-cli]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.cert-verdict :as cv]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.express-workloads :as exw]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.s3-express :as ex]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net InetSocketAddress]
           [java.nio.charset StandardCharsets]
           [java.time Instant]))

;; ---------------------------------------------------------------------------
;; Test Helpers
;; ---------------------------------------------------------------------------

(defn- mk-history
  [ops]
  (h/history
   (map-indexed (fn [idx op]
                  (merge {:index idx :time (* idx 1000000)} op))
                ops)))

(defn- send-xml!
  [^HttpExchange exchange status xml & [extra-headers]]
  (let [body (.getBytes ^String (or xml "") StandardCharsets/UTF_8)
        hdrs (.getResponseHeaders exchange)]
    (when (pos? (alength body))
      (.set hdrs "Content-Type" "application/xml"))
    (doseq [[k v] extra-headers]
      (.set hdrs (str k) (str v)))
    (if (zero? (alength body))
      (.sendResponseHeaders exchange status -1)
      (do
        (.sendResponseHeaders exchange status (alength body))
        (with-open [out (.getResponseBody exchange)]
          (.write out body))))))

(defn- with-express-server
  [handler-fn run-fn]
  (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        requests (atom [])]
    (.createContext server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (with-open [^HttpExchange exchange exchange]
                          (let [req-body (with-open [in (.getRequestBody exchange)]
                                           (String. (.readAllBytes in) StandardCharsets/UTF_8))
                                uri (.getRequestURI exchange)
                                hdrs (into {} (map (fn [[k v]] [(str/lower-case k) (first v)])
                                                   (.getRequestHeaders exchange)))
                                req {:method (.getRequestMethod exchange)
                                     :path (.getRawPath uri)
                                     :query (.getRawQuery uri)
                                     :body req-body
                                     :headers hdrs}
                                attempt (count (swap! requests conj req))]
                            (handler-fn exchange req attempt))))))
    (.start server)
    (try
      (run-fn (str "http://127.0.0.1:" (.getPort (.getAddress server))) requests)
      (finally
        (.stop server 0)))))

;; ===========================================================================
;; 1. S3 Express Client Wire Protocol, Single-Attempt & Secret Redaction Tests
;; ===========================================================================

(deftest crc64nvme-and-addressing-test
  (testing "CRC64/NVME matches official NVMe / AWS S3 test vector for \"123456789\""
    (is (= (Long/parseUnsignedLong "ae8b14860a799888" 16)
           (ex/crc64nvme-long "123456789")))
    (is (= "rosUhgp5mIg=" (ex/crc64nvme-base64 "123456789"))))

  (testing "directory bucket naming, parsing, zonal host, and regional control host"
    (let [b (ex/directory-bucket-name "jepsen" "use1-az4")]
      (is (= "jepsen--use1-az4--x-s3" b))
      (is (= {:base "jepsen" :zone-id "use1-az4" :bucket b}
             (ex/parse-directory-bucket b)))
      (is (= "jepsen--use1-az4--x-s3.s3express-use1-az4.us-east-1.amazonaws.com"
             (ex/zonal-host b "use1-az4" "us-east-1" "amazonaws.com")))
      (is (= "s3express-control.us-east-1.amazonaws.com"
             (ex/regional-control-host "us-east-1" "amazonaws.com"))))))

(deftest express-wire-client-host-sigv4-session-append-rename-delete-test
  (let [bucket "jepsen--use1-az4--x-s3"
        zone "use1-az4"
        exp-iso (str (.plusSeconds (Instant/now) 300))
        secret-tok "SUPER_SECRET_SESSION_TOKEN_DO_NOT_LEAK_999"
        secret-sk "SUPER_SECRET_SESSION_KEY_DO_NOT_LEAK_888"
        session-xml (str "<CreateSessionResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                         "<Credentials>"
                         "<AccessKeyId>ASIAEXPRESSTEST123</AccessKeyId>"
                         "<SecretAccessKey>" secret-sk "</SecretAccessKey>"
                         "<SessionToken>" secret-tok "</SessionToken>"
                         "<Expiration>" exp-iso "</Expiration>"
                         "</Credentials>"
                         "</CreateSessionResult>")]
    (with-express-server
      (fn [exchange {:keys [method path query headers]} _]
        (cond
          (and (= "GET" method) (= "/" path) (= "session=" query))
          (send-xml! exchange 200 session-xml)

          (and (= "PUT" method) (= (str "/" bucket) path))
          (send-xml! exchange 200 "" {"Location" (str "/" bucket)})

          (and (= "PUT" method) (= "/app.log" path))
          (send-xml! exchange 200 "" {"ETag" "\"raw-etag-v1\"" "x-amz-object-size" "42"})

          (and (= "PUT" method) (= "/dst.log" path) (= "renameObject=" query))
          (send-xml! exchange 200 "")

          (and (= "GET" method) (= "/" path) (str/includes? (str query) "list-type=2"))
          (send-xml! exchange 200
                     (str "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>1</KeyCount>"
                          "<Contents><Key>dst.log</Key><Size>42</Size><ETag>\"raw-etag-v1\"</ETag></Contents>"
                          "</ListBucketResult>"))

          (and (= "DELETE" method) (= "/dst.log" path))
          (send-xml! exchange 204 "")

          :else
          (send-xml! exchange 400 (str "<Error><Code>UnexpectedRequest</Code><Message>" method " " path "?" query " host=" (get headers "host") "</Message></Error>"))))
      (fn [endpoint requests]
        (let [client (ex/make-client {:endpoint endpoint
                                      :scheme "http"
                                      :bucket bucket
                                      :zone-id zone
                                      :region "us-east-1"
                                      :domain "rustfs.local"
                                      :access-key "parent-ak"
                                      :secret-key "parent-sk"
                                      :session-provider :auto-refresh
                                      :timeout-ms 2000})]
          (try
            ;; 1. Regional control CreateBucket sends s3express-control Host + s3express SigV4
            (let [cb (ex/create-directory-bucket! client bucket :zone-id zone)]
              (is (= 200 (:status cb))))

            ;; 2. Append PutObject auto-acquires session, sends virtual Host, x-amz-s3session-token,
            ;;    x-amz-write-offset-bytes, and preserves raw ETag + x-amz-object-size
            (let [ap (ex/append-object! client bucket "app.log" 0 "hello-world"
                                        :checksum-algorithm "CRC64NVME"
                                        :checksum-crc64nvme :auto)]
              (is (= 200 (:status ap)))
              (is (= "\"raw-etag-v1\"" (:raw-etag ap)))
              (is (= 42 (:object-size ap)))
              (is (empty? (ex/find-secret-leaks ap [secret-tok secret-sk "parent-sk"]))))

            ;; 3. Native RenameObject sends ?renameObject, x-amz-rename-source, all 8 conditional headers,
            ;;    and x-amz-client-token
            (let [t-cond (Instant/parse "2026-12-13T00:00:00Z")
                  rn (ex/rename-object! client bucket "app.log" "dst.log"
                                        :client-token "tok-valid-01"
                                        :if-match "\"dst-e\""
                                        :if-none-match "*"
                                        :if-modified-since t-cond
                                        :if-unmodified-since t-cond
                                        :source-if-match "\"raw-etag-v1\""
                                        :source-if-none-match "\"other\""
                                        :source-if-modified-since t-cond
                                        :source-if-unmodified-since t-cond)]
              (is (= 200 (:status rn))))

            ;; 4. Single-page ListObjectsV2
            (let [ls (ex/list-objects-v2! client bucket :max-keys 100)]
              (is (true? (:single-page? ls)))
              (is (false? (:truncated? ls)))
              (is (= ["dst.log"] (:keys ls))))

            ;; 5. Conditional DeleteObject with x-amz-if-match-size & x-amz-if-match-last-modified-time
            (let [dl (ex/delete-object! client bucket "dst.log"
                                        :if-match "\"raw-etag-v1\""
                                        :if-match-size 42
                                        :if-match-last-modified-time (Instant/parse "2026-12-13T00:00:00Z"))]
              (is (true? (:deleted? dl))))

            ;; Inspect exact captured wire requests
            (let [[r-create r-sess r-append r-rename r-list r-del] @requests]
              (is (= "s3express-control.us-east-1.rustfs.local" (get-in r-create [:headers "host"])))
              (is (str/includes? (get-in r-create [:headers "authorization"]) "/us-east-1/s3express/aws4_request"))

              (is (= "jepsen--use1-az4--x-s3.s3express-use1-az4.us-east-1.rustfs.local"
                     (get-in r-sess [:headers "host"])))
              (is (= "ReadWrite" (get-in r-sess [:headers "x-amz-create-session-mode"])))

              (is (= "jepsen--use1-az4--x-s3.s3express-use1-az4.us-east-1.rustfs.local"
                     (get-in r-append [:headers "host"])))
              (is (= "0" (get-in r-append [:headers "x-amz-write-offset-bytes"])))
              (is (= secret-tok (get-in r-append [:headers "x-amz-s3session-token"])))
              (is (str/includes? (get-in r-append [:headers "authorization"]) "x-amz-s3session-token"))
              (is (str/includes? (get-in r-append [:headers "authorization"]) "x-amz-write-offset-bytes"))

              (is (= "renameObject=" (:query r-rename)))
              (is (= "app.log" (get-in r-rename [:headers "x-amz-rename-source"])))
              (is (= "tok-valid-01" (get-in r-rename [:headers "x-amz-client-token"])))
              (is (= "\"dst-e\"" (get-in r-rename [:headers "if-match"])))
              (is (= "*" (get-in r-rename [:headers "if-none-match"])))
              (is (some? (get-in r-rename [:headers "if-modified-since"])))
              (is (some? (get-in r-rename [:headers "if-unmodified-since"])))
              (is (= "\"raw-etag-v1\"" (get-in r-rename [:headers "x-amz-rename-source-if-match"])))
              (is (= "\"other\"" (get-in r-rename [:headers "x-amz-rename-source-if-none-match"])))
              (is (some? (get-in r-rename [:headers "x-amz-rename-source-if-modified-since"])))
              (is (some? (get-in r-rename [:headers "x-amz-rename-source-if-unmodified-since"])))

              (is (= "list-type=2&max-keys=100" (:query r-list)))
              (is (= "42" (get-in r-del [:headers "x-amz-if-match-size"])))
              (is (some? (get-in r-del [:headers "x-amz-if-match-last-modified-time"]))))

            ;; Invalid ClientToken (>64 chars or space) rejected client-side
            (is (thrown? clojure.lang.ExceptionInfo
                         (ex/rename-object! client bucket "a" "b" :client-token "has space")))
            (finally
              (ex/close-client! client))))))))

(deftest express-single-attempt-and-session-providers-and-redaction-test
  (testing "max-attempts = 1: HTTP 503 and dropped responses NEVER retry and classify :indeterminate"
    (with-express-server
      (fn [exchange _ attempt]
        (if (= 1 attempt)
          (send-xml! exchange 503 "<Error><Code>SlowDown</Code><Message>busy</Message></Error>")
          (send-xml! exchange 400 "<Error><Code>InvalidWriteOffset</Code></Error>")))
      (fn [endpoint requests]
        (let [client (ex/make-client {:endpoint endpoint :scheme "http"
                                      :bucket "b--use1-az4--x-s3" :zone-id "use1-az4"
                                      :access-key "ak" :secret-key "sk"
                                      :session-provider :iam-only :timeout-ms 1500})]
          (try
            (let [err (try (ex/append-object! client "b--use1-az4--x-s3" "k" 0 "data")
                           nil
                           (catch Throwable e (ex/classify-error e)))]
              (is (= :indeterminate (:class err)))
              (is (= 503 (:status err)))
              (is (= 1 (count @requests))))
            (finally (ex/close-client! client)))))))

  (testing "auto-refresh rotates expiring sessions while fixed-stale NEVER refreshes"
    (let [issued (atom 0)]
      (with-express-server
        (fn [exchange _ _]
          (let [n (swap! issued inc)
                ;; Short expiration 5s from now so 60s margin forces refresh on auto-refresh
                exp (str (.plusSeconds (Instant/now) 5))]
            (send-xml! exchange 200
                       (str "<CreateSessionResult><Credentials>"
                            "<AccessKeyId>ASIA-" n "</AccessKeyId>"
                            "<SecretAccessKey>SK-" n "-SECRET</SecretAccessKey>"
                            "<SessionToken>TOK-" n "-SECRET</SessionToken>"
                            "<Expiration>" exp "</Expiration>"
                            "</Credentials></CreateSessionResult>"))))
        (fn [endpoint _]
          (let [auto-client (ex/make-client {:endpoint endpoint :scheme "http"
                                             :bucket "b--use1-az4--x-s3" :zone-id "use1-az4"
                                             :access-key "ak" :secret-key "sk"
                                             :session-provider :auto-refresh
                                             :refresh-margin-ms 60000})
                stale-client (ex/make-client {:endpoint endpoint :scheme "http"
                                              :bucket "b--use1-az4--x-s3" :zone-id "use1-az4"
                                              :access-key "ak" :secret-key "sk"
                                              :session-provider :fixed-stale})]
            (try
              (let [s1 (ex/current-session! (:session-provider auto-client) auto-client)
                    s2 (ex/current-session! (:session-provider auto-client) auto-client)
                    f1 (ex/current-session! (:session-provider stale-client) stale-client)
                    f2 (ex/current-session! (:session-provider stale-client) stale-client)
                    f3 (ex/force-refresh! (:session-provider stale-client) stale-client)]
                (is (not= (:session-token s1) (:session-token s2)))
                (is (= (:session-token f1) (:session-token f2) (:session-token f3)))
                ;; Redaction check on summaries
                (is (empty? (ex/find-secret-leaks (ex/provider-summary (:session-provider auto-client))
                                                  [(:session-token s1) (:session-token s2)
                                                   (:secret-access-key s1) (:secret-access-key s2)])))
                (is (seq (ex/find-secret-leaks {:leaked {:session-token (:session-token f1)}}
                                               [(:session-token f1)]))))
              (finally
                (ex/close-client! auto-client)
                (ex/close-client! stale-client))))))))

  (testing "SDK v2 s3/put-object! :write-offset-bytes and s3/delete-object! conditional headers work over wire"
    (let [md5-123456789 "25f9e794323b453885f5181f1b624d0b"]
      (with-express-server
        (fn [exchange {:keys [method]} _]
          (if (= "PUT" method)
            (send-xml! exchange 200 "" {"ETag" (str "\"" md5-123456789 "\"") "x-amz-object-size" "9"})
            (send-xml! exchange 204 "")))
        (fn [endpoint requests]
          (with-open [sdk (s3/make-express-sdk-client {:endpoint endpoint
                                                       :access-key "ak" :secret-key "sk"
                                                       :path-style? true :timeout-ms 2000})]
            (let [put-res (s3/put-object! sdk "bucket" "obj" "123456789" :write-offset-bytes 0)
                  _ (s3/delete-object! sdk "bucket" "obj"
                                       :if-match (str "\"" md5-123456789 "\"")
                                       :if-match-size 9
                                       :if-match-last-modified-time (Instant/parse "2026-12-13T00:00:00Z"))
                  [r-put r-del] @requests]
              (is (= 9 (:object-size put-res)))
              (is (= (str "\"" md5-123456789 "\"") (:raw-etag put-res)))
              (is (= "0" (get-in r-put [:headers "x-amz-write-offset-bytes"])))
              (is (= "9" (get-in r-del [:headers "x-amz-if-match-size"])))
              (is (some? (get-in r-del [:headers "x-amz-if-match-last-modified-time"]))))))))))

;; ===========================================================================
;; 2. Registry & CLI Integration Verification
;; ===========================================================================

(deftest express-workloads-registered-in-workloads-and-core-cli-test
  (let [expected [:express-append
                  :express-rename
                  :express-session-expiry
                  :express-zone
                  :express-rolling
                  :express-mixed]]
    (is (= (set expected) (set (keys workloads/express-workloads))))
    (is (= expected (core/suite-workloads :s3-express)))
    (doseq [w expected]
      (is (contains? workloads/workloads w) (str "Missing from workloads: " w))
      (is (contains? workloads/explicitly-configured-workloads w) (str "Missing from explicitly-configured: " w))
      (is (contains? core/cli-workloads w) (str "Missing from core/cli-workloads: " w))
      (let [parsed (tools-cli/parse-opts ["-w" (name w) "--suite" "s3-express" "--faults" "none"] core/cli-opts)]
        (is (empty? (:errors parsed)) (str "CLI parse failed for " w ": " (:errors parsed)))
        (let [t (core/rustfs-test (assoc (:options parsed)
                                         :nodes topo/default-jepsen-nodes
                                         :time-limit 10
                                         :concurrency 4))]
          (is (some? (:client t)))
          (is (some? (:checker t)))
          (is (some? (:generator t))))))))

;; ===========================================================================
;; 3. JEP-01 (`express-append-checker`) Positive & Negative Counterexamples
;; ===========================================================================

(deftest jep01-express-append-checker-positive-and-negative-test
  (let [chk (exw/express-append-checker)
        k "jep01-append-0"
        f1 (exw/encode-append-chunk 1 0)
        l1 (count (.getBytes f1 StandardCharsets/UTF_8))
        f2 (exw/encode-append-chunk 2 0)
        l2 (count (.getBytes f2 StandardCharsets/UTF_8))
        f3 (exw/encode-append-chunk 3 l1)
        l3 (count (.getBytes f3 StandardCharsets/UTF_8))
        f4 (exw/encode-append-chunk 4 (+ l1 l3))
        l4 (count (.getBytes f4 StandardCharsets/UTF_8))
        parsed-1 (exw/parse-append-stream f1)
        parsed-13 (exw/parse-append-stream (str f1 f3))
        parsed-134 (exw/parse-append-stream (str f1 f3 f4))]

    (testing "ACCEPTS valid racing writers + InvalidWriteOffset + :info taking effect 0 times + :info taking effect 1 time"
      (let [hist (mk-history
                  [;; Dual writers race at offset 0: p0 wins, p1 gets InvalidWriteOffset, p2 gets :info (0-effect!)
                   {:process 0 :type :invoke :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1}}
                   {:process 1 :type :invoke :f :express-append :value {:key k :chunk-id 2 :write-offset-bytes 0 :payload-len l2}}
                   {:process 2 :type :invoke :f :express-append :value {:key k :chunk-id 99 :write-offset-bytes 0 :payload-len l1}}
                   {:process 0 :type :ok :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1 :expected-new-size l1 :object-size l1 :raw-etag "\"e1\""}}
                   {:process 1 :type :fail :f :express-append :status 400 :code "InvalidWriteOffset" :error [:definite-fail 400 "InvalidWriteOffset" "offset mismatch"] :value {:key k :chunk-id 2 :write-offset-bytes 0 :payload-len l2}}
                   {:process 2 :type :info :f :express-append :error [:indeterminate nil "SocketTimeoutException" "timeout"] :value {:key k :chunk-id 99 :write-offset-bytes 0 :payload-len l1}}
                   ;; Read sees [1]
                   {:process 3 :type :invoke :f :express-get :value {:key k}}
                   {:process 3 :type :ok :f :express-get :value {:key k :found? true :length l1 :chunks (:chunks parsed-1) :chunk-ids [1] :sha256 (s3/sha256-hex f1) :node "n1"}}
                   ;; p4 issues append at offset l1 -> :info (actually took effect 1 time!)
                   {:process 4 :type :invoke :f :express-append :value {:key k :chunk-id 3 :write-offset-bytes l1 :payload-len l3 :expected-new-size (+ l1 l3)}}
                   {:process 4 :type :info :f :express-append :error [:indeterminate 503 "ServiceUnavailable" "dropped"] :value {:key k :chunk-id 3 :write-offset-bytes l1 :payload-len l3 :expected-new-size (+ l1 l3)}}
                   ;; Read witnesses [1 3]
                   {:process 3 :type :invoke :f :express-get :value {:key k}}
                   {:process 3 :type :ok :f :express-get :value {:key k :found? true :length (+ l1 l3) :chunks (:chunks parsed-13) :chunk-ids [1 3] :sha256 (s3/sha256-hex (str f1 f3)) :node "n2"}}
                   ;; p5 appends chunk 4 at offset l1+l3 -> :ok
                   {:process 5 :type :invoke :f :express-append :value {:key k :chunk-id 4 :write-offset-bytes (+ l1 l3) :payload-len l4}}
                   {:process 5 :type :ok :f :express-append :value {:key k :chunk-id 4 :write-offset-bytes (+ l1 l3) :payload-len l4 :expected-new-size (+ l1 l3 l4) :object-size (+ l1 l3 l4)}}
                   ;; Post-heal multi-node final GET & HEAD
                   {:process 6 :type :invoke :f :express-final-get :value {:key k}}
                   {:process 6 :type :ok :f :express-final-get :value {:key k :found? true :length (+ l1 l3 l4) :chunks (:chunks parsed-134) :chunk-ids [1 3 4] :sha256 (s3/sha256-hex (str f1 f3 f4)) :node "n1"}}
                   {:process 7 :type :invoke :f :express-final-get :value {:key k}}
                   {:process 7 :type :ok :f :express-final-get :value {:key k :found? true :length (+ l1 l3 l4) :chunks (:chunks parsed-134) :chunk-ids [1 3 4] :sha256 (s3/sha256-hex (str f1 f3 f4)) :node "n2"}}
                   {:process 6 :type :invoke :f :express-final-head :value {:key k}}
                   {:process 6 :type :ok :f :express-final-head :value {:key k :found? true :content-length (+ l1 l3 l4) :node "n1"}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)) (pr-str res))
        (is (true? (get-in res [:elle :valid?])))
        (is (= 1 (:promoted-info-appends res)))))

    (testing "REJECTS fabricated double-append at identical offset"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1}}
                   {:process 1 :type :invoke :f :express-append :value {:key k :chunk-id 2 :write-offset-bytes 0 :payload-len l2}}
                   {:process 0 :type :ok :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1 :expected-new-size l1 :object-size l1}}
                   {:process 1 :type :ok :f :express-append :value {:key k :chunk-id 2 :write-offset-bytes 0 :payload-len l2 :expected-new-size l2 :object-size l2}}
                   {:process 2 :type :invoke :f :express-get :value {:key k}}
                   {:process 2 :type :ok :f :express-get :value {:key k :found? true :length l1 :chunks (:chunks parsed-1) :chunk-ids [1] :sha256 (s3/sha256-hex f1)}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :double-append-same-offset (:type %)) (:errors res)))))

    (testing "REJECTS wrong offset conflict error code (InvalidArgument instead of InvalidWriteOffset)"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1}}
                   {:process 0 :type :ok :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1 :expected-new-size l1 :object-size l1}}
                   {:process 1 :type :invoke :f :express-append :value {:key k :chunk-id 2 :write-offset-bytes 0 :payload-len l2}}
                   {:process 1 :type :fail :f :express-append :status 400 :code "InvalidArgument" :error [:definite-fail 400 "InvalidArgument" "wrong code"] :value {:key k :chunk-id 2 :write-offset-bytes 0 :payload-len l2}}
                   {:process 2 :type :invoke :f :express-get :value {:key k}}
                   {:process 2 :type :ok :f :express-get :value {:key k :found? true :length l1 :chunks (:chunks parsed-1) :chunk-ids [1] :sha256 (s3/sha256-hex f1)}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :unexpected-offset-error-code (:type %)) (:errors res)))))

    (testing "REJECTS lost acknowledged append and vacuous empty history"
      (let [lost-hist (mk-history
                       [{:process 0 :type :invoke :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1}}
                        {:process 0 :type :ok :f :express-append :value {:key k :chunk-id 1 :write-offset-bytes 0 :payload-len l1 :expected-new-size l1 :object-size l1}}
                        {:process 1 :type :invoke :f :express-append :value {:key k :chunk-id 3 :write-offset-bytes l1 :payload-len l3}}
                        {:process 1 :type :ok :f :express-append :value {:key k :chunk-id 3 :write-offset-bytes l1 :payload-len l3 :expected-new-size (+ l1 l3) :object-size (+ l1 l3)}}
                        {:process 2 :type :invoke :f :express-get :value {:key k}}
                        {:process 2 :type :ok :f :express-get :value {:key k :found? true :length l1 :chunks (:chunks parsed-1) :chunk-ids [1] :sha256 (s3/sha256-hex f1)}}])]
        (is (false? (:valid? (checker/check chk {} lost-hist {}))))
        (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))))))

;; ===========================================================================
;; 4. JEP-02 (`express-rename-checker`) Positive & Negative Counterexamples
;; ===========================================================================

(deftest jep02-express-rename-checker-positive-and-negative-test
  (let [chk (exw/express-rename-checker #{"ren-a" "ren-b"})
        sha "aaaa1111"
        etag "\"etag-ren-1\""
        lm "Sun, 13 Dec 2026 00:00:00 GMT"
        ab-v {:src "ren-a" :dst "ren-b" :client-token "tok-1" :if-none-match "*"}
        ab-v (assoc ab-v :params-hash (exw/rename-params-hash ab-v))
        ba-v {:src "ren-b" :dst "ren-a" :client-token "tok-2" :if-none-match "*"}
        ba-v (assoc ba-v :params-hash (exw/rename-params-hash ba-v))
        bad-v {:src "ren-b" :dst "ren-a" :client-token "tok-1" :if-none-match "*"}
        bad-v (assoc bad-v :params-hash (exw/rename-params-hash bad-v))]

    (testing "ACCEPTS valid A->B + ClientToken replay + rejected mismatch + :info rename (0 and 1 effect) + single-page LIST"
      (let [info-ab (assoc {:src "ren-a" :dst "ren-b" :client-token "tok-info-1"}
                           :params-hash (exw/rename-params-hash {:src "ren-a" :dst "ren-b"}))
            info-noop (assoc {:src "ren-b" :dst "ren-a" :client-token "tok-info-0"}
                             :params-hash (exw/rename-params-hash {:src "ren-b" :dst "ren-a"}))
            hist (mk-history
                  [{:process 0 :type :invoke :f :rename-seed :value {:key "ren-a" :id "obj-1" :if-none-match "*"}}
                   {:process 0 :type :ok :f :rename-seed :value {:key "ren-a" :id "obj-1" :sha256 sha :raw-etag etag :last-modified lm :if-none-match "*"}}
                   ;; A -> B succeeds with tok-1
                   {:process 1 :type :invoke :f :rename-ab :value ab-v}
                   {:process 1 :type :ok :f :rename-ab :value ab-v}
                   ;; Replay tok-1 with identical params succeeds idempotently without reverting state
                   {:process 2 :type :invoke :f :rename-replay :value ab-v}
                   {:process 2 :type :ok :f :rename-replay :value ab-v}
                   ;; Mutated params on tok-1 properly rejected with IdempotentParameterMismatch
                   {:process 2 :type :invoke :f :rename-mismatch :value bad-v}
                   {:process 2 :type :fail :f :rename-mismatch :status 400 :code "IdempotentParameterMismatch" :error [:definite-fail 400 "IdempotentParameterMismatch" "mismatch"] :value bad-v}
                   ;; Single-page LIST sees strictly #{"ren-b"}
                   {:process 3 :type :invoke :f :rename-list-page :value {:prefix "ren-"}}
                   {:process 3 :type :ok :f :rename-list-page :value {:keys ["ren-b"] :truncated? false :single-page? true}}
                   ;; B -> A succeeds with tok-2
                   {:process 1 :type :invoke :f :rename-ba :value ba-v}
                   {:process 1 :type :ok :f :rename-ba :value ba-v}
                   ;; Concurrent :info rename A->B (commits 1 time!) and :info rename B->A (0 times!)
                   {:process 4 :type :invoke :f :rename-ab :value info-ab}
                   {:process 4 :type :info :f :rename-ab :value info-ab}
                   {:process 5 :type :invoke :f :rename-ba :value info-noop}
                   {:process 5 :type :info :f :rename-ba :value info-noop}
                   ;; Final single-page LIST + READs across nodes confirm object is at ren-b with unchanged ETag/LM
                   {:process 6 :type :invoke :f :rename-final-list :value {:prefix "ren-"}}
                   {:process 6 :type :ok :f :rename-final-list :value {:node "n1" :keys ["ren-b"] :truncated? false :single-page? true}}
                   {:process 7 :type :invoke :f :rename-final-list :value {:prefix "ren-"}}
                   {:process 7 :type :ok :f :rename-final-list :value {:node "n2" :keys ["ren-b"] :truncated? false :single-page? true}}
                   {:process 6 :type :invoke :f :rename-final-read :value {:key "ren-b"}}
                   {:process 6 :type :ok :f :rename-final-read :value {:node "n1" :key "ren-b" :found? true :id "obj-1" :sha256 sha :raw-etag etag :last-modified lm}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)) (pr-str res))
        (is (true? (get-in res [:linearizable :valid?])))))

    (testing "REJECTS split-brain rename showing BOTH keys in single-page LIST"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :rename-seed :value {:key "ren-a" :id "obj-1"}}
                   {:process 0 :type :ok :f :rename-seed :value {:key "ren-a" :id "obj-1" :sha256 sha :raw-etag etag :last-modified lm}}
                   {:process 1 :type :invoke :f :rename-ab :value ab-v}
                   {:process 2 :type :invoke :f :rename-list-page :value {:prefix "ren-"}}
                   {:process 2 :type :ok :f :rename-list-page :value {:keys ["ren-a" "ren-b"] :truncated? false :single-page? true}}
                   {:process 1 :type :ok :f :rename-ab :value ab-v}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (false? (get-in res [:linearizable :valid?])))))

    (testing "REJECTS split-brain rename showing NEITHER key in single-page LIST"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :rename-seed :value {:key "ren-a" :id "obj-1"}}
                   {:process 0 :type :ok :f :rename-seed :value {:key "ren-a" :id "obj-1" :sha256 sha :raw-etag etag :last-modified lm}}
                   {:process 1 :type :invoke :f :rename-ab :value ab-v}
                   {:process 2 :type :invoke :f :rename-list-page :value {:prefix "ren-"}}
                   {:process 2 :type :ok :f :rename-list-page :value {:keys [] :truncated? false :single-page? true}}
                   {:process 1 :type :ok :f :rename-ab :value ab-v}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (false? (get-in res [:linearizable :valid?])))))

    (testing "REJECTS mutated-param ClientToken succeeding (:ok)"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :rename-seed :value {:key "ren-a" :id "obj-1"}}
                   {:process 0 :type :ok :f :rename-seed :value {:key "ren-a" :id "obj-1" :sha256 sha :raw-etag etag :last-modified lm}}
                   {:process 1 :type :invoke :f :rename-ab :value ab-v}
                   {:process 1 :type :ok :f :rename-ab :value ab-v}
                   {:process 2 :type :invoke :f :rename-mismatch :value bad-v}
                   {:process 2 :type :ok :f :rename-mismatch :value bad-v}
                   {:process 3 :type :invoke :f :rename-list-page :value {:prefix "ren-"}}
                   {:process 3 :type :ok :f :rename-list-page :value {:keys ["ren-b"] :truncated? false :single-page? true}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :idempotent-parameter-mismatch-accepted (:type %)) (:errors res)))))))

;; ===========================================================================
;; 5. JEP-03 (`express-session-expiry-checker`) Positive & Negative Counterexamples
;; ===========================================================================

(deftest jep03-express-session-expiry-checker-positive-and-negative-test
  (let [chk (exw/express-session-expiry-checker)
        t0 1700000000000
        exp (+ t0 300000)]

    (testing "ACCEPTS valid lifecycle: pre-revoke stale ok, post-revoke/post-expiry/partitioned stale denied, recovery ok"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                   {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "abc123def456" :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp :mode "ReadWrite"}}
                   ;; Before revocation & expiry -> stale op succeeds
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 10000) :value {:session-fingerprint "abc123def456"}}
                   {:process 1 :type :ok :f :stale-op :value {:session-fingerprint "abc123def456" :node "n1"}}
                   ;; Revoke policy confirmed at t0+60s
                   {:process 2 :type :invoke :f :revoke-policy :invoke-ms (+ t0 59000)}
                   {:process 2 :type :ok :f :revoke-policy :value {:target-fingerprint "abc123def456" :revoke-start-ms (+ t0 59000) :revoke-confirmed-ms (+ t0 60000)}}
                   ;; Post-revocation stale op rejected (403)
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 65000) :value {:session-fingerprint "abc123def456"}}
                   {:process 1 :type :fail :f :stale-op :status 403 :code "AccessDenied" :value {:session-fingerprint "abc123def456" :node "n2"}}
                   ;; Partitioned stale node also fails closed
                   {:process :nemesis :type :info :f :start-partition}
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 70000) :value {:session-fingerprint "abc123def456" :node-partitioned? true}}
                   {:process 1 :type :fail :f :stale-op :status 403 :code "AccessDenied" :value {:session-fingerprint "abc123def456" :node-partitioned? true :node "n3"}}
                   {:process :nemesis :type :info :f :stop-partition}
                   ;; Post-TTL expiry stale op rejected
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ exp 5000) :value {:session-fingerprint "abc123def456"}}
                   {:process 1 :type :fail :f :stale-op :status 403 :code "ExpiredToken" :value {:session-fingerprint "abc123def456"}}
                   ;; Auto-refresh client succeeds in recovery
                   {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ exp 10000) :value {:phase :recovery}}
                   {:process 3 :type :ok :f :refresh-op :value {:phase :recovery :refreshed? true :session-fingerprint "999888777666" :node "n1"}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)) (pr-str res))))

    (testing "REJECTS stale credential succeeding after revocation confirmation"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                   {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "abc123def456" :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp}}
                   {:process 2 :type :invoke :f :revoke-policy :invoke-ms (+ t0 50000)}
                   {:process 2 :type :ok :f :revoke-policy :value {:target-fingerprint "abc123def456" :revoke-confirmed-ms (+ t0 51000)}}
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 55000) :value {:session-fingerprint "abc123def456"}}
                   {:process 1 :type :ok :f :stale-op :value {:session-fingerprint "abc123def456" :node "n2"}}
                   {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ t0 60000) :value {:phase :recovery}}
                   {:process 3 :type :ok :f :refresh-op :value {:phase :recovery :refreshed? true}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :stale-credential-accepted-after-revocation (:type %)) (:errors res)))))

    (testing "REJECTS expired session accepted after TTL, partitioned fail-open, and secret leakage"
      (let [exp-hist (mk-history
                      [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                       {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp}}
                       {:process 1 :type :invoke :f :stale-op :invoke-ms (+ exp 1000) :value {:session-fingerprint "fp1"}}
                       {:process 1 :type :ok :f :stale-op :value {:session-fingerprint "fp1"}}
                       {:process 3 :type :invoke :f :refresh-op :value {:phase :recovery}}
                       {:process 3 :type :ok :f :refresh-op :value {:phase :recovery}}])
            part-hist (mk-history
                       [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                        {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp}}
                        {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 2000) :value {:session-fingerprint "fp1" :node-partitioned? true}}
                        {:process 1 :type :ok :f :stale-op :value {:session-fingerprint "fp1" :node-partitioned? true}}
                        {:process 3 :type :invoke :f :refresh-op :value {:phase :recovery}}
                        {:process 3 :type :ok :f :refresh-op :value {:phase :recovery}}])
            leak-hist (mk-history
                       [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                        {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :session-token "RAW_LEAKED_TOKEN" :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp}}])]
        (is (some #(= :expired-session-accepted (:type %)) (:errors (checker/check chk {} exp-hist {}))))
        (is (some #(= :partitioned-stale-node-failed-open (:type %)) (:errors (checker/check chk {} part-hist {}))))
        (is (some #(= :secret-leaked-in-history (:type %)) (:errors (checker/check chk {} leak-hist {}))))))))

;; ===========================================================================
;; 6. JEP-04 (`express-zone-checker`) Positive & Negative Counterexamples
;; ===========================================================================

(deftest jep04-express-zone-checker-positive-and-negative-test
  (let [chk (exw/express-zone-checker)]

    (testing "ACCEPTS valid A1->A2 expansion, fenced generation commits (including :info), identical AZ-A reads, and AZ-B rejection"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :zone-put :value {:key "k1"}}
                   {:process 0 :type :ok :f :zone-put :value {:key "k1" :object-gen 1 :topology-gen 1 :sha256 "sha1" :length 10 :raw-etag "\"e1\"" :az :az-a :pool :a1 :node "n1"}}
                   {:process 1 :type :invoke :f :expand-zone-pool}
                   {:process 1 :type :ok :f :expand-zone-pool :value {:topology-gen 2 :pools-active [:a1 :a2] :foreign-pools [:b1]}}
                   ;; Write on A2 at topology-gen 2 returns :info and takes effect 1 time
                   {:process 2 :type :invoke :f :zone-put :value {:key "k1" :object-gen 2 :topology-gen 2 :sha256 "sha2"}}
                   {:process 2 :type :info :f :zone-put :value {:key "k1" :object-gen 2 :topology-gen 2 :sha256 "sha2" :az :az-a :pool :a2 :node "n3"}}
                   ;; Stale topology write from rejoining node with topology-gen 1 is properly rejected
                   {:process 3 :type :invoke :f :stale-topo-write :value {:key "k1" :object-gen 1 :topology-gen 1 :sha256 "stale"}}
                   {:process 3 :type :fail :f :stale-topo-write :status 409 :code "StaleTopologyGeneration" :value {:key "k1" :topology-gen 1}}
                   ;; Foreign AZ-B data endpoint rejects AZ-A bucket
                   {:process 4 :type :invoke :f :foreign-zone-op :value {:key "k1" :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b}}
                   {:process 4 :type :fail :f :foreign-zone-op :status 400 :code "WrongZone" :value {:key "k1" :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b}}
                   ;; Final reads across authorized A1 & A2 nodes are identical; B1 rejects
                   {:process 5 :type :invoke :f :zone-final-verify}
                   {:process 5 :type :ok :f :zone-final-verify :value {:node "n1" :az :az-a :pool :a1 :objects {"k1" {:found? true :object-gen 2 :topology-gen 2 :sha256 "sha2" :length 12 :raw-etag "\"e2\""}}}}
                   {:process 6 :type :invoke :f :zone-final-verify}
                   {:process 6 :type :ok :f :zone-final-verify :value {:node "n3" :az :az-a :pool :a2 :objects {"k1" {:found? true :object-gen 2 :topology-gen 2 :sha256 "sha2" :length 12 :raw-etag "\"e2\""}}}}
                   {:process 7 :type :invoke :f :zone-final-verify}
                   {:process 7 :type :ok :f :zone-final-verify :value {:node "n4" :az :az-b :pool :b1 :foreign-rejected? true}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)) (pr-str res))))

    (testing "REJECTS cross-zone write accepted on AZ-B endpoint"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :zone-put :value {:key "k1"}}
                   {:process 0 :type :ok :f :zone-put :value {:key "k1" :object-gen 1 :topology-gen 1 :sha256 "sha1" :az :az-a :node "n1"}}
                   {:process 1 :type :invoke :f :foreign-zone-op :value {:key "k1" :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b}}
                   {:process 1 :type :ok :f :foreign-zone-op :value {:key "k1" :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b :accepted? true}}
                   {:process 2 :type :invoke :f :zone-final-verify}
                   {:process 2 :type :ok :f :zone-final-verify :value {:node "n1" :az :az-a :objects {"k1" {:found? true :object-gen 1 :topology-gen 1 :sha256 "sha1"}}}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :cross-zone-data-accepted (:type %)) (:errors res)))))

    (testing "REJECTS stale topology overwrite and AZ-A cross-node read divergence"
      (let [stale-hist (mk-history
                        [{:process 0 :type :invoke :f :zone-put :value {:key "k1"}}
                         {:process 0 :type :ok :f :zone-put :value {:key "k1" :object-gen 2 :topology-gen 2 :sha256 "sha2" :az :az-a}}
                         {:process 1 :type :invoke :f :stale-topo-write :value {:key "k1"}}
                         {:process 1 :type :ok :f :stale-topo-write :value {:key "k1" :object-gen 3 :topology-gen 1 :sha256 "stale-sha" :az :az-a}}
                         {:process 2 :type :invoke :f :foreign-zone-op}
                         {:process 2 :type :fail :f :foreign-zone-op :status 403}
                         {:process 3 :type :invoke :f :zone-final-verify}
                         {:process 3 :type :ok :f :zone-final-verify :value {:node "n1" :az :az-a :objects {"k1" {:found? true :object-gen 3 :topology-gen 1 :sha256 "stale-sha"}}}}])
            div-hist (mk-history
                      [{:process 0 :type :invoke :f :zone-put :value {:key "k1"}}
                       {:process 0 :type :ok :f :zone-put :value {:key "k1" :object-gen 1 :topology-gen 1 :sha256 "sha1" :az :az-a}}
                       {:process 1 :type :invoke :f :foreign-zone-op}
                       {:process 1 :type :fail :f :foreign-zone-op :status 403}
                       {:process 2 :type :invoke :f :zone-final-verify}
                       {:process 2 :type :ok :f :zone-final-verify :value {:node "n1" :az :az-a :objects {"k1" {:found? true :object-gen 1 :topology-gen 1 :sha256 "sha1"}}}}
                       {:process 3 :type :invoke :f :zone-final-verify}
                       {:process 3 :type :ok :f :zone-final-verify :value {:node "n2" :az :az-a :objects {"k1" {:found? true :object-gen 1 :topology-gen 1 :sha256 "DIFFERENT"}}}}])]
        (is (some #(= :stale-topology-overwrite (:type %)) (:errors (checker/check chk {} stale-hist {}))))
        (is (some #(= :az-a-read-divergence (:type %)) (:errors (checker/check chk {} div-hist {}))))))))

;; ===========================================================================
;; 7. JEP-05 (`express-rolling-checker`) Positive & Negative Counterexamples
;; ===========================================================================

(deftest jep05-express-rolling-checker-positive-and-negative-test
  (let [chk (exw/express-rolling-checker)]

    (testing "ACCEPTS valid rolling upgrade: mixed GP CAS, safe pre-activation rollback, activation, dir writes, refused downgrade, full durability"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "gp0"}}
                   {:process 0 :type :ok :f :gp-cas-commit :value {:key "gp0" :seq 0 :parent-seq nil :sha256 "gp-sha-0" :lineage [0]}}
                   ;; Mixed-version dir-write rejected cleanly before activation
                   {:process 1 :type :invoke :f :dir-write :value {:key "dir0" :cluster-phase :mixed}}
                   {:process 1 :type :fail :f :dir-write :status 403 :code "FeatureNotActivated" :value {:key "dir0" :cluster-phase :mixed}}
                   ;; Pre-activation rollback succeeds cleanly
                   {:process 2 :type :invoke :f :pre-activation-rollback}
                   {:process 2 :type :ok :f :pre-activation-rollback :value {:node "n1" :rolled-back? true :gp-intact? true}}
                   ;; Activate Express capability across all nodes
                   {:process 2 :type :invoke :f :activate-express-capability}
                   {:process 2 :type :ok :f :activate-express-capability :value {:all-nodes-upgraded? true :activated? true}}
                   ;; Post-activation GP CAS + dir writes (including :info GP commit taking effect 1 time)
                   {:process 0 :type :invoke :f :gp-cas-commit :value {:key "gp0"}}
                   {:process 0 :type :info :f :gp-cas-commit :value {:key "gp0" :seq 1 :parent-seq 0 :sha256 "gp-sha-1" :lineage [0 1]}}
                   {:process 3 :type :invoke :f :dir-write :value {:key "dir0"}}
                   {:process 3 :type :ok :f :dir-write :value {:key "dir0" :seq 1 :sha256 "dir-sha-1" :cluster-phase :activated}}
                   ;; Post-activation downgrade attempt refused
                   {:process 4 :type :invoke :f :post-activation-downgrade}
                   {:process 4 :type :fail :f :post-activation-downgrade :status 409 :code "DowngradeForbidden" :value {:node "n2" :downgrade-refused? true :old-node-accepted? false}}
                   ;; Final verify across nodes
                   {:process 5 :type :invoke :f :rolling-final-verify}
                   {:process 5 :type :ok :f :rolling-final-verify :value {:node "n1" :binary-sha256 "newbin" :gp-objects {"gp0" {:found? true :seq 1 :sha256 "gp-sha-1"}} :dir-objects {"dir0" {:found? true :seq 1 :sha256 "dir-sha-1"}}}}
                   {:process 6 :type :invoke :f :rolling-final-verify}
                   {:process 6 :type :ok :f :rolling-final-verify :value {:node "n2" :binary-sha256 "newbin" :gp-objects {"gp0" {:found? true :seq 1 :sha256 "gp-sha-1"}} :dir-objects {"dir0" {:found? true :seq 1 :sha256 "dir-sha-1"}}}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)) (pr-str res))))

    (testing "REJECTS post-activation downgrade accepted (downgrade regression)"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "gp0"}}
                   {:process 0 :type :ok :f :gp-cas-commit :value {:key "gp0" :seq 0 :sha256 "gp-sha-0"}}
                   {:process 1 :type :invoke :f :activate-express-capability}
                   {:process 1 :type :ok :f :activate-express-capability :value {:activated? true}}
                   {:process 2 :type :invoke :f :dir-write :value {:key "dir0"}}
                   {:process 2 :type :ok :f :dir-write :value {:key "dir0" :seq 1 :sha256 "dir-sha-1" :cluster-phase :activated}}
                   {:process 3 :type :invoke :f :post-activation-downgrade}
                   {:process 3 :type :ok :f :post-activation-downgrade :value {:node "n2" :downgrade-refused? false :old-node-accepted? true}}
                   {:process 4 :type :invoke :f :rolling-final-verify}
                   {:process 4 :type :ok :f :rolling-final-verify :value {:node "n1" :binary-sha256 "newbin" :gp-objects {"gp0" {:found? true :seq 0 :sha256 "gp-sha-0"}} :dir-objects {"dir0" {:found? true :seq 1 :sha256 "dir-sha-1"}}}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :post-activation-downgrade-accepted (:type %)) (:errors res)))))

    (testing "REJECTS premature new-format dir write before activation and lost acked write"
      (let [premature-hist (mk-history
                            [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "gp0"}}
                             {:process 0 :type :ok :f :gp-cas-commit :value {:key "gp0" :seq 0 :sha256 "gp-sha-0"}}
                             {:process 1 :type :invoke :f :dir-write :value {:key "dir0"}}
                             {:process 1 :type :ok :f :dir-write :value {:key "dir0" :seq 1 :sha256 "dir-sha-1" :cluster-phase :mixed}}
                             {:process 2 :type :invoke :f :activate-express-capability}
                             {:process 2 :type :ok :f :activate-express-capability :value {:activated? true}}
                             {:process 3 :type :invoke :f :post-activation-downgrade}
                             {:process 3 :type :fail :f :post-activation-downgrade :value {:downgrade-refused? true}}
                             {:process 4 :type :invoke :f :rolling-final-verify}
                             {:process 4 :type :ok :f :rolling-final-verify :value {:node "n1" :gp-objects {"gp0" {:found? true :seq 0 :sha256 "gp-sha-0"}} :dir-objects {"dir0" {:found? true :seq 1 :sha256 "dir-sha-1"}}}}])
            lost-hist (mk-history
                       [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "gp0"}}
                        {:process 0 :type :ok :f :gp-cas-commit :value {:key "gp0" :seq 0 :sha256 "gp-sha-0"}}
                        {:process 1 :type :invoke :f :activate-express-capability}
                        {:process 1 :type :ok :f :activate-express-capability :value {:activated? true}}
                        {:process 2 :type :invoke :f :dir-write :value {:key "dir0"}}
                        {:process 2 :type :ok :f :dir-write :value {:key "dir0" :seq 1 :sha256 "dir-sha-1" :cluster-phase :activated}}
                        {:process 3 :type :invoke :f :post-activation-downgrade}
                        {:process 3 :type :fail :f :post-activation-downgrade :value {:downgrade-refused? true}}
                        {:process 4 :type :invoke :f :rolling-final-verify}
                        {:process 4 :type :ok :f :rolling-final-verify :value {:node "n1" :gp-objects {"gp0" {:found? true :seq 0 :sha256 "gp-sha-0"}} :dir-objects {"dir0" {:found? false}}}}])]
        (is (some #(= :premature-new-format-commit-before-activation (:type %))
                  (:errors (checker/check chk {} premature-hist {}))))
        (is (some #(= :acknowledged-dir-write-lost (:type %))
                  (:errors (checker/check chk {} lost-hist {}))))))))

;; ===========================================================================
;; 8. JEP-06 (`express-mixed-checker`) Positive & Negative Counterexamples
;; ===========================================================================

(deftest jep06-express-mixed-checker-positive-and-negative-test
  (let [chk (exw/express-mixed-checker)
        k1 "jep06-k1"
        k2 "jep06-k2"
        o1-c0 (exw/encode-mixed-chunk "oid-1" 0 0)
        l1-0 (count (.getBytes o1-c0 StandardCharsets/UTF_8))
        o1-c1 (exw/encode-mixed-chunk "oid-1" 1 l1-0)
        l1-1 (count (.getBytes o1-c1 StandardCharsets/UTF_8))
        o2-c0 (exw/encode-mixed-chunk "oid-2" 0 0)
        l2-0 (count (.getBytes o2-c0 StandardCharsets/UTF_8))
        o2-c1 (exw/encode-mixed-chunk "oid-2" 1 l2-0)
        l2-1 (count (.getBytes o2-c1 StandardCharsets/UTF_8))]

    (testing "parse-mixed-stream detects cross-generation contamination at byte level"
      (let [clean (exw/parse-mixed-stream (str o1-c0 o1-c1))
            tainted (exw/parse-mixed-stream (str o2-c0 (exw/encode-mixed-chunk "oid-1" 1 l2-0)))]
        (is (true? (:ok? clean)))
        (is (= "oid-1" (:object-id clean)))
        (is (= [0 1] (:chunk-seqs clean)))
        (is (false? (:ok? tainted)))
        (is (= :cross-generation-mutation (:reason tainted)))))

    (testing "ACCEPTS valid create -> append -> failed cond-delete -> rename -> delete -> recreate -> :info append (1-effect) -> final reads"
      (let [hist (mk-history
                  [;; Create oid-1 at k1
                   {:process 0 :type :invoke :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :if-none-match "*"}}
                   {:process 0 :type :ok :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :raw-etag "\"e1\"" :if-none-match "*"}}
                   ;; Append chunk 1 to oid-1
                   {:process 0 :type :invoke :f :mixed-append :value {:key k1 :target-object-id "oid-1" :chunk-seq 1 :write-offset-bytes l1-0 :payload-len l1-1}}
                   {:process 0 :type :ok :f :mixed-append :value {:key k1 :target-object-id "oid-1" :chunk-seq 1 :write-offset-bytes l1-0 :payload-len l1-1 :raw-etag "\"e2\""}}
                   ;; Failed conditional delete (wrong size) leaves state untouched!
                   {:process 1 :type :invoke :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size 9999 :cond-if-match "\"wrong\""}}
                   {:process 1 :type :fail :f :mixed-cond-delete :status 412 :code "PreconditionFailed" :value {:key k1 :target-object-id "oid-1" :cond-size 9999}}
                   ;; Read confirms oid-1 intact with [0 1]
                   {:process 2 :type :invoke :f :mixed-read :value {:key k1}}
                   {:process 2 :type :ok :f :mixed-read :value {:key k1 :found? true :object-id "oid-1" :chunk-seqs [0 1] :length (+ l1-0 l1-1)}}
                   ;; Rename k1 -> k2 preserves oid-1
                   {:process 0 :type :invoke :f :mixed-rename :value {:src k1 :dst k2 :expected-object-id "oid-1" :if-none-match "*"}}
                   {:process 0 :type :ok :f :mixed-rename :value {:src k1 :dst k2 :expected-object-id "oid-1" :if-none-match "*"}}
                   ;; Conditional delete of oid-1 at k2 with matching size succeeds
                   {:process 1 :type :invoke :f :mixed-cond-delete :value {:key k2 :target-object-id "oid-1" :cond-size (+ l1-0 l1-1) :cond-if-match "\"e2\""}}
                   {:process 1 :type :ok :f :mixed-cond-delete :value {:key k2 :target-object-id "oid-1" :cond-size (+ l1-0 l1-1) :cond-if-match "\"e2\""}}
                   ;; Recreate k2 with new generation oid-2
                   {:process 3 :type :invoke :f :mixed-create :value {:key k2 :object-id "oid-2" :payload-len l2-0 :if-none-match "*"}}
                   {:process 3 :type :ok :f :mixed-create :value {:key k2 :object-id "oid-2" :payload-len l2-0 :raw-etag "\"e3\"" :if-none-match "*"}}
                   ;; Indeterminate :info append to oid-2 (commits 1 time!)
                   {:process 4 :type :invoke :f :mixed-append :value {:key k2 :target-object-id "oid-2" :chunk-seq 1 :write-offset-bytes l2-0 :payload-len l2-1}}
                   {:process 4 :type :info :f :mixed-append :value {:key k2 :target-object-id "oid-2" :chunk-seq 1 :write-offset-bytes l2-0 :payload-len l2-1}}
                   ;; Final reads across nodes agree: k1 absent, k2 holds oid-2 [0 1]
                   {:process 5 :type :invoke :f :mixed-final-read :value {:key k1}}
                   {:process 5 :type :ok :f :mixed-final-read :value {:node "n1" :key k1 :found? false}}
                   {:process 6 :type :invoke :f :mixed-final-read :value {:key k2}}
                   {:process 6 :type :ok :f :mixed-final-read :value {:node "n1" :key k2 :found? true :object-id "oid-2" :chunk-seqs [0 1] :length (+ l2-0 l2-1) :sha256 (s3/sha256-hex (str o2-c0 o2-c1))}}
                   {:process 7 :type :invoke :f :mixed-final-read :value {:key k2}}
                   {:process 7 :type :ok :f :mixed-final-read :value {:node "n2" :key k2 :found? true :object-id "oid-2" :chunk-seqs [0 1] :length (+ l2-0 l2-1) :sha256 (s3/sha256-hex (str o2-c0 o2-c1))}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)) (pr-str res))
        (is (true? (get-in res [:linearizable :valid?])))))

    (testing "REJECTS stale-generation append mutating a recreated generation at the same key"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0}}
                   {:process 0 :type :ok :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :raw-etag "\"e1\""}}
                   {:process 1 :type :invoke :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size l1-0 :cond-if-match "\"e1\""}}
                   {:process 1 :type :ok :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size l1-0 :cond-if-match "\"e1\""}}
                   {:process 2 :type :invoke :f :mixed-create :value {:key k1 :object-id "oid-2" :payload-len l2-0}}
                   {:process 2 :type :ok :f :mixed-create :value {:key k1 :object-id "oid-2" :payload-len l2-0 :raw-etag "\"e2\""}}
                   ;; Stale append targeting old oid-1 erroneously succeeds on oid-2!
                   {:process 3 :type :invoke :f :mixed-append :value {:key k1 :target-object-id "oid-1" :chunk-seq 1 :write-offset-bytes l2-0 :payload-len l1-1}}
                   {:process 3 :type :ok :f :mixed-append :value {:key k1 :target-object-id "oid-1" :chunk-seq 1 :write-offset-bytes l2-0 :payload-len l1-1}}
                   {:process 4 :type :invoke :f :mixed-final-read :value {:key k1}}
                   {:process 4 :type :ok :f :mixed-final-read :value {:node "n1" :key k1 :found? true :object-id "oid-2" :chunk-seqs [0 1] :length (+ l2-0 l1-1)}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (false? (get-in res [:linearizable :valid?])))))

    (testing "REJECTS failed conditional delete accidentally removing object state"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0}}
                   {:process 0 :type :ok :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :raw-etag "\"e1\""}}
                   ;; Conditional delete FAILS (412)...
                   {:process 1 :type :invoke :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size 9999}}
                   {:process 1 :type :fail :f :mixed-cond-delete :status 412 :code "PreconditionFailed" :value {:key k1 :target-object-id "oid-1" :cond-size 9999}}
                   ;; ...yet the subsequent read sees the object GONE!
                   {:process 2 :type :invoke :f :mixed-final-read :value {:key k1}}
                   {:process 2 :type :ok :f :mixed-final-read :value {:node "n1" :key k1 :found? false}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (true? (:possible-failed-delete-mutation? (first (:errors res)))))))

    (testing "ACCEPTS :info append and :info cond-delete taking effect 0 times, and REJECTS deleted generation resurrection + cross-gen payload corruption"
      (let [zero-effect-hist
            (mk-history
             [{:process 0 :type :invoke :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :if-none-match "*"}}
              {:process 0 :type :ok :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :raw-etag "\"e1\"" :if-none-match "*"}}
              ;; :info append with partial invoke value takes effect 0 times
              {:process 1 :type :invoke :f :mixed-append :value {:key k1}}
              {:process 1 :type :info :f :mixed-append :value {:key k1 :target-object-id "oid-1" :chunk-seq 1 :write-offset-bytes l1-0 :payload-len l1-1}}
              ;; :info delete takes effect 0 times
              {:process 2 :type :invoke :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size l1-0 :cond-if-match "\"e1\""}}
              {:process 2 :type :info :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size l1-0 :cond-if-match "\"e1\""}}
              ;; Final reads still see oid-1 with only chunk [0]
              {:process 3 :type :invoke :f :mixed-final-read :value {:key k1}}
              {:process 3 :type :ok :f :mixed-final-read :value {:node "n1" :key k1 :found? true :object-id "oid-1" :chunk-seqs [0] :length l1-0 :sha256 (s3/sha256-hex o1-c0)}}
              {:process 4 :type :invoke :f :mixed-final-read :value {:key k1}}
              {:process 4 :type :ok :f :mixed-final-read :value {:node "n2" :key k1 :found? true :object-id "oid-1" :chunk-seqs [0] :length l1-0 :sha256 (s3/sha256-hex o1-c0)}}])
            resurrect-hist
            (mk-history
             [{:process 0 :type :invoke :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0}}
              {:process 0 :type :ok :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :raw-etag "\"e1\""}}
              {:process 1 :type :invoke :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size l1-0 :cond-if-match "\"e1\""}}
              {:process 1 :type :ok :f :mixed-cond-delete :value {:key k1 :target-object-id "oid-1" :cond-size l1-0 :cond-if-match "\"e1\""}}
              {:process 2 :type :invoke :f :mixed-final-read :value {:key k1}}
              {:process 2 :type :ok :f :mixed-final-read :value {:node "n1" :key k1 :found? true :object-id "oid-1" :chunk-seqs [0] :length l1-0}}])
            corrupt-hist
            (mk-history
             [{:process 0 :type :invoke :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0}}
              {:process 0 :type :ok :f :mixed-create :value {:key k1 :object-id "oid-1" :payload-len l1-0 :raw-etag "\"e1\""}}
              {:process 1 :type :invoke :f :mixed-read :value {:key k1}}
              {:process 1 :type :ok :f :mixed-read :value (exw/parse-mixed-stream (str o2-c0 (exw/encode-mixed-chunk "oid-1" 1 l2-0)))}])]
        (is (true? (:valid? (checker/check chk {} zero-effect-hist {}))))
        (is (false? (:valid? (checker/check chk {} resurrect-hist {}))))
        (let [cr (checker/check chk {} corrupt-hist {})]
          (is (false? (:valid? cr)))
          (is (some #(= :stale-generation-mutation (:type %)) (:errors cr))))))))

;; ===========================================================================
;; 9. Additional Adversarial Edge Cases (Error Redaction, Missing 4-Fields,
;;    Metadata Mutation, All-Deny Recovery, 500 Spikes, Cert-Verdict Parity)
;; ===========================================================================

(deftest adversarial-edge-cases-and-redaction-wire-test
  (testing "CreateSession rejects missing credential field and scrubs echoed secrets from error bodies"
    (let [raw-tok "ECHOED_SECRET_TOKEN_XYZ987654"]
      (with-express-server
        (fn [exchange {:keys [query]} _]
          (if (= "session=" query)
            ;; Missing <SessionToken>
            (send-xml! exchange 200
                       "<CreateSessionResult><Credentials><AccessKeyId>AK</AccessKeyId><SecretAccessKey>SK</SecretAccessKey><Expiration>2026-12-13T12:00:00Z</Expiration></Credentials></CreateSessionResult>")
            ;; Echoes token in error message
            (send-xml! exchange 403
                       (str "<Error><Code>AccessDenied</Code><Message>Rejected token " raw-tok " Signature=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef</Message></Error>"))))
        (fn [endpoint _]
          (let [client (ex/make-client {:endpoint endpoint :scheme "http"
                                        :bucket "b--use1-az4--x-s3" :zone-id "use1-az4"
                                        :access-key "ak" :secret-key "sk"
                                        :session-provider (ex/make-fixed-session-provider
                                                           {:initial-session {:access-key-id "tmp-ak"
                                                                              :secret-access-key "tmp-sk"
                                                                              :session-token raw-tok
                                                                              :expiration (.plusSeconds (Instant/now) 300)
                                                                              :expiration-ms (+ (System/currentTimeMillis) 300000)}})})]
            (try
              (is (thrown-with-msg? clojure.lang.ExceptionInfo #"4 required credential fields"
                                    (ex/create-session! (assoc client :bucket "b--use1-az4--x-s3" :zone-id "use1-az4"))))
              (let [err (try (ex/put-object! client "b--use1-az4--x-s3" "k" "v")
                             nil
                             (catch Throwable e (ex/classify-error e)))]
                (is (= 403 (:status err)))
                (is (not (str/includes? (:message err) raw-tok)))
                (is (empty? (ex/find-secret-leaks err [raw-tok "tmp-sk" "sk"]))))
              (finally (ex/close-client! client))))))))

  (testing "JEP-02 rejects ETag mutation across rename and truncated LIST; JEP-03 rejects all-deny recovery; JEP-05 rejects 500 spikes & rollback failure"
    (let [rn-chk (exw/express-rename-checker #{"ren-a" "ren-b"})
          ab-v (let [b {:src "ren-a" :dst "ren-b" :client-token "t1"}] (assoc b :params-hash (exw/rename-params-hash b)))
          etag-mutated (mk-history
                        [{:process 0 :type :invoke :f :rename-seed :value {:key "ren-a" :id "o1"}}
                         {:process 0 :type :ok :f :rename-seed :value {:key "ren-a" :id "o1" :sha256 "s1" :raw-etag "\"orig-etag\"" :last-modified "lm1"}}
                         {:process 1 :type :invoke :f :rename-ab :value ab-v}
                         {:process 1 :type :ok :f :rename-ab :value ab-v}
                         {:process 2 :type :invoke :f :rename-final-read :value {:key "ren-b"}}
                         {:process 2 :type :ok :f :rename-final-read :value {:node "n1" :key "ren-b" :found? true :id "o1" :sha256 "s1" :raw-etag "\"MUTATED-ETAG\"" :last-modified "lm1"}}
                         {:process 3 :type :invoke :f :rename-final-list :value {:prefix "ren-"}}
                         {:process 3 :type :ok :f :rename-final-list :value {:node "n1" :keys ["ren-b"] :truncated? false :single-page? true}}])
          sess-chk (exw/express-session-expiry-checker)
          all-deny (mk-history
                    [{:process 0 :type :invoke :f :issue-session :invoke-ms 1000}
                     {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :has-all-4-fields? true :issued-at-ms 1000 :expiration-ms 301000}}
                     {:process 1 :type :invoke :f :revoke-policy :invoke-ms 2000}
                     {:process 1 :type :ok :f :revoke-policy :value {:target-fingerprint "fp1" :revoke-confirmed-ms 2500}}
                     {:process 2 :type :invoke :f :stale-op :invoke-ms 3000 :value {:session-fingerprint "fp1"}}
                     {:process 2 :type :fail :f :stale-op :status 403}
                     {:process 3 :type :invoke :f :refresh-op :invoke-ms 4000 :value {:phase :recovery}}
                     {:process 3 :type :fail :f :refresh-op :status 403 :value {:phase :recovery}}])
          roll-chk (exw/express-rolling-checker)
          http500-hist (mk-history
                        [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "gp0"}}
                         {:process 0 :type :ok :f :gp-cas-commit :value {:key "gp0" :seq 0 :sha256 "s0"}}
                         {:process 1 :type :invoke :f :gp-cas-read :value {:key "gp0"}}
                         {:process 1 :type :fail :f :gp-cas-read :status 500 :code "InternalError" :error [:indeterminate 500 "InternalError" "rpc boom"]}
                         {:process 2 :type :invoke :f :activate-express-capability}
                         {:process 2 :type :ok :f :activate-express-capability :value {:activated? true}}
                         {:process 3 :type :invoke :f :dir-write :value {:key "d0"}}
                         {:process 3 :type :ok :f :dir-write :value {:key "d0" :seq 1 :sha256 "ds1" :cluster-phase :activated}}
                         {:process 4 :type :invoke :f :post-activation-downgrade}
                         {:process 4 :type :fail :f :post-activation-downgrade :value {:downgrade-refused? true}}
                         {:process 5 :type :invoke :f :rolling-final-verify}
                         {:process 5 :type :ok :f :rolling-final-verify :value {:node "n1" :gp-objects {"gp0" {:found? true :seq 0 :sha256 "s0"}} :dir-objects {"d0" {:found? true :seq 1 :sha256 "ds1"}}}}])]
      (is (false? (:valid? (checker/check rn-chk {} etag-mutated {}))))
      (let [sr (checker/check sess-chk {} all-deny {})]
        (is (false? (:valid? sr)))
        (is (some #(= :recovery-availability-failed (:type %)) (:errors sr))))
      (let [rr (checker/check roll-chk {} http500-hist {})]
        (is (false? (:valid? rr)))
        (is (some #(= :mixed-version-http-500 (:type %)) (:errors rr))))))

  (testing "cert-verdict seamlessly recognizes Elle (:elle) from express-append and Knossos (:linearizable) from express-rename"
    (let [tmp (.toFile (java.nio.file.Files/createTempDirectory "jepsen-express-cv-" (into-array java.nio.file.attribute.FileAttribute [])))]
      (try
        (let [f1 (java.io.File. tmp "rustfs-4x4-express-append/results.edn")
              f2 (java.io.File. tmp "rustfs-4x4-express-rename/results.edn")]
          (.mkdirs (.getParentFile f1))
          (.mkdirs (.getParentFile f2))
          (spit f1 (pr-str {:valid? true
                            :stats {:valid? true :count 20 :ok-count 15}
                            :workload {:valid? true :elle {:valid? true}}}))
          (spit f2 (pr-str {:valid? true
                            :stats {:valid? true :count 20 :ok-count 15}
                            :workload {:valid? true :linearizable {:valid? true :analyzer :linear}}}))
          (let [v (cv/build-cert-verdict {:inputs [(.getPath tmp)]
                                          :expected-workloads ["express-append" "express-rename"]})]
            (is (= "PASS" (get v "status")))
            (is (true? (get-in v ["metrics" "elle_valid"])))
            (is (true? (get-in v ["metrics" "knossos_valid"])))
            (is (= ["express-append" "express-rename"]
                   (get-in v ["metrics" "workloads_executed"])))))
        (finally
          (doseq [f (reverse (file-seq tmp))] (.delete f)))))))
