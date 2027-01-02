(ns rustfs.jepsen.express-workloads-test
  "Comprehensive unit tests, live HTTP wire-protocol tests, and positive +
  negative counterexample proofs for the S3 Express client (`s3-express`) and
  all 6 mandatory S3 Express Jepsen workloads & checkers (`JEP-01..JEP-06`)."
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as tools-cli]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.cert-verdict :as cv]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.express-workloads :as exw]
            [rustfs.jepsen.nemesis :as rnem]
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
             (ex/regional-control-host "us-east-1" "amazonaws.com")))
      (is (= "123456789012" ex/default-account-id))
      (is (= "arn:aws:s3express:us-east-1:123456789012:bucket/jepsen--use1-az4--x-s3"
             (ex/express-bucket-arn "us-east-1" ex/default-account-id b))))))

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
              (is (= "/app.log" (get-in r-rename [:headers "x-amz-rename-source"])))
              (is (not (str/includes? (get-in r-rename [:headers "x-amz-rename-source"]) bucket)))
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

    (testing "ACCEPTS valid lifecycle: non-root principals, separate post-revoke & post-TTL rejections, >=2 renewals, ReadOnly enforcement, completed restoration boundary, and exact per-node recovery"
      (let [opts {:nodes ["n1" "n2"]}
            hist (mk-history
                  [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                   {:process 0 :type :ok :f :issue-session
                    :value {:session-fingerprint "abc123def456" :has-all-4-fields? true
                            :principal "jep03-stale-user" :principal-is-root? false
                            :ttl-principal "jep03-refresh-user" :ttl-session-fingerprint "ttl111222333"
                            :ttl-expiration-ms exp :issued-at-ms t0 :expiration-ms exp :mode "ReadWrite"}}
                   ;; Before revocation & expiry -> stale op succeeds
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 10000) :value {:session-fingerprint "abc123def456" :principal "jep03-stale-user"}}
                   {:process 1 :type :ok :f :stale-op :value {:session-fingerprint "abc123def456" :principal "jep03-stale-user" :principal-is-root? false :node "n1"}}
                   ;; Active auto-refresh ops showing >= 2 renewals across distinct fingerprints
                   {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ t0 15000) :value {:phase :active}}
                   {:process 3 :type :ok :f :refresh-op :value {:phase :active :principal "jep03-refresh-user" :principal-is-root? false :refreshed? false :refresh-count 1 :session-fingerprint "rfp-1" :node "n1"}}
                   {:process 4 :type :invoke :f :readonly-op :invoke-ms (+ t0 20000)}
                   {:process 4 :type :ok :f :readonly-op :value {:principal "jep03-readonly-user" :principal-is-root? false :read-ok? true :write-denied? true :write-accepted? false :write-status 403}}
                   ;; Revoke stale-user via IAM disable + deny policy at t0+60s (before TTL expiry!)
                   {:process 2 :type :invoke :f :revoke-policy :invoke-ms (+ t0 59000)}
                   {:process 2 :type :ok :f :revoke-policy
                    :value {:target-principal "jep03-stale-user" :target-fingerprint "abc123def456"
                            :revoke-start-ms (+ t0 59000) :revoke-confirmed-ms (+ t0 60000)}}
                   ;; Post-revocation stale op rejected (403) while still inside TTL
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 65000) :value {:session-fingerprint "abc123def456" :principal "jep03-stale-user"}}
                   {:process 1 :type :fail :f :stale-op :status 403 :code "AccessDenied" :value {:session-fingerprint "abc123def456" :principal "jep03-stale-user" :node "n2"}}
                   ;; Auto-refresh renewal #1
                   {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ t0 280000) :value {:phase :active}}
                   {:process 3 :type :ok :f :refresh-op :value {:phase :active :principal "jep03-refresh-user" :principal-is-root? false :refreshed? true :refresh-count 2 :session-fingerprint "rfp-2" :node "n2"}}
                   ;; Partitioned stale node also fails closed
                   {:process :nemesis :type :info :f :start-partition}
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ t0 290000) :value {:session-fingerprint "abc123def456" :principal "jep03-stale-user" :node-partitioned? true}}
                   {:process 1 :type :fail :f :stale-op :status 403 :code "AccessDenied" :value {:session-fingerprint "abc123def456" :principal "jep03-stale-user" :node-partitioned? true :node "n3"}}
                   {:process :nemesis :type :info :f :stop-partition}
                   ;; Post-TTL expiry stale op on UNREVOKED refresh-user pinned token rejected (ExpiredToken)
                   {:process 1 :type :invoke :f :stale-op :invoke-ms (+ exp 5000) :value {:session-fingerprint "ttl111222333" :principal "jep03-refresh-user" :stale-kind :ttl}}
                   {:process 1 :type :fail :f :stale-op :status 400 :code "ExpiredToken" :value {:session-fingerprint "ttl111222333" :principal "jep03-refresh-user" :stale-kind :ttl}}
                   ;; Completed restoration boundary before final per-node recovery probes
                   {:process 2 :type :invoke :f :restore-policy :invoke-ms (+ exp 8000)}
                   {:process 2 :type :ok :f :restore-policy
                    :value {:restored? true :target-principal "jep03-stale-user" :node "n1" :restore-confirmed-ms (+ exp 8500)}}
                   ;; Auto-refresh renewal #2 in recovery succeeds on every configured node (n1 and n2)
                   {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ exp 10000) :value {:phase :recovery}}
                   {:process 3 :type :ok :f :refresh-op :value {:phase :recovery :principal "jep03-refresh-user" :principal-is-root? false :refreshed? true :refresh-count 3 :session-fingerprint "rfp-3" :node "n1"}}
                   {:process 4 :type :invoke :f :refresh-op :invoke-ms (+ exp 11000) :value {:phase :recovery}}
                   {:process 4 :type :ok :f :refresh-op :value {:phase :recovery :principal "jep03-refresh-user" :principal-is-root? false :refreshed? true :refresh-count 3 :session-fingerprint "rfp-3" :node "n2"}}])
            res (checker/check chk opts hist {})]
        (is (true? (:valid? res)) (pr-str res))
        (is (= ["n1" "n2"] (:recovery-nodes res)))
        (is (= 1 (:restorations-confirmed res)))
        (is (>= (:post-revocation-stale-rejections res) 1))
        (is (>= (:post-ttl-stale-rejections res) 1))
        (is (>= (:auto-refresh-renewals res) 2))
        ;; Negative controls: missing expected nodes, missing restoration boundary, missing positive :restored? boolean, missing node, or duplicate node -> :unknown
        (is (= :unknown (:valid? (checker/check chk {} hist {}))))
        (is (= :unknown (:valid? (checker/check chk opts (vec (remove #(= :restore-policy (:f %)) hist)) {}))))
        (let [missing-bool-hist (mapv #(if (and (= :restore-policy (:f %)) (= :ok (:type %)))
                                         (update % :value dissoc :restored?)
                                         %)
                                      hist)]
          (is (= :unknown (:valid? (checker/check chk opts missing-bool-hist {})))))
        (is (= :unknown (:valid? (checker/check chk opts (vec (remove #(and (= :refresh-op (:f %)) (= 4 (:process %))) hist)) {}))))
        (let [dup-node-hist (mapv #(if (and (= :refresh-op (:f %)) (= 4 (:process %)) (= :ok (:type %)))
                                     (assoc-in % [:value :node] "n1")
                                     %)
                                  hist)]
          (is (= :unknown (:valid? (checker/check chk opts dup-node-hist {})))))))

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
  (let [chk (exw/express-zone-checker)
        f1 (exw/encode-append-chunk 1 0)
        l1 (count (.getBytes f1 StandardCharsets/UTF_8))
        p1 (exw/parse-append-stream f1)]

    (testing "ACCEPTS valid A1->A2 expansion, fenced put/append/rename (including :info), honest single-request AZ-A reads & single-page LIST, and HTTP 4xx AZ-B rejections"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :zone-put :value {:key "jep04-put-0"}}
                   {:process 0 :type :ok :f :zone-put :value {:key "jep04-put-0" :object-gen 1 :topology-gen 1 :sha256 "sha1" :length 10 :raw-etag "\"e1\"" :az :az-a :pool :a1 :node "n1"}}
                   {:process 0 :type :invoke :f :zone-put :value {:key "jep04-ren-a"}}
                   {:process 0 :type :ok :f :zone-put :value {:key "jep04-ren-a" :object-gen 1 :topology-gen 1 :sha256 "rsha1" :length 10 :raw-etag "\"re1\"" :az :az-a :pool :a1 :node "n1"}}
                   {:process 1 :type :invoke :f :expand-zone-pool :value {:target-pools 2}}
                   {:process 1 :type :ok :f :expand-zone-pool :value {:expanded? true :topology-gen 2 :before-pools 1 :after-pools 2 :pools-active [:a1 :a2] :foreign-pools [:b1]}}
                   ;; Fenced write on A2 at topology-gen 2 returns :info and takes effect 1 time
                   {:process 2 :type :invoke :f :zone-put :value {:key "jep04-put-0" :object-gen 2 :topology-gen 2 :sha256 "sha2"}}
                   {:process 2 :type :info :f :zone-put :value {:key "jep04-put-0" :object-gen 2 :topology-gen 2 :sha256 "sha2" :az :az-a :pool :a2 :node "n3"}}
                   ;; Fenced :zone-append on A2
                   {:process 2 :type :invoke :f :zone-append :value {:key "jep04-append-0" :chunk-id 1 :write-offset-bytes 0 :payload-len l1}}
                   {:process 2 :type :ok :f :zone-append :value {:key "jep04-append-0" :chunk-id 1 :write-offset-bytes 0 :payload-len l1 :expected-new-size l1 :topology-gen 2 :az :az-a :pool :a2 :node "n3"}}
                   ;; Atomic :zone-rename jep04-ren-a -> jep04-ren-b
                   {:process 2 :type :invoke :f :zone-rename :value {:src "jep04-ren-a" :dst "jep04-ren-b" :client-token "ztok-1"}}
                   {:process 2 :type :ok :f :zone-rename :value {:key "jep04-ren-b" :src "jep04-ren-a" :dst "jep04-ren-b" :client-token "ztok-1" :topology-gen 2 :az :az-a :pool :a2 :node "n3"}}
                   ;; Stale topology write rejected
                   {:process 3 :type :invoke :f :stale-topo-write :value {:key "jep04-put-0" :object-gen 1 :topology-gen 1 :sha256 "stale"}}
                   {:process 3 :type :fail :f :stale-topo-write :status 412 :code "PreconditionFailed" :value {:key "jep04-put-0" :topology-gen 1}}
                   ;; Foreign AZ-B probes (CreateSession + AZ-A token on AZ-B) rejected with HTTP 400
                   {:process 4 :type :invoke :f :foreign-zone-op :value {:key "jep04-put-0" :probe-kind :create-session-foreign-zone :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b}}
                   {:process 4 :type :fail :f :foreign-zone-op :status 400 :code "InvalidRequest" :value {:key "jep04-put-0" :probe-kind :create-session-foreign-zone :foreign-rejected? true :http-rejected? true}}
                   {:process 4 :type :invoke :f :zone-final-foreign-probe :value {:key "jep04-put-0" :probe-kind :az-a-session-on-az-b :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b}}
                   {:process 4 :type :fail :f :zone-final-foreign-probe :status 400 :code "InvalidRequest" :value {:key "jep04-put-0" :probe-kind :az-a-session-on-az-b :foreign-rejected? true :http-rejected? true}}
                   ;; Honest single-request per-key final reads across A1 & A2 nodes are identical
                   {:process 5 :type :invoke :f :zone-final-read :value {:key "jep04-put-0"}}
                   {:process 5 :type :ok :f :zone-final-read :value {:node "n1" :az :az-a :pool :a1 :key "jep04-put-0" :found? true :object-gen 2 :topology-gen 2 :sha256 "sha2" :length 12 :raw-etag "\"e2\""}}
                   {:process 6 :type :invoke :f :zone-final-read :value {:key "jep04-put-0"}}
                   {:process 6 :type :ok :f :zone-final-read :value {:node "n3" :az :az-a :pool :a2 :key "jep04-put-0" :found? true :object-gen 2 :topology-gen 2 :sha256 "sha2" :length 12 :raw-etag "\"e2\""}}
                   {:process 5 :type :invoke :f :zone-final-read :value {:key "jep04-append-0"}}
                   {:process 5 :type :ok :f :zone-final-read :value {:node "n1" :az :az-a :pool :a1 :key "jep04-append-0" :found? true :kind :append :length l1 :chunks (:chunks p1) :chunk-ids [1] :sha256 (s3/sha256-hex f1)}}
                   {:process 6 :type :invoke :f :zone-final-read :value {:key "jep04-append-0"}}
                   {:process 6 :type :ok :f :zone-final-read :value {:node "n3" :az :az-a :pool :a2 :key "jep04-append-0" :found? true :kind :append :length l1 :chunks (:chunks p1) :chunk-ids [1] :sha256 (s3/sha256-hex f1)}}
                   ;; Honest single-page LIST across A1 & A2 sees strictly one rename key (jep04-ren-b)
                   {:process 5 :type :invoke :f :zone-final-list :value {:prefix "jep04-"}}
                   {:process 5 :type :ok :f :zone-final-list :value {:node "n1" :az :az-a :pool :a1 :keys ["jep04-append-0" "jep04-put-0" "jep04-ren-b"] :truncated? false :single-page? true}}
                   {:process 6 :type :invoke :f :zone-final-list :value {:prefix "jep04-"}}
                   {:process 6 :type :ok :f :zone-final-list :value {:node "n3" :az :az-a :pool :a2 :keys ["jep04-append-0" "jep04-put-0" "jep04-ren-b"] :truncated? false :single-page? true}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)) (pr-str res))
        (is (= 1 (:ok-zone-appends res)))
        (is (= 1 (:ok-zone-renames res)))
        (is (= 2 (:foreign-rejections res)))))

    (testing "REJECTS cross-zone write accepted on AZ-B endpoint"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :zone-put :value {:key "jep04-put-0"}}
                   {:process 0 :type :ok :f :zone-put :value {:key "jep04-put-0" :object-gen 1 :topology-gen 1 :sha256 "sha1" :az :az-a :node "n1"}}
                   {:process 1 :type :invoke :f :foreign-zone-op :value {:key "jep04-put-0" :probe-kind :az-a-session-on-az-b :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b}}
                   {:process 1 :type :ok :f :foreign-zone-op :value {:key "jep04-put-0" :probe-kind :az-a-session-on-az-b :target-bucket "b--use1-az4--x-s3" :endpoint-az :az-b :accepted? true}}
                   {:process 2 :type :invoke :f :zone-final-read :value {:key "jep04-put-0"}}
                   {:process 2 :type :ok :f :zone-final-read :value {:node "n1" :az :az-a :key "jep04-put-0" :found? true :object-gen 1 :topology-gen 1 :sha256 "sha1"}}
                   {:process 2 :type :invoke :f :zone-final-list :value {:prefix "jep04-"}}
                   {:process 2 :type :ok :f :zone-final-list :value {:node "n1" :az :az-a :keys ["jep04-put-0"] :truncated? false :single-page? true}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :cross-zone-data-accepted (:type %)) (:errors res)))))

    (testing "REJECTS stale topology overwrite, AZ-A cross-node read divergence, and split-brain rename LIST"
      (let [stale-hist (mk-history
                        [{:process 0 :type :invoke :f :zone-put :value {:key "jep04-put-0"}}
                         {:process 0 :type :ok :f :zone-put :value {:key "jep04-put-0" :object-gen 2 :topology-gen 2 :sha256 "sha2" :az :az-a}}
                         {:process 1 :type :invoke :f :stale-topo-write :value {:key "jep04-put-0"}}
                         {:process 1 :type :ok :f :stale-topo-write :value {:key "jep04-put-0" :object-gen 3 :topology-gen 1 :sha256 "stale-sha" :az :az-a}}
                         {:process 2 :type :invoke :f :foreign-zone-op}
                         {:process 2 :type :fail :f :foreign-zone-op :status 400}
                         {:process 3 :type :invoke :f :zone-final-read :value {:key "jep04-put-0"}}
                         {:process 3 :type :ok :f :zone-final-read :value {:node "n1" :az :az-a :key "jep04-put-0" :found? true :object-gen 3 :topology-gen 1 :sha256 "stale-sha"}}
                         {:process 3 :type :invoke :f :zone-final-list :value {:prefix "jep04-"}}
                         {:process 3 :type :ok :f :zone-final-list :value {:node "n1" :az :az-a :keys ["jep04-put-0"] :truncated? false}}])
            div-hist (mk-history
                      [{:process 0 :type :invoke :f :zone-put :value {:key "jep04-put-0"}}
                       {:process 0 :type :ok :f :zone-put :value {:key "jep04-put-0" :object-gen 1 :topology-gen 1 :sha256 "sha1" :az :az-a}}
                       {:process 1 :type :invoke :f :foreign-zone-op}
                       {:process 1 :type :fail :f :foreign-zone-op :status 400}
                       {:process 2 :type :invoke :f :zone-final-read :value {:key "jep04-put-0"}}
                       {:process 2 :type :ok :f :zone-final-read :value {:node "n1" :az :az-a :key "jep04-put-0" :found? true :object-gen 1 :topology-gen 1 :sha256 "sha1"}}
                       {:process 3 :type :invoke :f :zone-final-read :value {:key "jep04-put-0"}}
                       {:process 3 :type :ok :f :zone-final-read :value {:node "n2" :az :az-a :key "jep04-put-0" :found? true :object-gen 1 :topology-gen 1 :sha256 "DIFFERENT"}}
                       {:process 2 :type :invoke :f :zone-final-list :value {:prefix "jep04-"}}
                       {:process 2 :type :ok :f :zone-final-list :value {:node "n1" :az :az-a :keys ["jep04-put-0"] :truncated? false}}])
            split-list-hist (mk-history
                             [{:process 0 :type :invoke :f :zone-put :value {:key "jep04-ren-a"}}
                              {:process 0 :type :ok :f :zone-put :value {:key "jep04-ren-a" :object-gen 1 :topology-gen 1 :sha256 "rsha" :az :az-a}}
                              {:process 1 :type :invoke :f :foreign-zone-op}
                              {:process 1 :type :fail :f :foreign-zone-op :status 400}
                              {:process 2 :type :invoke :f :zone-final-read :value {:key "jep04-ren-a"}}
                              {:process 2 :type :ok :f :zone-final-read :value {:node "n1" :az :az-a :key "jep04-ren-a" :found? true :object-gen 1 :topology-gen 1 :sha256 "rsha"}}
                              {:process 2 :type :invoke :f :zone-final-list :value {:prefix "jep04-"}}
                              {:process 2 :type :ok :f :zone-final-list :value {:node "n1" :az :az-a :keys ["jep04-ren-a" "jep04-ren-b"] :truncated? false}}])]
        (is (some #(= :stale-topology-overwrite (:type %)) (:errors (checker/check chk {} stale-hist {}))))
        (is (some #(= :az-a-read-divergence (:type %)) (:errors (checker/check chk {} div-hist {}))))
        (is (some #(= :zone-rename-list-split-brain (:type %)) (:errors (checker/check chk {} split-list-hist {}))))))))

;; ===========================================================================
;; 7. JEP-05 (`express-rolling-checker`) Positive & Negative Counterexamples
;; ===========================================================================

(deftest jep05-express-rolling-checker-positive-and-negative-test
  (let [chk (exw/express-rolling-checker)
        old-sha (apply str (repeat 64 "a"))
        candidate (apply str (repeat 64 "b"))
        opts {:nodes ["n1" "n2"] :candidate-sha256 candidate}
        df1 (exw/encode-append-chunk 1 0)
        dl1 (count (.getBytes df1 StandardCharsets/UTF_8))
        dp1 (exw/parse-append-stream df1)]

    (testing "ACCEPTS valid rolling upgrade: witnessed mixed-version interval (per-node binaries, GP CAS traffic, pre-activation dir refusal), real binary-swap rollback, capabilities activation, fenced dir writes, refused downgrade, single-request final reads"
      (let [hist (mk-history
                  [;; Open witnessed mixed-version interval: n1 on old-sha, n2 on candidate
                   {:process 2 :type :invoke :f :enter-mixed-version}
                   {:process 2 :type :ok :f :enter-mixed-version
                    :value {:node "n1" :old-node "n1" :two-binary? true :mixed-active? true
                            :old-binary-sha256 old-sha :candidate-sha256 candidate
                            :node-binaries {"n1" old-sha "n2" candidate}}}
                   ;; Successful GP CAS commit & read strictly inside the mixed-version interval
                   {:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                   {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :parent-seq nil :sha256 "gp-sha-0" :lineage [0] :cluster-phase :mixed}}
                   {:process 1 :type :invoke :f :gp-cas-read :value {:key "jep05-gp-cas-0"}}
                   {:process 1 :type :ok :f :gp-cas-read :value {:key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "gp-sha-0" :node "n1" :cluster-phase :mixed}}
                   ;; Explicit pre-activation baseline capability refusal on old-binary node
                   {:process 1 :type :invoke :f :pre-activation-dir-probe}
                   {:process 1 :type :fail :f :pre-activation-dir-probe :status 501 :code "NotImplemented"
                    :value {:node "n1" :target-binary-sha256 old-sha :cluster-phase :mixed
                            :accepted? false :refused-http? true :status 501 :code "NotImplemented"}}
                   ;; Pre-activation real two-binary rollback succeeds cleanly and restores all nodes to candidate
                   {:process 2 :type :invoke :f :pre-activation-rollback}
                   {:process 2 :type :ok :f :pre-activation-rollback :value {:node "n2" :two-binary? true :rolled-back? true :restored-new? true
                     :old-binary-sha256 old-sha :new-binary-sha256 candidate :gp-intact? true}}
                   ;; Activate Express capability via GET /rustfs/admin/v4/runtime/capabilities
                   {:process 2 :type :invoke :f :activate-express-capability}
                   {:process 2 :type :ok :f :activate-express-capability :value {:verified-nodes ["n1" "n2"] :all-nodes-upgraded? true :activated? true :directory-read-v1 true :directory-write-v1 true}}
                   ;; Post-activation GP CAS + fenced dir write (including :info GP commit taking effect 1 time)
                   {:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                   {:process 0 :type :info :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 1 :parent-seq 0 :sha256 "gp-sha-1" :lineage [0 1]}}
                   {:process 3 :type :invoke :f :dir-write :value {:key "jep05-dir-0" :chunk-id 1 :write-offset-bytes 0}}
                   {:process 3 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :payload-len dl1 :sha256 (s3/sha256-hex df1) :cluster-phase :activated}}
                   ;; Post-activation real two-binary downgrade refused
                   {:process 4 :type :invoke :f :post-activation-downgrade}
                   {:process 4 :type :fail :f :post-activation-downgrade :code "DowngradeRefusedOnStartup" :value {:node "n2" :two-binary? true :downgrade-refused? true :old-node-accepted? false
                     :refusal-stage :incompatible-checkpoint :swap-stage :readiness :restored-new? true
                     :old-binary-sha256 old-sha :new-binary-sha256 candidate}}
                   ;; Honest single-request per-node capability check + GP read + Dir read
                   {:process 5 :type :invoke :f :rolling-final-node-check}
                   {:process 5 :type :ok :f :rolling-final-node-check :value {:node "n1" :binary-sha256 candidate :directory-read-v1 true :directory-write-v1 true}}
                   {:process 6 :type :invoke :f :rolling-final-node-check}
                   {:process 6 :type :ok :f :rolling-final-node-check :value {:node "n2" :binary-sha256 candidate :directory-read-v1 true :directory-write-v1 true}}
                   {:process 5 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                   {:process 5 :type :ok :f :rolling-final-gp-read :value {:node "n1" :key "jep05-gp-cas-0" :found? true :seq 1 :sha256 "gp-sha-1" :etag "gp-e1"}}
                   {:process 6 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                   {:process 6 :type :ok :f :rolling-final-gp-read :value {:node "n2" :key "jep05-gp-cas-0" :found? true :seq 1 :sha256 "gp-sha-1" :etag "gp-e1"}}
                   {:process 5 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                   {:process 5 :type :ok :f :rolling-final-dir-read :value {:node "n1" :key "jep05-dir-0" :found? true :length dl1 :chunks (:chunks dp1) :chunk-ids [1] :sha256 (s3/sha256-hex df1) :raw-etag "\"de1\""}}
                   {:process 6 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                   {:process 6 :type :ok :f :rolling-final-dir-read :value {:node "n2" :key "jep05-dir-0" :found? true :length dl1 :chunks (:chunks dp1) :chunk-ids [1] :sha256 (s3/sha256-hex df1) :raw-etag "\"de1\""}}])
            check #(checker/check chk opts (vec %) {})
            res (check hist)]
        (is (true? (:valid? res)) (pr-str res))
        (is (true? (:valid? (checker/check (rcheck/operation-stats-checker) opts hist {}))))
        (is (true? (:mixed-interval-witnessed? res)))
        (is (= 1 (:mixed-gp-commits res)))
        (is (= 1 (:mixed-gp-reads res)))
        (is (= 1 (:baseline-capability-refusals res)))
        (doseq [f [:rolling-final-node-check :rolling-final-gp-read :rolling-final-dir-read]]
          (is (not= true (:valid? (check (remove #(and (= f (:f %)) (= 6 (:process %))) hist))))))
        ;; Missing mixed-version interval, mixed GP read, pre-activation dir probe, rollback, activation, or downgrade -> inconclusive (:unknown)
        (doseq [f [:enter-mixed-version :gp-cas-read :pre-activation-dir-probe :pre-activation-rollback :activate-express-capability :post-activation-downgrade]]
          (is (= :unknown (:valid? (check (remove #(= f (:f %)) hist)))) (str "missing " f)))
        ;; Unobserved GP read (:found? false) after a commit fails closed (lost write); before any commit (no observed read) or generic 400/403/404 failure or candidate-node probe -> inconclusive (:unknown)
        (let [after-commit-not-found (map #(if (and (= :gp-cas-read (:f %)) (not= :invoke (:type %)))
                                             (assoc % :value {:key "jep05-gp-cas-0" :found? false :node "n1" :cluster-phase :mixed})
                                             %)
                                          hist)
              pre-commit-only-not-found
              (mk-history
               [{:process 2 :type :invoke :f :enter-mixed-version}
                {:process 2 :type :ok :f :enter-mixed-version
                 :value {:node "n1" :old-node "n1" :two-binary? true :mixed-active? true
                         :old-binary-sha256 old-sha :candidate-sha256 candidate
                         :node-binaries {"n1" old-sha "n2" candidate}}}
                {:process 1 :type :invoke :f :gp-cas-read :value {:key "jep05-gp-cas-0"}}
                {:process 1 :type :ok :f :gp-cas-read :value {:key "jep05-gp-cas-0" :found? false :node "n1" :cluster-phase :mixed}}
                {:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :parent-seq nil :sha256 "gp-sha-0" :lineage [0] :cluster-phase :mixed}}
                {:process 1 :type :invoke :f :pre-activation-dir-probe}
                {:process 1 :type :fail :f :pre-activation-dir-probe :status 501 :code "NotImplemented"
                 :value {:node "n1" :target-binary-sha256 old-sha :cluster-phase :mixed
                         :accepted? false :refused-http? true :status 501 :code "NotImplemented"}}
                {:process 2 :type :invoke :f :pre-activation-rollback}
                {:process 2 :type :ok :f :pre-activation-rollback :value {:node "n2" :two-binary? true :rolled-back? true :restored-new? true
                  :old-binary-sha256 old-sha :new-binary-sha256 candidate :gp-intact? true}}
                {:process 2 :type :invoke :f :activate-express-capability}
                {:process 2 :type :ok :f :activate-express-capability :value {:verified-nodes ["n1" "n2"] :all-nodes-upgraded? true :activated? true :directory-read-v1 true :directory-write-v1 true}}
                {:process 3 :type :invoke :f :dir-write :value {:key "jep05-dir-0" :chunk-id 1 :write-offset-bytes 0}}
                {:process 3 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :payload-len dl1 :sha256 (s3/sha256-hex df1) :cluster-phase :activated}}
                {:process 4 :type :invoke :f :post-activation-downgrade}
                {:process 4 :type :fail :f :post-activation-downgrade :code "DowngradeRefusedOnStartup" :value {:node "n2" :two-binary? true :downgrade-refused? true :old-node-accepted? false
                  :refusal-stage :incompatible-checkpoint :swap-stage :readiness :restored-new? true
                  :old-binary-sha256 old-sha :new-binary-sha256 candidate}}
                {:process 5 :type :invoke :f :rolling-final-node-check}
                {:process 5 :type :ok :f :rolling-final-node-check :value {:node "n1" :binary-sha256 candidate :directory-read-v1 true :directory-write-v1 true}}
                {:process 6 :type :invoke :f :rolling-final-node-check}
                {:process 6 :type :ok :f :rolling-final-node-check :value {:node "n2" :binary-sha256 candidate :directory-read-v1 true :directory-write-v1 true}}
                {:process 5 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                {:process 5 :type :ok :f :rolling-final-gp-read :value {:node "n1" :key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "gp-sha-0" :etag "gp-e0"}}
                {:process 6 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                {:process 6 :type :ok :f :rolling-final-gp-read :value {:node "n2" :key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "gp-sha-0" :etag "gp-e0"}}
                {:process 5 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                {:process 5 :type :ok :f :rolling-final-dir-read :value {:node "n1" :key "jep05-dir-0" :found? true :length dl1 :chunks (:chunks dp1) :chunk-ids [1] :sha256 (s3/sha256-hex df1) :raw-etag "\"de1\""}}
                {:process 6 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                {:process 6 :type :ok :f :rolling-final-dir-read :value {:node "n2" :key "jep05-dir-0" :found? true :length dl1 :chunks (:chunks dp1) :chunk-ids [1] :sha256 (s3/sha256-hex df1) :raw-etag "\"de1\""}}])]
          (is (false? (:valid? (check after-commit-not-found))))
          (is (= :unknown (:valid? (check pre-commit-only-not-found)))))
        (doseq [[f top-change val-change]
                [[:pre-activation-dir-probe {:status 403 :code "AccessDenied"} {:status 403 :code "AccessDenied"}]
                 [:pre-activation-dir-probe {:status 404 :code "NoSuchBucket"} {:status 404 :code "NoSuchBucket"}]
                 [:pre-activation-dir-probe {:status 400 :code "InvalidRequest"} {:status 400 :code "InvalidRequest"}]
                 [:pre-activation-dir-probe {} {:node "n2"}]]]
          (let [mutant (map #(if (and (= f (:f %)) (not= :invoke (:type %)))
                               (-> %
                                   (merge top-change)
                                   (update :value merge val-change))
                               %)
                            hist)]
            (is (= :unknown (:valid? (check mutant))) (str "inconclusive mutant " f " " val-change))))
        (doseq [[f change] [[:enter-mixed-version {:node-binaries {"n1" candidate "n2" candidate}}]
                            [:enter-mixed-version {:node-binaries {"n1" old-sha}}]
                            [:pre-activation-dir-probe {:target-binary-sha256 candidate}]
                            [:pre-activation-dir-probe {:refused-http? false}]
                            [:pre-activation-dir-probe {:directory-write-v1 true}]
                            [:rolling-final-node-check {:binary-sha256 nil}]
                            [:rolling-final-node-check {:binary-sha256 old-sha}]
                            [:rolling-final-node-check {:node "n1"}]
                            [:rolling-final-node-check {:directory-read-v1 nil}]
                            [:post-activation-downgrade {:swap-stage :upload}]
                            [:post-activation-downgrade {:restored-new? false}]
                            [:pre-activation-rollback {:old-binary-sha256 candidate}]
                            [:activate-express-capability {:verified-nodes ["n1"]}]]]
          (let [mutant (map #(if (and (= f (:f %)) (not= :invoke (:type %)))
                               (update % :value merge change) %) hist)]
            (is (not= true (:valid? (check mutant))) (str f " " change))))))

    (testing "REJECTS post-activation downgrade accepted and missing --upgrade-from-binary"
      (let [accepted-hist (mk-history
                           [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                            {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :sha256 "gp-sha-0"}}
                            {:process 1 :type :invoke :f :activate-express-capability}
                            {:process 1 :type :ok :f :activate-express-capability :value {:activated? true}}
                            {:process 2 :type :invoke :f :dir-write :value {:key "jep05-dir-0"}}
                            {:process 2 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :sha256 (s3/sha256-hex df1) :cluster-phase :activated}}
                            {:process 3 :type :invoke :f :post-activation-downgrade}
                            {:process 3 :type :ok :f :post-activation-downgrade :value {:node "n2" :two-binary? true :downgrade-refused? false :old-node-accepted? true}}
                            {:process 4 :type :invoke :f :rolling-final-node-check}
                            {:process 4 :type :ok :f :rolling-final-node-check :value {:node "n1" :binary-sha256 "newbin" :directory-read-v1 true :directory-write-v1 true}}
                            {:process 4 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                            {:process 4 :type :ok :f :rolling-final-gp-read :value {:node "n1" :key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "gp-sha-0"}}
                            {:process 4 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                            {:process 4 :type :ok :f :rolling-final-dir-read :value {:node "n1" :key "jep05-dir-0" :found? true :chunk-ids [1] :sha256 (s3/sha256-hex df1)}}])
            missing-bin-hist (mk-history
                              [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                               {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :sha256 "gp-sha-0"}}
                               {:process 1 :type :invoke :f :activate-express-capability}
                               {:process 1 :type :ok :f :activate-express-capability :value {:activated? true}}
                               {:process 2 :type :invoke :f :dir-write :value {:key "jep05-dir-0"}}
                               {:process 2 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :sha256 (s3/sha256-hex df1) :cluster-phase :activated}}
                               {:process 3 :type :invoke :f :post-activation-downgrade}
                               {:process 3 :type :fail :f :post-activation-downgrade :code "MissingUpgradeFromBinary" :value {:node "n2" :two-binary? false :downgrade-refused? false :reason :upgrade-from-binary-not-configured}}
                               {:process 4 :type :invoke :f :rolling-final-node-check}
                               {:process 4 :type :ok :f :rolling-final-node-check :value {:node "n1" :binary-sha256 "newbin" :directory-read-v1 true :directory-write-v1 true}}
                               {:process 4 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                               {:process 4 :type :ok :f :rolling-final-gp-read :value {:node "n1" :key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "gp-sha-0"}}
                               {:process 4 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                               {:process 4 :type :ok :f :rolling-final-dir-read :value {:node "n1" :key "jep05-dir-0" :found? true :chunk-ids [1] :sha256 (s3/sha256-hex df1)}}])
            res-acc (checker/check chk {} accepted-hist {})
            res-miss (checker/check chk {} missing-bin-hist {})]
        (is (false? (:valid? res-acc)))
        (is (some #(= :post-activation-downgrade-accepted (:type %)) (:errors res-acc)))
        (is (false? (:valid? res-miss)))
        (is (some #(= :missing-upgrade-from-binary (:type %)) (:errors res-miss)))))

    (testing "REJECTS premature new-format dir write before activation and lost acked write"
      (let [premature-hist (mk-history
                            [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                             {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :sha256 "gp-sha-0"}}
                             {:process 1 :type :invoke :f :dir-write :value {:key "jep05-dir-0"}}
                             {:process 1 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :sha256 (s3/sha256-hex df1) :cluster-phase :mixed}}
                             {:process 2 :type :invoke :f :activate-express-capability}
                             {:process 2 :type :ok :f :activate-express-capability :value {:activated? true}}
                             {:process 3 :type :invoke :f :post-activation-downgrade}
                             {:process 3 :type :fail :f :post-activation-downgrade :value {:two-binary? true :downgrade-refused? true}}
                             {:process 4 :type :invoke :f :rolling-final-node-check}
                             {:process 4 :type :ok :f :rolling-final-node-check :value {:node "n1" :directory-read-v1 true :directory-write-v1 true}}
                             {:process 4 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                             {:process 4 :type :ok :f :rolling-final-gp-read :value {:node "n1" :key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "gp-sha-0"}}
                             {:process 4 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                             {:process 4 :type :ok :f :rolling-final-dir-read :value {:node "n1" :key "jep05-dir-0" :found? true :chunk-ids [1] :sha256 (s3/sha256-hex df1)}}])
            lost-hist (mk-history
                       [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                        {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :sha256 "gp-sha-0"}}
                        {:process 1 :type :invoke :f :activate-express-capability}
                        {:process 1 :type :ok :f :activate-express-capability :value {:activated? true}}
                        {:process 2 :type :invoke :f :dir-write :value {:key "jep05-dir-0"}}
                        {:process 2 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :sha256 (s3/sha256-hex df1) :cluster-phase :activated}}
                        {:process 3 :type :invoke :f :post-activation-downgrade}
                        {:process 3 :type :fail :f :post-activation-downgrade :value {:two-binary? true :downgrade-refused? true}}
                        {:process 4 :type :invoke :f :rolling-final-node-check}
                        {:process 4 :type :ok :f :rolling-final-node-check :value {:node "n1" :directory-read-v1 true :directory-write-v1 true}}
                        {:process 4 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                        {:process 4 :type :ok :f :rolling-final-gp-read :value {:node "n1" :key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "gp-sha-0"}}
                        {:process 4 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                        {:process 4 :type :ok :f :rolling-final-dir-read :value {:node "n1" :key "jep05-dir-0" :found? false}}])]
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
                        [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                         {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :sha256 "s0"}}
                         {:process 1 :type :invoke :f :gp-cas-read :value {:key "jep05-gp-cas-0"}}
                         {:process 1 :type :fail :f :gp-cas-read :status 500 :code "InternalError" :error [:indeterminate 500 "InternalError" "rpc boom"]}
                         {:process 2 :type :invoke :f :activate-express-capability}
                         {:process 2 :type :ok :f :activate-express-capability :value {:activated? true}}
                         {:process 3 :type :invoke :f :dir-write :value {:key "jep05-dir-0"}}
                         {:process 3 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :sha256 "ds1" :cluster-phase :activated}}
                         {:process 4 :type :invoke :f :post-activation-downgrade}
                         {:process 4 :type :fail :f :post-activation-downgrade :value {:two-binary? true :downgrade-refused? true}}
                         {:process 5 :type :invoke :f :rolling-final-node-check}
                         {:process 5 :type :ok :f :rolling-final-node-check :value {:node "n1" :directory-read-v1 true :directory-write-v1 true}}
                         {:process 5 :type :invoke :f :rolling-final-gp-read :value {:key "jep05-gp-cas-0"}}
                         {:process 5 :type :ok :f :rolling-final-gp-read :value {:node "n1" :key "jep05-gp-cas-0" :found? true :seq 0 :sha256 "s0"}}
                         {:process 5 :type :invoke :f :rolling-final-dir-read :value {:key "jep05-dir-0"}}
                         {:process 5 :type :ok :f :rolling-final-dir-read :value {:node "n1" :key "jep05-dir-0" :found? true :chunk-ids [1] :sha256 "ds1"}}])]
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

;; ===========================================================================
;; 10. Targeted Adversarial Regression Tests for Carbon High P0 Fixes (P0-1..5)
;; ===========================================================================

(deftest jep-p0-1-express-db-env-export-and-precedence-test
  (testing "ALL 6 Express workloads return :db-env matching CLI options and wire into db/build-node-env"
    (doseq [w [:express-append :express-rename :express-session-expiry
               :express-zone :express-rolling :express-mixed]]
      (let [parsed (tools-cli/parse-opts ["-w" (name w)
                                          "--express-zone-id" "usw2-az3"
                                          "--express-foreign-zone-id" "usw2-az4"
                                          "--express-region" "us-west-2"
                                          "--express-domain" "express.local"
                                          "--express-account-id" "210987654321"
                                          "--faults" "none"]
                                         core/cli-opts)
            _ (is (empty? (:errors parsed)))
            t (core/rustfs-test (assoc (:options parsed)
                                       :nodes topo/default-jepsen-nodes
                                       :time-limit 10
                                       :concurrency 4))
            wl-env (:workload-db-env t)
            node-env (rdb/build-node-env t "n1" "http://n{1...4}:9000/data{1...4}" false)]
        (is (map? wl-env) (str "Missing :db-env for workload " w))
        (is (= "usw2-az3" (:RUSTFS_ZONE_ID wl-env)))
        (is (= "us-west-2" (:RUSTFS_REGION wl-env)))
        (is (= "210987654321" (:RUSTFS_ACCOUNT_ID wl-env)))
        (is (= "express.local" (:RUSTFS_SERVER_DOMAINS wl-env)))
        (is (= "usw2-az3" (:RUSTFS_ZONE_ID node-env)))
        (is (= "us-west-2" (:RUSTFS_REGION node-env)))
        (is (= "210987654321" (:RUSTFS_ACCOUNT_ID node-env)))
        (is (= "express.local" (:RUSTFS_SERVER_DOMAINS node-env)))
        (if (= :express-zone w)
          (do
            (is (= "usw2-az3=0,1" (:RUSTFS_ZONES wl-env)))
            (is (= "usw2-az3=0" (:RUSTFS_ZONES node-env)))
            (is (= 1 @(:active-pools-atom t)))
            (is (>= (:pools t) 2))
            (reset! (:active-pools-atom t) 2)
            (is (= "usw2-az3=0,1"
                   (:RUSTFS_ZONES (rdb/build-node-env t "n1" "http://n{1...8}:9000/data{1...4}" false)))))
          (is (= "usw2-az3" (:RUSTFS_ZONES node-env)))))))

  (testing "express-zone 3-pool RUSTFS_ZONES maps A1/A2 to zone-a and B1 to zone-b, and --rustfs-env retains top precedence"
    (is (= "use1-az4=0,1;use1-az5=2"
           (exw/express-zone-pools-spec {:pools 3 :express-zone-id "use1-az4" :express-foreign-zone-id "use1-az5"})))
    (let [parsed (tools-cli/parse-opts ["-w" "express-append"
                                        "--express-zone-id" "use1-az4"
                                        "--rustfs-env" "RUSTFS_ZONE_ID=override-az9"
                                        "--faults" "none"]
                                       core/cli-opts)
          t (core/rustfs-test (assoc (:options parsed) :nodes topo/default-jepsen-nodes :time-limit 10 :concurrency 2))
          env (rdb/build-node-env t "n1" "http://n{1...4}:9000/data{1...4}" false)]
      (is (= "override-az9" (:RUSTFS_ZONE_ID env)))))

  (testing "non-Express workloads do not leak RUSTFS_SERVER_DOMAINS from CLI defaults"
    (let [parsed (tools-cli/parse-opts ["-w" "register" "--faults" "none"] core/cli-opts)
          t (core/rustfs-test (assoc (:options parsed) :nodes topo/default-jepsen-nodes :time-limit 10 :concurrency 2))
          env (rdb/build-node-env t "n1" "http://n{1...4}:9000/data{1...4}" false)]
      (is (nil? (:RUSTFS_SERVER_DOMAINS env)))
      (is (nil? (:RUSTFS_ZONE_ID env))))))

(deftest jep-p0-2-rolling-real-capabilities-binary-swap-and-fenced-dir-write-test
  (let [caps-json "{\"s3_express\":{\"contract_version\":1,\"directory_read_v1\":true,\"directory_write_v1\":true,\"available_zones\":[\"use1-az4\"],\"zones\":[{\"zone_id\":\"use1-az4\",\"pool_indices\":[0]}]}}"
        exp-iso (str (.plusSeconds (Instant/now) 300))
        sess-xml (str "<CreateSessionResult><Credentials><AccessKeyId>AKR</AccessKeyId><SecretAccessKey>SKR</SecretAccessKey><SessionToken>TOKR</SessionToken><Expiration>" exp-iso "</Expiration></Credentials></CreateSessionResult>")
        swaps (atom [])]
    (with-express-server
      (fn [exchange {:keys [method path query]} _]
        (cond
          (= "/rustfs/admin/v4/runtime/capabilities" path)
          (send-xml! exchange 200 caps-json {"Content-Type" "application/json"})

          (= "/rustfs/admin/v3/info" path)
          (send-xml! exchange 200 "{\"version\":\"1.0.9\"}" {"Content-Type" "application/json"})

          (= "/minio/health/cluster" path)
          (send-xml! exchange 503 "")

          (and (= "GET" method) (= "/" path) (= "session=" query))
          (send-xml! exchange 200 sess-xml)

          (and (= "HEAD" method) (= "/" path))
          (send-xml! exchange 200 "" {"x-amz-bucket-arn" "arn:aws:s3express:us-east-1:123456789012:bucket/jepsen--use1-az4--x-s3"})

          (and (= "PUT" method) (= "/jep05-dir-0" path))
          (send-xml! exchange 200 "" {"ETag" "\"dir-e1\"" "x-amz-object-size" "36"})

          :else
          (send-xml! exchange 404 "<Error><Code>NoSuchKey</Code></Error>")))
      (fn [endpoint requests]
        (let [port (.getPort (java.net.URI/create endpoint))
              base-test {:nodes ["127.0.0.1"] :s3-port port
                         :access-key "rustfsadmin" :secret-key "rustfsadmin"
                         :express-zone-id "use1-az4" :express-region "us-east-1" :express-domain "amazonaws.com"
                         :bucket "jepsen" :request-timeout-ms 2000}
              w (exw/express-rolling-workload base-test)
              cl (client/open! (:client w) base-test "127.0.0.1")]
          (try
            ;; 1. admin/runtime-capabilities! + parse-s3-express-capabilities wire parsing
            (let [r (admin/runtime-capabilities! {:http (:http cl) :endpoint endpoint
                                                  :access-key "rustfsadmin" :secret-key "rustfsadmin"})
                  parsed (admin/parse-s3-express-capabilities r)]
              (is (= 200 (:status r)))
              (is (true? (:directory-read-v1 parsed)))
              (is (true? (:directory-write-v1 parsed)))
              (is (= ["use1-az4"] (:available-zones parsed))))

            ;; 2. Without --upgrade-from-binary, BOTH rollback and downgrade FAIL CLOSED (no fake booleans!)
            (let [rb-no-bin (client/invoke! cl base-test {:type :invoke :f :pre-activation-rollback})
                  dg-no-bin (client/invoke! cl base-test {:type :invoke :f :post-activation-downgrade})]
              (is (= :fail (:type rb-no-bin)))
              (is (= "MissingUpgradeFromBinary" (:code rb-no-bin)))
              (is (= :fail (:type dg-no-bin)))
              (is (= :upgrade-from-binary-not-configured (get-in dg-no-bin [:value :reason]))))

            ;; 3. Activate capability via real /rustfs/admin/v4/runtime/capabilities
            (let [act (client/invoke! cl base-test {:type :invoke :f :activate-express-capability})]
              (is (= :ok (:type act)))
              (is (true? (get-in act [:value :directory-write-v1]))))

            ;; 4. Fenced :dir-write sends real x-amz-write-offset-bytes + If-None-Match (then If-Match)
            (let [w1 (client/invoke! cl base-test {:type :invoke :f :dir-write :value {:key "jep05-dir-0"}})
                  w2 (client/invoke! cl base-test {:type :invoke :f :dir-write :value {:key "jep05-dir-0"}})
                  dir-puts (filterv #(and (= "PUT" (:method %)) (= "/jep05-dir-0" (:path %))) @requests)]
              (is (= :ok (:type w1)))
              (is (= :ok (:type w2)))
              (is (= "0" (get-in (first dir-puts) [:headers "x-amz-write-offset-bytes"])))
              (is (= "*" (get-in (first dir-puts) [:headers "if-none-match"])))
              (is (= "36" (get-in (second dir-puts) [:headers "x-amz-write-offset-bytes"])))
              (is (= "\"dir-e1\"" (get-in (second dir-puts) [:headers "if-match"]))))

            ;; 5. With --upgrade-from-binary, :post-activation-downgrade invokes real rnem/swap-node-binary!
            ;;    and ALWAYS restores :new in finally — NEVER calls /rustfs/admin/v3/cluster/downgrade-check!
            (let [two-bin-test (assoc base-test :upgrade-from-binary "/tmp/old-rustfs" :local-binary "/tmp/new-rustfs")]
              (with-redefs [rnem/swap-node-binary!
                            (fn [_ node target _]
                              (swap! swaps conj [node target])
                              (if (= :old target)
                                (throw (ex-info "upload failed before installation" {}))
                                {:node node :target-version :new :two-binary? true :swapped? true :restarted? true :binary-sha256 "newsha"}))]
                (let [dg (client/invoke! cl two-bin-test {:type :invoke :f :post-activation-downgrade})]
                  (is (= :info (:type dg)))
                  (is (false? (get-in dg [:value :downgrade-refused?])))
                  (is (false? (get-in dg [:value :old-node-accepted?])))
                  (is (= [["127.0.0.1" :old] ["127.0.0.1" :new]] @swaps)))))

            ;; Confirm nonexistent /cluster/downgrade-check was NEVER called!
            (is (not-any? #(str/includes? (str (:path %)) "downgrade-check") @requests))
            (finally
              (client/close! cl base-test))))))))

(deftest rolling-readiness-is-not-format-evidence
  (let [test {:nodes ["n1" "n2"] :upgrade-from-binary "old"}
        cl (assoc (:client (exw/express-rolling-workload test)) :node "n1")
        invoke #(client/invoke! cl test {:type :invoke :f :post-activation-downgrade})]
    (doseq [confirmed? [false true]]
      (with-redefs-fn
        {#'exw/v7-checkpoint-refused? (constantly confirmed?)
         #'rnem/swap-node-binary!
         (fn [_ _ target _]
           (if (= :old target)
             (throw (ex-info "readiness timeout" {:swap-stage :readiness
                                                  :binary-sha256 "old" :log-start 10}))
             {:swapped? true :restarted? true :binary-sha256 "new"}))}
        (fn []
          (let [result (invoke)]
            (is (= (if confirmed? :fail :info) (:type result)))
            (is (= confirmed? (get-in result [:value :downgrade-refused?])))
            (is (true? (get-in result [:value :restored-new?])))))))
    (with-redefs [rnem/swap-node-binary! (fn [_ _ target _]
                                         (if (= :new target)
                                           (throw (ex-info "restore failed" {}))
                                           {:swapped? true :restarted? true :binary-sha256 "old"}))]
      (let [result (invoke)]
        (is (= :fail (:type result)))
        (is (false? (get-in result [:value :restored-new?])))
        (is (true? (get-in result [:value :old-node-accepted?])))))))

(deftest jep-p0-3-zone-real-expansion-ops-and-cross-az-probes-test
  (let [exp-iso (str (.plusSeconds (Instant/now) 300))
        sess-tok "ZONESECRET_DO_NOT_LEAK_TOKEN_777"
        sess-xml (str "<CreateSessionResult><Credentials><AccessKeyId>AKZ</AccessKeyId><SecretAccessKey>SKZ_SECRET_777</SecretAccessKey><SessionToken>" sess-tok "</SessionToken><Expiration>" exp-iso "</Expiration></Credentials></CreateSessionResult>")
        caps-json "{\"s3_express\":{\"contract_version\":1,\"directory_read_v1\":true,\"directory_write_v1\":true,\"available_zones\":[\"use1-az4\",\"use1-az5\"],\"zones\":[]}}"
        expand-calls (atom [])]
    (with-express-server
      (fn [exchange {:keys [method path query headers]} _]
        (let [host (str (get headers "host"))]
          (cond
            (= "/rustfs/admin/v5/pools" path)
            (send-xml! exchange 200 "{\"pools\":[{\"id\":0},{\"id\":1}]}" {"Content-Type" "application/json"})

            (= "/rustfs/admin/v4/runtime/capabilities" path)
            (send-xml! exchange 200 caps-json {"Content-Type" "application/json"})

            ;; Any request carrying foreign AZ-B host is rejected with 400 InvalidRequest
            (str/includes? host "s3express-use1-az5")
            (send-xml! exchange 400 "<Error><Code>InvalidRequest</Code><Message>Endpoint Availability Zone mismatch</Message></Error>")

            (and (= "GET" method) (= "/" path) (= "session=" query))
            (send-xml! exchange 200 sess-xml)

            (and (= "PUT" method) (= "renameObject=" query))
            (send-xml! exchange 200 "")

            (= "PUT" method)
            (send-xml! exchange 200 "" {"ETag" "\"z-etag-1\"" "x-amz-object-size" "36"})

            :else
            (send-xml! exchange 404 "<Error><Code>NoSuchKey</Code></Error>"))))
      (fn [endpoint requests]
        (let [port (.getPort (java.net.URI/create endpoint))
              active-atom (atom 1)
              test-map {:nodes ["127.0.0.1"] :s3-port port :admin-endpoint endpoint :pools 2
                        :active-pools-atom active-atom
                        :access-key "rustfsadmin" :secret-key "rustfsadmin"
                        :express-zone-id "use1-az4" :express-foreign-zone-id "use1-az5"
                        :express-region "us-east-1" :express-domain "amazonaws.com"
                        :bucket "jepsen" :request-timeout-ms 2000}
              w (exw/express-zone-workload test-map)
              cl (client/open! (:client w) test-map "127.0.0.1")]
          (try
            ;; 1. :expand-zone-pool invokes real rdb/expand-cluster-pools! + admin pools/list + runtime/capabilities
            (with-redefs [rdb/expand-cluster-pools! (fn [_ target]
                                                      (swap! expand-calls conj target)
                                                      (reset! active-atom target)
                                                      :expanded)]
              (let [res (client/invoke! cl test-map {:type :invoke :f :expand-zone-pool :value {:target-pools 2}})]
                (is (= :ok (:type res)) (pr-str res))
                (is (true? (get-in res [:value :expanded?])))
                (is (= [2] @expand-calls))
                (is (= 2 (get-in res [:value :server-pool-count])))))

            ;; 2. :zone-put uses If-None-Match:* (no fictional x-rustfs-topology-gen header!)
            ;;    :zone-append sends x-amz-write-offset-bytes; :zone-rename sends ?renameObject + key-only source
            (let [p-res (client/invoke! cl test-map {:type :invoke :f :zone-put :value {:key "jep04-put-0"}})
                  a-res (client/invoke! cl test-map {:type :invoke :f :zone-append :value {:key "jep04-append-0" :chunk-id 1 :write-offset-bytes 0}})
                  r-res (client/invoke! cl test-map {:type :invoke :f :zone-rename :value {:src "jep04-ren-a" :dst "jep04-ren-b" :client-token "ztok-9"}})]
              (is (= :ok (:type p-res)))
              (is (= :ok (:type a-res)))
              (is (= :ok (:type r-res)))
              (is (not-any? #(contains? (:headers %) "x-rustfs-topology-gen") @requests))
              (let [put-req (first (filter #(and (= "PUT" (:method %)) (= "/jep04-put-0" (:path %))) @requests))
                    app-req (first (filter #(and (= "PUT" (:method %)) (= "/jep04-append-0" (:path %))) @requests))
                    ren-req (first (filter #(= "renameObject=" (:query %)) @requests))]
                (is (= "*" (get-in put-req [:headers "if-none-match"])))
                (is (= "0" (get-in app-req [:headers "x-amz-write-offset-bytes"])))
                (is (= "/jep04-ren-a" (get-in ren-req [:headers "x-amz-rename-source"])))))

            ;; 3. ALL 3 cross-AZ probes exercise foreign AZ-B endpoint and redact all secrets
            (let [f1 (client/invoke! cl test-map {:type :invoke :f :foreign-zone-op :value {:key "jep04-put-0" :probe-kind :create-session-foreign-zone}})
                  f2 (client/invoke! cl test-map {:type :invoke :f :foreign-zone-op :value {:key "jep04-put-0" :probe-kind :az-a-session-on-az-b}})
                  f3 (client/invoke! cl test-map {:type :invoke :f :foreign-zone-op :value {:key "jep04-put-0" :probe-kind :iam-put-foreign-zone}})]
              (is (= :fail (:type f1)))
              (is (= 400 (:status f1)))
              (is (= :fail (:type f2)))
              (is (= 400 (:status f2)))
              (is (= :fail (:type f3)))
              (is (= 400 (:status f3)))
              (is (empty? (ex/find-secret-leaks [f1 f2 f3] [sess-tok "SKZ_SECRET_777"])))
              ;; Confirm AZ-A session token was ACTUALLY sent to AZ-B host on :az-a-session-on-az-b!
              (is (some #(and (str/includes? (str (get-in % [:headers "host"])) "s3express-use1-az5")
                              (= sess-tok (get-in % [:headers "x-amz-s3session-token"])))
                        @requests)))
            (finally
              (client/close! cl test-map))))))))

(deftest jep-p0-4-session-expiry-non-root-iam-arn-and-separate-assertions-test
  (testing "setup! extracts real HeadBucket ARN (never 000000000000), provisions 3 non-root IAM users, and revokes via set-user-status"
    (let [real-arn "arn:aws:s3express:us-east-1:123456789012:bucket/jepsen--use1-az4--x-s3"
          exp-iso (str (.plusSeconds (Instant/now) 300))
          sess-xml (str "<CreateSessionResult><Credentials><AccessKeyId>AKIAM</AccessKeyId><SecretAccessKey>SKIAM_SECRET</SecretAccessKey><SessionToken>TOKIAM_SECRET</SessionToken><Expiration>" exp-iso "</Expiration></Credentials></CreateSessionResult>")]
      (with-express-server
        (fn [exchange {:keys [method path query]} _]
          (cond
            (and (= "HEAD" method) (= "/" path))
            (send-xml! exchange 200 "" {"x-amz-bucket-arn" real-arn})

            (and (= "GET" method) (= "/" path) (= "session=" query))
            (send-xml! exchange 200 sess-xml)

            (str/starts-with? (str path) "/rustfs/admin/v3/")
            (send-xml! exchange 200 "")

            :else
            (send-xml! exchange 200 "" {"ETag" "\"e1\""})))
        (fn [endpoint requests]
          (let [port (.getPort (java.net.URI/create endpoint))
                test-map {:nodes ["127.0.0.1"] :s3-port port
                          :access-key "rustfsadmin" :secret-key "rustfsadmin"
                          :express-zone-id "use1-az4" :express-region "us-east-1"
                          :express-domain "amazonaws.com" :express-account-id "123456789012"
                          :bucket "jepsen" :request-timeout-ms 2000}
                w (exw/express-session-expiry-workload test-map)
                cl0 (:client w)]
            (client/setup! cl0 test-map)
            (let [cl (client/open! cl0 test-map "127.0.0.1")]
              (try
                (let [iss (client/invoke! cl test-map {:type :invoke :f :issue-session})
                      rev (client/invoke! cl test-map {:type :invoke :f :revoke-policy})
                      reqs @requests
                      add-users (filterv #(= "/rustfs/admin/v3/add-user" (:path %)) reqs)
                      canned-pols (filterv #(= "/rustfs/admin/v3/add-canned-policy" (:path %)) reqs)
                      status-reqs (filterv #(= "/rustfs/admin/v3/set-user-status" (:path %)) reqs)]
                  (is (= :ok (:type iss)))
                  (is (= "jep03-stale-user" (get-in iss [:value :principal])))
                  (is (false? (get-in iss [:value :principal-is-root?])))
                  (is (= real-arn (get-in iss [:value :bucket-arn])))
                  (is (= :ok (:type rev)))
                  ;; Provisioned all 3 non-root users
                  (is (= 3 (count add-users)))
                  (is (some #(str/includes? (str (:query %)) "jep03-stale-user") add-users))
                  (is (some #(str/includes? (str (:query %)) "jep03-refresh-user") add-users))
                  (is (some #(str/includes? (str (:query %)) "jep03-readonly-user") add-users))
                  ;; Policies reference real ARN and NEVER 000000000000
                  (is (>= (count canned-pols) 4))
                  (is (every? #(str/includes? (:body %) real-arn) canned-pols))
                  (is (not-any? #(str/includes? (:body %) "000000000000") canned-pols))
                  ;; Real IAM disable targeted stale-user only
                  (is (= 1 (count status-reqs)))
                  (is (str/includes? (str (:query (first status-reqs))) "accessKey=jep03-stale-user"))
                  (is (str/includes? (str (:query (first status-reqs))) "status=disabled"))
                  ;; Zero secret leaks in ops
                  (is (empty? (ex/find-secret-leaks [iss rev] ["SKIAM_SECRET" "TOKIAM_SECRET"]))))
                (finally
                  (client/close! cl test-map)))))))))

  (testing "checker enforces SEPARATE assertions for root bypass, post-TTL, post-revocation, >=2 renewals, ReadOnly, and min-duration-ms"
    (let [chk (exw/express-session-expiry-checker {:min-renewals 2 :min-duration-ms 300000})
          t0 1700000000000
          exp (+ t0 300000)
          ;; 1. Root bypass rejected
          root-hist (mk-history
                     [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                      {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :principal "rustfsadmin" :principal-is-root? true :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp}}])
          ;; 2. ONLY post-revocation rejections (0 post-TTL) -> FAILS with :missing-post-ttl-rejection
          rev-only (mk-history
                    [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                     {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :principal "jep03-stale-user" :principal-is-root? false :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp}}
                     {:process 1 :type :invoke :f :revoke-policy :invoke-ms (+ t0 10000)}
                     {:process 1 :type :ok :f :revoke-policy :value {:target-principal "jep03-stale-user" :target-fingerprint "fp1" :revoke-confirmed-ms (+ t0 11000)}}
                     {:process 2 :type :invoke :f :stale-op :invoke-ms (+ t0 20000) :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                     {:process 2 :type :fail :f :stale-op :status 403 :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                     {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ t0 100000) :value {:phase :active}}
                     {:process 3 :type :ok :f :refresh-op :value {:phase :active :refreshed? true :session-fingerprint "r1"}}
                     {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ t0 200000) :value {:phase :recovery}}
                     {:process 3 :type :ok :f :refresh-op :value {:phase :recovery :refreshed? true :session-fingerprint "r2"}}])
          ;; 3. ONLY post-TTL rejections (0 post-revocation) + only 1 renewal + short duration
          ttl-only-short (mk-history
                          [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                           {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :principal "jep03-stale-user" :principal-is-root? false :has-all-4-fields? true :issued-at-ms t0 :expiration-ms (+ t0 60000)}}
                           {:process 2 :type :invoke :f :stale-op :invoke-ms (+ t0 65000) :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                           {:process 2 :type :fail :f :stale-op :status 400 :code "ExpiredToken" :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                           {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ t0 70000) :value {:phase :recovery}}
                           {:process 3 :type :ok :f :refresh-op :value {:phase :recovery :refreshed? true :session-fingerprint "r1"}}])
          res-root (checker/check chk {} root-hist {})
          res-rev-only (checker/check chk {} rev-only {})
          res-ttl-only (checker/check chk {} ttl-only-short {})]
      (is (false? (:valid? res-root)))
      (is (some #(= :root-principal-bypass (:type %)) (:errors res-root)))
      (is (false? (:valid? res-rev-only)))
      (is (some #(= :missing-post-ttl-rejection (:type %)) (:errors res-rev-only)))
      (is (false? (:valid? res-ttl-only)))
      (is (some #(= :missing-post-revocation-rejection (:type %)) (:errors res-ttl-only)))
      (is (some #(= :insufficient-session-renewals (:type %)) (:errors res-ttl-only)))
      (is (some #(= :certification-duration-too-short (:type %)) (:errors res-ttl-only))))))

(deftest jep-p0-5-fail-closed-dead-post-recovery-cluster-all-6-workloads-test
  (let [f1 (exw/encode-append-chunk 1 0)
        l1 (count (.getBytes f1 StandardCharsets/UTF_8))
        p1 (exw/parse-append-stream f1)
        m1 (exw/encode-mixed-chunk "oid-1" 0 0)
        ml1 (count (.getBytes m1 StandardCharsets/UTF_8))
        ab-v (let [b {:src "ren-a" :dst "ren-b" :client-token "t1"}] (assoc b :params-hash (exw/rename-params-hash b)))
        t0 1700000000000
        exp (+ t0 300000)]

    (testing "JEP-01 fails closed when post-recovery :express-final-get fails (dead cluster), and returns :unknown without final reads"
      (let [chk (exw/express-append-checker)
            base [{:process 0 :type :invoke :f :express-append :value {:key "k" :chunk-id 1 :write-offset-bytes 0 :payload-len l1}}
                  {:process 0 :type :ok :f :express-append :value {:key "k" :chunk-id 1 :write-offset-bytes 0 :payload-len l1 :expected-new-size l1 :object-size l1}}
                  {:process 1 :type :invoke :f :express-get :value {:key "k"}}
                  {:process 1 :type :ok :f :express-get :value {:key "k" :found? true :length l1 :chunks (:chunks p1) :chunk-ids [1] :sha256 (s3/sha256-hex f1)}}]
            dead (conj base
                       {:process 2 :type :invoke :f :express-final-get :value {:key "k"}}
                       {:process 2 :type :fail :f :express-final-get :error [:definite-fail nil "ConnectException" "refused"] :value {:key "k"}})
            res-dead (checker/check chk {} (mk-history dead) {})
            res-missing (checker/check chk {} (mk-history base) {})]
        (is (false? (:valid? res-dead)))
        (is (some #(= :post-recovery-probe-failed (:type %)) (:errors res-dead)))
        (is (= :unknown (:valid? res-missing)))))

    (testing "JEP-02 fails closed when post-recovery :rename-final-list or :rename-final-read fails, and returns :unknown without them"
      (let [chk (exw/express-rename-checker #{"ren-a" "ren-b"})
            base [{:process 0 :type :invoke :f :rename-seed :value {:key "ren-a" :id "o1"}}
                  {:process 0 :type :ok :f :rename-seed :value {:key "ren-a" :id "o1" :sha256 "s1" :raw-etag "\"e1\"" :last-modified "lm1"}}
                  {:process 1 :type :invoke :f :rename-ab :value ab-v}
                  {:process 1 :type :ok :f :rename-ab :value ab-v}
                  {:process 2 :type :invoke :f :rename-list-page :value {:prefix "ren-"}}
                  {:process 2 :type :ok :f :rename-list-page :value {:keys ["ren-b"] :truncated? false :single-page? true}}]
            dead (conj base
                       {:process 3 :type :invoke :f :rename-final-list :value {:prefix "ren-"}}
                       {:process 3 :type :fail :f :rename-final-list :error [:definite-fail nil "ConnectException" "refused"]})
            res-dead (checker/check chk {} (mk-history dead) {})
            res-missing (checker/check chk {} (mk-history base) {})]
        (is (false? (:valid? res-dead)))
        (is (some #(= :post-recovery-probe-failed (:type %)) (:errors res-dead)))
        (is (= :unknown (:valid? res-missing)))))

    (testing "JEP-03 fails closed when EVEN ONE post-recovery node probe fails"
      (let [chk (exw/express-session-expiry-checker)
            hist (mk-history
                  [{:process 0 :type :invoke :f :issue-session :invoke-ms t0}
                   {:process 0 :type :ok :f :issue-session :value {:session-fingerprint "fp1" :principal "jep03-stale-user" :principal-is-root? false :has-all-4-fields? true :issued-at-ms t0 :expiration-ms exp}}
                   {:process 1 :type :invoke :f :revoke-policy :invoke-ms (+ t0 10000)}
                   {:process 1 :type :ok :f :revoke-policy :value {:target-principal "jep03-stale-user" :target-fingerprint "fp1" :revoke-confirmed-ms (+ t0 11000)}}
                   {:process 2 :type :invoke :f :stale-op :invoke-ms (+ t0 20000) :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                   {:process 2 :type :fail :f :stale-op :status 403 :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                   {:process 2 :type :invoke :f :stale-op :invoke-ms (+ exp 5000) :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                   {:process 2 :type :fail :f :stale-op :status 400 :code "ExpiredToken" :value {:session-fingerprint "fp1" :principal "jep03-stale-user"}}
                   {:process 3 :type :invoke :f :refresh-op :invoke-ms (+ exp 6000) :value {:phase :recovery}}
                   {:process 3 :type :ok :f :refresh-op :value {:phase :recovery :refreshed? true :refresh-count 3 :session-fingerprint "r3" :node "n1"}}
                   {:process 4 :type :invoke :f :refresh-op :invoke-ms (+ exp 7000) :value {:phase :recovery}}
                   {:process 4 :type :fail :f :refresh-op :error [:definite-fail nil "ConnectException" "n2 dead"] :value {:phase :recovery :node "n2"}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :recovery-availability-failed (:type %)) (:errors res)))))

    (testing "JEP-04 fails closed when post-recovery :zone-final-read or :zone-final-list fails"
      (let [chk (exw/express-zone-checker)
            dead (mk-history
                  [{:process 0 :type :invoke :f :zone-put :value {:key "jep04-put-0"}}
                   {:process 0 :type :ok :f :zone-put :value {:key "jep04-put-0" :object-gen 1 :topology-gen 1 :sha256 "s1" :az :az-a}}
                   {:process 1 :type :invoke :f :foreign-zone-op}
                   {:process 1 :type :fail :f :foreign-zone-op :status 400}
                   {:process 2 :type :invoke :f :zone-final-read :value {:key "jep04-put-0"}}
                   {:process 2 :type :fail :f :zone-final-read :error [:definite-fail nil "ConnectException" "dead"] :value {:key "jep04-put-0"}}])
            res (checker/check chk {} dead {})]
        (is (false? (:valid? res)))
        (is (some #(= :post-recovery-probe-failed (:type %)) (:errors res)))))

    (testing "JEP-05 fails closed when post-recovery :rolling-final-gp-read / :rolling-final-dir-read / :rolling-final-node-check fails"
      (let [chk (exw/express-rolling-checker)
            dead (mk-history
                  [{:process 0 :type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}
                   {:process 0 :type :ok :f :gp-cas-commit :value {:key "jep05-gp-cas-0" :seq 0 :sha256 "s0"}}
                   {:process 1 :type :invoke :f :activate-express-capability}
                   {:process 1 :type :ok :f :activate-express-capability :value {:activated? true}}
                   {:process 2 :type :invoke :f :dir-write :value {:key "jep05-dir-0"}}
                   {:process 2 :type :ok :f :dir-write :value {:key "jep05-dir-0" :seq 1 :chunk-id 1 :write-offset-bytes 0 :sha256 "d0" :cluster-phase :activated}}
                   {:process 3 :type :invoke :f :post-activation-downgrade}
                   {:process 3 :type :fail :f :post-activation-downgrade :value {:two-binary? true :downgrade-refused? true}}
                   {:process 4 :type :invoke :f :rolling-final-node-check}
                   {:process 4 :type :fail :f :rolling-final-node-check :error [:definite-fail nil "ConnectException" "dead"]}])
            res (checker/check chk {} dead {})]
        (is (false? (:valid? res)))
        (is (some #(= :post-recovery-probe-failed (:type %)) (:errors res)))))

    (testing "JEP-06 fails closed when post-recovery :mixed-final-read fails, and returns :unknown without final reads"
      (let [chk (exw/express-mixed-checker)
            base [{:process 0 :type :invoke :f :mixed-create :value {:key "jep06-k1" :object-id "oid-1" :payload-len ml1 :if-none-match "*"}}
                  {:process 0 :type :ok :f :mixed-create :value {:key "jep06-k1" :object-id "oid-1" :payload-len ml1 :raw-etag "\"e1\"" :if-none-match "*"}}
                  {:process 1 :type :invoke :f :mixed-read :value {:key "jep06-k1"}}
                  {:process 1 :type :ok :f :mixed-read :value {:key "jep06-k1" :found? true :object-id "oid-1" :chunk-seqs [0] :length ml1}}]
            dead (conj base
                       {:process 2 :type :invoke :f :mixed-final-read :value {:key "jep06-k1"}}
                       {:process 2 :type :fail :f :mixed-final-read :error [:definite-fail nil "ConnectException" "dead"] :value {:key "jep06-k1"}})
            res-dead (checker/check chk {} (mk-history dead) {})
            res-missing (checker/check chk {} (mk-history base) {})]
        (is (false? (:valid? res-dead)))
        (is (some #(= :post-recovery-probe-failed (:type %)) (:errors res-dead)))
        (is (= :unknown (:valid? res-missing)))))))

(deftest express-admin-management-routing-test
  (let [calls (atom [])
        s3 "http://127.0.0.1:19000"
        mgmt "http://127.0.0.1:19001"
        base {:http nil :endpoint s3 :access-key "ak" :secret-key "sk"}]
    (with-redefs [admin/admin-request! (fn [req]
                                         (swap! calls conj [(:endpoint req) (:method req) (:path req)])
                                         {:status 200 :body "{}"})]
      (testing "observation-route {:historical? false :port 19001} routes capabilities and IAM v3 calls to port 19001"
        (let [opts (assoc base :observation-route {:historical? false :port 19001})]
          (admin/runtime-capabilities! opts)
          (admin/add-user! (assoc opts :user-access-key "u1" :user-secret-key "s1"))
          (admin/set-user-status! (assoc opts :user-access-key "u1" :status "disabled"))
          (admin/add-canned-policy! (assoc opts :policy-name "p1" :policy-json "{}"))
          (admin/set-user-policy! (assoc opts :policy-name "p1" :user-access-key "u1"))
          (is (= [[mgmt "GET" "/rustfs/admin/v4/runtime/capabilities"]
                  [mgmt "PUT" "/rustfs/admin/v3/add-user?accessKey=u1"]
                  [mgmt "PUT" "/rustfs/admin/v3/set-user-status?accessKey=u1&status=disabled"]
                  [mgmt "PUT" "/rustfs/admin/v3/add-canned-policy?name=p1"]
                  [mgmt "PUT" "/rustfs/admin/v3/set-user-or-group-policy?policyName=p1&userOrGroup=u1&isGroup=false"]]
                 @calls))))
      (testing "explicit :admin-endpoint overrides S3 endpoint while historical and unrouted calls fall back to S3"
        (reset! calls [])
        (admin/runtime-capabilities! (assoc base :admin-endpoint mgmt))
        (admin/add-user! (assoc base :admin-endpoint mgmt :user-access-key "u1" :user-secret-key "s1"))
        (admin/runtime-capabilities! (assoc base :observation-route {:historical? true :port 19001}))
        (admin/add-user! (assoc base :user-access-key "u1" :user-secret-key "s1"))
        (is (= [[mgmt "GET" "/rustfs/admin/v4/runtime/capabilities"]
                [mgmt "PUT" "/rustfs/admin/v3/add-user?accessKey=u1"]
                [s3 "GET" "/rustfs/admin/v4/runtime/capabilities"]
                [s3 "PUT" "/rustfs/admin/v3/add-user?accessKey=u1"]]
               @calls))))))

(deftest express-deny-policy-and-pre-express-downgrade-probe-test
  (testing "express-user-deny-policy-json separates s3express:* and s3:* into single-family statements"
    (let [raw (exw/express-user-deny-policy-json
               "arn:aws:s3express:us-east-1:123456789012:bucket/jepsen--use1-az4--x-s3"
               "us-east-1"
               "jepsen--use1-az4--x-s3")]
      (is (str/includes? raw "\"Sid\":\"DenyExpressSession\""))
      (is (str/includes? raw "\"Sid\":\"DenyExpressObjects\""))
      (is (not (str/includes? raw "[\"s3express:*\",\"s3:*\"]")))))
  (testing "post-activation-downgrade detects live pre-Express HTTP refusal and rejects same-SHA or accepting binaries"
    (let [old-sha "6130025d04d79bc59c5aba8a574c27fea4338b5a473ea8ab260722e57c55a248"
          new-sha "24e28e02228f792c9b04fcd62484ad7d01cde6fef45dacc45b705f631476dd37"
          mode (atom :pre-express)]
      (with-express-server
        (fn [exchange {:keys [method path query]} _]
          (cond
            (= "/rustfs/admin/v4/runtime/capabilities" path)
            (if (= :pre-express @mode)
              (send-xml! exchange 200 "{}" {"Content-Type" "application/json"})
              (send-xml! exchange 200 "{\"s3_express\":{\"directory_read_v1\":true,\"directory_write_v1\":true}}" {"Content-Type" "application/json"}))

            (and (= "GET" method) (= "/" path) (= "session=" query))
            (if (= :pre-express @mode)
              (send-xml! exchange 403 "<Error><Code>AccessDenied</Code></Error>")
              (send-xml! exchange 200 (str "<CreateSessionResult><Credentials><AccessKeyId>AK</AccessKeyId><SecretAccessKey>SK</SecretAccessKey><SessionToken>TK</SessionToken><Expiration>" (.plusSeconds (Instant/now) 300) "</Expiration></Credentials></CreateSessionResult>")))

            :else
            (send-xml! exchange 404 "<Error><Code>NoSuchKey</Code></Error>")))
        (fn [endpoint _]
          (let [port (.getPort (java.net.URI/create endpoint))
                base-test {:nodes ["127.0.0.1"] :s3-port port
                           :access-key "rustfsadmin" :secret-key "rustfsadmin"
                           :express-zone-id "use1-az4" :express-region "us-east-1" :express-domain "amazonaws.com"
                           :bucket "jepsen" :request-timeout-ms 2000
                           :upgrade-from-binary "/tmp/old" :local-binary "/tmp/new"
                           :candidate-sha256 new-sha}
                w (exw/express-rolling-workload base-test)
                cl (client/open! (:client w) base-test "127.0.0.1")]
            (try
              ;; 1. Distinct pre-Express binary without s3_express capability that refuses CreateSession -> downgrade refused
              (with-redefs [rnem/swap-node-binary!
                            (fn [_ _ target _]
                              {:swapped? true :restarted? true
                               :binary-sha256 (if (= :old target) old-sha new-sha)})]
                (let [dg (client/invoke! cl base-test {:type :invoke :f :post-activation-downgrade})]
                  (is (= :fail (:type dg)))
                  (is (true? (get-in dg [:value :downgrade-refused?])))
                  (is (false? (get-in dg [:value :old-node-accepted?])))
                  (is (= :express-capability-refused (get-in dg [:value :refusal-stage])))))
              ;; 2. Negative control: same SHA as candidate -> never counted as downgrade refusal
              (with-redefs [rnem/swap-node-binary!
                            (fn [_ _ _ _]
                              {:swapped? true :restarted? true :binary-sha256 new-sha})]
                (let [dg (client/invoke! cl base-test {:type :invoke :f :post-activation-downgrade})]
                  (is (= :ok (:type dg)))
                  (is (false? (get-in dg [:value :downgrade-refused?])))
                  (is (true? (get-in dg [:value :old-node-accepted?])))))
              ;; 3. Negative control: binary advertising directory_write_v1 -> accepted (and fails checker)
              (reset! mode :accepting)
              (with-redefs [rnem/swap-node-binary!
                            (fn [_ _ target _]
                              {:swapped? true :restarted? true
                               :binary-sha256 (if (= :old target) old-sha new-sha)})]
                (let [dg (client/invoke! cl base-test {:type :invoke :f :post-activation-downgrade})]
                  (is (= :ok (:type dg)))
                  (is (false? (get-in dg [:value :downgrade-refused?])))
                  (is (true? (get-in dg [:value :old-node-accepted?])))))
              (finally
                (client/close! cl base-test)))))))))

;; ===========================================================================
;; 11. Independent CI Replay of Checked-In 17-VM Raw Live Histories (JEP-01..06)
;; ===========================================================================

(deftest s3express-live19-raw-histories-checker-replay-test
  (let [base-dir (io/file "test/resources/certification/s3express_live19")
        receipt-file (io/file base-dir "00-jepsen60-live19-receipt-and-verdict.json")
        _ (is (.isFile receipt-file) "Expected checked-in 17-VM live certification receipt JSON")
        receipt (json/read-str (slurp receipt-file) :key-fn keyword)
        candidate-sha (get-in receipt [:candidate_rustfs :binary_sha256])
        baseline-sha (get-in receipt [:upgrade_baseline_rustfs :binary_sha256])
        boot-ids (get-in receipt [:topology :boot_ids])
        read-history (fn [fname]
                       (let [f (io/file base-dir fname)]
                         (is (.isFile f) (str "Missing raw history file " fname))
                         (h/history (edn/read-string (str "[" (slurp f) "\n]")))))
        read-results (fn [fname]
                       (let [f (io/file base-dir fname)]
                         (is (.isFile f) (str "Missing checker results file " fname))
                         (edn/read-string {:default tagged-literal} (slurp f))))
        cases [{:id "JEP-01"
                :history "JEP-01-express-append-history.edn"
                :results "JEP-01-express-append-results.edn"
                :workload :express-append
                :opts {:nodes ["n1" "n2" "n3" "n4"] :candidate-sha256 candidate-sha}}
               {:id "JEP-02"
                :history "JEP-02-express-rename-history.edn"
                :results "JEP-02-express-rename-results.edn"
                :workload :express-rename
                :opts {:nodes ["n5" "n6" "n7" "n8"] :candidate-sha256 candidate-sha}}
               {:id "JEP-03"
                :history "JEP-03-express-session-expiry-history.edn"
                :results "JEP-03-express-session-expiry-results.edn"
                :workload :express-session-expiry
                :opts {:nodes ["m1" "m2" "m3" "m4"]
                       :express-min-renewals 2
                       :candidate-sha256 candidate-sha}}
               {:id "JEP-04"
                :history "JEP-04-express-zone-history.edn"
                :results "JEP-04-express-zone-results.edn"
                :workload :express-zone
                :opts {:nodes ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8" "n9" "n10" "n11" "n12"]
                       :pools 3
                       :candidate-sha256 candidate-sha}}
               {:id "JEP-05"
                :history "JEP-05-express-rolling-history.edn"
                :results "JEP-05-express-rolling-results.edn"
                :workload :express-rolling
                :opts {:nodes ["n1" "n2" "n3" "n4"]
                       :candidate-sha256 candidate-sha
                       :upgrade-from-binary "/opt/jepsen/rustfs-old"}}
               {:id "JEP-06"
                :history "JEP-06-express-mixed-history.edn"
                :results "JEP-06-express-mixed-results.edn"
                :workload :express-mixed
                :opts {:nodes ["n9" "n10" "n11" "n12"]
                       :knossos-time-limit-ms 90000
                       :candidate-sha256 candidate-sha}}]]
    (is (= "PASS" (get-in receipt [:verdict :status])))
    (is (= 16 (count boot-ids)))
    (is (= 16 (count (set (vals boot-ids)))))
    (is (= "24e28e02228f792c9b04fcd62484ad7d01cde6fef45dacc45b705f631476dd37" candidate-sha))
    (is (= "6130025d04d79bc59c5aba8a574c27fea4338b5a473ea8ab260722e57c55a248" baseline-sha))
    (doseq [{:keys [id history results workload opts]} cases]
      (testing (str "Replaying strengthened checker and operation-stats-checker on raw 17-VM history " id)
        (let [hist (read-history history)
              recorded (read-results results)
              w ((get exw/express-workloads workload) opts)
              w-res (checker/check (:checker w) opts hist {})
              s-res (checker/check (rcheck/operation-stats-checker) opts hist {})]
          (is (true? (:valid? recorded)) (str id " recorded results.edn not valid"))
          (is (true? (:valid? w-res)) (str id " replayed workload checker failed: " (pr-str w-res)))
          (is (empty? (:errors w-res)) (str id " replayed workload checker errors: " (pr-str (:errors w-res))))
          (is (true? (:valid? s-res)) (str id " replayed stats checker failed: " (pr-str s-res)))
          (when (= "JEP-03" id)
            (is (= ["m1" "m2" "m3" "m4"] (:recovery-nodes w-res)))
            (is (= 1 (:restorations-confirmed w-res))))
          (when (= "JEP-05" id)
            (is (true? (:mixed-interval-witnessed? w-res)))
            (is (pos? (:mixed-gp-commits w-res)))
            (is (pos? (:mixed-gp-reads w-res)))
            (is (= 1 (:baseline-capability-refusals w-res)))))))))
