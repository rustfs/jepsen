(ns rustfs.jepsen.s3-wire-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.s3 :as s3])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.io BufferedInputStream ByteArrayOutputStream]
           [java.net InetAddress InetSocketAddress ServerSocket Socket]
           [java.nio.charset StandardCharsets]
           [java.time Instant]
           [software.amazon.awssdk.core.exception SdkClientException]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- xml-response!
  [^HttpExchange exchange status xml]
  (let [body (.getBytes ^String xml StandardCharsets/UTF_8)]
    (.set (.getResponseHeaders exchange) "Content-Type" "application/xml")
    (.sendResponseHeaders exchange status (alength body))
    (with-open [output (.getResponseBody exchange)]
      (.write output body))))

(defn- with-s3-server
  [respond! run-test!]
  (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        requests (atom [])]
    (.createContext server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (with-open [^HttpExchange exchange exchange]
                          (let [req-body (with-open [body (.getRequestBody exchange)]
                                           (String. (.readAllBytes body) StandardCharsets/UTF_8))
                                request {:method (.getRequestMethod exchange)
                                         :query (.getQuery (.getRequestURI exchange))
                                         :body req-body
                                         :headers (into {} (map (fn [[k v]] [(str/lower-case k) (vec v)])
                                                                (.getRequestHeaders exchange)))}
                                attempt (count (swap! requests conj request))]
                            (respond! exchange request attempt))))))
    (.start server)
    (try
      (with-open [client (s3/make-client {:endpoint (str "http://127.0.0.1:" (.getPort (.getAddress server)))
                                         :access-key "test-access-key"
                                         :secret-key "test-secret-key"
                                         :timeout-ms 2000})]
        (run-test! client requests))
      (finally
        (.stop server 0)))))

(deftest mutations-have-one-wire-attempt
  (testing "a retryable service response cannot be replaced by a precondition failure"
    (with-s3-server
      (fn [exchange _ attempt]
        (if (= 1 attempt)
          (xml-response! exchange 503 "<Error><Code>SlowDown</Code></Error>")
          (xml-response! exchange 412 "<Error><Code>PreconditionFailed</Code></Error>")))
      (fn [client requests]
        (let [result (try
                       (s3/put-object! client "bucket" "key" "payload" :if-none-match "*")
                       (catch S3Exception e (s3/classify-exception e)))]
          (is (= {:status 503 :class :indeterminate}
                 (select-keys result [:status :class])))
          (is (= ["PUT"] (mapv :method @requests)))))))
  (testing "a bodyless delete with a dropped reply cannot be replayed by the HTTP transport"
    (with-s3-server
      (fn [exchange _ attempt]
        (when (> attempt 1)
          (.sendResponseHeaders ^HttpExchange exchange 204 -1)))
      (fn [client requests]
        (is (thrown? SdkClientException (s3/delete-object! client "bucket" "key")))
        (is (= ["DELETE"] (mapv :method @requests)))))))

(defn- list-page
  [key truncated? token]
  (str "<ListBucketResult><IsTruncated>" truncated? "</IsTruncated>"
       (when token (str "<NextContinuationToken>" token "</NextContinuationToken>"))
       "<Contents><Key>" key "</Key><Size>1</Size></Contents></ListBucketResult>"))

(deftest list-pagination-handles-opaque-tokens
  (with-s3-server
    (fn [exchange {:keys [query]} attempt]
      (cond
        (= 1 attempt) (xml-response! exchange 200 (list-page "first" true "opaque+/="))
        (and (= 2 attempt) (str/includes? query "continuation-token=opaque+/="))
        (xml-response! exchange 200 (list-page "second" false nil))
        :else (xml-response! exchange 400 "<Error><Code>InvalidArgument</Code></Error>")))
    (fn [client requests]
      (is (= ["first" "second"] (mapv :key (s3/list-objects! client "bucket" :prefix "prefix"))))
      (is (= 2 (count @requests)))
      (is (every? #(str/includes? (:query %) "prefix=prefix") @requests)))))

(deftest list-pagination-rejects-missing-and-cyclic-tokens
  (doseq [tokens [[nil] ["a" "b" "a"]]]
    (with-s3-server
      (fn [exchange _ attempt]
        (let [truncated? (<= attempt (count tokens))]
          (xml-response! exchange 200
                         (list-page "key" truncated? (get tokens (dec attempt))))))
      (fn [client requests]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"missing or repeated continuation token"
                              (s3/list-objects! client "bucket")))
        (is (= (count tokens) (count @requests)))))))

(defn- version-page
  [version-id truncated? [next-key next-version]]
  (str "<ListVersionsResult><IsTruncated>" truncated? "</IsTruncated>"
       (when next-key (str "<NextKeyMarker>" next-key "</NextKeyMarker>"))
       (when next-version (str "<NextVersionIdMarker>" next-version "</NextVersionIdMarker>"))
       "<Version><Key>key</Key><VersionId>" version-id "</VersionId></Version>"
       "</ListVersionsResult>"))

(deftest version-pagination-uses-both-markers
  (with-s3-server
    (fn [exchange {:keys [query]} attempt]
      (cond
        (= 1 attempt) (xml-response! exchange 200 (version-page "new" true ["key" "new"]))
        (and (= 2 attempt) (str/includes? query "key-marker=key")
             (str/includes? query "version-id-marker=new"))
        (xml-response! exchange 200 (version-page "null" true ["key" "null"]))
        (and (= 3 attempt) (str/includes? query "key-marker=key")
             (str/includes? query "version-id-marker=null"))
        (xml-response! exchange 200 (version-page "old" false nil))
        :else (xml-response! exchange 400 "<Error><Code>InvalidArgument</Code></Error>")))
    (fn [client requests]
      (is (= ["new" "null" "old"] (mapv :version-id (:versions (s3/list-versions! client "bucket")))))
      (is (= 3 (count @requests))))))

(deftest version-pagination-rejects-missing-and-cyclic-markers
  (doseq [markers [[nil] [["key" "a"] ["key" "b"] ["key" "a"]]]]
    (with-s3-server
      (fn [exchange _ attempt]
        (let [truncated? (<= attempt (count markers))]
          (xml-response! exchange 200
                         (version-page "version" truncated? (get markers (dec attempt))))))
      (fn [client requests]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"missing or repeated marker"
                              (s3/list-versions! client "bucket")))
        (is (= (count markers) (count @requests)))))))

(deftest ensure-bucket-object-lock-and-admin-sigv4-wire-test
  (testing "ensure-bucket! with :object-lock? true sends x-amz-bucket-object-lock-enabled header"
    (with-s3-server
      (fn [exchange {:keys [method]} _]
        (if (= "HEAD" method)
          (xml-response! exchange 404 "<Error><Code>NoSuchBucket</Code></Error>")
          (xml-response! exchange 200 "")))
      (fn [client requests]
        (s3/ensure-bucket! client "worm-bkt" :object-lock? true)
        (let [create-req (second @requests)]
          (is (= "PUT" (:method create-req)))
          (is (= ["true"] (get-in create-req [:headers "x-amz-bucket-object-lock-enabled"])))))))

  (testing "admin-request! attaches deterministic AWS4-HMAC-SHA256 Authorization, x-amz-date, and content hash"
    (let [fixed-instant (Instant/parse "2026-11-28T04:00:00Z")
          sig1 (admin/sign-sigv4-headers {:method "GET"
                                          :uri "http://127.0.0.1:9001/rustfs/admin/v5/scanner?view=DETAIL"
                                          :access-key "rustfsadmin"
                                          :secret-key "rustfsadmin"
                                          :instant fixed-instant})
          sig2 (admin/sign-sigv4-headers {:method "GET"
                                          :uri "http://127.0.0.1:9001/rustfs/admin/v5/scanner?view=DETAIL"
                                          :access-key "rustfsadmin"
                                          :secret-key "rustfsadmin"
                                          :instant fixed-instant})]
      (is (= sig1 sig2))
      (is (= "20261128T040000Z" (get sig1 "x-amz-date")))
      (is (str/starts-with? (get sig1 "Authorization")
                            "AWS4-HMAC-SHA256 Credential=rustfsadmin/20261128/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=")))
    (let [srv (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
          seen-auth (atom nil)]
      (.createContext srv "/"
                      (reify HttpHandler
                        (handle [_ exch]
                          (reset! seen-auth (.getFirst (.getRequestHeaders exch) "Authorization"))
                          (xml-response! exch 200 "{}"))))
      (.start srv)
      (try
        (let [http (admin/make-http-client 2000)
              resp (admin/admin-request! {:http http
                                          :endpoint "http://127.0.0.1:1"
                                          :admin-endpoint (str "http://127.0.0.1:" (.getPort (.getAddress srv)))
                                          :path (:scanner-status admin/paths)
                                          :access-key "rustfsadmin"
                                          :secret-key "rustfsadmin"})]
          (is (= 200 (:status resp)))
          (is (str/starts-with? (str @seen-auth) "AWS4-HMAC-SHA256 ")))
        (finally
          (.stop srv 0)))))

  (testing "SigV4 signs x-amz-security-token & content-type and supports byte[] bodies"
    (let [fixed-instant (Instant/parse "2026-11-28T04:00:00Z")
          sig (admin/sign-sigv4-headers {:method "POST"
                                         :uri "http://127.0.0.1:9000/rustfs/admin/v3/heal/test-bucket"
                                         :body (.getBytes "{\"scanMode\":2}" StandardCharsets/UTF_8)
                                         :headers {"Content-Type" "application/json"
                                                   "X-Amz-Security-Token" "tok-123"}
                                         :access-key "rustfsadmin"
                                         :secret-key "rustfsadmin"
                                         :instant fixed-instant})]
      (is (str/includes? (get sig "Authorization")
                         "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token,")))
    (let [srv (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
          captured (atom nil)]
      (.createContext srv "/"
                      (reify HttpHandler
                        (handle [_ exch]
                          (let [body-str (String. (.readAllBytes (.getRequestBody exch)) StandardCharsets/UTF_8)]
                            (reset! captured {:method (.getRequestMethod exch)
                                              :path (.getRawPath (.getRequestURI exch))
                                              :body body-str
                                              :auth (.getFirst (.getRequestHeaders exch) "Authorization")})
                            (xml-response! exch 200 "{}")))))
      (.start srv)
      (try
        (let [http (admin/make-http-client 2000)
              ep (str "http://127.0.0.1:" (.getPort (.getAddress srv)))]
          (try
            (let [resp (admin/trigger-bucket-heal! {:http http :endpoint "http://127.0.0.1:9000" :admin-endpoint ep :bucket "jepsen" :prefix "nested/a b"
                                                    :access-key "ak" :secret-key "sk"})]
              (is (= 200 (:status resp)))
              (is (= "POST" (:method @captured)))
              (is (= "/rustfs/admin/v5/healJobs" (:path @captured)))
              (is (= "jepsen" (get (admin/parse-json-body @captured) "bucket")))
              (is (= "nested/a b" (get (admin/parse-json-body @captured) "prefix")))
              (is (str/includes? (:body @captured) "\"scanMode\":2"))
              (is (str/includes? (:auth @captured) "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date")))
            ;; Also verify byte[] body does not throw ClassCastException
            (let [resp (admin/admin-request! {:http http :endpoint ep :method "PUT"
                                              :path "/rustfs/admin/v3/quota/jepsen"
                                              :body (.getBytes "{\"quota\":4096}" StandardCharsets/UTF_8)
                                              :access-key "ak" :secret-key "sk"})]
              (is (= 200 (:status resp)))
              (is (= "{\"quota\":4096}" (:body @captured))))
            ;; Verify webhook, replication target, tier, and ILM transition Admin v3 wire calls
            (admin/set-webhook-notification-target!
             {:http http :endpoint ep :observation-route {:historical? true}
              :target-name "jepsen" :webhook-url "http://control:9999/webhook"
              :access-key "ak" :secret-key "sk"})
            (is (= "PUT" (:method @captured)))
            (is (= "/rustfs/admin/v3/target/notify_webhook/jepsen" (:path @captured)))
            (is (str/includes? (:body @captured) "http://control:9999/webhook"))
            (admin/set-remote-replication-target!
             {:http http :endpoint ep :observation-route {:historical? true}
              :source-bucket "src" :target-bucket "dst"
              :target-endpoint "http://n1:9000" :target-access-key "ak" :target-secret-key "sk"
              :access-key "ak" :secret-key "sk"})
            (is (= "PUT" (:method @captured)))
            (is (= "/rustfs/admin/v3/set-remote-target" (:path @captured)))
            (is (str/includes? (:body @captured) "\"targetbucket\":\"dst\""))
            (admin/add-s3-tier!
             {:http http :endpoint ep :observation-route {:historical? true}
              :tier-name "JEPSEN-COLD" :target-endpoint "http://n1:9000"
              :target-bucket "cold-bkt" :target-access-key "ak" :target-secret-key "sk"
              :access-key "ak" :secret-key "sk"})
            (is (= "PUT" (:method @captured)))
            (is (= "/rustfs/admin/v3/tier" (:path @captured)))
            (is (str/includes? (:body @captured) "\"name\":\"JEPSEN-COLD\""))
            (admin/trigger-ilm-transition-run!
             {:http http :endpoint ep :observation-route {:historical? true}
              :bucket "jepsen" :prefix "cold-" :tier "JEPSEN-COLD"
              :access-key "ak" :secret-key "sk"})
            (is (= "POST" (:method @captured)))
            (is (= "/rustfs/admin/v3/ilm/transition/run" (:path @captured)))
            ;; Verify current and historical Console bucket permission checks (#10673).
            (doseq [cors-action ["s3:PutBucketCORS" "s3:PutBucketCors"]
                    [route expected] [[{} "/rustfs/admin/v5/account:checkPermissions"]
                                      [{:historical? true} "/rustfs/admin/v4/account/permissions"]]]
              (let [checks (admin/bucket-settings-permission-checks "jepsen" cors-action)
                    resp (admin/query-account-permissions!
                          {:http http :endpoint ep :admin-endpoint ep :checks checks :observation-route route
                           :access-key "ak" :secret-key "sk"})]
                (is (= 200 (:status resp)))
                (is (= "POST" (:method @captured)))
                (is (= expected (:path @captured)))
                (is (str/includes? (:body @captured) (str "\"id\":\"3\",\"action\":\"" cors-action "\"")))
                (is (str/includes? (:body @captured) "\"id\":\"6\",\"action\":\"admin:SetBucketQuota\""))
                (is (str/includes? (:auth @captured) "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date"))))
            (finally
              (admin/close-http-client! http))))
        (finally
          (.stop srv 0))))))

(deftest encrypted-version-round-trip-uses-the-version-query-and-response-headers
  (with-s3-server
    (fn [exchange req _]
      (let [^HttpExchange exchange exchange
            headers (.getResponseHeaders exchange)
            partial? (some? (get-in req [:headers "range"]))
            body (.getBytes (if partial? "bc" "abcd") StandardCharsets/UTF_8)]
        (doseq [[k v] {"x-amz-version-id" "historical-1" "x-amz-server-side-encryption" "aws:kms"
                       "x-amz-server-side-encryption-aws-kms-key-id" "key-1"}] (.set headers k v))
        (if (= "PUT" (:method req))
          (.sendResponseHeaders exchange 200 -1)
          (do (when partial? (.set headers "Content-Range" "bytes 1-2/4"))
              (.sendResponseHeaders exchange (if partial? 206 200) (alength body))
              (with-open [out (.getResponseBody exchange)] (.write out body))))))
    (fn [client seen]
      (let [p (s3/put-object! client "bucket" "key" "abcd" :kms-key-id "key-1")
            g (s3/get-object! client "bucket" "key" :version-id "historical-1")
            r (s3/get-object-range! client "bucket" "key" 1 2 :version-id "historical-1")
            [put get range-get] @seen]
        (is (= ["aws:kms"] (get-in put [:headers "x-amz-server-side-encryption"])))
        (is (= ["key-1"] (get-in put [:headers "x-amz-server-side-encryption-aws-kms-key-id"])))
        (is (every? #(and (= "historical-1" (:version-id %)) (= "aws:kms" (:encryption %)) (= "key-1" (:kms-key-id %))) [p g r]))
        (is (= ["versionId=historical-1" "versionId=historical-1"] (mapv :query [get range-get])))
        (is (= ["bytes=1-2"] (get-in range-get [:headers "range"])))
        (is (= 2 (:content-length r) (:length r)))
        (is (= [(s3/sha256-hex "abcd") (s3/sha256-hex "bc") 206 "bytes 1-2/4"]
               [(:sha256 g) (:sha256 r) (:status r) (:content-range r)]))))))

(deftest encrypted-put-can-select-an-algorithm-without-naming-a-key
  (with-s3-server
    (fn [^HttpExchange exchange _ _] (.sendResponseHeaders exchange 200 -1))
    (fn [client seen]
      (s3/put-object! client "bucket" "s3" "abcd" :encryption "AES256")
      (s3/put-object! client "bucket" "kms" "abcd" :encryption "aws:kms")
      (is (= [[["AES256"] nil] [["aws:kms"] nil]]
             (mapv (fn [{:keys [headers]}]
                     ((juxt #(get % "x-amz-server-side-encryption")
                            #(get % "x-amz-server-side-encryption-aws-kms-key-id")) headers))
                   @seen))))))

(deftest purge-and-delete-bucket-wire-test-bugs-15-and-18
  (testing "clean purge + DeleteBucket + absent HeadBucket succeeds"
    (let [live-keys (atom #{"k1" "k2"})
          bucket-exists? (atom true)]
      (with-s3-server
        (fn [exchange {:keys [method query]} _]
          (let [uri-path (.getRawPath (.getRequestURI ^HttpExchange exchange))]
            (cond
              (and (= "GET" method) (= "/storm-bkt" uri-path))
              (let [items (apply str (for [k (sort @live-keys)]
                                       (str "<Contents><Key>" k "</Key><Size>1</Size></Contents>")))]
                (xml-response! exchange 200
                               (str "<ListBucketResult><IsTruncated>false</IsTruncated>" items "</ListBucketResult>")))

              (and (= "DELETE" method) (str/starts-with? uri-path "/storm-bkt/"))
              (let [k (subs uri-path (count "/storm-bkt/"))]
                (swap! live-keys disj k)
                (.sendResponseHeaders ^HttpExchange exchange 204 -1))

              (and (= "DELETE" method) (= "/storm-bkt" uri-path))
              (do (reset! bucket-exists? false)
                  (.sendResponseHeaders ^HttpExchange exchange 204 -1))

              (and (= "HEAD" method) (= "/storm-bkt" uri-path))
              (.sendResponseHeaders ^HttpExchange exchange (if @bucket-exists? 200 404) -1)

              :else
              (xml-response! exchange 400 (str "<Error><Code>Unexpected</Code><Message>" method " " uri-path " " query "</Message></Error>")))))
        (fn [client _]
          (let [res (s3/purge-and-delete-bucket! client "storm-bkt")]
            (is (= 2 (:purged-objects res)))
            (is (= 0 (:remaining-objects res)))
            (is (true? (:delete-bucket-ok? res)))
            (is (false? (:bucket-not-empty? res)))
            (is (true? (:absent-after-delete? res))))))))

  (testing "DeleteBucket returning 409 BucketNotEmpty is flagged explicitly"
    (with-s3-server
      (fn [exchange {:keys [method]} _]
        (cond
          (= "GET" method)
          (xml-response! exchange 200 "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")

          (= "DELETE" method)
          (xml-response! exchange 409 "<Error><Code>BucketNotEmpty</Code><Message>The bucket you tried to delete is not empty</Message></Error>")

          (= "HEAD" method)
          (.sendResponseHeaders ^HttpExchange exchange 200 -1)

          :else
          (.sendResponseHeaders ^HttpExchange exchange 200 -1)))
      (fn [client _]
        (let [res (s3/purge-and-delete-bucket! client "storm-bkt")]
          (is (false? (:delete-bucket-ok? res)))
          (is (true? (:bucket-not-empty? res)))
          (is (false? (:service-unavailable? res)))
          (is (false? (:absent-after-delete? res)))
          (is (= "BucketNotEmpty" (get-in res [:delete-error :code])))))))

  (testing "DeleteBucket returning 503 ServiceUnavailable is flagged explicitly for Bug #21"
    (with-s3-server
      (fn [exchange {:keys [method]} _]
        (cond
          (= "GET" method)
          (xml-response! exchange 200 "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")

          (= "DELETE" method)
          (xml-response! exchange 503 "<Error><Code>ServiceUnavailable</Code><Message>Please reduce your request rate.</Message></Error>")

          (= "HEAD" method)
          (.sendResponseHeaders ^HttpExchange exchange 200 -1)

          :else
          (.sendResponseHeaders ^HttpExchange exchange 200 -1)))
      (fn [client _]
        (let [res (s3/purge-and-delete-bucket! client "storm-bkt")]
          (is (false? (:delete-bucket-ok? res)))
          (is (false? (:bucket-not-empty? res)))
          (is (true? (:service-unavailable? res)))
          (is (number? (:delete-bucket-duration-ms res)))
          (is (not (neg? (:delete-bucket-duration-ms res))))
          (is (= 503 (get-in res [:delete-error :status])))
          (is (= "ServiceUnavailable" (get-in res [:delete-error :code]))))))))

(defn- read-wire-line!
  [^BufferedInputStream in]
  (let [buf (ByteArrayOutputStream.)]
    (loop [prev -1]
      (let [b (.read in)]
        (cond
          (= -1 b) (when (pos? (.size buf)) (String. (.toByteArray buf) StandardCharsets/ISO_8859_1))
          (= 10 b) (let [raw (.toByteArray buf)
                         len (if (and (= 13 prev) (pos? (alength raw))) (dec (alength raw)) (alength raw))]
                     (String. raw 0 len StandardCharsets/ISO_8859_1))
          :else (do (.write buf b) (recur b)))))))

(defn- read-wire-exact!
  [^BufferedInputStream in ^long n]
  (let [out (byte-array n)]
    (loop [off 0]
      (when (< off n)
        (let [r (.read in out off (- n off))]
          (when (pos? r) (recur (+ off r))))))
    out))

(defn- with-raw-http1-server
  [mode run-fn]
  (let [srv (ServerSocket. 0 8 (InetAddress/getByName "127.0.0.1"))
        port (.getLocalPort srv)
        store (atom {})
        accepted (atom 0)
        worker (future
                 (try
                   (with-open [^Socket sock (.accept srv)]
                     (swap! accepted inc)
                     (.setTcpNoDelay sock true)
                     (.setSoTimeout sock 3000)
                     (let [in (BufferedInputStream. (.getInputStream sock) 4096)
                           out (.getOutputStream sock)
                           write-str! (fn [^String s]
                                        (.write out (.getBytes s StandardCharsets/ISO_8859_1))
                                        (.flush out))]
                       (loop []
                         (when-let [req-line (read-wire-line! in)]
                           (let [[method path] (str/split req-line #"\s+")
                                 hdrs (loop [h {}]
                                        (let [l (read-wire-line! in)]
                                          (if (or (nil? l) (= "" l))
                                            h
                                            (let [idx (str/index-of l ":")]
                                              (recur (if idx
                                                       (assoc h (str/lower-case (str/trim (subs l 0 idx)))
                                                              (str/trim (subs l (inc idx))))
                                                       h))))))
                                 cl (Long/parseLong (get hdrs "content-length" "0"))
                                 expect-100? (= "100-continue" (str/lower-case (get hdrs "expect" "")))
                                 client-close? (= "close" (str/lower-case (get hdrs "connection" "")))]
                             (cond
                               (and (= "PUT" method) (zero? cl))
                               (case mode
                                 :compliant-with-100
                                 (do
                                   (when expect-100? (write-str! "HTTP/1.1 100 Continue\r\n\r\n"))
                                   (swap! store assoc path (byte-array 0))
                                   (write-str! "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
                                   (when-not client-close? (recur)))

                                 :compliant-skip-100-on-empty
                                 (do
                                   (swap! store assoc path (byte-array 0))
                                   (write-str! "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
                                   (when-not client-close? (recur)))

                                 :stray-100-after-empty-put
                                 (do
                                   (swap! store assoc path (byte-array 0))
                                   ;; Bug #20: stray 100 Continue emitted AFTER 200 OK desynchronizes keep-alive!
                                   (write-str! "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n")
                                   (when-not client-close? (recur)))

                                 :close-after-empty-put
                                 (do
                                   (swap! store assoc path (byte-array 0))
                                   (write-str! "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"))

                                 ;; Default for other modes (stall-nonempty-100, truncate-nonempty-body)
                                 (do
                                   (when expect-100? (write-str! "HTTP/1.1 100 Continue\r\n\r\n"))
                                   (swap! store assoc path (byte-array 0))
                                   (write-str! "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
                                   (when-not client-close? (recur))))

                               (and (= "PUT" method) (pos? cl))
                               (if (= :stall-nonempty-100 mode)
                                 ;; Bug #20: stall without sending 100 Continue
                                 (Thread/sleep 600)
                                 (do
                                   (when expect-100? (write-str! "HTTP/1.1 100 Continue\r\n\r\n"))
                                   (let [body (read-wire-exact! in cl)]
                                     (swap! store assoc path (if (= :truncate-nonempty-body mode) (byte-array 0) body)))
                                   (write-str! "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
                                   (when-not client-close? (recur))))

                               (= "GET" method)
                               (let [^bytes data (or (get @store path) (byte-array 0))
                                     conn-hdr (if client-close? "close" "keep-alive")]
                                 (write-str! (str "HTTP/1.1 200 OK\r\nContent-Length: " (alength data)
                                                  "\r\nConnection: " conn-hdr "\r\n\r\n"))
                                 (when (pos? (alength data))
                                   (.write out data)
                                   (.flush out))
                                 (when-not client-close? (recur)))))))))
                   (catch Throwable _)))]
    (try
      (run-fn (str "http://127.0.0.1:" port) accepted)
      (finally
        (try (.close srv) (catch Throwable _))
        (deref worker 2000 nil)))))

(deftest expect-100-continue-keepalive-wire-interop-test-bug-20
  (let [probe (fn [ep]
                (s3/probe-expect-100-continue-keepalive!
                 {:endpoint ep
                  :bucket "bkt"
                  :key-prefix "wire-k"
                  :payload "rustfs-nonempty-100-continue-body"
                  :access-key "ak"
                  :secret-key "sk"
                  :timeout-ms 2000
                  :expect-timeout-ms 250}))]
    (testing "compliant HTTP/1.1 keep-alive server with 100 Continue on both 0-byte and non-empty PUT passes on one socket"
      (with-raw-http1-server :compliant-with-100
        (fn [ep accepted]
          (let [res (probe ep)]
            (is (true? (:ok? res)))
            (is (true? (:reused-connection? res)))
            (is (empty? (:anomalies res)))
            (is (= 4 (count (:steps res))))
            (is (= 1 @accepted))))))

    (testing "compliant HTTP/1.1 server skipping 100 Continue on 0-byte PUT but continuing non-empty PUT passes cleanly"
      (with-raw-http1-server :compliant-skip-100-on-empty
        (fn [ep accepted]
          (let [res (probe ep)]
            (is (true? (:ok? res)))
            (is (true? (:reused-connection? res)))
            (is (empty? (:anomalies res)))
            (is (= 1 @accepted))))))

    (testing "stray 100 Continue after 0-byte PUT desynchronizes keep-alive framing and is caught"
      (with-raw-http1-server :stray-100-after-empty-put
        (fn [ep _]
          (let [res (probe ep)]
            (is (false? (:ok? res)))
            (is (some #(= :keepalive-framing-desync (:type %)) (:anomalies res)))))))

    (testing "stalled non-empty Expect: 100-continue PUT is caught as :missing-100-continue-on-nonempty-put"
      (with-raw-http1-server :stall-nonempty-100
        (fn [ep _]
          (let [res (probe ep)]
            (is (false? (:ok? res)))
            (is (= :missing-100-continue-on-nonempty-put (:type (first (:anomalies res)))))))))

    (testing "premature Connection: close after 0-byte PUT is caught as :keepalive-framing-desync"
      (with-raw-http1-server :close-after-empty-put
        (fn [ep _]
          (let [res (probe ep)]
            (is (false? (:ok? res)))
            (is (= :keepalive-framing-desync (:type (first (:anomalies res)))))))))

    (testing "truncated non-empty object readback after Expect: 100-continue PUT is caught as :nonempty-payload-mismatch"
      (with-raw-http1-server :truncate-nonempty-body
        (fn [ep _]
          (let [res (probe ep)]
            (is (false? (:ok? res)))
            (is (= :nonempty-payload-mismatch (:type (first (:anomalies res)))))))))))

(deftest delete-recovery-status-and-immediate-delete-bucket-wire-bug-22
  (testing "bucket-not-empty-error? handles 409 BucketNotEmpty variants cleanly without false positives"
    (is (true? (s3/bucket-not-empty-error? {:status 409 :code "BucketNotEmpty" :message "The bucket you tried to delete is not empty"})))
    (is (true? (s3/bucket-not-empty-error? {:status 409 :code "bucketnotempty" :message ""})))
    (is (true? (s3/bucket-not-empty-error? {:status 409 :code nil :message "The bucket you tried to delete is not empty"})))
    (is (false? (s3/bucket-not-empty-error? {:status 409 :code "BucketAlreadyOwnedByYou" :message "already owned"})))
    (is (false? (s3/bucket-not-empty-error? nil))))

  (testing "immediate post-heal DeleteBucket on 0-live-object bucket records clean convergence timing (Bug #22B/C)"
    (let [bucket-exists? (atom true)]
      (with-s3-server
        (fn [exchange {:keys [method]} _]
          (let [uri-path (.getRawPath (.getRequestURI ^HttpExchange exchange))]
            (cond
              (and (= "GET" method) (= "/bug22-bkt" uri-path))
              (xml-response! exchange 200 "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")

              (and (= "DELETE" method) (= "/bug22-bkt" uri-path))
              (do (reset! bucket-exists? false)
                  (.sendResponseHeaders ^HttpExchange exchange 204 -1))

              (and (= "HEAD" method) (= "/bug22-bkt" uri-path))
              (.sendResponseHeaders ^HttpExchange exchange (if @bucket-exists? 200 404) -1)

              :else
              (.sendResponseHeaders ^HttpExchange exchange 400 -1))))
        (fn [client _]
          (let [res (s3/purge-and-delete-bucket! client "bug22-bkt")]
            (is (= 0 (:purged-objects res)))
            (is (= 0 (:remaining-objects res)))
            (is (true? (:delete-bucket-ok? res)))
            (is (false? (:bucket-not-empty? res)))
            (is (false? (:service-unavailable? res)))
            (is (true? (:absent-after-delete? res)))
            (is (number? (:delete-bucket-duration-ms res)))
            (is (< (:delete-bucket-duration-ms res) expansion/default-delete-recovery-wake-threshold-ms)))))))

  (testing "admin/scanner-status! HTTP wire payload decodes clean and Bug #22A zombie delete_recovery_status"
    (let [payload-atom (atom "{\"enabled\":true,\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"dropped_bucket_not_found\":2}}")
          server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)]
      (.createContext server "/"
                      (reify HttpHandler
                        (handle [_ exchange]
                          (with-open [^HttpExchange exchange exchange]
                            (let [body (.getBytes ^String @payload-atom StandardCharsets/UTF_8)]
                              (.set (.getResponseHeaders exchange) "Content-Type" "application/json")
                              (.sendResponseHeaders exchange 200 (alength body))
                              (with-open [out (.getResponseBody exchange)]
                                (.write out body)))))))
      (.start server)
      (let [http (admin/make-http-client 2000)
            endpoint (str "http://127.0.0.1:" (.getPort (.getAddress server)))]
        (try
          (let [resp1 (admin/scanner-status! {:http http :endpoint "http://127.0.0.1:1"
                                              :admin-endpoint endpoint
                                              :access-key "test-access-key"
                                              :secret-key "test-secret-key"
                                              :timeout-ms 2000})
                parsed1 (expansion/parse-delete-recovery-status resp1)]
            (is (= 200 (:status resp1)))
            (is (= 0 (:pending-keys parsed1)))
            (is (= 0 (:failed parsed1)))
            (is (= 2 (:dropped-bucket-not-found parsed1))))
          (reset! payload-atom
                  "{\"enabled\":true,\"delete_recovery_status\":{\"pending_keys\":[\"bug22-bkt/bug22-k-0\"],\"failed\":4}}")
          (let [resp2 (admin/scanner-status! {:http http :endpoint "http://127.0.0.1:1"
                                              :admin-endpoint endpoint
                                              :access-key "test-access-key"
                                              :secret-key "test-secret-key"
                                              :timeout-ms 2000})
                parsed2 (expansion/parse-delete-recovery-status resp2)
                eval2 (expansion/evaluate-delete-recovery-convergence
                       {:deleted-buckets ["bug22-bkt"]
                        :delete-recovery-statuses {"n1" resp2}})]
            (is (= 1 (:pending-keys parsed2)))
            (is (= 4 (:failed parsed2)))
            (is (= #{"bug22-bkt"} (:pending-buckets parsed2)))
            (is (false? (:valid? eval2)))
            (is (some #(= :delete-recovery-status-zombie-failed (:type %)) (:errors eval2)))
            (is (some #(= :delete-recovery-leaked-pending-keys (:type %)) (:errors eval2))))
          (finally
            (admin/close-http-client! http)
            (.stop server 0)))))))

(deftest get-and-head-object-extract-tag-count-header
  (testing "get-object! and head-object! parse x-amz-tagging-count when present and return nil when absent"
    (with-s3-server
      (fn [exchange {:keys [method]} attempt]
        (let [^HttpExchange exchange exchange
              headers (.getResponseHeaders exchange)
              body (.getBytes "tagged-body" StandardCharsets/UTF_8)]
          (.set headers "ETag" "\"etag-1\"")
          (.set headers "x-amz-version-id" "v-tag-1")
          (when (<= attempt 2)
            (.set headers "x-amz-tagging-count" "3"))
          (if (= "HEAD" method)
            (do (.set headers "Content-Length" (str (alength body)))
                (.sendResponseHeaders exchange 200 -1))
            (do (.sendResponseHeaders exchange 200 (alength body))
                (with-open [out (.getResponseBody exchange)]
                  (.write out body))))))
      (fn [client _]
        (let [g1 (s3/get-object! client "bucket" "tagged-k" :version-id "v-tag-1")
              h1 (s3/head-object! client "bucket" "tagged-k" :version-id "v-tag-1")
              g2 (s3/get-object! client "bucket" "untagged-k")
              h2 (s3/head-object! client "bucket" "untagged-k")]
          (is (= 3 (:tag-count g1)))
          (is (= 3 (:tag-count h1)))
          (is (nil? (:tag-count g2)))
          (is (nil? (:tag-count h2))))))))

(deftest set-bucket-versioning-supports-enabled-and-suspended
  (testing "set-bucket-versioning! sends Enabled and Suspended XML payloads and rejects invalid statuses"
    (with-s3-server
      (fn [exchange _ _]
        (xml-response! exchange 200 ""))
      (fn [client requests]
        (is (= :ok (s3/set-bucket-versioning! client "ver-bkt" :enabled)))
        (is (= :ok (s3/set-bucket-versioning! client "ver-bkt" :suspended)))
        (let [[r1 r2] @requests]
          (is (= "PUT" (:method r1)))
          (is (= "versioning" (:query r1)))
          (is (str/includes? (:body r1) "<Status>Enabled</Status>"))
          (is (= "PUT" (:method r2)))
          (is (= "versioning" (:query r2)))
          (is (str/includes? (:body r2) "<Status>Suspended</Status>")))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unsupported bucket versioning status"
                              (s3/set-bucket-versioning! client "ver-bkt" :invalid)))))))

(deftest delete-objects-wire-preconditions-and-timeout-override
  (testing "delete-objects! serializes per-row If-Match ETag, LastModifiedTime, Size and parses per-row Deleted/Error"
    (with-s3-server
      (fn [exchange _ _]
        (xml-response!
         exchange 200
         (str "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
              "<Deleted><Key>k-cond</Key><DeleteMarker>true</DeleteMarker><DeleteMarkerVersionId>dm-1</DeleteMarkerVersionId></Deleted>"
              "<Error><Key>k-cond</Key><Code>PreconditionFailed</Code><Message>ETag mismatch</Message></Error>"
              "</DeleteResult>")))
      (fn [client requests]
        (let [mtime (Instant/parse "2026-12-01T10:15:30Z")
              res (s3/delete-objects!
                   client "cond-bkt"
                   [{:key "k-cond"
                     :if-match "\"valid-etag\""
                     :if-match-last-modified-time mtime
                     :if-match-size 4096}
                    {:key "k-cond"
                     :if-match "\"stale-etag\""}]
                   :timeout-ms 10000)
              req (first @requests)]
          (is (= "POST" (:method req)))
          (is (= "delete" (:query req)))
          (is (str/includes? (:body req) "<ETag>&quot;valid-etag&quot;</ETag>"))
          (is (str/includes? (:body req) "<ETag>&quot;stale-etag&quot;</ETag>"))
          (is (str/includes? (:body req) "<LastModifiedTime>"))
          (is (str/includes? (:body req) "<Size>4096</Size>"))
          (is (= [{:key "k-cond" :version-id nil :delete-marker? true :delete-marker-version-id "dm-1"}]
                 (:deleted res)))
          (is (= [{:key "k-cond" :version-id nil :code "PreconditionFailed" :message "ETag mismatch"}]
                 (:errors res)))))))

  (testing "delete-objects! honors per-call :timeout-ms override"
    (with-s3-server
      (fn [exchange _ _]
        (Thread/sleep 700)
        (xml-response! exchange 200 "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>"))
      (fn [client _]
        (is (thrown? SdkClientException
                     (s3/delete-objects! client "slow-bkt" [{:key "slow-k"}] :timeout-ms 150)))))))

(deftest list-parts-asserts-non-truncated-response
  (testing "list-parts! returns parts only when IsTruncated is explicitly false"
    (with-s3-server
      (fn [exchange _ _]
        (xml-response!
         exchange 200
         (str "<ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
              "<Bucket>bkt</Bucket><Key>mp</Key><UploadId>uid-1</UploadId>"
              "<IsTruncated>false</IsTruncated>"
              "<Part><PartNumber>1</PartNumber><ETag>\"etag-1\"</ETag><Size>64</Size></Part>"
              "</ListPartsResult>")))
      (fn [client _]
        (is (= [{:part-number 1 :etag "etag-1" :size 64}]
               (s3/list-parts! client "bkt" "mp" "uid-1"))))))

  (testing "list-parts! throws when IsTruncated is true or omitted"
    (doseq [xml [(str "<ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                      "<Bucket>bkt</Bucket><Key>mp</Key><UploadId>uid-1</UploadId>"
                      "<IsTruncated>true</IsTruncated>"
                      "</ListPartsResult>")
                 (str "<ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                      "<Bucket>bkt</Bucket><Key>mp</Key><UploadId>uid-1</UploadId>"
                      "</ListPartsResult>")]]
      (with-s3-server
        (fn [exchange _ _]
          (xml-response! exchange 200 xml))
        (fn [client _]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"IsTruncated"
                                (s3/list-parts! client "bkt" "mp" "uid-1"))))))))

(deftest post-object-sigv4-policy-lifetime-wire-test
  (testing "build-sigv4-post-form signs against signed-at UTC day across midnight and submits over HTTP (#10856)"
    (let [signed-at (Instant/parse "2026-12-22T23:50:00Z")
          expires-at (Instant/parse "2026-12-23T05:50:00Z")
          form (s3/build-sigv4-post-form
                {:bucket "skew-bkt"
                 :key "logs/aged.log"
                 :payload "aged-post-body"
                 :access-key "ak-test"
                 :secret-key "sk-test"
                 :region "us-east-1"
                 :signed-at signed-at
                 :expires-at expires-at
                 :success-action-status 204})]
      (is (= "20261222T235000Z" (:amz-date form)))
      (is (= "20261222" (:date-stamp form)))
      (is (= "ak-test/20261222/us-east-1/s3/aws4_request" (:credential form)))
      (is (str/includes? (:policy-json form) "\"expiration\":\"2026-12-23T05:50:00Z\""))
      (is (str/includes? (:policy-json form) "{\"x-amz-date\":\"20261222T235000Z\"}"))
      (is (= 64 (count (:signature form)))))
    (let [srv (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
          captured (atom nil)]
      (.createContext srv "/"
                      (reify HttpHandler
                        (handle [_ exch]
                          (let [body-str (String. (.readAllBytes (.getRequestBody exch)) StandardCharsets/UTF_8)
                                ctype (.getFirst (.getRequestHeaders exch) "Content-Type")
                                path (.getRawPath (.getRequestURI exch))]
                            (reset! captured {:method (.getRequestMethod exch)
                                              :path path
                                              :content-type ctype
                                              :body body-str})
                            (if (str/includes? body-str "logs/future.log")
                              (xml-response! exch 403 "<Error><Code>RequestTimeTooSkewed</Code></Error>")
                              (do (.sendResponseHeaders exch 204 -1)
                                  (.close exch)))))))
      (.start srv)
      (try
        (let [http (admin/make-http-client 2000)
              ep (str "http://127.0.0.1:" (.getPort (.getAddress srv)))
              now (Instant/now)]
          (try
            (let [aged (s3/post-object-form!
                        {:http http :endpoint ep :bucket "skew-bkt" :key "logs/aged.log"
                         :payload "aged-ok" :access-key "ak" :secret-key "sk"
                         :signed-at (.minusSeconds now 3600)
                         :expires-at (.plusSeconds now 18000)})]
              (is (= 204 (:status aged)))
              (is (= "POST" (:method @captured)))
              (is (= "/skew-bkt" (:path @captured)))
              (is (str/starts-with? (str (:content-type @captured)) "multipart/form-data; boundary="))
              (is (str/includes? (:body @captured) "aged-ok")))
            (let [future-resp (s3/post-object-form!
                               {:http http :endpoint ep :bucket "skew-bkt" :key "logs/future.log"
                                :payload "future-bad" :access-key "ak" :secret-key "sk"
                                :signed-at (.plusSeconds now 1200)
                                :expires-at (.plusSeconds now 7200)})]
              (is (= 403 (:status future-resp)))
              (is (= "RequestTimeTooSkewed" (:error-code future-resp))))
            (finally
              (admin/close-http-client! http))))
        (finally
          (.stop srv 0))))))

(deftest list-resumes-one-bounded-page-with-an-opaque-token
  (with-s3-server
    (fn [exchange {:keys [query]} _]
      (if (and (str/includes? query "continuation-token=opaque+/=")
               (str/includes? query "max-keys=10"))
        (xml-response! exchange 200 (list-page "second" false nil))
        (xml-response! exchange 400 "<Error><Code>InvalidArgument</Code></Error>")))
    (fn [client requests]
      (let [page (s3/list-objects-v2! client "bucket" {:continuation-token "opaque+/=" :max-keys 10})]
        (is (= ["second"] (:keys page)))
        (is (= 1 (count @requests)))))))

(deftest list-parts-response-must-identify-the-requested-upload
  (doseq [[b k u] [["other" "mp" "uid"] ["bkt" "other" "uid"]
                   ["bkt" "mp" "other"] [nil nil nil]]]
    (with-s3-server
      (fn [exchange _ _]
        (xml-response! exchange 200
                       (str "<ListPartsResult><IsTruncated>false</IsTruncated>"
                            (when b (str "<Bucket>" b "</Bucket>"))
                            (when k (str "<Key>" k "</Key>"))
                            (when u (str "<UploadId>" u "</UploadId>"))
                            "</ListPartsResult>")))
      (fn [client _]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unexpected bucket"
                              (s3/list-parts! client "bkt" "mp" "uid")))))))

(deftest local-replication-reads-are-per-request
  (with-s3-server
    (fn [exchange _ _] (xml-response! exchange 200 "payload"))
    (fn [client requests]
      (doseq [local? [true false]]
        (is (= "payload" (:body (s3/get-object! client "bucket" "key"
                                                :replication-local? local? :version-id "v1")))))
      (is (= [["false"] nil]
             (mapv #(get-in % [:headers "x-minio-source-proxy-request"]) @requests)))
      (is (every? #(str/includes? (:query %) "versionId=v1") @requests)))))

(deftest dedicated-management-origin-test
  (let [s3 "http://n1:9000"
        current {:local-binary "candidate" :version "1.0.7"}
        nodes (atom #{"n1"})
        mixed (assoc current :historical-admin-nodes nodes)
        target (fn [test path]
                 (#'admin/request-target s3 nil path (admin/observation-route test)))
        scanner (:scanner-status admin/paths)]
    (doseq [k [:scanner-status :account-info :data-usage :storage-info :cluster :delete-recovery
               :top-locks :audit-targets :multipart-realtime :background-heal-status
               :replacement-recovery :mrf-status :mrf-responsibilities :health-info]]
      (let [path (k admin/paths)]
        (is (= ["http://n1:9001" path] (target current path)))))
    (doseq [path ["/" "/iceberg/v1/config" "/rustfs/admin/v3/info"]]
      (is (= [s3 path] (target current path)))
      (is (= [s3 path] (#'admin/request-target s3 "http://n1:19001" path nil))))
    (is (= [s3 "/rustfs/admin/v3/scanner/status"] (target {:version "1.0.7"} scanner)))
    (is (= [s3 "/rustfs/admin/v3/info"] (target mixed (:cluster admin/paths))))
    (is (= [s3 "/rustfs/admin/v3/top/locks"] (target mixed (:top-locks admin/paths))))
    (is (= [s3 "/rustfs/admin/v3/audit/target/list"] (target mixed (:audit-targets admin/paths))))
    (is (= [s3 "/rustfs/admin/v3/realtime?n=1&types=512"] (target mixed (:multipart-realtime admin/paths))))
    (is (= ["http://n1:9001" "/rustfs/admin/media/v5/realtime?n=1&types=512"]
           (target current (:multipart-realtime admin/paths))))
    (reset! nodes #{})
    (is (= ["http://n1:9001" scanner] (target mixed scanner)))
    (is (= ["http://n1:19001" scanner]
           (target (assoc current :rustfs-env {:RUSTFS_CONSOLE_ADDRESS "0.0.0.0:19001"}) scanner)))
    (is (= ["https://[::1]:19001" scanner]
           (#'admin/request-target "https://[::1]:19000/" nil scanner nil)))
    (is (thrown? clojure.lang.ExceptionInfo
                 (target (assoc current :rustfs-env {:RUSTFS_CONSOLE_ADDRESS ":9000"}) scanner)))
    (is (thrown? clojure.lang.ExceptionInfo (admin/management-port 65535)))
    (is (thrown? clojure.lang.ExceptionInfo (#'admin/request-target "http://n1" nil scanner nil)))))

(deftest wait-for-v5-traversal
  (let [reply (fn [job state]
                {:status 200 :body (format "{\"name\":\"healJobs/%s\",\"progress\":{\"state\":\"%s\"}}" job state)})]
    (doseq [[job state] [["other" "SUCCEEDED"] ["one" "FAILED"] ["one" "PARTIAL"] ["one" "CANCELLED"] ["one" "SUCCEEDED"]]]
      (let [poll (atom nil)]
        (with-redefs [admin/trigger-bucket-heal! (constantly (reply "one" "RUNNING"))
                      admin/admin-request! (fn [request] (reset! poll request) (reply job state))]
          (if (and (= "one" job) (= "SUCCEEDED" state))
            (is (:heal-complete? (admin/wait-bucket-heal! {})))
            (is (thrown? clojure.lang.ExceptionInfo (admin/wait-bucket-heal! {}))))
          (is (= ["GET" "/rustfs/admin/v5/healJobs/one"] ((juxt :method :path) @poll))))))))
