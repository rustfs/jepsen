(ns rustfs.jepsen.tls-protocol-switch-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.history :as h]
            [jepsen.nemesis :as nemesis]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer HttpsConfigurator HttpsParameters HttpsServer]
           [java.io File]
           [java.net InetSocketAddress URI]
           [java.nio.charset StandardCharsets]
           [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.security KeyStore MessageDigest]
           [javax.net.ssl KeyManagerFactory SSLContext SSLSession SSLSocket X509TrustManager]
           [org.apache.http.conn.ssl DefaultHostnameVerifier]
           [software.amazon.awssdk.core.exception SdkClientException]))

(defn- delete-tree!
  [^File f]
  (when (and f (.exists f))
    (when (.isDirectory f)
      (doseq [child (.listFiles f)]
        (delete-tree! child)))
    (.delete f)))

(defn- run-keytool!
  [& args]
  (let [keytool (str (System/getProperty "java.home") "/bin/keytool")
        {:keys [exit out err]} (apply shell/sh keytool args)]
    (when-not (zero? exit)
      (throw (ex-info "keytool command failed" {:args args :exit exit :out out :err err})))
    out))

(defn- generate-ca-and-wildcard-certs!
  "Generate an ephemeral test CA + wildcard `*.rustfs.com.cn` server PKCS12
  keystore (with SAN `DNS:*.rustfs.com.cn,DNS:localhost,IP:127.0.0.1`) and
  an unrelated wrong CA PEM using the JDK's `keytool`."
  [^File dir]
  (let [pass "changeit"
        ca-p12 (.getAbsolutePath (io/file dir "ca.p12"))
        ca-pem (.getAbsolutePath (io/file dir "ca.pem"))
        wrong-ca-p12 (.getAbsolutePath (io/file dir "wrong-ca.p12"))
        wrong-ca-pem (.getAbsolutePath (io/file dir "wrong-ca.pem"))
        srv-p12 (.getAbsolutePath (io/file dir "server.p12"))
        srv-csr (.getAbsolutePath (io/file dir "server.csr"))
        srv-pem (.getAbsolutePath (io/file dir "server.pem"))]
    (run-keytool! "-genkeypair" "-alias" "rustfs-ca" "-keyalg" "RSA" "-keysize" "2048"
                  "-validity" "2" "-dname" "CN=RustFS Jepsen Test CA"
                  "-ext" "bc=ca:true"
                  "-keystore" ca-p12 "-storetype" "PKCS12" "-storepass" pass "-keypass" pass)
    (run-keytool! "-exportcert" "-rfc" "-alias" "rustfs-ca"
                  "-keystore" ca-p12 "-storepass" pass "-file" ca-pem)
    (run-keytool! "-genkeypair" "-alias" "wrong-ca" "-keyalg" "RSA" "-keysize" "2048"
                  "-validity" "2" "-dname" "CN=Wrong Test CA"
                  "-ext" "bc=ca:true"
                  "-keystore" wrong-ca-p12 "-storetype" "PKCS12" "-storepass" pass "-keypass" pass)
    (run-keytool! "-exportcert" "-rfc" "-alias" "wrong-ca"
                  "-keystore" wrong-ca-p12 "-storepass" pass "-file" wrong-ca-pem)
    (run-keytool! "-genkeypair" "-alias" "server" "-keyalg" "RSA" "-keysize" "2048"
                  "-validity" "2" "-dname" "CN=*.rustfs.com.cn"
                  "-keystore" srv-p12 "-storetype" "PKCS12" "-storepass" pass "-keypass" pass)
    (run-keytool! "-certreq" "-alias" "server"
                  "-keystore" srv-p12 "-storepass" pass "-file" srv-csr)
    (run-keytool! "-gencert" "-alias" "rustfs-ca"
                  "-keystore" ca-p12 "-storepass" pass
                  "-infile" srv-csr "-outfile" srv-pem "-rfc"
                  "-ext" "SAN=dns:*.rustfs.com.cn,dns:localhost,ip:127.0.0.1"
                  "-ext" "KU=digitalSignature,keyEncipherment"
                  "-ext" "EKU=serverAuth")
    (run-keytool! "-importcert" "-noprompt" "-alias" "rustfs-ca"
                  "-keystore" srv-p12 "-storepass" pass "-file" ca-pem)
    (run-keytool! "-importcert" "-noprompt" "-alias" "server"
                  "-keystore" srv-p12 "-storepass" pass "-file" srv-pem)
    {:ca-pem ca-pem
     :wrong-ca-pem wrong-ca-pem
     :server-p12 srv-p12
     :password pass}))

(defn- md5-hex
  [^bytes data]
  (let [md (MessageDigest/getInstance "MD5")]
    (.update md data)
    (apply str (map #(format "%02x" (bit-and % 0xff)) (.digest md)))))
(defn- server-ssl-context
  [p12-path password]
  (let [ks (KeyStore/getInstance "PKCS12")
        pass (.toCharArray ^String password)]
    (with-open [in (io/input-stream p12-path)]
      (.load ks in pass))
    (let [kmf (KeyManagerFactory/getInstance (KeyManagerFactory/getDefaultAlgorithm))]
      (.init kmf ks pass)
      (doto (SSLContext/getInstance "TLS")
        (.init (.getKeyManagers kmf) nil nil)))))

(defn- handle-s3-register-exchange!
  "Stateful in-memory S3 register backend shared across HTTP and HTTPS servers
  to simulate linearizable PUT/GET/DELETE/If-Match/If-None-Match across scheme
  switches."
  [store-atom ^HttpExchange exchange]
  (with-open [^HttpExchange exchange exchange]
    (let [method (.getRequestMethod exchange)
          path (.getPath (.getRequestURI exchange))
          query (or (.getQuery (.getRequestURI exchange)) "")
          req-body (with-open [in (.getRequestBody exchange)]
                     (.readAllBytes in))
          req-headers (into {} (map (fn [[k v]] [(str/lower-case k) (first v)]))
                            (.getRequestHeaders exchange))
          parts (remove str/blank? (str/split path #"/"))
          [bucket obj-key] (if (>= (count parts) 2)
                             [(first parts) (str/join "/" (rest parts))]
                             [(first parts) nil])
          send-bytes! (fn [status content-type ^bytes bytes etag]
                        (.set (.getResponseHeaders exchange) "Content-Type" content-type)
                        (when etag
                          (.set (.getResponseHeaders exchange) "ETag" etag))
                        (.sendResponseHeaders exchange status (alength bytes))
                        (with-open [out (.getResponseBody exchange)]
                          (.write out bytes)))
          send-empty! (fn [status etag]
                        (when etag
                          (.set (.getResponseHeaders exchange) "ETag" etag))
                        (.sendResponseHeaders exchange status -1))]
      (cond
        ;; Bucket head/create/list
        (nil? obj-key)
        (cond
          (= "HEAD" method)
          (if (contains? @store-atom bucket)
            (send-empty! 200 nil)
            (send-empty! 404 nil))

          (= "PUT" method)
          (do
            (swap! store-atom update bucket #(or % {}))
            (send-empty! 200 nil))

          (= "GET" method)
          (let [objs (get @store-atom bucket {})
                items (apply str (for [[k {:keys [etag body]}] (sort-by key objs)]
                                   (str "<Contents><Key>" k "</Key><Size>" (alength ^bytes body) "</Size>"
                                        "<ETag>" etag "</ETag></Contents>")))
                xml (str "<ListBucketResult><Name>" bucket "</Name><IsTruncated>false</IsTruncated>"
                         items "</ListBucketResult>")]
            (send-bytes! 200 "application/xml" (.getBytes xml StandardCharsets/UTF_8) nil))

          :else
          (send-bytes! 400 "application/xml"
                       (.getBytes (str "<Error><Code>InvalidRequest</Code><Query>" query "</Query></Error>")
                                  StandardCharsets/UTF_8)
                       nil))

        ;; Object PUT
        (= "PUT" method)
        (let [if-none-match (get req-headers "if-none-match")
              if-match (get req-headers "if-match")
              existing (get-in @store-atom [bucket obj-key])]
          (cond
            (and (= "*" if-none-match) (some? existing))
            (send-bytes! 412 "application/xml"
                         (.getBytes "<Error><Code>PreconditionFailed</Code></Error>" StandardCharsets/UTF_8)
                         nil)

            (and (some? if-match)
                 (or (nil? existing)
                     (not= (s3/normalize-etag if-match) (s3/normalize-etag (:etag existing)))))
            (send-bytes! 412 "application/xml"
                         (.getBytes "<Error><Code>PreconditionFailed</Code></Error>" StandardCharsets/UTF_8)
                         nil)

            :else
            (let [etag (str "\"" (md5-hex req-body) "\"")]
              (swap! store-atom assoc-in [bucket obj-key] {:body req-body :etag etag})
              (send-empty! 200 etag))))

        ;; Object GET
        (= "GET" method)
        (if-let [{:keys [body etag]} (get-in @store-atom [bucket obj-key])]
          (send-bytes! 200 "application/octet-stream" body etag)
          (send-bytes! 404 "application/xml"
                       (.getBytes "<Error><Code>NoSuchKey</Code></Error>" StandardCharsets/UTF_8)
                       nil))

        ;; Object DELETE
        (= "DELETE" method)
        (do
          (swap! store-atom update bucket dissoc obj-key)
          (send-empty! 204 nil))

        :else
        (send-empty! 405 nil)))))

(deftest bidirectional-endpoint-scheme-and-uniform-w-multipool-test
  (testing "bidirectional HTTP <-> HTTPS endpoint URL transitions preserve host, port, and path"
    (let [http-ep "http://p0-n1.rustfs.com.cn:9000"
          https-ep "https://p0-n1.rustfs.com.cn:9000"
          step1 (topo/retarget-endpoint-url http-ep :https)
          step2 (topo/retarget-endpoint-url step1 :http)
          step3 (topo/retarget-endpoint-url step2 :https)]
      (is (= https-ep step1))
      (is (= http-ep step2))
      (is (= https-ep step3))
      (is (= http-ep (topo/endpoint-url "p0-n1.rustfs.com.cn" 9000 :http)))
      (is (= https-ep (topo/endpoint-url "p0-n1.rustfs.com.cn" 9000 :https)))
      (is (= "https" (topo/flip-scheme :http)))
      (is (= "http" (topo/flip-scheme :https)))
      (is (= "https://p0-n1.rustfs.com.cn:9000/var/lib/rustfs/data1"
             (topo/retarget-endpoint-url "http://p0-n1.rustfs.com.cn:9000/var/lib/rustfs/data1" :https)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unsupported RustFS endpoint scheme"
                            (topo/normalize-scheme :ftp)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Cannot retarget"
                            (topo/retarget-endpoint-url "ftp://p0-n1.rustfs.com.cn:9000" :https)))))

  (testing "active-scheme-atom dynamically drives endpoint-url transitions"
    (let [scheme-atom (atom "http")
          test-map {:active-scheme-atom scheme-atom :s3-port 9000}]
      (is (= "http://p0-n1.rustfs.com.cn:9000" (topo/endpoint-url "p0-n1.rustfs.com.cn" 9000 test-map)))
      (reset! scheme-atom "https")
      (is (= "https://p0-n1.rustfs.com.cn:9000" (topo/endpoint-url "p0-n1.rustfs.com.cn" 9000 test-map)))
      (reset! scheme-atom "http")
      (is (= "http://p0-n1.rustfs.com.cn:9000" (topo/endpoint-url "p0-n1.rustfs.com.cn" 9000 test-map)))))

  (testing "uniform-W multi-pool topologies (3x2+3x2, 4x4+4x8, 8x8+8x8) validate and format volumes across HTTP <-> HTTPS"
    (let [s-3x2 (topo/validate-uniform-multi-pool! "3x2 + 3x2")
          s-4x4-4x8 (topo/validate-uniform-multi-pool! "4x4 + 4x8")
          s-8x8 (topo/validate-uniform-multi-pool! "8x8 + 8x8")]
      (is (= 6 (:nodes s-3x2)))
      (is (= 12 (:drives s-3x2)))
      (is (= 6 (:set-size s-3x2)))
      (is (= 3 (:parity s-3x2)))
      (is (= [[1 6 3] [1 6 3]] (:geometry-tuples s-3x2)))

      (is (= 8 (:nodes s-4x4-4x8)))
      (is (= 48 (:drives s-4x4-4x8)))
      (is (= 16 (:set-size s-4x4-4x8)))
      (is (= 4 (:parity s-4x4-4x8)))
      (is (= [[1 16 4] [2 16 4]] (:geometry-tuples s-4x4-4x8)))

      (is (= 16 (:nodes s-8x8)))
      (is (= 128 (:drives s-8x8)))
      (is (= 16 (:set-size s-8x8)))
      (is (= 4 (:parity s-8x8)))
      (is (= [[4 16 4] [4 16 4]] (:geometry-tuples s-8x8))))

    (let [nodes-3x2 ["p0-n1.rustfs.com.cn" "p0-n2.rustfs.com.cn" "p0-n3.rustfs.com.cn"
                     "p1-n1.rustfs.com.cn" "p1-n2.rustfs.com.cn" "p1-n3.rustfs.com.cn"]
          vols-http (topo/heterogeneous-volumes-arg nodes-3x2 "3x2 + 3x2" 9000 "/var/lib/rustfs/data" :http)
          vols-https (topo/retarget-volumes-arg vols-http :https)
          vols-back (topo/retarget-volumes-arg vols-https :http)]
      (is (= (str "http://p0-n{1...3}.rustfs.com.cn:9000/var/lib/rustfs/data{1...2} "
                  "http://p1-n{1...3}.rustfs.com.cn:9000/var/lib/rustfs/data{1...2}")
             vols-http))
      (is (= (str "https://p0-n{1...3}.rustfs.com.cn:9000/var/lib/rustfs/data{1...2} "
                  "https://p1-n{1...3}.rustfs.com.cn:9000/var/lib/rustfs/data{1...2}")
             vols-https))
      (is (= vols-http vols-back))
      (is (= ["https" "https"] (mapv :scheme (topo/parse-volumes-arg vols-https)))))

    (let [nodes-4x4-4x8 (into (mapv #(str "p0-n" % ".rustfs.com.cn") (range 1 5))
                              (mapv #(str "p1-n" % ".rustfs.com.cn") (range 1 5)))
          vols (topo/heterogeneous-volumes-arg nodes-4x4-4x8 "4x4 + 4x8" 9000 "/var/lib/rustfs/data" :https)]
      (is (= (str "https://p0-n{1...4}.rustfs.com.cn:9000/var/lib/rustfs/data{1...4} "
                  "https://p1-n{1...4}.rustfs.com.cn:9000/var/lib/rustfs/data{1...8}")
             vols))))

  (testing "negative mismatched stripe-width W multi-pool topologies are strictly rejected"
    (doseq [bad-spec ["3x2 + 4x4" "2x4 + 1x4" "1x1 + 1x4" "4x2 + 4x4" [:3x2 :4x8]]]
      (is (false? (topo/uniform-pool-geometry? bad-spec)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"uniform erasure stripe-width"
                            (topo/validate-uniform-multi-pool! bad-spec))))))

(deftest custom-ca-and-wildcard-domain-tls-verification-test
  (let [tmp-dir (.toFile (Files/createTempDirectory "rustfs-jepsen-tls-test" (make-array FileAttribute 0)))
        {:keys [ca-pem wrong-ca-pem server-p12 password]} (generate-ca-and-wildcard-certs! tmp-dir)
        ssl-ctx (server-ssl-context server-p12 password)
        store (atom {"jepsen" {}})
        https-server (HttpsServer/create (InetSocketAddress. "127.0.0.1" 0) 0)]
    (.setHttpsConfigurator
     https-server
     (proxy [HttpsConfigurator] [ssl-ctx]
       (configure [^HttpsParameters params]
         (let [engine (.createSSLEngine ssl-ctx)]
           (.setSSLParameters params (.getDefaultSSLParameters ssl-ctx))
           (.setNeedClientAuth params false)))))
    (.createContext https-server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (handle-s3-register-exchange! store exchange))))
    (.start https-server)
    (try
      (let [port (.getPort (.getAddress https-server))
            endpoint (str "https://127.0.0.1:" port)
            ca-pem-text (slurp ca-pem)]
        (testing "S3 and Admin clients WITHOUT custom CA reject self-signed TLS"
          (with-open [untrusted-s3 (s3/make-client {:endpoint endpoint
                                                    :access-key "rustfsadmin"
                                                    :secret-key "rustfsadmin"
                                                    :timeout-ms 2000})]
            (is (thrown? SdkClientException (s3/list-objects! untrusted-s3 "jepsen"))))
          (let [untrusted-http (admin/make-http-client 2000)]
            (try
              (is (thrown? Exception
                           (admin/admin-request! {:http untrusted-http
                                                  :endpoint endpoint
                                                  :path "/jepsen"
                                                  :timeout-ms 2000})))
              (finally (admin/close-http-client! untrusted-http)))))

        (testing "S3 client with wrong custom CA rejects server"
          (with-open [wrong-s3 (s3/make-client {:endpoint endpoint
                                                :access-key "rustfsadmin"
                                                :secret-key "rustfsadmin"
                                                :tls-ca-cert wrong-ca-pem
                                                :trust-system-cas? false
                                                :timeout-ms 2000})]
            (is (thrown? SdkClientException (s3/list-objects! wrong-s3 "jepsen")))))

        (testing "S3 and Admin clients WITH custom CA file or PEM string + system trust store succeed"
          (with-open [trusted-s3 (s3/make-client {:endpoint endpoint
                                                  :access-key "rustfsadmin"
                                                  :secret-key "rustfsadmin"
                                                  :tls-ca-cert ca-pem
                                                  :trust-system-cas? true
                                                  :timeout-ms 2000})
                      pem-only-s3 (s3/make-client {:endpoint endpoint
                                                   :access-key "rustfsadmin"
                                                   :secret-key "rustfsadmin"
                                                   :ca-cert-pem ca-pem-text
                                                   :trust-system-cas? false
                                                   :timeout-ms 2000})]
            (s3/put-object! trusted-s3 "jepsen" "tls-key" "101")
            (is (= "101" (:body (s3/get-object! pem-only-s3 "jepsen" "tls-key")))))
          (let [trusted-http (admin/make-http-client 2000 {:tls-ca-cert ca-pem :trust-system-cas? true})]
            (try
              (let [resp (admin/admin-request! {:http trusted-http
                                                :endpoint endpoint
                                                :path "/jepsen"
                                                :timeout-ms 2000})]
                (is (= 200 (:status resp)))
                (is (str/includes? (:body resp) "tls-key")))
              (finally (admin/close-http-client! trusted-http)))))

        (testing "trust store builder combines system CAs when enabled and isolates custom CA when disabled"
          (let [combined-tms (admin/build-trust-managers {:tls-ca-cert ca-pem :trust-system-cas? true})
                custom-only-tms (admin/build-trust-managers {:tls-ca-cert ca-pem :trust-system-cas? false})
                ^X509TrustManager combined-tm (first combined-tms)
                ^X509TrustManager custom-only-tm (first custom-only-tms)]
            (is (> (count (.getAcceptedIssuers combined-tm))
                   (count (.getAcceptedIssuers custom-only-tm))))
            (is (= 1 (count (.getAcceptedIssuers custom-only-tm))))
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Cannot disable system CAs"
                                  (admin/build-trust-managers {:trust-system-cas? false})))))

        (testing "wildcard *.rustfs.com.cn SAN verification on live TLS SSLSession"
          (let [client-ctx (admin/build-ssl-context {:tls-ca-cert ca-pem :trust-system-cas? false})
                factory (.getSocketFactory client-ctx)
                hv (DefaultHostnameVerifier.)]
            (with-open [^SSLSocket sock (.createSocket factory "127.0.0.1" (int port))]
              (.startHandshake sock)
              (let [^SSLSession session (.getSession sock)]
                (is (true? (.verify hv "p0-n1.rustfs.com.cn" session)))
                (is (true? (.verify hv "p1-n4.rustfs.com.cn" session)))
                (is (false? (.verify hv "rustfs.com.cn" session)))
                (is (false? (.verify hv "a.b.rustfs.com.cn" session)))
                (is (false? (.verify hv "p0-n1.evil.com" session)))))
            (is (true? (topo/wildcard-hostname-matches? "*.rustfs.com.cn" "p0-n1.rustfs.com.cn")))
            (is (false? (topo/wildcard-hostname-matches? "*.rustfs.com.cn" "rustfs.com.cn")))
            (is (false? (topo/wildcard-hostname-matches? "*.rustfs.com.cn" "a.b.rustfs.com.cn"))))))
      (finally
        (.stop https-server 0)
        (delete-tree! tmp-dir)))))

(deftest protocol-switch-nemesis-and-db-reconfigure-test
  (testing "core/rustfs-test accepts --s3-scheme, --tls-ca-cert, --tls-path, and :protocol-switch fault"
    (let [t (core/rustfs-test {:workload :register
                               :topology :3x2
                               :pools 2
                               :host-template "p0-n%d.rustfs.com.cn"
                               :nodes ["p0-n1.rustfs.com.cn" "p0-n2.rustfs.com.cn" "p0-n3.rustfs.com.cn"
                                       "p1-n1.rustfs.com.cn" "p1-n2.rustfs.com.cn" "p1-n3.rustfs.com.cn"]
                               :s3-scheme "https"
                               :tls-ca-cert "/etc/rustfs/ca.pem"
                               :tls-path "/etc/rustfs/tls"
                               :rate 10
                               :time-limit 5
                               :faults #{:protocol-switch}})]
      (is (= "https" @(:active-scheme-atom t)))
      (is (= "/etc/rustfs/ca.pem" (:tls-ca-cert t)))
      (is (= #{:switch-to-https :switch-to-http :switch-protocol :restore-protocol :wait-cluster-ready}
             (set (nemesis/fs (:nemesis t)))))))

  (testing "protocol-switch nemesis drives bidirectional http -> https -> http -> https -> restore restarts"
    (let [events (atom [])
          test-map {:topology :3x2
                    :pools 2
                    :nodes ["p0-n1.rustfs.com.cn" "p0-n2.rustfs.com.cn" "p0-n3.rustfs.com.cn"
                            "p1-n1.rustfs.com.cn" "p1-n2.rustfs.com.cn" "p1-n3.rustfs.com.cn"]
                    :s3-port 9000
                    :tls-path "/etc/rustfs/tls"
                    :tls-ca-cert "/etc/rustfs/ca.pem"
                    :active-scheme-atom (atom "http")
                    :dynamic-env-atom (atom {})}
          nem (rnem/protocol-switch-nemesis)]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    rdb/write-credentials! (constantly nil)
                    rdb/data-device-ids! (constantly ["1" "2"])
                    rdb/stop-node! (fn [_ n] (swap! events conj [:stop n]))
                    cu/start-daemon! (fn [opts & _]
                                       (swap! events conj [:start
                                                           (get-in opts [:env :RUSTFS_VOLUMES])
                                                           (get-in opts [:env :RUSTFS_TLS_PATH])]))
                    rdb/wait-ready! (fn [t n]
                                      (swap! events conj [:ready (topo/endpoint-url n (:s3-port t) t)]))]
        (nemesis/setup! nem test-map)
        (let [r1 (:value (nemesis/invoke! nem test-map {:f :switch-to-https}))
              r2 (:value (nemesis/invoke! nem test-map {:f :switch-to-http}))
              r3 (:value (nemesis/invoke! nem test-map {:f :switch-to-https}))
              r4 (:value (nemesis/invoke! nem test-map {:f :restore-protocol}))]
          (is (= "https" (:to r1)))
          (is (= "http" (:to r2)))
          (is (= "https" (:to r3)))
          (is (= "http" (:to r4)))
          (is (= [["http" "https"] ["https" "http"] ["http" "https"] ["https" "http"]]
                 (:transitions r4)))
          (is (= "http" @(:active-scheme-atom test-map)))
          (is (nil? (:RUSTFS_TLS_PATH @(:dynamic-env-atom test-map))))
          (let [starts (filter #(= :start (first %)) @events)
                readies (filter #(= :ready (first %)) @events)]
            (is (= 24 (count starts)))
            (is (every? #(and (str/starts-with? (second %) "https://")
                              (= "/etc/rustfs/tls" (nth % 2)))
                        (take 6 starts)))
            (is (every? #(and (str/starts-with? (second %) "http://")
                              (nil? (nth % 2)))
                        (take 6 (drop 6 starts))))
            (is (some #(= "https://p0-n1.rustfs.com.cn:9000" (second %)) readies))
            (is (some #(= "http://p0-n1.rustfs.com.cn:9000" (second %)) readies))))))))

(deftest https-register-retargeting-linearizability-across-scheme-switches-test
  (let [tmp-dir (.toFile (Files/createTempDirectory "rustfs-jepsen-reg-tls" (make-array FileAttribute 0)))
        {:keys [ca-pem server-p12 password]} (generate-ca-and-wildcard-certs! tmp-dir)
        ssl-ctx (server-ssl-context server-p12 password)
        store (atom {"jepsen" {}})
        http-server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        https-server (HttpsServer/create (InetSocketAddress. "127.0.0.1" 0) 0)]
    (.createContext http-server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (handle-s3-register-exchange! store exchange))))
    (.setHttpsConfigurator
     https-server
     (proxy [HttpsConfigurator] [ssl-ctx]
       (configure [^HttpsParameters params]
         (.setSSLParameters params (.getDefaultSSLParameters ssl-ctx)))))
    (.createContext https-server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (handle-s3-register-exchange! store exchange))))
    (.start http-server)
    (.start https-server)
    (try
      (let [http-port (.getPort (.getAddress http-server))
            https-port (.getPort (.getAddress https-server))
            scheme-atom (atom "http")
            test-map {:nodes ["127.0.0.1"]
                      :bucket "jepsen"
                      :access-key "rustfsadmin"
                      :secret-key "rustfsadmin"
                      :s3-port http-port
                      :active-scheme-atom scheme-atom
                      :tls-ca-cert ca-pem
                      :trust-system-cas? false
                      :knossos-time-limit-ms 10000}
            active-port #(if (= "https" @scheme-atom) https-port http-port)
            client-state (atom nil)
            c (client/open! (workloads/->RegisterClient nil "jepsen" "reg-k")
                            (assoc test-map :s3-port (active-port))
                            "127.0.0.1")
            history (atom [])
            run-op! (fn [idx op]
                      (let [t (assoc test-map :s3-port (active-port))
                            inv (assoc op :index idx :time (* idx 1000000) :process 0 :type :invoke)
                            res (client/invoke! c t inv)
                            done (assoc res :index (inc idx) :time (+ (* idx 1000000) 500000))]
                        (swap! history conj inv done)
                        done))]
        (try
          (client/setup! c (assoc test-map :s3-port (active-port)))
          ;; Phase 1 (HTTP): initial CAS from nil -> 1, read 1
          (let [d1 (run-op! 0 {:f :cas :register-key "reg-k" :value [nil 1]})
                d2 (run-op! 2 {:f :read :register-key "reg-k"})]
            (is (= :ok (:type d1)))
            (is (= :ok (:type d2)))
            (is (= 1 (:value d2))))

          ;; Phase 2 (HTTP -> HTTPS): re-target client automatically with custom CA
          (reset! scheme-atom "https")
          (let [d3 (run-op! 4 {:f :cas :register-key "reg-k" :value [1 2]})
                d4 (run-op! 6 {:f :read :register-key "reg-k"})]
            (is (= :ok (:type d3)))
            (is (= :ok (:type d4)))
            (is (= 2 (:value d4)))
            (is (= "https" (:scheme @(:conn-state c)))))

          ;; Phase 3 (HTTPS -> HTTP): re-target back to HTTP
          (reset! scheme-atom "http")
          (let [d5 (run-op! 8 {:f :write :register-key "reg-k" :value 3})
                d6 (run-op! 10 {:f :read :register-key "reg-k"})]
            (is (= :ok (:type d5)))
            (is (= 3 (:value d6)))
            (is (= "http" (:scheme @(:conn-state c)))))

          ;; Phase 4 (HTTP -> HTTPS): final switch back to HTTPS and CAS
          (reset! scheme-atom "https")
          (let [d7 (run-op! 12 {:f :cas :register-key "reg-k" :value [3 4]})
                d8 (run-op! 14 {:f :read :register-key "reg-k"})]
            (is (= :ok (:type d7)))
            (is (= 4 (:value d8)))
            (is (= "https" (:scheme @(:conn-state c)))))

          ;; Validate full bidirectional history with Knossos linearizable-register-checker!
          (let [res (checker/check (rcheck/linearizable-register-checker)
                                   test-map (h/history @history) nil)]
            (is (true? (:valid? res))))
          (finally
            (client/close! c test-map)
            (s3/close-retargetable-client! client-state))))
      (finally
        (.stop http-server 0)
        (.stop https-server 0)
        (delete-tree! tmp-dir)))))

(deftest rebalance-decommission-and-fault-tolerance-across-scheme-switches-test
  (testing "rebalance/decommission admin requests preserve HTTPS management origin & uniform-W geometry across scheme switches"
    (let [scheme-atom (atom "https")
          seen (atom [])
          test-map {:nodes ["p0-n1.rustfs.com.cn" "p0-n2.rustfs.com.cn" "p0-n3.rustfs.com.cn"
                            "p1-n1.rustfs.com.cn" "p1-n2.rustfs.com.cn" "p1-n3.rustfs.com.cn"]
                    :s3-port 9000
                    :access-key "rustfsadmin"
                    :secret-key "rustfsadmin"
                    :active-scheme-atom scheme-atom
                    :tls-ca-cert "/etc/rustfs/ca.pem"}]
      (with-redefs [admin/admin-request!
                    (fn [{:keys [endpoint path method body]}]
                      (swap! seen conj {:endpoint endpoint :path path :method method})
                      (cond
                        (str/starts-with? path "/rustfs/admin/v5/pools?")
                        {:status 200
                         :body (json/write-str
                                {:snapshotEtag "etag-1"
                                 :pools [{:poolIndex 0 :name (format "pools/%064x" 1)}
                                         {:poolIndex 1 :name (format "pools/%064x" 2)}]})}

                        (str/starts-with? path "/rustfs/admin/v5/decommissions")
                        {:status 200 :body (json/write-str {:status "started"})}

                        (= path (:rebalance-start admin/paths))
                        {:status 200 :body (json/write-str {:name "operations/rebalance-reb-tls-1" :done false})}

                        (= path (:rebalance-status admin/paths))
                        {:status 200
                         :body (json/write-str {:name "rebalance"
                                                :operation "operations/rebalance-reb-tls-1"
                                                :detail {:id "reb-tls-1"
                                                         :pools [{:id 0
                                                                  :status "completed"
                                                                  :progress {:objects 12 :bytes 4096}}]}})}

                        :else {:status 404 :body "{}"}))]
        (let [ep-https (topo/endpoint-url "p0-n1.rustfs.com.cn" 9000 test-map)
              reb-start (admin/start-pool-rebalance! {:endpoint ep-https :budget-ms 5000})
              reb-doc (admin/response-json reb-start)
              reb-status (admin/admin-request! {:endpoint ep-https :path (:rebalance-status admin/paths)})
              decomm (admin/try-start-decommission! {:endpoint ep-https :pool-id 1})]
          (is (= "https://p0-n1.rustfs.com.cn:9000" ep-https))
          (is (= "reb-tls-1" (get reb-doc "id")))
          (is (= :completed (expansion/classify-rebalance-status "reb-tls-1" reb-status)))
          (is (= 200 (:status decomm)))
          (is (every? #(str/starts-with? (:endpoint %) "https://p0-n1.rustfs.com.cn:9000") @seen))

          ;; Switch scheme back to HTTP and verify rebalance/decommission target http://
          (reset! scheme-atom "http")
          (let [ep-http (topo/endpoint-url "p0-n1.rustfs.com.cn" 9000 test-map)
                reb-http (admin/start-pool-rebalance! {:endpoint ep-http :budget-ms 5000})]
            (is (= "http://p0-n1.rustfs.com.cn:9000" ep-http))
            (is (= 200 (:status reb-http)))
            (is (= "http://p0-n1.rustfs.com.cn:9000" (:endpoint (last @seen)))))))))

  (testing "decommission-rebalance probe and fault tolerance classification across scheme transitions"
    (is (= :conflict-blocked
           (expansion/classify-decommission-rebalance-probe :active 409 :active)))
    (is (= :stop-and-settle-race
           (expansion/classify-decommission-rebalance-probe :active 200 :completed)))
    (is (= :indeterminate (:class (s3/classify-exception (ex-info "tls reset" {})))))
    (is (= :indeterminate (s3/classify-http-status 503 "SlowDown")))
    (is (= :definite-fail (s3/classify-http-status 403 "AccessDenied")))))

(deftest protocol-switch-nemesis-overlapping-partition-nonblocking-test
  (testing "protocol-switch-nemesis waits for readiness alone, but stays non-blocking when composed with partition/kill faults"
    (let [events (atom [])
          mk-test (fn [faults]
                    {:topology :4x4
                     :pools 1
                     :nodes ["n1.rustfs.com.cn" "n2.rustfs.com.cn" "n3.rustfs.com.cn" "n4.rustfs.com.cn"]
                     :s3-port 9000
                     :s3-scheme "http"
                     :tls-path "/etc/rustfs/tls"
                     :faults faults
                     :active-scheme-atom (atom "http")
                     :dynamic-env-atom (atom {})})]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    rdb/stop-node! (fn [_ n] (swap! events conj [:stop n]))
                    rdb/start-node! (fn [_ n] (swap! events conj [:start n]))
                    rdb/wait-ready! (fn [_ n] (swap! events conj [:ready n]))]
        ;; 1. Standalone `:protocol-switch` waits for S3 readiness synchronously
        (let [t-alone (mk-test #{:protocol-switch})
              nem (nemesis/setup! (rnem/protocol-switch-nemesis) t-alone)
              op-res (nemesis/invoke! nem t-alone {:type :info :f :switch-to-https})]
          (is (true? (get-in op-res [:value :waited-ready?])))
          (is (= 4 (count (filter #(= :ready (first %)) @events)))))

        ;; 2. Composed `#{:partition :kill :protocol-switch}` skips inline wait-ready!
        ;;    so the single nemesis worker thread never deadlocks on an unhealed 2-2 split
        (reset! events [])
        (let [t-composed (mk-test #{:partition :kill :protocol-switch})
              nem (nemesis/setup! (rnem/protocol-switch-nemesis) t-composed)
              op-res (nemesis/invoke! nem t-composed {:type :info :f :switch-to-https})]
          (is (false? (get-in op-res [:value :waited-ready?])))
          (is (= "https" @(:active-scheme-atom t-composed)))
          (is (= 4 (count (filter #(= :stop (first %)) @events))))
          (is (= 4 (count (filter #(= :start (first %)) @events))))
          (is (zero? (count (filter #(= :ready (first %)) @events)))))))))
