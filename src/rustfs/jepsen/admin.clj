(ns rustfs.jepsen.admin
  "RustFS Admin, STS/OIDC, and S3 Tables REST
  helper client with full AWS Signature Version 4 (`AWS4-HMAC-SHA256`) request
  signing."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.set :as set]
            [clojure.string :as str])
  (:import [java.io ByteArrayInputStream File InputStream]
           [java.net URI URLEncoder]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.nio.charset StandardCharsets]
           [java.security KeyStore MessageDigest]
           [java.security.cert CertificateFactory X509Certificate]
           [java.time Duration Instant ZoneOffset ZonedDateTime]
           [java.time.format DateTimeFormatter]
           [javax.crypto Mac]
           [javax.crypto.spec SecretKeySpec]
           [javax.net.ssl SSLContext TrustManagerFactory X509TrustManager]
           [software.amazon.awssdk.protocols.jsoncore JsonNode JsonNodeParser]))

(def ^:private amz-date-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd'T'HHmmss'Z'"))

(def ^:private date-stamp-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd"))

(def ^:private json-parser (JsonNodeParser/create))

(defn- json-value [^JsonNode node]
  (cond
    (.isObject node) (into {} (map (fn [[k v]] [k (json-value v)])) (.asObject node))
    (.isArray node) (mapv json-value (.asArray node))
    (.isString node) (.asString node)
    (.isBoolean node) (.asBoolean node)
    (.isNumber node) (bigdec (.asNumber node))))

(defn parse-json-body
  "Decode a JSON body string (or `{:body ...}` HTTP response map) regardless of
  HTTP status code. Returns `nil` when body is blank or not valid JSON."
  [resp-or-body]
  (let [body (if (map? resp-or-body) (:body resp-or-body) resp-or-body)]
    (when (and (string? body) (not (str/blank? body)))
      (try
        (json-value (.parse json-parser ^String body))
        (catch RuntimeException _ nil)))))

(defn response-json
  "Decode JSON evidence from a successful Admin HTTP response."
  [{:keys [status body] :as response}]
  (when (and (number? status) (<= 200 status 299) (string? body))
    (let [doc (parse-json-body response)]
      (if (and (= "rebalance" (get doc "name")) (contains? doc "detail"))
        (let [detail (get doc "detail")]
          (when (and (map? detail) (seq (get detail "id"))
                     (= (str "operations/rebalance-" (get detail "id")) (get doc "operation")))
            detail))
        doc))))

(defn- hmac-sha256
  ^bytes [^bytes key ^String data]
  (let [mac (Mac/getInstance "HmacSHA256")]
    (.init mac (SecretKeySpec. key "HmacSHA256"))
    (.doFinal mac (.getBytes data StandardCharsets/UTF_8))))

(defn- hex-bytes
  ^String [^bytes bs]
  (apply str (map #(format "%02x" (bit-and % 0xff)) bs)))

(defn- sha256-hex
  ^String [^bytes bs]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (.update md bs)
    (hex-bytes (.digest md))))

(defn sigv4-derive-key-bytes
  "Derive raw 32-byte AWS SigV4 signing key for `(secret-key, date-stamp, region, service)`."
  ^bytes [secret-key date-stamp region service]
  (-> (.getBytes (str "AWS4" secret-key) StandardCharsets/UTF_8)
      (hmac-sha256 date-stamp)
      (hmac-sha256 region)
      (hmac-sha256 service)
      (hmac-sha256 "aws4_request")))

(defn sigv4-derive-key
  "Derive hex-encoded AWS SigV4 signing key for `(secret-key, date-stamp, region, service)`."
  [secret-key date-stamp region service]
  (hex-bytes (sigv4-derive-key-bytes secret-key date-stamp region service)))

(defn- canonical-query-string
  [^String raw-query]
  (if (str/blank? raw-query)
    ""
    (->> (str/split raw-query #"&")
         (remove str/blank?)
         (map (fn [pair]
                (let [[k v] (str/split pair #"=" 2)]
                  [k (or v "")])))
         (sort-by (juxt first second))
         (map (fn [[k v]] (str k "=" v)))
         (str/join "&"))))

(defn- host-header
  [^URI uri]
  (let [h (.getHost uri)
        p (.getPort uri)
        scheme (str/lower-case (or (.getScheme uri) "http"))]
    (if (or (neg? p)
            (and (= scheme "http") (= p 80))
            (and (= scheme "https") (= p 443)))
      h
      (str h ":" p))))

(defn sign-sigv4-headers
  "Compute AWS SigV4 authentication headers (`x-amz-date`, `x-amz-content-sha256`,
  and `Authorization`) for an HTTP request.

  Includes `host`, `x-amz-content-sha256`, `x-amz-date`, plus any caller-provided
  `x-amz-*` headers (e.g., `x-amz-security-token`) and `content-type` in sorted
  canonical header order so AWS SigV4 matches RustFS server verification."
  [{:keys [method uri body headers access-key secret-key region service instant]
    :or {method "GET" body "" headers {} region "us-east-1" service "s3"}}]
  (let [^URI u (if (instance? URI uri) uri (URI/create (str uri)))
        ^ZonedDateTime zdt (.atZone ^Instant (or instant (Instant/now)) ZoneOffset/UTC)
        amz-date (.format amz-date-fmt zdt)
        date-stamp (.format date-stamp-fmt zdt)
        body-bytes (if (bytes? body)
                     ^bytes body
                     (.getBytes (str (or body "")) StandardCharsets/UTF_8))
        payload-hash (sha256-hex body-bytes)
        host (host-header u)
        canonical-uri (let [p (.getRawPath u)] (if (str/blank? p) "/" p))
        canonical-query (canonical-query-string (.getRawQuery u))
        extra-signed (into {}
                           (for [[k v] headers
                                 :let [lk (str/lower-case (name k))]
                                 :when (and (some? v)
                                            (or (str/starts-with? lk "x-amz-")
                                                (= lk "content-type"))
                                            (not (#{"x-amz-date" "x-amz-content-sha256"} lk)))]
                             [lk (str/trim (str v))]))
        header-map (into (sorted-map)
                         (merge {"host" host
                                 "x-amz-content-sha256" payload-hash
                                 "x-amz-date" amz-date}
                                extra-signed))
        canonical-headers (apply str (map (fn [[k v]] (str k ":" v "\n")) header-map))
        signed-headers (str/join ";" (keys header-map))
        canonical-req (str (str/upper-case method) "\n"
                           canonical-uri "\n"
                           canonical-query "\n"
                           canonical-headers "\n"
                           signed-headers "\n"
                           payload-hash)
        scope (str date-stamp "/" region "/" service "/aws4_request")
        string-to-sign (str "AWS4-HMAC-SHA256\n"
                            amz-date "\n"
                            scope "\n"
                            (sha256-hex (.getBytes canonical-req StandardCharsets/UTF_8)))
        signing-key (sigv4-derive-key-bytes secret-key date-stamp region service)
        signature (hex-bytes (hmac-sha256 signing-key string-to-sign))
        auth-header (str "AWS4-HMAC-SHA256 Credential=" access-key "/" scope
                         ", SignedHeaders=" signed-headers
                         ", Signature=" signature)]
    {"x-amz-date" amz-date
     "x-amz-content-sha256" payload-hash
     "Authorization" auth-header}))

(defn parse-x509-certificates
  "Parse one or more X.509 certificates from a file path, `java.io.File`,
  `InputStream`, or PEM string."
  [source]
  (let [cf (CertificateFactory/getInstance "X.509")
        ^InputStream stream
        (cond
          (instance? InputStream source) source
          (and (string? source) (str/includes? source "-----BEGIN CERTIFICATE-----"))
          (ByteArrayInputStream. (.getBytes ^String source StandardCharsets/UTF_8))
          (or (and (string? source) (not (str/blank? source))) (instance? File source))
          (io/input-stream source)
          :else
          (throw (ex-info "Unsupported X.509 certificate source." {:source-type (type source)})))]
    (with-open [in stream]
      (let [certs (vec (.generateCertificates cf in))]
        (when (empty? certs)
          (throw (ex-info "No X.509 certificates found in CA bundle." {:source source})))
        certs))))

(defn ^X509TrustManager system-x509-trust-manager
  "Return the JVM default `X509TrustManager` from the system trust store."
  []
  (let [tmf (TrustManagerFactory/getInstance (TrustManagerFactory/getDefaultAlgorithm))
        ^KeyStore ks nil]
    (.init tmf ks)
    (some #(when (instance? X509TrustManager %) %) (.getTrustManagers tmf))))

(defn build-trust-managers
  "Build `TrustManager[]` combining optional custom CA certificates (`:tls-ca-cert`
  file path or `:ca-cert-pem` PEM text) with the JVM system trust store
  (`:trust-system-cas?`, default true). Returns `nil` when pure JVM defaults apply."
  [{:keys [tls-ca-cert ca-cert-pem trust-system-cas?]
    :or {trust-system-cas? true}}]
  (let [has-file? (or (instance? File tls-ca-cert)
                      (and (string? tls-ca-cert) (not (str/blank? tls-ca-cert))))
        has-pem? (and (string? ca-cert-pem) (not (str/blank? ca-cert-pem)))]
    (when (or has-file? has-pem? (false? trust-system-cas?))
      (let [ks (doto (KeyStore/getInstance (KeyStore/getDefaultType))
                 (.load nil nil))
            custom-certs (concat (when has-file? (parse-x509-certificates tls-ca-cert))
                                 (when has-pem? (parse-x509-certificates ca-cert-pem)))]
        (when (and (empty? custom-certs) (false? trust-system-cas?))
          (throw (ex-info "Cannot disable system CAs without providing :tls-ca-cert or :ca-cert-pem."
                          {:trust-system-cas? trust-system-cas?})))
        (when trust-system-cas?
          (when-let [^X509TrustManager sys-tm (system-x509-trust-manager)]
            (doseq [[idx ^X509Certificate cert] (map-indexed vector (.getAcceptedIssuers sys-tm))]
              (.setCertificateEntry ks (str "system-ca-" idx) cert))))
        (doseq [[idx ^X509Certificate cert] (map-indexed vector custom-certs)]
          (.setCertificateEntry ks (str "custom-ca-" idx) cert))
        (let [tmf (TrustManagerFactory/getInstance (TrustManagerFactory/getDefaultAlgorithm))]
          (.init tmf ks)
          (.getTrustManagers tmf))))))

(defn ^SSLContext build-ssl-context
  "Build a `javax.net.ssl.SSLContext` from `tls-opts`, or `nil` when default JVM
  trust settings apply."
  [tls-opts]
  (when-let [tms (build-trust-managers tls-opts)]
    (doto (SSLContext/getInstance "TLS")
      (.init nil tms nil))))

(defn make-http-client
  "Build a `java.net.http.HttpClient` with optional custom CA / system trust
  store configuration (`:tls-ca-cert`, `:ca-cert-pem`, `:trust-system-cas?`)."
  ([timeout-ms-or-opts]
   (if (map? timeout-ms-or-opts)
     (make-http-client (:timeout-ms timeout-ms-or-opts 5000) timeout-ms-or-opts)
     (make-http-client timeout-ms-or-opts nil)))
  ([timeout-ms tls-opts]
   (let [builder (-> (HttpClient/newBuilder)
                     (.connectTimeout (Duration/ofMillis (or timeout-ms 5000))))]
     (when-let [ssl-ctx (build-ssl-context tls-opts)]
       (.sslContext builder ssl-ctx))
     (.build builder))))

(defn make-http-client-for-test
  "Build a `java.net.http.HttpClient` for `test`, preserving 1-arity calls to
  `make-http-client` when no custom TLS trust options are configured."
  [test timeout-ms]
  (let [tls-opts (select-keys test [:tls-ca-cert :ca-cert-pem :trust-system-cas?])]
    (if (seq tls-opts)
      (make-http-client timeout-ms tls-opts)
      (make-http-client timeout-ms))))

(defn close-http-client!
  "Close a `java.net.http.HttpClient` when running on JDK 21+ (`AutoCloseable`),
  safely no-oping on JDK 17."
  [http]
  (when (instance? java.lang.AutoCloseable http)
    (try (.close ^java.lang.AutoCloseable http) (catch Throwable _))))

(defn- body-publisher
  [body]
  (cond
    (nil? body) (HttpRequest$BodyPublishers/noBody)
    (bytes? body) (if (zero? (alength ^bytes body))
                    (HttpRequest$BodyPublishers/noBody)
                    (HttpRequest$BodyPublishers/ofByteArray ^bytes body))
    (str/blank? (str body)) (HttpRequest$BodyPublishers/noBody)
    :else (HttpRequest$BodyPublishers/ofString (str body) StandardCharsets/UTF_8)))

(defn management-port
  "Jepsen-managed nodes use a dedicated listener next to their S3 port."
  [s3-port]
  (when-not (and (integer? s3-port) (< 0 s3-port 65535))
    (throw (ex-info "Expected an explicit S3 port with an available management port" {})))
  (inc s3-port))

(defn observation-route
  "Pin the transport to the configured binary. Never retry a failed V5 read on S3."
  [test]
  (let [address (some (fn [layer] (or (:RUSTFS_CONSOLE_ADDRESS layer)
                                      (get layer "RUSTFS_CONSOLE_ADDRESS")))
                      [(:rustfs-env test) (some-> (:dynamic-env-atom test) deref) (:workload-db-env test)])
        port (when address (some-> (re-find #":([0-9]+)$" address) second parse-long))]
    (when (and address (not (and port (<= 1 port 65535) (not= port (:s3-port test 9000)))))
      (throw (ex-info "Expected a separate management port" {})))
    {:historical? (and (not (:local-binary test))
                       (boolean (re-matches #"v?1\.0\.\d+" (str (:version test)))))
     :historical-nodes (:historical-admin-nodes test)
     :port port}))

(def ^:private historical-reads
  {"/rustfs/admin/v5/pools?view=DETAIL" "/rustfs/admin/v3/pools/list"
   "/rustfs/admin/v5/decommissions?view=DETAIL" "/rustfs/admin/v3/decommission/status"
   "/rustfs/admin/v5/rebalance?view=DETAIL" "/rustfs/admin/v3/rebalance/status"
   "/rustfs/admin/v5/siteReplication?view=HEALTH" "/rustfs/admin/v3/site-replication/info"
   "/rustfs/admin/v5/siteReplication/status" "/rustfs/admin/v3/site-replication/status"
   "/rustfs/admin/v5/poolMaintenance" "/rustfs/admin/v3/pools/maintenance/status"
   "/rustfs/admin/v5/identityProviders" "/rustfs/admin/v3/oidc/config"
   "/rustfs/admin/v5/notificationTargets?view=ARN" "/rustfs/admin/v3/target/arns"
   "/rustfs/admin/v5/objectDataCache?view=DETAIL" "/rustfs/admin/v3/object-data-cache/stats"
   "/rustfs/admin/v5/expiryStatus?view=DETAIL" "/rustfs/admin/v3/ilm/expiry/status"
   "/rustfs/admin/v5/account:checkPermissions" "/rustfs/admin/v4/account/permissions"
   "/rustfs/admin/v5/tierStats" "/rustfs/admin/v3/tier-stats"
   "/rustfs/admin/v5/backgroundHeal" "/rustfs/admin/v3/background-heal/status"
   "/rustfs/admin/v5/healthReport?view=DETAIL" "/rustfs/admin/v3/healthinfo"
   "/rustfs/admin/v5/replacementRecovery?view=DETAIL" "/rustfs/admin/v4/heal/replacement-recovery"
   "/rustfs/admin/v5/scanner?view=DETAIL" "/rustfs/admin/v3/scanner/status"
   "/rustfs/admin/v5/dataUsage?view=DETAIL" "/rustfs/admin/v3/datausageinfo?view=snapshot"
   "/rustfs/admin/v5/account/usage?view=DETAIL" "/rustfs/admin/v3/accountinfo?view=snapshot"
   "/rustfs/admin/v5/storage?view=DETAIL" "/rustfs/admin/v3/storageinfo"
   "/rustfs/admin/v5/cluster?view=DETAIL" "/rustfs/admin/v3/info"
   "/rustfs/admin/v5/topLocks" "/rustfs/admin/v3/top/locks"
   "/rustfs/admin/v5/auditTargets" "/rustfs/admin/v3/audit/target/list"
   "/rustfs/admin/media/v5/realtime?n=1&types=512" "/rustfs/admin/v3/realtime?n=1&types=512"})

(defn- historical-read [path]
  (or (historical-reads path)
      (when-let [[_ bucket] (re-matches #"/rustfs/admin/v5/buckets/([^/?]+)/migrationStatus" path)]
        (str "/rustfs/admin/v3/on-demand-migration/" bucket "/status"))
      (when-let [[_ bucket] (re-matches #"/rustfs/admin/v5/replicationMetrics\?bucket=([^&]+)&view=DETAIL" path)]
        (str "/rustfs/admin/v3/replicationmetrics?bucket=" bucket))
      (when-let [[_ bucket] (re-matches #"/rustfs/admin/v5/replicationFailures\?bucket=([^&]+)&view=DETAIL" path)]
        (str "/rustfs/admin/v3/replication/mrf?bucket=" bucket "&aggregate=true"))
      (when-let [[_ view cursor] (re-matches #"/rustfs/admin/v5/healResponsibilities\?view=(SUMMARY|DETAIL)(?:&cursor=([^&]+))?" path)]
        (str "/rustfs/admin/v4/heal/mrf/cluster"
             (when (= view "DETAIL") "/responsibilities")
             (when cursor (str "?cursor=" cursor))))
      (when-let [[_ node id] (re-matches #"/rustfs/admin/v5/nodes/([^/?]+)/healResponsibilities/([^/?]+)\?view=DETAIL" path)]
        (str "/rustfs/admin/v4/heal/mrf/cluster/responsibilities/" node "/" id))))

(defn- historical-node? [^URI uri route]
  (or (:historical? route)
      (contains? (some-> (:historical-nodes route) deref) (.getHost uri))))

(defn- request-target [endpoint admin-endpoint path route]
  (if-not (or (str/starts-with? path "/rustfs/admin/v5/")
              (str/starts-with? path "/rustfs/admin/media/v5/")
              (str/starts-with? path "/rustfs/admin/auth/v5/"))
    [endpoint path]
    (let [uri (URI/create endpoint)]
      (cond
        (historical-node? uri route) [endpoint (or (historical-read path)
                                  (throw (ex-info "No historical observation for this method" {})))]
        admin-endpoint [admin-endpoint path]
        :else
        (do
          (when-not (and (.getHost uri) (nil? (.getUserInfo uri))
                         (nil? (.getQuery uri)) (nil? (.getFragment uri))
                         (#{"" "/"} (.getPath uri)))
            (throw (ex-info "Expected a node origin or an explicit admin endpoint" {})))
          (let [port (or (:port route) (management-port (.getPort uri)))]
            (when (= port (.getPort uri))
              (throw (ex-info "Management and S3 ports must be different" {})))
            [(str (URI. (.getScheme uri) nil (.getHost uri) port nil nil nil)) path]))))))

(defn admin-request!
  "Issue a SigV4-authenticated HTTP request to a RustFS Admin, STS, or
  Iceberg Table Catalog REST endpoint. Returns {:status int :body string :headers map}."
  [{:keys [^HttpClient http endpoint admin-endpoint observation-route method path body headers access-key secret-key region service timeout-ms]
    :or {method "GET" body "" headers {} region "us-east-1" service "s3" timeout-ms 5000}}]
  (let [[origin path] (request-target endpoint admin-endpoint path observation-route)
        method (if (= path "/rustfs/admin/v3/background-heal/status") "POST" method)
        url (str (str/replace origin #"/$" "") path)
        uri (URI/create url)
        norm-headers (into {} (map (fn [[k v]] [(str/lower-case (name k)) (str v)])) headers)
        sig-headers (if (and (not (str/blank? access-key))
                             (not (str/blank? secret-key)))
                      (sign-sigv4-headers {:method method
                                           :uri uri
                                           :body body
                                           :headers norm-headers
                                           :access-key access-key
                                           :secret-key secret-key
                                           :region region
                                           :service service})
                      {})
        merged-headers (merge norm-headers sig-headers)
        b (-> (HttpRequest/newBuilder uri)
              (.timeout (Duration/ofMillis timeout-ms))
              (.method (str/upper-case method) (body-publisher body)))
        _ (doseq [[k v] merged-headers]
            (.header b (str k) (str v)))
        resp (.send http (.build b) (HttpResponse$BodyHandlers/ofString StandardCharsets/UTF_8))]
    {:status (.statusCode resp)
     :body (.body resp)
     :headers (into {} (map (fn [[k v]] [(str/lower-case k) (vec v)])
                            (.map (.headers resp))))}))

;; Admin V5 detail views preserve the wire fields checked by Scanner workloads.
;; The rolling-upgrade fixture also boots pre-V5 binaries.
(def historical-paths
  {:pools-list               "/rustfs/admin/v3/pools/list"
   :pools-status             "/rustfs/admin/v3/pools/status"
   :pool-maintenance-status  "/rustfs/admin/v3/pools/maintenance/status"
   :pool-maintenance-enter   "/rustfs/admin/v3/pools/maintenance/enter"
   :pool-maintenance-exit    "/rustfs/admin/v3/pools/maintenance/exit"
   :pool-config-check        "/rustfs/admin/v3/pools/config/check"
   :pool-preflight           "/rustfs/admin/v3/pools/preflight"
   :pool-reload              "/rustfs/admin/v3/pools/reload"
   :pool-decommission-start  "/rustfs/admin/v3/pools/decommission"
   :pool-cancel              "/rustfs/admin/v3/pools/cancel"
   :pool-clear               "/rustfs/admin/v3/pools/clear"
   :site-repl-status         "/rustfs/admin/v3/site-replication/status"
   :site-repl-info           "/rustfs/admin/v3/site-replication/info"
   :site-repl-add            "/rustfs/admin/v3/site-replication/add"
   :site-repl-remove         "/rustfs/admin/v3/site-replication/remove"
   :site-repl-resync         "/rustfs/admin/v3/site-replication/resync/op"
   :pool-decommission        "/rustfs/admin/v3/decommission/status"
   :pool-status              "/rustfs/admin/v3/decommission/status"
   :rebalance-start          "/rustfs/admin/v3/rebalance/start"
   :rebalance-stop           "/rustfs/admin/v3/rebalance/stop"
   :rebalance-status         "/rustfs/admin/v3/rebalance/status"
   :tier                     "/rustfs/admin/v3/tier"
   :oidc-providers           "/rustfs/admin/v3/oidc/providers"
   :oidc-validate            "/rustfs/admin/v3/oidc/validate"
   :set-remote-target        "/rustfs/admin/v3/set-remote-target"
   :list-remote-targets      "/rustfs/admin/v3/list-remote-targets"
   :remove-remote-target     "/rustfs/admin/v3/remove-remote-target"
   :ilm-transition-run       "/rustfs/admin/v3/ilm/transition/run"
   :object-data-cache-flush  "/rustfs/admin/v3/object-data-cache/flush"})

(def paths
  {:info                    "/rustfs/admin/v5/cluster?view=DETAIL"
   :cluster                 "/rustfs/admin/v5/cluster?view=DETAIL"
   :storage-info            "/rustfs/admin/v5/storage?view=DETAIL"
   :health-info             "/rustfs/admin/v5/healthReport?view=DETAIL"
   :health-cluster          "/minio/health/cluster"
   :health-cluster-read     "/minio/health/cluster/read"
   :pools-list              "/rustfs/admin/v5/pools?view=DETAIL"
   :pools-status            "/rustfs/admin/v5/pools?view=DETAIL"
   :pool-maintenance-status "/rustfs/admin/v5/poolMaintenance"
   :pool-maintenance-enter  "/rustfs/admin/v5/pools:enterMaintenance"
   :pool-maintenance-exit   "/rustfs/admin/v5/pools:exitMaintenance"
   :pool-config-check       "/rustfs/admin/v5/pools:checkConfig"
   :pool-preflight          "/rustfs/admin/v5/pools:preflightReload"
   :pool-reload             "/rustfs/admin/v5/pools:reload"
   :pool-decommission-start "/rustfs/admin/v5/decommissions"
   :site-repl-status        "/rustfs/admin/v5/siteReplication/status"
   :site-repl-info          "/rustfs/admin/v5/siteReplication?view=HEALTH"
   :site-repl-add           "/rustfs/admin/v5/siteReplication:addSites"
   :site-repl-remove        "/rustfs/admin/v5/siteReplication:removeSites"
   :site-repl-resync        "/rustfs/admin/v5/siteResyncs"
   :metrics-cluster         "/rustfs/v2/metrics/cluster"
   :pool-decommission       "/rustfs/admin/v5/decommissions?view=DETAIL"
   :pool-status             "/rustfs/admin/v5/decommissions?view=DETAIL"
   :rebalance-start         "/rustfs/admin/v5/cluster:startRebalance"
   :rebalance-status        "/rustfs/admin/v5/rebalance?view=DETAIL"
   :tier                    "/rustfs/admin/v5/tiers"
   :tier-stats              "/rustfs/admin/v5/tierStats"
   :audit-targets           "/rustfs/admin/v5/auditTargets"
   :notification-arns       "/rustfs/admin/v5/notificationTargets?view=ARN"
   :notification-targets    "/rustfs/admin/v5/notificationTargets"
   :oidc-config             "/rustfs/admin/v5/identityProviders"
   :oidc-providers          "/rustfs/admin/auth/v5/oidc/providers"
   :set-remote-target       "/rustfs/admin/v5/replicationTargets"
   :list-remote-targets     "/rustfs/admin/v5/replicationTargets"
   :replication-metrics     "/rustfs/admin/v5/replicationMetrics"
   :replication-mrf         "/rustfs/admin/v5/replicationFailures"
   :ilm-transition-run      "/rustfs/admin/v5/transitionJobs"
   :s3-tables-config        "/iceberg/v1/config"
   :s3-tables-buckets       "/iceberg/v1/buckets"
   :scanner-status          "/rustfs/admin/v5/scanner?view=DETAIL"
   :ilm-expiry-status       "/rustfs/admin/v5/expiryStatus?view=DETAIL"
   :account-info            "/rustfs/admin/v5/account/usage?view=DETAIL"
   :data-usage              "/rustfs/admin/v5/dataUsage?view=DETAIL"
   :heal                    "/rustfs/admin/v5/healJobs"
   :background-heal-status  "/rustfs/admin/v5/backgroundHeal"
   :replacement-recovery    "/rustfs/admin/v5/replacementRecovery?view=DETAIL"
   :mrf-status              "/rustfs/admin/v5/healResponsibilities?view=SUMMARY"
   :mrf-responsibilities    "/rustfs/admin/v5/healResponsibilities?view=DETAIL"
   :account-permissions     "/rustfs/admin/v5/account:checkPermissions"
   :delete-recovery         "/rustfs/admin/v5/scanner?view=DETAIL"
   :top-locks               "/rustfs/admin/v5/topLocks"
   :multipart-realtime      "/rustfs/admin/media/v5/realtime?n=1&types=512"
   :object-data-cache-stats "/rustfs/admin/v5/objectDataCache?view=DETAIL"
   :object-data-cache-flush "/rustfs/admin/v5/objectDataCache:flush"
   :runtime-capabilities    "/rustfs/admin/v4/runtime/capabilities"
   :add-user                "/rustfs/admin/v3/add-user"
   :set-user-status         "/rustfs/admin/v3/set-user-status"
   :add-canned-policy       "/rustfs/admin/v3/add-canned-policy"
   :set-user-or-group-policy "/rustfs/admin/v3/set-user-or-group-policy"})

(defn- encode-segment [s]
  (URLEncoder/encode ^String (str s) StandardCharsets/UTF_8))

(defn migration-status-path [bucket]
  (str "/rustfs/admin/v5/buckets/" (encode-segment bucket) "/migrationStatus"))

(defn- quota-resource [bucket]
  (str "/rustfs/admin/v5/buckets/" (encode-segment bucket) "/quota"))

(defn quota-bucket-path [bucket]
  (str (quota-resource bucket) "?view=CONFIG"))

(defn quota-stats-path [bucket]
  (str (quota-resource bucket) "?view=FULL"))

(defn quota-check-path [bucket]
  (str (quota-resource bucket) ":check"))

(defn get-bucket-quota-path [bucket]
  (quota-bucket-path bucket))

(defn table-bucket-path [warehouse]
  (str (:s3-tables-buckets paths) "/" (encode-segment warehouse)))

(defn trigger-bucket-heal!
  "Start one V5 traversal. Bucket and prefix are JSON fields, including keys containing slashes."
  [{:keys [bucket prefix scan-mode recursive? dry-run? timeout-ms]
    :or {scan-mode 2 recursive? true dry-run? false timeout-ms 30000} :as opts}]
  (let [body (cond-> {"bucket" bucket
                      "options" {"recursive" (boolean recursive?) "dryRun" (boolean dry-run?)
                                 "remove" false "recreate" false "scanMode" (long scan-mode)
                                 "updateParity" false "nolock" false}}
               (not (str/blank? prefix)) (assoc "prefix" prefix))]
    (admin-request! (assoc opts :method "POST" :path (:heal paths)
                           :body (.writeValueAsString (com.fasterxml.jackson.databind.ObjectMapper.) body)
                           :headers {"content-type" "application/json"} :timeout-ms timeout-ms))))

(defn wait-bucket-heal!
  "Poll the returned job and require terminal success on the same traversal."
  [{:keys [wait-timeout-ms] :or {wait-timeout-ms 45000} :as opts}]
  (let [response (trigger-bucket-heal! opts)
        resource (get (response-json response) "name")
        deadline (+ (System/nanoTime) (* 1000000 (long wait-timeout-ms)))]
    (if-not (<= 200 (:status response 0) 299)
      response
      (do
        (when-not (and (string? resource) (re-matches #"healJobs/[A-Za-z0-9_-]+" resource))
          (throw (ex-info "Invalid heal job receipt" {})))
        (loop [last-response response]
          (let [doc (response-json last-response)
                state (get-in doc ["progress" "state"])]
            (cond
              (not= resource (get doc "name"))
              (throw (ex-info "Missing or unrelated heal job" {:status (:status last-response)}))

              (= "SUCCEEDED" state)
              (assoc last-response :poll-status (:status last-response) :heal-complete? true)

              (and (#{"RUNNING" "ACCEPTED"} state) (< (System/nanoTime) deadline))
              (do (Thread/sleep 250)
                  (recur (admin-request! (assoc opts :method "GET" :path (str "/rustfs/admin/v5/" resource)))))

              :else (throw (ex-info "Heal traversal did not succeed" {:state state})))))))))

(defn quota-bucket [doc]
  (some->> (get doc "name") (re-matches #"buckets/([^/]+)/quota") second))

(defn- nonnegative-long [x]
  (cond
    (and (number? x) (<= 0 x Long/MAX_VALUE) (== x (long x))) (long x)
    (and (string? x) (re-matches #"0|[1-9][0-9]*" x)) (parse-long x)))

(defn migration-pull-count [doc bucket]
  (let [current? (contains? doc "moduleEnabled")
        enabled (if current? "moduleEnabled" "module_enabled")
        field (if current? "pulledObjectsTotal" "pulled_objects_total")
        counters (get-in doc ["counters" field])
        totals (map #(nonnegative-long (get counters %)) ["inline" "background"])]
    (when (and (every? #(true? (get doc %)) ["configured" "enabled" enabled])
               (or (not current?) (= (get doc "name") (str "buckets/" bucket "/migrationStatus")))
               (every? some? totals))
      (reduce +' totals))))

(defn set-bucket-quota!
  "Read the current configuration revision and conditionally apply a hard quota."
  [{:keys [bucket quota-bytes quota-type reservation-protocol] :or {quota-type "hard"} :as opts}]
  (let [request (select-keys opts [:http :endpoint :admin-endpoint :observation-route :access-key :secret-key :timeout-ms])
        current (admin-request! (assoc request :method "GET" :path (quota-bucket-path bucket)))
        doc (response-json current)
        etag (get doc "etag")]
    (if-not (= 200 (:status current))
      current
      (do
        (when-not (and (= bucket (quota-bucket doc)) (= "hard" (str/lower-case (name quota-type)))
                       (integer? quota-bytes) (pos? quota-bytes) (contains? #{nil 1 2} reservation-protocol)
                       (string? etag) (re-matches #"\"[^\"\\\r\n]+\"" etag))
          (throw (ex-info "Invalid quota or unsatisfied quota precondition" {:bucket bucket})))
        (let [mask (if reservation-protocol "limitBytes%2CreservationProtocol" "limitBytes")
              body (str "{\"name\":" (pr-str (get doc "name")) ",\"etag\":" (pr-str etag)
                        ",\"limitBytes\":\"" quota-bytes "\""
                        (when reservation-protocol (str ",\"reservationProtocol\":" reservation-protocol)) "}")
              response (admin-request! (assoc request :method "PATCH" :body body
                                              :headers {"content-type" "application/json"}
                                              :path (str (quota-resource bucket) "?updateMask=" mask)))
              result (response-json response)]
          (when (and (= 200 (:status response))
                     (not (and (= "COMPLETE" (get result "reloadState")) (= bucket (quota-bucket result))
                               (= (str quota-bytes) (get result "limitBytes")))))
            (throw (ex-info "Quota update was not confirmed" {:bucket bucket})))
          response)))))

(defn get-bucket-quota-stats! [{:keys [bucket] :as opts}]
  (admin-request! (assoc (select-keys opts [:http :endpoint :admin-endpoint :observation-route :access-key :secret-key :timeout-ms])
                         :method "GET" :path (quota-stats-path bucket))))

(defn quota-evidence?
  "Both reads must independently identify the requested bucket and hard limit.
  The configuration view is authoritative for the reservation protocol."
  [bucket protocol limit v]
  (and (string? bucket) (= bucket (:bucket v) (:stats-bucket v))
       (= 200 (:config-status v) (:stats-status v))
       (= protocol (:protocol v)) (= :hard (:mode v))
       (integer? limit) (pos? limit) (= limit (:config-limit-bytes v) (:limit-bytes v))
       (integer? (:reported-used-bytes v)) (<= 0 (:reported-used-bytes v))))

(defn await-quota-evidence!
  "Read configuration and usage from this endpoint. A successful stats response
  with usageState=UNKNOWN is an unmeasured scanner baseline, never zero.
  Retain the last HTTP and wire evidence on timeout."
  [{:keys [endpoint bucket protocol limit-bytes live-bytes quota-wait-ms] :as opts}]
  (let [deadline (+ (System/nanoTime) (* 1000000 (long (or quota-wait-ms 45000))))
        request (select-keys opts [:http :endpoint :admin-endpoint :observation-route :bucket :access-key :secret-key])
        read! (fn [f req] (try (f req) (catch java.io.IOException _ {:status 0})))]
    (loop []
      (let [config-resp (read! admin-request! (assoc request :method "GET" :path (quota-bucket-path bucket)))
            stats-resp (read! get-bucket-quota-stats! request)
            config (response-json config-resp)
            stats (response-json stats-resp)
            sample {:endpoint endpoint :config-status (:status config-resp) :stats-status (:status stats-resp)
                    :bucket (quota-bucket config) :stats-bucket (quota-bucket stats)
                    :mode (when (= "hard" (some-> (get config "mode") str str/lower-case)) :hard)
                    :protocol (nonnegative-long (get config "reservationProtocol"))
                    :config-limit-bytes (nonnegative-long (get config "limitBytes"))
                    :limit-bytes (nonnegative-long (get stats "limitBytes"))
                    :reported-used-bytes (when (= "MEASURED" (get stats "usageState")) (nonnegative-long (get stats "usedBytes")))}
            known? (quota-evidence? bucket protocol limit-bytes sample)
            reason (cond
                     (not= 200 (:config-status sample)) :quota-config-unavailable
                     (not= 200 (:stats-status sample)) :quota-stats-unavailable
                     (not= bucket (:bucket sample) (:stats-bucket sample)) :quota-wrong-bucket
                     (not= protocol (:protocol sample)) :quota-wrong-protocol
                     (nil? (:reported-used-bytes sample)) :quota-unmeasured
                     (not known?) :quota-config-mismatch)]
        (if (and (< (System/nanoTime) deadline)
                 (or (not known?)
                     (and (some? live-bytes) (not= live-bytes (:reported-used-bytes sample))
                          (<= (max live-bytes (:reported-used-bytes sample)) limit-bytes))))
          (do (Thread/sleep 500) (recur))
          (cond-> sample reason (assoc :reason reason)))))))

(defn get-top-locks!
  "Inspect active distributed locks via `GET /rustfs/admin/v5/topLocks`."
  [opts]
  (admin-request! (assoc (select-keys opts [:http :endpoint :admin-endpoint :observation-route
                                           :access-key :secret-key :timeout-ms])
                         :method "GET" :path (:top-locks paths))))

(defn lock-entries
  "An incomplete lock snapshot cannot establish that a bucket has no leaked locks."
  [doc]
  (let [rows (if (vector? doc) doc (get doc "locks"))]
    (when (and (vector? rows)
               (not (true? (get doc "truncated")))
               (every? #(string? (or (get % "resource") (get % "path"))) rows))
      rows)))

(defn transient-fresh-lock?
  "True when a `/rustfs/admin/v5/topLocks` entry explicitly reports an age
  (`elapsed_secs` / `elapsedSecs`) strictly below 2 seconds, which occurs for
  transient peer GET READ locks or post-restart background `delete-recovery`
  locks rather than genuinely leaked locks."
  [entry]
  (let [elapsed (or (get entry "elapsed_secs")
                    (get entry "elapsedSecs")
                    (get entry :elapsed_secs)
                    (get entry :elapsedSecs))]
    (and (number? elapsed) (< (double elapsed) 2.0))))

(defn lock-identity
  "Return the identity tuple `[resource type version owner since]` for a
  `/rustfs/admin/v5/topLocks` entry so consecutive polls can distinguish a
  genuinely persisted lock from newly acquired transient scanner/heal locks."
  [entry]
  [(get entry "resource" (get entry "path"))
   (str/upper-case (str (get entry "type" (get entry "lockType" "WRITE"))))
   (get entry "version")
   (get entry "owner")
   (get entry "since")])

(defn poll-leaked-locks!
  "Inspect `/rustfs/admin/v5/topLocks` for active locks matching `bucket-prefixes`.
  Retries up to `max-attempts` (sleeping `poll-ms` between attempts) on transient
  transport/keep-alive exceptions after cluster restart OR while checking whether
  active locks persist across consecutive polls.

  A lock is classified as leaked only if:
  (a) its exact `(resource, type, version, owner, since)` identity persists across
      two consecutive polls (held continuously without being released), OR
  (b) on the final poll it already has `elapsed_secs >= 2` (or missing age).

  If matching locks are all fresh (`elapsed_secs < 2`) and completely disjoint
  from the previous poll across 2 consecutive transitions (indicating rotating
  transient background scanner/heal locks), returns `:leaked []`."
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key bucket-prefixes timeout-ms
           max-attempts poll-ms filter-lock-types?]
    :or {timeout-ms 5000 max-attempts 6 poll-ms 1000 filter-lock-types? false}}]
  (let [prefixes (vec (remove str/blank? (map str bucket-prefixes)))
        attempts (max 1 (long max-attempts))
        sleep-ms (max 0 (long poll-ms))]
    (loop [attempt 1
           prev-ids nil
           clean-rotations 0]
      (let [res (try
                  (let [resp (get-top-locks! {:http http
                                              :endpoint endpoint
                                              :admin-endpoint admin-endpoint
                                              :observation-route observation-route
                                              :access-key access-key
                                              :secret-key secret-key
                                              :timeout-ms timeout-ms})
                        ok? (and (number? (:status resp)) (<= 200 (:status resp) 299))
                        doc (when ok? (response-json resp))
                        locks (lock-entries doc)
                        matching (vec
                                  (filter (fn [entry]
                                            (let [res-path (str (get entry "resource" (get entry "path" "")))
                                                  ltype (str/upper-case (str (get entry "type" (get entry "lockType" "WRITE"))))]
                                              (and (or (not filter-lock-types?)
                                                       (empty? ltype)
                                                       (contains? #{"WRITE" "READ" "R" "W"} ltype))
                                                   (some (fn [b]
                                                           (or (= res-path b)
                                                               (str/starts-with? res-path (str b "/"))))
                                                         prefixes))))
                                          locks))]
                    {:checked? (some? locks) :status (:status resp) :matching matching :transient-err? false})
                  (catch Throwable e
                    {:checked? false :status 0 :matching [] :error (.getMessage e) :transient-err? true}))]
        (cond
          (and (:transient-err? res) (< attempt attempts))
          (do (when (pos? sleep-ms) (Thread/sleep sleep-ms))
              (recur (inc attempt) prev-ids clean-rotations))

          (not (:checked? res))
          (-> res (dissoc :transient-err? :matching) (assoc :leaked []))

          (empty? (:matching res))
          {:checked? true :status (:status res) :leaked []}

          :else
          (let [matching (:matching res)
                curr-ids (set (map lock-identity matching))
                persisted (if (some? prev-ids)
                            (vec (filter #(contains? prev-ids (lock-identity %)) matching))
                            [])
                aged (vec (remove transient-fresh-lock? matching))
                all-fresh? (empty? aged)
                disjoint-from-prev? (and (seq prev-ids)
                                         (empty? (set/intersection prev-ids curr-ids)))
                next-clean-rotations (if (and all-fresh? disjoint-from-prev?)
                                       (inc clean-rotations)
                                       0)]
            (cond
              ;; Any exact lock identity held across two consecutive polls is leaked.
              (seq persisted)
              {:checked? true
               :status (:status res)
               :leaked (vec (filter (fn [entry]
                                      (or (contains? prev-ids (lock-identity entry))
                                          (not (transient-fresh-lock? entry))))
                                    matching))}

              ;; Rotating transient scanner/heal locks: 2 consecutive clean rotations
              ;; with all elapsed_secs < 2 and zero persisting identities -> not leaked.
              (and all-fresh? disjoint-from-prev? (>= next-clean-rotations 2))
              {:checked? true :status (:status res) :leaked []}

              (< attempt attempts)
              (do (when (pos? sleep-ms) (Thread/sleep sleep-ms))
                  (recur (inc attempt) curr-ids next-clean-rotations))

              ;; Final poll: only aged locks (elapsed_secs >= 2 or missing age) count as leaked.
              :else
              {:checked? true :status (:status res) :leaked aged})))))))

(defn expiry-counters [doc]
  (case (get doc "name")
    "expiryStatus" (get doc "lifecycleExpiry")
    (get doc "lifecycle_expiry")))

(defn cache-counts [doc]
  (if (= "objectDataCache" (get doc "name"))
    (let [counter (fn [k] (let [v (get doc k)]
                            (when (and (string? v) (re-matches #"(0|[1-9][0-9]*)" v))
                              (parse-long v))))]
      {"entries" (counter "entries")
       "peak_entries" (counter "peakEntries")
       "max_entries" (counter "maxEntries")})
    doc))

(defn get-object-data-cache-stats!
  "Inspect object data cache telemetry via `GET /rustfs/admin/v5/objectDataCache?view=DETAIL`."
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :admin-endpoint admin-endpoint
                   :observation-route observation-route
                   :method "GET"
                   :path (:object-data-cache-stats paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn validate-oidc-token!
  "Submit a JWT token to `POST /rustfs/admin/v3/oidc/validate` to verify fail-closed validation."
  [{:keys [http endpoint token provider-id access-key secret-key timeout-ms]
    :or {provider-id "default" timeout-ms 5000}}]
  (let [body (format "{\"provider_id\":\"%s\",\"token\":\"%s\"}" provider-id token)]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "POST"
                     :path (:oidc-validate historical-paths)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn- json-escape
  [s]
  (-> (str s)
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")))

(defn notification-target-path
  [target-type target-name]
  (str "/rustfs/admin/v3/target/" (encode-segment target-type) "/" (encode-segment target-name)))

(defn- v5-component [value]
  (-> (encode-segment value)
      (str/replace "+" "%20")
      (str/replace "*" "%2A")
      (str/replace "%7E" "~")))

(defn- historical-webhook!
  "Register or update a RustFS `notify_webhook` target via
  `PUT /rustfs/admin/v3/target/notify_webhook/{target_name}`."
  [{:keys [http endpoint target-name webhook-url queue-limit access-key secret-key timeout-ms]
    :or {target-name "jepsen" queue-limit 10000 timeout-ms 10000}}]
  (let [body (format "{\"key_values\":[{\"key\":\"enable\",\"value\":\"on\"},{\"key\":\"endpoint\",\"value\":\"%s\"},{\"key\":\"queue_limit\",\"value\":\"%d\"}]}"
                     (json-escape webhook-url) (long queue-limit))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (notification-target-path "notify_webhook" target-name)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn- remove-historical-webhook!
  [{:keys [http endpoint target-name access-key secret-key timeout-ms]
    :or {target-name "jepsen" timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "DELETE"
                   :path (notification-target-path "notify_webhook" target-name)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn set-webhook-notification-target!
  "Create a test-owned notification target. Retain its revision for cleanup."
  [{:keys [endpoint observation-route target-name webhook-url queue-limit timeout-ms]
    :or {target-name "jepsen" queue-limit 10000 timeout-ms 10000} :as opts}]
  (if (historical-node? (URI/create endpoint) observation-route)
    (assoc (historical-webhook! opts) :historical? true)
    (let [id (str "webhook:" target-name)
          body (format (str "{\"kind\":\"webhook\",\"settings\":{\"endpoint\":\"%s\","
                            "\"queue_limit\":\"%d\"}}")
                       (json-escape webhook-url) (long queue-limit))
          response (admin-request! (assoc opts :method "POST"
                                          :path (str (:notification-targets paths) "?targetId=" (v5-component id)
                                                     "&requestId=" (random-uuid))
                                          :body body :headers {"content-type" "application/json"}
                                          :timeout-ms timeout-ms))
          doc (response-json response)]
      (when (and (<= 200 (:status response) 299)
                 (not (and (= (str "notificationTargets/" id) (get doc "name"))
                           (true? (get doc "enabled"))
                           (seq (get doc "etag")) (seq (get doc "arn")))))
        (throw (ex-info "Notification target creation did not confirm the target" {:status (:status response)})))
      response)))

(defn webhook-rule-revision
  "Record the bucket revision immediately after installing the test subscription."
  [{:keys [bucket] :as opts} arn]
  (let [path (str "/rustfs/admin/v5/buckets/" (v5-component bucket) "/notifications")
        doc (response-json (admin-request! (assoc opts :method "GET" :path path)))
        version (get-in doc ["rules" "etag"])
        entries (filter #(= "jepsen-notify" (get % "ruleId")) (get doc "subscriptions"))]
    (when-not (and (string? version) (seq version)
                   (= 1 (count entries))
                   (= arn (get-in (first entries) ["rule" "target"]))
                   (false? (get (first entries) "readOnly")))
      (throw (ex-info "Cannot confirm the installed notification rule" {:bucket bucket})))
    version))

(defn remove-webhook-notification-target!
  [{:keys [target-name registration bucket rule-revision] :or {target-name "jepsen"} :as opts}]
  (if (:historical? registration)
    (remove-historical-webhook! opts)
    (let [id (str "webhook:" target-name)
          doc (response-json registration)
          etag (get doc "etag")]
      (when-not (and (= (get doc "name") (str "notificationTargets/" id)) (string? etag) (seq etag))
        (throw (ex-info "No matching notification target revision" {})))
      (when rule-revision
        (let [result (admin-request!
                      (assoc opts :method "POST"
                             :path (str "/rustfs/admin/v5/buckets/" (v5-component bucket) "/notifications:removeRule")
                             :headers {"content-type" "application/json"}
                             :body (str "{\"ruleId\":\"jepsen-notify\",\"etag\":\"" (json-escape rule-revision) "\"}")))]
          (when-not (<= 200 (:status result) 299)
            (throw (ex-info "Notification rule removal failed" {:status (:status result)})))))
      (admin-request! (assoc opts :method "DELETE"
                             :path (str (:notification-targets paths) "/" (v5-component id)
                                        "?etag=" (v5-component etag) "&requestId=" (random-uuid)))))))

(defn list-notification-arns! [opts]
  (admin-request! (assoc opts :method "GET" :path (:notification-arns paths))))

(defn webhook-arn [opts registration]
  (if (:historical? registration)
    (let [arns (response-json (list-notification-arns! opts))]
      (or (first (filter #(and (string? %) (str/includes? % ":jepsen:webhook")) (when (sequential? arns) arns)))
          "arn:rustfs:sqs::jepsen:webhook"))
    (get (response-json registration) "arn")))

(defn- historical-replication-target!
  "Register a bucket replication target via `PUT /rustfs/admin/v3/set-remote-target?bucket=<src>`."
  [{:keys [http endpoint source-bucket target-bucket target-endpoint target-access-key target-secret-key
           region sync? access-key secret-key timeout-ms]
    :or {region "us-east-1" sync? false timeout-ms 10000}}]
  (let [normalized-ep (-> (str target-endpoint)
                          str/trim
                          (str/replace #"^https?://" ""))
        secure? (str/starts-with? (str/lower-case (str/trim (str target-endpoint))) "https://")
        body (format (str "{\"sourcebucket\":\"%s\",\"targetbucket\":\"%s\","
                          "\"endpoint\":\"%s\",\"credentials\":{\"accessKey\":\"%s\",\"secretKey\":\"%s\"},"
                          "\"type\":\"replication\",\"region\":\"%s\",\"path\":\"auto\",\"api\":\"s3v4\","
                          "\"secure\":%s,\"replicationSync\":%s}")
                     (json-escape source-bucket)
                     (json-escape target-bucket)
                     (json-escape normalized-ep)
                     (json-escape target-access-key)
                     (json-escape target-secret-key)
                     (json-escape region)
                     (boolean secure?)
                     (boolean sync?))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (str (:set-remote-target historical-paths) "?bucket=" (encode-segment source-bucket))
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn set-remote-replication-target!
  "Register a destination on the source node's management listener."
  [{:keys [endpoint observation-route source-bucket target-bucket target-endpoint
           target-access-key target-secret-key region sync? timeout-ms]
    :or {region "us-east-1" sync? false timeout-ms 10000} :as opts}]
  (if (historical-node? (URI/create endpoint) observation-route)
    (historical-replication-target! opts)
    (let [remote (str/trim (str target-endpoint))
          origin (if (re-find #"(?i)^https?://" remote) remote (str "http://" remote))
          body (format (str "{\"source\":{\"provider\":\"S3\",\"endpoint\":\"%s\","
                            "\"bucket\":\"%s\",\"region\":\"%s\"},"
                            "\"credentials\":{\"accessKey\":\"%s\",\"secretKey\":\"%s\"},"
                            "\"options\":{\"replicationSync\":%s}}")
                       (json-escape origin) (json-escape target-bucket) (json-escape region)
                       (json-escape target-access-key) (json-escape target-secret-key) (boolean sync?))]
      (admin-request! (assoc opts :method "POST"
                             :path (str "/rustfs/admin/v5/buckets/" (encode-segment source-bucket) "/replicationTargets")
                             :body body :headers {"content-type" "application/json"} :timeout-ms timeout-ms)))))

(defn replication-target-arn [response]
  (when (and (number? (:status response)) (<= 200 (:status response) 299))
    (let [doc (response-json response)
          arn (cond
                (string? doc) doc
                (map? doc) (get doc "arn")
                (string? (:body response)) (str/trim (:body response)))]
      (when (and (string? arn) (str/starts-with? arn "arn:"))
        arn))))

(defn- bucket-report-path [path bucket]
  (when (str/blank? bucket)
    (throw (ex-info "Replication report requires a bucket" {})))
  (str path "?bucket=" (encode-segment bucket) "&view=DETAIL"))

(defn get-replication-metrics!
  [{:keys [bucket] :as opts}]
  (admin-request! (assoc opts :method "GET" :path (bucket-report-path (:replication-metrics paths) bucket))))

(defn- historical-add-s3-tier!
  "Register a remote S3 or RustFS cold storage tier via `PUT /rustfs/admin/v3/tier`."
  [{:keys [http endpoint tier-name target-endpoint target-bucket prefix target-access-key target-secret-key
           region access-key secret-key timeout-ms tier-type]
    :or {prefix "cold/" region "us-east-1" tier-type :s3 timeout-ms 10000}}]
  (let [provider (case tier-type :s3 "s3" :rustfs "rustfs")
        body (format (str "{\"type\":\"%s\",\"%s\":{\"name\":\"%s\",\"endpoint\":\"%s\","
                          "\"accessKey\":\"%s\",\"secretKey\":\"%s\",\"bucket\":\"%s\","
                          "\"prefix\":\"%s\",\"region\":\"%s\"}}")
                     provider provider
                     (json-escape tier-name)
                     (json-escape target-endpoint)
                     (json-escape target-access-key)
                     (json-escape target-secret-key)
                     (json-escape target-bucket)
                     (json-escape prefix)
                     (json-escape region))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (:tier historical-paths)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn- matching-tier? [opts expected]
  (loop [token nil seen #{}]
    (let [path (str "/rustfs/admin/v5/tiers?view=WITH_STATS"
                    (when token (str "&pageToken=" (v5-component token))))
          doc (response-json (admin-request! (assoc opts :method "GET" :path path)))
          tiers (get doc "tiers")
          cursor (get doc "nextPageToken")]
      (cond
        (not (vector? tiers)) false
        (some #(= expected (select-keys % (keys expected))) tiers) true
        (and (string? cursor) (seq cursor) (not (contains? seen cursor)))
        (recur cursor (conj seen cursor))
        :else false))))

(defn tier-registered? [response]
  (or (and (number? (:status response)) (<= 200 (:status response) 299))
      (true? (:matching-tier? response))))

(defn add-s3-tier!
  "Create a tier and verify the returned resource before installing lifecycle rules."
  [{:keys [endpoint observation-route tier-name target-endpoint target-bucket prefix
           target-access-key target-secret-key region timeout-ms tier-type]
    :or {prefix "cold/" region "us-east-1" tier-type :s3 timeout-ms 10000} :as opts}]
  (if (historical-node? (URI/create endpoint) observation-route)
    (historical-add-s3-tier! opts)
    (let [id (v5-component tier-name)
          provider (case tier-type :s3 "s3" :rustfs "rustfs")
          body (format (str "{\"source\":{\"provider\":\"%s\",\"endpoint\":\"%s\","
                            "\"bucket\":\"%s\",\"prefix\":\"%s\",\"region\":\"%s\"},"
                            "\"credentials\":{\"accessKey\":\"%s\",\"secretKey\":\"%s\"}}")
                       provider
                       (json-escape target-endpoint) (json-escape target-bucket)
                       (json-escape prefix) (json-escape region)
                       (json-escape target-access-key) (json-escape target-secret-key))
          response (admin-request! (assoc opts :method "POST"
                                          :path (str "/rustfs/admin/v5/tiers?tierId=" id
                                                     "&requestId=" (random-uuid))
                                          :body body :headers {"content-type" "application/json"}
                                          :timeout-ms timeout-ms))]
      (when (and (<= 200 (:status response) 299)
                 (not= (str "tiers/" id) (get (response-json response) "name")))
        (throw (ex-info "Tier creation did not return the requested tier" {:status (:status response)})))
      (if (and (= 409 (:status response))
               (some #(= "TIER_ALREADY_EXISTS" (get % "reason"))
                     (get-in (parse-json-body response) ["error" "details"])))
        (assoc response :matching-tier?
               (matching-tier? opts {"name" tier-name "provider" provider "endpoint" target-endpoint
                                     "bucket" target-bucket "prefix" prefix "region" region}))
        response))))

(defn- historical-transition-run!
  "Trigger synchronous or asynchronous ILM transition execution via
  `POST /rustfs/admin/v3/ilm/transition/run?bucket=<bucket>&tier=<tier>&async=false`."
  [{:keys [http endpoint bucket prefix tier async? access-key secret-key timeout-ms]
    :or {async? false timeout-ms 30000}}]
  (let [qs (->> (cond-> [(str "bucket=" (encode-segment bucket))
                         (str "async=" (boolean async?))]
                  (seq prefix) (conj (str "prefix=" (encode-segment prefix)))
                  (seq tier) (conj (str "tier=" (encode-segment tier))))
                (str/join "&"))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "POST"
                     :path (str (:ilm-transition-run historical-paths) "?" qs)
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn trigger-ilm-transition-run!
  "Submit exactly one transition. Synchronous callers wait for that job's successful completion."
  [{:keys [endpoint observation-route bucket prefix tier async? timeout-ms]
    :or {async? false timeout-ms 30000} :as opts}]
  (if (historical-node? (URI/create endpoint) observation-route)
    (historical-transition-run! opts)
    (let [deadline (+ (System/nanoTime) (* timeout-ms 1000000))
          body (str "{\"mode\":\"ASYNC\",\"bucket\":\"" (json-escape bucket) "\""
                    (when (seq prefix) (str ",\"prefix\":\"" (json-escape prefix) "\""))
                    (when (seq tier) (str ",\"tier\":\"" (json-escape tier) "\"")) "}")
          created (admin-request! (assoc opts :method "POST"
                                         :path (str "/rustfs/admin/v5/transitionJobs?requestId=" (random-uuid))
                                         :body body :headers {"content-type" "application/json"}
                                         :timeout-ms timeout-ms))
          job (get (response-json created) "name")]
      (loop [response created]
        (if-not (<= 200 (:status response) 299)
          response
          (let [doc (response-json response)
                state (get-in doc ["progress" "state"])]
            (when-not (and (string? job) (re-matches #"transitionJobs/[0-9a-f-]{36}" job)
                           (= job (get doc "name")) (= bucket (get doc "bucket"))
                           (#{"RUNNING" "SUCCEEDED"} state) (nil? (get-in doc ["progress" "lastError"])))
              (throw (ex-info "Transition job did not confirm progress" {:state state})))
            (if (or async? (= "SUCCEEDED" state))
              response
              (do
                (Thread/sleep 100)
                (let [remaining (quot (- deadline (System/nanoTime)) 1000000)]
                  (when-not (pos? remaining)
                    (throw (ex-info "Timed out waiting for transition job" {:job job})))
                  (recur (admin-request! (assoc opts :method "GET" :path (str "/rustfs/admin/v5/" job)
                                                :timeout-ms remaining))))))))))))

(defn get-storage-info!
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :admin-endpoint admin-endpoint
                   :observation-route observation-route
                   :method "GET"
                   :path (:storage-info paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn- historical-site-replication-add!
  "Bootstrap or add peer sites into a RustFS site-replication peer group via
  `PUT /rustfs/admin/v3/site-replication/add`.
  `sites` is a sequence of `{:name :endpoints (or :endpoint) :access-key :secret-key :deployment-id}` maps.
  Serializes `\"endpoints\"` to match RustFS `PeerSite` (`#[serde(rename = \"endpoints\", default)]`)."
  [{:keys [http endpoint sites access-key secret-key timeout-ms]
    :or {timeout-ms 15000}}]
  (let [entries (mapv (fn [{:keys [name endpoints endpoint deployment-id access-key secret-key]}]
                        (let [raw-eps (or endpoints endpoint "")
                              eps (if (sequential? raw-eps)
                                    (str/join "," raw-eps)
                                    (str raw-eps))]
                          (str "{\"name\":\"" (json-escape name) "\","
                               "\"endpoints\":\"" (json-escape eps) "\","
                               (when (seq (str deployment-id))
                                 (str "\"deploymentId\":\"" (json-escape deployment-id) "\","))
                               "\"accessKey\":\"" (json-escape access-key) "\","
                               "\"secretKey\":\"" (json-escape secret-key) "\"}")))
                      sites)
        body (str "[" (str/join "," entries) "]")]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (:site-repl-add historical-paths)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn site-replication-response-ok?
  "Return true iff a `site-replication-add!` / `site-replication-resync!` HTTP
  response returned 2xx AND its JSON body (when non-empty) did not report
  `\"success\": false` or a non-empty `\"error\"`/`\"errorDetail\"`."
  [{:keys [status body] :as resp}]
  (let [http-ok? (and (number? status) (<= 200 status 299))
        trimmed (str/trim (str (or body "")))]
    (boolean
     (and http-ok?
          (if (empty? trimmed)
            true
            (let [doc (response-json resp)]
              (cond
                (map? doc)
                (and (not (false? (get doc "success")))
                     (str/blank? (str (or (get doc "error")
                                          (get doc "errorDetail")
                                          (get doc "error_detail")
                                          ""))))
                (some? doc) true
                :else false)))))))

(defn- historical-site-replication-remove!
  "Remove one or more sites (or `:all? true`) from site replication via
  `PUT /rustfs/admin/v3/site-replication/remove`."
  [{:keys [http endpoint sites all? access-key secret-key timeout-ms]
    :or {all? false timeout-ms 15000}}]
  (let [site-arr (str "[" (str/join "," (map #(str "\"" (json-escape %) "\"") (or sites []))) "]")
        body (format "{\"sites\":%s,\"all\":%s}" site-arr (boolean all?))]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path (:site-repl-remove historical-paths)
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn- historical-site-replication-resync!
  "Trigger, query, or cancel a site-replication resync via
  `PUT /rustfs/admin/v3/site-replication/resync/op?operation=<op>` with a
  `PeerInfo` JSON payload (`{\"deploymentId\": ..., \"endpoint\": ...}`)."
  [{:keys [http endpoint operation action peer peer-info deployment-id peer-endpoint
           site-name sites buckets access-key secret-key timeout-ms]
    :or {timeout-ms 15000}}]
  (let [op (or operation action "start")
        peer-map (or peer
                     peer-info
                     (when (and (sequential? sites) (map? (first sites))) (first sites))
                     {})
        dep-id (or deployment-id
                   (:deployment-id peer-map)
                   (get peer-map "deploymentId")
                   "")
        target-ep (or peer-endpoint
                      (:endpoint peer-map)
                      (:endpoints peer-map)
                      (get peer-map "endpoint")
                      (get peer-map "endpoints")
                      (when (and (sequential? sites) (string? (first sites))) (first sites))
                      "")
        resolved-name (or site-name (:name peer-map) (get peer-map "name"))
        qs (->> (cond-> []
                  (seq (str op)) (conj (str "operation=" (encode-segment op)))
                  (seq buckets) (conj (str "buckets=" (encode-segment (str/join "," buckets)))))
                (str/join "&"))
        path (if (seq qs)
               (str (:site-repl-resync historical-paths) "?" qs)
               (:site-repl-resync historical-paths))
        body (str "{\"deploymentId\":\"" (json-escape dep-id) "\","
                  "\"endpoint\":\"" (json-escape target-ep) "\""
                  (when (seq (str resolved-name))
                    (str ",\"name\":\"" (json-escape resolved-name) "\""))
                  (when (seq buckets)
                    (str ",\"buckets\":["
                         (str/join "," (map #(str "\"" (json-escape %) "\"") buckets))
                         "]"))
                  "}")]
    (admin-request! {:http http
                     :endpoint endpoint
                     :method "PUT"
                     :path path
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn- configured-historical? [{:keys [endpoint observation-route]}]
  (historical-node? (URI/create endpoint) observation-route))

(defn- json-request! [opts method path body]
  (admin-request!
   (cond-> (assoc (select-keys opts [:http :endpoint :admin-endpoint :observation-route
                                     :access-key :secret-key :timeout-ms])
                  :method method :path path)
     body (assoc :body (json/write-str body) :headers {"content-type" "application/json"}))))

(defn- required-json [resp]
  (or (response-json resp)
      (throw (ex-info "Admin request did not return a successful document" {:status (:status resp)}))))

(defn- required-text [document field]
  (let [value (get document field)]
    (when-not (and (string? value) (not (str/blank? value)))
      (throw (ex-info "Missing Admin response field" {:field field})))
    value))

(defn- site-binding [opts site]
  (let [endpoint (or (:endpoint site) (:endpoints site))
        [admin] (request-target endpoint (:admin-endpoint site) (:cluster paths) (:observation-route opts))
        target (merge (select-keys opts [:http :observation-route :timeout-ms])
                      (select-keys site [:access-key :secret-key])
                      {:endpoint endpoint :admin-endpoint admin})
        deployment (required-text (required-json (json-request! target "GET" "/rustfs/admin/v5/cluster" nil))
                                  "deploymentId")]
    (when (or (not= deployment (str (java.util.UUID/fromString deployment)))
              (and (:deployment-id site) (not= deployment (:deployment-id site))))
      (throw (ex-info "Wrong site deployment" {})))
    (assoc target :deployment-id deployment :name (:name site))))

(defn- register-sites! [members]
  (when-not (= (count members) (count (set (map :deployment-id members))))
    (throw (ex-info "Duplicate site deployment" {})))
  (let [path "/rustfs/admin/v5/siteReplication/adminEndpoint"
        missing
        (doall
         (for [owner members
               peer members
               :let [deployment (:deployment-id peer)
                     resp (json-request! owner "GET" (str path "?deploymentId=" deployment) nil)
                     doc (parse-json-body resp)]
               :when (cond
                       (and (= 404 (:status resp))
                            (= "SITE_ADMIN_ENDPOINT_NOT_FOUND" (get-in doc ["error" "details" 0 "reason"]))) true
                       (and (= 200 (:status resp)) (= deployment (get doc "deploymentId"))
                            (= (:endpoint peer) (get doc "dataEndpoint"))
                            (= (:admin-endpoint peer) (get doc "adminEndpoint"))
                            (pos? (get doc "revision" 0))) false
                       :else (throw (ex-info "Conflicting site endpoint registration" {:status (:status resp)})))]
           [owner peer]))]
    (doseq [[owner peer] missing]
      (let [doc (required-json (json-request! owner "PUT" path
                                             {:dataEndpoint (:endpoint peer) :adminEndpoint (:admin-endpoint peer)
                                              :expectedDeploymentId (:deployment-id peer) :expectedRevision 0
                                              :accessKey (:access-key peer) :secretKey (:secret-key peer)}))]
        (when-not (and (= (:deployment-id peer) (get doc "deploymentId")) (== 1 (get doc "revision" 0)))
          (throw (ex-info "Unexpected site endpoint receipt" {})))))))

(defn- submit-sites! [opts action body]
  (let [request-id (str (random-uuid))
        expected (str "operations/" (when (:validateOnly body) "validate-")
                      (if (= action :site-repl-add) "add-" "remove-") "replication-sites-" request-id)
        deadline (+ (System/nanoTime) 90000000000)]
    (loop [resp (json-request! opts "POST" (paths action) (assoc body :requestId request-id))]
      (let [doc (response-json resp)]
        (cond
          (nil? doc) resp
          (not= expected (get doc "name")) (throw (ex-info "Wrong site operation" {}))
          (and (false? (get doc "done")) (< (System/nanoTime) deadline))
          (do (Thread/sleep 500) (recur (json-request! opts "GET" (str "/rustfs/admin/v5/" expected) nil)))
          (and (true? (get doc "done")) (not (contains? doc "error"))
               (= "SUCCEEDED" (get-in doc ["metadata" "state"])) (map? (get doc "response"))) resp
          :else (throw (ex-info "Site operation did not succeed" {:operation expected})))))))

(defn site-replication-info! [opts]
  (json-request! opts "GET" (:site-repl-info paths) nil))

(defn site-replication-status! [opts]
  (json-request! opts "GET" (:site-repl-status paths) nil))

(defn site-replication-add! [{:keys [sites] :as opts}]
  (if (configured-historical? opts)
    (historical-site-replication-add! opts)
    (let [members (mapv #(site-binding opts %) sites)]
      (register-sites! members)
      (submit-sites! opts :site-repl-add
                     {:etag (required-text (required-json (site-replication-info! opts)) "etag")
                      :sites (mapv (fn [member]
                                     {:displayName (:name member) :s3Endpoint (:endpoint member)
                                      :adminEndpoint (:admin-endpoint member)
                                      :credentials {:accessKey (:access-key member) :secretKey (:secret-key member)}})
                                   members)}))))

(defn site-replication-remove! [{:keys [sites all?] :as opts}]
  (if (configured-historical? opts)
    (historical-site-replication-remove! opts)
    (let [info (required-json (site-replication-info! opts))
          remote (remove #(= (get info "localSite") (get % "name")) (get info "sites"))
          chosen (if all? remote (filter #(some (set sites) [(get % "name") (get % "displayName")]) remote))
          payload {:etag (required-text info "etag") :sites (mapv #(required-text % "name") chosen)}]
      (when (or (empty? chosen) (and (not all?) (not= (count sites) (count chosen))))
        (throw (ex-info "Unresolved site selection" {})))
      (let [preview (get (required-json (submit-sites! opts :site-repl-remove (assoc payload :validateOnly true))) "response")]
        (when-not (and (= "DURABLE_ALL_PEERS_V2" (get preview "removalProtocol"))
                       (= (:etag payload) (get preview "etag")))
          (throw (ex-info "Unconfirmed site removal plan" {})))
        (submit-sites! opts :site-repl-remove
                       (assoc payload :validateOnly false :planId (required-text preview "planId")))))))

(defn site-replication-resync!
  "Start by deployment ID. Read and cancel only the resource returned by start."
  [{:keys [operation action deployment-id peer resource buckets] :as opts}]
  (if (configured-historical? opts)
    (historical-site-replication-resync! opts)
    (let [op (or operation action "start")
          id (or deployment-id (:deployment-id peer) (get peer "deploymentId"))
          site (str "replicationSites/" (java.util.UUID/fromString id))]
      (when (seq buckets) (throw (ex-info "V5 resync operates on a whole site" {})))
      (if (= op "start")
        (json-request! opts "POST" (str (:site-repl-resync paths) "?requestId=" (random-uuid)) {:site site})
        (do
          (when-not (and (#{"status" "cancel"} op) (re-matches #"siteResyncs/[a-zA-Z0-9_-]+" (or resource "")))
            (throw (ex-info "Expected a resync operation resource" {})))
          (let [path (str "/rustfs/admin/v5/" resource)
                resp (json-request! opts "GET" path nil)
                doc (required-json resp)]
            (when-not (and (= resource (get doc "name")) (= site (get doc "site")))
              (throw (ex-info "Unexpected site resync identity" {})))
            (if (= op "status") resp
                (json-request! opts "POST" (str path ":cancel")
                               {:etag (required-text doc "etag") :requestId (str (random-uuid))}))))))))


(defn scanner-status!
  "Fetch `GET /rustfs/admin/v5/scanner?view=DETAIL`."
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :admin-endpoint admin-endpoint
                   :observation-route observation-route
                   :method "GET"
                   :path (:scanner-status paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn data-usage!
  "Fetch `GET /rustfs/admin/v5/dataUsage?view=DETAIL`."
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :admin-endpoint admin-endpoint
                   :observation-route observation-route
                   :method "GET"
                   :path (:data-usage paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn- opt-long
  [v]
  (cond
    (number? v) (long v)
    (string? v) (try (Long/parseLong (str/trim v)) (catch Throwable _ nil))
    :else nil))

(defn- first-opt-long
  [m ks]
  (some #(when (contains? m %) (opt-long (get m %))) ks))

(defn background-heal-status!
  "Read the serving node's V5 background Heal state."
  [opts]
  (admin-request! (assoc opts :method "GET" :path (:background-heal-status paths))))


(defn parse-background-heal-status
  "Decode RustFS `GET /rustfs/admin/v5/backgroundHeal` response (or
  decoded JSON map) with camelCase fields (`healQueueLength`, `healActiveTasks`,
  `healOperations`) and snake_case / legacy test fallbacks when present.
  Returns `nil` when HTTP status is non-2xx or no recognized heal status fields exist."
  [resp-or-doc]
  (let [doc (cond
              (and (map? resp-or-doc) (contains? resp-or-doc :status))
              (response-json resp-or-doc)
              (map? resp-or-doc) resp-or-doc
              :else nil)]
    (when (and (map? doc) (not (true? (get doc "partial"))))
      (let [q-len (first-opt-long doc ["queueLength" "healQueueLength" "heal_queue_length"])
            active (first-opt-long doc ["activeTasks" "healActiveTasks" "heal_active_tasks"])
            raw-ops (or (get doc "healOperations") (get doc "heal_operations"))
            ops (cond
                  (number? raw-ops) (long raw-ops)
                  (sequential? raw-ops) (count raw-ops)
                  (map? raw-ops) (first-opt-long raw-ops ["totalTasks" "total_tasks" "completedTasks" "completed_tasks"])
                  :else (opt-long raw-ops))
            healed (first-opt-long doc ["healedItems" "healed_items" "items_healed"])
            rr (first-opt-long doc ["readRepairCount" "read_repair_count"])
            eexist (first-opt-long doc ["eexist_failures"])]
        (when (some some? [q-len active ops healed rr eexist])
          {:queue-length q-len
           :active-tasks active
           :operations ops
           :healed-items healed
           :read-repair-count rr
           :eexist-failures eexist})))))

(defn mrf-status!
  "Read the V5 cluster MRF summary."
  [opts]
  (admin-request! (assoc opts :method "GET" :path (:mrf-status paths))))


(defn mrf-responsibilities!
  "Inspect the cluster's V5 MRF responsibility page."
  [{:keys [cursor] :as opts}]
  (admin-request! (assoc opts :method "GET"
                        :path (cond-> (:mrf-responsibilities paths)
                                cursor (str "&cursor=" (encode-segment cursor))))))


(defn mrf-responsibility!
  "Read one MRF responsibility from its owner through the cluster admin route."
  [{:keys [node id] :as opts}]
  (admin-request! (assoc opts :method "GET"
                        :path (str "/rustfs/admin/v5/nodes/" (encode-segment node)
                                   "/healResponsibilities/" (encode-segment id) "?view=DETAIL"))))

(defn- active-mrf-responsibility?
  [item]
  (if (map? item)
    (let [st (str/lower-case (str (or (get item "state") (get item "status") "")))]
      (not (contains? #{"discharged" "completed" "done" "healed"} st)))
    true))

(defn- extract-node-mrf-summary-count
  [node-entry]
  (when (map? node-entry)
    (let [reply (get node-entry "reply")
          summary (cond
                    (map? (get reply "summary")) (get reply "summary")
                    (map? (get node-entry "summary")) (get node-entry "summary")
                    (map? reply) reply
                    :else nil)
          node-resps (when (map? reply) (get reply "responsibilities"))]
      (cond
        (map? summary)
        (let [p (first-opt-long summary ["pending" "pending_count" "pendingCount"])
              q (first-opt-long summary ["queued" "queued_count" "queuedCount"])
              inf (first-opt-long summary ["in_flight" "inFlight" "in_flight_count" "inFlightCount"])
              ent (first-opt-long summary ["entries" "total" "total_entries" "count"])]
          (when (some some? [p q inf ent])
            (max (long (or ent 0))
                 (+ (max (long (or p 0)) (long (or q 0)))
                    (long (or inf 0))))))

        (sequential? node-resps)
        (count (filter active-mrf-responsibility? node-resps))

        :else nil))))

(defn extract-mrf-pending-count
  "Extract cluster MRF pending/queued count from RustFS `/v4/heal/mrf/cluster`
  `Observation` (`nodes[].reply.summary` and `snapshot.responsibilities`),
  falling back to top-level `\"pending_count\"`/`\"total_pending\"` when present.
  Returns `nil` when `resp-or-doc` is unreachable, non-2xx, or contains no MRF observation."
  [resp-or-doc]
  (let [doc (cond
              (and (map? resp-or-doc) (contains? resp-or-doc :status))
              (response-json resp-or-doc)
              (map? resp-or-doc) resp-or-doc
              :else nil)]
    (when (map? doc)
      (let [nodes (get doc "nodes")
            node-counts (when (sequential? nodes)
                          (vec (keep extract-node-mrf-summary-count nodes)))
            nodes-sum (when (seq node-counts)
                        (reduce + 0 node-counts))
            snap-resps (cond
                         (sequential? (get-in doc ["snapshot" "responsibilities"]))
                         (get-in doc ["snapshot" "responsibilities"])
                         (sequential? (get doc "responsibilities"))
                         (get doc "responsibilities")
                         :else nil)
            resp-count (when (some? snap-resps)
                         (count (filter active-mrf-responsibility? snap-resps)))
            top-pending (first-opt-long doc ["pending_count" "total_pending" "pendingCount" "totalPending"])]
        (cond
          (and (some? nodes-sum) (some? resp-count)) (max nodes-sum resp-count)
          (some? nodes-sum) nodes-sum
          (some? resp-count) resp-count
          (some? top-pending) top-pending
          :else nil)))))

(defn- unreadable-checkpoint? [row]
  (some #(re-find #"(?i)checkpoint[_ -]*(?:is )?unreadable" (str (get row %)))
        ["code" "error"]))

(defn- node-readable [row]
  (let [reply (get row "reply")
        summary (or (get reply "summary") (get row "summary") reply row)
        flags (map #(get summary %) ["checkpointReadable" "checkpoint_readable"])]
    (cond
      (or (unreadable-checkpoint? row) (unreadable-checkpoint? reply)
          (some false? flags)) false
      (and (or (nil? (get row "state")) (= "ok" (get row "state")))
           (some true? flags)) true)))

(defn extract-mrf-checkpoint-readable
  "Explicit errors take priority over positive flags. Partial v4 observations
  and nodes without a checkpoint flag cannot attest to cluster readability."
  [resp-or-doc]
  (let [doc (if (contains? resp-or-doc :status) (parse-json-body resp-or-doc) resp-or-doc)
        rows (get doc "nodes")
        flags (when (sequential? rows) (mapv node-readable (filter map? rows)))
        expected (get doc "expectedNodes")
        top (when (map? doc) (node-readable doc))]
    (cond
      (or (false? top) (some false? flags)) false
      (or (false? (get doc "pageComplete")) (some? (get doc "nextCursor"))) nil
      (some? rows) (when (and (seq flags) (= (count rows) (count flags))
                              (or (nil? expected) (and (number? expected) (== expected (count rows))))
                              (every? true? flags)) true)
      :else top)))

(defn extract-mrf-durable-admission-failures
  "Extract cluster-wide durable MRF partial-write admission failure count from
  `/v4/heal/mrf/cluster` summaries when reported (`nil` when absent)."
  [resp-or-doc]
  (let [doc (cond
              (and (map? resp-or-doc) (contains? resp-or-doc :status))
              (response-json resp-or-doc)
              (map? resp-or-doc) resp-or-doc
              :else nil)
         failure-keys ["durableAdmissionFailures" "durable_admission_failures"
                       "durableAdmissionFailedTotal" "durable_admission_failed_total"]]
    (when (map? doc)
      (let [nodes (get doc "nodes")
            node-vals (when (sequential? nodes)
                        (vec (keep (fn [n]
                                     (let [reply (get n "reply")
                                           summary (or (when (map? reply) (get reply "summary"))
                                                       (get n "summary")
                                                       reply)]
                                       (when (map? summary)
                                         (first-opt-long summary failure-keys))))
                                   nodes)))
            top-val (first-opt-long doc failure-keys)]
        (cond
          (seq node-vals) (reduce + 0 node-vals)
          (some? top-val) top-val
          :else nil)))))

(defn replication-mrf-path
  "V5 reports aggregate counts. Only old servers expose an NDJSON stream."
  ([bucket]
   (bucket-report-path (:replication-mrf paths) bucket))
  ([bucket aggregate?]
   (if aggregate?
     (replication-mrf-path bucket)
     (str "/rustfs/admin/v3/replication/mrf?bucket=" (encode-segment bucket)))))

(defn replication-mrf!
  [{:keys [bucket aggregate? observation-route endpoint] :or {aggregate? true} :as opts}]
  (when (and (not aggregate?)
             (not (historical-node? (URI/create endpoint) observation-route)))
    (throw (ex-info "Streaming replication MRF requires a historical node" {})))
  (admin-request! (assoc opts :method "GET" :path (replication-mrf-path bucket aggregate?))))

(def ^:private mrf-ndjson-entry-keys
  #{"bucket" "Bucket" "object" "Object" "key" "Key" "arn" "Arn"
    "target" "Target" "retryCount" "RetryCount" "retry_count"
    "op" "Op" "operation" "versionId" "VersionId"})

(defn- parse-mrf-aggregate-map
  [m]
  (let [queued (first-opt-long m ["QueuedCount" "queuedCount" "queued_count"])
        pending-raw (first-opt-long m ["PendingCount" "TotalPendingCount"
                                       "pendingCount" "totalPendingCount"
                                       "pending_count" "total_pending"])
        failed (first-opt-long m ["TotalFailedCount" "FailedCount"
                                  "totalFailedCount" "failedCount"
                                  "total_failed_count" "failed_count"])
        in-flight (first-opt-long m ["InFlightCount" "inFlightCount" "in_flight_count"])
        head405 (first-opt-long m ["Head405Retries" "head405Retries" "head405_retries"])]
    (cond
      (some some? [queued pending-raw failed in-flight head405])
      (let [q (long (or queued pending-raw 0))
            p (long (or pending-raw queued 0))
            f (long (or failed 0))
            inf (long (or in-flight 0))]
        {:pending p
         :queued q
         :failed f
         :in-flight inf
         :total (+ (max p q) f inf)
         :head405-retries head405})

      (some #(contains? m %) mrf-ndjson-entry-keys)
      (let [rc (or (first-opt-long m ["FailedCount" "failedCount" "failed_count"
                                      "RetryCount" "retryCount" "retry_count"])
                   0)
            f (if (or (true? (get m "failed")) (pos? rc)) 1 0)]
        {:pending 1
         :queued 1
         :failed f
         :in-flight 0
         :total 1
         :ndjson-lines 1
         :head405-retries nil})

      :else nil)))

(defn- parse-mrf-entry-list
  [entries]
  (let [n (count entries)
        failed (count (filter (fn [e]
                                (and (map? e)
                                     (or (true? (get e "failed"))
                                         (pos? (long (or (first-opt-long e ["FailedCount" "failedCount" "failed_count"
                                                                            "RetryCount" "retryCount" "retry_count"])
                                                         0))))))
                              entries))]
    {:pending n
     :queued n
     :failed failed
     :in-flight 0
     :total n
     :ndjson-lines n
     :head405-retries nil}))

(defn parse-replication-mrf-counts
  "Parse the V5 replication failure report or legacy output in either aggregate
  mode (`TotalFailedCount`, `QueuedCount`, `PendingCount`, `FailedCount` or
  snake_case equivalents) or streaming NDJSON mode (one JSON record per line).
  Returns `nil` (NEVER `0`) when HTTP status is non-2xx, JSON is malformed, or an
  unrelated object without MRF count/entry keys is returned."
  [resp-or-doc]
  (cond
    (nil? resp-or-doc) nil

    (and (map? resp-or-doc) (contains? resp-or-doc :status))
    (let [{:keys [status body]} resp-or-doc]
      (when (and (number? status) (<= 200 status 299))
        (let [trimmed (str/trim (str (or body "")))]
          (if (empty? trimmed)
            {:pending 0 :queued 0 :failed 0 :in-flight 0 :total 0 :ndjson-lines 0 :head405-retries nil}
            (let [lines (->> (str/split-lines trimmed)
                             (map str/trim)
                             (remove str/blank?)
                             vec)
                  ndjson-multi? (and (> (count lines) 1)
                                     (every? #(and (str/starts-with? % "{")
                                                   (str/ends-with? % "}"))
                                             lines))]
              (if ndjson-multi?
                (let [parsed (try
                               (mapv #(json-value (.parse json-parser ^String %)) lines)
                               (catch RuntimeException _ nil))]
                  (when (and (seq parsed) (every? map? parsed))
                    (parse-mrf-entry-list parsed)))
                (when (or (and (str/starts-with? trimmed "{") (str/ends-with? trimmed "}"))
                          (and (str/starts-with? trimmed "[") (str/ends-with? trimmed "]")))
                  (let [single (try
                                 {:ok? true :val (json-value (.parse json-parser ^String trimmed))}
                                 (catch RuntimeException _ {:ok? false}))]
                    (when (:ok? single)
                      (let [v (:val single)]
                        (cond
                          (map? v) (parse-mrf-aggregate-map v)
                          (sequential? v) (parse-mrf-entry-list v)
                          :else nil)))))))))))

    (map? resp-or-doc)
    (parse-mrf-aggregate-map resp-or-doc)

    (sequential? resp-or-doc)
    (parse-mrf-entry-list resp-or-doc)

    :else nil))

(defn tier-stats!
  "Read tier statistics from the configured management origin."
  [opts]
  (admin-request! (assoc opts :method "GET" :path (:tier-stats paths))))

(defn ilm-expiry-status!
  "Fetch `GET /rustfs/admin/v5/expiryStatus?view=DETAIL`."
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :admin-endpoint admin-endpoint
                   :observation-route observation-route
                   :method "GET"
                   :path (:ilm-expiry-status paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn scrape-prometheus-metrics
  "Scrape Prometheus exposition text from `endpoint` at configurable `path`
  (default `\"/metrics\"`). Supports three auth modes:
    - `:bearer-token` -> sends `Authorization: Bearer <token>`
    - `:auth-mode :public` (or no credentials) -> unauthenticated HTTP GET
    - `:auth-mode :sigv4` (or when `:access-key` + `:secret-key` are supplied
      without `:bearer-token` and `:auth-mode` is not `:public`) -> SigV4 signed GET.
  Returns `{:status int :body string :headers map :ok? bool :path string}`."
  [{:keys [http endpoint path bearer-token auth-mode access-key secret-key region timeout-ms]
    :or {path "/metrics" region "us-east-1" timeout-ms 5000}}]
  (let [norm-path (if (str/starts-with? (str path) "/") (str path) (str "/" path))
        use-bearer? (not (str/blank? bearer-token))
        use-sigv4? (and (not use-bearer?)
                        (not= :public auth-mode)
                        (not (str/blank? access-key))
                        (not (str/blank? secret-key)))
        headers (cond-> {"accept" "text/plain; version=0.0.4, */*; q=0.1"}
                  use-bearer? (assoc "authorization" (str "Bearer " bearer-token)))
        resp (admin-request! {:http http
                              :endpoint endpoint
                              :method "GET"
                              :path norm-path
                              :headers headers
                              :access-key (when use-sigv4? access-key)
                              :secret-key (when use-sigv4? secret-key)
                              :region region
                              :timeout-ms timeout-ms})]
    (assoc resp
           :ok? (and (number? (:status resp)) (<= 200 (:status resp) 299))
           :path norm-path)))

(defn pool-entries [document]
  (cond
    (vector? document) document
    (vector? (get document "pools")) (get document "pools")))

(defn- positive-counter? [n]
  (and (number? n) (pos? n)))

(defn- normalize-status
  [v]
  (when (some? v)
    (let [s (str/trim (str v))]
      (when-not (str/blank? s)
        (str/lower-case s)))))

(defn movement-state
  "Interpret a documented movement status for the requested pool or rebalance ID.
  Normalizes status strings via `str/lower-case` so both PascalCase and
  lowercase RustFS responses parse identically."
  [mode identity document]
  (let [pools (pool-entries document)]
    (case mode
      :decommission
      (let [matches (filter #(and (number? identity) (number? (get % "id"))
                                  (== identity (get % "id"))) pools)
            pool (when (= 1 (count matches)) (first matches))
            details (get pool "decommissionInfo")
            status-lc (normalize-status (get pool "status"))
            pool-status-lc (normalize-status (get pool "poolStatus"))]
        (cond
          (or (true? (get details "failed"))
              (true? (get details "canceled"))
              (#{"failed" "stopped" "canceled" "cancelled"} status-lc)) :failed
          (and (#{"complete" "completed"} status-lc)
               (= "decommissioned" pool-status-lc)
               (true? (get details "complete"))
               (every? false? (map details ["failed" "canceled" "queued"]))
               (empty? (get details "queuedBuckets"))
               (positive-counter? (get details "objectsDecommissioned"))) :completed
          (or (#{"running" "started" "inprogress" "in_progress" "queued" "decommissioning"} status-lc)
              (= "decommissioning" pool-status-lc)) :active
          :else :unknown))

      :rebalance
      (let [statuses (mapv #(normalize-status (get % "status")) pools)
            moved? (fn [pool]
                     (some #(positive-counter? (get-in pool ["progress" %]))
                           ["objects" "versions" "bytes"]))]
        (cond
          (or (not (string? identity)) (str/blank? identity)
              (not= identity (get document "id")) (empty? pools)) :unknown
          (some #{"failed" "stopped"} statuses) :failed
          (some #{"running" "started" "inprogress" "in_progress" "queued"} statuses) :active
          (and (every? #(or (nil? %) (#{"completed" "complete" "none"} %)) statuses)
               (some #(and (#{"completed" "complete"} (normalize-status (get % "status")))
                           (moved? %))
                     pools)) :completed
          :else :unknown))

      :unknown)))

(defn- capability-proof-transient?
  [{:keys [status body]}]
  (or (= status 503)
      (and (= status 500)
           (str/includes? (str body) "requires a live fleet capability proof"))))

(defn- pool-inventory! [opts]
  (loop [rows [] seen #{} token nil revision nil]
    (let [path (str "/rustfs/admin/v5/pools?view=OPERATIONS"
                    (when token (str "&pageToken=" (encode-segment token))))
          page (required-json (json-request! opts "GET" path nil))
          etag (required-text page "snapshotEtag")
          next-token (not-empty (get page "nextPageToken"))
          entries (into rows (get page "pools"))]
      (when (or (and revision (not= etag revision)) (contains? seen next-token))
        (throw (ex-info "Pool inventory changed or repeated a page" {})))
      (if next-token
        (recur entries (conj seen next-token) next-token etag)
        (let [pools (vec (sort-by #(get % "poolIndex") entries))
              names (mapv #(required-text % "name") pools)]
          (when-not (and (seq pools) (every? #(re-matches #"pools/[a-f0-9]{64}" %) names)
                         (= (count pools) (count (set names)))
                         (every? true? (map-indexed #(== %1 (get %2 "poolIndex" -1)) pools)))
            (throw (ex-info "Invalid pool identities" {})))
          {:etag etag :pools pools :names names})))))

(defn- decommission-request [opts]
  (let [{:keys [etag names]} (pool-inventory! opts)
        pool (get names (:pool-id opts 0))]
    (when-not pool (throw (ex-info "No such pool" {})))
    [(str (:pool-decommission-start paths) "?requestId=" (random-uuid)) {:pools [pool] :etag etag}]))

(defn try-start-decommission! [opts]
  (let [[path body] (decommission-request opts)]
    (json-request! opts "POST" path body)))

(defn- start-movement! [opts path body]
  (let [deadline (+ (System/currentTimeMillis) (long (:budget-ms opts 90000)))]
    (loop [delay-ms 500]
      (let [resp (try
                   (json-request! (assoc opts :timeout-ms 60000) "POST" path body)
                   (catch java.net.http.HttpTimeoutException _
                     {:status 503 :body "client-timeout-awaiting-fleet-proof"}))]
        (cond
          (<= 200 (:status resp) 299) resp
          (and (capability-proof-transient? resp) (< (System/currentTimeMillis) deadline))
          (do (Thread/sleep delay-ms) (recur (min 2000 (* 2 delay-ms))))
          :else (throw (ex-info "Failed to start RustFS pool movement"
                                {:path path :status (:status resp) :body (:body resp)})))))))

(defn start-pool-decommission! [opts]
  (if (configured-historical? opts)
    (start-movement! opts (str (:pool-decommission-start historical-paths)
                               "?pool=" (long (:pool-id opts 0)) "&by-id=true") nil)
    (let [[path body] (decommission-request opts)
          resp (start-movement! opts path body)
          receipt (required-json resp)]
      (when-not (and (= (:pools body) (get receipt "pools"))
                     (re-matches #"decommissions/[0-9a-f]{64}" (required-text receipt "name")))
        (throw (ex-info "Unconfirmed decommission target" {})))
      resp)))

(defn start-pool-rebalance! [opts]
  (if (configured-historical? opts)
    (start-movement! opts (:rebalance-start historical-paths) nil)
    (let [resp (start-movement! opts (:rebalance-start paths) {})
          receipt (required-json resp)
          [_ id] (re-matches #"operations/rebalance-([a-zA-Z0-9_-]+)" (required-text receipt "name"))]
      (when-not (and id (boolean? (get receipt "done")) (not (contains? receipt "error")))
        (throw (ex-info "Unconfirmed rebalance operation" {})))
      (assoc resp :body (json/write-str (assoc receipt "id" id))))))

(defn rebalance-status! [opts]
  (json-request! opts "GET" (:rebalance-status paths) nil))

(defn stop-pool-rebalance! [opts]
  (if (configured-historical? opts)
    (json-request! opts "POST" (:rebalance-stop historical-paths) nil)
    (let [record (required-json (json-request! opts "GET" "/rustfs/admin/v5/rebalance" nil))
          name (required-text record "operation")]
      (when-not (re-matches #"operations/rebalance-[a-zA-Z0-9_-]+" name)
        (throw (ex-info "Not a rebalance operation" {})))
      (json-request! opts "POST" (str "/rustfs/admin/v5/" name ":cancel") {}))))

(defn- change-decommission! [opts action]
  (let [id (:pool-id opts 0)]
    (if (configured-historical? opts)
      (json-request! opts "POST" (str (historical-paths (keyword (str "pool-" action))) "?pool=" id "&by-id=true") nil)
      (let [pool (nth (:names (pool-inventory! opts)) id)
            path (str "/rustfs/admin/v5/decommissions?pool=" (encode-segment pool))
            results (required-json (json-request! opts "GET" path nil))
            [row :as rows] (get results "decommissions")
            name (required-text row "name")]
        (when-not (and (= 1 (count rows)) (not (seq (get results "nextPageToken")))
                       (= [pool] (get row "pools")) (re-matches #"decommissions/[0-9a-f]{64}" name))
          (throw (ex-info "Unconfirmed decommission identity" {})))
        (json-request! opts "POST" (str "/rustfs/admin/v5/" name ":" action)
                       {:etag (required-text row "etag") :requestId (str (random-uuid))})))))

(defn cancel-pool-decommission! [opts]
  (change-decommission! opts "cancel"))

(defn clear-pool-decommission! [opts]
  (change-decommission! opts "clear"))


(defn- observation [resp doc]
  (assoc resp :body (json/write-str doc)))

(defn- maintenance! [opts]
  (let [resp (json-request! opts "GET" "/rustfs/admin/v5/poolMaintenance?view=DETAIL" nil)
        doc (required-json resp)
        generation (parse-long (required-text doc "topologyGeneration"))]
    (when-not (and (= "poolMaintenance" (get doc "name")) generation
                   (boolean? (get doc "active")) (boolean? (get doc "pendingCommit"))
                   (seq (get doc "activePools"))
                   (== (count (get doc "activePools")) (get doc "activePoolCount" -1)))
      (throw (ex-info "Incomplete maintenance state" {})))
    (cond-> (with-meta (assoc doc "topologyGeneration" generation) {:response resp})
      (false? (get doc "pendingCommit")) (dissoc "pendingCommit"))))

(defn- candidate-config [inventory spec]
  (if (nil? spec)
    {:source "FILE"}
    (let [geometry #(select-keys % ["stripeWidth" "standardParity" "rrsParity"])
          policy (geometry (first (:pools inventory)))]
      (when-not (and (= 3 (count policy)) (every? #(= policy (geometry %)) (:pools inventory)))
        (throw (ex-info "Live pool stripe width or parity mismatch" {})))
      {:source "INLINE" :pools (mapv #(assoc policy "endpoints" [%]) (str/split spec #"\s+"))})))

(defn- checked-window! [opts trace]
  (let [window (maintenance! opts)
        entered (::entered (meta trace))]
    (when-not (and (true? (get window "active")) (nil? (get window "pendingCommit"))
                   (= (required-text entered "maintenanceId") (get window "maintenanceId")))
      (throw (ex-info "Maintenance window changed" {})))
    window))

(defn- open-window! [opts trace mode]
  (let [window (maintenance! opts)
        inventory (pool-inventory! opts)]
    (when (or (get window "active") (get window "pendingCommit"))
      (throw (ex-info "Refusing to take over maintenance" {})))
    (let [resp (json-request! opts "POST" (:pool-maintenance-enter paths)
                              {:mode (str/upper-case mode) :reason "Jepsen expansion validation"
                               :pools (:names inventory) :etag (required-text window "etag")
                               :requestId (str (random-uuid))})]
      (if-let [receipt (response-json resp)]
        (let [entered (maintenance! opts)]
          (when-not (= (required-text receipt "maintenanceId") (get entered "maintenanceId"))
            (throw (ex-info "Unexpected maintenance window" {})))
          (alter-meta! trace assoc ::entered entered ::approved nil ::submitted nil)
          (observation resp entered))
        resp))))

(defn- validate-pool-config! [opts trace route spec]
  (let [preflight? (= route :pool-preflight)
        window (when preflight? (checked-window! opts trace))
        inventory (pool-inventory! opts)
        config (candidate-config inventory spec)
        payload (cond-> {:config config}
                  preflight? (assoc :maintenanceId (get window "maintenanceId") :etag (:etag inventory)))
        _ (when preflight? (alter-meta! trace dissoc ::approved ::submitted))
        resp (json-request! opts "POST" (paths route) payload)
        result (response-json resp)]
    (if (and preflight? result)
      (let [approved (and (true? (get result "valid")) (= [] (get result "issues"))
                          (true? (get result "maintenanceActive"))
                          (seq (get result "candidateVolumes"))
                          (= (:etag inventory) (get result "etag"))
                          (not (str/blank? (get result "planId"))))]
        (when approved
          (alter-meta! trace assoc ::approved {:spec spec :plan result :window window}))
        (observation resp (assoc (dissoc result "planId") "ready" approved "readyForHotReload" approved)))
      resp)))

(defn- persisted-topology? [opts after peer]
  ;; Never forward credentials to an endpoint learned from the response.
  (let [target (if (true? (get peer "isLocal"))
                 opts
                 (let [host (get peer "endpoint")
                       known (filter #(or (= host %) (= host (.getRawAuthority (URI/create %))))
                                     (:pool-endpoints opts))]
                   (when-not (= 1 (count known))
                     (throw (ex-info "Cannot bind peer to a configured Jepsen node" {})))
                   (-> opts (dissoc :admin-endpoint) (assoc :endpoint (first known)))))
        live (if (true? (get peer "isLocal")) after (maintenance! target))
        file (required-json (json-request! target "POST" (:pool-config-check paths) {:config {:source "FILE"}}))]
    (and (= (get after "deploymentId") (get live "deploymentId"))
         (= (get after "activeVolumes") (get live "activeVolumes") (get file "candidateVolumes"))
         (true? (get file "valid")) (= [] (get file "issues")) (= [] (get file "changes")))))

(defn- reload-evidence [opts before after]
  (let [generation (get after "topologyGeneration")
        previous (get before "topologyGeneration")
        old (get before "activePoolCount")
        size (get after "activePoolCount")
        peers (mapv (fn [peer]
                      (let [revision (parse-long (required-text peer "topologyGeneration"))]
                        {"isLocal" (get peer "isLocal") "generation" revision
                         "success" (and (true? (get peer "reachable")) (false? (get peer "maintenanceActive"))
                                        (== revision generation))
                         "configPersistedVerified" (persisted-topology? opts after peer)}))
                    (get after "peers"))]
    (when-not (and (false? (get after "active")) (false? (get after "configLocked"))
                   (nil? (get after "pendingCommit"))
                   (= (required-text before "deploymentId") (get after "deploymentId"))
                   (number? (get before "processPid")) (seq peers)
                   (every? #(true? (get % "configPersistedVerified")) peers)
                   (= 1 (count (filter #(true? (get % "isLocal")) peers))))
      (throw (ex-info "Pool reload not observed on the deployment" {})))
    (assoc after "previousGeneration" previous "newGeneration" generation
           "previousPoolCount" old "newPoolCount" size "reloaded" (> generation previous)
           "transitionKind" (cond (< old size) "expand" (> old size) "decommission" :else "noop")
           "zeroDowntime" (= (get before "processPid") (get after "processPid"))
           "configPersistedVerified" (and (true? (get after "configFileExists"))
                                          (every? #(true? (get % "configPersistedVerified")) peers))
           "maintenanceExited" (false? (get after "active")) "aborted" false "peerResults" peers)))

(defn- submit-reload! [opts trace spec]
  (let [{:keys [plan window] approved-spec :spec} (::approved (meta trace))
        previous (::submitted (meta trace))
        before (if previous (maintenance! opts) (checked-window! opts trace))
        volumes (get plan "candidateVolumes")]
    (when-not (and plan (or (= spec approved-spec)
                            (and previous spec (= volumes (str/split spec #"\s+"))))
                   (or previous (= (get window "maintenanceId") (get before "maintenanceId"))))
      (throw (ex-info "No approved plan for this configuration" {})))
    (let [payload (or previous {:planId (required-text plan "planId") :etag (required-text plan "etag")
                                :maintenanceId (required-text window "maintenanceId") :requestId (str (random-uuid))})
          expected (str "operations/reload-pools-" (:requestId payload))
          deadline (+ (System/nanoTime) 180000000000)]
      (alter-meta! trace assoc ::submitted payload)
      (loop [resp (json-request! opts "POST" (:pool-reload paths) payload)]
        (let [doc (response-json resp)]
          (cond
            (nil? doc) resp
            (not= expected (get doc "name")) (throw (ex-info "Wrong pool operation" {}))
            (and (false? (get doc "done")) (< (System/nanoTime) deadline))
            (do (Thread/sleep 500) (recur (json-request! opts "GET" (str "/rustfs/admin/v5/" expected) nil)))
            (and (true? (get doc "done")) (not (contains? doc "error"))
                 (= "SUCCEEDED" (get-in doc ["metadata" "state"]))
                 (= "storage" (get-in doc ["response" "name"])))
            (let [after (maintenance! opts)]
              (when-not (and (= volumes (get after "activeVolumes"))
                             (= (mapv #(get % "setCount") (get after "activePools")) (get-in doc ["response" "totalSets"]))
                             (= (mapv #(get % "drivesPerSet") (get after "activePools")) (get-in doc ["response" "totalDrivesPerSet"])))
                (throw (ex-info "Serving topology differs from the approved plan" {})))
              (observation resp (reload-evidence opts before after)))
            :else (throw (ex-info "Pool operation not confirmed" {:operation expected}))))))))

(defn- abort-window! [opts trace]
  (let [window (checked-window! opts trace)
        resp (json-request! opts "POST" (:pool-maintenance-exit paths)
                            {:maintenanceId (get window "maintenanceId") :etag (required-text window "etag")
                             :requestId (str (random-uuid))})]
    (if-let [receipt (response-json resp)]
      (let [live (maintenance! opts)]
        (when-not (and (false? (get receipt "active")) (false? (get live "active"))
                       (= (get window "topologyGeneration") (get live "topologyGeneration"))
                       (= (get window "activeVolumes") (get live "activeVolumes")))
          (throw (ex-info "Abort did not preserve topology" {})))
        (observation resp (assoc live "aborted" true "maintenanceExited" true)))
      resp)))

(defn reject-unplanned-reload!
  "Confirm the server rejects an apply without an approved plan and leaves the window unchanged."
  [opts trace]
  (when (::approved (meta trace))
    (throw (ex-info "Unexpectedly obtained approval for a negative case" {})))
  (let [window (checked-window! opts trace)
        resp (json-request! opts "POST" (:pool-reload paths)
                            {:maintenanceId (get window "maintenanceId") :etag (:etag (pool-inventory! opts))
                             :requestId (str (random-uuid))})
        after (checked-window! opts trace)]
    (when-not (and (= 400 (:status resp))
                   (= "INVALID_REQUEST" (get-in (parse-json-body resp) ["error" "details" 0 "reason"]))
                   (= (select-keys window ["topologyGeneration" "activeVolumes" "etag"])
                      (select-keys after ["topologyGeneration" "activeVolumes" "etag"])))
      (throw (ex-info "Unplanned reload did not fail safely" {:status (:status resp)})))
    (assoc resp :unplanned-reload-rejected? true)))

(defn pool-request!
  "Keep the validated plan and its replay ID local to one expansion trace."
  [opts trace route body]
  (let [request (parse-json-body body)
        spec (get request "volumesSpec")]
    (if (configured-historical? opts)
      (admin-request! (assoc opts :method (if body "POST" "GET") :path (historical-paths route)
                             :body body :headers (if body {"content-type" "application/json"} {})))
      (case route
        :pool-maintenance-status (let [live (maintenance! opts)] (observation (:response (meta live)) live))
        :pool-maintenance-enter (open-window! opts trace (get request "mode"))
        (:pool-config-check :pool-preflight) (validate-pool-config! opts trace route spec)
        :pool-maintenance-exit (if (false? (get request "apply"))
                                 (abort-window! opts trace)
                                 (submit-reload! opts trace spec))
        :pool-reload (submit-reload! opts trace spec)))))


(defn health-cluster!
  "Probe `/minio/health/cluster` (or `/minio/health/cluster/read` when `:read? true`)."
  [{:keys [http endpoint read? timeout-ms]
    :or {read? false timeout-ms 5000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :method "GET"
                   :path (if read? (:health-cluster-read paths) (:health-cluster paths))
                   :timeout-ms timeout-ms}))

(defn- held-unverified-legacy-item?
  [item]
  (when (map? item)
    (let [fields [(get item "state") (get item "status") (get item "reason")
                  (get item "classification") (get item "disposition")]]
      (boolean (some #(and (some? %)
                           (str/includes? (str/lower-case (str %)) "held_unverified_legacy"))
                     fields)))))

(defn extract-held-unverified-legacy-count
  "Extract the count of `held_unverified_legacy` MRF responsibilities from
  `/rustfs/admin/v5/healResponsibilities?view=DETAIL` or `/v4/heal/mrf/cluster`.
  Returns `nil` when the response is incomplete or has no exact legacy count."
  [resp-or-doc]
  (let [doc (cond
              (and (map? resp-or-doc) (contains? resp-or-doc :status))
              (response-json resp-or-doc)
              (map? resp-or-doc) resp-or-doc
              :else nil)]
    (when (and (map? doc) (not (false? (get doc "pageComplete"))) (nil? (get doc "nextCursor")))
      (let [top-direct (first-opt-long doc ["held_unverified_legacy" "heldUnverifiedLegacy"])
            nodes (get doc "nodes")
            node-counts (when (sequential? nodes)
                          (mapv (fn [node]
                                  (when (map? node)
                                    (let [reply (get node "reply")
                                          summary (or (get reply "summary") (get node "summary") reply)
                                          resps (or (get-in reply ["snapshot" "responsibilities"])
                                                    (get reply "responsibilities"))
                                          direct (when (map? summary)
                                                   (first-opt-long summary ["held_unverified_legacy" "heldUnverifiedLegacy"]))]
                                      (cond
                                        (some? direct) direct
                                        (sequential? resps) (count (filter held-unverified-legacy-item? resps))))))
                                nodes))
            snap-resps (cond
                         (sequential? (get-in doc ["snapshot" "responsibilities"]))
                         (get-in doc ["snapshot" "responsibilities"])
                         (sequential? (get doc "responsibilities"))
                         (get doc "responsibilities")
                         :else nil)
            resp-count (when (some? snap-resps)
                         (count (filter held-unverified-legacy-item? snap-resps)))
            nodes-sum (when (and (seq node-counts) (every? some? node-counts)) (reduce + 0 node-counts))]
        (cond
          (some? top-direct) top-direct
          (and (some? nodes-sum) (some? resp-count)) (max nodes-sum resp-count)
          (some? nodes-sum) nodes-sum
          (some? resp-count) resp-count
          :else nil)))))

(defn s3-tables-create-namespace!
  [{:keys [http endpoint prefix namespace access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (let [path (str "/iceberg/v1/" (encode-segment prefix) "/namespaces")
        body (format "{\"namespace\":[\"%s\"]}" (json-escape namespace))]
    (admin-request! {:http http :endpoint endpoint :method "POST" :path path
                     :body body :headers {"content-type" "application/json"}
                     :access-key access-key :secret-key secret-key :timeout-ms timeout-ms})))

(defn s3-tables-create-table!
  [{:keys [http endpoint prefix namespace table access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (let [path (str "/iceberg/v1/" (encode-segment prefix) "/namespaces/" (encode-segment namespace) "/tables")
        body (format "{\"name\":\"%s\",\"schema\":{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"long\"}]}}"
                     (json-escape table))]
    (admin-request! {:http http :endpoint endpoint :method "POST" :path path
                     :body body :headers {"content-type" "application/json"}
                     :access-key access-key :secret-key secret-key :timeout-ms timeout-ms})))

(defn s3-tables-rename-table!
  [{:keys [http endpoint prefix src-ns src-table dst-ns dst-table access-key secret-key timeout-ms]
    :or {timeout-ms 10000}}]
  (let [path (str "/iceberg/v1/" (encode-segment prefix) "/tables/rename")
        body (format "{\"source\":{\"namespace\":[\"%s\"],\"name\":\"%s\"},\"destination\":{\"namespace\":[\"%s\"],\"name\":\"%s\"}}"
                     (json-escape src-ns) (json-escape src-table)
                     (json-escape dst-ns) (json-escape dst-table))]
    (admin-request! {:http http :endpoint endpoint :method "POST" :path path
                     :body body :headers {"content-type" "application/json"}
                     :access-key access-key :secret-key secret-key :timeout-ms timeout-ms})))

(defn s3-tables-list-tables!
  [{:keys [http endpoint prefix namespace access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (let [path (str "/iceberg/v1/" (encode-segment prefix) "/namespaces/" (encode-segment namespace) "/tables")]
    (admin-request! {:http http :endpoint endpoint :method "GET" :path path
                     :access-key access-key :secret-key secret-key :timeout-ms timeout-ms})))

(defn s3-tables-load-table!
  [{:keys [http endpoint prefix namespace table access-key secret-key timeout-ms]
    :or {timeout-ms 5000}}]
  (let [path (str "/iceberg/v1/" (encode-segment prefix) "/namespaces/" (encode-segment namespace) "/tables/" (encode-segment table))]
    (admin-request! {:http http :endpoint endpoint :method "GET" :path path
                     :access-key access-key :secret-key secret-key :timeout-ms timeout-ms})))

(defn bucket-settings-permission-checks
  "Build the 8-check advisory permissions batch issued by the bundled RustFS
  Console when opening Bucket Settings (`rustfs/rustfs#10673`)."
  ([bucket]
   (bucket-settings-permission-checks bucket "s3:PutBucketCORS"))
  ([bucket cors-action]
   [{"id" "0" "action" "s3:PutBucketPolicy" "bucket" bucket "authType" "REST-HEADER"}
    {"id" "1" "action" "s3:DeleteBucketPolicy" "bucket" bucket "authType" "REST-HEADER"}
    {"id" "2" "action" "s3:PutBucketEncryption" "bucket" bucket "authType" "REST-HEADER"}
    {"id" "3" "action" cors-action "bucket" bucket "authType" "REST-HEADER"}
    {"id" "4" "action" "s3:PutBucketTagging" "bucket" bucket "authType" "REST-HEADER"}
    {"id" "5" "action" "s3:PutBucketVersioning" "bucket" bucket "authType" "REST-HEADER"}
    {"id" "6" "action" "admin:SetBucketQuota"}
    {"id" "7" "action" "s3:PutBucketObjectLockConfiguration" "bucket" bucket "authType" "REST-HEADER"}]))

(defn query-account-permissions!
  "Invoke `POST /rustfs/admin/v5/account:checkPermissions` with an ordered vector of
  advisory permission check maps."
  [{:keys [http endpoint admin-endpoint observation-route checks access-key secret-key session-token timeout-ms]
    :or {timeout-ms 10000}}]
  (let [check-json (fn [item]
                     (str "{"
                          (str/join
                           ","
                           (keep (fn [[k prop]]
                                   (when-some [v (or (get item prop) (get item k))]
                                     (format "\"%s\":\"%s\"" prop (json-escape (str v)))))
                                 [[:id "id"]
                                  [:action "action"]
                                  [:bucket "bucket"]
                                  [:object "object"]
                                  [:version-id "versionId"]
                                  [:key-id "keyId"]
                                  [:prefix "prefix"]
                                  [:auth-type "authType"]]))
                          "}"))
        body (str "{\"checks\":[" (str/join "," (map check-json checks)) "]}")]
    (admin-request! {:http http
                     :endpoint endpoint
                     :admin-endpoint admin-endpoint
                     :observation-route observation-route
                     :method "POST"
                     :path (:account-permissions paths)
                     :body body
                     :headers (cond-> {"content-type" "application/json"}
                                (seq session-token) (assoc "x-amz-security-token" session-token))
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))


;; ---------------------------------------------------------------------------
;; S3 Express Runtime Capabilities, Pool Listing & IAM User / Policy Admin v3
;; ---------------------------------------------------------------------------

(defn- management-origin
  "Route management-capable v3/v4 calls (`runtime-capabilities!`, IAM user/policy
  helpers) to `:admin-endpoint` or `(:port observation-route)` when provided and
  not targeting a historical node, falling back to `endpoint` otherwise."
  [endpoint admin-endpoint route]
  (let [uri (URI/create endpoint)]
    (cond
      (historical-node? uri route) endpoint
      admin-endpoint admin-endpoint
      (:port route)
      (do
        (when-not (and (.getHost uri) (nil? (.getUserInfo uri))
                       (nil? (.getQuery uri)) (nil? (.getFragment uri))
                       (#{"" "/"} (.getPath uri)))
          (throw (ex-info "Expected a node origin or an explicit admin endpoint" {})))
        (let [port (:port route)]
          (when (= port (.getPort uri))
            (throw (ex-info "Management and S3 ports must be different" {})))
          (str (URI. (.getScheme uri) nil (.getHost uri) port nil nil nil))))
      :else endpoint)))

(defn runtime-capabilities!
  "Fetch `GET /rustfs/admin/v4/runtime/capabilities`."
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key timeout-ms]
    :or {timeout-ms 10000}}]
  (admin-request! {:http http
                   :endpoint (management-origin endpoint admin-endpoint observation-route)
                   :method "GET"
                   :path (:runtime-capabilities paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn parse-s3-express-capabilities
  "Parse the `s3_express` capability block from a `/rustfs/admin/v4/runtime/capabilities`
  response map or decoded JSON document. Returns `nil` if unavailable or malformed."
  [resp-or-doc]
  (let [doc (cond
              (and (map? resp-or-doc) (contains? resp-or-doc :status))
              (response-json resp-or-doc)
              (map? resp-or-doc) resp-or-doc
              :else nil)
        ex (when (map? doc) (get doc "s3_express"))]
    (when (map? ex)
      {:contract-version (when-let [v (get ex "contract_version")] (long v))
       :directory-read-v1 (boolean (get ex "directory_read_v1"))
       :directory-write-v1 (boolean (get ex "directory_write_v1"))
       :available-zones (vec (or (get ex "available_zones") []))
       :zones (vec (or (get ex "zones") []))
       :status (get ex "status")})))

(defn list-pools!
  "Fetch `GET /rustfs/admin/v5/pools?view=DETAIL` (or legacy `/rustfs/admin/v3/pools/list`)."
  [{:keys [http endpoint admin-endpoint observation-route access-key secret-key timeout-ms]
    :or {timeout-ms 10000}}]
  (admin-request! {:http http
                   :endpoint endpoint
                   :admin-endpoint admin-endpoint
                   :observation-route observation-route
                   :method "GET"
                   :path (:pools-list paths)
                   :access-key access-key
                   :secret-key secret-key
                   :timeout-ms timeout-ms}))

(defn add-user!
  "Create or update a non-root IAM user via `PUT /rustfs/admin/v3/add-user?accessKey=<ak>`
  with plain JSON `{\"secretKey\":\"...\",\"status\":\"enabled\"}` (per RustFS Admin v3 contract)."
  [{:keys [http endpoint admin-endpoint observation-route user-access-key user-secret-key status access-key secret-key timeout-ms]
    :or {status "enabled" timeout-ms 10000}}]
  (let [path (str (:add-user paths) "?accessKey=" (encode-segment user-access-key))
        body (format "{\"secretKey\":\"%s\",\"status\":\"%s\"}"
                     (json-escape user-secret-key)
                     (json-escape status))]
    (admin-request! {:http http
                     :endpoint (management-origin endpoint admin-endpoint observation-route)
                     :method "PUT"
                     :path path
                     :body body
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn set-user-status!
  "Enable or disable an IAM user via `PUT /rustfs/admin/v3/set-user-status?accessKey=<ak>&status=<status>`.
  Disabling a user immediately triggers cluster-wide S3 Express session revocation in RustFS."
  [{:keys [http endpoint admin-endpoint observation-route user-access-key status access-key secret-key timeout-ms]
    :or {timeout-ms 10000}}]
  (let [path (str (:set-user-status paths)
                  "?accessKey=" (encode-segment user-access-key)
                  "&status=" (encode-segment status))]
    (admin-request! {:http http
                     :endpoint (management-origin endpoint admin-endpoint observation-route)
                     :method "PUT"
                     :path path
                     :body ""
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn add-canned-policy!
  "Create or update a named IAM canned policy via `PUT /rustfs/admin/v3/add-canned-policy?name=<name>`."
  [{:keys [http endpoint admin-endpoint observation-route policy-name policy-json access-key secret-key timeout-ms]
    :or {timeout-ms 10000}}]
  (let [path (str (:add-canned-policy paths) "?name=" (encode-segment policy-name))]
    (admin-request! {:http http
                     :endpoint (management-origin endpoint admin-endpoint observation-route)
                     :method "PUT"
                     :path path
                     :body (str policy-json)
                     :headers {"content-type" "application/json"}
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))

(defn set-user-policy!
  "Attach a named canned policy to an IAM user via
  `PUT /rustfs/admin/v3/set-user-or-group-policy?policyName=<name>&userOrGroup=<ak>&isGroup=false`."
  [{:keys [http endpoint admin-endpoint observation-route policy-name user-access-key access-key secret-key timeout-ms]
    :or {timeout-ms 10000}}]
  (let [path (str (:set-user-or-group-policy paths)
                  "?policyName=" (encode-segment policy-name)
                  "&userOrGroup=" (encode-segment user-access-key)
                  "&isGroup=false")]
    (admin-request! {:http http
                     :endpoint (management-origin endpoint admin-endpoint observation-route)
                     :method "PUT"
                     :path path
                     :body ""
                     :access-key access-key
                     :secret-key secret-key
                     :timeout-ms timeout-ms})))
