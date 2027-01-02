(ns rustfs.jepsen.s3-express
  "Dedicated AWS S3 Express One Zone (Directory Buckets) client for RustFS
  Jepsen consistency and fault-injection workloads.

  Key invariants:
    1. Strictly single-attempt HTTP transport (`max-attempts = 1`, automatic
       retries and redirects disabled) so dropped responses and 5xx errors stay
       `:info` indeterminate for Knossos/Elle rather than being masked by
       transport retries.
    2. Full virtual-host zonal addressing (`<bucket>.s3express-<zone-id>.<region>.<domain>`)
       and regional control addressing (`s3express-control.<region>.<domain>`),
       plus custom-endpoint mode for local/Spot clusters that sends the exact
       virtual-host `Host` header and signs SigV4 `s3express` over that `Host`.
    3. Native `CreateSession` (`ReadWrite`/`ReadOnly`) returning all 4 fields,
       an auto-refresh session client, and a fixed-stale-credential client that
       never refreshes (for expiry/revocation tests).
    4. Native `PutObject` with `x-amz-write-offset-bytes`, native `RenameObject`
       (`PUT /<dest>?renameObject` with `x-amz-rename-source`, all 8 conditional
       headers, and `x-amz-client-token`), single-page `ListObjectsV2`, `GetObject`,
       `HeadObject`, and conditional `DeleteObject` (`x-amz-if-match-size`,
       `x-amz-if-match-last-modified-time`).
    5. Strict secret redaction: never log or embed session tokens, secret keys,
       or SigV4 signatures into Jepsen history, EDN outputs, or error payloads."
  (:require [clojure.string :as str]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.io ByteArrayInputStream IOException]
           [java.net ConnectException SocketTimeoutException URI UnknownHostException]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.time Instant ZoneOffset ZonedDateTime]
           [java.time.format DateTimeFormatter]
           [java.util Base64]
           [javax.crypto Mac]
           [javax.crypto.spec SecretKeySpec]
           [javax.xml.parsers DocumentBuilderFactory]
           [org.apache.http Header HttpEntity HttpResponse NoHttpResponseException]
           [org.apache.http.client HttpRequestRetryHandler]
           [org.apache.http.client.config RequestConfig]
           [org.apache.http.client.methods
            CloseableHttpResponse
            HttpDelete
            HttpGet
            HttpHead
            HttpPost
            HttpPut
            HttpRequestBase]
           [org.apache.http.entity ByteArrayEntity]
           [org.apache.http.impl.client CloseableHttpClient HttpClients]
           [org.apache.http.util EntityUtils]
           [org.w3c.dom Document Element Node NodeList]))

;; ---------------------------------------------------------------------------
;; Constants & Date Formatters
;; ---------------------------------------------------------------------------

(def ^:private amz-date-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd'T'HHmmss'Z'"))

(def ^:private date-stamp-fmt
  (DateTimeFormatter/ofPattern "yyyyMMdd"))

(def ^:private http-date-fmt
  DateTimeFormatter/RFC_1123_DATE_TIME)

(def default-domain "amazonaws.com")
(def default-region "us-east-1")
(def default-account-id "123456789012")
(def default-zone-id "use1-az4")
(def default-foreign-zone-id "use1-az5")
(def default-session-ttl-ms (* 5 60 1000))
(def default-refresh-margin-ms (* 30 1000))

;; ---------------------------------------------------------------------------
;; CRC64/NVME Checksum (AWS S3 Express Standard)
;; ---------------------------------------------------------------------------

(def ^:private crc64nvme-poly
  (Long/parseUnsignedLong "9a6c9329ac4bc9b5" 16))

(def ^:private crc64nvme-table
  (let [tbl (long-array 256)
        poly (long crc64nvme-poly)]
    (dotimes [i 256]
      (let [v (loop [crc (long i)
                     bit 0]
                (if (< bit 8)
                  (if (not= 0 (bit-and crc 1))
                    (recur (bit-xor (unsigned-bit-shift-right crc 1) poly) (inc bit))
                    (recur (unsigned-bit-shift-right crc 1) (inc bit)))
                  crc))]
        (aset tbl i v)))
    tbl))

(defn crc64nvme-long
  "Compute IEEE/NVMe CRC-64/NVME (reflected poly `0x9a6c9329ac4bc9b5`,
  init `0xffffffffffffffff`, xorout `0xffffffffffffffff`) over bytes or string."
  ^long [data]
  (let [^bytes bs (if (bytes? data)
                    data
                    (.getBytes (str (or data "")) StandardCharsets/UTF_8))
        ^longs tbl crc64nvme-table
        n (alength bs)]
    (loop [i 0
           crc -1]
      (if (< i n)
        (let [idx (int (bit-and (bit-xor crc (long (aget bs i))) 0xff))
              next-crc (bit-xor (unsigned-bit-shift-right crc 8)
                                (aget tbl idx))]
          (recur (inc i) next-crc))
        (bit-xor crc -1)))))

(defn crc64nvme-base64
  "Compute Base64-encoded big-endian 8-byte CRC64NVME checksum matching AWS S3
  `x-amz-checksum-crc64nvme`."
  ^String [data]
  (let [v (crc64nvme-long data)
        buf (byte-array 8)]
    (dotimes [i 8]
      (let [shift (* (- 7 i) 8)]
        (aset-byte buf i (unchecked-byte (bit-and (unsigned-bit-shift-right v shift) 0xff)))))
    (.encodeToString (Base64/getEncoder) buf)))

;; ---------------------------------------------------------------------------
;; Strict Secret Redaction & Leakage Detection
;; ---------------------------------------------------------------------------

(def ^:private sensitive-key-names
  #{"secret-access-key" "secretaccesskey" "secret_access_key"
    "session-token" "sessiontoken" "session_token"
    "secret-key" "secretkey" "secret_key"
    "x-amz-s3session-token" "x-amz-security-token"
    "authorization" "aws-secret" "private-key"})

(def ^:private secret-regexes
  [[#"(?i)(Signature=)[0-9a-f]{16,}" "$1[REDACTED]"]
   [#"(?i)(X-Amz-Signature=)[^&\s\"',}]+" "$1[REDACTED]"]
   [#"(?i)(X-Amz-S3session-Token[=:]\s*)[^&\s\"',}]+" "$1[REDACTED]"]
   [#"(?i)(X-Amz-Security-Token[=:]\s*)[^&\s\"',}]+" "$1[REDACTED]"]
   [#"(?i)(<SecretAccessKey>)[^<]*(</SecretAccessKey>)" "$1[REDACTED]$2"]
   [#"(?i)(<SessionToken>)[^<]*(</SessionToken>)" "$1[REDACTED]$2"]
   [#"(?i)(Credential=)[^/,\s\"']+" "$1[REDACTED]"]])

(defn redact-string
  "Scrub SigV4 signatures, session tokens, credentials, and any explicit runtime
  `secret-literals` from string `s`."
  ([s] (redact-string s nil))
  ([s secret-literals]
   (when (some? s)
     (let [base (reduce (fn [acc [re repl]] (str/replace acc re repl))
                        (str s)
                        secret-regexes)]
       (reduce (fn [acc lit]
                 (if (and (string? lit) (>= (count lit) 4))
                   (str/replace acc lit "[REDACTED]")
                   acc))
               base
               (remove nil? secret-literals))))))

(defn- sensitive-map-key?
  [k]
  (let [n (str/lower-case (if (keyword? k) (name k) (str k)))]
    (contains? sensitive-key-names n)))

(defn redact-data
  "Recursively sanitize any Clojure data structure before attaching it to a
  Jepsen history op, error field, or log line."
  ([x] (redact-data x nil))
  ([x secret-literals]
   (cond
     (string? x) (redact-string x secret-literals)
     (map? x) (into (empty x)
                    (map (fn [[k v]]
                           [k (if (sensitive-map-key? k)
                                "[REDACTED]"
                                (redact-data v secret-literals))]))
                    x)
     (vector? x) (mapv #(redact-data % secret-literals) x)
     (set? x) (into #{} (map #(redact-data % secret-literals)) x)
     (sequential? x) (doall (map #(redact-data % secret-literals) x))
     :else x)))

(defn session-fingerprint
  "Compute an irreversible, non-secret 12-hex-character SHA-256 prefix for
  correlating sessions in Jepsen history without ever exposing the raw token."
  [session-token]
  (when (and (string? session-token) (not (str/blank? session-token)))
    (subs (s3/sha256-hex session-token) 0 12)))

(defn summarize-session
  "Convert a raw session credentials map into a strictly non-secret metadata
  summary safe for Jepsen history and logs."
  [{:keys [access-key-id secret-access-key session-token expiration expiration-ms
           mode bucket zone-id issuer-node issued-at-ms encryption kms-key-id]}]
  (let [has-all-4? (boolean (and (string? access-key-id) (not (str/blank? access-key-id))
                                 (string? secret-access-key) (not (str/blank? secret-access-key))
                                 (string? session-token) (not (str/blank? session-token))
                                 (or (instance? Instant expiration) (number? expiration-ms))))
        exp-ms (or expiration-ms (when (instance? Instant expiration) (.toEpochMilli ^Instant expiration)))
        exp-iso (cond
                  (instance? Instant expiration) (str expiration)
                  (number? exp-ms) (str (Instant/ofEpochMilli (long exp-ms)))
                  :else nil)]
    {:session-fingerprint (session-fingerprint session-token)
     :mode mode
     :bucket bucket
     :zone-id zone-id
     :issuer-node issuer-node
     :issued-at-ms issued-at-ms
     :expiration-ms exp-ms
     :expiration-iso exp-iso
     :has-all-4-fields? has-all-4?
     :encryption encryption
     :kms-key-id kms-key-id}))

(defn find-secret-leaks
  "Scan any Clojure data structure (such as a full Jepsen history) for
  unredacted secrets, raw session tokens, secret keys, or SigV4 signatures.
  Returns a vector of leak descriptors (empty vector means clean)."
  ([data] (find-secret-leaks data nil))
  ([data known-secrets]
   (let [literals (vec (filter #(and (string? %) (>= (count %) 6)) known-secrets))
         leaks (atom [])]
     (letfn [(walk [path x]
               (cond
                 (string? x)
                 (do
                   (when (some #(and (not= "[REDACTED]" %) (str/includes? x %)) literals)
                     (swap! leaks conj {:path path :reason :literal-secret-exposed}))
                   (when (or (re-find #"(?i)Signature=[0-9a-f]{32,}" x)
                             (re-find #"(?i)<SecretAccessKey>(?!\[REDACTED\])[^<]+</SecretAccessKey>" x)
                             (re-find #"(?i)<SessionToken>(?!\[REDACTED\])[^<]+</SessionToken>" x)
                             (re-find #"(?i)x-amz-s3session-token[=:]\s*(?!\[REDACTED\])\S+" x))
                     (swap! leaks conj {:path path :reason :credential-pattern-exposed})))

                 (map? x)
                 (doseq [[k v] x]
                   (when (and (sensitive-map-key? k)
                              (some? v)
                              (not= "[REDACTED]" v))
                     (swap! leaks conj {:path (conj path k) :reason :unredacted-sensitive-key}))
                   (walk (conj path k) v))

                 (sequential? x)
                 (doseq [[idx item] (map-indexed vector x)]
                   (walk (conj path idx) item))

                 (set? x)
                 (doseq [item x]
                   (walk (conj path :set-elem) item))))]
       (walk [] data)
       @leaks))))

;; ---------------------------------------------------------------------------
;; Directory Bucket Naming & Virtual-Host / Control-Plane Endpoints
;; ---------------------------------------------------------------------------

(defn directory-bucket-name
  "Format an AWS S3 Express directory bucket name `<base>--<zone-id>--x-s3`."
  [base zone-id]
  (let [clean-base (-> (str base)
                       str/lower-case
                       (str/replace #"[^a-z0-9-]" "-")
                       (str/replace #"-{2,}" "-")
                       (str/replace #"^-+|-+$" ""))
        clean-zone (-> (str zone-id) str/lower-case str/trim)]
    (when (or (str/blank? clean-base) (str/blank? clean-zone))
      (throw (ex-info "Directory bucket base and zone-id must be non-empty."
                      {:base base :zone-id zone-id})))
    (let [suffix (str "--" clean-zone "--x-s3")
          max-base (- 63 (count suffix))
          trimmed (if (> (count clean-base) max-base)
                    (str/replace (subs clean-base 0 max-base) #"-+$" "")
                    clean-base)]
      (str trimmed suffix))))

(defn parse-directory-bucket
  "Parse `<base>--<zone-id>--x-s3` into `{:base ... :zone-id ...}`, or `nil`
  when `bucket` does not follow the directory bucket suffix convention."
  [bucket]
  (when (and (string? bucket) (<= 3 (count bucket) 63))
    (when-let [[_ base zone-id]
               (re-matches #"^([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)--([a-z0-9]+-[a-z0-9]+|[a-z0-9]+)--x-s3$" bucket)]
      {:base base :zone-id zone-id :bucket bucket})))

(defn zonal-host
  "Build the virtual-host zonal endpoint host:
  `<bucket>.s3express-<zone-id>.<region>.<domain>`."
  ([bucket zone-id]
   (zonal-host bucket zone-id default-region default-domain))
  ([bucket zone-id region domain]
   (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)))]
     (when (str/blank? (str resolved-zone))
       (throw (ex-info "Cannot build zonal host without zone-id." {:bucket bucket})))
     (str bucket ".s3express-" resolved-zone "." (or region default-region) "." (or domain default-domain)))))

(defn regional-control-host
  "Build the regional control-plane endpoint host:
  `s3express-control.<region>.<domain>`."
  ([] (regional-control-host default-region default-domain))
  ([region domain]
   (str "s3express-control." (or region default-region) "." (or domain default-domain))))

(defn express-bucket-arn
  "Build an AWS S3 Express directory bucket ARN:
  `arn:aws:s3express:<region>:<account-id>:bucket/<bucket>`."
  ([bucket]
   (express-bucket-arn default-region default-account-id bucket))
  ([region bucket]
   (express-bucket-arn region default-account-id bucket))
  ([region account-id bucket]
   (str "arn:aws:s3express:" (or region default-region) ":"
        (or account-id default-account-id) ":bucket/" bucket)))

;; ---------------------------------------------------------------------------
;; RFC 3986 Encoding & SigV4 `s3express` Request Signing
;; ---------------------------------------------------------------------------

(defn uri-encode
  "RFC 3986 percent-encoding required by AWS SigV4. When `encode-slash?` is
  false, forward slashes `/` are preserved (used for canonical URI paths)."
  ^String [s encode-slash?]
  (let [bs (.getBytes (str (or s "")) StandardCharsets/UTF_8)
        sb (StringBuilder. (* 2 (alength bs)))]
    (dotimes [i (alength bs)]
      (let [b (bit-and (int (aget bs i)) 0xff)
            ch (char b)]
        (cond
          (or (and (>= b (int \A)) (<= b (int \Z)))
              (and (>= b (int \a)) (<= b (int \z)))
              (and (>= b (int \0)) (<= b (int \9)))
              (= ch \-) (= ch \_) (= ch \.) (= ch \~))
          (.append sb ch)

          (and (= ch \/) (not encode-slash?))
          (.append sb \/)

          :else
          (.append sb (format "%%%02X" b)))))
    (.toString sb)))

(defn canonical-query-string
  "Build the AWS SigV4 canonical query string from a map/sequence of `[k v]`
  pairs or raw query string. Valueless subresources (e.g. `session`,
  `renameObject`) serialize as `session=` / `renameObject=`."
  [query]
  (cond
    (nil? query) ""
    (string? query)
    (if (str/blank? query)
      ""
      (->> (str/split query #"&")
           (remove str/blank?)
           (map (fn [pair]
                  (let [[k v] (str/split pair #"=" 2)]
                    [(uri-encode k true) (uri-encode (or v "") true)])))
           (sort-by (juxt first second))
           (map (fn [[k v]] (str k "=" v)))
           (str/join "&")))
    (map? query)
    (->> query
         (remove (fn [[_ v]] (nil? v)))
         (map (fn [[k v]] [(uri-encode (name k) true) (uri-encode (str v) true)]))
         (sort-by (juxt first second))
         (map (fn [[k v]] (str k "=" v)))
         (str/join "&"))
    (sequential? query)
    (->> query
         (remove nil?)
         (map (fn [[k v]] [(uri-encode (name k) true) (uri-encode (str (or v "")) true)]))
         (sort-by (juxt first second))
         (map (fn [[k v]] (str k "=" v)))
         (str/join "&"))
    :else ""))

(defn- hmac-sha256
  ^bytes [^bytes key ^String data]
  (let [mac (Mac/getInstance "HmacSHA256")]
    (.init mac (SecretKeySpec. key "HmacSHA256"))
    (.doFinal mac (.getBytes data StandardCharsets/UTF_8))))

(defn- hex-bytes
  ^String [^bytes bs]
  (apply str (map #(format "%02x" (bit-and % 0xff)) bs)))

(defn- sha256-hex-bytes
  ^String [^bytes bs]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (.update md bs)
    (hex-bytes (.digest md))))

(defn sign-express-headers
  "Compute AWS Signature Version 4 headers for S3 Express (`service = \"s3express\"`
  by default) with explicit virtual-host `Host` support and `x-amz-s3session-token`
  signing.

  Returns a map of wire headers to include on the outgoing request (always
  contains `x-amz-date`, `x-amz-content-sha256`, `Authorization`, and
  `x-amz-s3session-token` when `:session-token` is provided)."
  [{:keys [method path query host body headers access-key secret-key session-token
           security-token region service instant]
    :or {method "GET"
         path "/"
         body ""
         headers {}
         region default-region
         service "s3express"}}]
  (let [^ZonedDateTime zdt (.atZone ^Instant (or instant (Instant/now)) ZoneOffset/UTC)
        amz-date (.format amz-date-fmt zdt)
        date-stamp (.format date-stamp-fmt zdt)
        body-bytes (if (bytes? body)
                     ^bytes body
                     (.getBytes (str (or body "")) StandardCharsets/UTF_8))
        payload-hash (sha256-hex-bytes body-bytes)
        canonical-uri (let [p (if (str/blank? path) "/" path)]
                        (if (str/starts-with? p "/") p (str "/" p)))
        canonical-query (canonical-query-string query)
        extra-hdrs (cond-> (into {}
                                 (for [[k v] headers
                                       :let [lk (str/lower-case (name k))]
                                       :when (and (some? v)
                                                  (or (str/starts-with? lk "x-amz-")
                                                      (= lk "content-type")
                                                      (= lk "content-md5"))
                                                  (not (#{"x-amz-date" "x-amz-content-sha256"} lk)))]
                                   [lk (str/trim (str v))]))
                     (and (string? session-token) (not (str/blank? session-token)))
                     (assoc "x-amz-s3session-token" session-token)

                     (and (string? security-token) (not (str/blank? security-token)))
                     (assoc "x-amz-security-token" security-token))
        header-map (into (sorted-map)
                         (merge {"host" (str/trim (str host))
                                 "x-amz-content-sha256" payload-hash
                                 "x-amz-date" amz-date}
                                extra-hdrs))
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
                            (sha256-hex-bytes (.getBytes canonical-req StandardCharsets/UTF_8)))
        signing-key (admin/sigv4-derive-key-bytes secret-key date-stamp region service)
        signature (hex-bytes (hmac-sha256 signing-key string-to-sign))
        auth-header (str "AWS4-HMAC-SHA256 Credential=" access-key "/" scope
                         ", SignedHeaders=" signed-headers
                         ", Signature=" signature)]
    (cond-> {"x-amz-date" amz-date
             "x-amz-content-sha256" payload-hash
             "Authorization" auth-header}
      (and (string? session-token) (not (str/blank? session-token)))
      (assoc "x-amz-s3session-token" session-token)

      (and (string? security-token) (not (str/blank? security-token)))
      (assoc "x-amz-security-token" security-token))))

;; ---------------------------------------------------------------------------
;; Safe XML Helpers (XXE-Disabled)
;; ---------------------------------------------------------------------------

(defn- parse-xml-doc
  ^Document [^bytes xml-bytes]
  (when (and xml-bytes (pos? (alength xml-bytes)))
    (try
      (let [dbf (DocumentBuilderFactory/newInstance)]
        (.setFeature dbf "http://apache.org/xml/features/disallow-doctype-decl" true)
        (.setFeature dbf "http://xml.org/sax/features/external-general-entities" false)
        (.setFeature dbf "http://xml.org/sax/features/external-parameter-entities" false)
        (.setNamespaceAware dbf false)
        (.setExpandEntityReferences dbf false)
        (.parse (.newDocumentBuilder dbf) (ByteArrayInputStream. xml-bytes)))
      (catch Throwable _ nil))))

(defn- child-elements
  [^Node parent tag-name]
  (when parent
    (let [^NodeList nl (.getChildNodes parent)
          n (.getLength nl)]
      (loop [i 0 acc []]
        (if (< i n)
          (let [child (.item nl i)]
            (recur (inc i)
                   (if (and (= Node/ELEMENT_NODE (.getNodeType child))
                            (or (nil? tag-name) (= tag-name (.getNodeName child))))
                     (conj acc child)
                     acc)))
          acc)))))

(defn- first-child-text
  [^Node parent tag-name]
  (when-let [^Node child (first (child-elements parent tag-name))]
    (.getTextContent child)))

(defn parse-s3-error-xml
  "Extract `{:code :message :request-id}` from an S3 XML error body, or nil."
  [^bytes body-bytes]
  (when-let [^Document doc (parse-xml-doc body-bytes)]
    (let [^Element root (.getDocumentElement doc)]
      (when (= "Error" (.getNodeName root))
        {:code (first-child-text root "Code")
         :message (first-child-text root "Message")
         :request-id (first-child-text root "RequestId")}))))

(defn- xml-escape
  ^String [s]
  (-> (str (or s ""))
      (str/replace "&" "&amp;")
      (str/replace "<" "&lt;")
      (str/replace ">" "&gt;")
      (str/replace "\"" "&quot;")
      (str/replace "'" "&apos;")))

;; ---------------------------------------------------------------------------
;; Single-Attempt Apache HTTP Transport (`max-attempts = 1`)
;; ---------------------------------------------------------------------------

(defn make-http-client
  "Build an Apache `CloseableHttpClient` strictly enforcing `max-attempts = 1`:
  automatic transport retries, redirect following, and transparent compression
  are all disabled so dropped responses and 5xx failures remain `:info`."
  ^CloseableHttpClient [timeout-ms]
  (let [ms (int (max 100 (long (or timeout-ms 5000))))
        req-cfg (-> (RequestConfig/custom)
                    (.setConnectTimeout ms)
                    (.setSocketTimeout ms)
                    (.setConnectionRequestTimeout ms)
                    (.setRedirectsEnabled false)
                    (.build))
        no-retry (reify HttpRequestRetryHandler
                   (retryRequest [_ _ _ _] false))]
    (-> (HttpClients/custom)
        (.setDefaultRequestConfig req-cfg)
        (.disableAutomaticRetries)
        (.setRetryHandler no-retry)
        (.disableRedirectHandling)
        (.disableContentCompression)
        (.build))))

(defn close-http-client!
  [^CloseableHttpClient http]
  (when http
    (try (.close http) (catch Throwable _))))

(defn classify-error
  "Classify any S3 Express exception (wire `ExceptionInfo`, AWS SDK
  `S3Exception`/`SdkClientException`, or Java I/O error) into a strictly
  redacted `{:class :status :code :message}` map."
  ([^Throwable e] (classify-error e nil))
  ([^Throwable e secret-literals]
   (let [d (ex-data e)
         raw (cond
               (= :s3-express-error (:type d))
               {:class (or (:class d) (s3/classify-http-status (:status d) (:code d)))
                :status (:status d)
                :code (:code d)
                :message (or (:message d) (.getMessage e))}

               :else
               (let [causes (take-while some? (iterate #(.getCause ^Throwable %) e))
                     pre-connect? (some #(or (instance? ConnectException %)
                                             (instance? UnknownHostException %))
                                        causes)
                     io-indeterminate? (some #(or (instance? SocketTimeoutException %)
                                                  (instance? NoHttpResponseException %)
                                                  (instance? IOException %))
                                             causes)]
                 (cond
                   pre-connect?
                   {:class :definite-fail :status nil :code (.getSimpleName (class e)) :message (.getMessage e)}

                   io-indeterminate?
                   {:class :indeterminate :status nil :code (.getSimpleName (class e)) :message (.getMessage e)}

                   :else
                   (s3/classify-exception e))))]
     (update raw :message #(redact-string % secret-literals)))))

(defn- response-headers-map
  [^HttpResponse resp]
  (reduce (fn [acc ^Header h]
            (assoc acc (str/lower-case (.getName h)) (.getValue h)))
          {}
          (.getAllHeaders resp)))

(defn- build-http-request
  ^HttpRequestBase [method ^String url ^bytes body-bytes]
  (let [m (str/upper-case (str method))]
    (case m
      "GET" (HttpGet. url)
      "HEAD" (HttpHead. url)
      "DELETE" (HttpDelete. url)
      "PUT" (doto (HttpPut. url)
              (.setEntity (ByteArrayEntity. (or body-bytes (byte-array 0)))))
      "POST" (doto (HttpPost. url)
               (.setEntity (ByteArrayEntity. (or body-bytes (byte-array 0)))))
      (throw (ex-info "Unsupported HTTP method for S3 Express request." {:method method})))))

(defn- format-http-date
  [v]
  (cond
    (nil? v) nil
    (string? v) (str/trim v)
    (instance? Instant v) (.format http-date-fmt (.atZone ^Instant v ZoneOffset/UTC))
    (number? v) (.format http-date-fmt (.atZone (Instant/ofEpochMilli (long v)) ZoneOffset/UTC))
    :else (str v)))

(defn- resolve-transport-base
  [{:keys [endpoint scheme host]}]
  (if (and (string? endpoint) (not (str/blank? endpoint)))
    (str/replace endpoint #"/$" "")
    (str (or scheme "https") "://" host)))

(defn express-request!
  "Execute ONE single-attempt SigV4-signed HTTP request against an S3 Express
  zonal or regional control endpoint. Throws a redacted `:s3-express-error`
  `ExceptionInfo` on non-2xx responses unless `:raw-response? true`."
  [{:keys [^CloseableHttpClient http endpoint scheme host method path query
           body headers access-key secret-key session-token security-token
           region service raw-response? instant]
    :or {scheme "https"
         method "GET"
         path "/"
         body ""
         headers {}
         region default-region
         service "s3express"
         raw-response? false}}]
  (let [body-bytes (if (bytes? body)
                     ^bytes body
                     (.getBytes (str (or body "")) StandardCharsets/UTF_8))
        canon-path (let [p (if (str/blank? path) "/" path)]
                     (if (str/starts-with? p "/") p (str "/" p)))
        canon-query (canonical-query-string query)
        full-path (if (str/blank? canon-query) canon-path (str canon-path "?" canon-query))
        base-url (resolve-transport-base {:endpoint endpoint :scheme scheme :host host})
        url (str base-url full-path)
        wire-host (or host
                      (let [u (URI/create base-url)
                            h (.getHost u)
                            p (.getPort u)]
                        (if (pos? p) (str h ":" p) h)))
        sig-hdrs (if (and (not (str/blank? access-key)) (not (str/blank? secret-key)))
                   (sign-express-headers {:method method
                                          :path canon-path
                                          :query query
                                          :host wire-host
                                          :body body-bytes
                                          :headers headers
                                          :access-key access-key
                                          :secret-key secret-key
                                          :session-token session-token
                                          :security-token security-token
                                          :region region
                                          :service service
                                          :instant instant})
                   {})
        merged-hdrs (merge headers sig-hdrs)
        req (build-http-request method url body-bytes)
        secret-lits [secret-key session-token security-token]]
    ;; Explicitly set the Host header so custom-endpoint mode routes virtual-host
    ;; zonal and regional control requests without requiring external DNS.
    (.setHeader req "Host" ^String wire-host)
    (doseq [[k v] merged-hdrs
            :when (and (some? v) (not= "host" (str/lower-case (name k))))]
      (.setHeader req (name k) (str v)))
    (try
      (with-open [^CloseableHttpResponse resp (.execute http req)]
        (let [status (.getStatusCode (.getStatusLine resp))
              resp-hdrs (response-headers-map resp)
              ^HttpEntity entity (.getEntity resp)
              resp-bytes (if entity (EntityUtils/toByteArray entity) (byte-array 0))
              result {:status status
                      :headers resp-hdrs
                      :bytes resp-bytes
                      :body (String. resp-bytes StandardCharsets/UTF_8)
                      :request-id (or (get resp-hdrs "x-amz-request-id")
                                      (get resp-hdrs "x-amz-id-2"))}]
          (if (or raw-response? (<= 200 status 299))
            result
            (let [parsed-err (parse-s3-error-xml resp-bytes)
                  code (or (:code parsed-err)
                           (get resp-hdrs "x-amz-error-code")
                           (case (int status)
                             404 "NoSuchKey"
                             412 "PreconditionFailed"
                             409 "ConditionalRequestConflict"
                             403 "AccessDenied"
                             501 "NotImplemented"
                             503 "ServiceUnavailable"
                             500 "InternalError"
                             (str "HTTP_" status)))
                  msg (redact-string (or (:message parsed-err)
                                         (when (pos? (count (:body result)))
                                           (subs (:body result) 0 (min 240 (count (:body result)))))
                                         (str "HTTP " status " " code))
                                     secret-lits)
                  cls (s3/classify-http-status status code)]
              (throw (ex-info (str "S3 Express error " status " " code ": " msg)
                              {:type :s3-express-error
                               :class cls
                               :status status
                               :code code
                               :message msg
                               :request-id (or (:request-id parsed-err) (:request-id result))}))))))
      (catch clojure.lang.ExceptionInfo e
        (throw e))
      (catch Throwable e
        (let [cl (classify-error e secret-lits)]
          (throw (ex-info (str "S3 Express transport error: " (:message cl))
                          (assoc cl :type :s3-express-error)
                          e)))))))

;; ---------------------------------------------------------------------------
;; CreateSession + Auto-Refresh & Fixed-Stale Session Providers
;; ---------------------------------------------------------------------------

(defn- normalize-session-mode
  [mode]
  (when mode
    (case (keyword (str/lower-case (name mode)))
      (:readwrite :read-write) "ReadWrite"
      (:readonly :read-only) "ReadOnly"
      (throw (ex-info "Invalid S3 Express session mode; expected :read-write or :read-only."
                      {:mode mode})))))

(defn create-session!
  "Call S3 Express `CreateSession` (`GET /?session` against the zonal virtual
  host signed with IAM parent credentials). Parses and validates all 4 required
  fields (`AccessKeyId`, `SecretAccessKey`, `SessionToken`, `Expiration`).

  Returns the raw credential map plus a redacted `:summary` safe for Jepsen
  history. NEVER log or record the raw map itself."
  [{:keys [http endpoint scheme bucket zone-id region domain access-key secret-key
           security-token session-mode encryption kms-key-id bucket-key-enabled? node]
    :or {scheme "https" region default-region domain default-domain}}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)))
        host (zonal-host bucket resolved-zone region domain)
        mode-str (normalize-session-mode session-mode)
        req-hdrs (cond-> {}
                   mode-str (assoc "x-amz-create-session-mode" mode-str)
                   encryption (assoc "x-amz-server-side-encryption" (str encryption))
                   kms-key-id (assoc "x-amz-server-side-encryption-aws-kms-key-id" (str kms-key-id))
                   (some? bucket-key-enabled?)
                   (assoc "x-amz-server-side-encryption-bucket-key-enabled"
                          (str (boolean bucket-key-enabled?))))
        issued-at-ms (System/currentTimeMillis)
        resp (express-request! {:http http
                                :endpoint endpoint
                                :scheme scheme
                                :host host
                                :method "GET"
                                :path "/"
                                :query [["session" ""]]
                                :headers req-hdrs
                                :access-key access-key
                                :secret-key secret-key
                                :security-token security-token
                                :region region
                                :service "s3express"})
        doc (parse-xml-doc (:bytes resp))
        root (when doc (.getDocumentElement doc))
        creds-el (when root
                   (or (first (child-elements root "Credentials"))
                       (when (= "Credentials" (.getNodeName root)) root)))
        ak (first-child-text creds-el "AccessKeyId")
        sk (first-child-text creds-el "SecretAccessKey")
        tok (first-child-text creds-el "SessionToken")
        exp-str (first-child-text creds-el "Expiration")]
    (when-not (and (not (str/blank? ak))
                   (not (str/blank? sk))
                   (not (str/blank? tok))
                   (not (str/blank? exp-str)))
      (throw (ex-info "CreateSession response missing one or more of the 4 required credential fields."
                      {:type :s3-express-error
                       :class :definite-fail
                       :status (:status resp)
                       :code "MalformedCreateSessionResponse"
                       :has-access-key? (boolean (not (str/blank? ak)))
                       :has-secret-key? (boolean (not (str/blank? sk)))
                       :has-session-token? (boolean (not (str/blank? tok)))
                       :has-expiration? (boolean (not (str/blank? exp-str)))})))
    (let [exp-inst (Instant/parse (str/trim exp-str))
          raw {:access-key-id ak
               :secret-access-key sk
               :session-token tok
               :expiration exp-inst
               :expiration-ms (.toEpochMilli exp-inst)
               :issued-at-ms issued-at-ms
               :mode (or mode-str "ReadWrite")
               :bucket bucket
               :zone-id resolved-zone
               :issuer-node node
               :encryption (or (get-in resp [:headers "x-amz-server-side-encryption"]) encryption)
               :kms-key-id (or (get-in resp [:headers "x-amz-server-side-encryption-aws-kms-key-id"]) kms-key-id)}]
      (assoc raw :summary (summarize-session raw)))))

(defprotocol SessionProvider
  (current-session! [this client-opts] "Return active session credentials map (may refresh if auto-refresh).")
  (force-refresh! [this client-opts] "Force a fresh CreateSession call (no-op returning fixed creds for fixed-stale).")
  (session-kind [this] "Keyword identifying provider mode (`:auto-refresh`, `:fixed-stale`, `:iam-only`).")
  (provider-summary [this] "Strictly redacted metadata summary for history/logs."))

(defrecord AutoRefreshSessionProvider [state mode refresh-margin-ms]
  SessionProvider
  (current-session! [_ client-opts]
    (let [now (System/currentTimeMillis)
          cur (:session @state)
          exp-ms (:expiration-ms cur 0)
          margin (long (or refresh-margin-ms default-refresh-margin-ms))]
      (if (and cur (> (- exp-ms now) margin))
        cur
        (locking state
          (let [now2 (System/currentTimeMillis)
                cur2 (:session @state)]
            (if (and cur2 (> (- (:expiration-ms cur2 0) now2) margin))
              cur2
              (let [fresh (create-session! (assoc client-opts :session-mode (or mode :read-write)))]
                (swap! state (fn [s]
                               (-> s
                                   (assoc :session fresh
                                          :last-refresh-ms now2)
                                   (update :refresh-count (fnil inc 0))
                                   (update :fingerprints (fnil conj []) (:session-fingerprint (:summary fresh))))))
                fresh)))))))

  (force-refresh! [_ client-opts]
    (locking state
      (let [fresh (create-session! (assoc client-opts :session-mode (or mode :read-write)))]
        (swap! state (fn [s]
                       (-> s
                           (assoc :session fresh
                                  :last-refresh-ms (System/currentTimeMillis))
                           (update :refresh-count (fnil inc 0))
                           (update :fingerprints (fnil conj []) (:session-fingerprint (:summary fresh))))))
        fresh)))

  (session-kind [_] :auto-refresh)

  (provider-summary [_]
    (let [{:keys [session refresh-count fingerprints]} @state]
      {:kind :auto-refresh
       :refresh-count (or refresh-count 0)
       :fingerprints (vec (take-last 8 fingerprints))
       :current (when session (summarize-session session))})))

(defrecord FixedStaleSessionProvider [state mode]
  SessionProvider
  (current-session! [_ client-opts]
    (if-let [pinned (:session @state)]
      pinned
      (locking state
        (or (:session @state)
            (let [captured (create-session! (assoc client-opts :session-mode (or mode :read-write)))]
              (swap! state assoc :session captured :captured-at-ms (System/currentTimeMillis))
              captured)))))

  (force-refresh! [this client-opts]
    ;; Fixed-stale provider MUST NEVER refresh once credentials are captured.
    (current-session! this client-opts))

  (session-kind [_] :fixed-stale)

  (provider-summary [_]
    (let [{:keys [session captured-at-ms]} @state]
      {:kind :fixed-stale
       :captured-at-ms captured-at-ms
       :current (when session (summarize-session session))})))

(defrecord IamOnlySessionProvider []
  SessionProvider
  (current-session! [_ _] nil)
  (force-refresh! [_ _] nil)
  (session-kind [_] :iam-only)
  (provider-summary [_] {:kind :iam-only}))

(defn make-auto-refresh-session-provider
  "Create an auto-refreshing S3 Express session provider."
  ([] (make-auto-refresh-session-provider {}))
  ([{:keys [mode refresh-margin-ms]
     :or {mode :read-write refresh-margin-ms default-refresh-margin-ms}}]
   (->AutoRefreshSessionProvider (atom {:refresh-count 0 :fingerprints []}) mode refresh-margin-ms)))

(defn make-fixed-session-provider
  "Create a fixed-stale-credential provider that captures ONE session (or uses
  a pre-captured `initial-session` map) and NEVER refreshes it."
  ([] (make-fixed-session-provider {}))
  ([{:keys [mode initial-session] :or {mode :read-write}}]
   (->FixedStaleSessionProvider
    (atom (cond-> {}
            initial-session (assoc :session initial-session
                                   :captured-at-ms (System/currentTimeMillis))))
    mode)))

(defn make-iam-only-provider
  []
  (->IamOnlySessionProvider))

;; ---------------------------------------------------------------------------
;; High-Level S3 Express Client Handle
;; ---------------------------------------------------------------------------

(defn make-client
  "Build a dedicated S3 Express client map encapsulating a single-attempt HTTP
  client (`max-attempts = 1`), virtual-host/custom-endpoint addressing, and
  configurable session provider (`:auto-refresh`, `:fixed-stale`, `:iam-only`,
  or a custom `SessionProvider` instance)."
  [{:keys [endpoint scheme bucket zone-id region domain access-key secret-key
           security-token timeout-ms session-mode session-provider refresh-margin-ms
           initial-session node]
    :or {scheme "https"
         region default-region
         domain default-domain
         timeout-ms 5000
         session-mode :read-write}}]
  (let [resolved-zone (or zone-id (some-> bucket parse-directory-bucket :zone-id) default-zone-id)
        provider (cond
                   (satisfies? SessionProvider session-provider) session-provider
                   (= :fixed-stale session-provider) (make-fixed-session-provider
                                                      {:mode session-mode :initial-session initial-session})
                   (= :iam-only session-provider) (make-iam-only-provider)
                   :else (make-auto-refresh-session-provider
                          {:mode session-mode :refresh-margin-ms refresh-margin-ms}))]
    {:http (make-http-client timeout-ms)
     :endpoint endpoint
     :scheme scheme
     :bucket bucket
     :zone-id resolved-zone
     :region region
     :domain domain
     :access-key access-key
     :secret-key secret-key
     :security-token security-token
     :timeout-ms timeout-ms
     :session-mode session-mode
     :session-provider provider
     :node node}))

(defn close-client!
  [client]
  (when client
    (close-http-client! (:http client))))

(defn- data-auth-params
  "Resolve SigV4 credentials for a zonal data operation using the client's
  configured `SessionProvider` (or explicit `:use-iam? true` override)."
  [client bucket zone-id use-iam?]
  (let [provider (:session-provider client)]
    (if (or use-iam? (nil? provider) (= :iam-only (session-kind provider)))
      {:access-key (:access-key client)
       :secret-key (:secret-key client)
       :security-token (:security-token client)
       :session-summary nil}
      (let [sess (current-session! provider (assoc client :bucket bucket :zone-id zone-id))]
        {:access-key (:access-key-id sess)
         :secret-key (:secret-access-key sess)
         :session-token (:session-token sess)
         :session-summary (:summary sess)}))))

;; ---------------------------------------------------------------------------
;; Regional Control-Plane Operations
;; ---------------------------------------------------------------------------

(defn create-directory-bucket!
  "Create an S3 Express directory bucket via the regional control endpoint
  (`Host: s3express-control.<region>.<domain>`, `PUT /<bucket>`, `service = s3express`)."
  [client bucket & {:keys [zone-id]}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (regional-control-host (:region client) (:domain client))
        xml-body (str "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                      "<Location><Type>AvailabilityZone</Type><Name>" (xml-escape resolved-zone) "</Name></Location>"
                      "<Bucket><DataRedundancy>SingleAvailabilityZone</DataRedundancy><Type>Directory</Type></Bucket>"
                      "</CreateBucketConfiguration>")
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "PUT"
                                :path (str "/" (uri-encode bucket true))
                                :body xml-body
                                :headers {"Content-Type" "application/xml"}
                                :access-key (:access-key client)
                                :secret-key (:secret-key client)
                                :security-token (:security-token client)
                                :region (:region client)
                                :service "s3express"})]
    {:status (:status resp)
     :bucket bucket
     :zone-id resolved-zone
     :location (get-in resp [:headers "location"])
     :bucket-arn (get-in resp [:headers "x-amz-bucket-arn"])}))

(defn list-directory-buckets!
  "List S3 Express directory buckets via regional control endpoint
  (`Host: s3express-control.<region>.<domain>`, `GET /`)."
  [client & {:keys [max-directory-buckets continuation-token]}]
  (let [host (regional-control-host (:region client) (:domain client))
        q (cond-> []
            max-directory-buckets (conj ["max-directory-buckets" (str (long max-directory-buckets))])
            continuation-token (conj ["continuation-token" (str continuation-token)]))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "GET"
                                :path "/"
                                :query q
                                :access-key (:access-key client)
                                :secret-key (:secret-key client)
                                :security-token (:security-token client)
                                :region (:region client)
                                :service "s3express"})
        doc (parse-xml-doc (:bytes resp))
        root (when doc (.getDocumentElement doc))
        buckets-el (first (child-elements root "Buckets"))
        buckets (mapv (fn [b]
                        {:name (first-child-text b "Name")
                         :creation-date (first-child-text b "CreationDate")})
                      (child-elements buckets-el "Bucket"))]
    {:status (:status resp)
     :buckets buckets
     :continuation-token (first-child-text root "ContinuationToken")}))

(defn delete-directory-bucket!
  "Delete a directory bucket via regional control endpoint."
  [client bucket]
  (let [host (regional-control-host (:region client) (:domain client))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "DELETE"
                                :path (str "/" (uri-encode bucket true))
                                :access-key (:access-key client)
                                :secret-key (:secret-key client)
                                :security-token (:security-token client)
                                :region (:region client)
                                :service "s3express"})]
    {:status (:status resp) :deleted? true}))

(defn head-bucket!
  "HEAD a directory bucket against its zonal virtual-host endpoint (uses IAM
  parent credentials per AWS S3 Express contract). Returns map on 200, nil on 404."
  [client bucket & {:keys [zone-id]}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (zonal-host bucket resolved-zone (:region client) (:domain client))]
    (try
      (let [resp (express-request! {:http (:http client)
                                    :endpoint (:endpoint client)
                                    :scheme (:scheme client)
                                    :host host
                                    :method "HEAD"
                                    :path "/"
                                    :access-key (:access-key client)
                                    :secret-key (:secret-key client)
                                    :security-token (:security-token client)
                                    :region (:region client)
                                    :service "s3express"})]
        {:exists? true
         :status (:status resp)
         :bucket-location-name (get-in resp [:headers "x-amz-bucket-location-name"])
         :bucket-location-type (get-in resp [:headers "x-amz-bucket-location-type"])
         :bucket-arn (get-in resp [:headers "x-amz-bucket-arn"])})
      (catch clojure.lang.ExceptionInfo e
        (if (= :not-found (:class (ex-data e)))
          nil
          (throw e))))))

(defn ensure-directory-bucket!
  "Idempotently ensure directory bucket exists, retrying transient HTTP 503
  startup convergence responses while multi-node directory-writer proofs warm."
  [client bucket & {:keys [zone-id]}]
  (loop [attempt 1]
    (let [outcome
          (try
            {:ok (or (head-bucket! client bucket :zone-id zone-id)
                     (try
                       (create-directory-bucket! client bucket :zone-id zone-id)
                       (catch clojure.lang.ExceptionInfo e
                         (if (contains? #{"BucketAlreadyOwnedByYou" "BucketAlreadyExists"} (:code (ex-data e)))
                           {:exists? true :bucket bucket}
                           (throw e)))))}
            (catch clojure.lang.ExceptionInfo e
              (if (and (< attempt 30) (= 503 (long (or (:status (ex-data e)) 0))))
                {:retry? true}
                (throw e))))]
      (if (:retry? outcome)
        (do
          (Thread/sleep 500)
          (recur (inc attempt)))
        (:ok outcome)))))

;; ---------------------------------------------------------------------------
;; Zonal Data-Plane Operations (Put/Append, Rename, Get, Head, List, CondDelete)
;; ---------------------------------------------------------------------------

(defn- parse-optional-long
  [v]
  (when (and (string? v) (not (str/blank? v)))
    (try (Long/parseLong (str/trim v)) (catch NumberFormatException _ nil))))

(defn put-object!
  "Execute S3 Express `PutObject` against the virtual-host zonal endpoint,
  optionally passing `x-amz-write-offset-bytes` for atomic append, `If-Match`,
  `If-None-Match`, SSE-S3/SSE-KMS, and CRC64NVME/SHA256 checksums.

  Preserves the raw `ETag` response header verbatim in `:raw-etag`."
  [client bucket key body & {:keys [zone-id write-offset-bytes if-match if-none-match
                                    encryption kms-key-id checksum-algorithm
                                    checksum-crc64nvme checksum-sha256 use-iam?
                                    extra-headers]}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (zonal-host bucket resolved-zone (:region client) (:domain client))
        ^bytes body-bytes (if (bytes? body)
                            body
                            (.getBytes (str (or body "")) StandardCharsets/UTF_8))
        auth (data-auth-params client bucket resolved-zone use-iam?)
        crc-val (if (= :auto checksum-crc64nvme) (crc64nvme-base64 body-bytes) checksum-crc64nvme)
        sha-val (if (= :auto checksum-sha256) (s3/sha256-base64 body-bytes) checksum-sha256)
        hdrs (cond-> (merge {} extra-headers)
               (some? write-offset-bytes) (assoc "x-amz-write-offset-bytes" (str (long write-offset-bytes)))
               if-match (assoc "If-Match" (str if-match))
               if-none-match (assoc "If-None-Match" (str if-none-match))
               encryption (assoc "x-amz-server-side-encryption" (str encryption))
               kms-key-id (assoc "x-amz-server-side-encryption-aws-kms-key-id" (str kms-key-id))
               checksum-algorithm (assoc "x-amz-checksum-algorithm" (str checksum-algorithm))
               crc-val (assoc "x-amz-checksum-crc64nvme" (str crc-val))
               sha-val (assoc "x-amz-checksum-sha256" (str sha-val)))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "PUT"
                                :path (str "/" (uri-encode key false))
                                :body body-bytes
                                :headers hdrs
                                :access-key (:access-key auth)
                                :secret-key (:secret-key auth)
                                :session-token (:session-token auth)
                                :security-token (:security-token auth)
                                :region (:region client)
                                :service "s3express"})
        raw-etag (get-in resp [:headers "etag"])]
    {:status (:status resp)
     :raw-etag raw-etag
     :etag (s3/normalize-etag raw-etag)
     :object-size (parse-optional-long (get-in resp [:headers "x-amz-object-size"]))
     :sha256 (s3/sha256-hex body-bytes)
     :crc64nvme (or (get-in resp [:headers "x-amz-checksum-crc64nvme"]) (crc64nvme-base64 body-bytes))
     :encryption (get-in resp [:headers "x-amz-server-side-encryption"])
     :kms-key-id (get-in resp [:headers "x-amz-server-side-encryption-aws-kms-key-id"])
     :session-fingerprint (get-in auth [:session-summary :session-fingerprint])}))

(defn append-object!
  "Append `body` to `bucket`/`key` at exact logical byte offset `write-offset-bytes`."
  [client bucket key write-offset-bytes body & opts]
  (apply put-object! client bucket key body :write-offset-bytes (long write-offset-bytes) opts))

(defn valid-client-token?
  "Validate S3 Express `x-amz-client-token` format: 1..64 visible ASCII chars
  (code points 33..126)."
  [token]
  (boolean
   (and (string? token)
        (<= 1 (count token) 64)
        (every? #(let [cp (int %)] (<= 33 cp 126)) token))))

(defn rename-object!
  "Execute native S3 Express `RenameObject` (`PUT /<dest>?renameObject`) with
  `x-amz-rename-source`, all 8 destination/source conditional headers, and
  optional `x-amz-client-token` idempotency token.

  Supported conditional options:
    - Destination: `:if-match`, `:if-none-match`, `:if-modified-since`, `:if-unmodified-since`
    - Source:      `:source-if-match`, `:source-if-none-match`,
                   `:source-if-modified-since`, `:source-if-unmodified-since`
    - Idempotency: `:client-token` (1..64 visible ASCII chars 33..126)"
  [client bucket src-key dst-key & {:keys [zone-id client-token
                                           if-match if-none-match if-modified-since if-unmodified-since
                                           source-if-match source-if-none-match
                                           source-if-modified-since source-if-unmodified-since
                                           use-iam? leading-slash-source?]
                                    :or {leading-slash-source? true}}]
  (when (and (some? client-token) (not (valid-client-token? client-token)))
    (throw (ex-info "x-amz-client-token must be 1..64 visible ASCII characters (33..126)."
                    {:client-token-length (count (str client-token))})))
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (zonal-host bucket resolved-zone (:region client) (:domain client))
        auth (data-auth-params client bucket resolved-zone use-iam?)
        ;; S3 Express RenameObject x-amz-rename-source is key-only (`/<key>`, NEVER `/<bucket>/<key>`).
        encoded-src (let [clean-key (str/replace (str src-key) #"^/+" "")
                          enc (uri-encode clean-key false)]
                      (if leading-slash-source? (str "/" enc) enc))
        hdrs (cond-> {"x-amz-rename-source" encoded-src}
               client-token (assoc "x-amz-client-token" client-token)
               if-match (assoc "If-Match" (str if-match))
               if-none-match (assoc "If-None-Match" (str if-none-match))
               if-modified-since (assoc "If-Modified-Since" (format-http-date if-modified-since))
               if-unmodified-since (assoc "If-Unmodified-Since" (format-http-date if-unmodified-since))
               source-if-match (assoc "x-amz-rename-source-if-match" (str source-if-match))
               source-if-none-match (assoc "x-amz-rename-source-if-none-match" (str source-if-none-match))
               source-if-modified-since (assoc "x-amz-rename-source-if-modified-since"
                                               (format-http-date source-if-modified-since))
               source-if-unmodified-since (assoc "x-amz-rename-source-if-unmodified-since"
                                                 (format-http-date source-if-unmodified-since)))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "PUT"
                                :path (str "/" (uri-encode dst-key false))
                                :query [["renameObject" ""]]
                                :body ""
                                :headers hdrs
                                :access-key (:access-key auth)
                                :secret-key (:secret-key auth)
                                :session-token (:session-token auth)
                                :security-token (:security-token auth)
                                :region (:region client)
                                :service "s3express"})]
    {:status (:status resp)
     :src src-key
     :dst dst-key
     :client-token client-token
     :session-fingerprint (get-in auth [:session-summary :session-fingerprint])}))

(defn get-object!
  "Execute S3 Express `GetObject` against the zonal virtual-host endpoint."
  [client bucket key & {:keys [zone-id range use-iam?]}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (zonal-host bucket resolved-zone (:region client) (:domain client))
        auth (data-auth-params client bucket resolved-zone use-iam?)
        range-hdr (cond
                    (nil? range) nil
                    (string? range) range
                    (and (sequential? range) (= 2 (count range)))
                    (format "bytes=%d-%d" (long (first range)) (long (second range)))
                    :else nil)
        hdrs (cond-> {} range-hdr (assoc "Range" range-hdr))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "GET"
                                :path (str "/" (uri-encode key false))
                                :headers hdrs
                                :access-key (:access-key auth)
                                :secret-key (:secret-key auth)
                                :session-token (:session-token auth)
                                :security-token (:security-token auth)
                                :region (:region client)
                                :service "s3express"})
        ^bytes raw (:bytes resp)
        raw-etag (get-in resp [:headers "etag"])]
    {:status (:status resp)
     :body (:body resp)
     :bytes raw
     :length (alength raw)
     :content-length (or (parse-optional-long (get-in resp [:headers "content-length"]))
                         (long (alength raw)))
     :raw-etag raw-etag
     :etag (s3/normalize-etag raw-etag)
     :last-modified (get-in resp [:headers "last-modified"])
     :storage-class (get-in resp [:headers "x-amz-storage-class"])
     :encryption (get-in resp [:headers "x-amz-server-side-encryption"])
     :kms-key-id (get-in resp [:headers "x-amz-server-side-encryption-aws-kms-key-id"])
     :sha256 (s3/sha256-hex raw)
     :crc64nvme (crc64nvme-base64 raw)
     :session-fingerprint (get-in auth [:session-summary :session-fingerprint])}))

(defn head-object!
  "Execute S3 Express `HeadObject` against the zonal virtual-host endpoint."
  [client bucket key & {:keys [zone-id use-iam?]}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (zonal-host bucket resolved-zone (:region client) (:domain client))
        auth (data-auth-params client bucket resolved-zone use-iam?)
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "HEAD"
                                :path (str "/" (uri-encode key false))
                                :access-key (:access-key auth)
                                :secret-key (:secret-key auth)
                                :session-token (:session-token auth)
                                :security-token (:security-token auth)
                                :region (:region client)
                                :service "s3express"})
        raw-etag (get-in resp [:headers "etag"])]
    {:status (:status resp)
     :content-length (parse-optional-long (get-in resp [:headers "content-length"]))
     :raw-etag raw-etag
     :etag (s3/normalize-etag raw-etag)
     :last-modified (get-in resp [:headers "last-modified"])
     :storage-class (get-in resp [:headers "x-amz-storage-class"])
     :encryption (get-in resp [:headers "x-amz-server-side-encryption"])
     :kms-key-id (get-in resp [:headers "x-amz-server-side-encryption-aws-kms-key-id"])
     :session-fingerprint (get-in auth [:session-summary :session-fingerprint])}))

(defn list-objects-v2!
  "Execute S3 Express `ListObjectsV2` against the zonal virtual-host endpoint.
  Returns a SINGLE-PAGE snapshot view (`:single-page? true`) so dual-key rename
  checkers never stitch multiple pages into a fake atomic snapshot."
  [client bucket & {:keys [zone-id prefix delimiter max-keys continuation-token use-iam?]}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (zonal-host bucket resolved-zone (:region client) (:domain client))
        auth (data-auth-params client bucket resolved-zone use-iam?)
        q (cond-> [["list-type" "2"]]
            (some? prefix) (conj ["prefix" (str prefix)])
            (some? delimiter) (conj ["delimiter" (str delimiter)])
            (some? max-keys) (conj ["max-keys" (str (long max-keys))])
            (some? continuation-token) (conj ["continuation-token" (str continuation-token)]))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "GET"
                                :path "/"
                                :query q
                                :access-key (:access-key auth)
                                :secret-key (:secret-key auth)
                                :session-token (:session-token auth)
                                :security-token (:security-token auth)
                                :region (:region client)
                                :service "s3express"})
        doc (parse-xml-doc (:bytes resp))
        root (when doc (.getDocumentElement doc))
        objects (mapv (fn [el]
                        (let [raw-etag (first-child-text el "ETag")]
                          {:key (first-child-text el "Key")
                           :size (parse-optional-long (first-child-text el "Size"))
                           :raw-etag raw-etag
                           :etag (s3/normalize-etag raw-etag)
                           :last-modified (first-child-text el "LastModified")
                           :storage-class (first-child-text el "StorageClass")}))
                      (child-elements root "Contents"))
        prefixes (mapv #(first-child-text % "Prefix") (child-elements root "CommonPrefixes"))
        truncated? (= "true" (str/lower-case (str (or (first-child-text root "IsTruncated") "false"))))]
    {:status (:status resp)
     :keys (mapv :key objects)
     :objects objects
     :common-prefixes (vec (remove nil? prefixes))
     :truncated? truncated?
     :next-continuation-token (first-child-text root "NextContinuationToken")
     :key-count (or (parse-optional-long (first-child-text root "KeyCount")) (count objects))
     :single-page? true
     :session-fingerprint (get-in auth [:session-summary :session-fingerprint])}))

(defn delete-object!
  "Execute S3 Express `DeleteObject` with optional conditional headers
  `If-Match`, `x-amz-if-match-size`, and `x-amz-if-match-last-modified-time`."
  [client bucket key & {:keys [zone-id if-match if-match-size if-match-last-modified-time use-iam?]}]
  (let [resolved-zone (or zone-id (:zone-id (parse-directory-bucket bucket)) (:zone-id client))
        host (zonal-host bucket resolved-zone (:region client) (:domain client))
        auth (data-auth-params client bucket resolved-zone use-iam?)
        hdrs (cond-> {}
               if-match (assoc "If-Match" (str if-match))
               (some? if-match-size) (assoc "x-amz-if-match-size" (str (long if-match-size)))
               (some? if-match-last-modified-time)
               (assoc "x-amz-if-match-last-modified-time" (format-http-date if-match-last-modified-time)))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "DELETE"
                                :path (str "/" (uri-encode key false))
                                :headers hdrs
                                :access-key (:access-key auth)
                                :secret-key (:secret-key auth)
                                :session-token (:session-token auth)
                                :security-token (:security-token auth)
                                :region (:region client)
                                :service "s3express"})]
    {:status (:status resp)
     :deleted? true
     :session-fingerprint (get-in auth [:session-summary :session-fingerprint])}))

(defn put-bucket-policy!
  "Set a directory bucket policy JSON via the regional control endpoint
  (used by `JEP-03` to publish explicit Deny / revocation policies)."
  [client bucket policy-json]
  (let [host (regional-control-host (:region client) (:domain client))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "PUT"
                                :path (str "/" (uri-encode bucket true))
                                :query [["policy" ""]]
                                :body (str policy-json)
                                :headers {"Content-Type" "application/json"}
                                :access-key (:access-key client)
                                :secret-key (:secret-key client)
                                :security-token (:security-token client)
                                :region (:region client)
                                :service "s3express"})]
    {:status (:status resp) :policy-applied? true}))

(defn delete-bucket-policy!
  "Remove a directory bucket policy via the regional control endpoint."
  [client bucket]
  (let [host (regional-control-host (:region client) (:domain client))
        resp (express-request! {:http (:http client)
                                :endpoint (:endpoint client)
                                :scheme (:scheme client)
                                :host host
                                :method "DELETE"
                                :path (str "/" (uri-encode bucket true))
                                :query [["policy" ""]]
                                :access-key (:access-key client)
                                :secret-key (:secret-key client)
                                :security-token (:security-token client)
                                :region (:region client)
                                :service "s3express"})]
    {:status (:status resp) :policy-deleted? true}))
