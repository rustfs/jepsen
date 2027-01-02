(ns rustfs.jepsen.s3
  "AWS SDK v2 path-style S3 client for RustFS Jepsen workloads.

  Carefully classifies S3 exceptions into:
    - :not-found     -> HTTP 404 (NoSuchKey / NoSuchBucket)
    - :precondition  -> HTTP 412 / 409 (If-Match / If-None-Match mismatch)
    - :definite-fail -> HTTP 400 / 403 / explicit pre-commit rejection
    - :indeterminate -> network timeouts, 500/503, connection resets (mapped to
                        Jepsen :info on writes so Knossos & Elle model ambiguous
                        commits accurately)."
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.topology :as topo])
  (:import [java.io BufferedInputStream ByteArrayOutputStream EOFException InputStream OutputStream]
           [java.net ConnectException InetSocketAddress Socket SocketTimeoutException UnknownHostException URI]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.time Duration Instant ZoneOffset]
           [java.time.format DateTimeFormatter]
           [java.util Base64]
           [java.util.zip CRC32]
           [javax.crypto Mac]
           [javax.crypto.spec SecretKeySpec]
           [software.amazon.awssdk.auth.credentials AwsBasicCredentials AwsSessionCredentials StaticCredentialsProvider]
           [software.amazon.awssdk.awscore AwsRequestOverrideConfiguration]
           [software.amazon.awssdk.core ResponseBytes]
           [software.amazon.awssdk.core.client.config ClientOverrideConfiguration]
           [software.amazon.awssdk.core.exception SdkClientException]
           [software.amazon.awssdk.core.sync RequestBody]
           [software.amazon.awssdk.http TlsTrustManagersProvider]
           [software.amazon.awssdk.http.apache ApacheHttpClient ApacheHttpClient$Builder]
           [software.amazon.awssdk.regions Region]
           [software.amazon.awssdk.retries StandardRetryStrategy]
           [software.amazon.awssdk.retries.api RetryStrategy]
           [software.amazon.awssdk.services.s3 S3Client S3ClientBuilder S3Configuration]
           [software.amazon.awssdk.services.s3.model
            AbortIncompleteMultipartUpload
            AbortMultipartUploadRequest
            BucketLifecycleConfiguration
            BucketVersioningStatus
            CommonPrefix
            CompleteMultipartUploadRequest
            CompleteMultipartUploadRequest$Builder
            CompleteMultipartUploadResponse
            CompletedMultipartUpload
            CompletedMultipartUpload$Builder
            CompletedPart
            CompletedPart$Builder
            CopyObjectRequest
            CreateBucketRequest
            CreateMultipartUploadRequest
            CreateMultipartUploadRequest$Builder
            CreateMultipartUploadResponse
            CreateSessionRequest
            CreateSessionRequest$Builder
            CreateSessionResponse
            Delete
            DeleteBucketLifecycleRequest
            DeleteBucketReplicationRequest
            DeleteBucketRequest
            DeleteMarkerReplication
            DeleteMarkerReplicationStatus
            DeleteObjectRequest
            DeleteObjectRequest$Builder
            DeleteObjectTaggingRequest
            DeleteObjectsRequest
            DeletedObject
            Destination
            Event
            ExistingObjectReplication
            ExistingObjectReplicationStatus
            ExpirationStatus
            FilterRule
            FilterRuleName
            GetBucketReplicationRequest
            GetObjectLegalHoldRequest
            GetObjectRequest
            GetObjectRequest$Builder
            GetObjectResponse
            GetObjectRetentionRequest
            GetObjectTaggingRequest
            HeadBucketRequest
            HeadObjectRequest
            HeadObjectRequest$Builder
            HeadObjectResponse
            LifecycleExpiration
            LifecycleRule
            LifecycleRuleAndOperator
            LifecycleRuleFilter
            ListBucketsRequest
            ListMultipartUploadsRequest
            ListObjectVersionsRequest
            ListObjectsRequest
            ListObjectsV2Request
            ListObjectsV2Request$Builder
            ListObjectsV2Response
            ListPartsRequest
            MetadataDirective
            NoSuchKeyException
            NoncurrentVersionExpiration
            NotificationConfiguration
            NotificationConfigurationFilter
            ObjectIdentifier
            ObjectLockLegalHold
            ObjectLockLegalHoldStatus
            ObjectLockRetention
            ObjectLockRetentionMode
            PutBucketLifecycleConfigurationRequest
            PutBucketNotificationConfigurationRequest
            PutBucketReplicationRequest
            PutBucketVersioningRequest
            PutObjectLegalHoldRequest
            PutObjectRequest
            PutObjectRequest$Builder
            PutObjectResponse
            PutObjectRetentionRequest
            PutObjectTaggingRequest
            QueueConfiguration
            ReplicaModifications
            ReplicaModificationsStatus
            ReplicationConfiguration
            ReplicationRule
            ReplicationRuleAndOperator
            ReplicationRuleFilter
            ReplicationRuleStatus
            RestoreObjectRequest
            RestoreRequest
            S3Error
            S3Exception
            S3KeyFilter
            S3Object
            SessionCredentials
            SessionMode
            SourceSelectionCriteria
            Tag
            Tagging
            Transition
            UploadPartCopyRequest
            UploadPartRequest
            UploadPartRequest$Builder
            UploadPartResponse
            VersioningConfiguration]
           [software.amazon.awssdk.utils.http SdkHttpUtils]))

(defn- digest-hex
  [^MessageDigest md]
  (apply str (map #(format "%02x" (bit-and % 0xff)) (.digest md))))

(defn sha256-hex
  "Compute lowercase hex SHA-256 of bytes or UTF-8 string."
  [data]
  (let [bytes (if (bytes? data)
                data
                (.getBytes (str data) StandardCharsets/UTF_8))
        md (MessageDigest/getInstance "SHA-256")]
    (.update md ^bytes bytes)
    (digest-hex md)))

(defn sha256-hex-chunks
  "SHA-256 of `chunks` concatenated, without allocating the concatenation."
  [chunks]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (doseq [^bytes chunk chunks]
      (.update md chunk))
    (digest-hex md)))

(def s3-min-part-size
  "S3 minimum size of every non-final UploadPart. RustFS enforces the same 5 MiB floor."
  (* 5 1024 1024))

(defn multipart-part-bytes
  "Exactly `size` bytes for multipart part `part-number`, seeded by `seed`.
  The prefix is written inside the buffer so a 5 MiB part stays 5 MiB."
  ^bytes [seed part-number size]
  (let [size (int size)
        prefix (.getBytes (format "P%d-%016d-" (long part-number) (long seed))
                          StandardCharsets/UTF_8)
        out (byte-array size)
        fill (unchecked-byte (if (= 1 (long part-number)) 0x52 0x53))
        prefix-len (min (alength prefix) size)]
    (System/arraycopy prefix 0 out 0 prefix-len)
    (java.util.Arrays/fill out prefix-len size fill)
    out))

(defn deterministic-payload-bytes
  "Build a deterministic `size`-byte non-uniform payload from `seed` so bit-flips,
  off-by-one byte-range reads, and stripe swaps anywhere in the object produce
  distinct SHA-256 digests."
  ^bytes [seed size]
  (let [size (int size)
        out (byte-array size)
        s (long seed)
        header (.getBytes (format "RFS-%016d-%08d-" s size) StandardCharsets/UTF_8)
        hlen (min (alength header) size)]
    (System/arraycopy header 0 out 0 hlen)
    (loop [i hlen]
      (when (< i size)
        (let [b (bit-and (+ (* i 31) (* s 17) (bit-shift-right i 8)) 0xff)]
          (aset-byte out i (unchecked-byte b))
          (recur (inc i)))))
    out))

(defn parse-strict-edn
  "Strictly parse an HTTP 200 S3 object body as EDN without treating empty bodies
  as `nil` (404) or swallowing silent payload corruption as an exception.

  Returns `{:ok? true :value v}` or `{:ok? false :corrupt-body body :reason kw}`."
  [body]
  (cond
    (not (string? body))
    {:ok? false :corrupt-body (pr-str body) :reason :non-string-body}

    (str/blank? body)
    {:ok? false :corrupt-body body :reason :empty-200-body}

    :else
    (try
      (let [v (edn/read-string body)]
        (if (nil? v)
          {:ok? false :corrupt-body body :reason :unexpected-nil-edn}
          {:ok? true :value v}))
      (catch Throwable e
        {:ok? false :corrupt-body body :reason :malformed-edn :message (.getMessage e)}))))

(defn normalize-etag
  "Strip optional surrounding double quotes from an S3 ETag header."
  [etag]
  (when etag
    (-> etag str/trim (str/replace #"^\"|\"$" ""))))

(defn classify-http-status
  "Classify an S3 HTTP status code and error code into a Jepsen outcome class.
  Returns one of :not-found, :precondition, :definite-fail, or :indeterminate.

  501 NotImplemented is a definite rejection: RustFS returns it for unsupported
  conditional forms (for example If-None-Match with an ETag instead of `*`),
  and the write is not applied. 500/503 remain indeterminate because the
  server may have committed before failing the response."
  [status error-code]
  (cond
    (or (= status 404)
        (= error-code "NoSuchKey")
        (= error-code "NoSuchBucket")
        (= error-code "NoSuchVersion")
        (= error-code "NoSuchUpload"))
    :not-found

    (or (= status 412)
        (= status 409)
        (= error-code "PreconditionFailed")
        (= error-code "ConditionalRequestConflict"))
    :precondition

    ;; 501 is 5xx but the S3 API uses it for an explicit, pre-commit rejection.
    (or (= status 501)
        (= error-code "NotImplemented")
        (= error-code "MethodNotAllowed")
        (and status (<= 400 status 499) (not= status 408) (not= status 429)))
    :definite-fail

    :else
    :indeterminate))

(defn classify-exception
  "Classify a thrown AWS SDK / Java I/O exception for Jepsen :fail vs :info."
  [^Throwable e]
  (cond
    (instance? NoSuchKeyException e)
    {:class :not-found :status 404 :code "NoSuchKey" :message (.getMessage e)}

    (instance? S3Exception e)
    (let [^S3Exception s3e e
          status (.statusCode s3e)
          code (some-> (.awsErrorDetails s3e) (.errorCode))
          cls (classify-http-status status code)]
      {:class cls
       :status status
       :code code
       :message (.getMessage s3e)})

    (instance? SdkClientException e)
    (let [causes (take-while some? (iterate #(.getCause ^Throwable %) e))
          connection-not-open? (some #(or (instance? ConnectException %)
                                         (instance? UnknownHostException %)) causes)]
      {:class (if connection-not-open? :definite-fail :indeterminate)
       :status nil :code "SdkClientException" :message (.getMessage e)})

    :else
    {:class :indeterminate
     :status nil
     :code (.getSimpleName (class e))
     :message (.getMessage e)}))

(defn make-client
  "Build a path-style S3 client that records the outcome of one request attempt.
  Supports custom CA and system trust store options (`:tls-ca-cert`,
  `:ca-cert-pem`, `:trust-system-cas?`) for HTTPS endpoints."
  [{:keys [endpoint access-key secret-key region timeout-ms tls-ca-cert ca-cert-pem trust-system-cas?]
    :or {region "us-east-1" timeout-ms 5000 trust-system-cas? true}}]
  (let [timeout (Duration/ofMillis timeout-ms)
        tms (admin/build-trust-managers {:tls-ca-cert tls-ca-cert
                                         :ca-cert-pem ca-cert-pem
                                         :trust-system-cas? trust-system-cas?})
        ;; The Apache transport also disables HTTP-level retries. HttpURLConnection
        ;; can replay a request when the connection closes before response headers.
        ^ApacheHttpClient$Builder http-client
        (cond-> (-> (ApacheHttpClient/builder)
                    (.connectionTimeout timeout)
                    (.socketTimeout timeout)
                    (.connectionAcquisitionTimeout timeout))
          tms (.tlsTrustManagersProvider
               (reify TlsTrustManagersProvider
                 (trustManagers [_] tms))))
        ;; A successful mutation followed by a lost response must stay indeterminate
        ;; even when retrying it would result in a definite rejection.
        retry-strategy (-> (StandardRetryStrategy/builder) (.maxAttempts 1) (.build))
        client-config (-> (ClientOverrideConfiguration/builder)
                          (.retryStrategy ^RetryStrategy retry-strategy)
                          (.apiCallTimeout timeout)
                          (.build))
        creds (StaticCredentialsProvider/create
               (AwsBasicCredentials/create access-key secret-key))
        s3-cfg (-> (S3Configuration/builder)
                   (.pathStyleAccessEnabled true)
                   (.chunkedEncodingEnabled false)
                   (.build))
        ^S3ClientBuilder builder (S3Client/builder)]
    (.endpointOverride builder (URI/create endpoint))
    (.region builder (Region/of region))
    (.credentialsProvider builder creds)
    (.serviceConfiguration builder ^S3Configuration s3-cfg)
    (.overrideConfiguration builder ^ClientOverrideConfiguration client-config)
    (.httpClientBuilder builder http-client)
    (.build builder)))

(defn make-express-sdk-client
  "Build an AWS SDK v2 S3 client configured for S3 Express One Zone virtual-host
  or custom endpoints while strictly preserving the single-attempt retry policy
  (`maxAttempts = 1`) so `:info` indeterminate mutations are never masked by
  automatic client retries."
  [{:keys [endpoint access-key secret-key session-token region timeout-ms
           path-style? disable-session-auth?]
    :or {region "us-east-1"
         timeout-ms 5000
         path-style? false
         disable-session-auth? false}}]
  (let [timeout (Duration/ofMillis timeout-ms)
        http-client (-> (ApacheHttpClient/builder)
                        (.connectionTimeout timeout)
                        (.socketTimeout timeout)
                        (.connectionAcquisitionTimeout timeout))
        retry-strategy (-> (StandardRetryStrategy/builder) (.maxAttempts 1) (.build))
        client-config (-> (ClientOverrideConfiguration/builder)
                          (.retryStrategy ^RetryStrategy retry-strategy)
                          (.apiCallTimeout timeout)
                          (.build))
        creds (StaticCredentialsProvider/create
               (if (and (string? session-token) (not (str/blank? session-token)))
                 (AwsSessionCredentials/create access-key secret-key session-token)
                 (AwsBasicCredentials/create access-key secret-key)))
        s3-cfg (-> (S3Configuration/builder)
                   (.pathStyleAccessEnabled (boolean path-style?))
                   (.chunkedEncodingEnabled false)
                   (.build))
        ^S3ClientBuilder builder (S3Client/builder)]
    (when (and (string? endpoint) (not (str/blank? endpoint)))
      (.endpointOverride builder (URI/create endpoint)))
    (.region builder (Region/of region))
    (.credentialsProvider builder creds)
    (.serviceConfiguration builder ^S3Configuration s3-cfg)
    (.overrideConfiguration builder ^ClientOverrideConfiguration client-config)
    (.httpClientBuilder builder http-client)
    (when disable-session-auth?
      (.disableS3ExpressSessionAuth builder Boolean/TRUE))
    (.build builder)))

(defn create-session-sdk!
  "Issue S3 Express `CreateSession` via AWS SDK v2 (`ReadWrite` or `ReadOnly`),
  returning all 4 credential fields (`:access-key-id`, `:secret-access-key`,
  `:session-token`, `:expiration` / `:expiration-ms`). Callers MUST NEVER log
  or write the returned credential fields into Jepsen history."
  [^S3Client client bucket & {:keys [session-mode encryption kms-key-id bucket-key-enabled?]}]
  (let [^CreateSessionRequest$Builder b (-> (CreateSessionRequest/builder)
                                            (.bucket ^String bucket))
        _ (when session-mode
            (let [m (case (keyword (str/lower-case (name session-mode)))
                      (:read-only :readonly) SessionMode/READ_ONLY
                      (:read-write :readwrite) SessionMode/READ_WRITE
                      (throw (ex-info "Unsupported CreateSession mode; expected :read-write or :read-only."
                                      {:session-mode session-mode})))]
              (.sessionMode b m)))
        _ (when encryption (.serverSideEncryption b ^String encryption))
        _ (when kms-key-id (.ssekmsKeyId b ^String kms-key-id))
        _ (when (some? bucket-key-enabled?)
            (.bucketKeyEnabled b (Boolean/valueOf (boolean bucket-key-enabled?))))
        ^CreateSessionResponse resp (.createSession client (.build b))
        ^SessionCredentials creds (.credentials resp)
        exp (when creds (.expiration creds))]
    {:access-key-id (when creds (.accessKeyId creds))
     :secret-access-key (when creds (.secretAccessKey creds))
     :session-token (when creds (.sessionToken creds))
     :expiration exp
     :expiration-ms (when exp (.toEpochMilli exp))
     :encryption (.serverSideEncryptionAsString resp)
     :kms-key-id (.ssekmsKeyId resp)
     :bucket-key-enabled? (.bucketKeyEnabled resp)}))

(defn close-client!
  [^S3Client client]
  (when client
    (try (.close client) (catch Throwable _))))

(defn client-opts-from-test
  "Construct `make-client` options for `node` from `test`, respecting the active
  scheme (`:active-scheme-atom` / `:s3-scheme`) and any TLS trust options
  (`:tls-ca-cert`, `:ca-cert-pem`, `:trust-system-cas?`)."
  [test node]
  (merge (select-keys test [:access-key :secret-key :tls-ca-cert :ca-cert-pem :trust-system-cas?])
         {:endpoint (topo/endpoint-url node (:s3-port test 9000) test)
          :timeout-ms (:request-timeout-ms test 5000)}))

(defn retarget-client!
  "Ensure `state-atom` holds an S3 client targeting the active scheme/endpoint
  for `test` and `node`. When the cluster switches between `http://` and
  `https://`, closes the stale client and creates a fresh client targeting the
  new endpoint."
  [state-atom test node]
  (let [target-scheme (topo/normalize-scheme test)
        target-endpoint (topo/endpoint-url node (:s3-port test 9000) target-scheme)]
    (locking state-atom
      (let [{:keys [endpoint client]} @state-atom]
        (if (and client (= endpoint target-endpoint))
          client
          (let [new-client (make-client (assoc (client-opts-from-test test node)
                                               :endpoint target-endpoint))]
            (when client
              (close-client! client))
            (reset! state-atom {:scheme target-scheme
                                :endpoint target-endpoint
                                :client new-client})
            new-client))))))

(defn close-retargetable-client!
  "Close and clear the S3 client held in `state-atom`."
  [state-atom]
  (when state-atom
    (locking state-atom
      (when-let [client (:client @state-atom)]
        (close-client! client))
      (reset! state-atom nil))))

(def ^:private bucket-setup-request
  (-> (AwsRequestOverrideConfiguration/builder)
      (.apiCallTimeout (Duration/ofSeconds 30))
      (.build)))

(defn- header-tag-count
  "Parse optional `x-amz-tagging-count` HTTP response header as a Long, or nil if absent."
  [^software.amazon.awssdk.http.SdkHttpHeaders http-resp]
  (when http-resp
    (let [^java.util.Optional opt (.firstMatchingHeader http-resp "x-amz-tagging-count")]
      (when (.isPresent opt)
        (let [raw (str/trim (str (.get opt)))]
          (when-not (str/blank? raw)
            (try
              (Long/parseLong raw)
              (catch NumberFormatException _ nil))))))))

(defn- parse-instant
  ^Instant [v]
  (cond
    (instance? Instant v) v
    (number? v) (Instant/ofEpochMilli (long v))
    (string? v) (Instant/parse (str/trim v))
    :else (throw (ex-info "Expected java.time.Instant, epoch millis, or ISO-8601 instant string."
                          {:value v}))))

(defn set-bucket-versioning!
  "Configure S3 bucket versioning status (`:enabled` or `:suspended`)."
  [^S3Client client bucket status]
  (let [normalized (if (keyword? status)
                     status
                     (keyword (str/lower-case (str status))))
        sdk-status (case normalized
                     :enabled BucketVersioningStatus/ENABLED
                     :suspended BucketVersioningStatus/SUSPENDED
                     (throw (ex-info "Unsupported bucket versioning status; expected :enabled or :suspended."
                                     {:bucket bucket :status status})))]
    (.putBucketVersioning
     client
     (-> (PutBucketVersioningRequest/builder)
         (.bucket bucket)
         (.overrideConfiguration bucket-setup-request)
         (.versioningConfiguration
          (-> (VersioningConfiguration/builder)
              (.status sdk-status)
              (.build)))
         (.build)))
    :ok))

(defn ensure-bucket!
  "Idempotently create `bucket` and optionally enable S3 versioning or Object Lock."
  [^S3Client client bucket & {:keys [versioned? object-lock?]
                              :or {versioned? false object-lock? false}}]
  (try
    (.headBucket client (-> (HeadBucketRequest/builder)
                            (.bucket bucket)
                            (.overrideConfiguration bucket-setup-request)
                            (.build)))
    (catch S3Exception _
      (try
        (let [cb (-> (CreateBucketRequest/builder)
                     (.bucket bucket)
                     (.overrideConfiguration bucket-setup-request))
              _ (when object-lock? (.objectLockEnabledForBucket cb true))]
          (.createBucket client (.build cb)))
        (catch S3Exception e
          (let [code (some-> (.awsErrorDetails e) (.errorCode))]
            (when-not (contains? #{"BucketAlreadyOwnedByYou" "BucketAlreadyExists"} code)
              (throw e)))))))
  (when (and versioned? (not object-lock?))
    (set-bucket-versioning! client bucket :enabled))
  :ok)

(defn deterministic-ssec-key
  "Derive a deterministic 32-byte AES-256 SSE-C customer key from `seed`."
  ^bytes [seed]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (.digest md (.getBytes (str "rustfs-ssec-" seed) StandardCharsets/UTF_8))))

(defn ssec-params
  "Derive AWS S3 SSE-C parameters `{:algorithm :key-b64 :key-md5}` from
  `ssec-key` (32-byte array, 32-byte UTF-8 string, Base64-encoded 256-bit key,
  or explicit `{:algorithm :key-b64 :key-md5}` map)."
  [ssec-key]
  (when (some? ssec-key)
    (if (map? ssec-key)
      (merge {:algorithm "AES256"} ssec-key)
      (let [^bytes raw (cond
                         (bytes? ssec-key) ssec-key
                         (string? ssec-key)
                         (let [utf8 (.getBytes ^String ssec-key StandardCharsets/UTF_8)]
                           (if (= 32 (alength utf8))
                             utf8
                             (try
                               (let [decoded (.decode (Base64/getDecoder) ^String ssec-key)]
                                 (if (= 32 (alength decoded)) decoded utf8))
                               (catch IllegalArgumentException _ utf8))))
                         :else
                         (throw (ex-info "Unsupported :ssec-key type; expected bytes, string, or map."
                                         {:type (type ssec-key)})))
            enc (Base64/getEncoder)
            key-b64 (.encodeToString enc raw)
            md5-bytes (.digest (MessageDigest/getInstance "MD5") raw)
            key-md5 (.encodeToString enc md5-bytes)]
        {:algorithm "AES256"
         :key-b64 key-b64
         :key-md5 key-md5}))))

(defn sha256-base64
  "Compute Base64-encoded SHA-256 checksum for S3 `x-amz-checksum-sha256`."
  ^String [data]
  (let [^bytes raw (if (bytes? data) data (.getBytes (str data) StandardCharsets/UTF_8))
        md (MessageDigest/getInstance "SHA-256")]
    (.encodeToString (Base64/getEncoder) (.digest md raw))))

(defn crc32-base64
  "Compute Base64-encoded big-endian CRC32 checksum for S3 `x-amz-checksum-crc32`."
  ^String [data]
  (let [^bytes raw (if (bytes? data) data (.getBytes (str data) StandardCharsets/UTF_8))
        crc (CRC32.)
        _ (.update crc raw)
        v (.getValue crc)
        buf (byte-array [(unchecked-byte (bit-and (unsigned-bit-shift-right v 24) 0xff))
                         (unchecked-byte (bit-and (unsigned-bit-shift-right v 16) 0xff))
                         (unchecked-byte (bit-and (unsigned-bit-shift-right v 8) 0xff))
                         (unchecked-byte (bit-and v 0xff))])]
    (.encodeToString (Base64/getEncoder) buf)))

(defn put-object!
  "Put UTF-8 string or byte-array `body` at `bucket`/`key` with optional
  `metadata`, `if-match`, `if-none-match`, `write-offset-bytes` (S3 Express append),
  SSE-KMS/SSE-S3, SSE-C (`:ssec-key`), or checksum headers."
  [^S3Client client bucket key body & {:keys [metadata if-match if-none-match write-offset-bytes
                                              encryption kms-key-id
                                              ssec-key ssec-algorithm ssec-key-md5
                                              checksum-algorithm checksum-sha256 checksum-crc32]}]
  (let [^bytes bytes (if (bytes? body)
                       body
                       (.getBytes (str body) StandardCharsets/UTF_8))
        ^PutObjectRequest$Builder b (-> (PutObjectRequest/builder)
                                        (.bucket ^String bucket)
                                        (.key ^String key))
        algorithm (or encryption (when kms-key-id "aws:kms"))
        ssec (ssec-params ssec-key)
        ssec-alg (or ssec-algorithm (:algorithm ssec))
        ssec-kb64 (:key-b64 ssec)
        ssec-md5 (or ssec-key-md5 (:key-md5 ssec))
        sha-b64 (if (= :auto checksum-sha256) (sha256-base64 bytes) checksum-sha256)
        crc-b64 (if (= :auto checksum-crc32) (crc32-base64 bytes) checksum-crc32)
        _ (when algorithm (.serverSideEncryption b ^String algorithm))
        _ (when kms-key-id (.ssekmsKeyId b ^String kms-key-id))
        _ (when ssec-alg (.sseCustomerAlgorithm b ^String ssec-alg))
        _ (when ssec-kb64 (.sseCustomerKey b ^String ssec-kb64))
        _ (when ssec-md5 (.sseCustomerKeyMD5 b ^String ssec-md5))
        _ (when checksum-algorithm (.checksumAlgorithm b ^String checksum-algorithm))
        _ (when sha-b64 (.checksumSHA256 b ^String sha-b64))
        _ (when crc-b64 (.checksumCRC32 b ^String crc-b64))
        _ (when if-match (.ifMatch b ^String if-match))
        _ (when if-none-match (.ifNoneMatch b ^String if-none-match))
        _ (when (some? write-offset-bytes)
            (.writeOffsetBytes b (Long/valueOf (long write-offset-bytes))))
        _ (when metadata (.metadata b ^java.util.Map metadata))
        ^PutObjectRequest req (.build b)
        ^PutObjectResponse resp (.putObject client req (RequestBody/fromBytes bytes))]
    (cond-> {:etag (normalize-etag (.eTag resp))
             :version-id (.versionId resp)
             :encryption (.serverSideEncryptionAsString resp)
             :kms-key-id (.ssekmsKeyId resp)
             :ssec-algorithm (.sseCustomerAlgorithm resp)
             :ssec-key-md5 (.sseCustomerKeyMD5 resp)
             :sha256 (sha256-hex bytes)}
      (.eTag resp) (assoc :raw-etag (.eTag resp))
      (.size resp) (assoc :object-size (long (.size resp)))
      (.checksumSHA256 resp) (assoc :checksum-sha256 (.checksumSHA256 resp))
      (.checksumCRC32 resp) (assoc :checksum-crc32 (.checksumCRC32 resp)))))

(defn- format-range-header
  [range-spec]
  (cond
    (nil? range-spec) nil
    (string? range-spec) range-spec
    (and (sequential? range-spec) (= 2 (count range-spec)))
    (format "bytes=%d-%d" (long (first range-spec)) (long (second range-spec)))
    :else
    (throw (ex-info "Invalid :range specification; expected string or [start end]."
                    {:range range-spec}))))

(defn get-object!
  "Read object at `bucket`/`key` (optionally specific `version-id`, `:range`, `:if-match`, `:if-none-match`,
  or SSE-C `:ssec-key`). Returns payload bytes, SHA-256, ETag, version ID,
  content-range, SSE-C headers, and storage class. Set :replication-local?
  only to observe the local site without RustFS proxying a miss to a peer."
  [^S3Client client bucket key & {:keys [version-id range if-match if-none-match ssec-key ssec-algorithm
                                       ssec-key-md5 checksum-mode replication-local?]}]
  (let [^GetObjectRequest$Builder b (-> (GetObjectRequest/builder)
                                        (.bucket ^String bucket)
                                        (.key ^String key))
        range-hdr (format-range-header range)
        ssec (ssec-params ssec-key)
        ssec-alg (or ssec-algorithm (:algorithm ssec))
        ssec-kb64 (:key-b64 ssec)
        ssec-md5 (or ssec-key-md5 (:key-md5 ssec))
        _ (when version-id (.versionId b ^String version-id))
        _ (when range-hdr (.range b ^String range-hdr))
        _ (when ssec-alg (.sseCustomerAlgorithm b ^String ssec-alg))
        _ (when ssec-kb64 (.sseCustomerKey b ^String ssec-kb64))
        _ (when ssec-md5 (.sseCustomerKeyMD5 b ^String ssec-md5))
        _ (when checksum-mode (.checksumMode b ^String checksum-mode))
        _ (when if-match (.ifMatch b ^String if-match))
        _ (when if-none-match (.ifNoneMatch b ^String if-none-match))
        ;; RustFS checks header presence, including the "false" sent by
        ;; replication workers for local convergence observations.
        _ (when replication-local?
            (.overrideConfiguration b
                                    ^AwsRequestOverrideConfiguration
                                    (-> (AwsRequestOverrideConfiguration/builder)
                                        (.putHeader "x-minio-source-proxy-request" "false")
                                        (.build))))
        ^GetObjectRequest req (.build b)
        ^ResponseBytes resp-bytes (.getObjectAsBytes client req)
        ^bytes raw (.asByteArray resp-bytes)
        ^GetObjectResponse resp (.response resp-bytes)]
    {:body (String. raw StandardCharsets/UTF_8)
     :bytes raw
     :metadata (into {} (.metadata resp))
     :etag (normalize-etag (.eTag resp))
     :version-id (.versionId resp)
     :encryption (.serverSideEncryptionAsString resp)
     :kms-key-id (.ssekmsKeyId resp)
     :ssec-algorithm (.sseCustomerAlgorithm resp)
     :ssec-key-md5 (.sseCustomerKeyMD5 resp)
     :content-range (.contentRange resp)
     :content-length (.contentLength resp)
     :length (alength raw)
     :status (.statusCode (.sdkHttpResponse resp))
     :storage-class (.storageClassAsString resp)
     :tag-count (some-> (or (.tagCount resp) (header-tag-count (.sdkHttpResponse resp))) long)
     :sha256 (sha256-hex raw)}))

(defn delete-object!
  "Delete `bucket`/`key` (optionally specific `version-id` or S3 conditional
  headers `:if-match`, `:if-match-size`, `:if-match-last-modified-time`)."
  [^S3Client client bucket key & {:keys [version-id if-match if-match-size if-match-last-modified-time]}]
  (let [^DeleteObjectRequest$Builder b (-> (DeleteObjectRequest/builder)
                                           (.bucket ^String bucket)
                                           (.key ^String key))
        _ (when version-id (.versionId b ^String version-id))
        _ (when if-match (.ifMatch b ^String if-match))
        _ (when (some? if-match-size) (.ifMatchSize b (Long/valueOf (long if-match-size))))
        _ (when (some? if-match-last-modified-time)
            (.ifMatchLastModifiedTime b (parse-instant if-match-last-modified-time)))
        resp (.deleteObject client (.build b))]
    {:version-id (.versionId resp)
     :delete-marker? (boolean (.deleteMarker resp))}))

(defn list-objects-v2!
  "List objects in `bucket` via ListObjectsV2 with optional `:prefix`,
  `:delimiter`, `:start-after`, `:continuation-token`, `:max-keys`, and `:paginate?`.
  When `:max-keys` is supplied without `:paginate? true`, `:paginate?` defaults to
  `false` so single-page bounded calls preserve `:truncated?` and
  `:next-continuation-token`; otherwise `:paginate?` defaults to `true`.
  Returns `{:keys [...] :objects [...] :common-prefixes [...] :truncated? ...
  :next-continuation-token ... :pages ...}`."
  [^S3Client client bucket & {:keys [prefix delimiter start-after continuation-token max-keys paginate?]}]
  (let [auto-paginate? (if (some? paginate?)
                         (boolean paginate?)
                         (nil? max-keys))]
    (loop [token continuation-token
           seen-tokens #{}
           objects []
           prefixes []
           pages 0]
      (let [^ListObjectsV2Request$Builder b (-> (ListObjectsV2Request/builder)
                                                (.bucket ^String bucket))
            _ (when (some? prefix) (.prefix b ^String prefix))
            _ (when (some? delimiter) (.delimiter b ^String delimiter))
            _ (when (and (some? start-after) (nil? token)) (.startAfter b ^String start-after))
            _ (when max-keys (.maxKeys b (Integer/valueOf (int max-keys))))
            _ (when token (.continuationToken b ^String token))
            ^ListObjectsV2Request req (.build b)
            ^ListObjectsV2Response resp (.listObjectsV2 client req)
            page-objs (mapv (fn [^S3Object obj]
                              {:key (.key obj)
                               :size (.size obj)
                               :etag (normalize-etag (.eTag obj))})
                            (.contents resp))
            page-prefixes (mapv (fn [^CommonPrefix cp] (.prefix cp)) (.commonPrefixes resp))
            objects' (into objects page-objs)
            prefixes' (into prefixes page-prefixes)
            pages' (inc pages)
            truncated? (boolean (.isTruncated resp))]
        (if (and auto-paginate? truncated?)
          (let [next-token (.nextContinuationToken resp)]
            (when (or (str/blank? next-token) (contains? seen-tokens next-token))
              (throw (ex-info "ListObjectsV2 returned a missing or repeated continuation token."
                              {:bucket bucket :prefix prefix :listed (count objects')})))
            (recur next-token (conj seen-tokens next-token) objects' prefixes' pages'))
          {:keys (mapv :key objects')
           :objects objects'
           :common-prefixes (vec (distinct prefixes'))
           :truncated? truncated?
           :next-continuation-token (.nextContinuationToken resp)
           :pages pages'})))))

(defn list-objects!
  "List keys in `bucket` (optional `:prefix`, `:delimiter`, `:start-after`,
  `:max-keys`, `:structured?`, `:paginate?`) using ListObjectsV2.
  When `:max-keys` is passed without `:paginate? true`, or `:paginate? false` is
  supplied, reads a single page and returns `{:keys [...] :objects [...]
  :common-prefixes [...] :truncated? ... :next-continuation-token ... :pages 1}`.
  When `:delimiter` or `:structured?` is supplied, also returns the structured
  result map; otherwise (full paginated listing) returns the vector of object
  maps `[{:key :size :etag} ...]` for full backwards compatibility."
  [^S3Client client bucket & {:keys [prefix delimiter start-after max-keys structured? paginate?]}]
  (let [single-page? (or (false? paginate?)
                         (and (some? max-keys) (not (true? paginate?))))
        res (list-objects-v2! client bucket
                              :prefix prefix
                              :delimiter delimiter
                              :start-after start-after
                              :max-keys max-keys
                              :paginate? (not single-page?))]
    (if (or (some? delimiter) structured? single-page?)
      res
      (:objects res))))

(defn list-objects-v1!
  "Execute a single S3 ListObjects (V1) page request on `bucket` with optional
  `:prefix`, `:delimiter`, `:marker`, and `:max-keys`."
  [^S3Client client bucket & {:keys [prefix delimiter marker max-keys]}]
  (let [b (-> (ListObjectsRequest/builder)
              (.bucket bucket))
        _ (when (some? prefix) (.prefix b ^String prefix))
        _ (when (some? delimiter) (.delimiter b ^String delimiter))
        _ (when (some? marker) (.marker b ^String marker))
        _ (when (some? max-keys) (.maxKeys b (int max-keys)))
        resp (.listObjects client (.build b))]
    {:keys (mapv (fn [^S3Object obj] (.key obj)) (.contents resp))
     :common-prefixes (mapv (fn [^CommonPrefix cp] (.prefix cp)) (.commonPrefixes resp))
     :truncated? (boolean (.isTruncated resp))
     :next-marker (.nextMarker resp)}))

(defn- version-entry
  [v]
  {:key (.key v)
   :version-id (.versionId v)
   :latest? (boolean (.isLatest v))
   :etag (normalize-etag (.eTag v))})

(defn- delete-marker-entry
  [dm]
  {:key (.key dm)
   :version-id (.versionId dm)
   :latest? (boolean (.isLatest dm))})

(defn list-versions!
  "List every object version and delete marker in `bucket` (optional `prefix`).

  ListObjectVersions returns at most 1,000 entries per response. A single page
  drops acknowledged versions once a versioned key is overwritten enough times,
  which the durability checker would report as data loss."
  [^S3Client client bucket & {:keys [prefix max-keys] :or {max-keys 1000}}]
  (loop [key-marker nil
         version-marker nil
         seen-markers #{}
         versions []
         delete-markers []]
    (let [b (-> (ListObjectVersionsRequest/builder)
                (.bucket bucket)
                (.maxKeys (int max-keys)))
          _ (when prefix (.prefix b prefix))
          _ (when key-marker (.keyMarker b key-marker))
          _ (when version-marker (.versionIdMarker b version-marker))
          resp (.listObjectVersions client (.build b))
          versions' (into versions (mapv version-entry (.versions resp)))
          markers' (into delete-markers (mapv delete-marker-entry (.deleteMarkers resp)))]
      (if (.isTruncated resp)
        (let [next-key (.nextKeyMarker resp)
              next-version (.nextVersionIdMarker resp)
              next-marker [next-key next-version]]
          (when (or (str/blank? next-key) (contains? seen-markers next-marker))
            (throw (ex-info "ListObjectVersions returned a missing or repeated marker."
                            {:bucket bucket :prefix prefix
                             :listed (+ (count versions') (count markers'))})))
          (recur next-key next-version (conj seen-markers next-marker) versions' markers'))
        {:versions versions'
         :delete-markers markers'}))))

(defn create-multipart!
  [^S3Client client bucket key & {:keys [checksum-algorithm encryption kms-key-id
                                         ssec-key ssec-algorithm ssec-key-md5]}]
  (let [^CreateMultipartUploadRequest$Builder b (-> (CreateMultipartUploadRequest/builder)
                                                    (.bucket ^String bucket)
                                                    (.key ^String key))
        algorithm (or encryption (when kms-key-id "aws:kms"))
        ssec (ssec-params ssec-key)
        ssec-alg (or ssec-algorithm (:algorithm ssec))
        ssec-kb64 (:key-b64 ssec)
        ssec-md5 (or ssec-key-md5 (:key-md5 ssec))
        _ (when algorithm (.serverSideEncryption b ^String algorithm))
        _ (when kms-key-id (.ssekmsKeyId b ^String kms-key-id))
        _ (when ssec-alg (.sseCustomerAlgorithm b ^String ssec-alg))
        _ (when ssec-kb64 (.sseCustomerKey b ^String ssec-kb64))
        _ (when ssec-md5 (.sseCustomerKeyMD5 b ^String ssec-md5))
        _ (when checksum-algorithm (.checksumAlgorithm b ^String checksum-algorithm))
        ^CreateMultipartUploadRequest req (.build b)
        ^CreateMultipartUploadResponse resp (.createMultipartUpload client req)]
    (.uploadId resp)))

(defn create-multipart-upload!
  "Alias for `create-multipart!` supporting SSE-C and checksum options."
  [^S3Client client bucket key & opts]
  (apply create-multipart! client bucket key opts))

(defn upload-part!
  [^S3Client client bucket key upload-id part-number ^bytes data
   & {:keys [checksum-algorithm checksum-sha256 checksum-crc32
             ssec-key ssec-algorithm ssec-key-md5]}]
  (let [^UploadPartRequest$Builder b (-> (UploadPartRequest/builder)
                                         (.bucket ^String bucket)
                                         (.key ^String key)
                                         (.uploadId ^String upload-id)
                                         (.partNumber (Integer/valueOf (int part-number))))
        ssec (ssec-params ssec-key)
        ssec-alg (or ssec-algorithm (:algorithm ssec))
        ssec-kb64 (:key-b64 ssec)
        ssec-md5 (or ssec-key-md5 (:key-md5 ssec))
        sha-b64 (if (= :auto checksum-sha256) (sha256-base64 data) checksum-sha256)
        crc-b64 (if (= :auto checksum-crc32) (crc32-base64 data) checksum-crc32)
        _ (when checksum-algorithm (.checksumAlgorithm b ^String checksum-algorithm))
        _ (when sha-b64 (.checksumSHA256 b ^String sha-b64))
        _ (when crc-b64 (.checksumCRC32 b ^String crc-b64))
        _ (when ssec-alg (.sseCustomerAlgorithm b ^String ssec-alg))
        _ (when ssec-kb64 (.sseCustomerKey b ^String ssec-kb64))
        _ (when ssec-md5 (.sseCustomerKeyMD5 b ^String ssec-md5))
        ^UploadPartRequest req (.build b)
        ^UploadPartResponse resp (.uploadPart client req (RequestBody/fromBytes data))]
    (cond-> {:part-number part-number :etag (.eTag resp)}
      (.checksumSHA256 resp) (assoc :checksum-sha256 (.checksumSHA256 resp))
      (.checksumCRC32 resp) (assoc :checksum-crc32 (.checksumCRC32 resp))
      (.sseCustomerAlgorithm resp) (assoc :ssec-algorithm (.sseCustomerAlgorithm resp))
      (.sseCustomerKeyMD5 resp) (assoc :ssec-key-md5 (.sseCustomerKeyMD5 resp)))))

(defn complete-multipart!
  [^S3Client client bucket key upload-id parts
   & {:keys [if-match if-none-match ssec-key ssec-algorithm ssec-key-md5
             checksum-sha256 checksum-crc32]}]
  (let [^java.util.Collection completed-parts
        (mapv (fn [{:keys [part-number etag checksum-sha256 checksum-crc32]}]
                (let [^CompletedPart$Builder pb (-> (CompletedPart/builder)
                                                    (.partNumber (Integer/valueOf (int part-number)))
                                                    (.eTag ^String etag))]
                  (when checksum-sha256 (.checksumSHA256 pb ^String checksum-sha256))
                  (when checksum-crc32 (.checksumCRC32 pb ^String checksum-crc32))
                  (.build pb)))
              (sort-by :part-number parts))
        ^CompletedMultipartUpload mpu (-> (CompletedMultipartUpload/builder)
                                          (.parts completed-parts)
                                          (.build))
        ^CompleteMultipartUploadRequest$Builder b (-> (CompleteMultipartUploadRequest/builder)
                                                      (.bucket ^String bucket)
                                                      (.key ^String key)
                                                      (.uploadId ^String upload-id)
                                                      (.multipartUpload mpu))
        ssec (ssec-params ssec-key)
        ssec-alg (or ssec-algorithm (:algorithm ssec))
        ssec-kb64 (:key-b64 ssec)
        ssec-md5 (or ssec-key-md5 (:key-md5 ssec))
        _ (when ssec-alg (.sseCustomerAlgorithm b ^String ssec-alg))
        _ (when ssec-kb64 (.sseCustomerKey b ^String ssec-kb64))
        _ (when ssec-md5 (.sseCustomerKeyMD5 b ^String ssec-md5))
        _ (when checksum-sha256 (.checksumSHA256 b ^String checksum-sha256))
        _ (when checksum-crc32 (.checksumCRC32 b ^String checksum-crc32))
        _ (when if-match (.ifMatch b ^String if-match))
        _ (when if-none-match (.ifNoneMatch b ^String if-none-match))
        ^CompleteMultipartUploadRequest req (.build b)
        ^CompleteMultipartUploadResponse resp (.completeMultipartUpload client req)]
    (cond-> {:etag (normalize-etag (.eTag resp))
             :version-id (.versionId resp)}
      (.checksumSHA256 resp) (assoc :checksum-sha256 (.checksumSHA256 resp))
      (.checksumCRC32 resp) (assoc :checksum-crc32 (.checksumCRC32 resp)))))

(defn complete-multipart-upload!
  "Alias for `complete-multipart!` supporting SSE-C and checksum options."
  [^S3Client client bucket key upload-id parts & opts]
  (apply complete-multipart! client bucket key upload-id parts opts))

(defn abort-multipart!
  [^S3Client client bucket key upload-id]
  (.abortMultipartUpload
   client
   (-> (AbortMultipartUploadRequest/builder)
       (.bucket bucket)
       (.key key)
       (.uploadId upload-id)
       (.build)))
  :aborted)

(defn head-object!
  "HEAD an object returning metadata, storage class, replication & restore headers."
  [^S3Client client bucket key & {:keys [version-id ssec-key ssec-algorithm ssec-key-md5]}]
  (let [^HeadObjectRequest$Builder b (-> (HeadObjectRequest/builder) (.bucket ^String bucket) (.key ^String key))
        ssec (ssec-params ssec-key)
        ssec-alg (or ssec-algorithm (:algorithm ssec))
        ssec-kb64 (:key-b64 ssec)
        ssec-md5 (or ssec-key-md5 (:key-md5 ssec))
        _ (when version-id (.versionId b ^String version-id))
        _ (when ssec-alg (.sseCustomerAlgorithm b ^String ssec-alg))
        _ (when ssec-kb64 (.sseCustomerKey b ^String ssec-kb64))
        _ (when ssec-md5 (.sseCustomerKeyMD5 b ^String ssec-md5))
        ^HeadObjectRequest req (.build b)
        ^HeadObjectResponse resp (.headObject client req)]
    {:etag (normalize-etag (.eTag resp))
     :version-id (.versionId resp)
     :content-length (.contentLength resp)
     :storage-class (.storageClassAsString resp)
     :replication-status (.replicationStatusAsString resp)
     :restore (.restore resp)
     :tag-count (header-tag-count (.sdkHttpResponse resp))
     :last-modified (some-> (.lastModified resp) (.toEpochMilli))}))

(defn copy-object!
  "Server-side CopyObject from `src-bucket/src-key` to `dst-bucket/dst-key`."
  [^S3Client client src-bucket src-key dst-bucket dst-key & {:keys [metadata-directive metadata if-match]}]
  (let [b (-> (CopyObjectRequest/builder)
              (.sourceBucket src-bucket)
              (.sourceKey src-key)
              (.destinationBucket dst-bucket)
              (.destinationKey dst-key))
        _ (when if-match (.copySourceIfMatch b ^String if-match))
        _ (when metadata-directive
            (.metadataDirective b (if (= :replace metadata-directive)
                                    MetadataDirective/REPLACE
                                    MetadataDirective/COPY)))
        _ (when (map? metadata)
            (.metadata b (into {} (map (fn [[k v]] [(str k) (str v)])) metadata)))
        resp (.copyObject client (.build b))]
    {:etag (some-> (.copyObjectResult resp) (.eTag) normalize-etag)
     :version-id (.versionId resp)}))

(defn upload-part-copy!
  "Copy the source object into a multipart upload and return the completion entry."
  [^S3Client client src-bucket src-key dst-bucket dst-key upload-id part-number]
  (let [resp (.uploadPartCopy client
                              (-> (UploadPartCopyRequest/builder)
                                  (.sourceBucket src-bucket)
                                  (.sourceKey src-key)
                                  (.destinationBucket dst-bucket)
                                  (.destinationKey dst-key)
                                  (.uploadId upload-id)
                                  (.partNumber (int part-number))
                                  (.build)))]
    {:part-number part-number :etag (some-> (.copyPartResult resp) (.eTag))}))

(defn put-object-retention!
  "Apply WORM Object Lock retention (`:compliance` or `:governance`) until `retain-until-instant`."
  [^S3Client client bucket key mode retain-until-instant & {:keys [version-id bypass-governance?]}]
  (let [sdk-mode (if (= mode :compliance)
                   ObjectLockRetentionMode/COMPLIANCE
                   ObjectLockRetentionMode/GOVERNANCE)
        b (-> (PutObjectRetentionRequest/builder)
              (.bucket bucket)
              (.key key)
              (.retention (-> (ObjectLockRetention/builder)
                              (.mode sdk-mode)
                              (.retainUntilDate retain-until-instant)
                              (.build))))
        _ (when version-id (.versionId b version-id))
        _ (when bypass-governance? (.bypassGovernanceRetention b true))]
    (.putObjectRetention client (.build b))
    :ok))

(defn put-object-legal-hold!
  "Toggle S3 Object Lock Legal Hold (`true` -> ON, `false` -> OFF)."
  [^S3Client client bucket key on? & {:keys [version-id]}]
  (let [b (-> (PutObjectLegalHoldRequest/builder)
              (.bucket bucket)
              (.key key)
              (.legalHold (-> (ObjectLockLegalHold/builder)
                              (.status (if on?
                                         ObjectLockLegalHoldStatus/ON
                                         ObjectLockLegalHoldStatus/OFF))
                              (.build))))
        _ (when version-id (.versionId b version-id))]
    (.putObjectLegalHold client (.build b))
    :ok))

(defn delete-object-with-bypass!
  "Delete an object version optionally passing `x-amz-bypass-governance-retention`."
  [^S3Client client bucket key & {:keys [version-id bypass-governance?]}]
  (let [b (-> (DeleteObjectRequest/builder) (.bucket bucket) (.key key))
        _ (when version-id (.versionId b version-id))
        _ (when bypass-governance? (.bypassGovernanceRetention b true))
        resp (.deleteObject client (.build b))]
    {:version-id (.versionId resp)
     :delete-marker? (boolean (.deleteMarker resp))}))

(defn put-object-tagging!
  "Set S3 tags map (`{\"env\" \"ephemeral\"}`) on an object."
  [^S3Client client bucket key tags-map & {:keys [version-id]}]
  (let [tag-objs (mapv (fn [[k v]]
                         (-> (Tag/builder) (.key (str k)) (.value (str v)) (.build)))
                       tags-map)
        b (-> (PutObjectTaggingRequest/builder)
              (.bucket bucket)
              (.key key)
              (.tagging (-> (Tagging/builder) (.tagSet tag-objs) (.build))))
        _ (when version-id (.versionId b version-id))]
    (.putObjectTagging client (.build b))
    :ok))

(defn delete-object-tagging!
  [^S3Client client bucket key & {:keys [version-id]}]
  (let [b (-> (DeleteObjectTaggingRequest/builder) (.bucket bucket) (.key key))
        _ (when version-id (.versionId b version-id))]
    (.deleteObjectTagging client (.build b))
    :ok))

(defn get-object-tagging!
  [^S3Client client bucket key & {:keys [version-id]}]
  (let [b (-> (GetObjectTaggingRequest/builder) (.bucket bucket) (.key key))
        _ (when version-id (.versionId b version-id))
        resp (.getObjectTagging client (.build b))]
    (into {} (map (fn [^Tag t] [(.key t) (.value t)]) (.tagSet resp)))))

(defn restore-object!
  "Initiate S3 RestoreObject for an archived/tiered object for `days` days."
  [^S3Client client bucket key days & {:keys [version-id]}]
  (let [b (-> (RestoreObjectRequest/builder)
              (.bucket bucket)
              (.key key)
              (.restoreRequest (-> (RestoreRequest/builder)
                                   (.days (int days))
                                   (.build))))
        _ (when version-id (.versionId b version-id))]
    (.restoreObject client (.build b))
    :ok))

(defn get-object-range!
  "Read inclusive byte range `[start, end]` of `bucket`/`key` (optional `:version-id`
  and SSE-C `:ssec-key`)."
  [^S3Client client bucket key start end & {:keys [version-id ssec-key ssec-algorithm ssec-key-md5]}]
  (get-object! client bucket key
               :version-id version-id
               :range [start end]
               :ssec-key ssec-key
               :ssec-algorithm ssec-algorithm
               :ssec-key-md5 ssec-key-md5))

(defn get-object-retention!
  "Read S3 Object Lock retention mode (`:compliance` / `:governance`) and retain-until epoch ms."
  [^S3Client client bucket key & {:keys [version-id]}]
  (let [b (-> (GetObjectRetentionRequest/builder)
              (.bucket bucket)
              (.key key))
        _ (when version-id (.versionId b version-id))
        resp (.getObjectRetention client (.build b))
        ret (.retention resp)
        mode-str (some-> ret (.modeAsString) str/lower-case)]
    {:mode (when (seq mode-str) (keyword mode-str))
     :retain-until-ms (some-> ret (.retainUntilDate) (.toEpochMilli))}))

(defn get-object-legal-hold!
  "Read S3 Object Lock Legal Hold status (`true` if ON, `false` if OFF)."
  [^S3Client client bucket key & {:keys [version-id]}]
  (let [b (-> (GetObjectLegalHoldRequest/builder)
              (.bucket bucket)
              (.key key))
        _ (when version-id (.versionId b version-id))
        resp (.getObjectLegalHold client (.build b))
        status (some-> (.legalHold resp) (.statusAsString))]
    {:status status
     :on? (= "ON" status)}))

(defn delete-objects!
  "Execute S3 batch `DeleteObjects` on `objects` (seq of maps supporting `:key`,
  optional `:version-id`, `:if-match`, `:if-match-last-modified-time`, and
  `:if-match-size`). Supports optional `:bypass-governance?` and per-call
  `:timeout-ms` override. Returns `{:deleted [...] :errors [...]}`."
  [^S3Client client bucket objects & {:keys [bypass-governance? timeout-ms]}]
  (let [ids (mapv (fn [{:keys [key version-id if-match etag
                               if-match-last-modified-time last-modified-time
                               if-match-size size]}]
                    (let [ib (-> (ObjectIdentifier/builder) (.key key))
                          match-etag (or if-match etag)
                          match-mtime (or if-match-last-modified-time last-modified-time)
                          match-size (if (some? if-match-size) if-match-size size)]
                      (when version-id (.versionId ib ^String version-id))
                      (when match-etag (.eTag ib ^String match-etag))
                      (when (some? match-mtime) (.lastModifiedTime ib (parse-instant match-mtime)))
                      (when (some? match-size) (.size ib (Long/valueOf (long match-size))))
                      (.build ib)))
                  objects)
        b (-> (DeleteObjectsRequest/builder)
              (.bucket bucket)
              (.delete (-> (Delete/builder)
                           (.objects ids)
                           (.quiet false)
                           (.build))))
        _ (when bypass-governance? (.bypassGovernanceRetention b true))
        _ (when (and (number? timeout-ms) (pos? timeout-ms))
            (let [d (Duration/ofMillis (long timeout-ms))]
              (.overrideConfiguration
               b
               (-> (AwsRequestOverrideConfiguration/builder)
                   (.apiCallTimeout d)
                   (.apiCallAttemptTimeout d)
                   (.build)))))
        resp (.deleteObjects client (.build b))]
    {:deleted (mapv (fn [^DeletedObject d]
                      {:key (.key d)
                       :version-id (.versionId d)
                       :delete-marker? (boolean (.deleteMarker d))
                       :delete-marker-version-id (.deleteMarkerVersionId d)})
                    (.deleted resp))
     :errors (mapv (fn [^S3Error err]
                     {:key (.key err)
                      :version-id (.versionId err)
                      :code (.code err)
                      :message (.message err)})
                   (.errors resp))}))

(defn head-bucket!
  "Check whether `bucket` exists. Returns `true` if present, `false` on 404, throws otherwise."
  [^S3Client client bucket]
  (try
    (.headBucket client (-> (HeadBucketRequest/builder)
                            (.bucket bucket)
                            (.build)))
    true
    (catch Throwable e
      (if (= :not-found (:class (classify-exception e)))
        false
        (throw e)))))

(defn delete-bucket!
  "Delete `bucket`."
  [^S3Client client bucket]
  (.deleteBucket client (-> (DeleteBucketRequest/builder)
                            (.bucket bucket)
                            (.build)))
  :deleted)

(defn bucket-not-empty-error?
  "True when a classified S3 error map or Throwable represents S3 `BucketNotEmpty`."
  [err]
  (if-not err
    false
    (let [{:keys [code message]} (if (instance? Throwable err)
                                   (classify-exception err)
                                   err)]
      (boolean
       (or (and (string? code) (= "bucketnotempty" (str/lower-case code)))
           (and (string? message)
                (re-find #"(?i)BucketNotEmpty|bucket.{0,40}not\s+empty" message)))))))

(defn service-unavailable-error?
  "True when a classified S3 error map or Throwable represents HTTP 503
  `ServiceUnavailable` (e.g. Bug #21 `DeleteBucket` usage-cleanup starvation)."
  [err]
  (if-not err
    false
    (let [{:keys [status code message]} (if (instance? Throwable err)
                                          (classify-exception err)
                                          err)]
      (boolean
       (or (= 503 status)
           (and (string? code) (= "serviceunavailable" (str/lower-case code)))
           (and (string? message)
                (re-find #"(?i)ServiceUnavailable|service\s+unavailable|http[/\s]*503|status[=:\s]+503"
                         message)))))))

(defn purge-and-delete-bucket!
  "Delete every remaining live object (plus every version and delete marker when
  `:versioned? true`) in `bucket`, verify the listing is empty, execute
  `DeleteBucket`, and confirm `HeadBucket` returns absent (`false`).

  Never masks `BucketNotEmpty` or HTTP 503 `ServiceUnavailable`: returns
  structured cleanliness evidence (including `:service-unavailable?` and
  `:delete-bucket-duration-ms`) so partitioned overwrite-then-delete storm
  regressions (Bugs #15 & #18) and `data_movement_operation_gate` starvation
  stalls (Bug #21) fail closed."
  [^S3Client client bucket & {:keys [versioned?] :or {versioned? false}}]
  (let [purged-objects (atom 0)
        purged-versions (atom 0)
        purged-markers (atom 0)]
    (if versioned?
      (let [{:keys [versions delete-markers]} (list-versions! client bucket)]
        (doseq [{:keys [key version-id]} versions]
          (delete-object! client bucket key :version-id version-id)
          (swap! purged-versions inc))
        (doseq [{:keys [key version-id]} delete-markers]
          (delete-object! client bucket key :version-id version-id)
          (swap! purged-markers inc)))
      (let [objs (list-objects! client bucket)]
        (doseq [{:keys [key]} objs]
          (delete-object! client bucket key)
          (swap! purged-objects inc))))
    (let [remaining-objects (count (list-objects! client bucket))
          remaining-versions (if versioned?
                               (let [{:keys [versions delete-markers]} (list-versions! client bucket)]
                                 (+ (count versions) (count delete-markers)))
                               0)
          delete-t0 (System/nanoTime)
          delete-outcome (try
                           (delete-bucket! client bucket)
                           {:delete-bucket-ok? true
                            :bucket-not-empty? false
                            :service-unavailable? false
                            :delete-bucket-duration-ms (quot (- (System/nanoTime) delete-t0) 1000000)}
                           (catch Throwable e
                             (let [classified (classify-exception e)]
                               {:delete-bucket-ok? false
                                :bucket-not-empty? (bucket-not-empty-error? classified)
                                :service-unavailable? (service-unavailable-error? classified)
                                :delete-bucket-duration-ms (quot (- (System/nanoTime) delete-t0) 1000000)
                                :delete-error classified})))
          absent-after-delete? (try
                                 (not (head-bucket! client bucket))
                                 (catch Throwable _ false))]
      (merge {:bucket bucket
              :versioned? (boolean versioned?)
              :purged-objects @purged-objects
              :purged-versions @purged-versions
              :purged-delete-markers @purged-markers
              :remaining-objects remaining-objects
              :remaining-versions remaining-versions
              :absent-after-delete? absent-after-delete?}
             delete-outcome))))

(defn list-buckets!
  "Return sorted vector of bucket names visible on this node."
  [^S3Client client]
  (let [resp (.listBuckets client (-> (ListBucketsRequest/builder) (.build)))]
    (vec (sort (map #(.name %) (.buckets resp))))))

(defn list-multipart-uploads!
  "List active in-progress multipart uploads in `bucket` (optional `prefix`)."
  [^S3Client client bucket & {:keys [prefix]}]
  (let [b (-> (ListMultipartUploadsRequest/builder) (.bucket bucket))
        _ (when prefix (.prefix b prefix))
        resp (.listMultipartUploads client (.build b))]
    (mapv (fn [u] {:key (.key u) :upload-id (.uploadId u)})
          (.uploads resp))))

(defn list-parts!
  "List uploaded parts for an in-progress multipart upload, asserting a non-truncated response."
  [^S3Client client bucket key upload-id]
  (let [resp (.listParts client (-> (ListPartsRequest/builder)
                                    (.bucket bucket)
                                    (.key key)
                                    (.uploadId upload-id)
                                    (.build)))]
    (when-not (= [bucket key upload-id] [(.bucket resp) (.key resp) (.uploadId resp)])
      (throw (ex-info "ListParts returned an unexpected bucket, key or upload ID"
                      {:expected [bucket key upload-id]
                       :actual [(.bucket resp) (.key resp) (.uploadId resp)]})))
    (when-not (false? (.isTruncated resp))
      (throw (ex-info "ListParts returned a truncated or unspecified IsTruncated flag"
                      {:bucket bucket
                       :key key
                       :upload-id upload-id
                       :is-truncated (.isTruncated resp)
                       :part-count (count (.parts resp))})))
    (mapv (fn [p]
            {:part-number (.partNumber p)
             :etag (normalize-etag (.eTag p))
             :size (.size p)})
          (.parts resp))))

(defn verify-upload-part-checksum!
  "Check the declared SHA256 contract on the live endpoint, then abort the probe upload."
  [^S3Client client bucket key]
  (let [body (byte-array s3-min-part-size)
        sha256 (.encodeToString (Base64/getEncoder)
                                (.digest (MessageDigest/getInstance "SHA-256") body))
        uid (create-multipart! client bucket key :checksum-algorithm "SHA256")]
    (try
      (doseq [[case headers code message] [[:missing [] "InvalidRequest" "x-amz-checksum-sha256"]
                                          [:other [:checksum-crc32 "yTuzdQ=="] "InvalidRequest" "x-amz-checksum-sha256"]
                                          [:wrong [:checksum-sha256 "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="]
                                           "BadDigest" "The SHA256 you specified did not match the calculated checksum."]]]
        (let [observed (try
                         (apply upload-part! client bucket key uid 1 body headers)
                         (catch S3Exception e (classify-exception e)))]
          (when-not (and (= {:status 400 :code code :class :definite-fail}
                            (select-keys observed [:status :code :class]))
                         (str/includes? (:message observed "") message))
            (throw (ex-info "Unexpected UploadPart checksum rejection" {:case case :observed observed})))))
      (when-let [parts (seq (list-parts! client bucket key uid))]
        (throw (ex-info "Rejected checksum requests left parts behind" {:parts parts})))
      (let [response (upload-part! client bucket key uid 1 body :checksum-sha256 sha256)]
        (when-not (= sha256 (:checksum-sha256 response))
          (throw (ex-info "UploadPart did not echo its verified SHA256" {:response response})))
        response)
      (finally (abort-multipart! client bucket key uid)))))

(defn- build-lifecycle-filter
  [{:keys [prefix tags]}]
  (let [tag-objs (mapv (fn [[k v]]
                         (-> (Tag/builder) (.key (str k)) (.value (str v)) (.build)))
                       tags)
        has-prefix? (and (string? prefix) (not (str/blank? prefix)))
        has-tags? (seq tag-objs)]
    (cond
      (and has-prefix? has-tags?)
      (-> (LifecycleRuleFilter/builder)
          (.and (-> (LifecycleRuleAndOperator/builder)
                    (.prefix prefix)
                    (.tags tag-objs)
                    (.build)))
          (.build))

      (> (count tag-objs) 1)
      (-> (LifecycleRuleFilter/builder)
          (.and (-> (LifecycleRuleAndOperator/builder)
                    (.tags tag-objs)
                    (.build)))
          (.build))

      (= 1 (count tag-objs))
      (-> (LifecycleRuleFilter/builder)
          (.tag (first tag-objs))
          (.build))

      :else
      (-> (LifecycleRuleFilter/builder)
          (.prefix (or prefix ""))
          (.build)))))

(defn put-bucket-lifecycle-rules!
  "Configure S3 bucket lifecycle rules via `PutBucketLifecycleConfiguration`.
  Each rule map supports:
    - `:id` (string)
    - `:prefix` (optional string)
    - `:tags` (optional map of k->v; combined with `:prefix` via AND operator)
    - `:expire-days` / `:days` (optional integer for relative expiration)
    - `:expire-date` (optional ISO-8601 string or `java.time.Instant` for absolute date expiration)
    - `:expired-object-delete-marker?` (optional boolean to purge expired object delete markers)
    - `:noncurrent-expire-days` (optional integer for NoncurrentVersionExpiration days)
    - `:newer-noncurrent-versions` (optional integer for NewerNoncurrentVersions retention count)
    - `:abort-incomplete-mpu-days` (optional integer for AbortIncompleteMultipartUpload)
    - `:transition-days` & `:transition-storage-class` (optional transition action)"
  [^S3Client client bucket rules]
  (let [sdk-rules
        (mapv (fn [{:keys [id prefix tags days expire-days expire-date
                           expired-object-delete-marker?
                           noncurrent-expire-days newer-noncurrent-versions
                           abort-incomplete-mpu-days
                           transition-days transition-storage-class]}]
                (let [exp-days (or expire-days days)
                      rb (-> (LifecycleRule/builder)
                             (.id (str id))
                             (.status ExpirationStatus/ENABLED)
                             (.filter (build-lifecycle-filter {:prefix prefix :tags tags})))]
                  (when (or (some? exp-days) (some? expire-date) (true? expired-object-delete-marker?))
                    (let [eb (LifecycleExpiration/builder)]
                      (cond
                        (some? expire-date) (.date eb (parse-instant expire-date))
                        (some? exp-days) (.days eb (int exp-days))
                        (true? expired-object-delete-marker?) (.expiredObjectDeleteMarker eb true))
                      (.expiration rb (.build eb))))
                  (when (or (some? noncurrent-expire-days) (some? newer-noncurrent-versions))
                    (let [ncb (NoncurrentVersionExpiration/builder)]
                      (when (some? noncurrent-expire-days)
                        (.noncurrentDays ncb (int noncurrent-expire-days)))
                      (when (some? newer-noncurrent-versions)
                        (.newerNoncurrentVersions ncb (int newer-noncurrent-versions)))
                      (.noncurrentVersionExpiration rb (.build ncb))))
                  (when (some? abort-incomplete-mpu-days)
                    (.abortIncompleteMultipartUpload
                     rb
                     (-> (AbortIncompleteMultipartUpload/builder)
                         (.daysAfterInitiation (int abort-incomplete-mpu-days))
                         (.build))))
                  (when (and (some? transition-days) (seq transition-storage-class))
                    (.transitions rb [(-> (Transition/builder)
                                          (.days (int transition-days))
                                          (.storageClass ^String (str transition-storage-class))
                                          (.build))]))
                  (.build rb)))
              rules)]
    (.putBucketLifecycleConfiguration
     client
     (-> (PutBucketLifecycleConfigurationRequest/builder)
         (.bucket bucket)
         (.lifecycleConfiguration (-> (BucketLifecycleConfiguration/builder)
                                      (.rules sdk-rules)
                                      (.build)))
         (.build)))
    :ok))

(defn put-bucket-lifecycle-expiration!
  "Configure S3 bucket lifecycle expiration rules via `PutBucketLifecycleConfiguration`.
  Each rule map accepts `{:id :prefix :days :tags}`."
  [^S3Client client bucket rules]
  (put-bucket-lifecycle-rules! client bucket rules))

(defn delete-bucket-lifecycle!
  "Remove bucket lifecycle configuration."
  [^S3Client client bucket]
  (.deleteBucketLifecycle client (-> (DeleteBucketLifecycleRequest/builder)
                                     (.bucket bucket)
                                     (.build)))
  :ok)

(defn put-bucket-notification-webhook!
  "Configure S3 Bucket Notification sending ObjectCreated/ObjectRemoved events
  matching optional `prefix` and `suffix` to `queue-arn` (RustFS webhook ARN)."
  [^S3Client client bucket queue-arn & {:keys [id prefix suffix]
                                        :or {id "jepsen-notify"}}]
  (let [filter-rules (cond-> []
                       (seq prefix) (conj (-> (FilterRule/builder)
                                              (.name FilterRuleName/PREFIX)
                                              (.value prefix)
                                              (.build)))
                       (seq suffix) (conj (-> (FilterRule/builder)
                                              (.name FilterRuleName/SUFFIX)
                                              (.value suffix)
                                              (.build))))
        qb (-> (QueueConfiguration/builder)
               (.id id)
               (.queueArn queue-arn)
               (.events [Event/S3_OBJECT_CREATED Event/S3_OBJECT_REMOVED]))
        _ (when (seq filter-rules)
            (.filter qb (-> (NotificationConfigurationFilter/builder)
                            (.key (-> (S3KeyFilter/builder)
                                      (.filterRules filter-rules)
                                      (.build)))
                            (.build))))
        cfg (-> (NotificationConfiguration/builder)
                (.queueConfigurations [(.build qb)])
                (.build))]
    (.putBucketNotificationConfiguration
     client
     (-> (PutBucketNotificationConfigurationRequest/builder)
         (.bucket bucket)
         (.notificationConfiguration cfg)
         (.build)))
    :ok))

(defn- build-replication-filter
  [{:keys [prefix tags]}]
  (let [tag-objs (mapv (fn [[k v]]
                         (-> (Tag/builder) (.key (str k)) (.value (str v)) (.build)))
                       tags)
        has-prefix? (and (string? prefix) (not (str/blank? prefix)))
        has-tags? (seq tag-objs)]
    (cond
      (and has-prefix? has-tags?)
      (-> (ReplicationRuleFilter/builder)
          (.and (-> (ReplicationRuleAndOperator/builder)
                    (.prefix prefix)
                    (.tags tag-objs)
                    (.build)))
          (.build))

      (> (count tag-objs) 1)
      (-> (ReplicationRuleFilter/builder)
          (.and (-> (ReplicationRuleAndOperator/builder)
                    (.tags tag-objs)
                    (.build)))
          (.build))

      (= 1 (count tag-objs))
      (-> (ReplicationRuleFilter/builder)
          (.tag (first tag-objs))
          (.build))

      :else
      (-> (ReplicationRuleFilter/builder)
          (.prefix (or prefix ""))
          (.build)))))

(defn put-bucket-replication!
  "Configure S3 Bucket Replication on `src-bucket` replicating objects matching
  `prefix` / optional `tags` (and delete markers) to destination `target-arn`.
  Supports optional `:existing-object-replication?`, `:tags`, `:replica-modifications?`,
  and `:delete-marker-replication?` (defaults to `true`)."
  [^S3Client client src-bucket target-arn
   & {:keys [rule-id prefix tags priority role
             delete-marker-replication? existing-object-replication? replica-modifications?]
      :or {rule-id "jepsen-repl" prefix "prod/" priority 1
           role "arn:aws:iam::000000000000:role/rustfs-replication"
           delete-marker-replication? true
           existing-object-replication? false
           replica-modifications? false}}]
  (let [rb (-> (ReplicationRule/builder)
               (.id rule-id)
               (.priority (int priority))
               (.status ReplicationRuleStatus/ENABLED)
               (.filter (build-replication-filter {:prefix prefix :tags tags}))
               (.deleteMarkerReplication
                (-> (DeleteMarkerReplication/builder)
                    (.status (if delete-marker-replication?
                               DeleteMarkerReplicationStatus/ENABLED
                               DeleteMarkerReplicationStatus/DISABLED))
                    (.build)))
               (.destination (-> (Destination/builder)
                                 (.bucket target-arn)
                                 (.build))))
        _ (when existing-object-replication?
            (.existingObjectReplication
             rb
             (-> (ExistingObjectReplication/builder)
                 (.status ExistingObjectReplicationStatus/ENABLED)
                 (.build))))
        _ (when replica-modifications?
            (.sourceSelectionCriteria
             rb
             (-> (SourceSelectionCriteria/builder)
                 (.replicaModifications
                  (-> (ReplicaModifications/builder)
                      (.status ReplicaModificationsStatus/ENABLED)
                      (.build)))
                 (.build))))
        rule (.build rb)
        cfg (-> (ReplicationConfiguration/builder)
                (.role role)
                (.rules [rule])
                (.build))]
    (.putBucketReplication
     client
     (-> (PutBucketReplicationRequest/builder)
         (.bucket src-bucket)
         (.replicationConfiguration cfg)
         (.build)))
    :ok))

(defn delete-bucket-replication!
  "Remove bucket replication configuration."
  [^S3Client client bucket]
  (.deleteBucketReplication client (-> (DeleteBucketReplicationRequest/builder)
                                       (.bucket bucket)
                                       (.build)))
  :ok)

;; ---------------------------------------------------------------------------
;; HTTP/1.1 `Expect: 100-continue` 0-Byte + Non-Empty Keep-Alive Interop Probe
;; (Regression detector for Bug #20)
;; ---------------------------------------------------------------------------

(def ^:private expect-continue-anomaly-pattern
  #"(?i)expectation\s*failed|100-continue|100\s+continue|ProtocolException|ClientProtocolException|NoHttpResponseException|ConnectionClosedException|premature\s+end\s+of\s+content-length|failed\s+to\s+respond|unexpected\s+eof|framing\s+desync")

(defn expect-continue-client-anomaly?
  "True when a client exception or classified S3 error exhibits HTTP/1.1
  `Expect: 100-continue` or persistent keep-alive framing desynchronization
  (Bug #20)."
  [err]
  (let [throwable? (instance? Throwable err)
        causes (when throwable? (take-while some? (iterate #(.getCause ^Throwable %) ^Throwable err)))
        classified (if throwable? (classify-exception err) err)
        status (:status classified)
        code (str (or (:code classified) ""))
        texts (cond-> [(str (or (:message classified) "")) code]
                throwable?
                (into (mapcat (fn [^Throwable t]
                                [(.getName (class t)) (or (.getMessage t) "")])
                              causes)))]
    (boolean
     (or (= 417 status)
         (= "ExpectationFailed" code)
         (some #(re-find expect-continue-anomaly-pattern %) texts)))))

(defn- read-crlf-line!
  "Read a single CRLF-terminated HTTP/1 header/status line directly from
  `BufferedInputStream` without buffering ahead across response boundaries.
  Returns `nil` on clean EOF before any bytes."
  [^BufferedInputStream in & [max-bytes]]
  (let [buf (ByteArrayOutputStream.)]
    (loop [prev -1]
      (let [b (.read in)]
        (cond
          (= -1 b)
          (if (zero? (.size buf))
            nil
            (String. (.toByteArray buf) StandardCharsets/ISO_8859_1))

          (= 10 b)
          (let [raw (.toByteArray buf)
                len (int (if (and (= 13 prev) (pos? (alength raw)))
                           (dec (alength raw))
                           (alength raw)))]
            (String. raw 0 len StandardCharsets/ISO_8859_1))

          (and max-bytes (>= (.size buf) max-bytes))
          (throw (ex-info "HTTP response line exceeds probe limit" {}))

          :else
          (do (.write buf b)
              (recur b)))))))

(defn- read-exact-bytes!
  ^bytes [^InputStream in ^long n]
  (let [out (byte-array n)]
    (loop [off 0]
      (if (< off n)
        (let [r (.read in out off (- n off))]
          (when (= -1 r)
            (throw (EOFException. (str "Unexpected EOF after " off " of " n " bytes"))))
          (recur (+ off r)))
        out))))

(defn- read-chunked-body!
  ^bytes [^BufferedInputStream in]
  (let [baos (ByteArrayOutputStream.)]
    (loop []
      (let [size-line (read-crlf-line! in)]
        (when (nil? size-line)
          (throw (EOFException. "Unexpected EOF reading HTTP chunk size")))
        (let [hex-part (str/trim (first (str/split size-line #";" 2)))
              chunk-len (Long/parseLong hex-part 16)]
          (if (zero? chunk-len)
            (do
              (loop []
                (let [trailer (read-crlf-line! in)]
                  (when (and (some? trailer) (not= "" trailer))
                    (recur))))
              (.toByteArray baos))
            (do
              (let [^bytes chunk (read-exact-bytes! in chunk-len)]
                (.write baos chunk 0 (alength chunk)))
              (read-crlf-line! in)
              (recur))))))))

(defn- read-http-block!
  [^BufferedInputStream in & [preserve-case?]]
  (let [limit (when preserve-case? 16384)
        status-line (read-crlf-line! in limit)]
    (cond
      (nil? status-line)
      {:eof? true}

      :else
      (if-let [[_ version code-str reason] (re-matches #"^(HTTP/1\.[01])\s+(\d{3})(?:\s+(.*))?$" status-line)]
        (loop [headers (if preserve-case? [] {})]
          (let [line (read-crlf-line! in limit)]
            (cond
              (nil? line)
              {:eof-in-headers? true :status (Long/parseLong code-str) :headers headers}

              (= "" line)
              (cond-> {:status (Long/parseLong code-str) :reason (or reason "") :headers headers}
                preserve-case? (assoc :version version))

              :else
              (if-let [idx (str/index-of line ":")]
                (let [k (subs line 0 idx)
                      v (str/trim (subs line (inc idx)))]
                  (recur (if preserve-case?
                           (do
                             (when (>= (count headers) 128)
                               (throw (ex-info "HTTP response exceeds probe header count limit" {})))
                             (conj headers [k v]))
                           (assoc headers (str/lower-case (str/trim k)) v))))
                (if preserve-case?
                  (throw (ex-info "Malformed HTTP response header" {}))
                  (recur headers))))))
        {:malformed-status-line status-line}))))

(defn- read-http-response!
  [^BufferedInputStream in {:keys [stop-on-100?] :or {stop-on-100? false}}]
  (loop [interims []]
    (let [block (read-http-block! in)]
      (cond
        (or (:eof? block) (:eof-in-headers? block) (:malformed-status-line block))
        (assoc block :interim-statuses interims)

        (<= 100 (:status block) 199)
        (let [interims' (conj interims (:status block))]
          (if (and stop-on-100? (= 100 (:status block)))
            {:continue? true
             :interim-statuses interims'
             :headers (:headers block)}
            (recur interims')))

        :else
        (let [headers (:headers block)
              te (str/lower-case (str (get headers "transfer-encoding" "")))
              cl (get headers "content-length")
              conn-hdr (str/lower-case (str (get headers "connection" "")))
              body (cond
                     (str/includes? te "chunked") (read-chunked-body! in)
                     (and cl (re-matches #"\d+" cl)) (read-exact-bytes! in (Long/parseLong cl))
                     :else (byte-array 0))]
          {:status (:status block)
           :reason (:reason block)
           :headers headers
           :body body
           :interim-statuses interims
           :server-closed? (str/includes? conn-hdr "close")})))))

(defn- write-http-request-head!
  [^OutputStream out method path host headers & [version]]
  (let [sb (StringBuilder.)]
    (.append sb (str (str/upper-case method) " " path " " (or version "HTTP/1.1") "\r\n"))
    (.append sb (str "Host: " host "\r\n"))
    (doseq [[k v] headers]
      (.append sb (str k ": " v "\r\n")))
    (.append sb "\r\n")
    (.write out (.getBytes (.toString sb) StandardCharsets/ISO_8859_1))
    (.flush out)))

(defn- endpoint-host-port
  [endpoint]
  (let [^URI uri (URI/create (str endpoint))
        host (.getHost uri)
        raw-port (.getPort uri)
        scheme (str/lower-case (or (.getScheme uri) "http"))
        port (if (pos? raw-port) raw-port (if (= scheme "https") 443 80))
        host-hdr (if (or (and (= scheme "http") (= port 80))
                         (and (= scheme "https") (= port 443)))
                   host
                   (str host ":" port))]
    {:uri uri :host host :port port :host-header host-hdr}))

(defn- signed-wire-headers
  [{:keys [method endpoint path body extra-headers access-key secret-key region]
    :or {region "us-east-1" extra-headers {}}}]
  (let [full-uri (str (str/replace (str endpoint) #"/$" "") path)
        sig (if (and (not (str/blank? access-key)) (not (str/blank? secret-key)))
              (admin/sign-sigv4-headers {:method method
                                         :uri full-uri
                                         :body body
                                         :headers extra-headers
                                         :access-key access-key
                                         :secret-key secret-key
                                         :region region})
              {})]
    (merge extra-headers sig)))

(defn- exact-upload-part-etag!
  [{:keys [version status headers eof-in-headers?]}]
  (let [etags (filter (fn [[k _]] (= "etag" (str/lower-case (str/trim k)))) headers)
        [name value] (first etags)]
    (when-not (and (= "HTTP/1.0" version) (= 200 status) (not eof-in-headers?)
                   (= 1 (count etags)) (= "ETag" name) (not (str/blank? value)))
      (throw (ex-info "HTTP/1.0 UploadPart must return one non-empty ETag header"
                      {:version version :status status :etag-header-names (mapv first etags)})))
    value))

(defn upload-part-http10!
  "Upload the entire final part over direct HTTP/1.0 and read the literal ETag field name."
  [{:keys [endpoint bucket key upload-id body timeout-ms] :as opts}]
  (let [{:keys [host port host-header]} (endpoint-host-port endpoint)
        path (str "/" bucket "/" key "?partNumber=1&uploadId=" (SdkHttpUtils/urlEncode upload-id))
        headers (signed-wire-headers (assoc opts :method "PUT" :path path
                                                :extra-headers {"Content-Length" (str (alength ^bytes body))
                                                                "Connection" "close"}))]
    (with-open [sock (Socket.)]
      (.connect sock (InetSocketAddress. ^String host (int port)) (int timeout-ms))
      (.setSoTimeout sock (int timeout-ms))
      (let [out (.getOutputStream sock)
            in (BufferedInputStream. (.getInputStream sock))]
        (write-http-request-head! out "PUT" path host-header headers "HTTP/1.0")
        (.write out ^bytes body)
        (.flush out)
        {:part-number 1 :etag (exact-upload-part-etag! (read-http-block! in true))}))))

(defn detect-expect-100-continue-anomalies
  "Pure anomaly detector for Bug #20 (`Expect: 100-continue` 0-byte + non-empty
  `PutObject` HTTP/1.1 keep-alive interop). Returns a vector of concrete anomaly
  maps (empty vector means clean interop)."
  [{:keys [reused-connection? steps]}]
  (let [by-step (into {} (map (juxt :step identity)) steps)
        s1 (:zero-byte-put by-step)
        s2 (:nonempty-put by-step)
        s3 (:get-nonempty by-step)
        s4 (:get-zero-byte by-step)
        framing-issue? (fn [step]
                         (or (:eof? step)
                             (:eof-in-headers? step)
                             (some? (:malformed-status-line step))
                             (some? (:io-error step))))
        step-anomalies
        (cond-> []
          (nil? s1)
          (conj {:type :zero-byte-put-failed :reason :missing-step})

          (and s1 (framing-issue? s1))
          (conj {:type :keepalive-framing-desync :step :zero-byte-put
                 :detail (select-keys s1 [:eof? :eof-in-headers? :malformed-status-line :io-error])})

          (and s1 (not (framing-issue? s1)) (not= 200 (:status s1)))
          (conj {:type :zero-byte-put-failed :status (:status s1)})

          (and s1 (> (count (:interim-statuses s1)) 1))
          (conj {:type :duplicate-100-continue :step :zero-byte-put :interims (:interim-statuses s1)})

          (and s1 (:server-closed? s1))
          (conj {:type :keepalive-framing-desync :step :zero-byte-put :reason :server-sent-connection-close})

          (and s2 (or (:expect-timeout? s2) (:missing-100-continue? s2)))
          (conj {:type :missing-100-continue-on-nonempty-put :step :nonempty-put
                 :detail (select-keys s2 [:expect-timeout? :missing-100-continue? :pre-body-status])})

          (and s2 (framing-issue? s2))
          (conj {:type :keepalive-framing-desync :step :nonempty-put
                 :detail (select-keys s2 [:eof? :eof-in-headers? :malformed-status-line :io-error])})

          (and s2 (seq (:post-body-interim-statuses s2)))
          (conj {:type :keepalive-framing-desync :step :nonempty-put
                 :reason :stray-100-continue-post-body
                 :post-body-interims (:post-body-interim-statuses s2)})

          (and s2 (> (count (:interim-statuses s2)) 1))
          (conj {:type :duplicate-100-continue :step :nonempty-put :interims (:interim-statuses s2)})

          (and s2 (not (framing-issue? s2)) (not (:expect-timeout? s2)) (not (:missing-100-continue? s2))
               (not= 200 (:status s2)))
          (conj {:type :nonempty-put-failed :status (:status s2)})

          (and s2 (:server-closed? s2))
          (conj {:type :keepalive-framing-desync :step :nonempty-put :reason :server-sent-connection-close})

          (and s3 (framing-issue? s3))
          (conj {:type :keepalive-framing-desync :step :get-nonempty
                 :detail (select-keys s3 [:eof? :eof-in-headers? :malformed-status-line :io-error])})

          (and s3 (seq (:interim-statuses s3)))
          (conj {:type :keepalive-framing-desync :step :get-nonempty
                 :reason :stray-100-continue-on-get :interims (:interim-statuses s3)})

          (and s3 (not (framing-issue? s3)) (not= 200 (:status s3)))
          (conj {:type :get-nonempty-failed :status (:status s3)})

          (and s3 (= 200 (:status s3))
               (or (not= (:expected-sha256 s3) (:actual-sha256 s3))
                   (not= (:expected-length s3) (:actual-length s3))))
          (conj {:type :nonempty-payload-mismatch
                 :expected-length (:expected-length s3) :actual-length (:actual-length s3)
                 :expected-sha256 (:expected-sha256 s3) :actual-sha256 (:actual-sha256 s3)})

          (and s3 (:server-closed? s3))
          (conj {:type :keepalive-framing-desync :step :get-nonempty :reason :server-sent-connection-close})

          (and s4 (framing-issue? s4))
          (conj {:type :keepalive-framing-desync :step :get-zero-byte
                 :detail (select-keys s4 [:eof? :eof-in-headers? :malformed-status-line :io-error])})

          (and s4 (seq (:interim-statuses s4)))
          (conj {:type :keepalive-framing-desync :step :get-zero-byte
                 :reason :stray-100-continue-on-get :interims (:interim-statuses s4)})

          (and s4 (not (framing-issue? s4)) (not= 200 (:status s4)))
          (conj {:type :get-zero-byte-failed :status (:status s4)})

          (and s4 (= 200 (:status s4)) (not (== 0 (long (or (:actual-length s4) -1)))))
          (conj {:type :zero-byte-payload-nonempty :actual-length (:actual-length s4)}))]
    (if (seq step-anomalies)
      step-anomalies
      (cond-> []
        (not (true? reused-connection?))
        (conj {:type :keepalive-framing-desync :reason :connection-not-reused})

        (nil? s2)
        (conj {:type :nonempty-put-failed :reason :missing-step})

        (nil? s3)
        (conj {:type :get-nonempty-failed :reason :missing-step})

        (nil? s4)
        (conj {:type :get-zero-byte-failed :reason :missing-step})))))

(defn probe-expect-100-continue-keepalive!
  "Execute a 4-request HTTP/1.1 `Expect: 100-continue` keep-alive interop check
  over a SINGLE persistent TCP socket against `endpoint`:
    1. 0-byte `PutObject` with `Expect: 100-continue` + `Connection: keep-alive`
    2. Non-empty `PutObject` with `Expect: 100-continue` + `Connection: keep-alive`
       (waits for `100 Continue` before streaming body)
    3. `GetObject` of the non-empty object on the same socket (verifies exact SHA-256)
    4. `GetObject` of the 0-byte object on the same socket (verifies 0-byte length)

  Detects Bug #20 (stray/duplicate `100 Continue`, missing `100 Continue` stall,
  keep-alive socket framing desync, premature disconnect, or payload truncation)."
  [{:keys [endpoint bucket key-prefix payload access-key secret-key region timeout-ms expect-timeout-ms]
    :or {key-prefix "expect-100-probe"
         payload "rustfs-expect-100-continue-keepalive-payload"
         region "us-east-1"
         timeout-ms 5000
         expect-timeout-ms 2000}}]
  (let [{:keys [host port host-header]} (endpoint-host-port endpoint)
        payload-bytes (if (bytes? payload)
                        ^bytes payload
                        (.getBytes (str payload) StandardCharsets/UTF_8))
        expected-sha (sha256-hex payload-bytes)
        expected-len (alength payload-bytes)
        empty-bytes (byte-array 0)
        empty-path (str "/" bucket "/" key-prefix "-empty")
        nonempty-path (str "/" bucket "/" key-prefix "-nonempty")
        steps (atom [])
        reused? (atom true)]
    (with-open [sock (Socket.)]
      (.connect sock (InetSocketAddress. ^String host (int port)) (int timeout-ms))
      (.setTcpNoDelay sock true)
      (.setSoTimeout sock (int timeout-ms))
      (let [in (BufferedInputStream. (.getInputStream sock) 8192)
            out (.getOutputStream sock)
            proceed?
            (fn [step]
              (swap! steps conj step)
              (and (= 200 (:status step))
                   (not (:server-closed? step))
                   (not (:eof? step))
                   (not (:eof-in-headers? step))
                   (nil? (:malformed-status-line step))
                   (nil? (:io-error step))))]
        ;; Step 1: 0-byte PUT with Expect: 100-continue + Connection: keep-alive
        (let [s1 (try
                   (let [hdrs (signed-wire-headers
                               {:method "PUT" :endpoint endpoint :path empty-path :body empty-bytes
                                :extra-headers {"Content-Length" "0"
                                                "Expect" "100-continue"
                                                "Connection" "keep-alive"}
                                :access-key access-key :secret-key secret-key :region region})]
                     (write-http-request-head! out "PUT" empty-path host-header hdrs)
                     (let [resp (read-http-response! in {:stop-on-100? false})]
                       (assoc (dissoc resp :body) :step :zero-byte-put)))
                   (catch Throwable e
                     (reset! reused? false)
                     {:step :zero-byte-put :io-error (str (.getSimpleName (class e)) ": " (.getMessage e))}))]
          (when (proceed? s1)
            ;; Step 2: Non-empty PUT with Expect: 100-continue on the SAME socket
            (let [s2 (try
                       (let [hdrs (signed-wire-headers
                                   {:method "PUT" :endpoint endpoint :path nonempty-path :body payload-bytes
                                    :extra-headers {"Content-Length" (str expected-len)
                                                    "Expect" "100-continue"
                                                    "Connection" "keep-alive"}
                                    :access-key access-key :secret-key secret-key :region region})]
                         (write-http-request-head! out "PUT" nonempty-path host-header hdrs)
                         (.setSoTimeout sock (int expect-timeout-ms))
                         (let [pre (try
                                     (read-http-response! in {:stop-on-100? true})
                                     (catch SocketTimeoutException _
                                       {:expect-timeout? true :missing-100-continue? true}))]
                           (.setSoTimeout sock (int timeout-ms))
                           (cond
                             (:continue? pre)
                             (do
                               (.write out payload-bytes)
                               (.flush out)
                               (let [final-resp (read-http-response! in {:stop-on-100? false})]
                                 (assoc (dissoc final-resp :body)
                                        :step :nonempty-put
                                        :interim-statuses (into (vec (:interim-statuses pre))
                                                                (:interim-statuses final-resp))
                                        :post-body-interim-statuses (vec (:interim-statuses final-resp)))))

                             (:expect-timeout? pre)
                             (do
                               (reset! reused? false)
                               (assoc pre :step :nonempty-put))

                             (or (:eof? pre) (:eof-in-headers? pre) (:malformed-status-line pre))
                             (do
                               (reset! reused? false)
                               (assoc pre :step :nonempty-put))

                             :else
                             (assoc (dissoc pre :body)
                                    :step :nonempty-put
                                    :missing-100-continue? true
                                    :pre-body-status (:status pre)))))
                       (catch Throwable e
                         (reset! reused? false)
                         {:step :nonempty-put :io-error (str (.getSimpleName (class e)) ": " (.getMessage e))}))]
              (when (proceed? s2)
                ;; Step 3: GET non-empty object on SAME keep-alive socket
                (let [s3 (try
                           (let [hdrs (signed-wire-headers
                                       {:method "GET" :endpoint endpoint :path nonempty-path :body empty-bytes
                                        :extra-headers {"Connection" "keep-alive"}
                                        :access-key access-key :secret-key secret-key :region region})]
                             (write-http-request-head! out "GET" nonempty-path host-header hdrs)
                             (let [resp (read-http-response! in {:stop-on-100? false})
                                   body ^bytes (:body resp)]
                               (cond-> (assoc (dissoc resp :body)
                                              :step :get-nonempty
                                              :expected-length expected-len
                                              :expected-sha256 expected-sha)
                                 (bytes? body)
                                 (assoc :actual-length (alength body)
                                        :actual-sha256 (sha256-hex body)))))
                           (catch Throwable e
                             (reset! reused? false)
                             {:step :get-nonempty :io-error (str (.getSimpleName (class e)) ": " (.getMessage e))}))]
                  (when (proceed? s3)
                    ;; Step 4: GET 0-byte object on SAME keep-alive socket
                    (let [s4 (try
                               (let [hdrs (signed-wire-headers
                                           {:method "GET" :endpoint endpoint :path empty-path :body empty-bytes
                                            :extra-headers {"Connection" "close"}
                                            :access-key access-key :secret-key secret-key :region region})]
                                 (write-http-request-head! out "GET" empty-path host-header hdrs)
                                 (let [resp (read-http-response! in {:stop-on-100? false})
                                       body ^bytes (:body resp)]
                                   (cond-> (assoc (dissoc resp :body) :step :get-zero-byte)
                                     (bytes? body)
                                     (assoc :actual-length (alength body)
                                            :actual-sha256 (sha256-hex body)))))
                               (catch Throwable e
                                 (reset! reused? false)
                                 {:step :get-zero-byte :io-error (str (.getSimpleName (class e)) ": " (.getMessage e))}))]
                      (swap! steps conj s4))))))))))
    (let [result {:endpoint endpoint
                  :bucket bucket
                  :reused-connection? (and @reused? (= 4 (count @steps)))
                  :steps @steps}
          anomalies (detect-expect-100-continue-anomalies result)]
      (assoc result :ok? (empty? anomalies) :anomalies anomalies))))

(def ^:private post-amz-date-fmt
  (.withZone (DateTimeFormatter/ofPattern "yyyyMMdd'T'HHmmss'Z'") ZoneOffset/UTC))

(def ^:private post-day-fmt
  (.withZone (DateTimeFormatter/ofPattern "yyyyMMdd") ZoneOffset/UTC))

(def ^:private post-iso-expiry-fmt
  (.withZone (DateTimeFormatter/ofPattern "yyyy-MM-dd'T'HH:mm:ss'Z'") ZoneOffset/UTC))

(defn- post-hmac-sha256-hex
  ^String [^bytes key ^String data]
  (let [mac (Mac/getInstance "HmacSHA256")]
    (.init mac (SecretKeySpec. key "HmacSHA256"))
    (apply str (map #(format "%02x" (bit-and % 0xff))
                    (.doFinal mac (.getBytes data StandardCharsets/UTF_8))))))

(defn- json-escape-post
  ^String [^String s]
  (-> s
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")))

(defn build-sigv4-post-form
  "Build a SigV4 browser POST (`PostObject`) multipart/form-data payload with explicit
  `:signed-at` and `:expires-at` instants so distributed tests can verify aged (>15m)
  unexpired policies as well as expired and future-skewed forms (`rustfs/rustfs#10856`)."
  [{:keys [bucket key payload access-key secret-key region signed-at expires-at
           session-token success-action-status boundary]
    :or {region "us-east-1"
         boundary "----RustfsJepsenPost10856"}}]
  (let [^Instant signed-inst (or signed-at (Instant/now))
        ^Instant expires-inst (or expires-at (.plusSeconds signed-inst 3600))
        amz-date (.format post-amz-date-fmt signed-inst)
        day (.format post-day-fmt signed-inst)
        expiration (.format post-iso-expiry-fmt expires-inst)
        credential (str access-key "/" day "/" region "/s3/aws4_request")
        conds (cond-> [["bucket" bucket]
                       ["key" key]
                       ["x-amz-algorithm" "AWS4-HMAC-SHA256"]
                       ["x-amz-credential" credential]
                       ["x-amz-date" amz-date]]
                success-action-status (conj ["success_action_status" (str success-action-status)])
                session-token (conj ["x-amz-security-token" session-token]))
        cond-json (str/join "," (map (fn [[k v]]
                                       (str "{\"" (json-escape-post k) "\":\"" (json-escape-post v) "\"}"))
                                     conds))
        policy-json (str "{\"expiration\":\"" expiration "\",\"conditions\":[" cond-json "]}")
        policy-b64 (.encodeToString (Base64/getEncoder) (.getBytes policy-json StandardCharsets/UTF_8))
        signing-key (admin/sigv4-derive-key-bytes secret-key day region "s3")
        signature (post-hmac-sha256-hex signing-key policy-b64)
        fields (cond-> [["key" key]
                        ["policy" policy-b64]
                        ["x-amz-algorithm" "AWS4-HMAC-SHA256"]
                        ["x-amz-credential" credential]
                        ["x-amz-date" amz-date]
                        ["x-amz-signature" signature]]
                 success-action-status (conj ["success_action_status" (str success-action-status)])
                 session-token (conj ["x-amz-security-token" session-token]))
        payload-bytes (if (bytes? payload)
                        ^bytes payload
                        (.getBytes (str (or payload "")) StandardCharsets/UTF_8))
        baos (ByteArrayOutputStream.)]
    (doseq [[fname fval] fields]
      (.write baos (.getBytes (str "--" boundary "\r\n"
                                   "Content-Disposition: form-data; name=\"" fname "\"\r\n\r\n"
                                   fval "\r\n")
                              StandardCharsets/UTF_8)))
    (.write baos (.getBytes (str "--" boundary "\r\n"
                                 "Content-Disposition: form-data; name=\"file\"; filename=\"upload.bin\"\r\n"
                                 "Content-Type: application/octet-stream\r\n\r\n")
                            StandardCharsets/UTF_8))
    (.write baos payload-bytes)
    (.write baos (.getBytes (str "\r\n--" boundary "--\r\n") StandardCharsets/UTF_8))
    {:boundary boundary
     :content-type (str "multipart/form-data; boundary=" boundary)
     :amz-date amz-date
     :date-stamp day
     :expiration expiration
     :credential credential
     :policy-json policy-json
     :policy-b64 policy-b64
     :signature signature
     :body (.toByteArray baos)}))

(defn post-object-form!
  "Submit a SigV4 `PostObject` multipart form built via `build-sigv4-post-form` to
  `POST {endpoint}/{bucket}` and return `{:status :body :error-code :form}`."
  [{:keys [http endpoint bucket timeout-ms] :or {timeout-ms 10000} :as opts}]
  (let [form (build-sigv4-post-form opts)
        base (str/replace (str endpoint) #"/+$" "")
        url (str base "/" bucket)
        ^java.net.http.HttpClient cli (or http (admin/make-http-client timeout-ms))
        req (-> (java.net.http.HttpRequest/newBuilder (URI/create url))
                (.timeout (Duration/ofMillis timeout-ms))
                (.header "Content-Type" (:content-type form))
                (.POST (java.net.http.HttpRequest$BodyPublishers/ofByteArray ^bytes (:body form)))
                (.build))
        resp (.send cli req (java.net.http.HttpResponse$BodyHandlers/ofString StandardCharsets/UTF_8))
        body (.body resp)
        err-code (second (re-find #"<Code>([^<]+)</Code>" (str body)))]
    {:status (.statusCode resp)
     :body body
     :error-code err-code
     :form form}))
