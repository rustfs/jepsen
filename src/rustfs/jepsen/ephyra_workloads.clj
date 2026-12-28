(ns rustfs.jepsen.ephyra-workloads
  "Ephyra-derived Jepsen chaos workloads for RustFS:
    1. `:ephyra-ssec-mpu-versions`: SSE-C Put/MPU cross-part Range GET + versioned
       `DeleteMarker` durability & post-heal consistency under `:kill` / `:partition`.
    2. `:ephyra-batch-delete-folded-list`: concurrent duplicate/unordered
       `DeleteObjects` (verifying no `BUG-NEW-1` 10s batch lock self-deadlock) +
       `ListObjectsV2(delimiter=\"/\", start-after=...)` folded-prefix convergence.
    3. `:ephyra-obs-restart-gate`: rolling/simultaneous restart survival gate
       checking zero `.compression.json` lock-timeout / `NamespaceLockQuorumUnavailable`
       log signatures (`BUG-NEW-2`) and sub-second `rustfs_*_seconds_bucket`
       histogram bounds (`BUG-NEW-3`).

  All three workloads also wire `--ephyra-seed` / `--ephyra-replay` end-to-end
  through `execute-prop-op!`, `ephyra-prop/verify-trace`, and `ephyra-prop/shrink-ops`."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.ephyra-prop :as eprop]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.io IOException]
           [java.net SocketTimeoutException]
           [java.time Instant ZoneOffset]
           [java.time.format DateTimeFormatter]
           [java.util.concurrent TimeoutException]
           [software.amazon.awssdk.core.exception SdkClientException]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- make-node-client
  ([test node]
   (make-node-client test node nil))
  ([test node timeout-ms]
   (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                    :access-key (:access-key test "rustfsadmin")
                    :secret-key (:secret-key test "rustfsadmin")
                    :timeout-ms (long (or timeout-ms (:request-timeout-ms test 5000)))})))

(defn transient-chaos-error?
  "True when `e` (Throwable or classified map) represents a transient chaos
  network, timeout, connection, or 503/502/504/408/429 availability error
  expected under nemesis faults. Never returns true for HTTP 500 InternalError,
  404 NotFound, or 4xx client/protocol rejections."
  [e]
  (if (map? e)
    (let [{:keys [class status code message]} e
          msg (str (or message ""))]
      (cond
        (= 500 status) false
        (= "InternalError" code) false
        (= :not-found class) false
        (#{408 429 502 503 504} status) true
        (contains? #{"ServiceUnavailable" "SlowDown" "RequestTimeout"} code) true
        (and (nil? status)
             (or (contains? #{"SdkClientException" "SocketTimeoutException"
                              "ConnectException" "ConnectTimeoutException"
                              "UnknownHostException" "NoHttpResponseException"
                              "ConnectionClosedException" "IOException" "EOFException"
                              "ApiCallTimeoutException" "ApiCallAttemptTimeoutException"
                              "TimeoutException"}
                            code)
                 (boolean (re-find #"(?i)timed\s*out|timeout|connection|refused|reset|failed to respond|eof|closed|socket|broken pipe"
                                   msg))))
        true
        :else false))
    (when (instance? Throwable e)
      (let [^Throwable t e]
        (if (instance? S3Exception t)
          (let [{:keys [status code]} (s3/classify-exception t)]
            (and (not= 500 status)
                 (not= "InternalError" code)
                 (or (contains? #{408 429 502 503 504} status)
                     (contains? #{"ServiceUnavailable" "SlowDown" "RequestTimeout"} code))))
          (let [causes (take-while some? (iterate #(.getCause ^Throwable %) t))]
            (boolean
             (some #(or (instance? SdkClientException %)
                        (instance? IOException %)
                        (instance? TimeoutException %))
                   causes))))))))

(defn timeout-exception?
  "True when `e` (Throwable or classified map) or elapsed `dur-ms >= max-ms`
  indicates a request/socket/API timeout."
  [e dur-ms max-ms]
  (let [causes (when (instance? Throwable e)
                 (take-while some? (iterate #(.getCause ^Throwable %) ^Throwable e)))
        msg (cond
              (instance? Throwable e) (str/join " " (keep #(.getMessage ^Throwable %) causes))
              (map? e) (str (or (:message e) ""))
              :else (str (or e "")))
        code (cond
               (instance? Throwable e) (:code (s3/classify-exception e))
               (map? e) (:code e)
               :else nil)]
    (boolean
     (or (and (number? dur-ms) (number? max-ms) (>= (long dur-ms) (long max-ms)))
         (some #(or (instance? SocketTimeoutException %)
                    (instance? TimeoutException %))
               causes)
         (some #(re-find #"(?i)TimeoutException" (.getName (class %))) causes)
         (contains? #{"RequestTimeout" "SocketTimeoutException" "TimeoutException"
                      "ApiCallTimeoutException" "ApiCallAttemptTimeoutException"}
                    code)
         (re-find #"(?i)timed\s*out|timeout" msg)))))

(defn- handle-write-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (if (and (transient-chaos-error? e)
             (not= 500 status)
             (not= "InternalError" code))
      (assoc op :type :info :error [class status code message])
      (assoc op :type :fail :error [class status code message]))))

(defn- handle-read-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (if (and (transient-chaos-error? e)
             (not= 500 status)
             (not= "InternalError" code))
      (assoc op :type :info :error [class status code message])
      (assoc op :type :fail :error [class status code message]))))

(defn- handle-final-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- retry-transient-read!
  "Retry post-heal idempotent reads briefly on stale keep-alive transport
  resets (`SdkClientException` / `IOException` with nil HTTP status), never
  swallowing S3 HTTP 404/4xx/500/503 responses."
  ([f] (retry-transient-read! 4 250 f))
  ([max-attempts delay-ms f]
   (loop [attempt 1]
     (let [res (try
                 {:ok? true :val (f)}
                 (catch Throwable e
                   {:ok? false :err e}))]
       (if (:ok? res)
         (:val res)
         (let [^Throwable e (:err res)
               {:keys [status]} (s3/classify-exception e)]
           (if (and (< attempt (long max-attempts))
                    (nil? status)
                    (not (instance? S3Exception e))
                    (transient-chaos-error? e))
             (do (Thread/sleep (long delay-ms))
                 (recur (inc attempt)))
             (throw e))))))))

(defn- error->classified-map
  [err]
  (cond
    (map? err)
    (or (:classified err) err)

    (sequential? err)
    (let [[cls status code msg] err]
      {:class cls :status status :code code :message msg})

    :else nil))

(defn- http-500-op-error?
  [op]
  (let [err (:error op)
        c (error->classified-map err)]
    (boolean
     (or (= 500 (:status c))
         (= "InternalError" (:code c))
         (and (map? err) (= 500 (:status err)))))))

(defn- fatal-read-op-failure?
  "True when a read op (`:ssec-range-get`, `:get-version`, `:folded-list`, `:obs-get`)
  represents a hard failure (data mismatch, 404, 4xx, 500 InternalError, or
  non-transient error), never a transient chaos 503/network/connection error."
  [op]
  (let [t (:type op)]
    (cond
      (= :info t)
      (http-500-op-error? op)

      (= :fail t)
      (let [err (:error op)
            c (error->classified-map err)]
        (cond
          (http-500-op-error? op) true
          (and (map? err) (:reason err)) true
          (keyword? err) true
          (and (map? c) (transient-chaos-error? c)) false
          :else true))

      :else false)))

(defn- fatal-write-op-failure?
  [op]
  (or (= :fail (:type op))
      (and (= :info (:type op)) (http-500-op-error? op))))

;; ---------------------------------------------------------------------------
;; Ephyra Replay, Verify-Trace & ddmin Shrinker Execution Wiring
;; ---------------------------------------------------------------------------

(def ^:private ssec-key-ring
  {:k1 (s3/deterministic-ssec-key 1)
   :k2 (s3/deterministic-ssec-key 2)
   :wrong-key (s3/deterministic-ssec-key 999)})

(defn- resolve-ssec-key
  [kid]
  (when kid
    (or (get ssec-key-ring kid)
        (s3/deterministic-ssec-key kid))))

(defn resolve-ephyra-plan
  "Resolve `--ephyra-seed` and `--ephyra-replay` into
  `{:seed :ops :replay? :mode}`."
  [opts default-len]
  (let [base-seed (long (or (:ephyra-seed opts) 20261208))
        p1-bytes (long (or (:part1-bytes opts) (:multipart-part-bytes opts) s3/s3-min-part-size))
        p2-bytes (long (or (:part2-bytes opts) 4096))
        versioned? (if (contains? opts :versioned?) (boolean (:versioned? opts)) true)
        replay (when-let [spec (:ephyra-replay opts)]
                 (eprop/parse-replay-spec spec))]
    (cond
      (= :ops (:mode replay))
      {:seed (or (:seed replay) base-seed)
       :ops (:ops replay)
       :replay? true
       :mode :ops}

      (= :seed (:mode replay))
      {:seed (:seed replay)
       :ops (eprop/generate-ops (:seed replay)
                                :iteration (:iteration replay 0)
                                :length default-len
                                :versioned? versioned?
                                :part1-bytes p1-bytes
                                :part2-bytes p2-bytes)
       :replay? true
       :mode :seed}

      :else
      {:seed base-seed
       :ops (eprop/generate-ops base-seed
                                :length default-len
                                :versioned? versioned?
                                :part1-bytes p1-bytes
                                :part2-bytes p2-bytes)
       :replay? false
       :mode :default})))

(defn execute-prop-op!
  "Execute a single `ephyra_prop` operation descriptor against `conn` and
  `bucket`, returning an observed map suitable for `ephyra_prop/verify-trace`."
  [conn bucket op & {:keys [max-batch-ms] :or {max-batch-ms 8000}}]
  (case (:op op)
    :put
    (let [{:keys [key ssec-key-id if-match if-none-match]} op
          payload (eprop/op-payload-bytes op)
          ssec-k (resolve-ssec-key ssec-key-id)]
      (try
        (let [res (apply s3/put-object! conn bucket key payload
                         (cond-> []
                           ssec-k (into [:ssec-key ssec-k])
                           if-match (into [:if-match if-match])
                           if-none-match (into [:if-none-match if-none-match])))]
          {:status 200
           :version-id (:version-id res)
           :etag (:etag res)
           :sha256 (:sha256 res)
           :size (alength payload)})
        (catch Throwable e
          (select-keys (s3/classify-exception e) [:status :code :class :message]))))

    :mpu-complete
    (let [{:keys [key parts ssec-key-id checksum-algorithm complete-with-ssec? reverse-order?]
           :or {complete-with-ssec? true reverse-order? false}} op
          ssec-k (resolve-ssec-key ssec-key-id)
          ordered-parts (sort-by :part-number parts)
          upload-parts (if reverse-order? (reverse ordered-parts) ordered-parts)
          upload-id (atom nil)
          completed? (atom false)]
      (try
        (let [uid (apply s3/create-multipart-upload! conn bucket key
                         (cond-> []
                           ssec-k (into [:ssec-key ssec-k])
                           checksum-algorithm (into [:checksum-algorithm checksum-algorithm])))
              _ (reset! upload-id uid)
              uploaded (mapv (fn [{:keys [part-number] :as part}]
                               (let [pdata (eprop/op-payload-bytes part)]
                                 (apply s3/upload-part! conn bucket key uid part-number pdata
                                        (cond-> []
                                          ssec-k (into [:ssec-key ssec-k])
                                          (= "SHA256" checksum-algorithm) (into [:checksum-sha256 :auto])
                                          (= "CRC32" checksum-algorithm) (into [:checksum-crc32 :auto])))))
                             upload-parts)
              completed-parts (sort-by :part-number uploaded)
              res (apply s3/complete-multipart-upload! conn bucket key uid completed-parts
                         (cond-> []
                           (and ssec-k complete-with-ssec?) (into [:ssec-key ssec-k])))]
          (reset! completed? true)
          {:status 200
           :version-id (:version-id res)
           :etag (:etag res)})
        (catch Throwable e
          (select-keys (s3/classify-exception e) [:status :code :class :message]))
        (finally
          (when (and @upload-id (not @completed?))
            (try (s3/abort-multipart! conn bucket key @upload-id) (catch Throwable _))))))

    :get
    (let [{:keys [key version-id ssec-key-id]} op
          ssec-k (resolve-ssec-key ssec-key-id)]
      (try
        (let [res (apply s3/get-object! conn bucket key
                         (cond-> []
                           version-id (into [:version-id version-id])
                           ssec-k (into [:ssec-key ssec-k])))]
          {:status (or (:status res) 200)
           :version-id (:version-id res)
           :length (:length res)
           :sha256 (:sha256 res)})
        (catch Throwable e
          (select-keys (s3/classify-exception e) [:status :code :class :message]))))

    :get-range
    (let [{:keys [key version-id ssec-key-id range-spec suffix-bytes]} op
          ssec-k (resolve-ssec-key ssec-key-id)
          range-arg (cond
                      (some? suffix-bytes) (str "bytes=-" (long suffix-bytes))
                      (sequential? range-spec) range-spec
                      :else (throw (ex-info "Invalid :get-range op; expected :suffix-bytes or :range-spec."
                                            {:op op})))]
      (try
        (let [res (apply s3/get-object! conn bucket key
                         (cond-> [:range range-arg]
                           version-id (into [:version-id version-id])
                           ssec-k (into [:ssec-key ssec-k])))]
          {:status (or (:status res) 206)
           :version-id (:version-id res)
           :length (:length res)
           :content-range (:content-range res)
           :sha256 (:sha256 res)})
        (catch Throwable e
          (select-keys (s3/classify-exception e) [:status :code :class :message]))))

    :delete
    (let [{:keys [key version-id]} op]
      (try
        (let [res (apply s3/delete-object! conn bucket key
                         (cond-> []
                           version-id (into [:version-id version-id])))]
          {:status 204
           :key key
           :version-id (:version-id res)
           :delete-marker? (:delete-marker? res)})
        (catch Throwable e
          (select-keys (s3/classify-exception e) [:status :code :class :message]))))

    :batch-delete
    (let [entries (:entries op)
          t0 (System/nanoTime)]
      (try
        (let [res (s3/delete-objects! conn bucket entries :timeout-ms (long max-batch-ms))
              dur-ms (quot (- (System/nanoTime) t0) 1000000)
              deadlock? (>= dur-ms (long max-batch-ms))]
          {:status (if deadlock? 504 200)
           :errors (:errors res)
           :deleted-keys (set (map :key (:deleted res)))
           :duration-ms dur-ms
           :deadlock-suspected? deadlock?})
        (catch Throwable e
          (let [dur-ms (quot (- (System/nanoTime) t0) 1000000)
                classified (s3/classify-exception e)]
            (assoc (select-keys classified [:status :code :class :message])
                   :duration-ms dur-ms
                   :deadlock-suspected? (timeout-exception? e dur-ms max-batch-ms))))))

    :list-v2
    (let [{:keys [prefix delimiter start-after max-keys]} op]
      (try
        (let [res (s3/list-objects! conn bucket
                                    :prefix prefix
                                    :delimiter delimiter
                                    :start-after start-after
                                    :max-keys max-keys
                                    :structured? true
                                    :paginate? false)]
          {:status 200
           :keys (vec (:keys res))
           :common-prefixes (vec (:common-prefixes res))
           :truncated? (boolean (:truncated? res))})
        (catch Throwable e
          (select-keys (s3/classify-exception e) [:status :code :class :message]))))

    :list-versions
    (let [{:keys [prefix]} op]
      (try
        (let [res (s3/list-versions! conn bucket :prefix prefix)]
          {:status 200
           :versions (vec (:versions res))
           :delete-markers (vec (:delete-markers res))})
        (catch Throwable e
          (select-keys (s3/classify-exception e) [:status :code :class :message]))))

    (throw (ex-info "Unknown Ephyra property op." {:op op}))))

(defn run-trace-against-client!
  "Execute `ops` sequentially against `conn` in `bucket` and verify the trace
  with `ephyra_prop/verify-trace`."
  [conn bucket ops & {:keys [versioned? max-batch-ms]
                      :or {versioned? true max-batch-ms 8000}}]
  (let [ops-vec (vec ops)
        trace (mapv (fn [op]
                      {:op op
                       :observed (execute-prop-op! conn bucket op :max-batch-ms max-batch-ms)})
                    ops-vec)
        verdict (eprop/verify-trace (eprop/initial-model :versioned? versioned?) trace)]
    {:trace trace
     :verdict verdict}))

(defn- purge-temp-bucket!
  [conn bucket versioned?]
  (try
    (s3/purge-and-delete-bucket! conn bucket :versioned? versioned?)
    (catch Throwable _)))

(defn replay-and-shrink!
  "Verify `ops` (or `existing-trace`) with `ephyra_prop/verify-trace`. On failure,
  invoke `ephyra_prop/shrink-ops-with-stats` (ddmin) against fresh isolated
  buckets (or `eval-ops-fn` when provided) to minimize the failing trace."
  [conn bucket ops & {:keys [versioned? max-batch-ms shrink? max-shrink-evals eval-ops-fn existing-trace]
                      :or {versioned? true max-batch-ms 8000 shrink? true max-shrink-evals 128}}]
  (let [ops-vec (vec ops)
        {:keys [trace verdict]} (if (some? existing-trace)
                                  {:trace (vec existing-trace)
                                   :verdict (eprop/verify-trace (eprop/initial-model :versioned? versioned?)
                                                                existing-trace)}
                                  (run-trace-against-client! conn bucket ops-vec
                                                             :versioned? versioned?
                                                             :max-batch-ms max-batch-ms))]
    (if (:valid? verdict)
      {:valid? true
       :steps (count ops-vec)
       :trace trace
       :verdict verdict}
      (let [shrink-res
            (when shrink?
              (let [eval-counter (atom 0)
                    failing-pred
                    (fn [cand]
                      (let [cand-vec (vec cand)]
                        (cond
                          (= cand-vec ops-vec)
                          true

                          (empty? cand-vec)
                          false

                          eval-ops-fn
                          (boolean (eval-ops-fn cand-vec))

                          :else
                          (let [attempt (swap! eval-counter inc)
                                tmp-bucket (str bucket "-shrink-" attempt "-" (subs (str (random-uuid)) 0 8))]
                            (try
                              (s3/ensure-bucket! conn tmp-bucket :versioned? versioned?)
                              (let [{cand-verdict :verdict}
                                    (run-trace-against-client! conn tmp-bucket cand-vec
                                                               :versioned? versioned?
                                                               :max-batch-ms max-batch-ms)]
                                (not (:valid? cand-verdict)))
                              (finally
                                (purge-temp-bucket! conn tmp-bucket versioned?)))))))]
                (eprop/shrink-ops-with-stats ops-vec failing-pred {:max-evals max-shrink-evals})))]
        (cond-> {:valid? false
                 :steps (count ops-vec)
                 :trace trace
                 :verdict verdict
                 :initial-ops ops-vec}
          shrink-res (assoc :minimal-ops (:minimal-ops shrink-res)
                            :shrink-stats (dissoc shrink-res :minimal-ops)))))))

(defn- invoke-ephyra-replay!
  [conn bucket state op & {:keys [versioned? max-batch-ms] :or {versioned? true max-batch-ms 8000}}]
  (case (:f op)
    :ephyra-op
    (let [{:keys [step op-spec]} (:value op)]
      (try
        (let [observed (execute-prop-op! conn bucket op-spec :max-batch-ms max-batch-ms)]
          (swap! state update :replay-trace (fnil conj [])
                 {:step step :op op-spec :observed observed})
          (assoc op :type :ok :value {:step step :op (:op op-spec) :observed observed}))
        (catch Throwable e
          (handle-final-err op e))))

    :ephyra-verify-trace
    (let [{:keys [ops seed]} (:value op)
          v? (if (contains? (:value op) :versioned?) (boolean (:versioned? (:value op))) versioned?)
          recorded (->> (:replay-trace @state)
                        (sort-by :step)
                        (mapv #(select-keys % [:op :observed])))
          ops-vec (vec (or ops (map :op recorded)))
          res (replay-and-shrink! conn bucket ops-vec
                                  :versioned? v?
                                  :max-batch-ms max-batch-ms
                                  :existing-trace recorded)]
      (if (:valid? res)
        (assoc op :type :ok :value {:valid? true
                                    :seed seed
                                    :steps (:steps res)})
        (assoc op :type :fail :error {:reason :ephyra-replay-invariant-violation
                                      :seed seed
                                      :steps (:steps res)
                                      :failures (get-in res [:verdict :failures])
                                      :minimal-ops (:minimal-ops res)
                                      :shrink-stats (:shrink-stats res)})))))

(defn- ephyra-replay-seq-gen
  [plan versioned?]
  (let [ops-vec (vec (:ops plan))
        verify-op (gen/once {:type :invoke
                             :f :ephyra-verify-trace
                             :value {:ops ops-vec
                                     :seed (:seed plan)
                                     :versioned? versioned?}})]
    (if (seq ops-vec)
      (gen/phases
       (apply gen/phases
              (map-indexed (fn [idx op-spec]
                             (gen/once {:type :invoke
                                        :f :ephyra-op
                                        :value {:step idx :op-spec op-spec}}))
                           ops-vec))
       verify-op)
      verify-op)))

(defn- ephyra-replay-phased-gen
  [plan versioned?]
  (fn [_opts _nem-pkg _recovery-gen]
    (gen/clients (ephyra-replay-seq-gen plan versioned?))))

(defn- check-ephyra-replay-history
  [client-ops]
  (let [verify-oks (filter #(and (= :ok (:type %)) (= :ephyra-verify-trace (:f %))) client-ops)
        verify-fails (filter #(and (#{:fail :info} (:type %)) (= :ephyra-verify-trace (:f %))) client-ops)
        op-fails (filter #(and (#{:fail :info} (:type %)) (= :ephyra-op (:f %))) client-ops)]
    (cond
      (or (seq verify-fails) (seq op-fails))
      {:valid? false
       :reason :ephyra-replay-invariant-violation
       :verify-fails (mapv #(select-keys % [:node :error]) verify-fails)
       :op-fails (mapv #(select-keys % [:node :error]) op-fails)
       :minimal-ops (some #(get-in % [:error :minimal-ops]) verify-fails)
       :shrink-stats (some #(get-in % [:error :shrink-stats]) verify-fails)}

      (seq verify-oks)
      {:valid? true
       :replay? true
       :steps (get-in (first verify-oks) [:value :steps])}

      :else
      {:valid? false
       :reason :vacuous-replay-coverage})))

(defn- replay-workload-overrides
  [plan versioned?]
  (when (:replay? plan)
    {:warmup-generator nil
     :generator (ephyra-replay-seq-gen plan versioned?)
     :final-generator nil
     :phased-generator-fn (ephyra-replay-phased-gen plan versioned?)
     :replay-plan plan}))

;; ---------------------------------------------------------------------------
;; 1. :ephyra-ssec-mpu-versions
;; ---------------------------------------------------------------------------

(defrecord SsecMpuVersionsClient [conn bucket state part1-bytes part2-bytes]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node) :node node))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? true)
        (finally (s3/close-client! c)))))

  (invoke! [this _test op]
    (let [op (assoc op :node (:node this))]
      (case (:f op)
        (:ephyra-op :ephyra-verify-trace)
        (invoke-ephyra-replay! conn bucket state op :versioned? true)

        :ssec-put
        (let [{:keys [key payload-seed size ssec-key-id]
               :or {size 4096 ssec-key-id :k1}} (:value op)
              payload (eprop/op-payload-bytes {:payload-seed payload-seed :size size})
              ssec-k (resolve-ssec-key ssec-key-id)]
          (try
            (let [res (if ssec-k
                        (s3/put-object! conn bucket key payload :ssec-key ssec-k)
                        (s3/put-object! conn bucket key payload))
                  vid (:version-id res)
                  rec {:key key
                       :version-id vid
                       :sha256 (:sha256 res)
                       :size (alength payload)
                       :ssec-key-id ssec-key-id}]
              (if (or (str/blank? vid) (= "null" vid))
                (assoc op :type :fail :error {:reason :missing-version-id-on-versioned-bucket
                                              :key key :res res})
                (do
                  (swap! state update :versions conj rec)
                  (assoc op :type :ok :value rec))))
            (catch Throwable e
              (handle-write-err op e))))

        :ssec-mpu-complete
        (let [{:keys [key payload-seed ssec-key-id checksum-algorithm complete-with-ssec? reverse-order?]
               :or {ssec-key-id :k1 complete-with-ssec? true reverse-order? true}} (:value op)
              p1-sz (long (or (get-in op [:value :part1-size]) part1-bytes))
              p2-sz (long (or (get-in op [:value :part2-size]) part2-bytes))
              p1 (s3/multipart-part-bytes (or payload-seed 1) 1 p1-sz)
              p2 (s3/multipart-part-bytes (or payload-seed 1) 2 p2-sz)
              ssec-k (resolve-ssec-key ssec-key-id)
              expected-sha (s3/sha256-hex-chunks [p1 p2])
              seam-start (max 0 (- p1-sz 64))
              seam-end (dec (min (+ p1-sz p2-sz) (+ p1-sz 64)))
              seam-len (inc (- seam-end seam-start))
              seam-bytes (byte-array seam-len)
              _ (let [p1-take (max 0 (- p1-sz seam-start))
                      p2-take (- seam-len p1-take)]
                  (when (pos? p1-take)
                    (System/arraycopy p1 (int seam-start) seam-bytes 0 (int p1-take)))
                  (when (pos? p2-take)
                    (System/arraycopy p2 0 seam-bytes (int p1-take) (int p2-take))))
              seam-sha (s3/sha256-hex seam-bytes)
              upload-id (atom nil)
              complete-attempted? (atom false)]
          (try
            (let [uid (apply s3/create-multipart-upload! conn bucket key
                             (cond-> []
                               ssec-k (into [:ssec-key ssec-k])
                               checksum-algorithm (into [:checksum-algorithm checksum-algorithm])))
                  _ (reset! upload-id uid)
                  up-fn (fn [pn ^bytes data]
                          (apply s3/upload-part! conn bucket key uid pn data
                                 (cond-> []
                                   ssec-k (into [:ssec-key ssec-k])
                                   (= "SHA256" checksum-algorithm) (into [:checksum-sha256 :auto])
                                   (= "CRC32" checksum-algorithm) (into [:checksum-crc32 :auto]))))
                  [r1 r2] (if reverse-order?
                            (let [u2 (up-fn 2 p2)
                                  u1 (up-fn 1 p1)]
                              [u1 u2])
                            [(up-fn 1 p1) (up-fn 2 p2)])
                  _ (reset! complete-attempted? true)
                  res (apply s3/complete-multipart-upload! conn bucket key uid [r1 r2]
                             (if (and ssec-k complete-with-ssec?)
                               [:ssec-key ssec-k]
                               []))]
              (if (and ssec-k checksum-algorithm (not complete-with-ssec?))
                (assoc op :type :fail :error {:reason :expected-400-keyless-ssec-checksum-complete
                                              :res res})
                (let [vid (:version-id res)
                      rec {:key key
                           :version-id vid
                           :sha256 expected-sha
                           :size (+ p1-sz p2-sz)
                           :part1-size p1-sz
                           :part2-size p2-sz
                           :seam-start seam-start
                           :seam-end seam-end
                           :seam-sha256 seam-sha
                           :ssec-key-id ssec-key-id
                           :mpu? true}]
                  (if (or (str/blank? vid) (= "null" vid))
                    (assoc op :type :fail :error {:reason :missing-version-id-on-versioned-mpu
                                                  :key key :res res})
                    (do
                      (swap! state update :versions conj rec)
                      (assoc op :type :ok :value rec))))))
            (catch Throwable e
              (let [classified (s3/classify-exception e)]
                (if (and (not complete-with-ssec?)
                         ssec-k
                         checksum-algorithm
                         @complete-attempted?
                         (= 400 (:status classified)))
                  (do
                    (when @upload-id
                      (try (s3/abort-multipart! conn bucket key @upload-id) (catch Throwable _)))
                    (assoc op :type :ok :value {:key key :keyless-ssec-checksum-400? true
                                                :status (:status classified) :code (:code classified)}))
                  (do
                    (when (and @upload-id
                               (or (not @complete-attempted?)
                                   (#{:definite-fail :precondition :not-found} (:class classified))))
                      (try (s3/abort-multipart! conn bucket key @upload-id) (catch Throwable _)))
                    (let [err-op (handle-write-err op e)]
                      (if @complete-attempted?
                        err-op
                        (assoc err-op :error [:ssec-mpu-before-complete classified])))))))))

        :ssec-range-get
        (let [{:keys [mode]} (:value op)]
          (case mode
            :zero-byte-suffix-416
            (let [k (or (:key (:value op)) "ephyra-zero-byte")
                  ssec-k (resolve-ssec-key (:ssec-key-id (:value op)))]
              (try
                (let [resp (apply s3/get-object! conn bucket k
                                  (cond-> [:range "bytes=-16"]
                                    ssec-k (into [:ssec-key ssec-k])))]
                  (assoc op :type :fail :error {:reason :expected-416-on-zero-byte-suffix
                                                :key k
                                                :status (:status resp)
                                                :length (:length resp)}))
                (catch Throwable e
                  (let [{:keys [status code]} (s3/classify-exception e)]
                    (if (= 416 status)
                      (assoc op :type :ok :value {:key k :status 416 :code code :zero-byte-416? true})
                      (handle-read-err op e))))))

            :wrong-ssec-key
            (if-let [sample (first (filter :ssec-key-id (:versions @state)))]
              (try
                (let [resp (s3/get-object! conn bucket (:key sample)
                                           :version-id (:version-id sample)
                                           :ssec-key (resolve-ssec-key :wrong-key))]
                  (assoc op :type :fail :error {:reason :wrong-ssec-key-accepted
                                                :status (:status resp)}))
                (catch Throwable e
                  (let [{:keys [status code]} (s3/classify-exception e)]
                    (if (#{400 403} status)
                      (assoc op :type :ok :value {:key (:key sample) :status status :code code :wrong-key-rejected? true})
                      (handle-read-err op e)))))
              (assoc op :type :fail :error :no-ssec-versions-yet))

            ;; Default: cross-part MPU seam range read (or any recorded object range read)
            (if-let [sample (or (first (filter :mpu? (reverse (:versions @state))))
                                (first (filter #(pos? (long (:size % 0))) (reverse (:versions @state)))))]
              (let [start (long (or (:seam-start sample) 0))
                    end (long (or (:seam-end sample) (dec (min 64 (long (:size sample))))))
                    expected-len (inc (- end start))
                    ssec-k (resolve-ssec-key (:ssec-key-id sample))]
                (try
                  (let [resp (apply s3/get-object-range! conn bucket (:key sample) start end
                                    (cond-> [:version-id (:version-id sample)]
                                      ssec-k (into [:ssec-key ssec-k])))
                        match? (and (= 206 (:status resp))
                                    (= expected-len (:length resp))
                                    (or (nil? (:seam-sha256 sample))
                                        (= (:seam-sha256 sample) (:sha256 resp))))]
                    (if match?
                      (assoc op :type :ok :value (assoc (select-keys resp [:status :length :sha256 :content-range])
                                                        :key (:key sample)
                                                        :version-id (:version-id sample)
                                                        :expected-sha256 (:seam-sha256 sample)))
                      (assoc op :type :fail :error {:reason :cross-part-range-mismatch
                                                    :expected {:length expected-len :sha256 (:seam-sha256 sample)}
                                                    :observed (select-keys resp [:status :length :sha256 :content-range])})))
                  (catch Throwable e
                    (handle-read-err op e))))
              (assoc op :type :fail :error :no-range-versions-yet))))

        :delete-marker
        (if-let [k (or (get-in op [:value :key])
                       (:key (last (:versions @state))))]
          (try
            (let [{:keys [version-id delete-marker?] :as res} (s3/delete-object! conn bucket k)]
              (if (and delete-marker? (not (str/blank? version-id)) (not= "null" version-id))
                (do
                  (swap! state update :markers conj {:key k :version-id version-id})
                  (assoc op :type :ok :value {:key k :version-id version-id :delete-marker? true}))
                (assoc op :type :fail :error {:reason :missing-delete-marker-on-versioned-bucket
                                              :key k :res res})))
            (catch Throwable e
              (handle-write-err op e)))
          (assoc op :type :fail :error :no-versions-to-delete))

        :get-version
        (if-let [sample (when-let [items (seq (:versions @state))] (rand-nth items))]
          (let [ssec-k (resolve-ssec-key (:ssec-key-id sample))]
            (try
              (let [resp (apply s3/get-object! conn bucket (:key sample)
                                (cond-> [:version-id (:version-id sample)]
                                  ssec-k (into [:ssec-key ssec-k])))]
                (if (= (:sha256 sample) (:sha256 resp))
                  (assoc op :type :ok :value {:key (:key sample)
                                              :version-id (:version-id sample)
                                              :expected-sha256 (:sha256 sample)
                                              :sha256 (:sha256 resp)})
                  (assoc op :type :fail :error {:reason :version-sha256-mismatch
                                                :key (:key sample)
                                                :version-id (:version-id sample)
                                                :expected (:sha256 sample)
                                                :actual (:sha256 resp)})))
              (catch Throwable e
                (handle-read-err op e))))
          (assoc op :type :fail :error :no-versions-recorded))

        :final-verify
        (try
          (let [{:keys [versions delete-markers]} (retry-transient-read! #(s3/list-versions! conn bucket))
                listed-vids (set (map (juxt :key :version-id) versions))
                listed-mids (set (map (juxt :key :version-id) delete-markers))
                recorded-vs (:versions @state)
                recorded-ms (:markers @state)
                missing-vs (vec (remove #(contains? listed-vids [(:key %) (:version-id %)]) recorded-vs))
                missing-ms (vec (remove #(contains? listed-mids [(:key %) (:version-id %)]) recorded-ms))
                corrupt-vs (vec
                            (for [v recorded-vs
                                  :let [ssec-k (resolve-ssec-key (:ssec-key-id v))
                                        actual (try
                                                 (retry-transient-read!
                                                  #(apply s3/get-object! conn bucket (:key v)
                                                          (cond-> [:version-id (:version-id v)]
                                                            ssec-k (into [:ssec-key ssec-k]))))
                                                 (catch Throwable e
                                                   {:error (s3/classify-exception e)}))]
                                  :when (not= (:sha256 v) (:sha256 actual))]
                              {:key (:key v) :version-id (:version-id v)
                               :expected (:sha256 v) :actual actual}))
                latest-dm-keys (set (map :key (filter :latest? delete-markers)))
                resurrected (vec
                             (for [k latest-dm-keys
                                   :let [probe (try
                                                 {:status (:status (retry-transient-read! #(s3/get-object! conn bucket k)))}
                                                 (catch Throwable e
                                                   (s3/classify-exception e)))]
                                   :when (not= :not-found (:class probe))]
                               {:key k :probe probe}))
                ok? (and (empty? missing-vs)
                         (empty? missing-ms)
                         (empty? corrupt-vs)
                         (empty? resurrected))]
            (if ok?
              (assoc op :type :ok :value {:verified-versions (count recorded-vs)
                                          :verified-markers (count recorded-ms)
                                          :latest-dm-keys (count latest-dm-keys)})
              (assoc op :type :fail :error {:missing-versions missing-vs
                                            :missing-markers missing-ms
                                            :corrupt-versions corrupt-vs
                                            :resurrected-delete-markers resurrected})))
          (catch Throwable e
            (handle-final-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn ssec-mpu-versions-checker
  "Checker for `:ephyra-ssec-mpu-versions` verifying SSE-C Put/MPU cross-part
  range integrity, 0-byte suffix range 416, wrong-key rejection, keyless
  SSE-C+checksum MPU 400 gate, DeleteMarker durability, and post-heal consistency."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [client-ops (vec (h/filter #(not= :nemesis (:process %)) history))]
        (cond
          (empty? client-ops)
          {:valid? :unknown :reason :empty-history}

          (some #(#{:ephyra-op :ephyra-verify-trace} (:f %)) client-ops)
          (check-ephyra-replay-history client-ops)

          :else
          (let [oks (filter #(= :ok (:type %)) client-ops)
                put-oks (count (filter #(#{:ssec-put :ssec-mpu-complete} (:f %)) oks))
                range-oks (count (filter #(= :ssec-range-get (:f %)) oks))
                final-oks (filter #(= :final-verify (:f %)) oks)
                put-fails (filter #(and (= :ssec-put (:f %)) (fatal-write-op-failure? %)) client-ops)
                mpu-fails (filter #(and (= :ssec-mpu-complete (:f %)) (fatal-write-op-failure? %)) client-ops)
                delete-fails (filter #(and (= :delete-marker (:f %)) (fatal-write-op-failure? %)) client-ops)
                range-fails (filter #(and (= :ssec-range-get (:f %)) (fatal-read-op-failure? %)) client-ops)
                version-fails (filter #(and (= :get-version (:f %)) (fatal-read-op-failure? %)) client-ops)
                final-fails (filter #(and (= :final-verify (:f %)) (#{:fail :info} (:type %))) client-ops)]
            (cond
              (or (seq put-fails) (seq mpu-fails) (seq delete-fails)
                  (seq final-fails) (seq range-fails) (seq version-fails))
              {:valid? false
               :reason :ssec-mpu-version-invariant-violation
               :put-fails (mapv #(select-keys % [:node :error]) put-fails)
               :mpu-fails (mapv #(select-keys % [:node :error]) mpu-fails)
               :delete-fails (mapv #(select-keys % [:node :error]) delete-fails)
               :final-verify-fails (mapv #(select-keys % [:node :error]) final-fails)
               :range-fails (mapv #(select-keys % [:node :error]) range-fails)
               :version-fails (mapv #(select-keys % [:node :error]) version-fails)}

              (or (zero? put-oks) (zero? range-oks) (empty? final-oks))
              {:valid? false
               :reason :vacuous-coverage
               :put-oks put-oks
               :range-oks range-oks
               :final-verify-oks (count final-oks)}

              :else
              {:valid? true
               :put-oks put-oks
               :range-oks range-oks
               :final-verify-nodes (count final-oks)})))))))

(defn ssec-mpu-versions-workload
  "Jepsen workload exercising SSE-C Put, SSE-C+Checksum MPU (including keyless
  400 gate), cross-part Range GET, 0-byte suffix Range 416, and versioned
  DeleteMarker durability under nemesis faults."
  [opts]
  (let [state (atom {:versions [] :markers [] :replay-trace []})
        plan (resolve-ephyra-plan (assoc opts :versioned? true) 16)
        seq-id (atom 0)
        key-count (max 2 (long (:key-count opts 4)))
        part1-bytes (max s3/s3-min-part-size (:multipart-part-bytes opts s3/s3-min-part-size))
        part2-bytes 4096
        zero-key "ephyra-zero-byte"
        ssec-zero-key "ephyra-ssec-zero-byte"
        warmup (gen/phases
                (gen/once {:type :invoke :f :ssec-put
                           :value {:key zero-key :payload-seed 0 :size 0 :ssec-key-id nil}})
                (gen/once {:type :invoke :f :ssec-range-get
                           :value {:mode :zero-byte-suffix-416 :key zero-key}})
                (gen/once {:type :invoke :f :ssec-put
                           :value {:key ssec-zero-key :payload-seed 0 :size 0 :ssec-key-id :k1}})
                (gen/once {:type :invoke :f :ssec-range-get
                           :value {:mode :zero-byte-suffix-416 :key ssec-zero-key :ssec-key-id :k1}})
                (gen/once {:type :invoke :f :ssec-mpu-complete
                           :value {:key "ephyra-mpu-keyless-400" :payload-seed 9 :ssec-key-id :k1
                                   :checksum-algorithm "CRC32" :complete-with-ssec? false}})
                (gen/once {:type :invoke :f :ssec-mpu-complete
                           :value {:key "ephyra-mpu-seam-0" :payload-seed (:seed plan)
                                   :ssec-key-id :k1 :checksum-algorithm "SHA256"
                                   :complete-with-ssec? true :reverse-order? true}}))
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :ssec-put
                     :value {:key (str "ephyra-ssec-" (mod n key-count))
                             :payload-seed (+ (:seed plan) n)
                             :size (+ 1024 (* 256 (mod n 5)))
                             :ssec-key-id (if (even? n) :k1 :k2)}}))
        mpu-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :ssec-mpu-complete
                     :value {:key (str "ephyra-mpu-" (mod n key-count))
                             :payload-seed (+ (:seed plan) n)
                             :ssec-key-id :k1
                             :reverse-order? (odd? n)}}))
        range-gen (fn [_ _]
                    {:type :invoke :f :ssec-range-get
                     :value {:mode :cross-part-seam}})
        wrong-key-gen (fn [_ _]
                        {:type :invoke :f :ssec-range-get
                         :value {:mode :wrong-ssec-key}})
        get-ver-gen (fn [_ _] {:type :invoke :f :get-version})
        del-gen (fn [_ _]
                  (let [k (str "ephyra-ssec-" (rand-int key-count))]
                    {:type :invoke :f :delete-marker :value {:key k}}))]
    (merge {:client (SsecMpuVersionsClient. nil (:bucket opts "jepsen") state part1-bytes part2-bytes)
            :warmup-generator warmup
            :generator (gen/mix [put-gen put-gen mpu-gen range-gen wrong-key-gen get-ver-gen del-gen])
            :final-generator (gen/each-node (gen/once {:type :invoke :f :final-verify}))
            :checker (ssec-mpu-versions-checker)}
           (replay-workload-overrides plan true))))

;; ---------------------------------------------------------------------------
;; 2. :ephyra-batch-delete-folded-list
;; ---------------------------------------------------------------------------

(def ^:private folded-fixture-keys
  ["dir2/a/leaf"
   "dir2/a/b/c/deep1"
   "dir2/a/b/c/deep2"
   "dir2/a/z/item"
   "dir2/b/item"])

(defn- folded-fixture-model
  []
  (reduce (fn [m k]
            (first (eprop/step-model m {:op :put :key k :body (str "val-" k)})))
          (eprop/initial-model :versioned? false)
          folded-fixture-keys))

(defrecord BatchDeleteFoldedListClient [conn bucket max-batch-ms state]
  client/Client
  (open! [this test node]
    (let [batch-timeout (max (long (:request-timeout-ms test 5000))
                             (+ 1000 (long max-batch-ms)))]
      (assoc this
             :conn (make-node-client test node)
             :batch-conn (make-node-client test node batch-timeout)
             :node node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [this _test op]
    (let [op (assoc op :node (:node this))
          batch-client (or (:batch-conn this) conn)]
      (case (:f op)
        (:ephyra-op :ephyra-verify-trace)
        (invoke-ephyra-replay! batch-client bucket state op
                               :versioned? false
                               :max-batch-ms max-batch-ms)

        :seed-tree
        (try
          (doseq [k folded-fixture-keys]
            (s3/put-object! conn bucket k (str "val-" k)))
          (assoc op :type :ok :value {:seeded (count folded-fixture-keys)})
          (catch Throwable e
            (handle-write-err op e)))

        :put-batch-key
        (let [{:keys [key body]} (:value op)]
          (swap! state update-in [:in-flight-puts key] (fnil inc 0))
          (try
            (let [{:keys [etag]} (s3/put-object! conn bucket key (or body (str "batch-" key)))]
              (swap! state (fn [s]
                             (let [s' (update s :op-seq (fnil inc 0))]
                               (-> s'
                                   (assoc-in [:live-batch-keys key] etag)
                                   (update :deleted-batch-keys (fnil disj #{}) key)
                                   (assoc-in [:last-put-seq key] (:op-seq s'))))))
              (assoc op :type :ok :value {:key key :etag etag}))
            (catch Throwable e
              (let [err-op (handle-write-err op e)]
                (when (= :info (:type err-op))
                  (swap! state (fn [s]
                                 (let [s' (update s :op-seq (fnil inc 0))]
                                   (-> s'
                                       (update :deleted-batch-keys (fnil disj #{}) key)
                                       (assoc-in [:last-put-seq key] (:op-seq s')))))))
                err-op))
            (finally
              (swap! state update-in [:in-flight-puts key] #(max 0 (dec (long (or % 1))))))))

        :duplicate-batch-delete
        (let [entries (:entries (:value op))
              del-start-seq (:op-seq @state 0)
              t0 (System/nanoTime)]
          (try
            (let [res (s3/delete-objects! batch-client bucket entries :timeout-ms (long max-batch-ms))
                  dur-ms (quot (- (System/nanoTime) t0) 1000000)
                  deadlock? (>= dur-ms (long max-batch-ms))
                  target-keys (set (map :key entries))
                  err-keys (set (map :key (:errors res)))
                  deleted-ok-keys (set/difference target-keys err-keys)]
              (swap! state
                     (fn [s]
                       (reduce (fn [acc k]
                                 (if (and (zero? (long (get-in acc [:in-flight-puts k] 0)))
                                          (<= (long (get-in acc [:last-put-seq k] -1))
                                              (long del-start-seq)))
                                   (-> acc
                                       (update :deleted-batch-keys (fnil conj #{}) k)
                                       (update :live-batch-keys dissoc k))
                                   acc))
                               s
                               deleted-ok-keys)))
              (if (or deadlock? (seq (:errors res)))
                (assoc op :type :fail
                       :error {:reason (if deadlock? :batch-lock-deadlock-timeout :batch-delete-errors)
                               :duration-ms dur-ms
                               :errors (:errors res)})
                (assoc op :type :ok
                       :value {:duration-ms dur-ms
                               :deleted-count (count (:deleted res))
                               :target-keys (vec (sort target-keys))})))
            (catch Throwable e
              (let [dur-ms (quot (- (System/nanoTime) t0) 1000000)
                    classified (s3/classify-exception e)
                    timeout? (timeout-exception? e dur-ms max-batch-ms)
                    deadlock? (>= dur-ms (long max-batch-ms))
                    hard-fail? (or (= 500 (:status classified))
                                   (= "InternalError" (:code classified))
                                   (and (#{:definite-fail :precondition} (:class classified))
                                        (not (transient-chaos-error? e))))]
                (assoc op :type (if hard-fail? :fail :info)
                       :error {:duration-ms dur-ms
                               :timeout? timeout?
                               :deadlock-suspected? deadlock?
                               :classified classified})))))

        :folded-list
        (let [{:keys [prefix delimiter start-after max-keys]
               :or {prefix "dir2/a/" delimiter "/" start-after "dir2/a/b/c/deep"}} (:value op)
              expected (eprop/expected-list-v2 (folded-fixture-model)
                                               {:prefix prefix
                                                :delimiter delimiter
                                                :start-after start-after
                                                :max-keys max-keys})]
          (try
            (let [actual (s3/list-objects! conn bucket
                                           :prefix prefix
                                           :delimiter delimiter
                                           :start-after start-after
                                           :max-keys max-keys
                                           :structured? true
                                           :paginate? (nil? max-keys))
                  match? (and (= (:keys expected) (vec (:keys actual)))
                              (= (:common-prefixes expected) (vec (:common-prefixes actual)))
                              (= (boolean (:truncated? expected))
                                 (boolean (:truncated? actual))))]
              (if match?
                (assoc op :type :ok :value {:prefix prefix
                                            :start-after start-after
                                            :keys (vec (:keys actual))
                                            :common-prefixes (vec (:common-prefixes actual))
                                            :truncated? (boolean (:truncated? actual))})
                (assoc op :type :fail :error {:reason :folded-list-oracle-mismatch
                                              :prefix prefix
                                              :start-after start-after
                                              :expected (select-keys expected [:keys :common-prefixes :truncated?])
                                              :actual (select-keys actual [:keys :common-prefixes :truncated?])})))
            (catch Throwable e
              (handle-read-err op e))))

        :final-verify
        (try
          (let [ref-model (folded-fixture-model)
                queries [{:prefix "dir2/a/" :delimiter "/" :start-after nil}
                         {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/b/c/deep"}
                         {:prefix "dir2/a/" :delimiter "/" :start-after "dir2/a/a"}
                         {:prefix "dir2/a/" :delimiter "/" :start-after nil :max-keys 1}]
                list-mismatches
                (vec
                 (for [q queries
                       :let [exp (eprop/expected-list-v2 ref-model q)
                             act (retry-transient-read!
                                  #(s3/list-objects! conn bucket
                                                     :prefix (:prefix q)
                                                     :delimiter (:delimiter q)
                                                     :start-after (:start-after q)
                                                     :max-keys (:max-keys q)
                                                     :structured? true
                                                     :paginate? (nil? (:max-keys q))))]
                       :when (or (not= (:keys exp) (vec (:keys act)))
                                 (not= (:common-prefixes exp) (vec (:common-prefixes act)))
                                 (not= (boolean (:truncated? exp)) (boolean (:truncated? act))))]
                   {:query q
                    :expected (select-keys exp [:keys :common-prefixes :truncated?])
                    :actual (select-keys act [:keys :common-prefixes :truncated?])}))
                batch-present (into #{} (map :key)
                                    (retry-transient-read! #(s3/list-objects! conn bucket :prefix "batch/")))
                ghost-keys (vec (sort (filter batch-present (:deleted-batch-keys @state))))]
            (if (and (empty? list-mismatches) (empty? ghost-keys))
              (assoc op :type :ok :value {:queries-verified (count queries)
                                          :deleted-checked (count (:deleted-batch-keys @state))})
              (assoc op :type :fail :error {:list-mismatches list-mismatches
                                            :ghost-deleted-keys ghost-keys})))
          (catch Throwable e
            (handle-final-err op e))))))

  (teardown! [_ _test])
  (close! [this _test]
    (s3/close-client! conn)
    (when-let [bc (:batch-conn this)]
      (when-not (identical? bc conn)
        (s3/close-client! bc)))))

(defn- batch-info-timeout?
  "True when a `:duplicate-batch-delete` `:info` op represents a timeout or
  suspected `BUG-NEW-1` lock deadlock (as opposed to an immediate non-timeout
  chaos 503 ServiceUnavailable or Connection refused)."
  [op]
  (let [err (:error op)
        c (error->classified-map err)
        status (:status c)
        code (str (or (:code c) ""))
        msg (str (or (:message c) ""))
        non-timeout-chaos? (and (map? err)
                                (false? (:timeout? err))
                                (false? (:deadlock-suspected? err))
                                (not (re-find #"(?i)timed\s*out|timeout" msg))
                                (or (contains? #{502 503 504 429} status)
                                    (contains? #{"ServiceUnavailable" "SlowDown"} code)
                                    (re-find #"(?i)connection\s+refused" msg)))]
    (cond
      (http-500-op-error? op) true
      (and (map? err) (or (:deadlock-suspected? err) (:timeout? err))) true
      non-timeout-chaos? false
      :else true)))

(defn batch-delete-folded-list-checker
  "Checker for `:ephyra-batch-delete-folded-list` ensuring duplicate/unordered
  `DeleteObjects` never hits the 10s `BUG-NEW-1` lock self-deadlock (including
  `:type :info` timeouts), `put-batch-key` succeeds cleanly, and
  `ListObjectsV2(delimiter=\"/\", start-after=..., max-keys=...)` matches the
  folded-prefix oracle."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [client-ops (vec (h/filter #(not= :nemesis (:process %)) history))]
        (cond
          (empty? client-ops)
          {:valid? :unknown :reason :empty-history}

          (some #(#{:ephyra-op :ephyra-verify-trace} (:f %)) client-ops)
          (check-ephyra-replay-history client-ops)

          :else
          (let [oks (filter #(= :ok (:type %)) client-ops)
                batch-oks (filter #(= :duplicate-batch-delete (:f %)) oks)
                list-oks (filter #(= :folded-list (:f %)) oks)
                final-oks (filter #(= :final-verify (:f %)) oks)
                put-fails (filter #(and (= :put-batch-key (:f %)) (fatal-write-op-failure? %)) client-ops)
                batch-fails (filter #(and (= :duplicate-batch-delete (:f %)) (fatal-write-op-failure? %)) client-ops)
                batch-timeouts (filter #(and (= :duplicate-batch-delete (:f %))
                                             (= :info (:type %))
                                             (batch-info-timeout? %))
                                       client-ops)
                list-fails (filter #(and (= :folded-list (:f %)) (fatal-read-op-failure? %)) client-ops)
                final-fails (filter #(and (= :final-verify (:f %)) (#{:fail :info} (:type %))) client-ops)
                max-dur (if (seq batch-oks)
                          (apply max (map #(long (get-in % [:value :duration-ms] 0)) batch-oks))
                          0)]
            (cond
              (or (seq put-fails) (seq batch-fails) (seq batch-timeouts)
                  (seq list-fails) (seq final-fails))
              {:valid? false
               :reason :batch-delete-or-folded-list-failure
               :put-fails (mapv #(select-keys % [:node :error]) put-fails)
               :batch-fails (mapv #(select-keys % [:node :error]) batch-fails)
               :batch-timeouts (mapv #(select-keys % [:node :error]) batch-timeouts)
               :list-fails (mapv #(select-keys % [:node :error]) list-fails)
               :final-fails (mapv #(select-keys % [:node :error]) final-fails)}

              (or (empty? batch-oks) (empty? list-oks) (empty? final-oks))
              {:valid? false
               :reason :vacuous-coverage
               :batch-delete-oks (count batch-oks)
               :folded-list-oks (count list-oks)
               :final-verify-oks (count final-oks)}

              :else
              {:valid? true
               :batch-delete-oks (count batch-oks)
               :max-batch-delete-ms max-dur
               :folded-list-oks (count list-oks)
               :final-verify-nodes (count final-oks)})))))))

(defn batch-delete-folded-list-workload
  "Jepsen workload testing concurrent duplicate/unordered `DeleteObjects` (`BUG-NEW-1`)
  and `ListObjectsV2` folded-prefix + `StartAfter` convergence."
  [opts]
  (let [state (atom {:live-batch-keys {} :deleted-batch-keys #{} :in-flight-puts {}
                     :last-put-seq {} :op-seq 0 :replay-trace []})
        plan (resolve-ephyra-plan (assoc opts :versioned? false) 12)
        seq-id (atom 0)
        key-count (max 4 (long (:key-count opts 6)))
        max-batch-ms (long (or (:max-batch-delete-ms opts) 8000))
        batch-key (fn [idx] (str "batch/k-" (mod idx key-count)))
        sample-dup-entries [{:key (batch-key 1)}
                            {:key (batch-key 0)}
                            {:key (batch-key 1)}
                            {:key "batch/nonexistent-key"}
                            {:key (batch-key 0)}]
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :put-batch-key :value {:key (batch-key n)}}))
        del-gen (fn [_ _]
                  (let [i (rand-int key-count)
                        j (mod (inc i) key-count)]
                    {:type :invoke :f :duplicate-batch-delete
                     :value {:entries [{:key (batch-key j)}
                                       {:key (batch-key i)}
                                       {:key (batch-key j)}
                                       {:key "batch/nonexistent-key"}
                                       {:key (batch-key i)}]}}))
        list-gen (fn [_ _]
                   (let [sa (rand-nth [nil "dir2/a/b/c/deep" "dir2/a/a" "dir2/a/z"])
                         mk (rand-nth [nil 1 2])]
                     {:type :invoke :f :folded-list
                      :value (cond-> {:prefix "dir2/a/" :delimiter "/" :start-after sa}
                               mk (assoc :max-keys mk))}))]
    (merge {:client (BatchDeleteFoldedListClient. nil (:bucket opts "jepsen") max-batch-ms state)
            :warmup-generator (gen/phases
                               (gen/once {:type :invoke :f :seed-tree})
                               (gen/once {:type :invoke :f :folded-list
                                          :value {:prefix "dir2/a/"
                                                  :delimiter "/"
                                                  :start-after "dir2/a/b/c/deep"
                                                  :seed (:seed plan)}})
                               (gen/once {:type :invoke :f :put-batch-key :value {:key (batch-key 0)}})
                               (gen/once {:type :invoke :f :put-batch-key :value {:key (batch-key 1)}})
                               (gen/once {:type :invoke :f :duplicate-batch-delete
                                          :value {:entries sample-dup-entries}}))
            :generator (gen/mix [put-gen put-gen del-gen list-gen])
            :final-generator (gen/phases
                              (gen/once {:type :invoke :f :duplicate-batch-delete
                                         :value {:entries sample-dup-entries}})
                              (gen/each-node (gen/once {:type :invoke :f :final-verify})))
            :checker (batch-delete-folded-list-checker)}
           (replay-workload-overrides plan false))))

;; ---------------------------------------------------------------------------
;; 3. :ephyra-obs-restart-gate
;; ---------------------------------------------------------------------------

(def ^:private compression-lock-timeout-re
  #"(?i)(?:Lock acquisition timeout.*\.compression\.json|\.compression\.json.*Lock acquisition timeout)")

(def ^:private namespace-lock-quorum-re
  #"(?i)(?:NamespaceLockQuorumUnavailable|Namespace lock quorum unavailable)")

(def ^:private compression-persist-error-re
  #"(?i)Failed to persist compression total to backend")

(defn scan-compression-lock-errors
  "Pure log scanner detecting `BUG-NEW-2` `.compression.json` lock-timeout and
  `NamespaceLockQuorumUnavailable` signatures in RustFS logs."
  [log-text]
  (let [lines (if (string? log-text) (str/split-lines log-text) [])]
    (reduce (fn [acc line]
              (let [timeout? (boolean (re-find compression-lock-timeout-re line))
                    quorum? (boolean (re-find namespace-lock-quorum-re line))
                    persist? (boolean (re-find compression-persist-error-re line))
                    hit? (or timeout? quorum? persist?)]
                (cond-> acc
                  timeout? (update :lock-timeout-count inc)
                  quorum? (update :quorum-unavailable-count inc)
                  persist? (update :persist-failed-count inc)
                  hit? (-> (update :total-errors inc)
                           (update :samples #(if (< (count %) 10) (conj % line) %))))))
            {:total-errors 0
             :lock-timeout-count 0
             :quorum-unavailable-count 0
             :persist-failed-count 0
             :samples []}
            lines)))

(def ^:private seconds-bucket-re
  #"^(rustfs_.+_seconds)_bucket$")

(defn audit-seconds-histograms
  "Pure Prometheus exposition analyzer verifying `BUG-NEW-3`: every
  `rustfs_*_seconds_bucket` histogram must expose sub-second bucket boundaries
  (`le <= 0.005`), rather than falling back to OTel's default `[5, 10, ...]`."
  [prom-text]
  (let [samples (metrics/parse-prometheus-text prom-text)
        by-family (reduce (fn [acc {:keys [name labels]}]
                            (if-let [[_ family] (re-matches seconds-bucket-re (str name))]
                              (let [le-raw (get labels "le")
                                    le-val (when (and le-raw (not= "+Inf" le-raw))
                                             (try (Double/parseDouble le-raw) (catch NumberFormatException _ nil)))]
                                (update acc family (fnil conj #{}) le-val))
                              acc))
                          (sorted-map)
                          samples)
        missing (vec
                 (for [[family les] by-family
                       :let [finite (remove nil? les)]
                       :when (not-any? #(<= (double %) 0.005) finite)]
                   {:metric family
                    :min-le (when (seq finite) (apply min finite))
                    :bucket-count (count finite)}))]
    {:histogram-count (count by-family)
     :histograms (vec (keys by-family))
     :missing-subsecond-buckets missing
     :ok? (and (pos? (count by-family)) (empty? missing))}))

(def ^:private journalctl-ts-formatter
  (.withZone (DateTimeFormatter/ofPattern "yyyy-MM-dd HH:mm:ss 'UTC'")
             ZoneOffset/UTC))

(defn format-journalctl-since
  "Format an Instant, epoch seconds, or ISO-8601 timestamp string as a UTC
  timestamp accepted by `journalctl --since`."
  [ts]
  (when (some? ts)
    (let [^Instant inst (cond
                          (instance? Instant ts) ts
                          (number? ts) (Instant/ofEpochSecond (long ts))
                          (string? ts) (try
                                         (Instant/parse (str/trim ts))
                                         (catch Throwable _ nil))
                          :else nil)]
      (when inst
        (.format ^DateTimeFormatter journalctl-ts-formatter inst)))))

(defn inspect-compression-logs!
  "Scan active cluster nodes' RustFS log file (and systemd journald bounded
  by `--since` from test start timestamp) for `BUG-NEW-2` `.compression.json`
  lock-timeout / quorum-unavailable errors."
  [test]
  (let [nodes (vec (:nodes test))
        since-str (or (format-journalctl-since (or (:test-start-time test)
                                                   (:start-time test)
                                                   (:since test)))
                      (format-journalctl-since (.minusSeconds (Instant/now) 900)))]
    (if (empty? nodes)
      {:logs-inspected? false}
      (try
        (let [per-node
              (c/on-nodes test nodes
                          (fn [_ _]
                            (let [cmd (str "cat " rdb/log-file " 2>/dev/null; "
                                           "if command -v journalctl >/dev/null 2>&1; then "
                                           "journalctl -u rustfs --since '" since-str "' --no-pager 2>/dev/null || true; fi")
                                  raw (c/su (c/exec :sh :-c cmd))]
                              (scan-compression-lock-errors (str raw)))))]
          {:logs-inspected? true
           :since since-str
           :nodes-inspected (count per-node)
           :total-errors (reduce + 0 (map :total-errors (vals per-node)))
           :lock-timeout-count (reduce + 0 (map :lock-timeout-count (vals per-node)))
           :quorum-unavailable-count (reduce + 0 (map :quorum-unavailable-count (vals per-node)))
           :persist-failed-count (reduce + 0 (map :persist-failed-count (vals per-node)))
           :per-node per-node})
        (catch Throwable e
          {:logs-inspected? false :since since-str :error (.getMessage e)})))))

(defrecord ObsRestartGateClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (let [ep (topo/endpoint-url node (:s3-port test 9000))]
      (assoc this
             :node node
             :endpoint ep
             :conn (make-node-client test node)
             :http (admin/make-http-client (:request-timeout-ms test 5000)))))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [this test op]
    (let [op (assoc op :node (:node this))]
      (case (:f op)
        (:ephyra-op :ephyra-verify-trace)
        (invoke-ephyra-replay! conn bucket state op :versioned? false)

        :obs-put
        (let [{:keys [key seed]} (:value op)
              payload (str/join "\n" (repeat 64 (str "rustfs-obs-compressible-" seed "-" key)))
              expected-sha (s3/sha256-hex payload)
              reg (swap! state
                         (fn [s]
                           (let [seq-n (inc (long (:put-seq s 0)))
                                 existing (get-in s [:in-flight-puts key] #{})
                                 entry {:seq seq-n :sha expected-sha}
                                 overlapped-seqs (when (seq existing)
                                                   (conj (set (map :seq existing)) seq-n))]
                             (cond-> (-> s
                                         (assoc :put-seq seq-n)
                                         (update-in [:valid-shas key] (fnil conj #{}) expected-sha)
                                         (update-in [:in-flight-puts key] (fnil conj #{}) entry))
                               overlapped-seqs
                               (update-in [:overlapped-puts key] (fnil into #{}) overlapped-seqs)))))
              put-seq (:put-seq reg)
              in-flight-entry {:seq put-seq :sha expected-sha}]
          (try
            (let [{:keys [sha256]} (s3/put-object! conn bucket key payload)
                  committed-sha (or sha256 expected-sha)]
              (swap! state
                     (fn [s]
                       (let [remaining (disj (get-in s [:in-flight-puts key] #{}) in-flight-entry)
                             overlapped-set (get-in s [:overlapped-puts key] #{})
                             overlapped? (or (contains? overlapped-set put-seq)
                                             (boolean (seq remaining)))
                             overlapped-set' (disj overlapped-set put-seq)
                             prev-committed (get-in s [:objects key])
                             last-seq (long (get-in s [:last-put-seq key] 0))
                             newest? (> (long put-seq) last-seq)
                             clean-commit? (and (not overlapped?)
                                                (empty? remaining)
                                                newest?)
                             s' (-> s
                                    (assoc-in [:in-flight-puts key] remaining)
                                    (assoc-in [:overlapped-puts key] overlapped-set')
                                    (update-in [:valid-shas key] (fnil conj #{}) committed-sha))
                             s'' (if newest?
                                   (-> s'
                                       (assoc-in [:objects key] committed-sha)
                                       (assoc-in [:last-put-seq key] put-seq))
                                   s')]
                         (if clean-commit?
                           (assoc-in s'' [:ambiguous-shas key] #{})
                           (let [extra-shas (into #{}
                                                  (remove nil?)
                                                  (concat [prev-committed expected-sha committed-sha]
                                                          (map :sha remaining)))]
                             (update-in s'' [:ambiguous-shas key] (fnil into #{}) extra-shas))))))
              (assoc op :type :ok :value {:key key :sha256 committed-sha}))
            (catch Throwable e
              (let [err-op (handle-write-err op e)]
                (swap! state
                       (fn [s]
                         (let [remaining (disj (get-in s [:in-flight-puts key] #{}) in-flight-entry)
                               overlapped-set' (disj (get-in s [:overlapped-puts key] #{}) put-seq)]
                           (-> s
                               (assoc-in [:in-flight-puts key] remaining)
                               (assoc-in [:overlapped-puts key] overlapped-set')
                               (update-in [:ambiguous-shas key] (fnil conj #{}) expected-sha)))))
                err-op))))

        :obs-get
        (let [k (or (get-in op [:value :key]) (first (keys (:objects @state))))]
          (if-not k
            (assoc op :type :fail :error :no-obs-objects-yet)
            (try
              (let [{:keys [sha256]} (s3/get-object! conn bucket k)
                    s @state
                    expected (get-in s [:objects k])
                    valid-shas (cond-> (set (get-in s [:valid-shas k]))
                                 expected (conj expected))]
                (if (or (empty? valid-shas) (contains? valid-shas sha256))
                  (assoc op :type :ok :value {:key k :sha256 sha256})
                  (assoc op :type :fail :error {:reason :obs-payload-mismatch
                                                :key k :expected valid-shas :actual sha256})))
              (catch Throwable e
                (handle-read-err op e)))))

        :obs-log-audit
        (try
          (let [test' (cond-> test
                        (and (nil? (:test-start-time test)) (:started-at @state))
                        (assoc :test-start-time (:started-at @state)))
                log-audit (inspect-compression-logs! test')
                ok? (and (true? (:logs-inspected? log-audit))
                         (zero? (long (:total-errors log-audit 0))))]
            (if ok?
              (assoc op :type :ok :value {:log-audit (dissoc log-audit :per-node)})
              (assoc op :type :fail :error {:log-audit log-audit})))
          (catch Throwable e
            (handle-final-err op e)))

        :obs-restart-audit
        (try
          (let [s @state
                expected-map (:objects s)
                corrupt-keys
                (vec
                 (for [[k exp-sha] expected-map
                       :let [in-flight-shas (map :sha (get-in s [:in-flight-puts k]))
                             allowed (cond-> (into (set (get-in s [:ambiguous-shas k]))
                                                   (remove nil?)
                                                   in-flight-shas)
                                       exp-sha (conj exp-sha))
                             res (try
                                   (retry-transient-read! #(s3/get-object! conn bucket k))
                                   (catch Throwable e
                                     {:error (s3/classify-exception e)}))]
                       :when (not (contains? allowed (:sha256 res)))]
                   {:key k :expected allowed :actual res}))
                inspect-logs? (cond
                                (contains? (:value op) :inspect-logs?)
                                (boolean (:inspect-logs? (:value op)))

                                (nil? (:node this))
                                true

                                :else
                                (= (topo/node-name (:node this))
                                   (topo/node-name (first (:nodes test)))))
                test' (cond-> test
                        (and (nil? (:test-start-time test)) (:started-at s))
                        (assoc :test-start-time (:started-at s)))
                log-audit (when inspect-logs? (inspect-compression-logs! test'))
                m-resp (admin/scrape-prometheus-metrics {:http http
                                                       :endpoint endpoint
                                                       :path (:metrics-path test "/metrics")
                                                       :access-key (:access-key test "rustfsadmin")
                                                       :secret-key (:secret-key test "rustfsadmin")})
                hist-audit (if (:ok? m-resp)
                             (audit-seconds-histograms (:body m-resp))
                             {:ok? false :histogram-count 0 :scrape-status (:status m-resp)})
                logs-ok? (or (not inspect-logs?)
                             (and (true? (:logs-inspected? log-audit))
                                  (zero? (long (:total-errors log-audit 0)))))
                ok? (and (empty? corrupt-keys)
                         logs-ok?
                         (true? (:ok? hist-audit)))]
            (if ok?
              (assoc op :type :ok :value (cond-> {:verified-objects (count expected-map)
                                                  :inspect-logs? inspect-logs?
                                                  :histogram-audit hist-audit}
                                           log-audit (assoc :log-audit (dissoc log-audit :per-node))))
              (assoc op :type :fail :error (cond-> {:corrupt-keys corrupt-keys
                                                    :inspect-logs? inspect-logs?
                                                    :histogram-audit hist-audit}
                                             log-audit (assoc :log-audit log-audit)))))
          (catch Throwable e
            (handle-final-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn obs-restart-gate-checker
  "Checker for `:ephyra-obs-restart-gate` enforcing post-restart data survival,
  zero `.compression.json` lock-timeout / quorum-unavailable errors (`BUG-NEW-2`),
  and sub-second `rustfs_*_seconds_bucket` Prometheus boundaries (`BUG-NEW-3`)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [client-ops (vec (h/filter #(not= :nemesis (:process %)) history))]
        (cond
          (empty? client-ops)
          {:valid? :unknown :reason :empty-history}

          (some #(#{:ephyra-op :ephyra-verify-trace} (:f %)) client-ops)
          (check-ephyra-replay-history client-ops)

          :else
          (let [oks (filter #(= :ok (:type %)) client-ops)
                put-oks (count (filter #(= :obs-put (:f %)) oks))
                log-audit-ops (filter #(= :obs-log-audit (:f %)) client-ops)
                log-audit-oks (filter #(= :obs-log-audit (:f %)) oks)
                audit-oks (filter #(= :obs-restart-audit (:f %)) oks)
                put-fails (filter #(and (= :obs-put (:f %)) (fatal-write-op-failure? %)) client-ops)
                get-fails (filter #(and (= :obs-get (:f %)) (fatal-read-op-failure? %)) client-ops)
                log-audit-fails (filter #(and (= :obs-log-audit (:f %)) (#{:fail :info} (:type %))) client-ops)
                audit-fails (filter #(and (= :obs-restart-audit (:f %)) (#{:fail :info} (:type %))) client-ops)
                needs-log-audit? (or (seq log-audit-ops)
                                     (and (seq audit-oks)
                                          (every? #(false? (get-in % [:value :inspect-logs?])) audit-oks)))]
            (cond
              (or (seq put-fails) (seq get-fails) (seq log-audit-fails) (seq audit-fails))
              {:valid? false
               :reason :obs-restart-gate-failure
               :put-fails (mapv #(select-keys % [:node :error]) put-fails)
               :get-fails (mapv #(select-keys % [:node :error]) get-fails)
               :log-audit-fails (mapv #(select-keys % [:node :error]) log-audit-fails)
               :audit-fails (mapv #(select-keys % [:node :error]) audit-fails)}

              (or (zero? put-oks)
                  (empty? audit-oks)
                  (and needs-log-audit? (empty? log-audit-oks)))
              {:valid? false
               :reason :vacuous-coverage
               :obs-put-oks put-oks
               :log-audit-oks (count log-audit-oks)
               :audit-oks (count audit-oks)
               :audit-fails (mapv #(select-keys % [:node :error]) audit-fails)}

              :else
              {:valid? true
               :obs-put-oks put-oks
               :log-audit-oks (count log-audit-oks)
               :audit-nodes (count audit-oks)})))))))

(defn obs-restart-gate-workload
  "Jepsen workload exercising rolling/simultaneous restarts with OTLP/Prometheus
  metrics enabled to gate `BUG-NEW-2` (`.compression.json` lock storm) and
  `BUG-NEW-3` (sub-second `rustfs_*_seconds_bucket` boundaries)."
  [opts]
  (let [started-at (or (:test-start-time opts) (Instant/now))
        state (atom {:objects {} :valid-shas {} :ambiguous-shas {}
                     :in-flight-puts {} :overlapped-puts {} :last-put-seq {} :put-seq 0
                     :started-at started-at :replay-trace []})
        plan (resolve-ephyra-plan (assoc opts :versioned? false) 12)
        seq-id (atom 0)
        key-count (max 4 (long (:key-count opts 6)))
        warmup (apply gen/phases
                      (map (fn [idx]
                             (gen/once {:type :invoke :f :obs-put
                                        :value {:key (str "obs-k-" idx) :seed idx}}))
                           (range key-count)))
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)]
                    {:type :invoke :f :obs-put
                     :value {:key (str "obs-k-" (mod n key-count)) :seed n}}))
        get-gen (fn [_ _]
                  {:type :invoke :f :obs-get
                   :value {:key (str "obs-k-" (rand-int key-count))}})]
    (merge {:client (ObsRestartGateClient. nil nil nil (:bucket opts "jepsen") state)
            :db-env {:RUSTFS_OBS_METRIC_INTERVAL_MS "5000"}
            :warmup-generator warmup
            :generator (gen/mix [put-gen put-gen get-gen])
            :final-generator (gen/phases
                              (gen/once {:type :invoke :f :obs-log-audit})
                              (gen/each-node (gen/once {:type :invoke
                                                        :f :obs-restart-audit
                                                        :value {:inspect-logs? false}})))
            :checker (obs-restart-gate-checker)}
           (replay-workload-overrides plan false))))

(def ephyra-workloads
  {:ephyra-ssec-mpu-versions ssec-mpu-versions-workload
   :ephyra-batch-delete-folded-list batch-delete-folded-list-workload
   :ephyra-obs-restart-gate obs-restart-gate-workload})
