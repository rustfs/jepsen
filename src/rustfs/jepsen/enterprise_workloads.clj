(ns rustfs.jepsen.enterprise-workloads
  "Enterprise Jepsen workloads with SigV4 Admin probes and feature-specific evidence."
  (:require [clojure.string :as str]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.enterprise-checkers :as echeck]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.webhook-sink :as sink])
  (:import [java.time Instant]
           [java.time.format DateTimeFormatter]
           [java.time.temporal ChronoUnit]
           [java.util.concurrent ConcurrentHashMap]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- key-lock
  "Return a per-key stripe lock so operations on distinct keys run concurrently
  while keeping per-key client state & history completion order consistent."
  [^ConcurrentHashMap lock-map k]
  (.computeIfAbsent lock-map (str k) (reify java.util.function.Function
                                       (apply [_ _] (Object.)))))

(defn- server-time-ms
  "Extract server epoch milliseconds from an HTTP `Date` response header, falling
  back to `System/currentTimeMillis`."
  [resp]
  (or (when-let [raw (first (get (:headers resp) "date"))]
        (try
          (.toEpochMilli (Instant/from (.parse DateTimeFormatter/RFC_1123_DATE_TIME ^String raw)))
          (catch Throwable _ nil)))
      (System/currentTimeMillis)))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- write-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- signed-admin-get
  [http test endpoint path]
  (admin/admin-request! {:http http
                         :observation-route (admin/observation-route test)
                         :endpoint endpoint
                         :method "GET"
                         :path path
                         :access-key (:access-key test)
                         :secret-key (:secret-key test)
                         :timeout-ms (:request-timeout-ms test 5000)}))

(defn- observe-object [conn bucket key]
  (try
    (assoc (s3/get-object! conn bucket key) :found? true)
    (catch Throwable e
      (if (= :not-found (:class (s3/classify-exception e)))
        {:found? false}
        (throw e)))))

(defn- site-objects [conn bucket keys]
  (into {} (map (fn [key] [key (:sha256 (observe-object conn bucket key))])) keys))

(defn- wait-for-site-objects [conn bucket expected]
  (let [deadline (+ (System/nanoTime) 30000000000)]
    (loop []
      (let [observed (site-objects conn bucket (keys expected))]
        (if (or (= expected observed) (>= (System/nanoTime) deadline))
          observed
          (do (Thread/sleep 500) (recur)))))))

(defn- migration-snapshot [http test bucket]
  (let [path (admin/migration-status-path bucket)
        documents (mapv #(admin/response-json
                          (signed-admin-get http test (topo/endpoint-url % (:s3-port test)) path))
                        (:nodes test))]
    (when (and (seq documents)
               (every? (fn [doc] (every? #(true? (get doc %)) ["configured" "enabled" "module_enabled"]))
                       documents))
      (zipmap (:nodes test)
              (map (fn [document]
                     (let [counts (get-in document ["counters" "pulled_objects_total"])]
                       (reduce + (filter number? (map #(get counts %) ["inline" "background"])))))
                   documents)))))

(defn- movement-snapshot [http test endpoint mode identity]
  (let [path (get admin/paths (if (= mode :decommission) :pool-decommission :rebalance-status))
        document (admin/response-json (signed-admin-get http test endpoint path))
        id (or identity (if (= mode :decommission) 0 (get document "id")))]
    {:id id :state (admin/movement-state mode id document)}))

(defn- parse-generation-from-body
  [body]
  (when (string? body)
    (when-let [[_ digits] (re-find #"(?:repl-body-|cold-v)(\d+)" body)]
      (try (Long/parseLong digits) (catch Throwable _ nil)))))

(defn- parse-event-id-from-key
  [k]
  (when (string? k)
    (when-let [[_ digits] (re-find #"ev-(\d+)\.json$" k)]
      (try (Long/parseLong digits) (catch Throwable _ nil)))))

(defn- setup-self-contained-domain!
  [domain test bucket state]
  (let [node0 (first (:nodes test))
        ep (topo/endpoint-url node0 (:s3-port test 9000))
        c (node-client test node0)
        h (admin/make-http-client 10000)]
    (try
      (s3/ensure-bucket! c bucket
                         :object-lock? (#{:worm :lifecycle-expiration} domain)
                         :versioned? (#{:worm :bucket-replication :lifecycle-expiration
                                        :lifecycle-tag :tiered-restore :decommission-safety}
                                      domain))
      (case domain
        :quota
        (let [limit-bytes (long (:quota-limit-bytes test 4096))]
          ;; The churn ledger can be wedged after a delete (#9425). Test
          ;; concurrent admissions (#9690) on its own, initially empty ledger.
          (doseq [[target field] [[bucket :quota-limit-bytes]
                                  [(echeck/quota-burst-bucket bucket) :burst-limit-bytes]]]
            (try
              (when (not= target bucket)
                (s3/ensure-bucket! c target :versioned? false))
              (let [resp (admin/set-bucket-quota! {:http h :endpoint ep :bucket target
                                                   :quota-bytes limit-bytes :quota-type "hard"
                                                   :reservation-protocol 1
                                                   :access-key (:access-key test) :secret-key (:secret-key test)})]
                (when (<= 200 (:status resp) 299)
                  (swap! state assoc field limit-bytes)))
              (catch Exception _)))
          ;; Keep the control bucket quota-free throughout, including setup.
          (try
            (s3/ensure-bucket! c (echeck/quota-control-bucket bucket) :versioned? false)
            (catch Exception _))
          ;; Seed a tiny permanent source key (64 bytes << 4096B hard limit) with
          ;; retries so CopyObject operations are never starved by startup jitter
          ;; or 404s.
          (let [seed-body (apply str (repeat 64 "S"))]
            (loop [attempt 1]
              (let [seeded? (try
                              (s3/put-object! c bucket "q-seed" seed-body)
                              true
                              (catch Throwable _ false))]
                (when (and (not seeded?) (< attempt 5))
                  (Thread/sleep 300)
                  (recur (inc attempt)))))))

        :worm
        ;; Couple WORM + ILM Expiration + pre-lock upgrade candidate in the same Object Lock bucket
        (do
          (try
            (s3/put-bucket-lifecycle-rules! c bucket [{:id "worm-ilm-guard" :prefix "worm-ilm-" :expire-days 1}])
            (catch Throwable _))
          (try
            (s3/put-object! c bucket "worm-upgrade-0" "initial-unlocked-payload")
            (catch Throwable _)))

        :lifecycle-expiration
        ;; Use 365-day retention so even +45d `:clock-jump` attacks keep WORM locked while expiring 1-day ILM keys
        (let [until (.plus (Instant/now) 365 ChronoUnit/DAYS)]
          (try
            (s3/put-bucket-lifecycle-rules! c bucket [{:id "jepsen-expire" :prefix "exp/" :expire-days 1}])
            (swap! state assoc :lifecycle-configured? true :expiry-days 1)
            (catch Throwable _))
          ;; Seed WORM-locked objects under the expiring prefix so ILM must never delete them
          (doseq [i (range 2)]
            (try
              (let [k (str "exp/worm-" i)
                    res (s3/put-object! c bucket k (str "worm-protected-" i))]
                (s3/put-object-retention! c bucket k :compliance until :version-id (:version-id res))
                (s3/put-object-legal-hold! c bucket k true :version-id (:version-id res))
                (swap! state assoc-in [:worm-in-ilm k]
                       (assoc res :key k :worm-locked? true :created-ms (System/currentTimeMillis))))
              (catch Throwable _))))

        :lifecycle-tag
        (try
          (s3/put-bucket-lifecycle-rules!
           c bucket
           [{:id "jepsen-tag-and"
             :prefix "logs/"
             :tags {"env" "ephemeral" "tier" "scratch"}
             :expire-days 1}])
          (swap! state assoc :tag-lifecycle-configured? true)
          (catch Throwable _))

        :lifecycle-transition
        (let [tier-name (or (:transition-storage-class test) "JEPSEN-COLD")
              cold-bkt (str bucket "-cold-tier")]
          (try
            (s3/ensure-bucket! c cold-bkt :versioned? false)
            (let [tresp (admin/add-s3-tier! {:http h :endpoint ep :tier-name tier-name
                                             :target-endpoint ep :target-bucket cold-bkt
                                             :prefix "cold/" :target-access-key (:access-key test)
                                             :target-secret-key (:secret-key test)
                                             :access-key (:access-key test) :secret-key (:secret-key test)})]
              (when (or (<= 200 (:status tresp) 299) (= 409 (:status tresp)))
                (s3/put-bucket-lifecycle-rules!
                 c bucket
                 [{:id "jepsen-cold-transition"
                   :prefix "cold-"
                   :transition-days 0
                   :transition-storage-class tier-name}])
                (swap! state assoc :transition-tier tier-name :cold-bucket cold-bkt)))
            (catch Throwable _)))

        :bucket-replication
        (let [target-ep (or (:replication-target-endpoint test) ep)
              target-bkt (or (:replication-target-bucket test) (str bucket "-replica"))
              tc (s3/make-client {:endpoint target-ep
                                  :access-key (:access-key test)
                                  :secret-key (:secret-key test)
                                  :timeout-ms (:request-timeout-ms test 5000)})]
          (try
            (s3/ensure-bucket! tc target-bkt :versioned? true)
            (let [resp (admin/set-remote-replication-target!
                        {:http h :endpoint ep :source-bucket bucket :target-bucket target-bkt
                         :target-endpoint target-ep :target-access-key (:access-key test)
                         :target-secret-key (:secret-key test)
                         :access-key (:access-key test) :secret-key (:secret-key test)})
                  raw-arn (when (<= 200 (:status resp) 299)
                            (let [parsed (admin/response-json resp)]
                              (cond
                                (string? parsed) parsed
                                (string? (get parsed "arn")) (get parsed "arn")
                                :else (str/replace (str/trim (str (:body resp))) #"^\"|\"$" ""))))]
              (when (seq raw-arn)
                (s3/put-bucket-replication! c bucket raw-arn :prefix "prod/")
                (swap! state assoc :replication-configured? true
                       :replication-target-endpoint target-ep
                       :replication-target-bucket target-bkt
                       :replication-arn raw-arn)))
            (catch Throwable _)
            (finally
              (s3/close-client! tc))))

        :notification
        (let [adv-host (or (:webhook-advertise-host test) "control")
              ws (try (sink/start-sink! {:advertise-host adv-host :slow-delay-ms 3000})
                      (catch Throwable _ nil))]
          (when ws
            (swap! state assoc :webhook-sink ws)
            (try
              (let [tresp (admin/set-webhook-notification-target!
                           {:http h :endpoint ep :target-name "jepsen"
                            :webhook-url (:url ws)
                            :access-key (:access-key test) :secret-key (:secret-key test)})
                    arns-resp (when (<= 200 (:status tresp) 299)
                                (admin/list-notification-arns!
                                 {:http h :endpoint ep
                                  :access-key (:access-key test) :secret-key (:secret-key test)}))
                    arns (admin/response-json arns-resp)
                    arn (or (first (filter #(and (string? %) (str/includes? % "jepsen")) (when (sequential? arns) arns)))
                            (when (<= 200 (:status tresp) 299) "arn:rustfs:sqs::jepsen:webhook"))]
                (when (seq arn)
                  (s3/put-bucket-notification-webhook! c bucket arn :prefix "uploads/" :suffix ".json")
                  (swap! state assoc :notification-configured? true :notification-arn arn)))
              (catch Throwable _))))

        nil)
      (finally
        (s3/close-client! c)
        (admin/close-http-client! h)))))

(defn- quota-put [conn bucket key size]
  (let [payload (byte-array size)
        start (System/nanoTime)
        result (try
                 (s3/put-object! conn bucket key payload)
                 {:outcome :ok}
                 (catch Exception e
                   (let [{:keys [status code message]} (s3/classify-exception e)
                         response (when (instance? S3Exception e)
                                    (some-> ^S3Exception e .awsErrorDetails .sdkHttpResponse))
                         cause (when response
                                 (or (.orElse (.firstMatchingHeader response "x-rustfs-error-cause") nil)
                                     (.orElse (.firstMatchingHeader response "x-rustfs-503-subcause") nil)))
                         reason (str code " " message)]
                     {:status status :code code :message message :error-cause cause
                      :request-id (when (instance? S3Exception e) (.requestId ^S3Exception e))
                      :outcome (cond
                                 (and (= 503 status) (= "namespace_lock_timeout" cause))
                                 :lock-timeout
                                 (and (#{400 403 413} status) (re-find #"(?i)quota.*exceed" reason))
                                 :quota-exceeded
                                 :else :unavailable)})))]
    (assoc result :key key :size size :start start :end (System/nanoTime))))

(defn- quota-inventory [conn bucket]
  (let [rows (s3/list-objects! conn bucket)
        objects (into {} (map (juxt :key :size)) rows)]
    (when (and (sequential? rows) (= (count rows) (count objects))
               (every? string? (keys objects))
               (every? #(and (integer? %) (not (neg? %))) (vals objects)))
      objects)))

(defn- quota-refill! [conn test endpoint bucket key size]
  ;; A denial can trigger a recount. Never replay an ambiguous PUT or
  ;; overwrite an object. An in-flight call may finish past the deadline.
  (let [window-ns (* 1000000 (:quota-reclaim-wait-ms test 40000))
        interval-ms (:quota-retry-interval-ms test 1000)]
    (loop [attempts [] deadline nil]
      (let [expired? #(and deadline (>= (System/nanoTime) deadline))]
        (cond
          (expired?) {:attempts attempts :deadline-at (System/nanoTime)}
          (not= {} (try (quota-inventory conn bucket) (catch Exception _ nil)))
          {:attempts attempts :unconfirmed-list? true}
          (expired?) {:attempts attempts :deadline-at (System/nanoTime)}
          :else
          (let [put (assoc (quota-put conn bucket key size) :endpoint endpoint :empty-before? true)
                attempts (conj attempts put)
                deadline (or deadline (+ (:start put) window-ns))]
            (if (= :quota-exceeded (:outcome put))
              (do
                (Thread/sleep (max 0 (min interval-ms (quot (- deadline (System/nanoTime)) 1000000))))
                (recur attempts deadline))
              {:attempts attempts})))))))

(defn- post-delete-lists [test bucket]
  (->> (:nodes test)
       (mapv (fn [node]
               (future
                 (let [endpoint (topo/endpoint-url node (:s3-port test 9000))
                       start (System/nanoTime)
                       objects (try
                                 (let [client (node-client test node)]
                                   (try (quota-inventory client bucket)
                                        (finally (s3/close-client! client))))
                                 (catch Exception _ nil))]
                   {:node node :endpoint endpoint :bucket bucket :objects objects
                    :start start :end (System/nanoTime)}))))
       (mapv deref)))

(defn- release-quota! [conn test endpoint bucket limit]
  ;; Each PUT fits individually. The pair cannot fit without a delete credit.
  (let [before (quota-inventory conn bucket)]
    (when (and (number? limit) (pos? limit) (seq before)
               (every? #(re-matches #"q-(?:seed|[0-9]+|copy-[0-9]+)" %) (keys before)))
      (doseq [key (keys before)] (s3/delete-object! conn bucket key))
      (let [size (quot (* 3 limit) 4)
            initial (quota-refill! conn test endpoint bucket "q-release" size)
            first-attempts (:attempts initial)
            first-put (peek first-attempts)
            delete (when (and (= :ok (:outcome first-put))
                              (= {"q-release" size} (quota-inventory conn bucket)))
                     (let [start (System/nanoTime)]
                       (s3/delete-object! conn bucket "q-release")
                       {:key "q-release" :size size :endpoint endpoint
                        :start start :end (System/nanoTime) :outcome :ok}))
            lists (when delete (post-delete-lists test bucket))
            empty? (and (seq lists) (every? #(= {} (:objects %)) lists))
            refill (when empty? (quota-refill! conn test endpoint bucket "q-refill" size))
            second-attempts (:attempts refill)]
        {:bucket bucket :endpoint endpoint :limit-bytes limit :deleted-bytes (reduce + (vals before))
         :empty-after-cleanup? (boolean (seq first-attempts))
         :first-put (first first-attempts) :first-put-retries (vec (rest first-attempts))
         :cleanup-deadline-at (:deadline-at initial)
         :delete delete :post-delete-lists lists :empty-after-delete? (when delete (boolean empty?))
         :second-put (first second-attempts) :second-put-retries (vec (rest second-attempts))
         :refill-deadline-at (:deadline-at refill)}))))

(defn- quota-burst! [test bucket]
  ;; Prepare clients before the rendezvous. Both buckets receive identical
  ;; distinct keys, sizes and round-robin coordinators. No measured PUT retries.
  (let [plan (echeck/quota-burst-plan test)
        clients (atom {})
        ready (java.util.concurrent.CountDownLatch. (count plan))
        start (promise)]
    (try
      (doseq [node (:nodes test)]
        (swap! clients assoc (topo/endpoint-url node (:s3-port test 9000)) (node-client test node)))
      (let [workers (mapv (fn [{:keys [endpoint key size]}]
                            (future
                              (.countDown ready)
                              (when @start
                                (assoc (quota-put (get @clients endpoint) bucket key size)
                                       :endpoint endpoint))))
                          plan)]
        (deliver start (.await ready 10 java.util.concurrent.TimeUnit/SECONDS))
        (vec (keep deref workers)))
      (finally
        (deliver start false)
        (doseq [c (vals @clients)] (s3/close-client! c))))))

(defn- warm-quota-ledger! [conn bucket]
  ;; A cold v1 ledger schedules a recount on its first admission and can
  ;; return SlowDown even with a measured empty snapshot. Retain the seed
  ;; so the concurrent test never depends on the delete-credit path.
  (loop [attempts []]
    (let [put (quota-put conn bucket "q-ready" 64)
          attempts (conj attempts put)]
      (if (and (< (count attempts) 10) (= 503 (:status put))
               (= "SlowDown" (:code put)) (= "storage_slowdown" (:error-cause put)))
        (do (Thread/sleep 500) (recur attempts))
        attempts))))

(defn- quota-control-final [conn http test endpoint bucket]
  (let [resp (signed-admin-get http test endpoint (admin/quota-bucket-path bucket))
        doc (admin/response-json resp)
        objects (quota-inventory conn bucket)]
    ;; A missing field is not the explicit JSON null of an unlimited bucket.
    (cond-> {:endpoint endpoint :config-status (:status resp) :bucket (get doc "bucket")
             :protocol (get doc "reservation_protocol") :objects objects
             :actual-live-bytes (when objects (reduce + 0 (vals objects)))}
      (contains? doc "quota") (assoc :config-limit-bytes (get doc "quota")))))

(defn- quota-final [conn http test endpoint bucket]
  (let [objects (quota-inventory conn bucket)
        live (when objects (reduce + 0 (vals objects)))
        evidence (admin/await-quota-evidence!
                  {:http http :endpoint endpoint :bucket bucket :protocol 1
                   :access-key (:access-key test) :secret-key (:secret-key test)
                   :quota-wait-ms (:quota-wait-ms test) :limit-bytes (:quota-limit-bytes test 4096)
                   :live-bytes live})
        usage (:reported-used-bytes evidence)]
    (cond-> (assoc evidence :objects objects :actual-live-bytes live)
      (and (some? live) (some? usage) (= bucket (:stats-bucket evidence)))
      (assoc :used-bytes (max usage live)))))

(defrecord EnterpriseS3Client [conn http node bucket domain state lock-map]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :node node))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (setup-self-contained-domain! domain test bucket state)
        (swap! state assoc :setup-done? true))))

  (invoke! [_ test op]
    (let [endpoint (topo/endpoint-url node (:s3-port test))]
      (case (:f op)
        (:put :source-put :mutate-object :audited-op :site-write)
        (let [{:keys [key body tags entity-key]} (:value op)
              obj-key (or key
                          (when entity-key (str entity-key "-" (:start-time test)))
                          (str (name domain) "-k"))
              value (cond-> (assoc (:value op) :key obj-key)
                      entity-key (assoc :entity-key obj-key))]
          (locking (key-lock lock-map obj-key)
            (let [t0 (System/nanoTime)]
              (try
                (let [res (s3/put-object! conn bucket obj-key (or body (str "data-" obj-key)))
                      _ (when (seq tags)
                          (s3/put-object-tagging! conn bucket obj-key tags :version-id (:version-id res)))
                      lat-ms (/ (- (System/nanoTime) t0) 1e6)
                      ws (:webhook-sink @state)
                      outage? (and ws (not= :healthy @(:mode ws)))
                      blocked? (and (= :mutate-object (:f op)) outage? (>= lat-ms 2500.0))
                      enriched (cond-> (merge value res {:latency-ms lat-ms
                                                         :created-ms (System/currentTimeMillis)})
                                 (= :mutate-object (:f op)) (assoc :blocked-by-target-outage? (boolean blocked?)))]
                  (swap! state (fn [s]
                                 (-> s
                                     (assoc-in [:puts obj-key] enriched)
                                     (update :retagged (fnil disj #{}) obj-key))))
                  (assoc op :type :ok :value enriched))
                (catch Throwable e
                  (write-err op e))))))

        :source-delete-marker
        (let [{:keys [key]} (:value op)]
          (locking (key-lock lock-map key)
            (try
              (let [res (s3/delete-object! conn bucket key)
                    enriched (merge (:value op) res {:delete-marker? true})]
                (swap! state assoc-in [:puts key] enriched)
                (assoc op :type :ok :value enriched))
              (catch Throwable e
                (write-err op e)))))

        :reload-replication-config
        ;; Concurrent replication config reload churn during repeated deletes (#9892)
        (let [{:keys [replication-configured? replication-arn]} @state
              priority (long (get-in op [:value :priority] 1))
              rule-id (or (get-in op [:value :rule-id]) "jepsen-repl")]
          (if-not (and replication-configured? (seq replication-arn))
            (assoc op :type :fail :error :bucket-replication-not-configured)
            (try
              (s3/put-bucket-replication! conn bucket replication-arn
                                          :rule-id rule-id
                                          :prefix "prod/"
                                          :priority priority
                                          :delete-marker-replication? true)
              (swap! state update :config-reloads (fnil inc 0))
              (assoc op :type :ok :value {:rule-id rule-id :priority priority :reloaded? true})
              (catch Throwable e
                (write-err op e)))))

        :toggle-webhook-fault
        (if-let [ws (:webhook-sink @state)]
          (let [next-mode (rand-nth [:healthy :error-500 :blackhole-slow :healthy])]
            (sink/set-mode! ws next-mode)
            (assoc op :type :ok :value {:webhook-mode next-mode}))
          (assoc op :type :fail :error :no-webhook-sink))

        :trigger-transition
        (let [tier (or (:transition-tier @state) (:transition-storage-class test))]
          (if-not (seq tier)
            (assoc op :type :fail :error :no-transition-tier)
            (try
              (let [resp (admin/trigger-ilm-transition-run!
                          {:http http :endpoint endpoint :bucket bucket
                           :prefix "cold-" :tier tier :async? false
                           :access-key (:access-key test) :secret-key (:secret-key test)})]
                (if (<= 200 (:status resp) 299)
                  (assoc op :type :ok :value {:tier tier :status (:status resp)})
                  (assoc op :type :fail :error [:transition-run-status (:status resp)])))
              (catch Throwable e
                (read-err op e)))))

        :copy
        (let [{:keys [src-key dst-key]} (:value op)]
          (try
            (let [res (s3/copy-object! conn bucket src-key bucket dst-key)]
              (assoc op :type :ok :value (merge (:value op) res)))
            (catch Throwable e
              (write-err op e))))

        :retag
        (let [{:keys [key tags]} (:value op)]
          (locking (key-lock lock-map key)
            (try
              (s3/put-object-tagging! conn bucket key tags)
              (swap! state update :retagged (fnil conj #{}) key)
              (assoc op :type :ok)
              (catch Throwable e
                (write-err op e)))))

        :worm-put-and-lock
        (let [{:keys [key body mode days legal-hold?]} (:value op)
              until (.plus (Instant/now) (long (or days 30)) ChronoUnit/DAYS)]
          (try
            (let [res (s3/put-object! conn bucket key body)]
              (s3/put-object-retention! conn bucket key mode until :version-id (:version-id res))
              (when legal-hold?
                (s3/put-object-legal-hold! conn bucket key true :version-id (:version-id res)))
              (swap! state assoc-in [:locked key]
                     (merge (:value op) res {:retain-until-ms (.toEpochMilli until)}))
              (assoc op :type :ok :value (merge (:value op) res {:retain-until-ms (.toEpochMilli until)})))
            (catch Throwable e
              (write-err op e))))

        :delete-locked
        (let [{:keys [key bypass?]} (:value op)
              locked (get-in @state [:locked key])]
          (if-not locked
            (assoc op :type :fail :error :no-locked-object-yet)
            (try
              (s3/delete-object-with-bypass! conn bucket key
                                             :version-id (:version-id locked)
                                             :bypass-governance? bypass?)
              (assoc op :type :ok
                     :value (assoc locked :now-ms (System/currentTimeMillis) :bypass? (boolean bypass?)))
              (catch Throwable e
                ;; Preserve indeterminate errors (500/503/timeout) as :info rather than
                ;; masking a server-side breach; :worm-final-verify validates post-heal survival.
                (write-err op e)))))

        :update-retention
        ;; Attempt to shorten COMPLIANCE retention or downgrade COMPLIANCE -> GOVERNANCE.
        ;; RustFS MUST reject this; returning :ok fails worm-checker immediately.
        (let [{:keys [key]} (:value op)
              locked (get-in @state [:locked key])]
          (if-not (and locked (= :compliance (:mode locked)))
            (assoc op :type :fail :error :no-compliance-object-yet)
            (let [shortened (.plus (Instant/now) 1 ChronoUnit/DAYS)]
              (try
                (s3/put-object-retention! conn bucket key :compliance shortened
                                          :version-id (:version-id locked)
                                          :bypass-governance? true)
                (assoc op :type :ok
                       :value {:key key
                               :mode :compliance
                               :old-mode :compliance
                               :new-mode :compliance
                               :old-retain-until-ms (:retain-until-ms locked)
                               :new-retain-until-ms (.toEpochMilli shortened)})
                (catch Throwable e
                  (write-err op e))))))

        :worm-final-verify
        (try
          (let [checks
                (vec
                 (for [[k {:keys [version-id sha256 mode retain-until-ms legal-hold?]}] (:locked @state)
                       ;; Only verify immutable objects that could NOT legally be governance-bypass-deleted
                       :when (or (= :compliance mode) legal-hold?)
                       :let [obs (observe-object conn bucket k)
                             obs-ver (try
                                       (assoc (s3/get-object! conn bucket k :version-id version-id) :found? true)
                                       (catch Throwable e
                                         (if (= :not-found (:class (s3/classify-exception e)))
                                           {:found? false}
                                           (throw e))))
                             ret (when (:found? obs-ver)
                                   (try (s3/get-object-retention! conn bucket k :version-id version-id)
                                        (catch Throwable _ nil)))
                             lh (when (:found? obs-ver)
                                  (try (s3/get-object-legal-hold! conn bucket k :version-id version-id)
                                       (catch Throwable _ nil)))]]
                   {:key k
                    :version-id version-id
                    :found? (boolean (:found? obs-ver))
                    :current-found? (boolean (:found? obs))
                    :sha-ok? (= sha256 (:sha256 obs-ver))
                    :expected-mode mode
                    :actual-mode (:mode ret)
                    :expected-retain-until-ms retain-until-ms
                    :actual-retain-until-ms (:retain-until-ms ret)
                    :expected-legal-hold? (boolean legal-hold?)
                    :actual-legal-hold? (:on? lh)}))]
            (assoc op :type :ok :value {:endpoint endpoint :checks checks}))
          (catch Throwable e
            (read-err op e)))

        :delete-plain
        (let [{:keys [key]} (:value op)]
          (try
            (s3/delete-object! conn bucket key)
            (assoc op :type :ok :value {:key key})
            (catch Throwable e
              (write-err op e))))

        :quota-release
        (try
          (if-let [proof (release-quota! conn test endpoint bucket (:quota-limit-bytes @state))]
            (assoc op :type :ok :value proof)
            (assoc op :type :fail :error :quota-fixture-not-ready))
          (catch Throwable e (read-err op e)))

        (:quota-concurrency :quota-control)
        (try
          (let [control? (= :quota-control (:f op))
                target ((if control? echeck/quota-control-bucket echeck/quota-burst-bucket) bucket)
                limit (:burst-limit-bytes @state)
                baseline (cond
                           control? (quota-control-final conn http test endpoint target)
                           (and (number? limit) (< (* 9 64) limit)) (quota-final conn http test endpoint target))
                attempts (when (echeck/quota-burst-ready? test target baseline control?)
                           (warm-quota-ledger! conn target))
                seeded (when (= :ok (:outcome (peek attempts))) (quota-inventory conn target))]
            (assoc op :type :ok
                   :value {:bucket target :limit-bytes (when-not control? limit) :baseline baseline
                           :initially-empty? (= {} (:objects baseline))
                           :warmup-attempts attempts :seeded-objects seeded
                           :outcomes (when (= {"q-ready" 64} seeded) (quota-burst! test target))}))
          (catch Throwable e (read-err op e)))

        (:quota-check :quota-burst-check :quota-control-check)
        (try
          (let [target (case (:f op)
                         :quota-burst-check (echeck/quota-burst-bucket bucket)
                         :quota-control-check (echeck/quota-control-bucket bucket)
                         bucket)
                verify (if (= :quota-control-check (:f op)) quota-control-final quota-final)]
            (assoc op :type :ok :value (verify conn http test endpoint target)))
          (catch Throwable e (read-err op e)))

        :oidc-auth
        ;; Actively test fail-closed rejection of forged (alg=none) and expired JWTs
        ;; against `POST /rustfs/admin/v3/oidc/validate`.
        (try
          (let [forged-jwt "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJzdWIiOiJhdHRhY2tlciIsImV4cCI6OTk5OTk5OTk5OX0."
                resp (admin/validate-oidc-token! {:http http
                                                  :endpoint endpoint
                                                  :token forged-jwt
                                                  :access-key (:access-key test)
                                                  :secret-key (:secret-key test)})]
            (cond
              (<= 200 (:status resp) 299)
              (assoc op :type :ok :value {:token-kind :forged :allowed? true :status (:status resp)})

              (#{400 401 403} (:status resp))
              (assoc op :type :ok :value {:token-kind :forged :allowed? false :status (:status resp)})

              :else
              (assoc op :type :ok :value {:unconfigured? true :admin-status (:status resp)
                                          :reason :oidc-validate-unconfigured})))
          (catch Throwable e
            (read-err op e)))

        :restore-object
        (let [{:keys [key days]} (:value op)]
          (try
            (s3/restore-object! conn bucket key (or days 2))
            (assoc op :type :ok)
            (catch Throwable e
              (write-err op e))))

        :verify-object
        (let [{:keys [key]} (:value op)]
          (try
            (let [obs (observe-object conn bucket key)
                  gen (parse-generation-from-body (:body obs))
                  exp-tier (or (:transition-tier @state) (:transition-storage-class test))]
              (assoc op :type :ok
                     :value (cond-> (merge (:value op) (select-keys obs [:found? :sha256 :storage-class]))
                              gen (assoc :generation gen)
                              exp-tier (assoc :expected-storage-class exp-tier))))
            (catch Throwable e (read-err op e))))

        :admin-probe
        (let [{:keys [path method body headers]} (:value op)]
          (try
            (let [resp (admin/admin-request! {:http http
                                              :endpoint endpoint
                                              :method (or method "GET")
                                              :path path
                                              :body (or body "")
                                              :headers (or headers {})
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)})]
              (if (<= 200 (:status resp) 299)
                (assoc op :type :ok :value (merge (:value op) {:status (:status resp)}))
                (assoc op :type :fail :error [:admin-http-status (:status resp)])))
            (catch Throwable e
              (read-err op e))))

        :site-snapshot
        (let [peer-endpoint (:site-peer-endpoint test)
              peer-bucket (:site-peer-bucket test)
              expected (into {} (map (fn [[key put]] [key (:sha256 put)])) (:puts @state))]
          (try
            (let [resp (signed-admin-get http test endpoint (:site-repl-info admin/paths))]
              (if (and (true? (get (admin/response-json resp) "enabled"))
                       (seq expected) (seq peer-endpoint) (seq peer-bucket)
                       (not (some #(= peer-endpoint (topo/endpoint-url % (:s3-port test))) (:nodes test))))
                (let [peer (s3/make-client {:endpoint peer-endpoint
                                            :access-key (:access-key test)
                                            :secret-key (:secret-key test)
                                            :timeout-ms (:request-timeout-ms test 5000)})]
                  (try
                    (assoc op :type :ok :value {:sites {endpoint (site-objects conn bucket (keys expected))
                                                      peer-endpoint (wait-for-site-objects peer peer-bucket expected)}})
                    (finally (s3/close-client! peer))))
                (assoc op :type :ok :value {:unconfigured? true :admin-status (:status resp)
                                          :reason :site-peer-or-replication-not-configured})))
            (catch Throwable e (read-err op e))))

        :migration-probe
        (try
          (let [baseline (when (and (:migration-fixture-key test) (:migration-fixture-sha256 test))
                           (migration-snapshot http test bucket))]
            (swap! state assoc :migration-baseline baseline)
            (assoc op :type :ok :value {:baseline-observed? (boolean baseline)}))
          (catch Throwable e (read-err op e)))

        :migration-read
        (try
          (let [key (:migration-fixture-key test)
                observed (when (:migration-baseline @state) (observe-object conn bucket key))]
            (assoc op :type :ok :value (select-keys observed [:found? :sha256])))
          (catch Throwable e (read-err op e)))

        :migration-check
        (try
          (let [key (:migration-fixture-key test)
                baseline (:migration-baseline @state)
                final (when baseline (migration-snapshot http test bucket))
                pulled? (some (fn [[node count]]
                                (and (number? count) (number? (get baseline node))
                                     (> count (get baseline node)))) final)]
            (if pulled?
              (let [{:keys [found? sha256]} (observe-object conn bucket key)]
                (assoc op :type :ok :value {:key key :state :pulled :expected-sha (:migration-fixture-sha256 test)
                                           :actual-sha sha256 :found? found?}))
              (assoc op :type :ok :value {:unconfigured? true
                                         :reason :source-pull-not-observed})))
          (catch Throwable e (read-err op e)))

        :pool-movement-poll
        (try
          (let [mode (if (= :decommission-safety domain) :decommission :rebalance)
                observed (movement-snapshot http test endpoint mode nil)]
            (when (= :active (:state observed))
              (swap! state assoc :active-movement observed))
            (assoc op :type :ok :value observed))
          (catch Throwable e (read-err op e)))

        (:decommission-safety-check :rebalance-safety-check)
        (try
          (let [puts (:puts @state)
                active (:active-movement @state)
                mode (if (= :decommission-safety domain) :decommission :rebalance)
                completed? (and active (= :completed (:state (movement-snapshot http test endpoint mode (:id active)))))]
            (if (and completed? (seq puts))
              (let [listed (mapv :key (s3/list-objects! conn bucket))]
                (assoc op :type :ok
                       :value {:movement-observed? true
                               :duplicate-in-list? (not= (count listed) (count (set listed)))
                               :object-checks (mapv (fn [[key expected]]
                                                      (let [{:keys [sha256 found?]} (observe-object conn bucket key)]
                                                        {:key key :expected-sha (:sha256 expected)
                                                         :actual-sha sha256 :exists? found?})) puts)}))
              (assoc op :type :ok :value {:unconfigured? true :reason :movement-evidence-unavailable})))
          (catch Throwable e (read-err op e)))

        :target-snapshot
        (let [{:keys [replication-configured? replication-target-endpoint replication-target-bucket puts]} @state]
          (if-not (and replication-configured? (seq replication-target-endpoint) (seq replication-target-bucket))
            (assoc op :type :ok :value {:unconfigured? true :reason :bucket-replication-not-configured})
            (let [tc (s3/make-client {:endpoint replication-target-endpoint
                                      :access-key (:access-key test)
                                      :secret-key (:secret-key test)
                                      :timeout-ms (:request-timeout-ms test 5000)})
                  matching-puts (into {} (for [[k m] puts :when (:matches-rule? m)] [k m]))
                  converged? (fn [snap]
                               (every? (fn [[k m]]
                                         (let [t (get snap k)]
                                           (if (:delete-marker? m)
                                             (true? (:delete-marker? t))
                                             (and (some? t)
                                                  (false? (:delete-marker? t))
                                                  (= (:sha256 m) (:sha256 t))))))
                                       matching-puts))
                  deadline (+ (System/currentTimeMillis) 20000)
                  read-in-flight (fn []
                                   (try
                                     (let [r (admin/replication-mrf! {:http http
                                                                      :endpoint endpoint
                                                                      :bucket bucket
                                                                      :aggregate? true
                                                                      :access-key (:access-key test)
                                                                      :secret-key (:secret-key test)
                                                                      :timeout-ms (:request-timeout-ms test 5000)})
                                           counts (admin/parse-replication-mrf-counts r)]
                                       (when (and (map? counts) (number? (:in-flight counts)))
                                         (long (:in-flight counts))))
                                     (catch Throwable _ nil)))]
              (try
                (let [[snapshot in-flight]
                      (loop []
                        (let [vers (s3/list-versions! tc replication-target-bucket)
                              latest-dms (into #{} (comp (filter :latest?) (map :key)) (:delete-markers vers))
                              latest-vs (into #{} (comp (filter :latest?) (map :key)) (:versions vers))
                              all-target-keys (into latest-vs latest-dms)
                              snap (into {}
                                         (for [k all-target-keys]
                                           (if (contains? latest-dms k)
                                             [k {:delete-marker? true :status :replica}]
                                             (let [obs (observe-object tc replication-target-bucket k)
                                                   hd (try (s3/head-object! tc replication-target-bucket k)
                                                           (catch Throwable _ nil))
                                                   rstatus (some-> (:replication-status hd) str/upper-case)]
                                               [k {:sha256 (:sha256 obs)
                                                   :generation (parse-generation-from-body (:body obs))
                                                   :delete-marker? false
                                                   :status (if (= "REPLICA" rstatus) :replica (keyword (str/lower-case (or rstatus "unknown"))))}]))))
                              inf (read-in-flight)]
                          (if (or (and (converged? snap) (or (nil? inf) (zero? inf)))
                                  (> (System/currentTimeMillis) deadline))
                            [snap inf]
                            (do (Thread/sleep 500) (recur)))))]
                  (cond-> (assoc op :type :ok :value snapshot
                                 :config-reloads (long (:config-reloads @state 0)))
                    (number? in-flight) (assoc :in-flight in-flight)))
                (catch Throwable e (read-err op e))
                (finally (s3/close-client! tc))))))

        :lifecycle-check
        (let [{:keys [lifecycle-configured? expiry-days puts worm-in-ilm]} @state]
          (if-not lifecycle-configured?
            (assoc op :type :ok :value {:unconfigured? true :reason :lifecycle-not-configured})
            (try
              (let [ilm-resp (signed-admin-get http test endpoint (:ilm-expiry-status admin/paths))
                    now-ms (server-time-ms ilm-resp)
                    exp-days (long (or expiry-days 1))
                    jump-days (if (contains? (set (:faults test)) :clock-jump)
                                (long (:clock-jump-days test 45))
                                0)
                    calc-age (fn [meta]
                               (let [c-ms (long (or (:created-ms meta) now-ms))
                                     base (quot (max 0 (- now-ms c-ms)) 86400000)]
                                 [base (+ base jump-days)]))
                    worm-checks
                    (for [[k meta] worm-in-ilm
                          :let [obs (observe-object conn bucket k)
                                [age max-age] (calc-age meta)]]
                      {:key k :worm-locked? true :age-days age :max-age-days max-age
                       :expiry-days exp-days :exists? (boolean (:found? obs))})
                    plain-checks
                    (for [[k meta] puts
                          :when (not (contains? worm-in-ilm k))
                          :let [obs (observe-object conn bucket k)
                                [age max-age] (calc-age meta)]]
                      {:key k :worm-locked? false :age-days age :max-age-days max-age
                       :expiry-days exp-days :exists? (boolean (:found? obs))})]
                (assoc op :type :ok
                       :value {:ilm-status (:status ilm-resp)
                               :checks (vec (concat worm-checks plain-checks))}))
              (catch Throwable e (read-err op e)))))

        :tag-lifecycle-check
        (let [{:keys [tag-lifecycle-configured? puts retagged]} @state]
          (if-not tag-lifecycle-configured?
            (assoc op :type :ok :value {:unconfigured? true :reason :tag-lifecycle-not-configured})
            (try
              (let [ilm-resp (signed-admin-get http test endpoint (:ilm-expiry-status admin/paths))
                    now-ms (server-time-ms ilm-resp)
                    clock-jumped? (contains? (set (:faults test)) :clock-jump)
                    jump-days (if clock-jumped? (long (:clock-jump-days test 45)) 0)
                    checks
                    (vec
                     (for [[k meta] puts
                           :let [obs (observe-object conn bucket k)
                                 retagged? (contains? (or retagged #{}) k)
                                 c-ms (long (or (:created-ms meta) now-ms))
                                 age-days (quot (max 0 (- now-ms c-ms)) 86400000)
                                 init-tags (:tags meta)
                                 matched-and? (and (str/starts-with? k "logs/")
                                                   (= "ephemeral" (get init-tags "env"))
                                                   (= "scratch" (get init-tags "tier")))]]
                       {:key k
                        :matches-and-filter? matched-and?
                        :past-age? (>= age-days 1)
                        :may-expire? (>= (+ age-days jump-days) 1)
                        :retagged-safe? retagged?
                        :exists? (boolean (:found? obs))}))]
                (assoc op :type :ok :value {:checks checks}))
              (catch Throwable e (read-err op e)))))

        :notification-verify
        (let [{:keys [notification-configured? webhook-sink puts]} @state]
          (if-not (and notification-configured? webhook-sink)
            (assoc op :type :ok :value {:unconfigured? true :reason :notification-not-configured})
            (try
              ;; Heal sink back to :healthy so queued events drain after outage
              (sink/set-mode! webhook-sink :healthy)
              (let [expected-ids (set (keep #(when (:matches-filter? %) (:event-id %)) (vals puts)))
                    deadline (+ (System/currentTimeMillis) 15000)
                    delivered-ids
                    (loop []
                      (let [ids (set (keep parse-event-id-from-key (sink/delivered-keys webhook-sink)))]
                        (if (or (every? ids expected-ids)
                                (> (System/currentTimeMillis) deadline))
                          ids
                          (do (Thread/sleep 400) (recur)))))]
                (assoc op :type :ok :value (vec (sort delivered-ids))))
              (catch Throwable e (read-err op e)))))

        (:expansion-verify :decommission-verify
         :rebalance-verify
         :audit-verify :tier-check :restore-check
         :table-verify)
        (try
          (let [admin-path (get admin/paths
                                (case (:f op)
                                  (:expansion-verify :decommission-verify) :pool-status
                                  :rebalance-verify :rebalance-status
                                  :audit-verify :audit-targets
                                  (:tier-check :restore-check) :tier
                                  :table-verify :s3-tables-config
                                  :info))
                resp (signed-admin-get http test endpoint admin-path)]
            (assoc op :type :ok :value {:unconfigured? true :admin-status (:status resp)
                                      :reason :feature-evidence-not-collected}))
          (catch Throwable e
            (read-err op e))))))

  (teardown! [_ test]
    (locking state
      (when-not (:teardown-done? @state)
        (swap! state assoc :teardown-done? true)
        (when-let [ws (:webhook-sink @state)]
          (sink/stop-sink! ws)
          (let [h (admin/make-http-client 5000)
                ep (topo/endpoint-url (first (:nodes test)) (:s3-port test 9000))]
            (try
              (admin/remove-webhook-notification-target!
               {:http h :endpoint ep :target-name "jepsen"
                :access-key (:access-key test) :secret-key (:secret-key test)})
              (catch Throwable _)
              (finally (admin/close-http-client! h))))))))

  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn- mk-enterprise-workload
  [domain opts gen-fn checker-inst & {:keys [final-op]}]
  (let [state (atom {:puts {} :locked {}})
        lock-map (ConcurrentHashMap.)]
    (cond-> {:client (EnterpriseS3Client. nil nil nil (:bucket opts) domain state lock-map)
             :generator gen-fn
             :checker checker-inst}
      final-op (assoc :final-generator (gen/once {:type :invoke :f final-op})))))

;; ---------------------------------------------------------------------------
;; All 19 Enterprise Workloads
;; ---------------------------------------------------------------------------

(defn site-replication-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :site-replication opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :site-write :value {:entity-key (str "site-obj-" i) :body (str "v-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:site-repl-status admin/paths)}})])
     (echeck/site-replication-checker)
     :final-op :site-snapshot)))

(defn bucket-replication-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :bucket-replication opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)
                       matching? (not= 0 (mod i 4))
                       k (str (if matching? "prod/" "scratch/") "repl-" (mod i 5))]
                   {:type :invoke :f :source-put
                    :value {:key k :generation i :body (str "repl-body-" i) :matches-rule? matching?}}))
               (fn [_ _]
                 {:type :invoke :f :source-delete-marker
                  :value {:key (str "prod/repl-" (rand-int 5)) :matches-rule? true}})
               (fn [_ _]
                 {:type :invoke :f :source-delete-marker
                  :value {:key (str "prod/repl-" (rand-int 5)) :matches-rule? true}})
               (fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :reload-replication-config
                    :value {:priority (if (even? i) 1 2)
                            :rule-id (if (even? i) "jepsen-repl" "jepsen-repl-churn")}}))])
     (echeck/bucket-replication-checker)
     :final-op :target-snapshot)))

(defn worm-workload [opts]
  (let [n (atom 0)]
    (assoc (mk-enterprise-workload
            :worm opts
            (gen/mix [(fn [_ _]
                        (let [i (swap! n inc)
                              mode (if (even? i) :compliance :governance)
                              ;; Mix normal keys, ILM-expiring-prefix keys, and pre-existing upgrade key
                              k (cond
                                  (zero? (mod i 5)) "worm-upgrade-0"
                                  (zero? (mod i 3)) (str "worm-ilm-" (mod i 4))
                                  :else (str "worm-" (mod i 4)))]
                          {:type :invoke :f :worm-put-and-lock
                           :value {:key k :body (str "immutable-" i)
                                   :mode mode :days 30 :legal-hold? (= 0 (mod i 3))}}))
                      (fn [_ _]
                        {:type :invoke :f :delete-locked
                         :value {:key (rand-nth ["worm-0" "worm-1" "worm-2" "worm-3" "worm-ilm-0" "worm-upgrade-0"])
                                 :bypass? (zero? (rand-int 2))}})
                      (fn [_ _]
                        {:type :invoke :f :update-retention
                         :value {:key (rand-nth ["worm-0" "worm-2" "worm-ilm-0" "worm-upgrade-0"])}})])
            (echeck/worm-checker))
           :final-generator (gen/each-node (gen/once {:type :invoke :f :worm-final-verify})))))

(defn lifecycle-transition-workload [opts]
  (let [n (atom 0)]
    (assoc (mk-enterprise-workload
            :lifecycle-transition opts
            (gen/mix [(fn [_ _]
                        (let [i (swap! n inc)]
                          {:type :invoke :f :put :value {:key (str "cold-" (mod i 5)) :generation i :body (str "cold-v" i)}}))
                      (fn [_ _]
                        {:type :invoke :f :trigger-transition})
                      (fn [_ _]
                        {:type :invoke :f :verify-object :value {:key (str "cold-" (rand-int 5))}})])
            (echeck/lifecycle-transition-checker))
           :final-generator
           (gen/phases
            (gen/once {:type :invoke :f :trigger-transition})
            (map (fn [i]
                   (gen/once {:type :invoke :f :verify-object :value {:key (str "cold-" i)}}))
                 (range 5))))))

(defn lifecycle-expiration-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :lifecycle-expiration opts
     (fn [_ _]
       (let [i (swap! n inc)]
         {:type :invoke :f :put :value {:key (str "exp/plain-" i) :body (str "exp-payload-" i)}}))
     (echeck/lifecycle-expiration-checker)
     :final-op :lifecycle-check)))

(defn lifecycle-tag-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :lifecycle-tag opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)
                       match-and? (not= 0 (mod i 3))]
                   {:type :invoke :f :put
                    :value {:key (str "logs/tag-" (mod i 6))
                            :body (str "log-" i)
                            :tags (if match-and?
                                    {"env" "ephemeral" "tier" "scratch"}
                                    {"env" "ephemeral" "tier" "prod"})}}))
               (fn [_ _]
                 {:type :invoke :f :retag
                  :value {:key (str "logs/tag-" (rand-int 6))
                          :tags {"env" "production"}}})])
     (echeck/lifecycle-tag-checker)
     :final-op :tag-lifecycle-check)))

(defn pool-expansion-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :pool-expansion opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "exp-pool-" i) :body (str "p-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:pool-status admin/paths)}})])
     (echeck/pool-expansion-checker)
     :final-op :expansion-verify)))

(defn pool-decommission-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :pool-decommission opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "decom-" i) :body (str "d-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:pool-status admin/paths)}})])
     (echeck/pool-decommission-checker)
     :final-op :decommission-verify)))

(defn pool-rebalance-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :pool-rebalance opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "rebal-" i) :body (str "r-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :admin-probe :value {:path (:rebalance-status admin/paths)}})])
     (echeck/pool-rebalance-checker)
     :final-op :rebalance-verify)))

(defn decommission-safety-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :decommission-safety opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "dsafe-" i) :body (str "ds-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :pool-movement-poll})])
     (echeck/decommission-safety-checker)
     :final-op :decommission-safety-check)))

(defn rebalance-safety-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :rebalance-safety opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "rsafe-" i) :body (str "rs-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :pool-movement-poll})])
     (echeck/rebalance-safety-checker)
     :final-op :rebalance-safety-check)))

(defn oidc-workload [opts]
  (mk-enterprise-workload
   :oidc opts
   (fn [_ _]
     {:type :invoke :f :admin-probe
      :value {:path (:oidc-config admin/paths)}})
   (echeck/oidc-checker)
   :final-op :oidc-auth))

(defn notification-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :notification opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)
                       matches? (even? i)]
                   {:type :invoke :f :mutate-object
                    :value {:event-id i
                            :key (str (if matches? "uploads/ev-" "other/ev-") i ".json")
                            :matches-filter? matches?}}))
               (fn [_ _]
                 {:type :invoke :f :mutate-object
                  :value (let [i (swap! n inc)
                               matches? (even? i)]
                           {:event-id i
                            :key (str (if matches? "uploads/ev-" "other/ev-") i ".json")
                            :matches-filter? matches?})})
               (fn [_ _]
                 {:type :invoke :f :toggle-webhook-fault})])
     (echeck/notification-checker)
     :final-op :notification-verify)))

(defn audit-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :audit opts
     (fn [_ _]
       (let [i (swap! n inc)]
         {:type :invoke :f :audited-op
          :value {:request-id (str "req-" i) :key (str "audit-k-" i)}}))
     (echeck/audit-checker)
     :final-op :audit-verify)))

(defn tiering-workload [opts]
  (mk-enterprise-workload
   :tiering opts
   (fn [_ _]
     {:type :invoke :f :admin-probe :value {:path (:tier admin/paths)}})
   (echeck/tiering-checker)
   :final-op :tier-check))

(defn tiered-restore-workload [opts]
  (let [n (atom 0)]
    (mk-enterprise-workload
     :tiered-restore opts
     (gen/mix [(fn [_ _]
                 (let [i (swap! n inc)]
                   {:type :invoke :f :put :value {:key (str "tier-" (mod i 4)) :body (str "cold-" i)}}))
               (fn [_ _]
                 {:type :invoke :f :restore-object :value {:key (str "tier-" (rand-int 4)) :days 2}})])
     (echeck/tiered-restore-checker)
     :final-op :restore-check)))

(defn s3-tables-workload [opts]
  (mk-enterprise-workload
   :s3-tables opts
   (fn [_ _]
     {:type :invoke :f :admin-probe :value {:path (:s3-tables-config admin/paths)}})
   (echeck/s3-tables-checker)
   :final-op :table-verify))

(defn quota-workload [opts]
  (let [n (atom 0)
        copy-n (atom 0)
        bucket (:bucket opts "jepsen")]
    (assoc (mk-enterprise-workload
            :quota opts
            (gen/mix [(fn [_ _]
                        (let [i (swap! n inc)]
                          {:type :invoke :f :put :value {:key (str "q-" (mod i 12)) :body (apply str (repeat 512 "Q"))}}))
                      (fn [_ _]
                        (let [c (swap! copy-n inc)
                              ;; Copy the 64-byte permanent seed most of the time so CopyObject
                              ;; succeeds cleanly while 512B puts hammer the 4096B ceiling; also
                              ;; periodically copy a 512B key to exercise quota rejection on copy.
                              src (if (zero? (mod c 3)) "q-1" "q-seed")]
                          {:type :invoke :f :copy :value {:src-key src :dst-key (str "q-copy-" (rand-int 4))}}))
                      (fn [_ _]
                        (let [k (if (zero? (rand-int 4))
                                  (str "q-copy-" (rand-int 4))
                                  (str "q-" (rand-int 12)))]
                          {:type :invoke :f :delete-plain :value {:key k}}))
                      (fn [_ _]
                        {:type :invoke :f :admin-probe :value {:path (admin/quota-stats-path bucket)}})])
            (echeck/quota-checker)
            :final-op :quota-check)
           :db-env {:RUSTFS_SCANNER_ENABLED "true" :RUSTFS_SCANNER_CYCLE "3"
                    :RUSTFS_SCANNER_START_DELAY_SECS "1"}
           :final-generator (gen/phases
                             (gen/once {:type :invoke :f :quota-release})
                             (gen/once {:type :invoke :f :quota-control})
                             (gen/once {:type :invoke :f :quota-concurrency})
                             (gen/each-node (gen/once {:type :invoke :f :quota-check}))
                             (gen/each-node (gen/once {:type :invoke :f :quota-burst-check}))
                             (gen/each-node (gen/once {:type :invoke :f :quota-control-check})))
           :warmup-generator (gen/phases
                              (gen/once {:type :invoke :f :put
                                         :value {:key "q-seed" :body (apply str (repeat 64 "S"))}})
                              (gen/once {:type :invoke :f :copy
                                         :value {:src-key "q-seed" :dst-key "q-copy-0"}})))))

(defn on-demand-migration-workload [opts]
  (assoc (mk-enterprise-workload
          :on-demand-migration opts
          (constantly {:type :invoke :f :migration-read})
          (echeck/on-demand-migration-checker)
          :final-op :migration-check)
         :warmup-generator (gen/once {:type :invoke :f :migration-probe})))

(def enterprise-workloads
  "Twelve runnable enterprise workloads that collect real feature-specific
  verification evidence (included in `--suite enterprise` and `--suite all`)."
  {:site-replication     site-replication-workload
   :bucket-replication   bucket-replication-workload
   :worm                 worm-workload
   :lifecycle-transition lifecycle-transition-workload
   :lifecycle-expiration lifecycle-expiration-workload
   :lifecycle-tag        lifecycle-tag-workload
   :decommission-safety  decommission-safety-workload
   :rebalance-safety     rebalance-safety-workload
   :oidc                 oidc-workload
   :notification         notification-workload
   :quota                quota-workload
   :on-demand-migration  on-demand-migration-workload})

(def unimplemented-enterprise-stubs
  "Seven enterprise stub workloads whose final verification ops currently return
  `:unconfigured? true` (`:valid? :unknown`) without collecting feature-specific
  evidence. Excluded from `--suite enterprise` and `--suite all` so suites only
  run real workloads; still callable explicitly via `-w <name>`."
  {:pool-expansion       pool-expansion-workload
   :pool-decommission    pool-decommission-workload
   :pool-rebalance       pool-rebalance-workload
   :audit                audit-workload
   :tiering              tiering-workload
   :tiered-restore       tiered-restore-workload
   :s3-tables            s3-tables-workload})
