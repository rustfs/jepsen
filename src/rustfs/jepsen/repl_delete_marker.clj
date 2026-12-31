(ns rustfs.jepsen.repl-delete-marker
  "Replication DeleteMarker read-proxy bypass & status write-back lock-wedge
  chaos workload and checker (`:repl-delete-marker-chaos`), targeting
  `rustfs/backlog#3478` and `rustfs/backlog#3485`.

  Exercises multi-pool or dual-site replication with concurrent versioned PUTs,
  unversioned DeleteMarkers, and unversioned read-proxy GETs under network,
  process, and lock-RPC faults:
    1. Once a DeleteMarker is acknowledged on the source for a key, an
       unversioned read-proxy GET (no VersionId) MUST NOT bypass the source
       DeleteMarker to serve a stale version from the replication target
       (`#3478` zero stale-version resurrection).
    2. Replication status write-back (`PENDING -> COMPLETED/FAILED`) MUST NOT
       cause sustained HTTP 503 read lock wedges or orphan distributed locks
       (`#3485`)."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import (java.time Instant)
           (java.time.format DateTimeFormatter)))

(defn- node-client
  [test endpoint]
  (s3/make-client {:endpoint endpoint
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- write-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- resolve-endpoints
  "Determine source and replication-target endpoints for `test`.
  On `:dual-3x2`, Site A is source and Site B is target; on single-site or
  multi-pool topologies, uses `--replication-target-endpoint` if set, otherwise
  the last cluster node (different pool when `--pools >= 2`)."
  [test]
  (let [port (:s3-port test 9000)
        site-a (topo/site-a-nodes test)
        site-b (topo/site-b-nodes test)
        src-node (or (first site-a) (first (:nodes test)))
        src-ep (topo/endpoint-url src-node port)
        tgt-ep (or (:replication-target-endpoint test)
                   (when (seq site-b) (topo/endpoint-url (first site-b) port))
                   (topo/endpoint-url (last (:nodes test)) port))]
    {:source-endpoint src-ep
     :target-endpoint tgt-ep}))

(defn- observe-current
  [conn bucket k]
  (try
    (let [{:keys [sha256 version-id etag]} (s3/get-object! conn bucket k)]
      {:found? true :status 200 :sha256 sha256 :version-id version-id :etag etag})
    (catch Throwable e
      (let [cl (s3/classify-exception e)]
        (if (= :not-found (:class cl))
          {:found? false :status 404}
          (throw e))))))

(def ^:private expired-key "rdm/expired-retention")
(def ^:private recovery-key "rdm/retention-recovery-control")
(def ^:private recovery-payload "ordinary replication after retention rejection")

(defn- count-retention-rejections [lines bucket version-id]
  (count
    (filter
      (fn [line]
        (when-let [entry (admin/parse-json-body line)]
          (and (= "replication_object_failed" (get entry "event"))
               (= bucket (get entry "bucket"))
               (= expired-key (get entry "object"))
               (= version-id (get entry "version_id"))
               (str/includes? (str/lower-case (str (get entry "error")))
                              "retain until date must be in the future"))))
      lines)))

(defn- retention-rejection-count [test bucket version-id]
  (let [source-nodes (or (seq (topo/site-a-nodes test)) (:nodes test))]
    (reduce + (vals
                (c/on-nodes test source-nodes
                            (fn [_ _]
                              (c/su
                                (let [lines (c/exec :bash :-c
                                                    "if [ -e \"$1\" ]; then grep -F -- \"$2\" \"$1\" || [ \"$?\" -eq 1 ]; fi"
                                                    "retention-log" rdb/log-file version-id)]
                                  (count-retention-rejections (str/split-lines lines) bucket version-id)))))))))

(defn- await-observation [deadline ready? observe]
  (loop []
    (let [value (observe)]
      (if (or (ready? value) (>= (System/nanoTime) deadline))
        value
        (do (Thread/sleep 250) (recur))))))

(defn- endpoint-time [http endpoint]
  (let [response (admin/health-cluster! {:http http :endpoint endpoint})
        date (first (get-in response [:headers "date"]))]
    (when-not (and (= 200 (:status response)) date)
      (throw (ex-info "Replication endpoint did not report a healthy server time"
                      {:endpoint endpoint :status (:status response)})))
    (Instant/from (.parse DateTimeFormatter/RFC_1123_DATE_TIME date))))

(defn- await-retention-expiry! [http source target ^Instant retain-until]
  (let [deadline (+ (System/nanoTime) 60000000000)
        observe-expiry
        (fn [endpoint]
          (let [^Instant observed (await-observation deadline
                                                     #(not (.isBefore ^Instant % retain-until))
                                                     #(endpoint-time http endpoint))]
            (when (.isBefore observed retain-until)
              (throw (ex-info "Retention did not expire on the replication endpoint"
                              {:endpoint endpoint :retain-until retain-until})))
            (.toEpochMilli observed)))]
    {:retain-until-ms (.toEpochMilli retain-until)
     :source-observed-ms (observe-expiry source)
     :target-observed-ms (observe-expiry target)}))

(defrecord ReplDeleteMarkerClient [conn http node endpoint bucket state]
  client/Client
  (open! [this test node]
    (let [src-node (topo/site-a-peer-for-node test node)
          ep (topo/endpoint-url src-node (:s3-port test 9000))]
      (assoc this
             :conn (node-client test ep)
             :http (admin/make-http-client (:request-timeout-ms test 5000))
             :node src-node
             :endpoint ep)))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [{:keys [source-endpoint target-endpoint]} (resolve-endpoints test)
              target-bucket (or (:replication-target-bucket test) (str bucket "-replica"))
              src-c (node-client test source-endpoint)
              tgt-c (node-client test target-endpoint)
              h (admin/make-http-client 10000)]
          (try
            (let [expiring? (:expired-retention? @state)]
              (s3/ensure-bucket! src-c bucket :versioned? true :object-lock? expiring?)
              (s3/ensure-bucket! tgt-c target-bucket :versioned? true :object-lock? expiring?)
              (when expiring?
                (let [{:keys [version-id]} (s3/put-object! src-c bucket expired-key "retained")
                      retain-until (.plusSeconds (endpoint-time h source-endpoint) 10)]
                  (s3/put-object-retention! src-c bucket expired-key :compliance retain-until
                                            :version-id version-id)
                  (swap! state assoc
                         :expired-version version-id
                         :expiry (await-retention-expiry! h source-endpoint target-endpoint retain-until)))))
            (let [resp (admin/set-remote-replication-target!
                        {:http h
                         :endpoint source-endpoint
                         :source-bucket bucket
                         :target-bucket target-bucket
                         :target-endpoint target-endpoint
                         :target-access-key (:access-key test)
                         :target-secret-key (:secret-key test)
                         :access-key (:access-key test)
                         :secret-key (:secret-key test)})
                  status (:status resp)
                  raw-arn (when (and (number? status) (<= 200 status 299))
                            (let [parsed (admin/response-json resp)]
                              (cond
                                (string? parsed) parsed
                                (string? (get parsed "arn")) (get parsed "arn")
                                :else (str/replace (str/trim (str (:body resp))) #"^\"|\"$" ""))))]
              (when-not (and (number? status) (<= 200 status 299) (not (str/blank? raw-arn)))
                (throw (ex-info "Failed to configure remote replication target for repl-delete-marker-chaos"
                                {:source-endpoint source-endpoint
                                 :target-endpoint target-endpoint
                                 :source-bucket bucket
                                 :target-bucket target-bucket
                                 :status status
                                 :body (:body resp)})))
              (s3/put-bucket-replication! src-c bucket raw-arn
                                          :rule-id "jepsen-rdm"
                                          :prefix "rdm/"
                                          :existing-object-replication? (:expired-retention? @state)
                                          :delete-marker-replication? true)
              (swap! state assoc
                     :replication-configured? true
                     :replication-arn raw-arn))
            (swap! state assoc
                   :source-endpoint source-endpoint
                   :target-endpoint target-endpoint
                   :target-bucket target-bucket
                   :setup-done? true)
            (finally
              (s3/close-client! src-c)
              (s3/close-client! tgt-c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (case (:f op)
      :rdm-put
      (let [{:keys [key body generation]} (:value op)
            expected-sha (s3/sha256-hex body)]
        (swap! state update :keys (fnil conj #{}) key)
        (try
          (let [{:keys [version-id sha256 etag]} (s3/put-object! conn bucket key body)]
            (swap! state update-in [:known-versions key] (fnil conj [])
                   {:version-id version-id :sha256 sha256 :generation generation})
            (assoc op :type :ok :value {:key key
                                        :version-id version-id
                                        :sha256 sha256
                                        :etag etag
                                        :generation generation
                                        :endpoint endpoint}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :sha256 expected-sha :generation generation :endpoint endpoint})
                res)))))

      :rdm-delete-marker
      (let [{:keys [key]} (:value op)]
        (swap! state update :keys (fnil conj #{}) key)
        (try
          (let [{:keys [version-id delete-marker?]} (s3/delete-object! conn bucket key)]
            (assoc op :type :ok :value {:key key
                                        :version-id version-id
                                        :delete-marker? (boolean delete-marker?)
                                        :endpoint endpoint}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :delete-marker? true :endpoint endpoint})
                res)))))

      :rdm-proxy-get
      ;; Unversioned GET (NO VersionId) through source/proxy endpoint.
      ;; MUST honor local source DeleteMarker (404) and NEVER resurrect stale target version.
      (let [k (get-in op [:value :key])]
        (try
          (let [{:keys [sha256 version-id etag]} (s3/get-object! conn bucket k)]
            (assoc op :type :ok :value {:key k
                                        :found? true
                                        :status 200
                                        :version-id version-id
                                        :sha256 sha256
                                        :etag etag
                                        :endpoint endpoint}))
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (cond
                (= :not-found class)
                (assoc op :type :ok :value {:key k :found? false :status 404 :endpoint endpoint})

                (or (= 503 status) (contains? #{"ServiceUnavailable" "SlowDown"} code))
                (assoc op :type :fail
                       :value {:key k :status (or status 503) :code code :http-503? true :endpoint endpoint}
                       :error [class status code message])

                :else
                (assoc op :type :fail
                       :value {:key k :status status :code code :endpoint endpoint}
                       :error [class status code message]))))))

      :rdm-target-get
      (let [k (get-in op [:value :key])
            {:keys [target-endpoint target-bucket]} @state]
        (if-not (and (seq target-endpoint) (seq target-bucket))
          (assoc op :type :fail :error :target-not-configured)
          (let [tc (node-client test target-endpoint)]
            (try
              (let [obs (observe-current tc target-bucket k)]
                (assoc op :type :ok :value (assoc obs :key k :endpoint target-endpoint)))
              (catch Throwable e
                (read-err op e))
              (finally
                (s3/close-client! tc))))))

      :rdm-observe-expired-retention
      (try
        (let [version-id (:expired-version @state)
              deadline (+ (System/nanoTime) 30000000000)
              status (await-observation deadline #(= "FAILED" %)
                                        #(:replication-status
                                          (s3/head-object! conn bucket expired-key :version-id version-id)))
              rejections (if (= "FAILED" status)
                           (await-observation deadline pos? #(retention-rejection-count test bucket version-id))
                           0)]
          (assoc op :type :ok :value (cond-> {:phase (get-in op [:value :phase])
                                             :status status
                                             :rejections rejections}
                                       (= :before (get-in op [:value :phase]))
                                       (assoc :expiry (:expiry @state)))))
        (catch Exception e (read-err op e)))

      :rdm-verify-retention-recovery
      (try
        (let [{:keys [target-endpoint target-bucket]} @state
              {:keys [version-id]} (s3/put-object! conn bucket recovery-key recovery-payload)
              deadline (+ (System/nanoTime) 30000000000)
              status (await-observation deadline #(= "COMPLETED" %)
                                        #(:replication-status
                                          (s3/head-object! conn bucket recovery-key :version-id version-id)))]
          (with-open [target (node-client test target-endpoint)]
            (assoc op :type :ok :value
                   {:status status
                    :replica-sha (when (= "COMPLETED" status)
                                   (:sha256 (s3/get-object! target target-bucket recovery-key)))})))
        (catch Exception e (read-err op e)))

      :rdm-final-verify
      (let [{:keys [replication-configured? target-endpoint target-bucket keys]} @state]
        (if-not (and replication-configured? (seq target-endpoint) (seq target-bucket))
          (assoc op :type :ok :value {:unconfigured? true
                                      :endpoint endpoint
                                      :reason :replication-not-configured})
          (let [tc (node-client test target-endpoint)
                tracked-keys (sort (or (seq keys) []))]
            (try
              (let [deadline (+ (System/currentTimeMillis) 15000)
                    read-in-flight (fn []
                                     (try
                                       (let [r (admin/replication-mrf! {:http http
                                                                        :observation-route (admin/observation-route test)
                                                                        :endpoint endpoint
                                                                        :bucket bucket
                                                                        :aggregate? true
                                                                        :access-key (:access-key test)
                                                                        :secret-key (:secret-key test)
                                                                        :timeout-ms (:request-timeout-ms test 5000)})
                                             counts (admin/parse-replication-mrf-counts r)]
                                         (when (and (map? counts) (number? (:in-flight counts)))
                                           (long (:in-flight counts))))
                                       (catch Throwable _ nil)))
                    in-flight (loop []
                                (let [inf (read-in-flight)]
                                  (if (or (nil? inf) (zero? inf) (> (System/currentTimeMillis) deadline))
                                    inf
                                    (do (Thread/sleep 400) (recur)))))
                    src-current (into {} (for [k tracked-keys] [k (observe-current conn bucket k)]))
                    tgt-vers (s3/list-versions! tc target-bucket :prefix "rdm/")
                    tgt-latest-dms (into #{} (comp (filter :latest?) (map :key)) (:delete-markers tgt-vers))
                    tgt-current (into {}
                                      (for [k tracked-keys]
                                        (if (contains? tgt-latest-dms k)
                                          [k {:found? false :delete-marker? true}]
                                          [k (assoc (observe-current tc target-bucket k) :delete-marker? false)])))
                    locks-res (admin/poll-leaked-locks! {:http http
                                                         :observation-route (admin/observation-route test)
                                                         :endpoint endpoint
                                                         :access-key (:access-key test)
                                                         :secret-key (:secret-key test)
                                                         :bucket-prefixes [bucket target-bucket]
                                                         :timeout-ms (:request-timeout-ms test 5000)
                                                         :max-attempts 5
                                                         :poll-ms 500
                                                         :filter-lock-types? true})]
                (assoc op :type :ok
                       :value (cond-> {:endpoint endpoint
                                       :replication-configured? true
                                       :source-current src-current
                                       :target-current tgt-current
                                       :top-locks-checked? (:checked? locks-res)
                                       :leaked-locks (:leaked locks-res)}
                                (number? in-flight) (assoc :in-flight in-flight))))
              (catch Throwable e
                (read-err op e))
              (finally
                (s3/close-client! tc))))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

;; ---------------------------------------------------------------------------
;; Replication DeleteMarker & Lock-Wedge Checker (#3478 & #3485)
;; ---------------------------------------------------------------------------

(defn- read-503-op?
  [op]
  (let [v (:value op)
        err (:error op)
        status (or (when (map? v) (:status v))
                   (when (sequential? err) (second err)))
        code (or (when (map? v) (:code v))
                 (when (sequential? err) (nth err 2 nil)))]
    (boolean
     (or (and (map? v) (true? (:http-503? v)))
         (= 503 status)
         (contains? #{"ServiceUnavailable" "SlowDown"} code)))))

(defn- max-consecutive-streak
  [pred coll]
  (first
   (reduce (fn [[best cur] item]
             (if (pred item)
               (let [nxt (inc cur)]
                 [(max best nxt) nxt])
               [best 0]))
           [0 0]
           coll)))

(defn- blank-vid?
  [vid]
  (or (nil? vid) (str/blank? (str vid)) (= "null" (str vid))))

(defn repl-delete-marker-checker
  "Jepsen checker for `:repl-delete-marker-chaos` (`rustfs/backlog#3478`, `#3485`):
    1. Once a DeleteMarker is acknowledged on the source for a key, an unversioned
       read-proxy GET (without VersionId) MUST NOT bypass the source DeleteMarker
       to serve a stale version from the replication target (`#3478`).
    2. Replication status write-back MUST NOT cause sustained HTTP 503 read lock
       wedges (`max-consecutive-read-503`, default 3; `max-read-503-ratio`,
       default 0.15) or orphan locks in `/rustfs/admin/v5/topLocks` (`#3485`).
    3. Final post-heal verification must agree across endpoints with intact
       SHA-256 on live keys and DeleteMarker convergence on deleted keys.
    4. Anti-vacuous guard returns `:unknown` if puts, delete-markers, post-DM
       read-proxy GET probes, or final verification were not observed."
  ([] (repl-delete-marker-checker {}))
  ([{:keys [max-consecutive-read-503 max-read-503-ratio]
     :or {max-consecutive-read-503 3
          max-read-503-ratio 0.15}}]
   (reify checker/Checker
     (check [_ _test history opts]
       (let [max-streak (long (or (:max-consecutive-read-503 opts) max-consecutive-read-503))
             max-ratio (double (or (:max-read-503-ratio opts) max-read-503-ratio))
             by-key (rcheck/mutation-intervals history #{:rdm-put :rdm-delete-marker})
             ok-puts (vec (filter #(and (= :ok (:type %)) (= :rdm-put (:f %))) history))
             ok-dms (vec (filter #(and (= :ok (:type %)) (= :rdm-delete-marker (:f %))) history))
             paired-reads (vec (rcheck/paired-ok-ops history #{:rdm-proxy-get}))
             paired-target-reads (vec (rcheck/paired-ok-ops history #{:rdm-target-get}))
             completed-reads (vec (filter #(and (#{:ok :fail :info} (:type %))
                                                (= :rdm-proxy-get (:f %)))
                                          history))

             ;; Validate mid-run :rdm-target-get reads against known written payloads
             target-read-errors
             (for [op paired-target-reads
                   :let [{:keys [key found? sha256 endpoint]} (:value op)
                         put-intervals (filterv #(= :rdm-put (:f %)) (get by-key key []))
                         written-shas (set (keep rcheck/candidate-sha256 put-intervals))
                         unknown-put? (some #(nil? (rcheck/candidate-sha256 %)) put-intervals)]
                   :when found?
                   :let [err (cond
                               (empty? put-intervals)
                               {:type :target-phantom-object
                                :key key :endpoint endpoint :index (:index op) :sha256 sha256}

                               (and (not unknown-put?) (seq written-shas) sha256
                                    (not (contains? written-shas sha256)))
                               {:type :target-payload-corrupted
                                :key key :endpoint endpoint :index (:index op)
                                :expected written-shas :actual sha256})]
                   :when err]
               err)

             ;; Validate every acknowledged DeleteMarker has :delete-marker? true & non-blank VersionId
             dm-ack-errors
             (for [op ok-dms
                   :let [{:keys [key version-id delete-marker?]} (:value op)]
                   :when (or (false? delete-marker?) (blank-vid? version-id))]
               {:type :invalid-delete-marker-ack
                :key key :version-id version-id :delete-marker? delete-marker? :index (:index op)})

             ;; Track post-DM read probes & detect stale-version resurrection past DeleteMarker (#3478)
             read-analysis
             (reduce
              (fn [{:keys [post-dm-probes errors]} op]
                (let [{:keys [key found? version-id sha256 endpoint]} (:value op)
                      read-start (:start op)
                      read-end (:index op)
                      intervals (get by-key key [])
                      prior-ok (filterv #(and (= :ok (:type %)) (< (:end %) read-start)) intervals)
                      prior-dms (filterv #(= :rdm-delete-marker (:f %)) prior-ok)
                      latest-prior-start (when (seq prior-ok) (apply max (map :start prior-ok)))
                      latest-prior-dm (when (seq prior-dms) (apply max-key :end prior-dms))
                      ;; Visible candidate mutations at [read-start, read-end]
                      visible (filterv (fn [{:keys [start end]}]
                                         (and (<= start read-end)
                                              (or (nil? latest-prior-start) (>= end latest-prior-start))))
                                       intervals)
                      visible-puts (filterv #(= :rdm-put (:f %)) visible)
                      visible-dms (filterv #(= :rdm-delete-marker (:f %)) visible)
                      ;; A read is a true post-DeleteMarker probe when the latest prior ok mutation
                      ;; before read-start is a DeleteMarker (or a DeleteMarker finished before read-start
                      ;; with no later ok put before read-start).
                      post-dm? (boolean
                                (and latest-prior-dm
                                     (not-any? #(and (= :rdm-put (:f %))
                                                     (= :ok (:type %))
                                                     (> (:end %) (:end latest-prior-dm)))
                                               prior-ok)))
                      ;; Versions/SHAs superseded strictly before an acknowledged DeleteMarker
                      pre-dm-puts (when latest-prior-dm
                                    (filterv #(and (= :rdm-put (:f %))
                                                   (< (:end %) (:start latest-prior-dm)))
                                             intervals))
                      visible-put-vids (set (keep #(get-in % [:value :version-id]) visible-puts))
                      visible-put-shas (set (keep rcheck/candidate-sha256 visible-puts))
                      stale-pre-dm-vids (set (keep #(get-in % [:value :version-id]) pre-dm-puts))
                      stale-pre-dm-shas (set (keep rcheck/candidate-sha256 pre-dm-puts))
                      unknown-put-sha? (some #(nil? (rcheck/candidate-sha256 %)) visible-puts)
                      err (cond
                            ;; Case A: DeleteMarker is the sole visible state (no concurrent/newer PUT),
                            ;; yet unversioned proxy GET returned 200 OK -> bypassed source DeleteMarker!
                            (and found? post-dm? (empty? visible-puts))
                            {:type :stale-version-resurrected-past-delete-marker
                             :key key
                             :endpoint endpoint
                             :index read-end
                             :delete-marker-end (:end latest-prior-dm)
                             :observed-version-id version-id
                             :observed-sha256 sha256}

                            ;; Case B: Even with a concurrent PUT, returned version-id or sha256 belongs
                            ;; exclusively to a stale pre-DeleteMarker version -> resurrected from target!
                            (and found? latest-prior-dm
                                 (or (and version-id
                                          (contains? stale-pre-dm-vids version-id)
                                          (not (contains? visible-put-vids version-id)))
                                     (and sha256
                                          (contains? stale-pre-dm-shas sha256)
                                          (not (contains? visible-put-shas sha256)))))
                            {:type :stale-version-resurrected-past-delete-marker
                             :key key
                             :endpoint endpoint
                             :index read-end
                             :delete-marker-end (:end latest-prior-dm)
                             :observed-version-id version-id
                             :observed-sha256 sha256}

                            ;; Case C: Live key lost despite zero visible DeleteMarkers
                            (and (not found?) (seq prior-ok) (empty? visible-dms) (seq visible-puts))
                            {:type :rdm-live-key-lost
                             :key key :endpoint endpoint :index read-end}

                            ;; Case D: Returned payload SHA-256 matches no valid visible PUT
                            (and found? (seq intervals) (not unknown-put-sha?)
                                 (seq visible-put-shas) sha256
                                 (not (contains? visible-put-shas sha256)))
                            {:type :rdm-payload-corrupted
                             :key key :endpoint endpoint :index read-end
                             :expected visible-put-shas :actual sha256})]
                  {:post-dm-probes (if post-dm? (inc post-dm-probes) post-dm-probes)
                   :errors (if err (conj errors err) errors)}))
              {:post-dm-probes 0 :errors []}
              paired-reads)

             ;; Detect sustained HTTP 503 read lock wedges during replication status write-back (#3485)
             total-reads (count completed-reads)
             read-503s (filterv read-503-op? completed-reads)
             read-503-cnt (count read-503s)
             overall-streak (max-consecutive-streak read-503-op? completed-reads)
             per-key-streak (reduce max 0
                                    (map #(max-consecutive-streak read-503-op? %)
                                         (vals (group-by #(get-in % [:value :key]) completed-reads))))
             max-503-streak (max overall-streak per-key-streak)
             ratio-503 (if (pos? total-reads) (/ (double read-503-cnt) (double total-reads)) 0.0)
             wedge-errors
             (cond-> []
               (>= max-503-streak max-streak)
               (conj {:type :sustained-read-503-lock-wedge
                      :max-consecutive-503s max-503-streak
                      :threshold max-streak
                      :total-503s read-503-cnt
                      :total-reads total-reads})

               (and (>= total-reads 5) (> ratio-503 max-ratio))
               (conj {:type :elevated-read-503-rate
                      :read-503-count read-503-cnt
                      :total-reads total-reads
                      :ratio ratio-503
                      :max-allowed-ratio max-ratio}))

             ;; Final verification across source/proxy endpoints & target convergence
             verifies (vec (filter #(and (= :ok (:type %)) (= :rdm-final-verify (:f %))) history))
             unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
             live-verifies (vec (remove #(true? (get-in % [:value :unconfigured?])) verifies))
             final-errors
             (concat
              (for [vop live-verifies
                    :let [{:keys [endpoint source-current target-current in-flight leaked-locks]} (:value vop)]
                    err (concat
                         (when (seq leaked-locks)
                           [{:type :orphan-replication-lock
                             :endpoint endpoint :count (count leaked-locks)
                             :locks (vec (take 8 leaked-locks))}])
                         (when (and (number? in-flight) (pos? in-flight))
                           [{:type :replication-in-flight-wedged
                             :endpoint endpoint :in-flight in-flight}])
                         (when-not (map? target-current)
                           [{:type :missing-target-verification
                             :endpoint endpoint}])
                         (for [[k intervals] by-key
                               :let [{:keys [acked candidates]} (rcheck/terminal-candidates intervals)
                                     put-cands (filterv #(= :rdm-put (:f %)) candidates)
                                     dm-cands (filterv #(= :rdm-delete-marker (:f %)) candidates)
                                     valid-shas (set (keep rcheck/candidate-sha256 put-cands))
                                     can-be-absent? (or (empty? acked) (seq dm-cands))
                                     can-be-present? (seq put-cands)
                                     src-obs (get source-current k)
                                     tgt-obs (when (map? target-current) (get target-current k))]
                               :when (seq acked)
                               e (cond-> []
                                   (and src-obs (:found? src-obs) (not can-be-present?))
                                   (conj {:type :final-delete-marker-bypassed
                                          :endpoint endpoint :key k
                                          :observed-version-id (:version-id src-obs)
                                          :observed-sha256 (:sha256 src-obs)})

                                   (and src-obs (not (:found? src-obs)) (not can-be-absent?))
                                   (conj {:type :rdm-live-key-lost :endpoint endpoint :key k})

                                   (and src-obs (:found? src-obs) (seq valid-shas) (:sha256 src-obs)
                                        (not (contains? valid-shas (:sha256 src-obs))))
                                   (conj {:type :rdm-payload-corrupted
                                          :endpoint endpoint :key k
                                          :expected valid-shas :actual (:sha256 src-obs)})

                                   ;; Target-bucket live-key durability & payload integrity
                                   (and (map? target-current) (not can-be-absent?)
                                        (or (nil? tgt-obs) (not (:found? tgt-obs)) (:delete-marker? tgt-obs)))
                                   (conj {:type :target-live-key-missing
                                          :endpoint endpoint :key k
                                          :target-observed tgt-obs})

                                   (and (map? target-current) (not can-be-absent?)
                                        (:found? tgt-obs) (seq valid-shas) (:sha256 tgt-obs)
                                        (not (contains? valid-shas (:sha256 tgt-obs))))
                                   (conj {:type :target-payload-corrupted
                                          :endpoint endpoint :key k
                                          :expected valid-shas :actual (:sha256 tgt-obs)})

                                   ;; Source-vs-target final convergence
                                   (and (map? target-current) src-obs (:found? src-obs)
                                        (or (nil? tgt-obs) (not (:found? tgt-obs)) (:delete-marker? tgt-obs)))
                                   (conj {:type :source-target-convergence-mismatch
                                          :endpoint endpoint :key k
                                          :reason :missing-on-target
                                          :source-sha256 (:sha256 src-obs)
                                          :target-observed tgt-obs})

                                   (and (map? target-current) src-obs (:found? src-obs)
                                        tgt-obs (:found? tgt-obs)
                                        (not= (:sha256 src-obs) (:sha256 tgt-obs)))
                                   (conj {:type :source-target-convergence-mismatch
                                          :endpoint endpoint :key k
                                          :reason :sha256-divergence
                                          :source-sha256 (:sha256 src-obs)
                                          :target-sha256 (:sha256 tgt-obs)})

                                   (and tgt-obs (:found? tgt-obs) (not (:delete-marker? tgt-obs)) (not can-be-present?))
                                   (conj {:type :target-delete-marker-not-converged
                                          :endpoint endpoint :key k
                                          :target-sha256 (:sha256 tgt-obs)}))]
                           e))]
                err)
              (when (> (count live-verifies) 1)
                (let [src-obs (mapv #(get-in % [:value :source-current]) live-verifies)
                      tgt-obs (mapv #(get-in % [:value :target-current]) live-verifies)]
                  (concat
                   (when-not (apply = src-obs)
                     [{:type :cross-node-rdm-divergence
                       :endpoints (mapv #(get-in % [:value :endpoint]) live-verifies)}])
                   (when-not (apply = tgt-obs)
                     [{:type :cross-node-rdm-target-divergence
                       :endpoints (mapv #(get-in % [:value :endpoint]) live-verifies)}])))))

             errors (vec (concat dm-ack-errors target-read-errors (:errors read-analysis) wedge-errors final-errors))]
         {:valid? (cond
                    (seq errors) false
                    (or unconfigured?
                        (empty? ok-puts)
                        (empty? ok-dms)
                        (zero? (:post-dm-probes read-analysis))
                        (empty? live-verifies)) :unknown
                    :else true)
          :ok-puts (count ok-puts)
          :ok-delete-markers (count ok-dms)
          :post-delete-marker-read-probes (:post-dm-probes read-analysis)
          :target-reads (count paired-target-reads)
          :total-proxy-reads total-reads
          :read-503-count read-503-cnt
          :max-consecutive-read-503s max-503-streak
          :verified-endpoints (count live-verifies)
          :errors errors})))))

(defn repl-delete-marker-chaos-workload
  "Construct the `:repl-delete-marker-chaos` Jepsen workload (`#3478`, `#3485`)."
  [opts]
  (let [key-count (max 2 (long (:key-count opts 4)))
        keys (mapv #(str "rdm/k-" %) (range key-count))
        seq-n (atom 0)
        state (atom {:keys (set keys) :known-versions {} :expired-retention? (:expired-retention? opts)})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)
                        k (nth keys (mod i key-count))]
                    {:type :invoke :f :rdm-put
                     :value {:key k :generation i :body (str "rdm-payload-" k "-g" i)}}))
        dm-gen (fn [_ _]
                 {:type :invoke :f :rdm-delete-marker
                  :value {:key (rand-nth keys)}})
        proxy-get-gen (fn [_ _]
                        {:type :invoke :f :rdm-proxy-get
                         :value {:key (rand-nth keys)}})
        target-get-gen (fn [_ _]
                         {:type :invoke :f :rdm-target-get
                          :value {:key (rand-nth keys)}})
        ;; Warmup: seed key 0, delete it with a DeleteMarker, then immediately probe proxy GET
        warmup (gen/phases
                (gen/once {:type :invoke :f :rdm-put
                           :value {:key "rdm/k-0" :generation 0 :body "rdm-warmup-0"}})
                (gen/once {:type :invoke :f :rdm-delete-marker
                           :value {:key "rdm/k-0"}})
                (gen/once {:type :invoke :f :rdm-proxy-get
                           :value {:key "rdm/k-0"}}))]
    {:client (ReplDeleteMarkerClient. nil nil nil nil (:bucket opts) state)
     :warmup-generator warmup
     :generator (gen/mix [put-gen put-gen dm-gen dm-gen proxy-get-gen proxy-get-gen proxy-get-gen target-get-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :rdm-final-verify}))
     :checker (repl-delete-marker-checker)}))


(defn expired-retention-checker []
  (reify checker/Checker
    (check [_ _ history _]
      (let [observations (into {} (for [{:keys [f type value]} history
                                         :when (and (= f :rdm-observe-expired-retention) (= type :ok))]
                                     [(:phase value) value]))
            before (:before observations)
            after (:after observations)
            recovery (some (fn [{:keys [f type value]}]
                             (when (and (= f :rdm-verify-retention-recovery) (= type :ok))
                               value))
                           history)
            {:keys [retain-until-ms source-observed-ms target-observed-ms]} (:expiry before)]
        {:valid? (cond
                   (or (nil? before) (nil? after)) :unknown
                   (not (and (every? number? [retain-until-ms source-observed-ms target-observed-ms])
                             (<= retain-until-ms source-observed-ms)
                             (<= retain-until-ms target-observed-ms)
                             (= "FAILED" (:status before) (:status after))
                             (= 1 (:rejections before) (:rejections after)))) false
                   (nil? recovery) :unknown
                   :else (and (= "COMPLETED" (:status recovery))
                              (= (s3/sha256-hex recovery-payload) (:replica-sha recovery))))
         :observations observations
         :recovery recovery}))))

(defn expired-retention-chaos-workload [opts]
  (let [{:keys [warmup-generator final-generator checker] :as workload}
        (repl-delete-marker-chaos-workload (assoc opts :expired-retention? true))
        observe (fn [phase]
                  (gen/once {:type :invoke :f :rdm-observe-expired-retention :value {:phase phase}}))]
    (assoc workload
           :db-env {:RUSTFS_SCANNER_CYCLE "1" :RUSTFS_SCANNER_START_DELAY_SECS "1"}
           :warmup-generator (gen/phases (observe :before) warmup-generator)
           :final-generator (gen/phases final-generator
                                        (gen/sleep 8)
                                        (observe :after)
                                        (gen/once {:type :invoke :f :rdm-verify-retention-recovery}))
           :checker (jepsen.checker/compose {:replication checker :expired-retention (expired-retention-checker)}))))
