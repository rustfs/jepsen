(ns rustfs.jepsen.temporal-checker
  "Non-quiescent sliding-window temporal checker for live RustFS Jepsen histories.

  Verifies safety and liveness invariants continuously over sliding windows WITHOUT
  waiting for cluster quiescence, fault recovery, or end-of-run final barriers:

    1. Monotonic non-regressing counters across live telemetry/status samples:
       - `healed_items` must never decrease within a node/cluster scope.
       - Append-only `observed_usage` (scalar or per-bucket) must never regress
         or drop previously tracked buckets while append-only mode holds.

    2. Multi-pool degraded-read anti-resurrection invariant:
       - Once `V2` (an overwrite/new version) or a `DeleteMarker` is acknowledged
         for a key, any subsequent unversioned read (including during an active
         Pool-1 fault) returning HTTP `200 OK` with a superseded version `V1` is
         immediately flagged as a linearizability violation.
       - Returning HTTP `503 ServiceUnavailable` / `SlowDown` during a pool fault
         is explicitly accepted as a valid fail-closed CP response.

  Every violation is attributed to both its causal history index and every
  sliding window covering it, while preserving high-water marks across window
  boundaries so regressions or stale reads straddling a window edge are never
  missed."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]))

;; ---------------------------------------------------------------------------
;; Default Operation Classifiers & Helpers
;; ---------------------------------------------------------------------------

(def default-put-ops
  #{:put :put-version :write :overwrite :multipool-put :xpool-put :rdm-put})

(def default-delete-ops
  #{:delete :delete-marker :multipool-delete-marker :xpool-delete-marker :rdm-delete-marker})

(def default-read-ops
  #{:get :read :get-object :get-current :multipool-get :multipool-read :xpool-get :rdm-proxy-get})

(def default-counter-ops
  #{:telemetry-sample
    :temporal-sample
    :background-heal-status
    :usage-sample
    :scanner-status
    :scanner-usage-poll
    :counter-sample})

(def default-fault-start-ops
  #{:pool-fault :pool-fault-start :degrade-pool :kill-pool :partition-pool
    :kill :partition :pause :fail-drive})

(def default-fault-stop-ops
  #{:pool-fault-end :pool-heal :restore-pool :heal-pool
    :start :heal :resume :restore-drive})

(defn- normalize-history
  "Ensure every operation in `history` carries a monotonic `:index`."
  [history]
  (let [ops (vec history)]
    (if (and (every? #(integer? (:index %)) ops)
             (every? true? (map #(< (:index %1) (:index %2)) ops (next ops))))
      ops
      (vec (map-indexed #(assoc %2 :index %1) ops)))))

(defn- blank-id?
  [v]
  (or (nil? v)
      (and (string? v) (str/blank? v))
      (= "null" v)))

(defn- finite-number?
  [v]
  (and (number? v)
       (not (Double/isNaN (double v)))
       (not (Double/isInfinite (double v)))))

(defn- lookup-any
  "Return the first non-nil value found in `m` for any key or path in `paths`."
  [m paths]
  (when (map? m)
    (some (fn [p]
            (let [v (if (vector? p) (get-in m p) (get m p))]
              (when (some? v) v)))
          paths)))

(defn- op-key
  [op]
  (or (:register-key op)
      (:key op)
      (when (map? (:value op))
        (or (:key (:value op))
            (:dst-key (:value op))
            (get (:value op) "key")))))

(defn- op-bucket [op]
  (or (:bucket op) (lookup-any (:value op) [:bucket "bucket" :dst-bucket])))

(defn- op-pool [op]
  (or (:pool op) (lookup-any (:value op) [:pool "pool"])))

(defn- op-node-scope
  [op]
  (let [v (:value op)]
    (or (:node op)
        (:coordinator op)
        (:endpoint op)
        (when (map? v)
          (or (:node v) (:endpoint v) (get v "node") (get v "endpoint")))
        :cluster)))

(defn- op-http-status
  [op]
  (let [v (:value op)
        err (:error op)]
    (or (:status op)
        (when (map? v)
          (or (:status v) (:http-status v) (get v "status")))
        (when (map? err)
          (or (:status err) (:http-status err)))
        (when (and (sequential? err) (number? (second err)))
          (second err)))))

(defn- op-error-code
  [op]
  (let [v (:value op)
        err (:error op)]
    (or (when (map? v) (or (:code v) (get v "code")))
        (when (map? err) (or (:code err) (get err "code")))
        (when (and (sequential? err) (string? (nth err 2 nil)))
          (nth err 2 nil)))))

(defn http-503-op?
  "True when a completed operation represents an HTTP 503 ServiceUnavailable /
  SlowDown fail-closed response."
  [op]
  (let [status (op-http-status op)
        code (op-error-code op)
        v (:value op)]
    (boolean
     (if (some? status)
       (= 503 status)
       (or (and (map? v) (true? (:http-503? v)))
           (contains? #{"ServiceUnavailable" "SlowDown" "SlowDownRead" "SlowDownWrite"} code))))))

;; ---------------------------------------------------------------------------
;; Pool-Fault Interval Tracking (Live, Non-Quiescent)
;; ---------------------------------------------------------------------------

(defn- normalize-pool-set
  [raw]
  (cond
    (nil? raw) nil
    (set? raw) (when (seq raw) raw)
    (sequential? raw) (when (seq raw) (set raw))
    :else #{raw}))

(defn- extract-explicit-fault-pools
  "Extract pools explicitly annotated as faulty/degraded on an operation.
  Non-nemesis client ops only contribute explicit fault annotations so healthy
  target-pool placement metadata (`:pool` / `:pools`) is never misattributed
  as an active pool fault."
  [op]
  (let [v (:value op)
        candidates (concat [(:faulty-pools op)
                            (:degraded-pools op)]
                           (when (map? v)
                             [(:faulty-pools v)
                              (:degraded-pools v)
                              (get v "faulty-pools")
                              (get v "faulty_pools")
                              (get v "degraded-pools")
                              (get v "degraded_pools")]))]
    (some normalize-pool-set candidates)))

(defn- extract-nemesis-fault-pools
  "Extract target pools from `:nemesis` fault start/stop operations, accepting
  both explicit fault annotations and nemesis `:pool` / `:pools` targets."
  [op]
  (or (extract-explicit-fault-pools op)
      (let [v (:value op)
            candidates (concat [(:pools op)
                                (:pool op)]
                               (when (map? v)
                                 [(:pools v)
                                  (:pool v)
                                  (get v "pools")
                                  (get v "pool")]))]
        (some normalize-pool-set candidates))))

(defn- confirmed-injection?
  "Jepsen nemesis commands and results can both be :info. A target on
  the command is not an acknowledgement. Require an explicit success
  on the result itself, including its affected pool."
  [op]
  (let [fields [op (:value op)]
        status (op-http-status op)]
    (and (or (= :ok (:type op))
             (and (= :info (:type op))
                  (some #(or (true? (:success? %)) (true? (:injected? %))) fields)))
         (or (nil? status) (and (number? status) (<= 200 status 299)))
         (not-any? #(or (:error %) (:failed? %) (:skipped? %)
                        (false? (:success? %)) (false? (:injected? %)))
                   fields))))

(defn- pool-fault-active-at-op
  "Record the index at which each confirmed pool fault began. A recovery and
  second fault on the same pool must not look like one uninterrupted fault.
  Client annotations are diagnostic, not proof of a successful injection."
  [ops {:keys [fault-start-ops fault-stop-ops]
        :or {fault-start-ops default-fault-start-ops
             fault-stop-ops default-fault-stop-ops}}]
  (first
   (reduce
    (fn [[by-idx active] {:keys [index f process] :as op}]
      (let [nemesis? (= :nemesis process)
            targets (when nemesis? (extract-nemesis-fault-pools op))
            active' (cond
                      (and nemesis? (contains? fault-start-ops f)
                           (confirmed-injection? op))
                      (into active (map (fn [pool] [pool index])) targets)

                      (and nemesis? (contains? fault-stop-ops f))
                      (if targets (apply dissoc active targets) {})

                      :else active)
            annotated (when-not nemesis? (extract-explicit-fault-pools op))]
        [(assoc by-idx index {:active active'
                              :pools (into (set (keys active')) annotated)})
         active']))
    [{} {}]
    ops)))

;; ---------------------------------------------------------------------------
;; Sliding-Window Partitioning (Time-Based or Index-Based, Non-Quiescent)
;; ---------------------------------------------------------------------------

(defn build-sliding-windows
  "Partition `history` into overlapping sliding windows WITHOUT requiring
  quiescence. Uses nanosecond `:time` stamps when ops have advancing timestamps
  and `:window-ops` is not explicitly set; otherwise uses index-based windows."
  [history {:keys [window-ms slide-ms window-ops slide-ops]
            :or {window-ms 10000
                 slide-ms 5000}}]
  (let [ops (normalize-history history)
        n (count ops)]
    (if (zero? n)
      []
      (let [times (keep :time ops)
            use-time? (and (nil? window-ops)
                           (= n (count times))
                           (> (long (apply max times)) (long (apply min times))))]
        (if use-time?
          (let [win-ns (long (* (max 1 window-ms) 1e6))
                step-ns (min win-ns (long (* (max 1 slide-ms) 1e6)))
                t-min (long (apply min times))
                t-max (long (apply max times))]
            (loop [wid 0
                   w-start t-min
                   acc []]
              (let [w-end (+ w-start win-ns)
                    w-ops (filterv (fn [op]
                                     (let [t (long (:time op))]
                                       (and (>= t w-start) (<= t w-end))))
                                   ops)
                    idxs (mapv :index w-ops)
                    acc' (conj acc {:window-id wid
                                    :mode :time
                                    :start-time w-start
                                    :end-time w-end
                                    :start-index (first idxs)
                                    :end-index (peek idxs)
                                    :ops w-ops})]
                (if (>= w-end t-max)
                  acc'
                  (recur (inc wid) (+ w-start step-ns) acc')))))
          (let [w-size (max 1 (long (or window-ops (min n 16))))
                w-step (min w-size (max 1 (long (or slide-ops (quot w-size 2)))))]
            (loop [wid 0
                   pos 0
                   acc []]
              (let [end-pos (min n (+ pos w-size))
                    w-ops (subvec ops pos end-pos)
                    idxs (mapv :index w-ops)
                    acc' (conj acc {:window-id wid
                                    :mode :ops
                                    :start-time (:time (first w-ops))
                                    :end-time (:time (peek w-ops))
                                    :start-index (first idxs)
                                    :end-index (peek idxs)
                                    :ops w-ops})]
                (if (>= end-pos n)
                  acc'
                  (recur (inc wid) (+ pos w-step) acc'))))))))))

;; ---------------------------------------------------------------------------
;; Invariant A: Monotonic Non-Regressing Counters (healed_items, observed_usage)
;; ---------------------------------------------------------------------------

(def ^:private healed-items-paths
  [:healed-items
   :healed_items
   "healed_items"
   "healedItems"
   [:background-heal :healed-items]
   [:background-heal :healed_items]
   [:bg-heal :healed-items]
   [:bg-heal :healed_items]
   [:heal :healed-items]
   [:heal :healed_items]])

(def ^:private observed-usage-paths
  [:observed-usage
   :observed_usage
   "observed_usage"
   "observedUsage"
   [:usage :observed-usage]
   [:usage :observed_usage]
   [:data-usage :observed-usage]
   [:data-usage :observed_usage]])

(defn- extract-usage-entries
  "Normalize `observed_usage` into a vector of `[subscope numeric-value]` pairs.
  Supports scalar numbers (bytes/objects) or per-bucket maps `{bucket -> number}`
  or `{bucket -> {:bytes n :objects m}}`."
  [raw]
  (cond
    (finite-number? raw)
    [[:total raw]]

    (map? raw)
    (vec
     (mapcat
      (fn [[bucket v]]
        (cond
          (finite-number? v)
          [[[:bucket bucket] v]]

          (map? v)
          (keep (fn [[field paths]]
                  (when-let [fv (lookup-any v paths)]
                    (when (finite-number? fv)
                      [[:bucket bucket field] fv])))
                [[:bytes [:bytes :size :total-bytes :total_bytes "bytes" "size"]]
                 [:objects [:objects :objects-count :objects_count "objects" "objects_count"]]])

          :else nil))
      (sort-by (comp str key) raw)))

    :else []))

(defn- scanner-surface
  "A failed triad may still contain a successful response on this route.
  Older successful histories did not always record HTTP statuses."
  [op surface status invalid? measured observed]
  (let [state (lookup-any measured ["usage_value_state" :usage_value_state :usage-value-state])
        certified? (contains? #{"certified" :certified} state)
        measured? (or certified? (contains? #{"carried" :carried} state))
        bucket (get-in op [:value :bucket])]
    (when (and bucket (not invalid?)
               (or (and (number? status) (<= 200 status 299))
                   (and (nil? status) (= :ok (:type op)) (not (:error op)))))
      ;; A completed observation may be newer than a coexisting measurement.
      ;; Compare the estimate to its successor (including eventual promotion
      ;; to a certificate) and track the measured baseline independently.
      ;; An older carried row cannot stand in for a new observation.
      (for [[kind row] [[surface (or observed (when certified? measured))]
                        [[surface :measured] (when measured? measured)]]
            :when (map? row)
            [subscope n] (extract-usage-entries {bucket row})]
        [[kind subscope] n]))))

(defn- scanner-usage [op]
  (let [{:keys [bucket account-bucket data-usage bucket-usage
                account-info-status data-usage-status]} (:value op)
        invalid (get-in op [:error 1])
        name (lookup-any account-bucket ["name" :name])]
    (concat
     (when (or (nil? name) (= name bucket))
       (scanner-surface op :account-info account-info-status (:account-info-invalid? invalid)
                        account-bucket
                        (lookup-any account-bucket ["observed_usage" :observed_usage :observed-usage])))
     (scanner-surface op :data-usage data-usage-status (:data-usage-invalid? invalid)
                      (or bucket-usage (get-in data-usage [:buckets-usage bucket]))
                      (get-in data-usage [:observed-buckets bucket])))))

(defn- counter-observations
  [{:keys [value type f index time] :as op}
   {:keys [append-only-usage? scanner-append-only? counter-ops]}]
  (when (and (map? value) (or (nil? counter-ops) (contains? counter-ops f)))
    (let [success? (and (#{:ok :info} type) (not (:error op)))
          scanner? (and (= :scanner-usage-poll f) (#{:ok :fail} type)
                        (not (false? append-only-usage?))
                        (or scanner-append-only? append-only-usage?))
          node (op-node-scope op)
          healed (when success? (lookup-any value healed-items-paths))
          usage (when (and success? (not (false? append-only-usage?)))
                  (lookup-any value observed-usage-paths))
          entries (if scanner? (scanner-usage op) (extract-usage-entries usage))
          sample {:kind :value :node node :index index :time time}]
      (cond-> []
        (finite-number? healed)
        (conj (assoc sample :counter :healed_items :scope [node :healed_items]
                     :epoch (or (:epoch op) (:epoch value))
                     :restarted? (or (:process-restarted? op) (:process-restarted? value))
                     :value healed))

        (map? usage)
        (conj (assoc sample :kind :bucket-set :buckets (set (keys usage))))

        (seq entries)
        (into (map (fn [[subscope n]]
                     (assoc sample :counter :observed_usage
                            :scope [node :observed_usage subscope]
                            :subscope subscope :value n)))
              entries)))))

(defn- record-counter [acc before start obs]
  (let [{:keys [kind node index time buckets counter scope value epoch restarted?]} obs]
    (if (= :bucket-set kind)
      (let [missing (seq (remove buckets (get-in before [:seen-buckets node])))]
        (cond-> (update-in acc [:seen-buckets node] (fnil into #{}) buckets)
          missing (update :errors conj {:type :observed-usage-bucket-dropped
                                        :invariant :monotonic-counters
                                        :counter :observed_usage :node node
                                        :dropped-buckets (vec (sort-by str missing))
                                        :index index :time time})))
      (let [prev (get-in before [:hwm scope])
            current (get-in acc [:hwm scope])
            reset? (and (:allow-restart-reset? acc) (= counter :healed_items)
                        (or restarted?
                            (and (number? epoch) (number? (:epoch prev))
                                 (> epoch (:epoch prev)))))
            comparable? (and prev (not reset?))
            replace? (and (<= (:reset-index current -1) start)
                          (or (not current) reset? (> value (:value current))))]
        (cond-> (update acc :samples-checked inc)
          comparable? (update :compared-at conj index)
          comparable? (update :compared-scopes conj scope)
          (and comparable? (< value (:value prev)))
          (update :errors conj
                  (assoc (select-keys obs [:counter :node :scope :subscope :index :time])
                         :type (if (= counter :observed_usage)
                                 :observed-usage-regression
                                 :monotonic-counter-regression)
                         :invariant :monotonic-counters
                         :previous (:value prev) :current value
                         :delta (-' value (:value prev))
                         :previous-index (:index prev)))
          replace? (assoc-in [:hwm scope]
                             {:value value :index index :epoch epoch
                              :reset-index (if reset? index (:reset-index current -1))}))))))

(defn check-monotonic-counters
  "Compare each sample only with a high-water mark established before its
  invocation. Concurrent responses may complete in either order. Update the
  shared maximum on completion so a delayed response cannot erase a newer
  observation. Completion-only telemetry is treated as a point sample."
  ([history] (check-monotonic-counters history {}))
  ([history opts]
   (let [{:keys [hwm errors samples-checked compared-at compared-scopes]}
         (reduce
          (fn [acc {:keys [f process type index] :as op}]
            (let [id [process f]]
              (if (= :invoke type)
                (assoc-in acc [:open id]
                          (assoc (select-keys acc [:hwm :seen-buckets]) :start index
                                 :node (op-node-scope op)))
                (let [before (get-in acc [:open id] acc)
                      op' (if (and (:start before) (= :cluster (op-node-scope op)))
                            (assoc op :node (:node before))
                            op)]
                  (reduce #(record-counter %1 before (:start before index) %2)
                          (update acc :open dissoc id)
                          (counter-observations op' opts))))))
          {:hwm {} :seen-buckets {} :open {} :errors [] :samples-checked 0
           :compared-at #{} :compared-scopes #{} :allow-restart-reset? (:allow-restart-reset? opts)}
          (normalize-history history))]
     {:valid? (cond (seq errors) false (seq compared-at) true :else :unknown)
      :samples-checked samples-checked
      :compared-at compared-at
      :compared-scopes compared-scopes
      :scopes (count hwm)
      :errors errors})))

;; ---------------------------------------------------------------------------
;; Invariant B: Multi-Pool Degraded-Read Anti-Resurrection Invariant
;; ---------------------------------------------------------------------------

(defn- extract-version-token
  "Extract the observed or written version identity (version-id, sha256, or value)."
  [op]
  (let [v (:value op)]
    (if (map? v)
      (let [vid (or (:version-id v) (:version v) (get v "version_id") (get v "versionId"))
            sha (or (:sha256 v) (get v "sha256"))
            val (when (contains? v :value) (:value v))]
        {:version-id (when-not (blank-id? vid) vid)
         :sha256 (when-not (blank-id? sha) sha)
         :payload-value val})
      {:version-id nil
       :sha256 nil
       :payload-value v})))

(defn- read-returned-200-object?
  [op]
  (let [v (:value op)
        status (op-http-status op)]
    (and (= :ok (:type op))
         (not (http-503-op? op))
         (or (nil? status) (= 200 status))
         (if (map? v)
           (and (not (false? (:found? v)))
                (not (true? (:delete-marker? v)))
                (let [{:keys [version-id sha256 payload-value]} (extract-version-token op)]
                  (or (some? version-id) (some? sha256) (some? payload-value))))
           (some? v)))))

(defn- explicit-versioned-read?
  "True when a read explicitly requested a pinned historical VersionId
  (`:requested-version-id`), rather than reading the current object head."
  [op]
  (let [v (:value op)]
    (boolean
     (or (not (blank-id? (:requested-version-id op)))
         (and (map? v) (not (blank-id? (:requested-version-id v))))))))

(defn- paired-ops
  "Pair by process and operation. Carry request identity separately from the
  response, so an expected digest on a GET can never become an observed one."
  [ops functions]
  (let [[open completed]
        (reduce
         (fn [[open completed :as acc] {:keys [process f type] :as op}]
           (if (contains? functions f)
             (let [id [process f]]
               (case type
                 :invoke [(assoc open id op) completed]
                 (:ok :fail :info)
                 [(dissoc open id) (conj completed [(get open id) op])]
                 acc))
             acc))
         [{} []] ops)]
    (concat completed (map #(vector % nil) (vals open)))))

(defn- conflicting-object? [inv op]
  (some (fn [field]
          (let [request (field inv) reply (field op)]
            (and (some? request) (some? reply) (not= request reply))))
        [op-bucket op-key]))

(defn- mutation-pairs
  "A conflicting reply cannot acknowledge either identity. Keep both as
  indeterminate possibilities, without trusting the returned version. Simply
  dropping this write can turn a later read of its value into a false alarm."
  [[inv op :as pair]]
  (if (conflicting-object? inv op)
    (for [endpoint [inv op]]
      [{:index (:index inv) :f (:f inv)
        :bucket (or (op-bucket endpoint) (op-bucket inv) (op-bucket op))
        :key (or (op-key endpoint) (op-key inv) (op-key op))} nil])
    [pair]))

(defn- build-key-mutations
  "Include pending/indeterminate writes as possible concurrent values, never
  as acknowledged replacements. Histories without buckets retain a single
  implicit namespace separate from every named bucket."
  [ops put-ops delete-ops]
  (group-by
   (juxt :bucket :key)
   (for [[inv op] (mapcat mutation-pairs (paired-ops ops (into put-ops delete-ops)))
         :let [k (or (op-key op) (op-key inv))
               f (:f op (:f inv))
               status (op-http-status op)]
         :when (and (some? k) (not= :fail (:type op))
                    (or (not= :ok (:type op)) (nil? status)
                        (and (number? status) (<= 200 status 299))))]
     (merge {:key k
             :bucket (or (op-bucket op) (op-bucket inv))
             :pool (or (op-pool op) (op-pool inv))
             :f f :kind (if (contains? delete-ops f) :delete-marker :put)
             :type (:type op :info)
             :start (:index inv (:index op))
             :end (if (= :ok (:type op)) (:index op) Long/MAX_VALUE)}
            (merge-with #(if (some? %2) %2 %1)
                        (extract-version-token inv) (extract-version-token op))))))

(defn- pair-completed-reads
  [ops read-ops]
  (for [[inv op] (paired-ops ops read-ops)
        :when (and op (not (conflicting-object? inv op))
                   (not (explicit-versioned-read? inv))
                   (not (explicit-versioned-read? op))
                   (blank-id? (lookup-any (:value inv) [:version-id "versionId"])))]
    (assoc op :start (:index inv (:index op)) :paired? (some? inv)
           :bucket (or (op-bucket op) (op-bucket inv))
           :key (or (op-key op) (op-key inv)))))

(defn- token-match
  "Require all common identifiers to agree. Return nil if none are comparable."
  [observed interval]
  (let [common (filter #(and (some? (get observed %)) (some? (get interval %)))
                       [:version-id :sha256 :payload-value])]
    (when (seq common)
      (every? #(= (get observed %) (get interval %)) common))))

(defn- target-fault-read?
  "A strict probe requires a superseded, acknowledged PUT, then an
  acknowledged replacement/delete in the target pool and a paired GET
  wholly inside one confirmed injection. Merely touching a pool is not
  evidence that this read exercised its failure."
  [op prior latest faults target-pool]
  (let [pool (:pool latest)
        fault-start (get-in faults [(:start op) :active pool])]
    (and (:paired? op) (some? pool)
         (or (nil? target-pool) (= target-pool pool))
         (some? fault-start)
         (= fault-start (get-in faults [(:index op) :active pool]))
         (some #(and (= :put (:kind %)) (< (:end %) (:start latest))
                     (or (= :delete-marker (:kind latest))
                         (false? (token-match % latest))))
               prior))))

(defn- check-read
  [acc {:keys [bucket key start index] :as op} mutations faults opts]
  (let [intervals (get mutations [bucket key])
        prior (filterv #(and (= :ok (:type %)) (< (:end %) start)) intervals)
        latest (when (seq prior) (apply max-key :end prior))
        ;; A write ending before another acknowledged mutation even began
        ;; cannot linearize last. Overlapping writes can complete either way.
        fence (when (seq prior) (apply max (map :start prior)))
        visible (filterv #(and (= :put (:kind %)) (<= (:start %) index)
                               (or (nil? fence) (>= (:end %) fence))) intervals)
        observed (extract-version-token op)
        matches (map #(token-match observed %) visible)
        deleted? (and (= :delete-marker (:kind latest)) (empty? visible))
        object? (or (read-returned-200-object? op)
                    (and deleted? (= :ok (:type op)) (= 200 (op-http-status op))
                         (true? (get-in op [:value :found?]))))
        unavailable? (and (#{:ok :fail} (:type op)) (http-503-op? op))
        missing? (and (#{:ok :fail} (:type op)) (= 404 (op-http-status op)))
        ;; An unacknowledged concurrent PUT with no response token cannot
        ;; create a *known* superseded VersionId again.
        superseded-id? (and object? fence (:version-id observed)
                            (not-any? true? matches)
                            (some #(and (= :put (:kind %))
                                        (< (:end %) fence)
                                        (= (:version-id observed) (:version-id %)))
                                  prior))
        stale? (and object? latest
                    (or deleted? superseded-id?
                        (and (seq visible) (every? false? matches))))
        meaningful? (and latest
                         (or (and object? (some true? matches))
                             unavailable? (and deleted? missing?)))
        covered? (and meaningful?
                      (or (not (:require-multipool-evidence? opts))
                          (and (or (not object?) (and (= :put (:kind latest))
                                                      (token-match observed latest)))
                               (target-fault-read? op prior latest faults (:target-pool opts)))))
        faulty-pools (into (get-in faults [start :pools]) (get-in faults [index :pools]))
        fault? (boolean (seq faulty-pools))]
    (cond-> acc
      (or meaningful? stale?) (update :checked-at conj index)
      (and (or meaningful? stale?) fault?) (update :degraded-fault-reads inc)
      (and meaningful? unavailable?) (update :unavailable-at conj index)
      (and (or meaningful? stale?) object?) (update :ok-200-reads inc)
      covered? (update :covered-at conj index)
      stale?
      (update :errors conj
              {:type (if (= :delete-marker (:kind latest))
                       :multipool-resurrection-past-delete-marker
                       :multipool-stale-version-resurrection)
               :invariant :multipool-degraded-read-anti-resurrection
               :bucket bucket :key key :node (op-node-scope op)
               :during-pool-fault? fault? :faulty-pools faulty-pools
               :observed observed
               :superseded-by (select-keys latest [:kind :f :version-id :sha256
                                                  :payload-value :start :end :pool])
               :read-start start :read-end index :index index :time (:time op)}))))

(defn- check-reads
  [ops faults {:keys [put-ops delete-ops read-ops]
               :or {put-ops default-put-ops delete-ops default-delete-ops
                    read-ops default-read-ops} :as opts}]
  (let [mutations (build-key-mutations ops put-ops delete-ops)
        result (reduce #(check-read %1 %2 mutations faults opts)
                       {:checked-at #{} :degraded-fault-reads 0 :unavailable-at #{}
                        :ok-200-reads 0 :covered-at #{} :errors []}
                       (pair-completed-reads ops read-ops))]
    (assoc result
           :reads-checked (count (:checked-at result))
           :valid-503-reads (count (:unavailable-at result))
           :evidence-reads (count (:covered-at result))
           :valid? (cond (seq (:errors result)) false
                         (seq (:covered-at result)) true
                         :else :unknown))))

(defn check-multipool-degraded-reads
  "Check current (unversioned) reads against acknowledged mutations of
  the same [bucket key]. Always report stale data, even outside a fault.
  In strict mode only count evidence during a confirmed target-pool fault."
  ([history] (check-multipool-degraded-reads history {}))
  ([history opts]
   (let [ops (normalize-history history)]
     (check-reads ops (pool-fault-active-at-op ops opts) opts))))

;; ---------------------------------------------------------------------------
;; Sliding-Window Aggregation & Jepsen Checker
;; ---------------------------------------------------------------------------

(defn- verdict
  [errors comparable? covered? opts]
  (cond
    (seq errors) [false (:type (first errors))]
    (and (:require-multipool-evidence? opts) (not covered?))
    [:unknown :missing-multipool-read-evidence]
    (and (:require-monotonic-evidence? opts) (not comparable?))
    [:unknown :missing-monotonic-counter-evidence]
    (or comparable? covered?) [true :temporal-invariants-held]
    :else [:unknown :insufficient-temporal-evidence]))

(defn- missing-live-scanner-scopes
  "Recovery polls can reveal a regression, but cannot establish that a
  coordinator served comparable samples while writes were still arriving."
  [ops {:keys [scanner-nodes bucket] :as opts}]
  (when (seq scanner-nodes)
    (let [acks (filter #(and (= :scanner-put (:f %)) (= :ok (:type %))) ops)
          first-ack (:index (first acks))
          last-ack (:index (last acks))
          live (when (seq acks)
                 (filter #(and (= :scanner-usage-poll (:f %))
                               (< first-ack (:index %) last-ack)) ops))
          ;; Exclude a reply whose invocation predates the first acknowledged PUT.
          pairs (loop [remaining (seq live) pending {} included #{}]
                  (if-let [{:keys [process type index]} (first remaining)]
                    (if (= :invoke type)
                      (recur (next remaining) (assoc pending process index) included)
                      (recur (next remaining) (dissoc pending process)
                             (if (and (= :ok type) (contains? pending process))
                               (conj included (get pending process) index)
                               included)))
                    included))
          compared (:compared-scopes (check-monotonic-counters
                                      (filter #(pairs (:index %)) live) opts))]
      (vec (for [node scanner-nodes
                 api [:data-usage :account-info]
                 metric [:bytes :objects]
                 :let [scope [node :observed_usage [api [:bucket bucket metric]]]]
                 :when (not (contains? compared scope))]
             scope)))))

(defn evaluate-sliding-windows
  "Evaluate over the entire history and attribute evidence to the window
  containing each completion. A partial window can be unknown even though
  the history as a whole has enough evidence."
  ([history] (evaluate-sliding-windows history {}))
  ([history opts]
   (let [ops (normalize-history history)
         windows (build-sliding-windows ops opts)
         faults (pool-fault-active-at-op ops opts)
         monotonic (check-monotonic-counters ops opts)
         multipool (check-reads ops faults opts)
         errors (vec (concat (:errors monotonic) (:errors multipool)))
         compared (:compared-at monotonic)
         covered (:covered-at multipool)
         missing-scopes (missing-live-scanner-scopes ops opts)
         [valid? reason] (if (and (empty? errors) (seq missing-scopes))
                           [:unknown :missing-live-scanner-evidence]
                           (verdict errors (seq compared) (seq covered) opts))
         reports
         (mapv
          (fn [{:keys [ops] :as window}]
            (let [indices (set (map :index ops))
                  pools (reduce into #{} (map #(get-in faults [% :pools]) indices))
                  samples (mapcat #(counter-observations % opts) ops)
                  violations (filterv #(contains? indices (:index %)) errors)
                  [ok? why] (verdict violations (some compared indices)
                                     (some covered indices) opts)]
              (assoc (dissoc window :ops)
                     :op-count (count ops)
                     :fault-active? (boolean (seq pools))
                     :faulty-pools pools
                     :counter-samples (count (filter #(= :value (:kind %)) samples))
                     :compared-samples (count (filter compared indices))
                     :reads-checked (count (filter (:checked-at multipool) indices))
                     :evidence-reads (count (filter covered indices))
                     :valid-503-reads (count (filter (:unavailable-at multipool) indices))
                     :violations violations :valid? ok? :reason why)))
          windows)]
     {:valid? valid?
      :reason reason
      :quiescence-required? false
      :window-count (count reports)
      :windows reports
      :monotonic (assoc (dissoc monotonic :compared-at :compared-scopes)
                        :compared-samples (count compared)
                        :missing-live-scopes (vec missing-scopes))
      :multipool-degraded-reads (dissoc multipool :checked-at :covered-at :unavailable-at)
      :errors errors})))

(defn non-quiescent-temporal-checker
  "Jepsen `checker/Checker` enforcing live sliding-window temporal invariants
  without waiting for quiescence:
    1. Monotonic non-regressing `healed_items` and append-only `observed_usage`.
    2. Multi-pool degraded-read anti-resurrection (`200 OK(V1)` after `V2` or
       `DeleteMarker` fails closed as a linearizability violation; `503` is valid).

  Options (via `opts` or `test` map):
    - `:window-ms`, `:slide-ms`            time-based sliding window (defaults `10000` / `5000`)
    - `:window-ops`, `:slide-ops`          index-based sliding window override
    - `:append-only-usage?`                enforce non-regressing `observed_usage` (on for generic samples)
    - `:scanner-append-only?`              enable scanner poll comparisons (or explicitly set `:append-only-usage? true`)
    - `:allow-restart-reset?`              permit `healed_items` reset on explicit restart/epoch (default `false`)
    - `:require-monotonic-evidence?`       require a non-overlapping pair of samples for the same counter scope
    - `:scanner-nodes` and `:bucket`        require both API observations under writes on every named coordinator
    - `:require-multipool-evidence?`       require a read of an overwritten/deleted object during a confirmed pool fault
    - `:target-pool`                       restrict strict evidence to this replacement/fault pool"
  ([] (non-quiescent-temporal-checker {}))
  ([opts]
   (reify checker/Checker
     (check [_ test history checker-opts]
       (let [fields [:window-ms :slide-ms :window-ops :slide-ops
                     :append-only-usage? :scanner-append-only? :allow-restart-reset? :target-pool
                     :require-monotonic-evidence? :require-multipool-evidence?
                     :scanner-nodes :bucket
                     :put-ops :delete-ops :read-ops :counter-ops :fault-start-ops :fault-stop-ops]]
         (evaluate-sliding-windows history (merge (select-keys test fields)
                                                  opts (select-keys checker-opts fields))))))))
