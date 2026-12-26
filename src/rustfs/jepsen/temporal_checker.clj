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
  (vec (map-indexed (fn [i op]
                      (if (contains? op :index)
                        op
                        (assoc op :index i)))
                    history)))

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
     (or (= 503 status)
         (and (map? v) (true? (:http-503? v)))
         (contains? #{"ServiceUnavailable" "SlowDown" "SlowDownRead" "SlowDownWrite"} code)))))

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

(defn- pool-fault-active-at-op
  "Track active faulty pools at every history index without requiring fault end
  events (non-quiescent: faults still open at the end of history remain active)."
  [ops {:keys [fault-start-ops fault-stop-ops]
        :or {fault-start-ops default-fault-start-ops
             fault-stop-ops default-fault-stop-ops}}]
  (first
   (reduce
    (fn [[by-idx active-pools] op]
      (let [idx (:index op)
            f (:f op)
            nemesis? (= :nemesis (:process op))
            next-active
            (cond
              (and nemesis? (contains? fault-start-ops f))
              (into active-pools (or (extract-nemesis-fault-pools op) #{:pool-1}))

              (and nemesis? (contains? fault-stop-ops f))
              (if-let [stop-pools (extract-nemesis-fault-pools op)]
                (apply disj active-pools stop-pools)
                #{})

              :else active-pools)
            client-fault-pools (when-not nemesis? (extract-explicit-fault-pools op))
            effective (if (seq client-fault-pools)
                        (into next-active client-fault-pools)
                        next-active)]
        [(assoc by-idx idx effective) next-active]))
    [{} #{}]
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
          (let [win-ns (max 1 (long (* (double window-ms) 1e6)))
                step-ns (max 1 (long (* (double slide-ms) 1e6)))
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
                w-step (max 1 (long (or slide-ops (max 1 (quot w-size 2)))))]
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
    [[:total (double raw)]]

    (map? raw)
    (vec
     (mapcat
      (fn [[bucket v]]
        (cond
          (finite-number? v)
          [[[:bucket bucket] (double v)]]

          (map? v)
          (keep (fn [[field paths]]
                  (when-let [fv (lookup-any v paths)]
                    (when (finite-number? fv)
                      [[:bucket bucket field] (double fv)])))
                [[:bytes [:bytes :size :total-bytes :total_bytes "bytes" "size"]]
                 [:objects [:objects :objects-count :objects_count "objects" "objects_count"]]])

          :else nil))
      (sort-by (comp str key) raw)))

    :else []))

(defn- extract-counter-observations
  [op counter-ops]
  (when (and (#{:ok :info} (:type op))
             (map? (:value op))
             (or (contains? counter-ops (:f op))
                 (some? (lookup-any (:value op) healed-items-paths))
                 (some? (lookup-any (:value op) observed-usage-paths))))
    (let [v (:value op)
          scope (op-node-scope op)
          healed (lookup-any v healed-items-paths)
          usage (lookup-any v observed-usage-paths)
          usage-entries (extract-usage-entries usage)
          epoch (or (:epoch op) (:epoch v))
          restarted? (boolean (or (:process-restarted? op) (:process-restarted? v)))]
      (cond-> []
        (finite-number? healed)
        (conj {:kind :value
               :counter :healed_items
               :scope [scope :healed_items]
               :node scope
               :value (double healed)
               :index (:index op)
               :time (:time op)
               :epoch epoch
               :restarted? restarted?})

        (map? usage)
        (conj {:kind :bucket-set
               :counter :observed_usage
               :node scope
               :buckets (set (keys usage))
               :index (:index op)
               :time (:time op)})

        (seq usage-entries)
        (into (map (fn [[subscope val]]
                     {:kind :value
                      :counter :observed_usage
                      :scope [scope :observed_usage subscope]
                      :node scope
                      :subscope subscope
                      :value val
                      :index (:index op)
                      :time (:time op)
                      :epoch epoch
                      :restarted? restarted?})
                   usage-entries))))))

(defn check-monotonic-counters
  "Verify live monotonic non-regression for `healed_items` and append-only
  `observed_usage` across the full live history without requiring quiescence.

  Maintains rolling per-scope high-water marks so regressions across window
  boundaries are caught immediately. Under default `:append-only-usage? true`,
  any decrease in `observed_usage` or disappearance of a previously observed
  bucket in a usage map is flagged as `:observed-usage-regression` or
  `:observed-usage-bucket-dropped`."
  ([history] (check-monotonic-counters history {}))
  ([history {:keys [counter-ops append-only-usage? allow-restart-reset?]
             :or {counter-ops default-counter-ops
                  append-only-usage? true
                  allow-restart-reset? false}}]
   (let [ops (normalize-history history)
         observations (vec (mapcat #(extract-counter-observations % counter-ops) ops))
         value-obs-count (count (filter #(= :value (:kind %)) observations))
         {:keys [hwm errors]}
         (reduce
          (fn [{:keys [hwm seen-buckets errors] :as acc} obs]
            (if (= :bucket-set (:kind obs))
              (let [{:keys [node buckets index time]} obs
                    prev-b (get seen-buckets node #{})
                    missing-buckets (when append-only-usage?
                                      (seq (remove buckets prev-b)))
                    bucket-err (when missing-buckets
                                 {:type :observed-usage-bucket-dropped
                                  :invariant :monotonic-counters
                                  :counter :observed_usage
                                  :node node
                                  :dropped-buckets (vec (sort-by str missing-buckets))
                                  :index index
                                  :time time})]
                (cond-> (update-in acc [:seen-buckets node] (fnil into #{}) buckets)
                  bucket-err (update :errors conj bucket-err)))
              (let [{:keys [counter scope node subscope value index time epoch restarted?]} obs
                    prev (get hwm scope)
                    reset-permitted? (and allow-restart-reset?
                                          (= counter :healed_items)
                                          (or restarted?
                                              (and (number? epoch)
                                                   (number? (:epoch prev))
                                                   (> (long epoch) (long (:epoch prev))))))
                    regressed? (and prev
                                    (not reset-permitted?)
                                    (< (double value) (double (:value prev)))
                                    (or (= counter :healed_items)
                                        append-only-usage?))
                    err (when regressed?
                          {:type (if (= counter :observed_usage)
                                   :observed-usage-regression
                                   :monotonic-counter-regression)
                           :invariant :monotonic-counters
                           :counter counter
                           :node node
                           :scope scope
                           :subscope subscope
                           :previous (:value prev)
                           :current value
                           :delta (- (double value) (double (:value prev)))
                           :previous-index (:index prev)
                           :index index
                           :time time})
                    next-hwm (if (or (nil? prev)
                                     reset-permitted?
                                     (> (double value) (double (:value prev))))
                               (assoc hwm scope {:value value :index index :time time :epoch epoch})
                               hwm)]
                (cond-> (assoc acc :hwm next-hwm)
                  err (update :errors conj err)))))
          {:hwm {} :seen-buckets {} :errors []}
          observations)]
     {:valid? (cond
                (seq errors) false
                (zero? value-obs-count) :unknown
                :else true)
      :samples-checked value-obs-count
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

(defn- build-key-mutations
  "Pair `:invoke` and completion events per `:process` into real-time intervals
  `[start, end]` for all put and delete-marker operations. Unfinished `:invoke`
  and `:info` operations extend to `Long/MAX_VALUE` (non-quiescent safe)."
  [ops put-ops delete-ops]
  (let [mut-ops (into put-ops delete-ops)
        [completed open]
        (reduce
         (fn [[completed open] {:keys [f process type index time] :as op}]
           (if-not (contains? mut-ops f)
             [completed open]
             (case type
               :invoke
               [completed (assoc open process (assoc op :start index :start-time time))]

               (:ok :info)
               (let [inv (get open process)
                     merged-op (if (and (map? (:value inv)) (map? (:value op)))
                                 (assoc op :value (merge (:value inv) (:value op)))
                                 op)
                     k (or (op-key merged-op) (op-key inv))
                     kind (if (contains? delete-ops f) :delete-marker :put)
                     tok (extract-version-token merged-op)]
                 [(cond-> completed
                    (some? k)
                    (conj {:key k
                           :f f
                           :kind kind
                           :type type
                           :start (:start inv index)
                           :end (if (= :info type) Long/MAX_VALUE index)
                           :time time
                           :version-id (:version-id tok)
                           :sha256 (:sha256 tok)
                           :payload-value (:payload-value tok)
                           :pool (or (:pool op) (when (map? (:value merged-op)) (:pool (:value merged-op))))}))
                  (dissoc open process)])

               :fail
               [completed (dissoc open process)]

               [completed open])))
         [[] {}]
         ops)
        dangling (for [inv (vals open)
                       :let [k (op-key inv)
                             kind (if (contains? delete-ops (:f inv)) :delete-marker :put)
                             tok (extract-version-token inv)]
                       :when (some? k)]
                   {:key k
                    :f (:f inv)
                    :kind kind
                    :type :info
                    :start (:start inv (:index inv 0))
                    :end Long/MAX_VALUE
                    :time (:start-time inv (:time inv))
                    :version-id (:version-id tok)
                    :sha256 (:sha256 tok)
                    :payload-value (:payload-value tok)})]
    (group-by :key (concat completed dangling))))

(defn- pair-completed-reads
  "Pair `:invoke` and completion events (`:ok`, `:fail`, `:info`) for all read
  operations, preserving `:start` index, key, and requested-version-id metadata."
  [ops read-ops]
  (second
   (reduce
    (fn [[open acc] {:keys [f process type index] :as op}]
      (if-not (contains? read-ops f)
        [open acc]
        (case type
          :invoke
          [(assoc open process (assoc op :start index)) acc]

          (:ok :fail :info)
          (let [inv (get open process)
                req-vid (or (:requested-version-id op)
                            (when (map? (:value op)) (:requested-version-id (:value op)))
                            (:requested-version-id inv)
                            (when (map? (:value inv)) (:requested-version-id (:value inv))))
                merged (cond-> (assoc op :start (:start inv index))
                         (and (map? (:value inv)) (map? (:value op)))
                         (assoc :value (merge (:value inv) (:value op)))

                         (and (nil? (op-key op)) (some? (op-key inv)))
                         (assoc :key (op-key inv))

                         (not (blank-id? req-vid))
                         (assoc :requested-version-id req-vid))]
            [(dissoc open process) (conj acc merged)])

          [open acc])))
    [{} []]
    ops)))

(defn- token-matches-interval?
  [obs-tok interval]
  (cond
    (and (some? (:version-id obs-tok)) (some? (:version-id interval)))
    (= (:version-id obs-tok) (:version-id interval))

    (and (some? (:sha256 obs-tok)) (some? (:sha256 interval)))
    (= (:sha256 obs-tok) (:sha256 interval))

    (and (some? (:payload-value obs-tok)) (some? (:payload-value interval)))
    (= (:payload-value obs-tok) (:payload-value interval))

    :else false))

(defn- superseded-by-summary
  [mut]
  (select-keys mut [:kind :f :version-id :sha256 :payload-value :start :end :pool]))

(defn check-multipool-degraded-reads
  "Enforce the multi-pool degraded-read anti-resurrection invariant across live
  non-quiescent histories:

    - Once a newer version `V2` or a `DeleteMarker` is acknowledged for key `K`,
      any subsequent unversioned read (including during a Pool-1 fault) that
      returns HTTP `200 OK` with a superseded version `V1` is immediately
      flagged as a linearizability violation.
    - HTTP `503 ServiceUnavailable` / `SlowDown` during a pool fault is valid
      and counted separately under `:valid-503-reads`."
  ([history] (check-multipool-degraded-reads history {}))
  ([history {:keys [put-ops delete-ops read-ops fault-start-ops fault-stop-ops]
             :or {put-ops default-put-ops
                  delete-ops default-delete-ops
                  read-ops default-read-ops
                  fault-start-ops default-fault-start-ops
                  fault-stop-ops default-fault-stop-ops}}]
   (let [ops (normalize-history history)
         by-key (build-key-mutations ops put-ops delete-ops)
         faults-by-idx (pool-fault-active-at-op ops {:fault-start-ops fault-start-ops
                                                     :fault-stop-ops fault-stop-ops})
         reads (remove explicit-versioned-read? (pair-completed-reads ops read-ops))
         analysis
         (reduce
          (fn [acc op]
            (let [k (op-key op)
                  read-start (:start op)
                  read-end (:index op)
                  faulty-pools (into (get faults-by-idx read-start #{})
                                     (get faults-by-idx read-end #{}))
                  fault-active? (boolean (or (seq faulty-pools)
                                             (:fault-active? op)
                                             (and (map? (:value op)) (:fault-active? (:value op)))))
                  is-503? (http-503-op? op)
                  is-200? (read-returned-200-object? op)
                  acc' (cond-> (update acc :reads-checked inc)
                         fault-active? (update :degraded-fault-reads inc)
                         is-503? (update :valid-503-reads inc)
                         is-200? (update :ok-200-reads inc))]
              (if (or is-503? (not is-200?) (nil? k))
                acc'
                (let [intervals (get by-key k [])
                      prior-ok (filterv #(and (= :ok (:type %)) (< (:end %) read-start)) intervals)
                      latest-prior-start (when (seq prior-ok) (apply max (map :start prior-ok)))
                      latest-prior-end (when (seq prior-ok) (apply max (map :end prior-ok)))
                      latest-prior-op (when latest-prior-end
                                        (first (filter #(= latest-prior-end (:end %)) prior-ok)))
                      visible (filterv (fn [{:keys [start end]}]
                                         (and (<= start read-end)
                                              (or (nil? latest-prior-start)
                                                  (>= end latest-prior-start))))
                                       intervals)
                      visible-puts (filterv #(= :put (:kind %)) visible)
                      prior-dms (filterv #(= :delete-marker (:kind %)) prior-ok)
                      latest-prior-dm (when (seq prior-dms) (apply max-key :end prior-dms))
                      post-dm? (boolean
                                (and latest-prior-dm
                                     (not-any? #(and (= :put (:kind %))
                                                     (> (:end %) (:end latest-prior-dm)))
                                               prior-ok)))
                      superseded-puts (when latest-prior-start
                                        (filterv #(and (= :put (:kind %))
                                                       (< (:end %) latest-prior-start))
                                                 intervals))
                      obs-tok (extract-version-token op)
                      matches-visible-put? (boolean (some #(token-matches-interval? obs-tok %) visible-puts))
                      matches-superseded-put? (boolean (some #(token-matches-interval? obs-tok %) superseded-puts))
                      err
                      (cond
                        ;; Case 1: DeleteMarker is the latest acknowledged state and no visible PUT
                        ;; exists, yet GET returned 200 OK -> stale version resurrected past DeleteMarker!
                        (and post-dm? (empty? visible-puts))
                        {:type :multipool-resurrection-past-delete-marker
                         :invariant :multipool-degraded-read-anti-resurrection
                         :key k
                         :node (op-node-scope op)
                         :during-pool-fault? fault-active?
                         :faulty-pools faulty-pools
                         :observed obs-tok
                         :superseded-by (superseded-by-summary latest-prior-dm)
                         :read-start read-start
                         :read-end read-end
                         :index read-end
                         :time (:time op)}

                        ;; Case 2: Observed token matches a strictly superseded V1 (either before V2
                        ;; or before a DeleteMarker) and does NOT match any legally visible PUT.
                        (and matches-superseded-put? (not matches-visible-put?))
                        {:type (if (and latest-prior-dm
                                        (or post-dm?
                                            (= :delete-marker (:kind latest-prior-op))))
                                 :multipool-resurrection-past-delete-marker
                                 :multipool-stale-version-resurrection)
                         :invariant :multipool-degraded-read-anti-resurrection
                         :key k
                         :node (op-node-scope op)
                         :during-pool-fault? fault-active?
                         :faulty-pools faulty-pools
                         :observed obs-tok
                         :superseded-by (superseded-by-summary (or latest-prior-op latest-prior-dm))
                         :read-start read-start
                         :read-end read-end
                         :index read-end
                         :time (:time op)}

                        ;; Case 3: Prior acknowledged V2 exists, all visible puts have known tokens,
                        ;; and 200 OK returned something matching none of the visible puts.
                        (and (seq prior-ok)
                             (seq visible-puts)
                             (every? #(or (:version-id %) (:sha256 %) (some? (:payload-value %))) visible-puts)
                             (not matches-visible-put?))
                        {:type :multipool-stale-version-resurrection
                         :invariant :multipool-degraded-read-anti-resurrection
                         :key k
                         :node (op-node-scope op)
                         :during-pool-fault? fault-active?
                         :faulty-pools faulty-pools
                         :observed obs-tok
                         :superseded-by (superseded-by-summary latest-prior-op)
                         :read-start read-start
                         :read-end read-end
                         :index read-end
                         :time (:time op)})]
                  (if err
                    (update acc' :errors conj err)
                    acc')))))
          {:reads-checked 0
           :degraded-fault-reads 0
           :valid-503-reads 0
           :ok-200-reads 0
           :errors []}
          reads)
         has-mutations? (boolean (some #(some (fn [m] (= :ok (:type m))) %) (vals by-key)))]
     (assoc analysis
            :valid? (cond
                      (seq (:errors analysis)) false
                      (or (not has-mutations?) (zero? (:reads-checked analysis))) :unknown
                      :else true)))))

;; ---------------------------------------------------------------------------
;; Sliding-Window Aggregation & Jepsen Checker
;; ---------------------------------------------------------------------------

(defn evaluate-sliding-windows
  "Evaluate non-quiescent temporal invariants across live history and project
  metrics and violations onto each sliding window."
  ([history] (evaluate-sliding-windows history {}))
  ([history opts]
   (let [cfg (merge {:window-ms 10000
                     :slide-ms 5000
                     :window-ops nil
                     :slide-ops nil
                     :append-only-usage? true
                     :allow-restart-reset? false
                     :require-monotonic-evidence? false
                     :require-multipool-evidence? false
                     :put-ops default-put-ops
                     :delete-ops default-delete-ops
                     :read-ops default-read-ops
                     :counter-ops default-counter-ops
                     :fault-start-ops default-fault-start-ops
                     :fault-stop-ops default-fault-stop-ops}
                    opts)
         ops (normalize-history history)
         windows (build-sliding-windows ops cfg)
         faults-by-idx (pool-fault-active-at-op ops cfg)
         monotonic (check-monotonic-counters ops cfg)
         multipool (check-multipool-degraded-reads ops cfg)
         all-errors (vec (concat (:errors monotonic) (:errors multipool)))
         window-reports
         (mapv
          (fn [{:keys [window-id mode start-time end-time start-index end-index ops]}]
            (let [idx-set (set (map :index ops))
                  w-faults (reduce into #{} (map #(get faults-by-idx (:index %) #{}) ops))
                  w-counter-n (count (filter #(= :value (:kind %))
                                             (mapcat #(extract-counter-observations % (:counter-ops cfg)) ops)))
                  w-reads (filter #(and (contains? (:read-ops cfg) (:f %))
                                        (#{:ok :fail :info} (:type %)))
                                  ops)
                  w-503 (count (filter http-503-op? w-reads))
                  w-violations (filterv #(contains? idx-set (:index %)) all-errors)]
              {:window-id window-id
               :mode mode
               :start-time start-time
               :end-time end-time
               :start-index start-index
               :end-index end-index
               :op-count (count ops)
               :fault-active? (boolean (seq w-faults))
               :faulty-pools w-faults
               :counter-samples w-counter-n
               :reads-checked (count w-reads)
               :valid-503-reads w-503
               :violations w-violations
               :valid? (empty? w-violations)}))
          windows)
         monotonic-missing? (and (:require-monotonic-evidence? cfg)
                                 (= :unknown (:valid? monotonic)))
         multipool-missing? (and (:require-multipool-evidence? cfg)
                                 (= :unknown (:valid? multipool)))
         any-evidence? (or (not= :unknown (:valid? monotonic))
                           (not= :unknown (:valid? multipool)))
         overall-valid (cond
                         (seq all-errors) false
                         (or (not any-evidence?) monotonic-missing? multipool-missing?) :unknown
                         :else true)
         primary-reason (cond
                          (seq all-errors) (:type (first all-errors))
                          (not any-evidence?) :insufficient-temporal-evidence
                          monotonic-missing? :missing-monotonic-counter-evidence
                          multipool-missing? :missing-multipool-read-evidence
                          :else :temporal-invariants-held)]
     {:valid? overall-valid
      :reason primary-reason
      :quiescence-required? false
      :window-count (count window-reports)
      :windows window-reports
      :monotonic monotonic
      :multipool-degraded-reads multipool
      :errors all-errors})))

(defn non-quiescent-temporal-checker
  "Jepsen `checker/Checker` enforcing live sliding-window temporal invariants
  without waiting for quiescence:
    1. Monotonic non-regressing `healed_items` and append-only `observed_usage`.
    2. Multi-pool degraded-read anti-resurrection (`200 OK(V1)` after `V2` or
       `DeleteMarker` fails closed as a linearizability violation; `503` is valid).

  Options (via `opts` or `test` map):
    - `:window-ms`, `:slide-ms`            time-based sliding window (defaults `10000` / `5000`)
    - `:window-ops`, `:slide-ops`          index-based sliding window override
    - `:append-only-usage?`                enforce non-regressing `observed_usage` (default `true`)
    - `:allow-restart-reset?`              permit `healed_items` reset on explicit restart/epoch (default `false`)
    - `:require-monotonic-evidence?`       require >=1 counter sample for `:valid? true` (default `false`)
    - `:require-multipool-evidence?`       require >=1 mutation + read for `:valid? true` (default `false`)"
  ([] (non-quiescent-temporal-checker {}))
  ([opts]
   (reify checker/Checker
     (check [_ test history checker-opts]
       (let [merged (merge (select-keys (or test {})
                                        [:window-ms :slide-ms :window-ops :slide-ops
                                         :append-only-usage? :allow-restart-reset?
                                         :require-monotonic-evidence? :require-multipool-evidence?
                                         :put-ops :delete-ops :read-ops :counter-ops
                                         :fault-start-ops :fault-stop-ops])
                           opts
                           (select-keys (or checker-opts {})
                                        [:window-ms :slide-ms :window-ops :slide-ops]))]
         (evaluate-sliding-windows history merged))))))
