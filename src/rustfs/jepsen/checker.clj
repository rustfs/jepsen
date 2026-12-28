(ns rustfs.jepsen.checker
  "Consistency, linearizability, serializability, versioning, multipart
  atomicity, listing convergence, crash recovery, bitrot healing, batch delete,
  distributed-lock/cache coherence, and bucket-lifecycle checkers for RustFS.

  Reuses official Jepsen verification engines:
    - Knossos for per-object S3 register + CAS linearizability
    - Elle (`elle.list-append/check`) for transactional anomaly detection
      (G0, G1a, G1b, G1c, G-single, G2-item)"
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [elle.list-append :as elle-list]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [knossos.linear :as linear]
            [knossos.model :as model]
            [knossos.search :as search]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [knossos.model Model]))

;; ---------------------------------------------------------------------------
;; Shared Payload Corruption & Interval Helpers
;; ---------------------------------------------------------------------------

(defn corrupt-payload?
  "True if an observed value represents an HTTP 200 corrupt/truncated/malformed
  S3 payload sentinel emitted by strict client parsing."
  [v]
  (and (map? v) (contains? v :corrupt-body)))

(defn- find-corrupt-ops
  [history]
  (vec
   (for [op history
         :when (= :ok (:type op))
         :let [v (:value op)
               corrupt-val (cond
                             (corrupt-payload? v) v
                             (and (sequential? v)
                                  (some #(and (sequential? %) (corrupt-payload? (nth % 2 nil))) v))
                             (first (filter #(and (sequential? %) (corrupt-payload? (nth % 2 nil))) v))
                             :else nil)]
         :when corrupt-val]
     {:index (:index op)
      :process (:process op)
      :f (:f op)
      :register-key (:register-key op)
      :corrupt corrupt-val})))

;; ---------------------------------------------------------------------------
;; 1. Knossos Linearizable S3 Register + Delete + Conditional CAS Model
;; ---------------------------------------------------------------------------

(defrecord S3Register [value]
  Model
  (step [this op]
    (case (:f op)
      :read
      (if (= (:value op) value)
        this
        (model/inconsistent
         (str "stale read: expected " (pr-str value) ", got " (pr-str (:value op)))))

      :write
      (S3Register. (:value op))

      :delete
      (S3Register. nil)

      :cas
      (let [[expected replacement] (:value op)]
        (if (= value expected)
          (S3Register. replacement)
          (model/inconsistent
           (str "CAS mismatch: register holds " (pr-str value)
                ", expected " (pr-str expected)))))

      this)))

(defn s3-register-model
  "Initial empty S3 object register (`nil` represents 404 NotFound)."
  []
  (S3Register. nil))

(defn- analyze-register
  [history time-limit-ms]
  (let [analysis (linear/start-analysis (s3-register-model) history)]
    (try
      (-> (search/run analysis {:time-limit (long time-limit-ms)})
          (assoc :analyzer :linear)
          (update :final-paths #(vec (take 10 %)))
          (update :configs #(vec (take 10 %))))
      (finally
        (search/abort! analysis :analysis-finished)
        (search/results analysis 1000 nil)))))

(defn linearizable-register-checker
  "Checks each S3 key independently with bounded Knossos search time per key,
  and immediately rejects any HTTP 200 corrupt/truncated payload."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [corrupt (find-corrupt-ops history)
            time-limit-ms (long (or (:knossos-time-limit-ms test) 5000))
            client-history (h/filter #(not= :nemesis (:process %)) history)
            keys (into #{} (map #(get % :register-key "jepsen-register")) client-history)
            results (into (sorted-map)
                          (map (fn [key]
                                 [key (analyze-register
                                       (h/filter #(= key (get % :register-key "jepsen-register"))
                                                 client-history)
                                       time-limit-ms)]))
                          keys)
            knossos-valid (if (seq results)
                            (checker/merge-valid (map :valid? (vals results)))
                            :unknown)]
        (cond-> {:valid? (if (seq corrupt) false knossos-valid)
                 :keys results}
          (seq corrupt) (assoc :corrupt-payloads corrupt))))))

(defn operation-stats-checker
  "Report missing successful operations as inconclusive coverage."
  []
  (let [stats (checker/stats)]
    (reify checker/Checker
      (check [_ test history opts]
        (let [result (checker/check stats test history opts)]
          (cond-> result
            (false? (:valid? result)) (assoc :valid? :unknown :cause :missing-successful-operations)))))))

(defn register-conditional-coverage-checker
  "Require successful If-None-Match and If-Match writes and an S3 conflict."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [probes (into {} (for [op history
                                  :when (and (:register-probe op) (not= :invoke (:type op)))]
                              [(:register-probe op) op]))
            created? (= :ok (get-in probes [:create :type]))
            replaced? (= :ok (get-in probes [:replace :type]))
            conflict (:conflict probes)
            rejected? (and (= :fail (:type conflict))
                           (sequential? (:error conflict))
                           (= :precondition (first (:error conflict))))]
        {:valid? (cond
                   (and created? (= :ok (:type conflict))) false
                   (and created? rejected? replaced?) true
                   :else :unknown)
         :create-succeeded? created?
         :conflict-rejected? (boolean rejected?)
         :replacement-succeeded? replaced?}))))

(defn register-cold-key-checker
  "Check a conditionally overwritten key left untouched by register writers.
  Keep each node's first final GET, including a failed attempt."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [probes (filter #(and (:cold-probe %) (not= :invoke (:type %))) history)
            created (first (filter #(and (= :create (:cold-probe %)) (= :cas (:f %)) (= :ok (:type %))) probes))
            written (when created
                      (first (filter #(and (= :replace (:cold-probe %)) (= :cas (:f %)) (= :ok (:type %))
                                           (some? (:register-key created))
                                           (= (:register-key created) (:register-key %))
                                           (= (second (:value created)) (first (:value %)))
                                           (not= (first (:value %)) (second (:value %)))
                                           (< (:index created) (:index %))) probes)))
            reads (when written
                    (filter #(and (= :read (:f %)) (= (:register-key written) (:register-key %))
                                  (< (:index written) (:index %))) probes))
            samples (filter #(= :sample (:cold-probe %)) reads)
            nodes (set (:nodes test))
            faulted? (seq (:faults test))
            barrier (first (filter #(and (= :nemesis (:process %)) (= :wait-cluster-ready (:f %))
                                         (= :info (:type %)) (= :all-nodes-ready (:value %))
                                         (not (:error %)) (not (:exception %))) history))
            finals (for [op reads
                         :when (and (= :final (:cold-probe op)) (nodes (:node op)))
                         :let [start (h/invocation history op)]
                         :when (and start (< (:index written) (:index start))
                                    (or (not faulted?) (and barrier (< (:index barrier) (:index start)))))]
                     op)
            first-finals (update-vals (group-by :node finals) first)
            checked (concat samples (vals first-finals))
            expected (second (:value written))
            digest (when-not (str/blank? (:sha256 written)) (:sha256 written))
            wrong-value? (fn [op] (and (= :ok (:type op))
                                        (or (not= expected (:value op))
                                            (and digest (:sha256 op) (not= digest (:sha256 op))))))
            failed-reads (remove #(= :ok (:type %)) (if faulted? (vals first-finals) checked))
            violations (filter wrong-value? checked)
            verified? (fn [op] (and digest (= :ok (:type op)) (= digest (:sha256 op))
                                     (= expected (:value op))))]
        {:valid? (cond
                   (or (seq violations) (seq failed-reads)) false
                   (and (seq nodes) (= nodes (set (keys first-finals)))
                        (some verified? samples) (every? verified? (vals first-finals))) true
                   :else :unknown)
         :register-key (:register-key written)
         :acknowledged-sha256 digest
         :sample-outcomes (frequencies (map #(if (sequential? (:error %))
                                               (vec (take 3 (:error %))) (:type %)) samples))
         :missing-final-nodes (set/difference nodes (set (keys first-finals)))
         :first-final-reads (update-vals first-finals #(select-keys % [:index :type :value :sha256 :error]))
         :violations (mapv #(select-keys % [:index :node :type :value :sha256 :error])
                           (take 10 (concat violations failed-reads)))}))))

(defn nemesis-exceptions-checker
  "Mark a campaign inconclusive when Jepsen records a fault or heal exception."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [errors (filter #(and (= :nemesis (:process %))
                                 (= :info (:type %))
                                 (:exception %))
                           history)]
        {:valid? (if (seq errors) :unknown true)
         :error-count (count errors)
         :errors (mapv #(select-keys % [:index :f :error]) (take 8 errors))}))))

;; ---------------------------------------------------------------------------
;; 2. Elle List-Append Consistency Checker + Anti-Vacuous Coverage Checker
;; ---------------------------------------------------------------------------

(defn elle-append-checker
  "Wraps `elle.list-append/check` targeting strict serializability, and fails
  immediately on any HTTP 200 corrupt payload sentinel."
  ([] (elle-append-checker {}))
  ([elle-opts]
   (reify checker/Checker
     (check [_ _test history _opts]
       (let [corrupt (find-corrupt-ops history)]
         (if (seq corrupt)
           {:valid? false
            :cause :corrupt-http-200-payload
            :corrupt-payloads (vec (take 8 corrupt))}
           (elle-list/check
            (merge {:consistency-models [:strict-serializable]} elle-opts)
            history)))))))

(defn append-coverage-checker
  "Prevent vacuous passes in `append` where reads and appends share `:f :txn`.
  Requires at least one successful `:append` and one successful `:r` micro-op."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [corrupt (find-corrupt-ops history)
            ok-mops (for [op history
                          :when (and (= :ok (:type op)) (= :txn (:f op)))
                          mop (:value op)
                          :when (sequential? mop)]
                      mop)
            ok-reads (count (filter #(= :r (first %)) ok-mops))
            ok-appends (count (filter #(= :append (first %)) ok-mops))
            non-empty-reads (count (filter #(and (= :r (first %)) (seq (nth % 2 nil))) ok-mops))]
        {:valid? (cond
                   (seq corrupt) false
                   (and (pos? ok-reads) (pos? ok-appends)) true
                   :else :unknown)
         :ok-reads ok-reads
         :ok-appends ok-appends
         :non-empty-reads non-empty-reads
         :corrupt-payloads (vec (take 8 corrupt))}))))

;; ---------------------------------------------------------------------------
;; 3. S3 Bucket Versioning Durability & Non-Resurrection Checker
;; ---------------------------------------------------------------------------

(defn- blank-version-id?
  [vid]
  (or (nil? vid) (= "" vid) (= "null" vid)))

(defn mutation-intervals
  "Pair `:invoke` and completion events per `:process` for operations in `f-set`
  so concurrent mutations are ordered by their real-time `[start, end]` interval
  rather than completion order ([J-04]). Indeterminate (`:info`) and unmatched
  open `:invoke` operations extend to `Long/MAX_VALUE`, since an indeterminate
  request may still execute on a paused or partitioned node after client timeout."
  [history f-set]
  (let [[completed open]
        (reduce (fn [[completed open] {:keys [f process type index value] :as op}]
                  (if-not (contains? f-set f)
                    [completed open]
                    (case type
                      :invoke
                      [completed (assoc open process (assoc op :start index))]

                      (:ok :info)
                      (let [inv (get open process)
                            merged-val (merge (:value inv) value)
                            k (or (:key merged-val) (:dst-key merged-val))]
                        [(cond-> completed
                           (some? k)
                           (conj {:key k
                                  :f f
                                  :type type
                                  :start (:start inv index)
                                  :end (if (= :info type) Long/MAX_VALUE index)
                                  :value merged-val}))
                         (dissoc open process)])

                      :fail
                      [completed (dissoc open process)]

                      [completed open])))
                [[] {}]
                history)
        dangling (for [inv (vals open)
                       :let [k (or (get-in inv [:value :key])
                                   (get-in inv [:value :dst-key]))]
                       :when (some? k)]
                   {:key k
                    :f (:f inv)
                    :type :info
                    :start (:start inv 0)
                    :end Long/MAX_VALUE
                    :value (:value inv)})]
    (group-by :key (concat completed dangling))))

(defn paired-ok-ops
  "Return `:ok` ops matching `f-set`, each annotated with `:start` invocation index."
  [history f-set]
  (second
   (reduce (fn [[open acc] {:keys [f process type index] :as op}]
             (if-not (contains? f-set f)
               [open acc]
               (case type
                 :invoke [(assoc open process index) acc]
                 :ok [(dissoc open process) (conj acc (assoc op :start (get open process index)))]
                 [(dissoc open process) acc])))
           [{} []]
           history)))

(defn terminal-candidates
  "Given all `:ok` and `:info` mutation intervals for one key, return
  `{:acked acked-intervals, :candidates terminal-intervals}` where any interval
  whose `:end` is `>=` the latest `:start` of all `:ok` mutations could legally
  have serialized last on the server (also handling synthetic point events where
  `:start == :end`)."
  [intervals]
  (let [acked (filterv #(= :ok (:type %)) intervals)
        cutoff (if (seq acked) (apply max (map :start acked)) -1)
        candidates (filterv #(>= (:end %) cutoff) intervals)]
    {:acked acked
     :candidates candidates}))

(defn candidate-sha256
  "Extract or compute exact SHA-256 from a mutation interval's `:value` (so even
  `:info` puts with `:body` or deterministic `:seed`/`:size` retain exact SHA-256
  verification)."
  [{:keys [value]}]
  (or (:sha256 value)
      (when-let [b (:body value)]
        (s3/sha256-hex b))
      (when (and (number? (:seed value)) (number? (:size value)))
        (s3/sha256-hex (s3/deterministic-payload-bytes (:seed value) (:size value))))))

(defn visible-write-shas
  "Given all `:ok` and `:info` write intervals for one key and a read's real-time
  interval `[read-start, read-end]`, compute the exact set of SHA-256 digests that
  could legally be observed by that read without violating real-time ordering:
    - Any write finishing strictly before the latest prior acknowledged write started
      is ruled out (catching stale reads).
    - Any write starting strictly after the read ended is ruled out.
    - All overlapping `:ok` and `:info` concurrent writes remain legal candidates."
  [intervals read-start read-end]
  (let [prior-acked (filterv #(and (= :ok (:type %)) (< (:end %) read-start)) intervals)
        cutoff (when (seq prior-acked) (apply max (map :start prior-acked)))
        visible (filterv (fn [{:keys [start end]}]
                           (and (<= start read-end)
                                (or (nil? cutoff) (>= end cutoff))))
                         intervals)
        valid-shas (set (keep candidate-sha256 visible))
        unknown-write? (boolean (some #(nil? (candidate-sha256 %)) visible))]
    {:visible visible
     :valid-shas valid-shas
     :must-exist? (boolean (seq prior-acked))
     :unknown-write? unknown-write?}))

(defn- version-absence-bounds
  "A hard delete of a specific version is irreversible. A timeout leaves its
  outcome open until a 404 or an omission in a completed listing witnesses
  absence. A read concurrent with that observation can still see the version."
  [deletes version-reads listings]
  (let [absences (concat
                  (for [[id attempts] deletes, attempt attempts
                        :when (= :ok (:type attempt))]
                    [id (:end attempt)])
                  (for [{:keys [index value]} version-reads
                        :when (false? (:found? value))]
                    [[(:key value) (:version-id value)] index])
                  (for [{:keys [index value]} listings
                        :let [present (into #{} (map (juxt :key :version-id))
                                            (concat (:versions value) (:delete-markers value)))]
                        [id attempts] deletes
                        :when (and (not (contains? present id))
                                   (some #(< (:start %) index) attempts))]
                    [id index]))]
    (reduce (fn [bounds [id end]]
              (update bounds id (fnil min Long/MAX_VALUE) end))
            {} absences)))

(defn versioned-checker
  "Verifies S3 versioning guarantees across a Jepsen history:
    1. Every acknowledged PUT or delete marker has a unique, non-empty VersionId.
    2. A hard delete may explain a missing version only after it starts.
       A confirmed deletion rules out resurrection in later reads.
    3. Reading by VersionId always matches the exact SHA-256 recorded on PUT.
    4. Final ListObjectVersions includes every acknowledged version and delete
       marker unless it could have been hard deleted, excludes acknowledged hard
       deletes, has zero duplicates,
       enforces a single `isLatest=true` per key when present, and agrees across nodes.
    5. Final GetObject (no VersionId) agrees with the terminal real-time state
       including SHA-256 computed for `:info` puts, and agrees across nodes.
    6. Rejects vacuous histories with zero acknowledged writes as `:unknown`."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [ok-ops (filter #(= :ok (:type %)) history)
            puts (filter #(= :put-version (:f %)) ok-ops)
            markers (filter #(= :delete-marker (:f %)) ok-ops)
            ;; A hard delete can expose an older version or remove the last one.
            by-key-intervals (mutation-intervals history #{:put-version :delete-marker :delete-version})
            deletes-by-version
            (group-by (fn [{:keys [key value]}] [key (:version-id value)])
                      (filter #(and (= :delete-version (:f %))
                                    (not (blank-version-id? (get-in % [:value :version-id]))))
                              (mapcat val by-key-intervals)))
            ;; An :info delete may have committed, but cannot prove absence.
            ;; Its interval extends to Long/MAX_VALUE, including across a retry.
            del-versions (set (for [[id deletes] deletes-by-version
                                    :when (some #(= :ok (:type %)) deletes)]
                                id))
            known-versions (reduce (fn [acc op]
                                     (let [{:keys [key version-id sha256]} (:value op)]
                                       (assoc acc [key version-id] sha256)))
                                   {}
                                   puts)
            known-markers (reduce (fn [acc op]
                                    (let [{:keys [key version-id]} (:value op)]
                                      (conj acc [key version-id])))
                                  #{}
                                  markers)
            vid-uses (reduce (fn [acc [vid entry]]
                               (update acc vid (fnil conj []) entry))
                             {}
                             (concat (map (fn [op]
                                            (let [{:keys [key version-id sha256]} (:value op)]
                                              [version-id {:kind :version :key key :sha256 sha256}]))
                                          puts)
                                     (map (fn [op]
                                            (let [{:keys [key version-id]} (:value op)]
                                              [version-id {:kind :delete-marker :key key}]))
                                          markers)))
            duplicate-vid-errors
            (for [[vid entries] vid-uses
                  :when (and (not (blank-version-id? vid)) (> (count entries) 1))]
              {:type :duplicate-version-id :version-id vid :uses entries})

            missing-vid-errors
            (concat
             (for [op puts
                   :let [vid (get-in op [:value :version-id])]
                   :when (blank-version-id? vid)]
               {:type :missing-version-id :key (get-in op [:value :key])})
             (for [op markers
                   :let [{:keys [key version-id delete-marker?]} (:value op)]
                   :when (or (blank-version-id? version-id) (not delete-marker?))]
               {:type :delete-did-not-create-marker
                :key key :version-id version-id :delete-marker? delete-marker?}))

            version-reads (paired-ok-ops history #{:get-version})
            final-lists (paired-ok-ops history #{:final-list-versions})
            absent-by (version-absence-bounds deletes-by-version version-reads final-lists)
            absent-before? (fn [id op] (< (get absent-by id Long/MAX_VALUE) (:start op)))
            get-version-errors
            (for [op version-reads
                  :let [{:keys [key version-id sha256 found?]} (:value op)
                        expected-sha (get known-versions [key version-id])
                        deletes (get deletes-by-version [key version-id])
                        deleted-before-read? (absent-before? [key version-id] op)
                        delete-could-affect-read? (some #(< (:start %) (:index op)) deletes)]
                  :when expected-sha
                  :let [err (cond
                              (and found? deleted-before-read?)
                              {:type :resurrected-deleted-version
                               :key key :version-id version-id}

                              (and (not found?) (not delete-could-affect-read?))
                              {:type :lost-acknowledged-version
                               :key key :version-id version-id}

                              (and found? (not= sha256 expected-sha))
                              {:type :version-payload-corruption
                               :key key :version-id version-id
                               :expected expected-sha :actual sha256})]]
              err)

            all-known-shas-by-key
            (reduce (fn [acc [[k _] sha]]
                      (if sha (update acc k (fnil conj #{}) sha) acc))
                    {}
                    known-versions)

            final-gets (paired-ok-ops history #{:final-get-current})
            current-errors
            (for [op final-gets
                  :let [{:keys [key version-id found? sha256]} (:value op)
                        key-intervals (get by-key-intervals key)
                        has-del-ver? (some #(= :delete-version (:f %)) key-intervals)
                        {:keys [acked candidates]} (terminal-candidates key-intervals)
                        put-cands (filter #(= :put-version (:f %)) candidates)
                        cands-with-sha (keep candidate-sha256 put-cands)
                        unknown-info-put? (some #(and (= :info (:type %)) (nil? (candidate-sha256 %))) put-cands)
                        valid-shas (cond-> (set cands-with-sha)
                                     has-del-ver? (into (get all-known-shas-by-key key #{})))
                        can-be-absent? (or (empty? acked)
                                           has-del-ver?
                                           (some #(= :delete-marker (:f %)) candidates))
                        can-be-present? (or (seq put-cands)
                                            (and has-del-ver? (seq (get all-known-shas-by-key key))))
                        err (if found?
                              (cond
                                (absent-before? [key version-id] op)
                                {:type :resurrected-deleted-version :key key :version-id version-id}

                                (and (contains? known-versions [key version-id])
                                     (not= sha256 (get known-versions [key version-id])))
                                {:type :current-payload-corruption :key key :version-id version-id
                                 :expected (get known-versions [key version-id]) :actual sha256}

                                (not can-be-present?)
                                (if (seq acked)
                                  {:type :visible-after-delete-marker :key key :sha256 sha256}
                                  {:type :phantom-current-object :key key :sha256 sha256})

                                (and (not unknown-info-put?) (not (contains? valid-shas sha256)))
                                {:type :current-payload-corruption
                                 :key key
                                 :expected valid-shas
                                 :actual sha256})
                              (when-not can-be-absent?
                                {:type :lost-current-version
                                 :key key
                                 :candidates (mapv #(select-keys % [:f :type]) put-cands)}))]]
              err)

            cross-node-current-errors
            (for [[k ops] (group-by #(get-in % [:value :key]) final-gets)
                  :let [obs (set (map #(select-keys (:value %) [:found? :sha256 :version-id]) ops))]
                  :when (> (count obs) 1)]
              {:type :cross-node-current-version-divergence :key k :observations (vec obs)})

            final-list-errors
            (for [op final-lists
                  :let [allowed-absent? (fn [id]
                                          (some #(< (:start %) (:index op)) (get deletes-by-version id)))
                        raw-versions (or (get-in op [:value :versions]) [])
                        raw-markers (or (get-in op [:value :delete-markers]) [])
                        ver-counts (frequencies (map (juxt :key :version-id) raw-versions))
                        marker-counts (frequencies (map (juxt :key :version-id) raw-markers))
                        listed-versions (set (keys ver-counts))
                        listed-markers (set (keys marker-counts))
                        all-entries (concat raw-versions raw-markers)
                        has-latest-flag? (some #(contains? % :latest?) all-entries)
                        dup-entries (concat
                                     (for [[[k vid] n] ver-counts :when (> n 1)]
                                       {:type :duplicate-version-in-listing :key k :version-id vid :count n})
                                     (for [[[k vid] n] marker-counts :when (> n 1)]
                                       {:type :duplicate-delete-marker-in-listing :key k :version-id vid :count n}))
                        latest-errors (when has-latest-flag?
                                        (for [[k entries] (group-by :key all-entries)
                                              :let [latest-n (count (filter :latest? entries))]
                                              :when (not= 1 latest-n)]
                                          {:type :invalid-is-latest-count :key k :latest-count latest-n}))
                        resurrected-in-list (for [[k vid :as id] (set/union listed-versions listed-markers)
                                                  :when (absent-before? id op)]
                                              {:type :deleted-version-in-final-listing :key k :version-id vid})]
                  err (concat
                       dup-entries
                       latest-errors
                       resurrected-in-list
                       (for [[[k vid] _] known-versions
                             :when (and (not (allowed-absent? [k vid]))
                                        (not (contains? listed-versions [k vid])))]
                         {:type :version-missing-from-final-listing
                          :key k :version-id vid})
                       (for [[k vid] known-markers
                             :when (and (not (blank-version-id? vid))
                                        (not (allowed-absent? [k vid]))
                                        (not (contains? listed-markers [k vid])))]
                         {:type :delete-marker-missing-from-final-listing
                          :key k :version-id vid}))]
              err)

            cross-node-list-errors
            (when (> (count final-lists) 1)
              (let [sets (mapv (fn [op]
                                 {:versions (set (map (juxt :key :version-id) (get-in op [:value :versions])))
                                  :markers (set (map (juxt :key :version-id) (get-in op [:value :delete-markers])))})
                               final-lists)]
                (when-not (apply = sets)
                  [{:type :cross-node-version-list-divergence :snapshots (count sets)}])))

            errors (vec (concat duplicate-vid-errors
                                missing-vid-errors
                                (remove nil? get-version-errors)
                                (remove nil? current-errors)
                                cross-node-current-errors
                                final-list-errors
                                cross-node-list-errors))
            has-writes? (or (seq known-versions) (seq known-markers))]
        {:valid? (cond
                   (seq errors) false
                   (not has-writes?) :unknown
                   (empty? final-lists) :unknown
                   :else true)
         :acknowledged-versions (count known-versions)
         :acknowledged-delete-markers (count known-markers)
         :deleted-versions (count del-versions)
         :final-list-checks (count final-lists)
         :errors errors}))))

(defn if-match-marker-checker
  "Require every endpoint to verify the same pre-fault delete marker after recovery."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [probes (filter #(#{:seed-if-match-marker :verify-if-match-marker} (:f %)) history)
            failures (->> probes (filter #(= :fail (:type %)))
                          (mapv #(select-keys % [:f :node :error])))
            verified (->> probes
                          (filter #(and (= :verify-if-match-marker (:f %)) (= :ok (:type %))))
                          (map :node) set)
            nodes (set (:nodes test))]
        {:valid? (cond
                   (seq failures) false
                   (and (seq nodes) (= nodes verified)) true
                   :else :unknown)
         :verified-nodes verified
         :failures failures}))))

(defn large-range-versions-checker
  "Requires exact reads of both acknowledged version ranges on every recovered endpoint."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [probes (filter #(#{:seed-large-range-versions :verify-large-range-versions} (:f %)) history)
            failures (->> probes (filter #(= :fail (:type %)))
                          (mapv #(select-keys % [:f :node :error])))
            seed (first (filter #(and (= :seed-large-range-versions (:f %)) (= :ok (:type %))) probes))
            recovery (when seed
                       (if (empty? (:faults test))
                         seed
                         (last (filter #(and (= :nemesis (:process %)) (= :info (:type %))
                                             (= :wait-cluster-ready (:f %)) (= :all-nodes-ready (:value %))
                                             (nil? (:exception %)) (< (:index seed) (:index %)))
                                       history))))
            verified (when recovery
                       (into #{} (comp (filter #(< (:index recovery) (:start %))) (map :node))
                             (paired-ok-ops history #{:verify-large-range-versions})))
            nodes (set (:nodes test))]
        {:valid? (cond
                   (seq failures) false
                   (and (seq nodes) (= nodes verified)) true
                   :else :unknown)
         :verified-nodes verified
         :failures failures}))))

(defn conditional-write-checker
  "Fails the run when a conditional write is rejected as NotImplemented.

  Knossos and Elle ignore :fail operations. A server (or client) that rejects
  every If-Match / If-None-Match request would otherwise produce a vacuous pass
  on unconditional reads and writes."
  [f]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [unsupported
            (for [op history
                  :when (and (= f (:f op)) (= :fail (:type op)))
                  :let [err (:error op)]
                  :when (and (sequential? err)
                             (or (= 501 (second err))
                                 (= "NotImplemented" (nth err 2 nil))))]
              {:index (:index op)
               :f (:f op)
               :error err})]
        {:valid? (empty? unsupported)
         :unsupported-conditional-writes (count unsupported)
         :errors (vec (take 8 unsupported))}))))

;; ---------------------------------------------------------------------------
;; 4. Multipart Upload All-or-Nothing Atomicity Checker
;; ---------------------------------------------------------------------------

(defn multipart-http10-etag-checker
  "Require an exact HTTP/1.0 UploadPart ETag round-trip through every coordinator."
  [nodes]
  (reify checker/Checker
    (check [_ _ history _]
      (let [observations (filter #(and (= :verify-http1-etag (:f %)) (not= :invoke (:type %))) history)
            successes (set (for [{:keys [type value]} observations
                                 :when (and (= :ok type) (some #{(:peer value)} nodes)
                                            (not= (:node value) (:peer value)))]
                             (:node value)))
            missing (set/difference (set nodes) successes)
            failures (vec (remove #(= :ok (:type %)) observations))]
        {:valid? (and (empty? missing) (empty? failures))
         :missing-nodes missing
         :failures failures}))))

(defn- multipart-operations
  "Return successful reads, possible completes, and aborted uploads with their invocation indexes."
  [history]
  (let [[completed open]
        (reduce (fn [[completed open] {:keys [f process type index] :as op}]
                  (if-not (#{:complete-multipart :abort-multipart :get-object :final-get} f)
                    [completed open]
                    (case type
                      :invoke [completed (assoc open process (assoc op :start index))]
                      (:ok :info :fail)
                      [(cond-> completed
                         (or (= :ok type)
                             (and (= :info type) (= :complete-multipart f)))
                         (conj (assoc op :start (get-in open [process :start] index))))
                       (dissoc open process)])))
                [[] {}]
                history)]
    (into completed (filter #(= :complete-multipart (:f %))) (vals open))))

(def ^:private default-boot-readiness-ms 15000)

(def ^:private multipart-quorum-fault-pairs
  {:start-partition :stop-partition
   :start-asymmetric-partition :stop-asymmetric-partition
   :crash-all :restart-all
   :start-packet :stop-packet
   :fill-disk :clear-disk-full
   :slow-disk :restore-slow-disk
   :corrupt-shard :heal-bitrot
   :inject-silent-bitrot :check-silent-bitrot
   :upgrade-node :restore-rolling-upgrade
   :rollback-node :restore-rolling-upgrade
   :swap-donor-shard :restore-donor-shard
   :start-slow-lock-peer :stop-slow-lock-peer
   :isolate-stale-node :rejoin-stale-node
   :start-site-wan-partition :stop-site-wan-partition
   :start-site-wan-clog :stop-site-wan-clog})

(def ^:private multipart-quorum-fault-stops
  (reduce-kv (fn [acc start-f stop-f]
               (update acc stop-f (fnil conj #{}) start-f))
             {}
             multipart-quorum-fault-pairs))

(def ^:private multipart-node-outage-faults
  {:kill   {:kind :start :state-key :killed :inflight-key :shutting-down :pending-key :pending-kills  :node-status :killed  :majority :kill-majority  :boot? false}
   :start  {:kind :stop  :state-key :killed :inflight-key :shutting-down :pending-key :pending-kills  :node-status :started :majority :kill-majority  :boot? true}
   :pause  {:kind :start :state-key :paused :inflight-key :pausing       :pending-key :pending-pauses :node-status :paused  :majority :pause-majority :boot? false}
   :resume {:kind :stop  :state-key :paused :inflight-key :pausing       :pending-key :pending-pauses :node-status :resumed :majority :pause-majority :boot? false}})

(defn- op-coordinator
  [op]
  (or (:coordinator op)
      (:node op)
      (get-in op [:value :coordinator])
      (get-in op [:value :node])))

(defn- multipart-topology-tolerance
  [test]
  (let [spec (or (get topo/topologies (:topology test))
                 (when (and (number? (:nodes test)) (number? (:drives-per-node test)))
                   (topo/topology-spec :custom (:nodes test) (:drives-per-node test) ""))
                 (:4x4 topo/topologies))
        set-size (:set-size spec)
        required-quorum (max (:write-quorum spec) (:read-quorum spec))
        site-nodes (or (:nodes-per-site spec) (:nodes spec))
        pools (long (max 1 (or (:pools test) 1)))
        cluster-nodes (cond
                        (and (sequential? (:nodes test)) (seq (:nodes test)))
                        (count (distinct (:nodes test)))

                        (number? (:nodes test))
                        (long (:nodes test))

                        (:dual-site? spec)
                        (:nodes spec)

                        :else
                        (* (:nodes spec) pools))
        per-node-per-set (max 1 (quot (+ set-size site-nodes -1) site-nodes))
        max-drive-faults (max 0 (- set-size required-quorum))
        max-node-faults (min (:max-tolerable-node-faults spec)
                             (max 0 (- site-nodes (:lock-quorum spec))))]
    {:site-nodes site-nodes
     :cluster-nodes cluster-nodes
     :per-node-per-set per-node-per-set
     :max-drive-faults max-drive-faults
     :max-node-faults max-node-faults}))

(defn- node-outage-target-bound
  "Worst-case node count selected by `jepsen.nemesis.combined/db-nodes` for
  a symbolic target spec on `cluster-nodes`."
  [value {:keys [cluster-nodes]}]
  (case value
    :one 1
    :minority (quot (long cluster-nodes) 2)
    :minority-third (quot (max 0 (dec (long cluster-nodes))) 3)
    nil))

(defn- pair-nemesis-targets
  "Map each non-completion nemesis `:kill`/`:pause`/`:start`/`:resume` index to
  the target node set reported by its matching completion map, when present."
  [history]
  (first
   (reduce (fn [[paired open] [pos {:keys [process f value exception]}]]
             (if-not (and (= :nemesis process)
                          (contains? multipart-node-outage-faults f))
               [paired open]
               (let [{:keys [node-status]} (get multipart-node-outage-faults f)]
                 (cond
                   exception
                   [paired (dissoc open f)]

                   (map? value)
                   (let [targets (into #{} (for [[n st] value :when (= node-status st)] n))]
                     [(if-let [inv-pos (get open f)]
                        (assoc paired inv-pos targets)
                        paired)
                      (dissoc open f)])

                   :else
                   [paired (assoc open f pos)]))))
           [{} {}]
           (map-indexed vector history))))

(defn- advance-node-outage-fault
  [state pos op tolerance paired-targets
   {:keys [kind state-key inflight-key pending-key node-status majority boot?]}]
  (let [{:keys [value exception time]} op
        paired? (contains? paired-targets pos)]
    (case kind
      :start
      (cond
        exception
        (-> state
            (assoc inflight-key #{})
            (assoc pending-key 0)
            (update :quorum-faults disj majority))

        (map? value)
        (let [targets (into #{} (for [[n st] value :when (= node-status st)] n))]
          (-> state
              (assoc inflight-key #{})
              (assoc pending-key 0)
              (update :quorum-faults disj majority)
              (update state-key into targets)
              (update :booting #(apply dissoc % targets))))

        paired?
        (let [targets (get paired-targets pos)
              bound (node-outage-target-bound value tolerance)
              bounded-target? (or (sequential? value)
                                  (set? value)
                                  (and (some? bound)
                                       (<= bound (:max-node-faults tolerance))))]
          (cond-> (-> state
                      (update inflight-key into targets)
                      (update :booting #(apply dissoc % targets)))
            (not bounded-target?) (update :quorum-faults conj majority)))

        (or (sequential? value) (set? value))
        (-> state
            (update inflight-key into value)
            (update :booting #(apply dissoc % value)))

        (some? (node-outage-target-bound value tolerance))
        (let [bound (node-outage-target-bound value tolerance)]
          (if (<= bound (:max-node-faults tolerance))
            (update state pending-key (fnil + 0) bound)
            (update state :quorum-faults conj majority)))

        :else
        (update state :quorum-faults conj majority))

      :stop
      (cond
        exception state

        (map? value)
        (let [recovered (into #{} (for [[n st] value :when (= node-status st)] n))
              newly-booting (if boot? (set/intersection (:killed state) recovered) #{})]
          (cond-> (-> state
                      (assoc inflight-key #{})
                      (assoc pending-key 0)
                      (update :quorum-faults disj majority)
                      (update state-key #(apply disj % recovered)))
            (seq newly-booting) (update :booting merge (zipmap newly-booting (repeat time)))))

        (and (not paired?) (or (sequential? value) (set? value)))
        (let [recovered (set value)
              newly-booting (if boot? (set/intersection (:killed state) recovered) #{})]
          (cond-> (-> state
                      (assoc inflight-key #{})
                      (assoc pending-key 0)
                      (update :quorum-faults disj majority)
                      (update state-key #(apply disj % recovered)))
            (seq newly-booting) (update :booting merge (zipmap newly-booting (repeat time)))))

        :else state))))

(defn- advance-multipart-fault-state
  [state pos op tolerance paired-targets has-clock-offsets?]
  (let [{:keys [f value process type exception time]} op]
    (if-let [outage-spec (get multipart-node-outage-faults f)]
      (advance-node-outage-fault state pos op tolerance paired-targets outage-spec)
      (cond
        (#{:fail-drive :readonly-drive} f)
        (cond
          exception
          (update state :pending-drives #(max 0 (dec (or % 0))))

          (and (map? value) (:node value))
          (-> state
              (update :pending-drives #(max 0 (dec (or % 0))))
              (update :drives conj [(:node value) (:dir value)]))

          :else
          (update state :pending-drives (fnil inc 0)))

        (#{:restore-drive :restore-readonly-drive} f)
        (cond
          (sequential? value)
          (-> state
              (assoc :pending-drives 0)
              (update :drives #(apply disj % value)))

          (or (some? value) (not= :nemesis process))
          (-> state
              (assoc :pending-drives 0)
              (assoc :drives #{}))

          :else state)

        (= :crash-all f)
        (cond-> (update state :quorum-faults conj :crash-all)
          (map? value)
          (-> (update :killed into (for [[n st] value :when (= :killed st)] n))
              (update :booting #(apply dissoc % (keys value)))))

        (= :restart-all f)
        (if (or (map? value) (not= :nemesis process))
          (let [started (if (map? value)
                          (into #{} (for [[n st] value :when (= :started st)] n))
                          (:killed state))
                newly-booting (set/intersection (:killed state) started)]
            (cond-> (-> state
                        (update :quorum-faults disj :crash-all)
                        (update :killed #(apply disj % started)))
              (seq newly-booting) (update :booting merge (zipmap newly-booting (repeat time)))))
          state)

        (= :wait-cluster-ready f)
        (if (= :all-nodes-ready value)
          (assoc state :booting {})
          state)

        (#{:bump-clock :strobe-clock} f)
        (if (and (map? value) (not exception))
          (update state :clock-skewed-nodes into (keys value))
          state)

        (= :reset-clock f)
        (if (and (not exception)
                 (or (contains? op :clock-offsets)
                     (not= :nemesis process)
                     (not has-clock-offsets?)))
          (if (sequential? value)
            (update state :clock-skewed-nodes #(apply disj % value))
            (assoc state :clock-skewed-nodes #{}))
          state)

        (= :jump-clock f)
        (cond
          exception
          (assoc state :clock-jump-pending? false)

          (map? value)
          (cond-> (assoc state :clock-jump-pending? false)
            (:node value) (update :clock-skewed-nodes conj (:node value))
            (sequential? (:nodes value)) (update :clock-skewed-nodes into (:nodes value)))

          :else
          (assoc state :clock-jump-pending? true))

        (= :restore-clock-jump f)
        (cond
          (sequential? value)
          (-> state
              (assoc :clock-jump-pending? false)
              (update :clock-skewed-nodes #(apply disj % value)))

          (or (some? value) (not= :nemesis process))
          (-> state
              (assoc :clock-jump-pending? false)
              (assoc :clock-skewed-nodes #{}))

          :else state)

        (contains? multipart-quorum-fault-pairs f)
        (update state :quorum-faults conj f)

        (contains? multipart-quorum-fault-stops f)
        (if (or (some? value) (not= :nemesis process))
          (update state :quorum-faults #(apply disj % (get multipart-quorum-fault-stops f)))
          state)

        (and (not= :nemesis process) (= :ok type))
        (if-let [coord (op-coordinator op)]
          (update state :booting dissoc coord)
          state)

        :else state))))

(defn- advance-degraded-evidence
  "An injection request may disrupt a client before it completes. Only a
  confirmed outage counts toward coverage, and only until recovery begins."
  [state {:keys [f value process type exception error] :as op}]
  (cond
    (and (= :nemesis process) (#{:start :restart-all} f))
    (assoc state :verified-kills #{})

    (and (= :nemesis process) (#{:restore-drive :restore-readonly-drive} f))
    (assoc state :verified-drives #{})

    (and (= :nemesis process) (= :wait-cluster-ready f) (= :all-nodes-ready value))
    (assoc state :verified-kills #{})

    (and (= :nemesis process) (= :info type) (map? value) (not exception) (not error))
    (case f
      :kill (update state :verified-kills into (for [[n status] value :when (= :killed status)] n))
      (:fail-drive :readonly-drive)
      (if (and (:node value) (:dir value))
        (update state :verified-drives conj (:node value))
        state)
      state)

    (and (not= :nemesis process) (= :ok type))
    (update state :verified-kills disj (op-coordinator op))

    :else state))

(defn- multipart-fault-timeline
  "Build a per-index fault snapshot vector for `history`."
  [test history]
  (let [tolerance (multipart-topology-tolerance test)
        paired-targets (pair-nemesis-targets history)
        has-clock-offsets? (boolean (some #(and (= :reset-clock (:f %))
                                                (contains? % :clock-offsets))
                                          history))
        init-state {:killed #{}
                    :verified-kills #{}
                    :verified-drives #{}
                    :paused #{}
                    :shutting-down #{}
                    :pausing #{}
                    :booting {}
                    :pending-kills 0
                    :pending-pauses 0
                    :drives #{}
                    :pending-drives 0
                    :quorum-faults #{}
                    :clock-skewed-nodes #{}
                    :clock-jump-pending? false}]
    (loop [pos 0
           ops (seq history)
           state init-state
           timeline (transient [])]
      (if-let [op (first ops)]
        (let [state' (-> state
                         (advance-multipart-fault-state pos op tolerance paired-targets has-clock-offsets?)
                         (advance-degraded-evidence op))
              confirmed-unavailable (set/union (:killed state') (:paused state'))
              confirmed-degraded (set/union (:verified-kills state') (:verified-drives state'))
              inflight-unavailable (set/union (:shutting-down state') (:pausing state'))
              pause-active? (boolean (or (seq (:paused state'))
                                         (seq (:pausing state'))
                                         (pos? (:pending-pauses state'))))]
          (recur (inc pos)
                 (next ops)
                 state'
                 (conj! timeline {:time (:time op)
                                  :confirmed-unavailable confirmed-unavailable
                                  :confirmed-degraded confirmed-degraded
                                  :inflight-unavailable inflight-unavailable
                                  :pause-active? pause-active?
                                  :booting (:booting state')
                                  :pending-nodes (+ (:pending-kills state') (:pending-pauses state'))
                                  :drives (:drives state')
                                  :pending-drives (:pending-drives state')
                                  :quorum-faults (:quorum-faults state')
                                  :clock-skew-active? (boolean (or (:clock-jump-pending? state')
                                                                   (seq (:clock-skewed-nodes state'))))})))
        (persistent! timeline)))))

(defn- active-booting-nodes
  [snap check-time boot-window-ns]
  (into #{}
        (keep (fn [[node boot-t]]
                (when (or (nil? boot-t)
                          (nil? check-time)
                          (< (- (long check-time) (long boot-t)) (long boot-window-ns)))
                  node)))
        (:booting snap)))

(defn- snapshot-within-tolerance?
  [snap {:keys [per-node-per-set max-drive-faults max-node-faults]} check-time boot-window-ns]
  (let [booting (active-booting-nodes snap check-time boot-window-ns)
        unavailable-nodes (set/union (:confirmed-unavailable snap)
                                     (:inflight-unavailable snap)
                                     booting)
        total-nodes (+ (count unavailable-nodes) (:pending-nodes snap))
        remaining-drives (count (remove #(contains? unavailable-nodes (first %)) (:drives snap)))
        total-drives (+ (* total-nodes per-node-per-set)
                        remaining-drives
                        (:pending-drives snap))]
    (and (empty? (:quorum-faults snap))
         (<= total-nodes max-node-faults)
         (<= total-drives max-drive-faults))))

(defn- snapshot-coordinator-unavailable?
  [snap coordinator check-time boot-window-ns]
  (boolean
   (and coordinator
        (or (contains? (:confirmed-unavailable snap) coordinator)
            (contains? (:inflight-unavailable snap) coordinator)
            (contains? (active-booting-nodes snap check-time boot-window-ns) coordinator)))))

(defn- timeline-time-bounds
  "Compute per-index monotonic effective timestamps (`eff-times`) and the
  effective timestamp of the next non-nil entry (`next-eff-times`, or
  `Long/MAX_VALUE` when none follows)."
  [timeline]
  (let [total (count timeline)
        eff-vec (persistent!
                 (first
                  (reduce (fn [[acc max-t] snap]
                            (if-let [t (:time snap)]
                              (let [t' (long t)
                                    eff (if (some? max-t) (max (long max-t) t') t')]
                                [(conj! acc eff) eff])
                              [(conj! acc nil) max-t]))
                          [(transient []) nil]
                          timeline)))
        next-rev (persistent!
                  (first
                   (reduce (fn [[acc next-t] i]
                             (let [eff (nth eff-vec i)]
                               [(conj! acc next-t)
                                (if (some? eff) eff next-t)]))
                           [(transient []) Long/MAX_VALUE]
                           (range (dec total) -1 -1))))]
    {:eff-times eff-vec
     :next-eff-times (vec (rseq next-rev))}))

(defn- timeline-window-for-nanos
  "Return the sub-slice of `timeline` within `[start-pos, end-pos]` whose
  monotonic effective interval overlaps `[t-start, t-end]`."
  [timeline {:keys [eff-times next-eff-times]} start-pos end-pos t-start t-end]
  (let [op-window (subvec timeline start-pos (inc end-pos))]
    (if (or (nil? t-start)
            (nil? t-end)
            (some #(nil? (:time %)) op-window))
      op-window
      (let [lo (min (long t-start) (long t-end))
            hi (max (long t-start) (long t-end))]
        (vec
         (for [i (range start-pos (inc end-pos))
               :let [snap (nth timeline i)
                     raw-t (long (:time snap))
                     eff-t (long (nth eff-times i))
                     start-t (min raw-t eff-t)
                     end-t (long (nth next-eff-times i))]
               :when (cond
                       (= start-t end-t) (<= lo start-t hi)
                       (< lo hi)         (and (< start-t hi) (> end-t lo))
                       :else             (and (<= start-t lo)
                                              (or (> end-t lo) (= end-t Long/MAX_VALUE))))]
           snap))))))

(defn- multipart-list-parts-ops
  "Return completed `:complete-multipart` and `:abort-multipart` ops with their vector bounds."
  [history]
  (first
   (reduce (fn [[completed open] [pos {:keys [f process type] :as op}]]
             (if-not (#{:complete-multipart :abort-multipart} f)
               [completed open]
               (case type
                 :invoke [completed (assoc open process pos)]
                 (:ok :info :fail)
                 [(conj completed {:op op
                                   :start-pos (get open process pos)
                                   :end-pos pos})
                  (dissoc open process)]
                 [completed open])))
           [[] {}]
           (map-indexed vector history))))

(defn- multipart-error-parts
  [err]
  (when (vector? err)
    (if (= :multipart-before-complete (first err))
      {:class (nth err 1 nil)
       :status (nth err 2 nil)
       :code (nth err 3 nil)
       :message (nth err 4 nil)}
      {:class (first err)
       :status (nth err 1 nil)
       :code (nth err 2 nil)
       :message (nth err 3 nil)})))

(defn- inspect-multipart-list-parts
  [test history]
  (let [tolerance (multipart-topology-tolerance test)
        boot-window-ns (long (* 1000000 (long (or (:boot-readiness-ms test) default-boot-readiness-ms))))
        timeline (multipart-fault-timeline test history)
        time-bounds (timeline-time-bounds timeline)
        configured (when (sequential? (:nodes test)) (set (:nodes test)))
        tracked (multipart-list-parts-ops history)]
    (reduce (fn [acc {:keys [op start-pos end-pos]}]
              (let [v (:value op)
                    stage (:stage op)
                    empty-start (or (:empty-list-parts-start-nanos v) (:empty-list-parts-start-nanos op))
                    empty-end (or (:empty-list-parts-end-nanos v) (:empty-list-parts-end-nanos op))
                    first-start (or (:first-part-list-parts-start-nanos v) (:first-part-list-parts-start-nanos op))
                    first-end (or (:first-part-list-parts-end-nanos v) (:first-part-list-parts-end-nanos op))
                    [stage-start stage-end] (case stage
                                              :empty-list-parts [empty-start empty-end]
                                              :first-part-list-parts [first-start first-end]
                                              [nil nil])
                    op-window (subvec timeline start-pos (inc end-pos))
                    stage-window (if (and stage-start stage-end)
                                   (let [w (timeline-window-for-nanos timeline time-bounds start-pos end-pos stage-start stage-end)]
                                     (if (seq w) w op-window))
                                   op-window)
                    empty-window (if (and empty-start empty-end)
                                   (timeline-window-for-nanos timeline time-bounds start-pos end-pos empty-start empty-end)
                                   op-window)
                    coordinator (op-coordinator op)
                    idx (:index op end-pos)
                    key (:key v)]
                (cond
                  (and (#{:fail :info} (:type op))
                       (#{:empty-list-parts :first-part-list-parts} stage))
                  (let [{:keys [class status code message]} (multipart-error-parts (:error op))
                        service-unavailable? (or (= 503 status)
                                                 (contains? #{"ServiceUnavailable" "SlowDown"} code))
                        client-assertion? (= "ExceptionInfo" code)
                        timeout-error? (or (#{408 504} status)
                                           (contains? #{"RequestTimeout" "GatewayTimeout"
                                                        "ApiCallTimeoutException" "ApiCallAttemptTimeoutException"
                                                        "SocketTimeoutException" "TimeoutException"}
                                                      code)
                                           (and (nil? status)
                                                (= :indeterminate class)
                                                (re-find #"(?i)\b(?:timed out|timeout)\b" (str message))))
                        clock-skew-error? (and (= 403 status) (= "RequestTimeTooSkewed" code))
                        clock-skew-active? (boolean (some :clock-skew-active? stage-window))
                        pause-active? (boolean (some :pause-active? stage-window))
                        ref-time (fn [snap]
                                   (if (and stage-start (:time snap))
                                     (max (long stage-start) (long (:time snap)))
                                     (or (:time snap) stage-end (:time op))))
                        within-tolerance? (and (seq stage-window)
                                               (every? #(snapshot-within-tolerance? % tolerance (ref-time %) boot-window-ns)
                                                       stage-window))
                        coordinator-down? (boolean (some #(snapshot-coordinator-unavailable? % coordinator (ref-time %) boot-window-ns)
                                                         stage-window))
                        degraded (apply set/union (map :confirmed-degraded stage-window))]
                    (cond
                      client-assertion?
                      (update acc :errors conj
                              {:type (if (= :empty-list-parts stage)
                                       :unexpected-nonempty-list-parts
                                       :first-part-list-parts-mismatch)
                               :key key :index idx :coordinator coordinator
                               :error (:error op)})

                      (and clock-skew-error? clock-skew-active?)
                      acc

                      ;; SIGSTOP (:pause/:pausing) stalls RemoteDisk::list_dir until RPC/client timeout
                      ;; (DiskError::Timeout is non-ignored); keep strict #10678 checks on :kill/:drive.
                      (and pause-active? (or service-unavailable? timeout-error?))
                      acc

                      (and within-tolerance? (not coordinator-down?))
                      (update acc :errors conj
                              {:type (cond
                                       (and (= :empty-list-parts stage) (pos? (count degraded)) service-unavailable?)
                                       :degraded-empty-list-parts-503

                                       (and (= :empty-list-parts stage) service-unavailable?)
                                       :empty-list-parts-503

                                       (= :empty-list-parts stage)
                                       :empty-list-parts-failed

                                       :else :first-part-list-parts-failed)
                               :key key :index idx :coordinator coordinator
                               :status status :code code
                               :degraded-nodes (vec (sort degraded))})

                      :else acc))

                  (= :ok (:type op))
                  (let [empty-cnt (:empty-parts-count v)
                        first-cnt (:first-part-list-count v)
                        ref-time (fn [snap]
                                   (if (and empty-start (:time snap))
                                     (max (long empty-start) (long (:time snap)))
                                     (or (:time snap) empty-end (:time op))))
                        degraded-empty-ok? (and (= 0 empty-cnt)
                                                (= 1 first-cnt)
                                                coordinator
                                                (or (nil? configured) (contains? configured coordinator))
                                                (< start-pos end-pos)
                                                (seq empty-window)
                                                (every? (fn [snap]
                                                          (let [t (ref-time snap)]
                                                            (and (snapshot-within-tolerance? snap tolerance t boot-window-ns)
                                                                 (seq (:confirmed-degraded snap))
                                                                 (or (nil? configured)
                                                                     (set/subset? (:confirmed-degraded snap) configured))
                                                                 (not (snapshot-coordinator-unavailable? snap coordinator t boot-window-ns)))))
                                                        empty-window))
                        acc' (cond-> acc
                               (= 0 empty-cnt) (update :empty-list-parts-ok inc)
                               (= 1 first-cnt) (update :first-part-list-parts-ok inc)
                               degraded-empty-ok? (update :degraded-empty-list-parts-ok inc))]
                    (cond-> acc'
                      (and (some? empty-cnt) (not (zero? empty-cnt)))
                      (update :errors conj {:type :unexpected-nonempty-list-parts
                                            :key key :index idx :count empty-cnt})

                      (and (some? first-cnt) (not= 1 first-cnt))
                      (update :errors conj {:type :first-part-list-parts-mismatch
                                            :key key :index idx :count first-cnt})))

                  :else acc)))
            {:errors []
             :empty-list-parts-ok 0
             :degraded-empty-list-parts-ok 0
             :first-part-list-parts-ok 0}
            tracked)))

(defn multipart-checker
  "Verifies that reads expose only complete assemblies submitted for the same
  key, never expose an explicitly aborted upload, never return stale assemblies
  superseded before the read began, agree across all nodes post-heal, and
  keep ListParts available on empty and single-part uploads under tolerated faults."
  ([] (multipart-checker {}))
  ([{:keys [require-degraded-empty-list-parts?] :or {require-degraded-empty-list-parts? false}}]
   (reify checker/Checker
     (check [_ test history _opts]
       (let [ops (multipart-operations history)
             completes (group-by :key (for [{:keys [f type index start value]} ops
                                            :when (= :complete-multipart f)]
                                        {:key (:key value)
                                         :sha256 (:expected-sha256 value)
                                         :start start
                                         :ack (when (= :ok type) index)}))
             aborted-shas (reduce (fn [acc {:keys [f value]}]
                                    (if (and (= :abort-multipart f) (:expected-sha256 value))
                                      (update acc (:key value) (fnil conj #{}) (:expected-sha256 value))
                                      acc))
                                  {}
                                  ops)
             by-assembly (into {} (for [[key uploads] completes]
                                    [key (group-by :sha256 uploads)]))
             ack-bounds (into {} (for [[key uploads] completes
                                       :let [acked (filter :ack uploads)]
                                       :when (seq acked)]
                                   [key {:acked acked
                                         :first-ack (apply min (map :ack acked))
                                         :last-start (apply max (map :start acked))}]))
             reads (filter #(#{:get-object :final-get} (:f %)) ops)
             final-gets (filter #(= :final-get (:f %)) reads)
             final-keys (set (map #(get-in % [:value :key]) final-gets))
             missing-keys (vec (sort (remove final-keys (keys ack-bounds))))
             read-errors
             (for [{:keys [f index value start]} reads
                   :let [{:keys [key found? sha256]} value
                         {:keys [acked first-ack last-start]} (get ack-bounds key)
                         ;; Real-time freshness bound: even for mid-run :get-object,
                         ;; any acknowledged complete finishing strictly before this
                         ;; read started rules out assemblies that finished earlier.
                         prior-acked (filter #(< (:ack %) start) acked)
                         cutoff (if (= :final-get f)
                                  last-start
                                  (when (seq prior-acked)
                                    (apply max (map :start prior-acked))))
                         visible? (fn [{:keys [start ack]}]
                                    (and (< start index)
                                         (or (nil? cutoff) (nil? ack) (>= ack cutoff))))
                         aborted-hit? (and found?
                                           (contains? (get aborted-shas key) sha256)
                                           (not-any? visible? (get-in by-assembly [key sha256])))
                         error (cond
                                 (and first-ack (< first-ack start) (not found?))
                                 :lost-completed-multipart

                                 aborted-hit?
                                 :aborted-multipart-visible

                                 (and found? (not-any? visible? (get-in by-assembly [key sha256])))
                                 (cond
                                   (= :final-get f) :stale-or-corrupt-final-multipart
                                   (and cutoff (some #(< (:start %) index) (get-in by-assembly [key sha256])))
                                   :stale-multipart-read
                                   :else :partial-or-corrupt-multipart-read))]
                   :when error]
               {:type error :key key :index index
                :expected-sha256s (into #{} (comp (filter visible?) (map :sha256))
                                        (get completes key))
                :actual-sha256 sha256})
             cross-node-errors
             (for [[k ops'] (group-by #(get-in % [:value :key]) final-gets)
                   :let [obs (set (map #(select-keys (:value %) [:found? :sha256]) ops'))]
                   :when (> (count obs) 1)]
               {:type :cross-node-multipart-divergence :key k :observations (vec obs)})
             list-parts-audit (inspect-multipart-list-parts test history)
             errors (vec (concat read-errors cross-node-errors (:errors list-parts-audit)))]
         {:valid? (cond
                    (seq errors) false
                    (or (empty? ack-bounds)
                        (seq missing-keys)
                        (and require-degraded-empty-list-parts?
                             (zero? (:degraded-empty-list-parts-ok list-parts-audit)))) :unknown
                    :else true)
          :completed-keys (count ack-bounds)
          :aborted-uploads (reduce + 0 (map count (vals aborted-shas)))
          :final-gets (count final-gets)
          :missing-final-gets missing-keys
          :empty-list-parts-ok (:empty-list-parts-ok list-parts-audit)
          :degraded-empty-list-parts-ok (:degraded-empty-list-parts-ok list-parts-audit)
          :first-part-list-parts-ok (:first-part-list-parts-ok list-parts-audit)
          :errors errors})))))

;; ---------------------------------------------------------------------------
;; 5. Read-After-Write & ListObjectsV2 Convergence Checker
;; ---------------------------------------------------------------------------

(defn- track-put-fates
  "Track per-key PUT reachability with an in-flight reference counter so one
  concurrent `:fail` PUT never masks another still-in-flight PUT on the same key."
  [history]
  (reduce (fn [acc {:keys [f type value]}]
            (if-not (and (= :put f) (some? (:key value)))
              acc
              (let [k (:key value)
                    cur (get acc k {:possible? false :inflight 0 :rejected? false})]
                (assoc acc k
                       (case type
                         :invoke (update cur :inflight inc)
                         (:ok :info) (-> cur
                                         (assoc :possible? true)
                                         (update :inflight #(max 0 (dec %))))
                         :fail (-> cur
                                   (assoc :rejected? true)
                                   (update :inflight #(max 0 (dec %))))
                         cur)))))
          {}
          history))

(defn list-consistency-checker
  "Verifies S3 ListObjectsV2 completeness, cross-node convergence, and zero-phantom invariants:
    1. Every acknowledged live key MUST appear in every final post-heal ListObjectsV2 result.
    2. Every key returned in ListObjectsV2 MUST have been written (no phantom or definite-failed keys).
    3. Every key acknowledged deleted (and never re-PUT) MUST NOT appear in final ListObjectsV2.
    4. Each listed key appears once across the final paginated response.
    5. All cluster nodes return the exact same final key set post-heal.
    6. Missing final evidence from any configured node or zero tracked mutations yields `:unknown`."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [write-fates (track-put-fates history)
            by-key-intervals (mutation-intervals history #{:put :delete})
            final-lists (filter #(and (= :ok (:type %)) (= :final-list (:f %))
                                      (sequential? (:value %))) history)
            expected-nodes (into #{} (map topo/node-name) (:nodes test))
            observed-nodes (into #{} (keep #(some-> (:node %) topo/node-name)) final-lists)
            missing-nodes (set/difference expected-nodes observed-nodes)
            per-list-errors
            (for [op final-lists
                  :let [listed-counts (frequencies (map :key (:value op)))
                        listed-keys (set (keys listed-counts))
                        duplicates (for [[k n] listed-counts :when (> n 1)]
                                     {:type :duplicate-listed-key :key k :count n})
                        missing (for [[k intervals] by-key-intervals
                                      :let [{:keys [acked candidates]} (terminal-candidates intervals)
                                            can-be-absent? (or (empty? acked)
                                                               (some #(= :delete (:f %)) candidates))]
                                      :when (and (not can-be-absent?)
                                                 (not (contains? listed-keys k)))]
                                  {:type :missing-committed-key :key k})
                        resurrected (for [k listed-keys
                                          :let [intervals (get by-key-intervals k)
                                                {:keys [acked candidates]} (terminal-candidates intervals)
                                                can-be-present? (some #(= :put (:f %)) candidates)]
                                          :when (and (seq acked) (not can-be-present?))]
                                      {:type :deleted-key-resurrected :key k})
                        phantoms (for [k listed-keys
                                       :let [{:keys [possible? inflight rejected?]} (get write-fates k)]
                                       :when (not (or possible? (pos? (or inflight 0))))]
                                   {:type (if rejected?
                                            :definite-failed-write-visible
                                            :phantom-key)
                                    :key k})]
                  err (concat missing resurrected phantoms duplicates)]
              err)
            cross-node-errors
            (when (> (count final-lists) 1)
              (let [sets (mapv #(set (map :key (:value %))) final-lists)]
                (when-not (apply = sets)
                  [{:type :cross-node-list-divergence
                    :node-counts (mapv count sets)}])))
            errors (vec (concat per-list-errors cross-node-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (seq missing-nodes)
                       (empty? final-lists)
                       (empty? by-key-intervals)) :unknown
                   :else true)
         :tracked-keys (count by-key-intervals)
         :final-list-checks (count final-lists)
         :final-list-nodes observed-nodes
         :missing-final-list-nodes missing-nodes
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 6. Crash-Recovery / Power-Loss Durability Barrier Checker
;; ---------------------------------------------------------------------------

(defn- crash-version-acknowledgements
  [history versioned-keys]
  (let [puts (paired-ok-ops history #{:durable-version-put})
        batches (paired-ok-ops history #{:durable-version-batch-delete})
        batch (first batches)
        values (mapv :value puts)
        roles (for [key versioned-keys role [:retained :target]] [key role])
        by-role (group-by :role values)
        identities #(mapv (fn [x] (select-keys x [:key :version-id])) %)
        targets (frequencies (identities (:target by-role)))
        {:keys [deleted errors] requested :targets} (:value batch)
        seeded? (and (= roles (map (juxt :key :role) values))
                     (= (count values) (count (set (map :version-id values))))
                     (every? #(and (not (blank-version-id? (:version-id %)))
                                   (seq (:sha256 %))) values)
                     (every? (fn [[a b]] (< (:index a) (:start b))) (partition 2 1 puts)))
        expected-response? (and (vector? deleted) (vector? errors) (empty? errors)
                                (not-any? :delete-marker? deleted)
                                (= targets (frequencies (identities requested))
                                   (frequencies (identities deleted))))
        acked? (and seeded? (= 1 (count batches))
                     (< (:index (last puts)) (:start batch) (:index batch))
                     expected-response?)]
    {:acked? acked?
     :after (when acked? (:index batch))
     :retained (:retained by-role)
     :errors (when (and seeded? batch (not expected-response?))
               [{:type :unexpected-version-batch-acknowledgement
                 :expected targets :actual (:value batch)}])}))

(defn- crash-version-observation-errors
  [{:keys [endpoint versioned]} retained]
  (let [{:keys [objects listing]} versioned
        expected-list (frequencies (map #(assoc (select-keys % [:key :version-id]) :latest? true) retained))
        actual-list (frequencies (map #(select-keys % [:key :version-id :latest?]) (:versions listing)))]
    (concat
     (when (or (not= expected-list actual-list) (seq (:delete-markers listing)))
       [{:type :unexpected-versions-listed-after-crash :endpoint endpoint
         :expected expected-list :actual actual-list :delete-markers (:delete-markers listing)}])
     (for [{:keys [key version-id sha256]} retained
           :let [obs (get objects key)]
           [role expected-type] [[:retained :version] [:latest :version] [:target :absent]]
           :let [{:keys [found?] :as actual} (get obs role)
                 ok? (if (= :absent expected-type)
                       (false? found?)
                       (and (true? found?) (= version-id (:version-id actual)) (= sha256 (:sha256 actual))))]
           :when (not ok?)]
       {:type :unexpected-version-after-crash :endpoint endpoint :key key :role role
        :expected (if (= :absent expected-type) {:found? false} {:version-id version-id :sha256 sha256})
        :actual actual}))))

(defn- crash-recovery-evidence
  [test history by-key verifies {:keys [absent replaced versioned-keys]}]
  (let [absent-ops (sort-by :start (get by-key absent))
        replaced-ops (sort-by :start (get by-key replaced))
        witnesses (concat absent-ops replaced-ops)
        acked? (and (= [:durable-put :durable-delete] (mapv :f absent-ops))
                    (= [:durable-put :durable-delete :durable-put] (mapv :f replaced-ops))
                    (every? #(= :ok (:type %)) witnesses)
                    (every? (fn [[a b]] (< (:end a) (:start b)))
                            (concat (partition 2 1 absent-ops) (partition 2 1 replaced-ops)))
                    (not= (candidate-sha256 (first replaced-ops))
                          (candidate-sha256 (last replaced-ops))))
        versions (when (seq versioned-keys) (crash-version-acknowledgements history versioned-keys))
        nodes (:nodes test)
        crash (when (and acked? (seq nodes) (or (nil? versions) (:acked? versions)))
                (let [after (apply max (or (:after versions) 0) (map :end witnesses))
                      expected (zipmap nodes (repeat :killed))]
                  (first (filter #(and (= :nemesis (:process %))
                                       (= :crash-all (:f %))
                                       (> (:index %) after)
                                       (= expected (:value %)))
                                 history))))
        restart (when crash
                  (let [expected (zipmap nodes (repeat :started))]
                    (first (filter #(and (= :nemesis (:process %))
                                         (= :restart-all (:f %))
                                         (> (:index %) (:index crash))
                                         (= expected (:value %)))
                                   history))))
        endpoints (set (map #(topo/endpoint-url % (:s3-port test 9000)) nodes))
        verified (set (for [{:keys [start value]} verifies
                            :let [{:keys [endpoint objects listed-keys]} value]
                            :when (and restart
                                       (> start (:index restart))
                                       (sequential? listed-keys)
                                       (boolean? (get-in objects [absent :found?]))
                                       (boolean? (get-in objects [replaced :found?])))]
                        endpoint))
        missing (set/difference endpoints verified)
        version-errors (concat
                        (:errors versions)
                        (when (and versions restart)
                          (mapcat #(crash-version-observation-errors (:value %) (:retained versions))
                                  (filter #(> (:start %) (:index restart)) verifies))))]
    (cond-> {:covered? (and acked? (some? crash) (some? restart) (empty? missing))
             :acknowledged-witnesses? acked?
             :crash-completed? (some? crash)
             :restart-completed? (some? restart)
             :missing-endpoints missing}
      versions (assoc :version-batch-acknowledged? (:acked? versions)
                      :version-errors (vec version-errors)))))

(defn- nemesis-result? [f op]
  (and (= :nemesis (:process op)) (= f (:f op)) (= :info (:type op))
       (not (:error op)) (not (:exception op)) (some? (:value op))))

(defn- complete-object? [obs]
  (or (false? (:found? obs))
      (and (true? (:found? obs)) (string? (:sha256 obs)) (seq (:sha256 obs)))))

(defn- complete-readbacks? [test verifies after keys list?]
  (let [expected (map #(topo/endpoint-url % (:s3-port test 9000)) (:nodes test))
        recovered (filter #(and after (> (:start %) after)) verifies)]
    (and (seq expected)
         (= (frequencies expected) (frequencies (map #(get-in % [:value :endpoint]) recovered)))
         (every? (fn [{:keys [value]}]
                   (and (or (not list?) (sequential? (:listed-keys value)))
                        (every? #(complete-object? (get-in value [:objects %])) keys)))
                 recovered))))

(defn- crash-window [test history by-key verifies]
  (let [nodes (map topo/node-name (:nodes test))
        stopped (zipmap nodes (repeat :killed))
        started (zipmap nodes (repeat :started))
        receipt? (fn [f expected op]
                   (and (seq nodes) (nemesis-result? f op) (map? (:value op))
                        (= expected (into {} (map (fn [[n status]] [(topo/node-name n) status]))
                                          (:value op)))))
        crash (last (filter #(receipt? :crash-all stopped %) history))
        restart (when crash (first (filter #(and (> (:index %) (:index crash))
                                                 (receipt? :restart-all started %)) history)))
        acked (for [[k intervals] by-key :when (some #(= :ok (:type %)) intervals)] k)
        witnessed? (fn [k]
                     (let [candidates (:candidates (terminal-candidates (get by-key k)))]
                       (and crash (seq candidates)
                            (every? #(and (= :durable-put (:f %)) (= :ok (:type %))
                                          (< (:end %) (:index crash))) candidates))))
        witness-keys ["crash-witness-inline" "crash-witness-striped"]
        wrote? (if (= :crash-recovery (:workload test))
                 (every? witnessed? witness-keys)
                 (some witnessed? acked))]
    {:crash-completed? (boolean crash)
     :restart-completed? (boolean restart)
     :covered? (boolean (and wrote? restart
                             (complete-readbacks? test verifies (:index restart) acked true)))}))

(defn- slow-disk-window [test history by-key verifies]
  (let [nodes (set (map topo/node-name (:nodes test)))
        drives (get-in topo/topologies [(:topology test) :drives-per-node])
        dirs (set (map topo/data-dir (range 1 (inc (or drives 0)))))
        writes (paired-ok-ops history #{:hdd-put})
        reads (filter #(true? (get-in % [:value :found?])) (paired-ok-ops history #{:hdd-get}))
        injections (filter (fn [{:keys [value] :as op}]
                             (and (nemesis-result? :slow-disk op) (map? value)
                                  (nodes (topo/node-name (:node value))) (dirs (:dir value))
                                  (case (:mode value)
                                    "io-stress" true
                                    "cgroup-v2" (boolean (re-matches #"[0-9]+:[0-9]+" (str (:maj-min value))))
                                    false))) history)
        windows (for [{:keys [index value]} injections
                      :let [target [(:node value) (:dir value)]
                            ;; Never borrow a restoration from the next injection.
                            tail (->> history (drop-while #(<= (:index %) index))
                                      (take-while #(not (and (= :nemesis (:process %))
                                                             (= :slow-disk (:f %))))))
                            stop (first (filter #(and (= :nemesis (:process %))
                                                      (= :restore-slow-disk (:f %))) tail))
                            restored (first (filter #(and (nemesis-result? :restore-slow-disk %)
                                                          (sequential? (:value %))
                                                          (some #{target} (:value %))) tail))
                            during? (fn [op] (and stop (< index (:start op) (:index op) (:index stop))))]]
                  {:start index :restore (:index restored) :target target
                   :traffic? (boolean (and (some during? writes) (some during? reads)))})
        witness (last (filter :traffic? windows))
        final-restore (:restore (last windows))
        acked (set (map #(get-in % [:value :key]) writes))]
    ;; A short last window can be closed before a PUT completes. It cannot
    ;; witness traffic, but it must still be restored before final reads.
    (when (and witness (every? :restore windows)
               (complete-readbacks? test verifies final-restore acked false))
      (assoc witness :final-restore final-restore :restored-windows (count windows)))))

(defn crash-recovery-checker
  "Verifies that 100% of acknowledged writes (inline + non-inline EC objects,
  metadata/tags) survive simultaneous full-cluster power-loss kills with bit-exact
  SHA-256, exact ETag, zero phantom keys, and full cross-node agreement. With
  explicit witness keys, requires acknowledged mutations and reads from every
  endpoint after a completed full-cluster crash and restart."
  [& [delete-log-witnesses]]
  (reify checker/Checker
    (check [_ test history _opts]
      (let [by-key (mutation-intervals history #{:durable-put :durable-delete})
            crashes (filter #(nemesis-result? :crash-all %) history)
            verifies (paired-ok-ops history #{:crash-final-verify})
            evidence (if delete-log-witnesses
                       (crash-recovery-evidence test history by-key verifies delete-log-witnesses)
                       (crash-window test history by-key verifies))
            errors
            (vec
             (concat
              (for [op verifies
                    :let [{:keys [endpoint objects listed-keys duplicate-in-list?]} (:value op)
                          listed-set (set listed-keys)]
                    err (concat
                         (when duplicate-in-list?
                           [{:type :duplicate-key-after-crash :endpoint endpoint}])
                         (for [[k intervals] by-key
                               :let [{:keys [acked candidates]} (terminal-candidates intervals)
                                     put-cands (filter #(= :durable-put (:f %)) candidates)
                                     valid-shas (set (keep candidate-sha256 put-cands))
                                     can-be-absent? (or (empty? acked)
                                                        (some #(= :durable-delete (:f %)) candidates))
                                     obs (get objects k)
                                     found? (boolean (:found? obs))]
                               :let [e (cond
                                         (and (false? (:found? obs)) (not can-be-absent?))
                                         {:type :acknowledged-write-lost-after-crash
                                          :endpoint endpoint :key k :expected-shas valid-shas}

                                         (and found? (empty? put-cands) (seq acked))
                                         {:type :deleted-key-resurrected-after-crash
                                          :endpoint endpoint :key k}

                                         (and (contains? listed-set k) (empty? put-cands) (seq acked))
                                         {:type :deleted-key-listed-after-crash
                                          :endpoint endpoint :key k}

                                         (and found? (:sha256 obs) (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                         {:type :payload-corrupted-after-crash
                                          :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)}

                                         (and (sequential? listed-keys) (not can-be-absent?) (not (contains? listed-set k)))
                                         {:type :committed-key-missing-from-list-after-crash
                                          :endpoint endpoint :key k})]
                               :when e]
                           e))]
                err)
              (:version-errors evidence)
              (when (> (count verifies) 1)
                (let [obs-sets (mapv #(get-in % [:value :objects]) verifies)]
                  (when (and (every? (fn [obs] (every? #(complete-object? (get obs %)) (keys by-key))) obs-sets)
                             (not (apply = obs-sets)))
                    [{:type :cross-node-divergence-after-crash
                      :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}])))))]
        (cond-> {:valid? (cond
                           (seq errors) false
                           (or (empty? by-key) (empty? verifies) (false? (:covered? evidence))) :unknown
                           :else true)
                 :tracked-keys (count by-key)
                 :crash-events (count crashes)
                 :verified-endpoints (count verifies)
                 :errors errors}
          evidence (assoc :crash-recovery-evidence evidence))))))

;; ---------------------------------------------------------------------------
;; 7. Active Bitrot, Tail-Truncation & Range-Read Parity Reconstruction Checker
;; ---------------------------------------------------------------------------

(defn bitrot-heal-checker
  "Verifies non-inline EC-striped objects survive on-disk bit-flips, 1-byte tail
  truncations, and `xl.meta` corruption:
    1. Every full `GetObject` and byte-`Range` GET returns a bit-exact SHA-256
       matching either its requested `:version-id` or the real-time set of
       overlapping `:ok`/`:info` PUT digests for that key (no false mismatches
       on concurrent in-flight PUTs, while strictly rejecting corrupt/unwritten
       digests, stale superseded reads, and post-quiescence divergence).
    2. Actual on-disk corruption was injected on physical `part.*` or `xl.meta` files.
    3. Deep heal (`POST /rustfs/admin/v3/heal/{bucket}`, `scanMode: 2`) succeeded and
       physically restored corrupted shards on disk (verified via on-disk checksums)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [ok-ops (filter #(= :ok (:type %)) history)
            by-key-intervals (mutation-intervals history #{:ec-put})
            ok-puts (filter #(= :ec-put (:f %)) ok-ops)
            puts-by-key (reduce (fn [acc op]
                                  (let [{:keys [key sha256 size]} (:value op)]
                                    (if (and key sha256)
                                      (update acc key (fnil conj #{}) sha256)
                                      acc)))
                                {}
                                ok-puts)
            version-shas (reduce (fn [acc op]
                                   (let [{:keys [key version-id sha256]} (:value op)]
                                     (if (and key version-id sha256)
                                       (assoc acc [key version-id] sha256)
                                       acc)))
                                 {}
                                 ok-puts)
            range-errors
            (for [op (filter #(= :ec-range-get (:f %)) ok-ops)
                  :let [{:keys [key expected-sha256 actual-sha256 found? start end]} (:value op)]
                  :when (and expected-sha256 (or (not found?) (not= expected-sha256 actual-sha256)))]
              {:type (if found? :range-read-bitrot-corruption :range-read-lost-object)
               :key key :range [start end] :expected expected-sha256 :actual actual-sha256})
            full-errors
            (for [op (paired-ok-ops history #{:ec-get})
                  :let [{:keys [key version-id actual-sha256 found?]} (:value op)
                        exact-ver-sha (when version-id (get version-shas [key version-id]))
                        key-intervals (get by-key-intervals key)
                        err (if exact-ver-sha
                              (cond
                                (not found?)
                                {:type :full-read-lost-object :key key :version-id version-id :expected #{exact-ver-sha}}

                                (not= exact-ver-sha actual-sha256)
                                {:type :full-read-bitrot-corruption
                                 :key key :version-id version-id :expected #{exact-ver-sha} :actual actual-sha256})
                              (when (seq key-intervals)
                                (let [{:keys [valid-shas must-exist? unknown-write?]}
                                      (visible-write-shas key-intervals (:start op) (:index op))]
                                  (cond
                                    (and (not found?) must-exist?)
                                    {:type :full-read-lost-object :key key :expected valid-shas}

                                    (and found? (not unknown-write?) (not (contains? valid-shas actual-sha256)))
                                    {:type :full-read-bitrot-corruption
                                     :key key :expected valid-shas :actual actual-sha256}))))]
                  :when err]
              err)
            final-ops (filter #(= :bitrot-final-verify (:f %)) ok-ops)
            final-op (last final-ops)
            fv (:value final-op)
            final-errors
            (concat
             (when fv
               (concat
                (when (pos? (or (:payload-mismatches fv) 0))
                  [{:type :post-heal-payload-corruption :mismatches (:payload-mismatches fv)}])
                (when (pos? (or (:range-mismatches fv) 0))
                  [{:type :post-heal-range-corruption :mismatches (:range-mismatches fv)}])
                (when (false? (:physical-shards-healed? fv))
                  [{:type :on-disk-shards-not-physically-healed :details (:unhealed-files fv)}])))
             (for [op final-ops
                   :let [objs (get-in op [:value :objects])
                         endpoint (get-in op [:value :endpoint])]
                   :when (map? objs)
                   [k intervals] by-key-intervals
                   :let [{:keys [acked candidates]} (terminal-candidates intervals)
                         valid-shas (set (keep candidate-sha256 candidates))
                         obs (get objs k)
                         found? (boolean (:found? obs))]
                   :when (and (seq acked) (some? obs))
                   :let [e (cond
                             (not found?)
                             {:type :post-heal-lost-object :endpoint endpoint :key k}

                             (and (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                             {:type :post-heal-stale-or-corrupt-object
                              :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                   :when e]
               e)
             (let [obs-snaps (keep #(get-in % [:value :objects]) final-ops)]
               (when (and (> (count obs-snaps) 1) (not (apply = obs-snaps)))
                 [{:type :post-heal-cross-node-divergence
                   :endpoints (mapv #(get-in % [:value :endpoint]) final-ops)}])))
            errors (vec (concat range-errors full-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? puts-by-key)
                       (nil? final-op)
                       (not (:corruption-injected? fv))
                       (not (:heal-succeeded? fv))) :unknown
                   :else true)
         :tracked-non-inline-objects (count puts-by-key)
         :corruption-injected? (boolean (:corruption-injected? fv))
         :heal-succeeded? (boolean (:heal-succeeded? fv))
         :physical-shards-healed? (:physical-shards-healed? fv)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 8. Batch DeleteObjects Atomicity & Mixed WORM Protection Checker
;; ---------------------------------------------------------------------------

(defn batch-delete-checker
  "Verifies S3 batch `DeleteObjects` under faults:
    1. Every key reported in `:deleted` of a batch response (and not subsequently re-PUT)
       MUST be absent post-heal (zero delete resurrection).
    2. Every WORM-locked key included in a mixed `DeleteObjects` batch MUST NOT appear in
       `:deleted` and MUST remain readable with exact SHA-256 post-heal.
    3. Every live non-deleted key MUST survive with exact SHA-256 and appear in `ListObjectsV2`."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [ok-ops (filter #(= :ok (:type %)) history)
            worm-keys (reduce (fn [acc op]
                                (let [{:keys [key sha256 version-id]} (:value op)]
                                  (assoc acc key {:sha256 sha256 :version-id version-id})))
                              {}
                              (filter #(= :batch-put-worm (:f %)) ok-ops))
            batches (filter #(= :batch-delete (:f %)) ok-ops)
            ;; Expand batch-delete responses into per-key intervals alongside :batch-put
            expanded-events
            (mapcat (fn [{:keys [f type value] :as op}]
                      (if (and (= :batch-delete f) (#{:ok :info} type))
                        (let [ks (if (= :ok type)
                                   (map :key (:deleted value))
                                   (:requested-keys value))]
                          (for [k ks]
                            (assoc op :f :delete :value {:key k})))
                        [(if (= :batch-put f) (assoc op :f :put) op)]))
                    history)
            by-key (mutation-intervals expanded-events #{:put :delete})
            worm-deleted-in-batch
            (for [op batches
                  d (get-in op [:value :deleted])
                  :when (contains? worm-keys (:key d))]
              {:type :worm-object-deleted-in-batch :key (:key d) :index (:index op)})
            verifies (filter #(= :batch-final-verify (:f %)) ok-ops)
            final-errors
            (for [op verifies
                  :let [{:keys [endpoint listed-keys worm-checks]} (:value op)
                        listed-set (set listed-keys)]
                  err (concat
                       (for [[k intervals] by-key
                             :when (not (contains? worm-keys k))
                             :let [{:keys [acked candidates]} (terminal-candidates intervals)
                                   can-be-absent? (or (empty? acked) (some #(= :delete (:f %)) candidates))
                                   can-be-present? (some #(= :put (:f %)) candidates)]
                             :let [e (cond
                                       (and (not can-be-absent?) (not (contains? listed-set k)))
                                       {:type :batch-live-key-lost :endpoint endpoint :key k}

                                       (and (seq acked) (not can-be-present?) (contains? listed-set k))
                                       {:type :batch-deleted-key-resurrected :endpoint endpoint :key k})]
                             :when e]
                         e)
                       (for [[k {:keys [sha256]}] worm-keys
                             :let [obs (get worm-checks k)]
                             :when (or (not (:found? obs)) (not= sha256 (:sha256 obs)))]
                         {:type :batch-worm-object-lost-or-corrupt
                          :endpoint endpoint :key k :expected sha256 :actual obs}))]
              err)
            errors (vec (concat worm-deleted-in-batch final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? batches) (empty? verifies)) :unknown
                   :else true)
         :batches-executed (count batches)
         :worm-protected-keys (count worm-keys)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 9. Distributed Lock Hygiene & Object Data Cache Coherence Checker
;; ---------------------------------------------------------------------------

(defn- coherence-write-shas
  "Return the set of SHA-256 digests that write candidate `cand` could legally
  have written. For `:coherence-copy`, resolves any write on `src-key` that could
  have been current at some point during `[copy-start, copy-end]`."
  ([by-key cand]
   (coherence-write-shas by-key cand #{}))
  ([by-key {:keys [f start end value] :as cand} visited]
   (case f
     :coherence-put
     (if-let [s (candidate-sha256 cand)] #{s} #{})

     :coherence-copy
     (let [src-key (:src-key value)
           explicit-sha (candidate-sha256 cand)
           copy-start (long (or start 0))
           copy-end (long (or end Long/MAX_VALUE))
           src-intervals (when (and src-key (not (contains? visited src-key)))
                           (get by-key src-key))
           acked-before (filter #(and (= :ok (:type %))
                                      (< (long (:end %)) copy-start))
                                src-intervals)
           cutoff (if (seq acked-before)
                    (apply max (map :start acked-before))
                    -1)
           live-src-writes (filter #(and (#{:coherence-put :coherence-copy} (:f %))
                                         (<= (long (:start %)) copy-end)
                                         (>= (long (:end %)) cutoff))
                                   src-intervals)
           visited' (if src-key (conj visited src-key) visited)]
       (cond-> (set (mapcat #(coherence-write-shas by-key % visited') live-src-writes))
         (and explicit-sha (empty? src-intervals))
         (conj explicit-sha)))

     #{})))

(defn dlock-cache-coherence-checker
  "Verifies:
    1. Every `HeadObject` vs `GetObject` vs `Range GET` observation on the same object
       agrees on ETag, Content-Length, and SHA-256 (zero stale cache vs metadata skew).
    2. After post-heal quiescence, all nodes serve the exact same latest value for every
       overwritten key (zero stale node-local object cache).
    3. Post-heal `/rustfs/admin/v3/top/locks` reports zero leaked/orphaned locks for the
       test bucket after partition/kill recovery."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [ok-ops (filter #(= :ok (:type %)) history)
            by-key (mutation-intervals history #{:coherence-put :coherence-copy :coherence-delete})
            ;; Check per-op Head vs Get vs Range consistency. Because HeadObject,
            ;; GetObject, and Range GET are separate HTTP requests on an unversioned
            ;; key, enforce cross-request ETag/length equality when no mutation on the
            ;; same key overlapped `[start, index]`, while always rejecting Range
            ;; content mismatches when GET and Range GET observed the same ETag.
            triple-errors
            (for [op (paired-ok-ops history #{:coherence-read})
                  :let [{:keys [key found? head-etag get-etag range-etag head-len get-len range-ok?]} (:value op)
                        read-start (:start op (:index op))
                        read-end (:index op)
                        overlapping? (boolean
                                      (some (fn [{:keys [start end]}]
                                              (and (<= start read-end) (<= read-start end)))
                                            (get by-key key)))]
                  :when found?
                  :let [e (cond
                            (and (not overlapping?) head-etag get-etag (not= head-etag get-etag))
                            {:type :head-get-etag-mismatch :key key :head head-etag :get get-etag}

                            (and (not overlapping?) head-len get-len (not= head-len get-len))
                            {:type :head-get-length-mismatch :key key :head head-len :get get-len}

                            (and (false? range-ok?)
                                 (or (not overlapping?)
                                     (and range-etag get-etag (= range-etag get-etag))))
                            {:type :range-get-content-mismatch :key key})]
                  :when e]
              e)
            verifies (filter #(= :coherence-final-verify (:f %)) ok-ops)
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects leaked-locks]} (:value op)]
                   err (concat
                        (when (seq leaked-locks)
                          [{:type :orphaned-distributed-locks-after-heal
                            :endpoint endpoint :locks leaked-locks}])
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (terminal-candidates intervals)
                                    write-cands (filter #(#{:coherence-put :coherence-copy} (:f %)) candidates)
                                    valid-shas (set (mapcat #(coherence-write-shas by-key %) write-cands))
                                    acked-copy-without-source?
                                    (boolean
                                     (some #(and (= :coherence-copy (:f %))
                                                 (= :ok (:type %))
                                                 (empty? (coherence-write-shas by-key %)))
                                           candidates))
                                    can-be-absent? (or (empty? acked)
                                                       (some #(= :coherence-delete (:f %)) candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :let [e (cond
                                        acked-copy-without-source?
                                        {:type :copy-from-deleted-or-missing-source
                                         :endpoint endpoint :key k}

                                        (and (not found?) (not can-be-absent?))
                                        {:type :coherence-key-lost :endpoint endpoint :key k}

                                        (and found? (empty? write-cands) (seq acked))
                                        {:type :stale-cached-deleted-key :endpoint endpoint :key k}

                                        (and found? (seq write-cands)
                                             (not (contains? valid-shas (:sha256 obs))))
                                        {:type :stale-cached-overwrite-value
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)]
                 (when-not (apply = obs)
                   [{:type :cross-node-cache-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            errors (vec (concat triple-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? by-key) (empty? verifies)) :unknown
                   :else true)
         :tracked-keys (count by-key)
         :verified-endpoints (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 10. Bucket Lifecycle (Create / Delete / Non-Empty Guard / Non-Resurrection) Checker
;; ---------------------------------------------------------------------------

(defn bucket-lifecycle-checker
  "Verifies distributed bucket metadata consistency across partitions & crashes (`#9647`):
    1. Deleting a non-empty bucket MUST be rejected (`BucketNotEmpty`), never succeed.
    2. A bucket acknowledged deleted (and never recreated) MUST NOT resurrect on any node post-heal.
    3. A bucket deleted and recreated MUST NOT resurrect pre-deletion objects from stale drives.
    4. All nodes agree on the final `ListBuckets` view for test buckets."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [ok-ops (filter #(= :ok (:type %)) history)
            non-empty-breaches
            (for [op (filter #(= :delete-non-empty-bucket (:f %)) ok-ops)]
              {:type :non-empty-bucket-deleted :bucket (get-in op [:value :bucket]) :index (:index op)})
            bucket-history (map (fn [op]
                                  (if (and (map? (:value op)) (:bucket (:value op)) (nil? (:key (:value op))))
                                    (assoc-in op [:value :key] (:bucket (:value op)))
                                    op))
                                history)
            by-bucket (mutation-intervals bucket-history #{:create-bucket :delete-bucket})
            recreated-buckets
            (set (for [op (filter #(= :recreate-bucket (:f %)) ok-ops)]
                   (get-in op [:value :bucket])))
            verifies (filter #(= :bucket-final-verify (:f %)) ok-ops)
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint buckets stale-objects-in-recreated]} (:value op)
                         bset (set buckets)]
                   err (concat
                        (for [[b keys] stale-objects-in-recreated
                              :when (seq keys)]
                          {:type :old-objects-resurrected-after-bucket-recreate
                           :endpoint endpoint :bucket b :keys keys})
                        (for [[b intervals] by-bucket
                              :when (not (contains? recreated-buckets b))
                              :let [{:keys [acked candidates]} (terminal-candidates intervals)
                                    can-be-absent? (or (empty? acked) (some #(= :delete-bucket (:f %)) candidates))
                                    can-be-present? (some #(= :create-bucket (:f %)) candidates)]
                              :let [e (cond
                                        (and (not can-be-absent?) (not (contains? bset b)))
                                        {:type :created-bucket-lost :endpoint endpoint :bucket b}

                                        (and (seq acked) (not can-be-present?) (contains? bset b))
                                        {:type :deleted-bucket-resurrected :endpoint endpoint :bucket b})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [bsets (mapv #(set (get-in % [:value :buckets])) verifies)]
                 (when-not (apply = bsets)
                   [{:type :cross-node-bucket-list-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            errors (vec (concat non-empty-breaches final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (and (empty? by-bucket) (empty? recreated-buckets))
                       (empty? verifies)) :unknown
                   :else true)
         :tracked-buckets (count by-bucket)
         :recreated-buckets (count recreated-buckets)
         :verified-endpoints (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 11. HDD Slow-Disk Gray-Failure, Tail-Latency & Scanner Backpressure Checker
;; ---------------------------------------------------------------------------

(defn- percentile
  [xs p]
  (when (seq xs)
    (let [s (vec (sort xs))
          idx (min (dec (count s))
                   (max 0 (int (Math/floor (* p (dec (count s)))))))]
      (nth s idx))))

(defn hdd-slow-disk-checker
  "Verifies cluster resilience under a degraded/sub-healthy slow HDD (`:slow-disk`):
    1. Zero lost acknowledged writes & zero silent payload corruption on all nodes post-heal.
    2. All nodes agree on final object states (no stale shards left unhealed from the slow drive).
    3. Cluster maintains forward progress (successful reads and writes complete even during
       degraded single-drive slow-disk windows — catching head-of-line slow-disk deadlocks).
    4. Scanner concurrency recovers after slow-disk clears (never permanently pinned at 1)."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [ok-ops (filter #(= :ok (:type %)) history)
            by-key (mutation-intervals history #{:hdd-put})
            reads (paired-ok-ops history #{:hdd-get})
            puts (filter #(= :hdd-put (:f %)) ok-ops)
            read-lats (keep #(get-in % [:value :latency-ms]) reads)
            put-lats (keep #(get-in % [:value :latency-ms]) puts)
            min-conc (long (topo/expected-min-set-concurrency test))
            mid-read-errors
            (for [op reads
                  :let [{:keys [key found? actual-sha256 valid-shas]} (:value op)
                        key-intervals (get by-key key)
                        err (if (seq key-intervals)
                              (let [{:keys [valid-shas must-exist? unknown-write?]}
                                    (visible-write-shas key-intervals (:start op) (:index op))]
                                (cond
                                  (and (not found?) must-exist?)
                                  {:type :hdd-slow-disk-lost-acknowledged-write :key key :expected valid-shas}

                                  (and found? (not unknown-write?) (not (contains? valid-shas actual-sha256)))
                                  {:type :hdd-mid-run-corrupt-read
                                   :key key :expected valid-shas :actual actual-sha256}))
                              (when (and found? (seq valid-shas) (not (contains? valid-shas actual-sha256)))
                                {:type :hdd-mid-run-corrupt-read
                                 :key key :expected valid-shas :actual actual-sha256}))]
                  :when err]
              err)
            verifies (paired-ok-ops history #{:hdd-final-verify})
            fault (slow-disk-window test history by-key verifies)
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects scanner-concurrency-limit]} (:value op)]
                   err (concat
                        (when (and (number? scanner-concurrency-limit)
                                   (< (long scanner-concurrency-limit) min-conc))
                          [{:type :scanner-concurrency-stuck-at-one-after-slow-disk :endpoint endpoint}])
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (terminal-candidates intervals)
                                    valid-shas (set (keep candidate-sha256 candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :when (seq acked)
                              :let [e (cond
                                        (false? (:found? obs))
                                        {:type :hdd-slow-disk-lost-acknowledged-write :endpoint endpoint :key k}

                                        (and (:sha256 obs) (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                        {:type :hdd-slow-disk-corrupt-or-stale-value
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)]
                 (when (and (every? (fn [v] (every? #(complete-object? (get v %)) (keys by-key))) obs)
                            (not (apply = obs)))
                   [{:type :hdd-cross-node-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            errors (vec (concat mid-read-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? puts) (empty? reads) (empty? verifies) (nil? fault)) :unknown
                   :else true)
         :slow-disk-window fault
         :tracked-keys (count by-key)
         :ok-puts (count puts)
         :ok-reads (count reads)
         :put-latency-ms {:p50 (percentile put-lats 0.50) :p95 (percentile put-lats 0.95) :p99 (percentile put-lats 0.99)}
         :read-latency-ms {:p50 (percentile read-lats 0.50) :p95 (percentile read-lats 0.95) :p99 (percentile read-lats 0.99)}
         :verified-endpoints (count verifies)
         :errors errors}))))

(defn degraded-put-admission-checker
  "Check write availability in the first outage and verify the returned node is required for reads."
  [victim cut-node]
  (reify checker/Checker
    (check [_ test history _]
      (let [events (vec history)
            witness (fn [after pred]
                      (when (some? after)
                        (first (keep-indexed (fn [index op]
                                               (when (and (> index after) (pred op)) index))
                                             events))))
            killed (fn [node op]
                     (and (= :info (:type op)) (= :kill (:f op)) (= {node :killed} (:value op))))
            started (fn [node op]
                      (and (= :info (:type op)) (= :start (:f op))
                           (= :started (get (:value op) node))))
            outage (witness -1 (partial killed victim))
            rejoin (witness outage (partial started victim))
            ready (witness rejoin #(and (= :info (:type %)) (= :wait-cluster-ready (:f %))
                                        (= :all-nodes-ready (:value %))))
            drained (witness ready #(and (= :ok (:type %)) (= :await-mrf-drain (:f %))))
            cut (witness drained (partial killed cut-node))
            restored (witness cut (partial started cut-node))
            survivors (disj (set (:nodes test)) victim)
            readers (disj (set (:nodes test)) cut-node)
            outage-events (when (and outage rejoin) (subvec events (inc outage) rejoin))
            canaries (filter #(and (= :read (:f %)) (= :outage-canary (:admission-phase %))
                                   (survivors (:coordinator %))
                                   (#{:ok :info :fail} (:type %)))
                             outage-events)
            canary-acks (into #{} (map :coordinator) canaries)
            bad-canaries (remove #(and (= :ok (:type %)) (= :intact (:value %))) canaries)
            writes (filter #(and (= :write (:f %)) (= :outage (:admission-phase %))
                                 (survivors (:coordinator %))
                                 (#{:ok :info :fail} (:type %)))
                           outage-events)
            acked (into #{} (comp (filter #(= :ok (:type %))) (map :coordinator)) writes)
            failed (remove #(= :ok (:type %)) writes)
            unavailable (filter #(and (vector? (:error %)) (= 503 (nth (:error %) 1 nil))) writes)
            read-values (fn [phase start end]
                          (into {}
                                (for [op (subvec events (inc start) end)
                                      :when (and (= :ok (:type op)) (= :read (:f op))
                                                 (= phase (:admission-phase op)))]
                                  [(:coordinator op) (:value op)])))
            observed (when (and drained cut) (read-values :rejoined drained cut))
            reduced (when (and cut restored) (read-values :reduced-quorum cut restored))]
        {:valid? (cond
                   (or (seq failed) (seq bad-canaries)) false
                   (not (and outage rejoin ready drained cut restored
                             (= survivors canary-acks) (<= 2 (count acked)))) :unknown
                   (or (not= (set (:nodes test)) (set (keys observed)))
                       (not= readers (set (keys reduced)))
                       (not= 1 (count (set (concat (vals observed) (vals reduced)))))
                       (some nil? (vals reduced))) false
                   :else true)
         :outage-observed? (some? outage)
         :rejoin-observed? (some? ready)
         :reduced-quorum-observed? (boolean (and cut restored))
         :successful-coordinators acked
         :survivor-put-errors (count failed)
         :outage-canary-coordinators canary-acks
         :outage-canary-failures (count bad-canaries)
         :survivor-503s (count unavailable)
         :post-rejoin-values observed
         :reduced-quorum-values reduced}))))

;; ---------------------------------------------------------------------------
;; 12. Unversioned Overwrite Recovery & Post-Restart Tag-Count Checker (#9892)
;; ---------------------------------------------------------------------------

(defn- residue-count
  [v]
  (cond
    (number? v) (long v)
    (sequential? v) (count v)
    (set? v) (count v)
    :else 0))

(defn- digest-present? [x]
  (and (string? x) (not (str/blank? x))))

(defn- split-read-observed? [op]
  (let [{:keys [found? returned-sha256 failed-closed? status]} (:value op)]
    (or (and (true? found?) (digest-present? returned-sha256))
        (and (false? found?) (true? failed-closed?) (#{500 503} status)))))

(defn- complete-tag-observation?
  [seeded-ids {:keys [versions]}]
  (and (sequential? versions) (seq versions)
       (every? (fn [{:keys [key version-id found? expected-sha256 actual-sha256
                            expected-tag-count get-tag-count head-tag-count expected-tags actual-tags]}]
                 (and key (string? version-id) (not (blank-version-id? version-id)) (true? found?)
                      (digest-present? expected-sha256) (digest-present? actual-sha256)
                      (nat-int? expected-tag-count) (nat-int? get-tag-count) (nat-int? head-tag-count)
                      (map? expected-tags) (= (count expected-tags) expected-tag-count) (map? actual-tags)))
               versions)
       (let [ids (set (map :version-id versions))]
         (and (= (count versions) (count ids))
              (= seeded-ids ids)))))

(defn- complete-overwrite-observation?
  [expected-keys {:keys [objects residue-checked? residual-backup-files residual-receipt-files]}]
  (and (true? residue-checked?)
       (every? #(or (sequential? %) (set? %) (nat-int? %)) [residual-backup-files residual-receipt-files])
       (map? objects) (seq objects)
       (every? (fn [key]
                 (let [{:keys [found? sha256]} (get objects key)]
                   (and (true? found?) (digest-present? sha256))))
               expected-keys)))

(defn- lost-overwrite-errors
  "An omitted observation leaves coverage incomplete. An explicit negative
  observation or a contradictory digest is a failure even with missing peers."
  [probes digest-key verifies error-type]
  (for [probe probes
        :let [key (get-in probe [:value :key])
              expected (get-in probe [:value digest-key])]
        {:keys [value]} verifies
        :let [{:keys [endpoint objects]} value
              actual (get objects key)]
        :when (and (map? objects) (contains? objects key)
                   (or (nil? actual) (false? (:found? actual))
                       (and (digest-present? expected) (digest-present? (:sha256 actual))
                            (not= expected (:sha256 actual)))))]
    {:type error-type :endpoint endpoint :key key :expected expected :actual (:sha256 actual)}))

(defn unversioned-overwrite-recovery-checker
  "Verifies PR `#9892` unversioned sub-W overwrite split recovery, versioned
  tagged GET/HEAD `:tag-count` persistence across restart, and EC:2 `2+2` split
  slowtail convergence:
    1. Witnessed `xl.meta.overwrite-aborted` via remote incarnation-bound admin
       heal restores `V1` bit-exact and leaves 0 `xl.meta.bkp` / `xl.meta.overwrite-aborted`
       residue files on disk.
    2. Unwitnessed clock-skew `V2 -> V1` fails closed: NEVER rolls back to `V1`.
    3. Consecutive `V4 -> V3` (`rq < wq`) fails closed: NEVER resurrects uncommitted `V3`.
    4. Delayed undo racing a newer PUT/tagging NEVER clobbers the newer payload or
       strips its tags.
    5. Versioned tagged objects return exact `:tag-count` on BOTH `GET` and `HEAD`
       (and exact tags/SHA-256) on every node after cluster restart.
    6. EC:2 `2+2` split slowtail (`:4x1`/`:2x2`/`:1x4`) never acknowledges sub-W
       writes and converges to one identical SHA-256 across every node.
  Both post-restart checks must cover every configured endpoint. Incomplete
  evidence is :unknown unless an actual violation was observed."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [ok-by-f (fn [f] (filter #(and (= :ok (:type %)) (= f (:f %))) history))
            puts (ok-by-f :overwrite-put)
            witnessed-ops (ok-by-f :witnessed-overwrite-heal-probe)
            skew-ops (ok-by-f :unwitnessed-clock-skew-probe)
            consec-ops (ok-by-f :consecutive-failed-overwrite-probe)
            race-ops (ok-by-f :delayed-undo-race-probe)
            failed-verify? (some #(and (#{:fail :info} (:type %))
                                       (#{:versioned-tag-restart-verify :overwrite-final-verify} (:f %)))
                                 history)
            tag-verifies (paired-ok-ops history #{:versioned-tag-restart-verify})
            ec2-ops (ok-by-f :ec2-split-slowtail-probe)
            final-verifies (paired-ok-ops history #{:overwrite-final-verify})
            restart (first (filter #(true? (get-in % [:value :restarted?]))
                                   (ok-by-f :overwrite-restart-barrier)))
            seeds (ok-by-f :versioned-tag-seed)
            seed (:value (first seeds))
            versions (:pre-restart-tag-counts seed)
            seeded-ids (set (keep :version-id versions))
            seeded? (and (= 1 (count seeds))
                         (= 2 (:seeded-versions seed) (count versions) (count seeded-ids))
                         (= [2 3] (mapv :get-tag-count versions) (mapv :head-tag-count versions)))
            endpoint-of #(get-in % [:value :endpoint])
            ;; Never derive the expected set from successful readers.
            restarted-nodes (get-in restart [:value :nodes])
            nodes (get test :nodes restarted-nodes)
            endpoints (set (map #(topo/endpoint-url % (:s3-port test 9000)) nodes))
            restart-observed? (and restart
                                   (= (count endpoints) (count nodes))
                                   (= (set (map topo/node-name nodes)) (set (map topo/node-name restarted-nodes)))
                                   (every? #(< (:index %) (:index restart))
                                           (concat seeds puts witnessed-ops skew-ops consec-ops race-ops ec2-ops))
                                   (every? #(< (:index restart) (:start %)) (concat tag-verifies final-verifies)))
            split-confirmed?
            (every? (fn [{:keys [value]}]
                      (let [{:keys [target-slots faulted-slots restored-slots required-offline
                                    endpoint-shas expected-sha256 sub-w-attempt]} value]
                        (and (pos-int? required-offline)
                             (pos-int? (:drives value)) (pos-int? (:wq value))
                             (= required-offline (inc (- (:drives value) (:wq value)))
                                (count (set target-slots)))
                             (= (set target-slots) (set faulted-slots) (set restored-slots))
                             (empty? (:restore-errors value))
                             (= :http-rejected (:outcome sub-w-attempt))
                             (= 503 (:status sub-w-attempt))
                             (false? (:sub-w-write-acknowledged? value))
                             (true? (:converged? value))
                             (digest-present? expected-sha256)
                             (= endpoints (set (keys endpoint-shas)))
                             (= #{expected-sha256} (set (vals endpoint-shas))))))
                    ec2-ops)
            expected-keys (set (map #(get-in % [:value :key]) (concat puts witnessed-ops race-ops ec2-ops)))
            reference-digests? (and (every? #(digest-present? (get-in % [:value :sha256])) puts)
                                    (every? #(digest-present? (get-in % [:value :v1-sha256])) witnessed-ops)
                                    (every? #(digest-present? (get-in % [:value :newer-sha256])) race-ops))
            after-restart? #(and restart (< (:index restart) (:start %)) (contains? endpoints (endpoint-of %)))
            covered-tags (filter #(and (after-restart? %)
                                       (complete-tag-observation? seeded-ids (:value %)))
                                 tag-verifies)
            covered-finals (filter #(and reference-digests? (after-restart? %)
                                         (complete-overwrite-observation? expected-keys (:value %)))
                                   final-verifies)
            tag-endpoints (set (map endpoint-of covered-tags))
            final-endpoints (set (map endpoint-of covered-finals))

            witnessed-errors
            (for [op witnessed-ops
                  :let [{:keys [key v1-sha256 actual-sha256 heal-succeeded?
                                residual-backup-files residual-receipt-files]} (:value op)
                        bkp-cnt (residue-count residual-backup-files)
                        rcpt-cnt (residue-count residual-receipt-files)]
                  err (cond-> []
                        (false? heal-succeeded?)
                        (conj {:type :witnessed-overwrite-heal-failed :index (:index op) :key key})

                        (and v1-sha256 (not= v1-sha256 actual-sha256))
                        (conj {:type :witnessed-overwrite-restore-mismatch
                               :index (:index op) :key key
                               :expected v1-sha256 :actual actual-sha256})

                        (pos? bkp-cnt)
                        (conj {:type :overwrite-backup-residue-after-heal
                               :index (:index op) :key key :count bkp-cnt
                               :files residual-backup-files})

                        (pos? rcpt-cnt)
                        (conj {:type :overwrite-abort-receipt-residue-after-heal
                               :index (:index op) :key key :count rcpt-cnt
                               :files residual-receipt-files}))]
              err)

            skew-errors
            (for [op skew-ops
                  :let [{:keys [key v1-sha256 v2-sha256 found? returned-sha256
                                rolled-back-to-v1? failed-closed?]} (:value op)]
                  err (cond-> []
                        (or (true? rolled-back-to-v1?)
                            (and found? v1-sha256 (= returned-sha256 v1-sha256)))
                        (conj {:type :unwitnessed-clock-skew-v1-rollback
                               :index (:index op) :key key
                               :v1-sha256 v1-sha256 :v2-sha256 v2-sha256
                               :returned-sha256 returned-sha256})

                        (and found? (not failed-closed?) v2-sha256 returned-sha256
                             (not= returned-sha256 v2-sha256)
                             (not= returned-sha256 v1-sha256))
                        (conj {:type :unwitnessed-clock-skew-corrupt-read
                               :index (:index op) :key key
                               :expected #{v2-sha256} :actual returned-sha256}))]
              err)

            consec-errors
            (for [op consec-ops
                  :let [{:keys [key v3-sha256 committed-shas found? returned-sha256
                                resurrected-v3? failed-closed?]} (:value op)
                        allowed (set (or committed-shas []))]
                  err (cond-> []
                        (or (true? resurrected-v3?)
                            (and found? v3-sha256 (= returned-sha256 v3-sha256)))
                        (conj {:type :consecutive-overwrite-uncommitted-v3-resurrected
                               :index (:index op) :key key
                               :v3-sha256 v3-sha256 :returned-sha256 returned-sha256})

                        (and found? (not failed-closed?) (seq allowed) returned-sha256
                             (not (contains? allowed returned-sha256))
                             (not= returned-sha256 v3-sha256))
                        (conj {:type :consecutive-overwrite-corrupt-read
                               :index (:index op) :key key
                               :expected allowed :actual returned-sha256}))]
              err)

            race-errors
            (for [op race-ops
                  :let [{:keys [key older-sha256 newer-sha256 actual-sha256 clobbered-to-older?
                                expected-tag-count get-tag-count head-tag-count
                                expected-tags actual-tags]} (:value op)]
                  err (cond-> []
                        (or (true? clobbered-to-older?)
                            (and newer-sha256 actual-sha256 (not= newer-sha256 actual-sha256)))
                        (conj {:type :delayed-undo-clobbered-newer-put
                               :index (:index op) :key key
                               :older older-sha256 :expected newer-sha256 :actual actual-sha256})

                        (or (and (number? expected-tag-count)
                                 (or (not= expected-tag-count get-tag-count)
                                     (not= expected-tag-count head-tag-count)))
                            (and (map? expected-tags) (map? actual-tags)
                                 (not= expected-tags actual-tags)))
                        (conj {:type :delayed-undo-stripped-newer-tags
                               :index (:index op) :key key
                               :expected-tag-count expected-tag-count
                               :get-tag-count get-tag-count
                               :head-tag-count head-tag-count
                               :expected-tags expected-tags
                               :actual-tags actual-tags}))]
              err)

            tag-errors
            (concat
             (for [op tag-verifies
                   :let [{:keys [endpoint versions]} (:value op)]
                   ver (when (sequential? versions) versions)
                   :let [{:keys [key version-id found? expected-sha256 actual-sha256
                                 expected-tag-count get-tag-count head-tag-count
                                 expected-tags actual-tags]} ver]
                   err (cond-> []
                         (false? found?)
                         (conj {:type :post-restart-tagged-object-lost
                                :endpoint endpoint :key key :version-id version-id})

                         (and (not (false? found?)) (digest-present? expected-sha256)
                              (digest-present? actual-sha256) (not= expected-sha256 actual-sha256))
                         (conj {:type :post-restart-tagged-object-corrupted
                                :endpoint endpoint :key key :version-id version-id
                                :expected expected-sha256 :actual actual-sha256})

                         (and (not (false? found?)) (number? expected-tag-count) (contains? ver :get-tag-count)
                              (not= expected-tag-count get-tag-count))
                         (conj {:type :post-restart-get-tag-count-mismatch
                                :endpoint endpoint :key key :version-id version-id
                                :expected expected-tag-count :actual get-tag-count})

                         (and (not (false? found?)) (number? expected-tag-count) (contains? ver :head-tag-count)
                              (not= expected-tag-count head-tag-count))
                         (conj {:type :post-restart-head-tag-count-mismatch
                                :endpoint endpoint :key key :version-id version-id
                                :expected expected-tag-count :actual head-tag-count})

                         (and (not (false? found?)) (map? expected-tags) (map? actual-tags)
                              (not= expected-tags actual-tags))
                         (conj {:type :post-restart-object-tags-mismatch
                                :endpoint endpoint :key key :version-id version-id
                                :expected expected-tags :actual actual-tags}))]
               err)
             (when (> (count covered-tags) 1)
               (let [norm (mapv #(set (map (fn [v] (select-keys v [:key :version-id :actual-sha256 :get-tag-count :head-tag-count :actual-tags]))
                                           (get-in % [:value :versions] [])))
                                covered-tags)]
                 (when-not (apply = norm)
                   [{:type :post-restart-tag-cross-node-divergence
                     :endpoints (mapv endpoint-of covered-tags)}]))))

            ec2-errors
            (for [op ec2-ops
                  :let [{:keys [key topology sub-w-write-acknowledged? converged? endpoint-shas]} (:value op)
                        distinct-shas (when (map? endpoint-shas) (set (vals endpoint-shas)))]
                  err (cond-> []
                        (true? sub-w-write-acknowledged?)
                        (conj {:type :ec2-sub-w-write-acknowledged
                               :index (:index op) :key key :topology topology})

                        (or (false? converged?)
                            (and (seq distinct-shas) (> (count distinct-shas) 1)))
                        (conj {:type :ec2-slowtail-convergence-failed
                               :index (:index op) :key key :topology topology
                               :endpoint-shas endpoint-shas}))]
              err)

            final-errors
            (concat
             ;; Agreement alone cannot rule out every reader resurrecting the aborted write.
             (lost-overwrite-errors puts :sha256 final-verifies :acknowledged-overwrite-lost)
             (lost-overwrite-errors witnessed-ops :v1-sha256 final-verifies :healed-overwrite-lost-after-restart)
             (for [op final-verifies
                   :let [{:keys [endpoint residual-backup-files residual-receipt-files]} (:value op)
                         bkp-cnt (residue-count residual-backup-files)
                         rcpt-cnt (residue-count residual-receipt-files)]
                   err (cond-> []
                         (pos? bkp-cnt)
                         (conj {:type :overwrite-backup-residue-after-heal
                                :endpoint endpoint :count bkp-cnt :files residual-backup-files})

                         (pos? rcpt-cnt)
                         (conj {:type :overwrite-abort-receipt-residue-after-heal
                                :endpoint endpoint :count rcpt-cnt :files residual-receipt-files}))]
               err)
             ;; All readers can agree on the same stale generation after restart.
             (lost-overwrite-errors race-ops :newer-sha256 final-verifies :post-restart-overwrite-lost)
             (when (> (count covered-finals) 1)
               (let [obs (mapv #(get-in % [:value :objects]) covered-finals)]
                 (when-not (apply = obs)
                   [{:type :overwrite-cross-node-divergence
                     :endpoints (mapv endpoint-of covered-finals)}])))
             (lost-overwrite-errors ec2-ops :expected-sha256 final-verifies :post-restart-ec2-overwrite-lost))

            residue-checked? (every? #(true? (get-in % [:value :residue-checked?])) witnessed-ops)
            errors (vec (concat witnessed-errors skew-errors consec-errors
                                race-errors tag-errors ec2-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? witnessed-ops)
                       failed-verify?
                       (not seeded?)
                       (not split-confirmed?)
                       (not restart-observed?)
                       (not residue-checked?)
                       (not (every? split-read-observed? (concat skew-ops consec-ops)))
                       (empty? skew-ops)
                       (empty? consec-ops)
                       (empty? race-ops)
                       (empty? endpoints)
                       (not= endpoints tag-endpoints)
                       (empty? ec2-ops)
                       (not= endpoints final-endpoints)) :unknown
                   :else true)
         :restart-observed? (boolean restart-observed?)
         :seed-complete? seeded?
         :split-confirmed? (and (boolean (seq ec2-ops)) split-confirmed?)
         :acknowledged-overwrites (count puts)
         :witnessed-probes (count witnessed-ops)
         :clock-skew-probes (count skew-ops)
         :consecutive-probes (count consec-ops)
         :delayed-undo-race-probes (count race-ops)
         :tag-restart-verifies (count tag-endpoints)
         :missing-tag-endpoints (set/difference endpoints tag-endpoints)
         :ec2-slowtail-probes (count ec2-ops)
         :verified-endpoints (count final-endpoints)
         :missing-final-endpoints (set/difference endpoints final-endpoints)
         :errors errors}))))
