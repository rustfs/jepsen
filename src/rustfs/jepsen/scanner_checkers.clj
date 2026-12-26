(ns rustfs.jepsen.scanner-checkers
  "Issue-driven Jepsen checkers for the 7 RustFS Scanner failure domains mapped
  directly to 75+ real `rustfs/rustfs` and `rustfs/backlog` issues.

  Every checker rejects non-2xx Admin HTTP responses or missing verification
  evidence as `:valid? :unknown` (never a vacuous `true`!), while failing closed
  (`:valid? false`) on any observed invariant violation."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]))

(def ^:private required-evidence
  {:scanner-checkpoint-verify [:cycle-state :checkpoint-resumed-after-failover? :checkpoint-advanced-after-fault?
                               :unresolved-cycle-mismatch :follower-permanently-paused? :resumed-after-max-dirs?]
   :scanner-usage-verify [:usage-state :expected-objects :observed-objects :bucket-failure-debt
                          :readonly-tmp-restore-ok? :legacy-floor-self-healed? :ilm-decrement-reflected?
                          :certified-bucket-quota-503s]
   :scanner-mrf-verify [:pending-mrf :recreate-failed-loops :scanner-heal-executed :read-repair-executed
                        :stranded-backup-converged? :valid-child-preserved?]
   :scanner-bitrot-verify [:eexist-failures :xl-meta-bitrot-healed? :tail-truncation-healed?
                           :stale-delete-marker-reconciled? :drives-healed-accurate? :stuck-in-permanent-deep-mode?]
   :scanner-delete-verify [:phantom-keys :resurrected-buckets :outdated-gen-reconciled? :system-dir-deferred
                           :infinite-retry-storm? :enospc-delete-succeeded? :sub-quorum-mp-cleaned?]
   :scanner-ilm-repl-verify [:deleted-rule-still-expiring? :already-deleted-error-storm :backfill-completed?
                             :site-repl-size-inflated? :head405-heal-retries :premature-restore-expiry?
                             :tierless-bucket-walks :tier-corrupt-orphan-skipped?
                             :in-flight :repl-delete-converged?]
   :scanner-pool-fence-verify [:peak-cache-entries :cache-cap :concurrency-recovered? :drive-recovered-without-restart?
                               :status-read-lock-timeouts :over-64-parts-probed? :source-orphans-after-cleanup
                               :list-file-corrupt-errors :odm-resurrected-tombstones]})

(defn- evidence-value? [k v]
  (case k
    :cycle-state (#{:completed :superseded} v)
    :usage-state (#{:certified :partial :usage-not-durable} v)
    (if (.endsWith (name k) "?")
      (boolean? v)
      (and (number? v) (not (neg? v)) (== v (bigint v))))))

(defn- measured [op]
  (into {} (filter (fn [[k v]] (evidence-value? k v)))
        (select-keys (:value op) (required-evidence (:f op)))))

(defn- last-verification [history f]
  (last (filter #(and (= f (:f %)) (#{:ok :fail :info} (:type %))) history)))

(defn- verdict [f op evidence errors]
  (let [missing (into [] (remove #(contains? evidence %)) (required-evidence f))]
    {:valid? (cond
               (seq errors) false
               (or (not= :ok (:type op)) (:admin-unavailable? (:value op)) (seq missing)) :unknown
               :else true)
     :missing-evidence missing
     :errors errors}))

;; ---------------------------------------------------------------------------
;; S1. Scanner Checkpoint Failover & SATB Convergence Checker
;; ---------------------------------------------------------------------------

(defn scanner-checkpoint-failover-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [final-op (last-verification history :scanner-checkpoint-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
              (= :superseded (:cycle-state v))
              (conj {:type :scanner-cycle-did-not-converge :state (:cycle-state v)})

              (and v (false? (:checkpoint-resumed-after-failover? v)))
              (conj {:type :checkpoint-lost-on-leader-failover :cursor (:resumed-cursor v)})

              (and v (false? (:checkpoint-advanced-after-fault? v)))
              (conj {:type :checkpoint-stalled-after-timeout-or-error})

              (and v (pos? (or (:unresolved-cycle-mismatch v) 0)))
              (conj {:type :scanner-cycle-mismatch-deadlock :count (:unresolved-cycle-mismatch v)})

              (and v (:follower-permanently-paused? v))
              (conj {:type :follower-recovery-permanently-paused})

              (and v (false? (:resumed-after-max-dirs? v)))
              (conj {:type :scanner-halted-after-cycle-max-dirs}))]
        (verdict :scanner-checkpoint-verify final-op v errors)))))

;; ---------------------------------------------------------------------------
;; S2. Scanner Usage Census Durability & Dirty-Journal Convergence Checker
;; ---------------------------------------------------------------------------

(def ^:private usage-reset-ops
  #{:crash-all :restart-all :kill :stop :start :restart
    :upgrade-node :rollback-node :restore-rolling-upgrade})

(defn- map-field-entry
  "Look up the first present key in `m` across `ks`, returning `::not-found`
  when absent so explicit `false` and `nil` values are preserved verbatim."
  [m & ks]
  (if (map? m)
    (loop [remaining (seq ks)]
      (if-let [[k & more] remaining]
        (if (contains? m k)
          (get m k)
          (recur more))
        ::not-found))
    ::not-found))

(defn- map-field
  "Look up the first present key in `m` across string and keyword variants,
  preserving explicit `false` values verbatim."
  [m & ks]
  (let [v (apply map-field-entry m ks)]
    (when-not (= ::not-found v)
      v)))

(defn- http-2xx?
  [status]
  (and (number? status) (<= 200 status 299)))

(defn- non-neg-int?
  [x]
  (and (number? x) (not (neg? x)) (== x (bigint x))))

(defn- valid-timestamp?
  [ts]
  (or (and (number? ts) (not (neg? ts)))
      (and (string? ts) (not (str/blank? ts)))
      (and (map? ts)
           (non-neg-int? (map-field ts "secs_since_epoch" :secs_since_epoch :secs-since-epoch))
           (let [nanos (map-field ts "nanos_since_epoch" :nanos_since_epoch :nanos-since-epoch)]
             (and (non-neg-int? nanos) (< nanos 1000000000))))))

(defn- key-name-str
  [x]
  (when (or (string? x) (keyword? x))
    (name x)))

(defn- normalize-bucket-map
  [m]
  (when (map? m)
    (into {}
          (keep (fn [[k v]]
                  (when-let [bk (key-name-str k)]
                    [bk v])))
          m)))

(defn- explicit-converged-ok?
  [row]
  (let [converged (map-field-entry row "converged" :converged)]
    (or (= ::not-found converged) (true? converged))))

(defn- row-usage-state
  [row]
  (some-> (map-field row "usage_value_state" :usage_value_state :usage-value-state)
          key-name-str
          str/lower-case))

(defn- row-incarnation
  [row]
  (map-field row "bucket_incarnation" :bucket_incarnation :bucket-incarnation))

(defn- valid-usage-certificate?
  [row]
  (let [cert (map-field row "usage_certification" :usage_certification :usage-certification)]
    (and (map? cert)
         (non-neg-int? (map-field cert "epoch" :epoch))
         (non-neg-int? (map-field cert "cycle" :cycle)))))

(defn- valid-row-cert-or-timestamp?
  [row]
  (let [cert (map-field-entry row "usage_certification" :usage_certification :usage-certification)]
    (if (not= ::not-found cert)
      (valid-usage-certificate? row)
      (valid-timestamp? (map-field row
                                   "completed_at" :completed_at :completed-at
                                   "updated_at" :updated_at :updated-at
                                   "certified_at" :certified_at :certified-at
                                   "last_updated" :last_updated :last-updated)))))

(defn- du-certified-row?
  [row]
  (and (map? row)
       (contains? #{"certified" "carried"} (row-usage-state row))
       (explicit-converged-ok? row)
       (let [is (map-field-entry row "initial_scan" :initial_scan :initial-scan)]
         (or (= ::not-found is) (false? is)))
       (non-neg-int? (map-field row "objects_count" :objects_count :objects-count "objects" :objects))
       (non-neg-int? (map-field row "size" :size))
       (valid-row-cert-or-timestamp? row)))

(defn- verified-observed-row?
  [row]
  (and (map? row)
       (explicit-converged-ok? row)
       (non-neg-int? (map-field row "objects" :objects "objects_count" :objects_count :objects-count))
       (non-neg-int? (map-field row "size" :size))
       (valid-timestamp? (map-field row "completed_at" :completed_at :completed-at))))

(defn- acct-cert-or-timestamp?
  [row]
  (let [cert (map-field-entry row "usage_certification" :usage_certification :usage-certification)]
    (if (not= ::not-found cert)
      (valid-usage-certificate? row)
      (let [sp (map-field row "scan_progress" :scan_progress :scan-progress)
            obs (map-field row "observed_usage" :observed_usage :observed-usage)]
        (or (valid-timestamp? (map-field row
                                         "usage_updated_at" :usage_updated_at :usage-updated-at
                                         "completed_at" :completed_at :completed-at
                                         "updated_at" :updated_at :updated-at
                                         "certified_at" :certified_at :certified-at
                                         "last_updated" :last_updated :last-updated))
            (and (map? sp)
                 (valid-timestamp? (map-field sp
                                              "updated_at" :updated_at :updated-at
                                              "completed_at" :completed_at :completed-at)))
            (and (map? obs)
                 (explicit-converged-ok? obs)
                 (valid-timestamp? (map-field obs "completed_at" :completed_at :completed-at))))))))

(defn- acct-certified-row?
  [row]
  (and (map? row)
       (false? (map-field-entry row "initial_scan" :initial_scan :initial-scan))
       (contains? #{"certified" "carried"} (row-usage-state row))
       (explicit-converged-ok? row)
       (non-neg-int? (map-field row "objects" :objects "objects_count" :objects_count :objects-count))
       (non-neg-int? (map-field row "size" :size))
       (acct-cert-or-timestamp? row)))

(defn- acct-observed-row?
  [acct-bucket]
  (when (map? acct-bucket)
    (let [obs (map-field-entry acct-bucket "observed_usage" :observed_usage :observed-usage)
          sp (map-field acct-bucket "scan_progress" :scan_progress :scan-progress)]
      (if (not= ::not-found obs)
        (verified-observed-row? obs)
        (and (map? sp)
             (= "completed" (some-> (map-field sp "stage" :stage) key-name-str str/lower-case))
             (explicit-converged-ok? sp)
             (non-neg-int? (map-field sp "objects" :objects "objects_count" :objects_count :objects-count))
             (non-neg-int? (map-field sp "size" :size))
             (valid-timestamp? (map-field sp
                                          "completed_at" :completed_at :completed-at
                                          "updated_at" :updated_at :updated-at)))))))

(defn- unwrap-server-info
  [v]
  (let [raw-si (:server-info v)]
    (when (map? raw-si)
      (cond
        (contains? raw-si "info") (get raw-si "info")
        (contains? raw-si :info) (:info raw-si)
        :else raw-si))))

(defn- info-section-valid?
  [section count-key]
  (and (map? section)
       (let [err (map-field section "error" :error)
             val (map-field section count-key (keyword count-key))]
         (or (and (nil? err) (non-neg-int? val))
             (and (string? err) (not (str/blank? err)))))))

(defn- info-measured-ok?
  [v]
  (let [si (unwrap-server-info v)
        objs (when (map? si) (map-field si "objects" :objects))
        usg (when (map? si) (map-field si "usage" :usage))]
    (and (map? objs)
         (map? usg)
         (nil? (map-field objs "error" :error))
         (nil? (map-field usg "error" :error))
         (non-neg-int? (map-field objs "count" :count))
         (non-neg-int? (map-field usg "size" :size)))))

(defn- info-usage-unavailable?
  [v]
  (let [si (unwrap-server-info v)
        objs (when (map? si) (map-field si "objects" :objects))
        usg (when (map? si) (map-field si "usage" :usage))]
    (boolean
     (some (fn [err]
             (and (some? err)
                  (str/includes? (str/lower-case (str err))
                                 "data usage snapshot unavailable")))
           [(map-field objs "error" :error)
            (map-field usg "error" :error)]))))

(defn- resolve-surface-row
  [v shortcut-k bucket-map b target-bucket valid-fn]
  (let [map-row (get bucket-map b)]
    (if (and (= b target-bucket) (contains? v shortcut-k))
      (let [sc-row (get v shortcut-k)]
        (if (and (map? bucket-map) (not= sc-row map-row))
          (if (valid-fn sc-row) map-row sc-row)
          sc-row))
      map-row)))

(defn- poll-endpoint-status
  [v]
  (let [du (when (map? (:data-usage v)) (:data-usage v))
        buckets-usage (normalize-bucket-map (map-field du "buckets_usage" :buckets_usage :buckets-usage))
        observed-buckets (normalize-bucket-map (map-field du "observed_buckets" :observed_buckets :observed-buckets))
        initial-scan-progress (normalize-bucket-map (map-field du "initial_scan_progress" :initial_scan_progress :initial-scan-progress))
        raw-unmeasured (map-field du "unmeasured_buckets" :unmeasured_buckets :unmeasured-buckets)
        unmeasured-buckets (into #{}
                                 (keep key-name-str)
                                 (when (sequential? raw-unmeasured) raw-unmeasured))
        acct-buckets (map-field v "buckets" :account-buckets :account_buckets)
        acct-ok? (and (http-2xx? (:account-info-status v))
                      (sequential? acct-buckets))
        acct-bucket-map (when acct-ok?
                          (into {}
                                (keep (fn [b]
                                        (when-let [n (some-> (map-field b "name" :name) key-name-str)]
                                          [n b])))
                                acct-buckets))
        du-ok? (and (http-2xx? (:data-usage-status v))
                    (map? du)
                    (or (map? buckets-usage)
                        (map? observed-buckets)
                        (map? initial-scan-progress)))
        si (unwrap-server-info v)
        info-ok? (and (http-2xx? (:server-info-status v))
                      (map? si)
                      (info-section-valid? (map-field si "objects" :objects) "count")
                      (info-section-valid? (map-field si "usage" :usage) "size"))]
    {:du-ok? du-ok?
     :acct-ok? acct-ok?
     :info-ok? info-ok?
     :triad-ok? (and du-ok? acct-ok? info-ok?)
     :du du
     :buckets-usage buckets-usage
     :observed-buckets observed-buckets
     :initial-scan-progress initial-scan-progress
     :unmeasured-buckets unmeasured-buckets
     :acct-bucket-map acct-bucket-map}))

(defn- bucket-view-evidenced?
  [bv]
  (and (or (:du-certified? bv) (:du-observed? bv))
       (or (:acct-certified? bv) (:acct-observed? bv))))

(defn- poll-triad-view
  [v test]
  (let [{:keys [du-ok? acct-ok? info-ok? triad-ok? du buckets-usage observed-buckets
                initial-scan-progress unmeasured-buckets acct-bucket-map]}
        (poll-endpoint-status v)
        target-bucket (or (some-> (map-field v :bucket "bucket") key-name-str)
                          (some-> (:bucket test) key-name-str)
                          (some-> (map-field (:account-bucket v) "name" :name) key-name-str)
                          (when (= 1 (count acct-bucket-map)) (first (keys acct-bucket-map)))
                          (when (= 1 (count buckets-usage)) (first (keys buckets-usage))))
        target-inc (map-field v :bucket-incarnation "bucket_incarnation" :bucket_incarnation)
        visible-set (into #{}
                          (concat (when du-ok? (keys buckets-usage))
                                  (when du-ok? (keys observed-buckets))
                                  (when du-ok? (keys initial-scan-progress))
                                  (when du-ok? unmeasured-buckets)
                                  (when acct-ok? (keys acct-bucket-map))
                                  (when target-bucket [target-bucket])))
        bucket-views
        (into {}
              (map (fn [b]
                     (let [du-row (when du-ok?
                                    (resolve-surface-row v :bucket-usage buckets-usage b target-bucket du-certified-row?))
                           du-obs-row (when du-ok?
                                        (resolve-surface-row v :bucket-observed observed-buckets b target-bucket verified-observed-row?))
                           acct-row (when acct-ok?
                                      (resolve-surface-row v :account-bucket acct-bucket-map b target-bucket acct-certified-row?))
                           acct-init-entry (if acct-ok?
                                             (map-field-entry acct-row "initial_scan" :initial_scan :initial-scan)
                                             ::not-found)
                           du-cert? (when du-ok? (boolean (du-certified-row? du-row)))
                           du-obs? (when du-ok? (boolean (verified-observed-row? du-obs-row)))
                           acct-cert? (when acct-ok? (boolean (acct-certified-row? acct-row)))
                           acct-obs? (when acct-ok? (boolean (acct-observed-row? acct-row)))]
                       [b {:du-certified? du-cert?
                           :du-observed? du-obs?
                           :du-incarnation (or (row-incarnation du-row)
                                               (row-incarnation du-obs-row)
                                               (when (= b target-bucket) target-inc))
                           :acct-certified? acct-cert?
                           :acct-observed? acct-obs?
                           :acct-initial-scan acct-init-entry
                           :acct-incarnation (or (row-incarnation acct-row)
                                                 (when (= b target-bucket) target-inc))}])))
              visible-set)
        du-cert-set (into #{} (keep (fn [[b bv]] (when (:du-certified? bv) b))) bucket-views)
        acct-cert-set (into #{} (keep (fn [[b bv]] (when (:acct-certified? bv) b))) bucket-views)
        buckets-count (when du-ok? (map-field du "buckets_count" :buckets_count :buckets-count))
        du-complete-entry (when du-ok?
                            (map-field-entry du "usage_snapshot_complete" :usage_snapshot_complete :usage-snapshot-complete))
        du-converged-entry (when du-ok?
                             (map-field-entry du "usage_snapshot_converged" :usage_snapshot_converged :usage-snapshot-converged))
        acct-converged-entry (when acct-ok?
                               (map-field-entry v "account_usage_snapshot_converged"
                                                :account-usage-snapshot-converged
                                                :account_usage_snapshot_converged))
        pending-observation? (or (boolean (seq observed-buckets))
                                 (boolean (some (fn [b]
                                                  (let [acct-row (when acct-ok?
                                                                   (resolve-surface-row v :account-bucket acct-bucket-map b target-bucket acct-certified-row?))]
                                                    (some? (map-field acct-row "observed_usage" :observed_usage :observed-usage))))
                                                visible-set))
                                 (false? du-complete-entry)
                                 (false? du-converged-entry)
                                 (false? acct-converged-entry))
        target-evidenced? (and triad-ok?
                               (if target-bucket
                                 (boolean (some-> (get bucket-views target-bucket) bucket-view-evidenced?))
                                 (boolean (some bucket-view-evidenced? (vals bucket-views)))))
        ;; Strict /rustfs/admin/v3/info only serves certified/carried totals once
        ;; BOTH datausageinfo and accountinfo independently certify/carry every
        ;; visible bucket and no uncertified observation projection or incomplete
        ;; snapshot is pending (#10828 / admin_server_info.rs).
        complete-certified-coverage?
        (and triad-ok?
             (not pending-observation?)
             (seq visible-set)
             (every? du-cert-set visible-set)
             (every? acct-cert-set visible-set)
             (or (not (number? buckets-count))
                 (and (>= (count du-cert-set) (long buckets-count))
                      (>= (count acct-cert-set) (long buckets-count)))))
        measured-triad? (and complete-certified-coverage?
                             (info-measured-ok? v))]
    {:du-ok? du-ok?
     :acct-ok? acct-ok?
     :info-ok? info-ok?
     :triad-ok? triad-ok?
     :target-evidenced? (boolean target-evidenced?)
     :measured-triad? (boolean measured-triad?)
     :bucket-views bucket-views
     :complete-coverage? (boolean complete-certified-coverage?)
     :info-unavailable? (and info-ok? (info-usage-unavailable? v))}))

(defn- update-surface-state
  [prev surface cert-now? obs-now? inc-val init-entry poll-index bucket errors]
  (let [prev-inc (:incarnation prev)
        same-inc? (or (nil? inc-val) (nil? prev-inc) (= inc-val prev-inc))
        regressed? (and same-inc?
                        (or (and (:certified? prev)
                                 (or (not cert-now?)
                                     (and (= :accountinfo surface)
                                          (not (false? init-entry)))))
                            (and (:observed? prev)
                                 (not cert-now?)
                                 (not obs-now?))))
        next-prev (if same-inc?
                    {:certified? (or (:certified? prev) cert-now?)
                     :observed? (or (:observed? prev) obs-now?)
                     :incarnation (or inc-val prev-inc)}
                    {:certified? cert-now?
                     :observed? obs-now?
                     :incarnation inc-val})
        next-errors (if regressed?
                      (conj errors
                            (cond-> {:type :initial-scan-regression-under-live-writes
                                     :surface surface
                                     :bucket bucket
                                     :poll-index poll-index
                                     :certified? cert-now?
                                     :observed? obs-now?}
                              (= :accountinfo surface)
                              (assoc :initial-scan (if (= ::not-found init-entry) :missing init-entry))
                              inc-val (assoc :incarnation inc-val)))
                      errors)]
    [next-prev next-errors]))

(defn- usage-poll-analysis
  "Validate rustfs#10810 User-Facing API Triad completeness and invariants across
  `:scanner-usage-poll` operations.

  In default (triad) mode, empty-but-2xx responses never satisfy evidence gates:
  requires valid 2xx triad polls with actual target-bucket observation or
  certification on BOTH `datausageinfo` and `accountinfo` (both before the first
  reset and after the last reset when restart/reset ops appear in `history`),
  plus an eventual error-free numeric measured triad once coverage completes
  (after the last reset when resets exist). Legacy data-usage-only histories are
  exempted only when `:legacy-usage-poll? true` is set on `test`."
  [test history legacy-mode?]
  (let [indexed (vec (map-indexed (fn [pos op] {:pos pos :op op}) history))
        reset-positions (keep (fn [{:keys [pos op]}]
                                (when (contains? usage-reset-ops (:f op)) pos))
                              indexed)
        poll-entries (filter (fn [{:keys [op]}] (= :scanner-usage-poll (:f op))) indexed)
        {:keys [errors target-evidence-positions measured-triad-positions]}
        (reduce
         (fn [{:keys [seen errors target-evidence-positions measured-triad-positions]} {:keys [pos op]}]
           (let [v (:value op)]
             (if (map? v)
               (let [{:keys [du-ok? acct-ok? target-evidenced? measured-triad? bucket-views
                             complete-coverage? info-unavailable?]} (poll-triad-view v test)
                     [next-seen next-errors]
                     (reduce-kv
                      (fn [[s errs] b {:keys [du-certified? du-observed? du-incarnation
                                              acct-certified? acct-observed? acct-initial-scan acct-incarnation]}]
                        (let [[next-du errs1]
                              (if du-ok?
                                (update-surface-state (get-in s [b :du]) :datausageinfo
                                                      du-certified? du-observed? du-incarnation
                                                      ::not-found (:index op) b errs)
                                [(get-in s [b :du]) errs])
                              [next-acct errs2]
                              (if acct-ok?
                                (update-surface-state (get-in s [b :acct]) :accountinfo
                                                      acct-certified? acct-observed? acct-incarnation
                                                      acct-initial-scan (:index op) b errs1)
                                [(get-in s [b :acct]) errs1])]
                          [(assoc s b {:du next-du :acct next-acct}) errs2]))
                      [seen errors]
                      bucket-views)
                     next-errors (cond-> next-errors
                                   (and complete-coverage? info-unavailable?)
                                   (conj {:type :server-info-usage-unavailable-after-complete-coverage
                                          :poll-index (:index op)}))
                     ok-op? (= :ok (:type op))
                     next-target-ev (if (and ok-op? target-evidenced?)
                                      (conj target-evidence-positions pos)
                                      target-evidence-positions)
                     next-measured (if (and ok-op? measured-triad?)
                                     (conj measured-triad-positions pos)
                                     measured-triad-positions)]
                 {:seen next-seen
                  :errors next-errors
                  :target-evidence-positions next-target-ev
                  :measured-triad-positions next-measured})
               {:seen seen
                :errors errors
                :target-evidence-positions target-evidence-positions
                :measured-triad-positions measured-triad-positions})))
         {:seen {} :errors [] :target-evidence-positions [] :measured-triad-positions []}
         poll-entries)
        missing (when-not legacy-mode?
                  (cond-> []
                    (empty? target-evidence-positions)
                    (conj :triad-usage-polls)

                    (and (seq reset-positions)
                         (not-any? #(< % (first reset-positions)) target-evidence-positions))
                    (conj :pre-reset-triad-usage-poll)

                    (and (seq reset-positions)
                         (not-any? #(> % (last reset-positions)) target-evidence-positions))
                    (conj :post-reset-triad-usage-poll)

                    (if (seq reset-positions)
                      (not-any? #(> % (last reset-positions)) measured-triad-positions)
                      (empty? measured-triad-positions))
                    (conj :measured-triad-usage-poll)))]
    {:errors errors
     :missing-evidence (vec missing)}))

(defn- non-blank-str
  [s]
  (when (and (string? s) (not (str/blank? s)))
    s))

(defn- timestamp->ms
  [ts]
  (cond
    (non-neg-int? ts) (long ts)
    (and (map? ts)
         (non-neg-int? (map-field ts "secs_since_epoch" :secs_since_epoch :secs-since-epoch))
         (let [nanos (map-field ts "nanos_since_epoch" :nanos_since_epoch :nanos-since-epoch)]
           (and (non-neg-int? nanos) (< nanos 1000000000))))
    (+ (* (long (map-field ts "secs_since_epoch" :secs_since_epoch :secs-since-epoch)) 1000)
       (quot (long (map-field ts "nanos_since_epoch" :nanos_since_epoch :nanos-since-epoch)) 1000000))
    :else nil))

(defn- quiet-triad-verify-analysis
  "Verify numeric convergence, raw AccountInfo consistency, target-bucket
  identity, and certificate/incarnation fencing across `datausageinfo`,
  `accountinfo`, and `/rustfs/admin/v3/info` on the quiet, post-fence
  `:scanner-usage-verify` op. Synchronous equality is intentionally NOT enforced
  during active writes in `:scanner-usage-poll`.

  In strict mode (`not legacy-mode?`), both `datausageinfo` (`:bucket-incarnation`)
  and `accountinfo` (`bucket_incarnation`) must supply matching non-blank bucket
  incarnations; one-sided absence is classified as missing evidence (`:unknown`)
  unless `:allow-unincarnated-account-info? true` (or
  `:legacy-account-info-incarnation? true`) is explicitly set on `test` for wire
  schemas where `BucketAccessInfo` omits `bucket_incarnation`."
  [raw-v target-bucket legacy-mode? allow-unincarnated-acct?]
  (if-not (map? raw-v)
    {:errors [] :missing-evidence []}
    (let [expected-objs (:expected-objects raw-v)
          expected-bytes (:expected-bytes raw-v)
          observed-bytes (:observed-bytes raw-v)
          certified-at-ms (:certified-at-ms raw-v)
          du-bucket-inc (non-blank-str (:bucket-incarnation raw-v))
          du-total-objs (:data-usage-total-objects raw-v)
          du-total-bytes (:data-usage-total-bytes raw-v)
          acct-status (:account-info-status raw-v)
          acct-bkt (:account-bucket raw-v)
          acct-raw-name (when (map? acct-bkt) (map-field acct-bkt "name" :name))
          acct-raw-objs (when (map? acct-bkt)
                          (map-field acct-bkt "objects" :objects "objects_count" :objects_count :objects-count))
          acct-raw-bytes (when (map? acct-bkt) (map-field acct-bkt "size" :size))
          acct-objs (if (contains? raw-v :account-objects)
                      (:account-objects raw-v)
                      acct-raw-objs)
          acct-bytes (if (contains? raw-v :account-bytes)
                       (:account-bytes raw-v)
                       acct-raw-bytes)
          acct-updated-ms (when (map? acct-bkt)
                            (timestamp->ms (map-field acct-bkt "usage_updated_at" :usage_updated_at :usage-updated-at)))
          acct-bucket-inc (when (map? acct-bkt)
                            (non-blank-str (map-field acct-bkt "bucket_incarnation" :bucket_incarnation :bucket-incarnation)))
          acct-name-ok? (or (nil? target-bucket) (= target-bucket acct-raw-name))
          si-status (:server-info-status raw-v)
          si (unwrap-server-info raw-v)
          si-raw-objs (when (map? si) (map-field (map-field si "objects" :objects) "count" :count))
          si-raw-bytes (when (map? si) (map-field (map-field si "usage" :usage) "size" :size))
          si-objs (if (contains? raw-v :server-info-objects)
                    (:server-info-objects raw-v)
                    (when (info-measured-ok? raw-v) si-raw-objs))
          si-bytes (if (contains? raw-v :server-info-bytes)
                     (:server-info-bytes raw-v)
                     (when (info-measured-ok? raw-v) si-raw-bytes))
          acct-ok? (and (http-2xx? acct-status)
                        (map? acct-bkt)
                        acct-name-ok?
                        (non-neg-int? acct-raw-objs)
                        (non-neg-int? acct-raw-bytes)
                        (non-neg-int? acct-objs)
                        (non-neg-int? acct-bytes)
                        (== acct-objs acct-raw-objs)
                        (== acct-bytes acct-raw-bytes)
                        (non-neg-int? acct-updated-ms))
          si-ok? (and (http-2xx? si-status)
                      (info-measured-ok? raw-v)
                      (non-neg-int? si-objs)
                      (non-neg-int? si-bytes)
                      (== si-objs si-raw-objs)
                      (== si-bytes si-raw-bytes))
          errors
          (cond-> []
            (and (= :certified (:usage-state raw-v))
                 (non-neg-int? expected-bytes)
                 (non-neg-int? observed-bytes)
                 (not (== expected-bytes observed-bytes)))
            (conj {:type :usage-bytes-mismatch
                   :expected expected-bytes
                   :observed observed-bytes})

            (or (and (non-neg-int? du-total-objs) (non-neg-int? expected-objs)
                     (< du-total-objs expected-objs))
                (and (non-neg-int? du-total-bytes) (non-neg-int? expected-bytes)
                     (< du-total-bytes expected-bytes)))
            (conj {:type :quiet-verify-data-usage-totals-mismatch
                   :data-usage-total-objects du-total-objs
                   :data-usage-total-bytes du-total-bytes
                   :expected-objects expected-objs
                   :expected-bytes expected-bytes})

            (and (http-2xx? acct-status) (map? acct-bkt) (not acct-name-ok?))
            (conj {:type :quiet-verify-account-info-wrong-bucket
                   :expected-bucket target-bucket
                   :actual-bucket acct-raw-name})

            (and (http-2xx? acct-status) (map? acct-bkt) (not (acct-certified-row? acct-bkt)))
            (conj {:type :quiet-verify-account-info-not-certified
                   :account-bucket acct-bkt})

            (and (http-2xx? acct-status)
                 (or (and (non-neg-int? acct-objs) (non-neg-int? acct-raw-objs)
                          (not (== acct-objs acct-raw-objs)))
                     (and (non-neg-int? acct-bytes) (non-neg-int? acct-raw-bytes)
                          (not (== acct-bytes acct-raw-bytes)))
                     (and (non-neg-int? acct-raw-objs) (non-neg-int? expected-objs)
                          (not (== acct-raw-objs expected-objs)))
                     (and (non-neg-int? acct-raw-bytes) (non-neg-int? expected-bytes)
                          (not (== acct-raw-bytes expected-bytes)))
                     (and (non-neg-int? acct-objs) (non-neg-int? expected-objs)
                          (not (== acct-objs expected-objs)))
                     (and (non-neg-int? acct-bytes) (non-neg-int? expected-bytes)
                          (not (== acct-bytes expected-bytes)))))
            (conj {:type :quiet-verify-account-info-mismatch
                   :expected-objects expected-objs
                   :account-objects acct-objs
                   :account-raw-objects acct-raw-objs
                   :expected-bytes expected-bytes
                   :account-bytes acct-bytes
                   :account-raw-bytes acct-raw-bytes})

            (and (http-2xx? acct-status)
                 (map? acct-bkt)
                 (acct-certified-row? acct-bkt)
                 (non-neg-int? certified-at-ms)
                 (or (not (non-neg-int? acct-updated-ms))
                     (not (== acct-updated-ms certified-at-ms))))
            (conj {:type :quiet-verify-account-info-certificate-mismatch
                   :certified-at-ms certified-at-ms
                   :account-usage-updated-at acct-updated-ms})

            (and (http-2xx? acct-status)
                 (map? acct-bkt)
                 du-bucket-inc
                 acct-bucket-inc
                 (not= du-bucket-inc acct-bucket-inc))
            (conj {:type :quiet-verify-account-info-incarnation-mismatch
                   :data-usage-incarnation du-bucket-inc
                   :account-incarnation acct-bucket-inc})

            (and (http-2xx? si-status) (map? si) (info-usage-unavailable? raw-v))
            (conj {:type :quiet-verify-server-info-unavailable})

            (and (http-2xx? si-status)
                 (map? si)
                 (not (info-usage-unavailable? raw-v))
                 (or (and (non-neg-int? si-objs) (non-neg-int? si-raw-objs) (not (== si-objs si-raw-objs)))
                     (and (non-neg-int? si-bytes) (non-neg-int? si-raw-bytes) (not (== si-bytes si-raw-bytes)))
                     (and (non-neg-int? si-objs) (non-neg-int? du-total-objs) (not (== si-objs du-total-objs)))
                     (and (non-neg-int? si-bytes) (non-neg-int? du-total-bytes) (not (== si-bytes du-total-bytes)))
                     (and (non-neg-int? si-objs) (non-neg-int? expected-objs) (< si-objs expected-objs))
                     (and (non-neg-int? si-bytes) (non-neg-int? expected-bytes) (< si-bytes expected-bytes))))
            (conj {:type :quiet-verify-server-info-mismatch
                   :server-info-objects si-objs
                   :server-info-bytes si-bytes
                   :data-usage-total-objects du-total-objs
                   :data-usage-total-bytes du-total-bytes
                   :expected-objects expected-objs
                   :expected-bytes expected-bytes}))
          missing (when-not legacy-mode?
                    (cond-> []
                      (not (non-neg-int? expected-bytes))
                      (conj :quiet-verify-expected-bytes)

                      (not (non-neg-int? observed-bytes))
                      (conj :quiet-verify-observed-bytes)

                      (not (non-neg-int? certified-at-ms))
                      (conj :quiet-verify-certified-at-ms)

                      (not du-bucket-inc)
                      (conj :quiet-verify-data-usage-incarnation)

                      (and (not allow-unincarnated-acct?) (not acct-bucket-inc))
                      (conj :quiet-verify-account-info-incarnation)

                      (not (and (non-neg-int? du-total-objs) (non-neg-int? du-total-bytes)))
                      (conj :quiet-verify-data-usage-totals)

                      (not acct-ok?)
                      (conj :quiet-verify-account-info)

                      (not si-ok?)
                      (conj :quiet-verify-server-info)))]
      {:errors errors
       :missing-evidence (vec missing)})))

(defn scanner-usage-convergence-checker
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [final-op (last-verification history :scanner-usage-verify)
            raw-v (when (= :ok (:type final-op)) (:value final-op))
            v (when (= :ok (:type final-op)) (measured final-op))
            target-bucket (or (non-blank-str (key-name-str (map-field raw-v :bucket "bucket")))
                              (non-blank-str (key-name-str (:bucket test))))
            legacy-mode? (true? (:legacy-usage-poll? test))
            allow-unincarnated-acct? (or (true? (:allow-unincarnated-account-info? test))
                                         (true? (:legacy-account-info-incarnation? test)))
            {poll-errors :errors poll-missing :missing-evidence}
            (usage-poll-analysis test history legacy-mode?)
            {quiet-errors :errors quiet-missing :missing-evidence}
            (quiet-triad-verify-analysis raw-v target-bucket legacy-mode? allow-unincarnated-acct?)
            errors
            (cond-> (vec poll-errors)
              (#{:usage-not-durable :partial} (:usage-state v))
              (conj {:type :usage-not-durable-or-partial :state (:usage-state v)})

              (and (= :certified (:usage-state v)) (number? (:expected-objects v))
                   (number? (:observed-objects v)) (not (== (:expected-objects v) (:observed-objects v))))
              (conj {:type :usage-count-mismatch :expected (:expected-objects v) :observed (:observed-objects v)})

              (and v (pos? (or (:bucket-failure-debt v) 0)))
              (conj {:type :uncleared-bucket-failure-debt :debt (:bucket-failure-debt v)})

              (and v (false? (:readonly-tmp-restore-ok? v)))
              (conj {:type :readonly-tmp-usage-restore-failed})

              (and v (false? (:legacy-floor-self-healed? v)))
              (conj {:type :usage-floor-load-failed-deadlock})

              (and v (false? (:ilm-decrement-reflected? v)))
              (conj {:type :usage-did-not-decrement-after-ilm-expiry})

              (and v (pos? (or (:certified-bucket-quota-503s v) 0)))
              (conj {:type :cluster-wide-quota-503-during-scan :count (:certified-bucket-quota-503s v)})

              (seq quiet-errors)
              (into quiet-errors))
            base-verdict (verdict :scanner-usage-verify final-op v errors)
            missing (into [] (concat (:missing-evidence base-verdict) poll-missing quiet-missing))
            fence-mode (cond
                         legacy-mode? :legacy-usage-poll
                         allow-unincarnated-acct? :account-info-unincarnated-compat
                         :else :strict-two-sided)]
        {:valid? (cond
                   (seq errors) false
                   (seq missing) :unknown
                   :else (:valid? base-verdict))
         :incarnation-fence-mode fence-mode
         :missing-evidence missing
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; S3. Scanner MRF Discharge & Anti-Starvation Checker
;; ---------------------------------------------------------------------------

(defn scanner-mrf-discharge-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [final-op (last-verification history :scanner-mrf-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
              (and v (pos? (or (:pending-mrf v) 0)))
              (conj {:type :undischarged-mrf-loop :pending (:pending-mrf v)})

              (and v (pos? (or (:recreate-failed-loops v) 0)))
              (conj {:type :absent-object-recreate-failed-loop :count (:recreate-failed-loops v)})

              (and v (some? (:scanner-heal-executed v)) (zero? (:scanner-heal-executed v)))
              (conj {:type :scanner-heal-starved-by-mrf-burst})

              (and v (some? (:read-repair-executed v)) (zero? (:read-repair-executed v)))
              (conj {:type :read-repair-starved-by-mrf-burst})

              (and v (false? (:stranded-backup-converged? v)))
              (conj {:type :stranded-rollback-backup-stalled})

              (and v (false? (:valid-child-preserved? v)))
              (conj {:type :parent-heal-deleted-valid-child}))]
        (verdict :scanner-mrf-verify final-op v errors)))))

;; ---------------------------------------------------------------------------
;; S4. Scanner Deep Bitrot, `xl.meta` Corruption & Tail-Truncation Checker
;; ---------------------------------------------------------------------------

(defn scanner-deep-bitrot-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [final-op (last-verification history :scanner-bitrot-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
              (let [n (:verified-payload-mismatches (:value final-op))]
                (and (= :ok (:type final-op)) (number? n) (pos? n)))
              (conj {:type :acknowledged-version-missing-or-corrupt})

              (and v (pos? (or (:eexist-failures v) 0)))
              (conj {:type :inplace-heal-eexist-failure :count (:eexist-failures v)})

              (and v (false? (:xl-meta-bitrot-healed? v)))
              (conj {:type :xl-meta-bitrot-unhealed})

              (and v (false? (:tail-truncation-healed? v)))
              (conj {:type :one-byte-tail-truncation-missed})

              (and v (false? (:stale-delete-marker-reconciled? v)))
              (conj {:type :stale-delete-marker-survived-rejoin})

              (and v (false? (:drives-healed-accurate? v)))
              (conj {:type :inaccurate-drives-healed-metric})

              (and v (:stuck-in-permanent-deep-mode? v))
              (conj {:type :scanner-stuck-in-permanent-deep-mode}))]
        (verdict :scanner-bitrot-verify final-op v errors)))))

;; ---------------------------------------------------------------------------
;; S5. Scanner Delete Recovery, Legacy Residue & ENOSPC Delete Checker
;; ---------------------------------------------------------------------------

(defn scanner-delete-recovery-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [final-op (last-verification history :scanner-delete-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
              (and v (pos? (or (:phantom-keys v) 0)))
              (conj {:type :phantom-undeletable-keys :count (:phantom-keys v)})

              (and v (pos? (or (:resurrected-buckets v) 0)))
              (conj {:type :deleted-bucket-resurrected :count (:resurrected-buckets v)})

              (and v (false? (:outdated-gen-reconciled? v)))
              (conj {:type :outdated-delete-generation-stuck})

              (and v (pos? (or (:system-dir-deferred v) 0)))
              (conj {:type :dot-rustfs-misclassified-as-bucket :count (:system-dir-deferred v)})

              (and v (:infinite-retry-storm? v))
              (conj {:type :delete-recovery-infinite-retry-storm})

              (and v (false? (:enospc-delete-succeeded? v)))
              (conj {:type :delete-object-503-on-enospc})

              (and v (false? (:sub-quorum-mp-cleaned? v)))
              (conj {:type :sub-quorum-multipart-leak}))]
        (verdict :scanner-delete-verify final-op v errors)))))

;; ---------------------------------------------------------------------------
;; S6. Scanner ILM, Replication Backfill & Tier Recovery Coupling Checker
;; ---------------------------------------------------------------------------

(defn scanner-ilm-repl-coupling-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [final-op (last-verification history :scanner-ilm-repl-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
              (and v (:deleted-rule-still-expiring? v))
              (conj {:type :deleted-ilm-rule-resurrected-after-restart})

              (and v (pos? (or (:already-deleted-error-storm v) 0)))
              (conj {:type :ilm-already-deleted-error-storm :count (:already-deleted-error-storm v)})

              (and v (false? (:backfill-completed? v)))
              (conj {:type :replication-backfill-abandoned})

              (and v (:site-repl-size-inflated? v))
              (conj {:type :site-replication-continuous-size-growth})

              (and v (pos? (or (:head405-heal-retries v) 0)))
              (conj {:type :head405-delete-marker-heal-loop :retries (:head405-heal-retries v)})

              (and v (:premature-restore-expiry? v))
              (conj {:type :restore-copyback-premature-expiry})

              (and v (pos? (or (:tierless-bucket-walks v) 0)))
              (conj {:type :tier-recovery-walked-tierless-cluster :walks (:tierless-bucket-walks v)})

              (and v (false? (:tier-corrupt-orphan-skipped? v)))
              (conj {:type :tier-removal-wedged-by-file-corrupt})

              (and v (pos? (or (:in-flight v) 0)))
              (conj {:type :replication-in-flight-leaked :in-flight (:in-flight v)})

              (and v (false? (:repl-delete-converged? v)))
              (conj {:type :replication-delete-convergence-failed
                     :unconverged (get-in final-op [:value :repl-delete-unconverged-keys])}))]
        (verdict :scanner-ilm-repl-verify final-op v errors)))))

;; ---------------------------------------------------------------------------
;; S7. Scanner Pacing, Bounded Memory, Drive Recovery & Pool Fence Checker
;; ---------------------------------------------------------------------------

(defn scanner-pool-fence-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [final-op (last-verification history :scanner-pool-fence-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
              (and v (number? (:peak-cache-entries v)) (number? (:cache-cap v))
                   (> (:peak-cache-entries v) (:cache-cap v)))
              (conj {:type :unbounded-scanner-cache-growth
                     :peak (:peak-cache-entries v)
                     :cap (:cache-cap v)})

              (and v (false? (:concurrency-recovered? v)))
              (conj {:type :scanner-concurrency-pinned-at-one})

              (and v (false? (:drive-recovered-without-restart? v)))
              (conj {:type :online-drive-stuck-faulty-until-restart})

              (and v (pos? (or (:status-read-lock-timeouts v) 0)))
              (conj {:type :scanner-status-namespace-lock-timeout :count (:status-read-lock-timeouts v)})

              (and v (false? (:over-64-parts-probed? v)))
              (conj {:type :bounded-part-probe-truncated})

              (and v (pos? (or (:source-orphans-after-cleanup v) 0)))
              (conj {:type :rebalance-source-cleanup-orphan :count (:source-orphans-after-cleanup v)})

              (and v (pos? (or (:list-file-corrupt-errors v) 0)))
              (conj {:type :decommission-list-file-corrupt :count (:list-file-corrupt-errors v)})

              (and v (pos? (or (:odm-resurrected-tombstones v) 0)))
              (conj {:type :odm-backfill-resurrected-tombstone :count (:odm-resurrected-tombstones v)}))]
        (verdict :scanner-pool-fence-verify final-op v errors)))))
