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

(defn- map-field
  "Look up the first present key in `m` across string and keyword variants."
  [m & ks]
  (when (map? m)
    (some (fn [k]
            (when (contains? m k)
              (get m k)))
          ks)))

(defn- normalize-bucket-map
  [m]
  (when (map? m)
    (into {}
          (keep (fn [[k v]]
                  (when (or (string? k) (keyword? k))
                    [(name k) v])))
          m)))

(defn- measured-usage-row?
  [row]
  (and (map? row)
       (let [state (some-> (map-field row "usage_value_state" :usage_value_state :usage-value-state)
                           str str/lower-case)]
         (or (number? (map-field row "objects_count" :objects_count :objects-count "objects" :objects))
             (number? (map-field row "size" :size))
             (contains? #{"certified" "carried"} state)))))

(defn- verified-observed-row?
  [row]
  (and (map? row)
       (not (false? (map-field row "converged" :converged)))
       (or (number? (map-field row "objects" :objects "objects_count" :objects_count :objects-count))
           (number? (map-field row "size" :size))
           (some? (map-field row "completed_at" :completed_at :completed-at)))))

(defn- completed-scan-progress?
  [acct-bucket]
  (let [sp (map-field acct-bucket "scan_progress" :scan_progress :scan-progress)
        stage (some-> (map-field sp "stage" :stage) str str/lower-case)
        obs (map-field acct-bucket "observed_usage" :observed_usage :observed-usage)]
    (or (= "completed" stage)
        (verified-observed-row? obs))))

(defn- info-usage-unavailable?
  [v]
  (let [raw-si (or (:server-info v) v)
        si (or (let [inner (map-field raw-si "info" :info)]
                 (when (map? inner) inner))
               raw-si)
        objs (map-field si "objects" :objects)
        usg (map-field si "usage" :usage)]
    (boolean
     (some (fn [err]
             (and (some? err)
                  (str/includes? (str/lower-case (str err))
                                 "data usage snapshot unavailable")))
           [(map-field objs "error" :error)
            (map-field usg "error" :error)]))))

(defn- poll-triad-view
  [v test]
  (let [du (or (:data-usage v) v)
        buckets-usage (normalize-bucket-map (map-field du "buckets_usage" :buckets_usage :buckets-usage))
        observed-buckets (normalize-bucket-map (map-field du "observed_buckets" :observed_buckets :observed-buckets))
        initial-scan-progress (normalize-bucket-map (map-field du "initial_scan_progress" :initial_scan_progress :initial-scan-progress))
        unmeasured-buckets (into #{}
                                 (keep #(when (or (string? %) (keyword? %)) (name %)))
                                 (or (map-field du "unmeasured_buckets" :unmeasured_buckets :unmeasured-buckets) []))
        acct-buckets (map-field v "buckets" :account-buckets :account_buckets)
        acct-bucket-map (into {}
                              (keep (fn [b]
                                      (when-let [n (map-field b "name" :name)]
                                        [(name n) b])))
                              acct-buckets)
        target-bucket (or (some-> (map-field v :bucket "bucket") name)
                          (some-> (:bucket test) name)
                          (some-> (map-field (:account-bucket v) "name" :name) name)
                          (when (= 1 (count acct-bucket-map)) (first (keys acct-bucket-map)))
                          (when (= 1 (count buckets-usage)) (first (keys buckets-usage))))
        bucket-usage (or (map-field v :bucket-usage "bucket_usage" :bucket_usage)
                         (when target-bucket (get buckets-usage target-bucket)))
        acct-bucket (or (map-field v :account-bucket "account_bucket" :account_bucket)
                        (when target-bucket (get acct-bucket-map target-bucket)))
        observed-row (or (map-field v :bucket-observed "bucket_observed" :bucket_observed)
                         (when target-bucket (get observed-buckets target-bucket)))
        incarnation (or (map-field v :bucket-incarnation "bucket_incarnation" :bucket_incarnation)
                        (map-field bucket-usage "bucket_incarnation" :bucket_incarnation :bucket-incarnation)
                        (map-field acct-bucket "bucket_incarnation" :bucket_incarnation :bucket-incarnation)
                        (map-field observed-row "bucket_incarnation" :bucket_incarnation :bucket-incarnation))
        initial-scan (map-field acct-bucket "initial_scan" :initial_scan :initial-scan)
        measured-row? (or (measured-usage-row? bucket-usage)
                          (measured-usage-row? acct-bucket))
        scan-completed? (or (completed-scan-progress? acct-bucket)
                            (verified-observed-row? observed-row))
        measured-set (into #{}
                           (concat
                            (keep (fn [[b row]] (when (measured-usage-row? row) b)) buckets-usage)
                            (keep (fn [[b row]] (when (measured-usage-row? row) b)) acct-bucket-map)
                            (when (and target-bucket (measured-usage-row? bucket-usage)) [target-bucket])
                            (when (and target-bucket (measured-usage-row? acct-bucket)) [target-bucket])))
        visible-set (into #{}
                          (concat (keys buckets-usage)
                                  (keys observed-buckets)
                                  (keys initial-scan-progress)
                                  unmeasured-buckets
                                  (keys acct-bucket-map)
                                  (when target-bucket [target-bucket])))
        buckets-count (map-field du "buckets_count" :buckets_count :buckets-count)
        ;; Strict /rustfs/admin/v3/info only serves certified/carried totals;
        ;; uncertified observed_buckets remain isolated from /info totals (#10828).
        complete-certified-coverage? (and (seq visible-set)
                                          (every? measured-set visible-set)
                                          (or (not (number? buckets-count))
                                              (>= (count measured-set) (long buckets-count))))]
    {:target-bucket (or target-bucket ::default)
     :incarnation incarnation
     :initial-scan initial-scan
     :measured-row? measured-row?
     :scan-completed? scan-completed?
     :complete-coverage? (boolean complete-certified-coverage?)
     :info-unavailable? (info-usage-unavailable? v)}))

(defn- usage-poll-errors
  "Detect rustfs#10810 User-Facing API Triad regressions across non-quiescent
  `:ok` `:scanner-usage-poll` operations."
  [test history]
  (let [poll-ops (filter #(and (= :ok (:type %)) (= :scanner-usage-poll (:f %))) history)]
    (:errors
     (reduce
      (fn [{:keys [seen errors]} op]
        (let [{:keys [target-bucket incarnation initial-scan measured-row? scan-completed?
                      complete-coverage? info-unavailable?]} (poll-triad-view (:value op) test)
              prev (get seen target-bucket)
              prev-inc (:incarnation prev)
              same-inc? (or (nil? incarnation) (nil? prev-inc) (= incarnation prev-inc))
              certified-now? (and (not (true? initial-scan)) measured-row?)
              observed-now? (or measured-row? scan-completed?)
              ;; Under the additive #10828 contract:
              ;; 1. A certified/carried bucket must never regress to initial_scan=true or unmeasured.
              ;; 2. An observed bucket may carry live initial_scan_progress while a new sweep runs,
              ;;    but must never lose both its measured row and verified observed_usage.
              regressed? (and same-inc?
                              (or (and (:certified? prev)
                                       (or (true? initial-scan) (not measured-row?)))
                                  (and (:observed? prev)
                                       (not measured-row?)
                                       (not scan-completed?))))
              next-seen (if same-inc?
                          (assoc seen target-bucket
                                 {:certified? (or (:certified? prev) certified-now?)
                                  :observed? (or (:observed? prev) observed-now?)
                                  :incarnation (or incarnation prev-inc)})
                          (assoc seen target-bucket
                                 {:certified? certified-now?
                                  :observed? observed-now?
                                  :incarnation incarnation}))
              next-errors (cond-> errors
                            regressed?
                            (conj (cond-> {:type :initial-scan-regression-under-live-writes
                                           :poll-index (:index op)
                                           :initial-scan initial-scan
                                           :measured-row? measured-row?
                                           :scan-completed? scan-completed?}
                                    (string? target-bucket) (assoc :bucket target-bucket)
                                    incarnation (assoc :incarnation incarnation)))

                            (and complete-coverage? info-unavailable?)
                            (conj {:type :server-info-usage-unavailable-after-complete-coverage
                                   :poll-index (:index op)}))]
          {:seen next-seen :errors next-errors}))
      {:seen {} :errors []}
      poll-ops))))

(defn scanner-usage-convergence-checker
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [final-op (last-verification history :scanner-usage-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            poll-errors (usage-poll-errors test history)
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
              (conj {:type :cluster-wide-quota-503-during-scan :count (:certified-bucket-quota-503s v)}))]
        (verdict :scanner-usage-verify final-op v errors)))))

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
