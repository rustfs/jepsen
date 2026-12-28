(ns rustfs.jepsen.scanner-checkers
  "Issue-driven Jepsen checkers for the 7 RustFS Scanner failure domains mapped
  directly to 75+ real `rustfs/rustfs` and `rustfs/backlog` issues.

  Every checker rejects non-2xx Admin HTTP responses or missing verification
  evidence as `:valid? :unknown` (never a vacuous `true`!), while failing closed
  (`:valid? false`) on any observed invariant violation."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.sla-checker :as sla]))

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

(defn scanner-usage-convergence-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [final-op (last-verification history :scanner-usage-verify)
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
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
    (check [_ test history _opts]
      (let [final-op (last-verification history :scanner-mrf-verify)
            raw (:value final-op)
            nodes (set (topo/site-a-nodes test))
            coverage (:mrf-coverage raw)
            covered? (and (true? (:complete? coverage))
                          (= nodes (set (:hosts coverage)))
                          (= (count nodes) (count (set (:node-ids coverage)))))
            v (when (= :ok (:type final-op)) (measured final-op))
            errors
            (cond-> []
              (and (= :ok (:type final-op)) (false? (:checkpoint-readable? raw)))
              (conj {:type :mrf-checkpoint-unreadable})

              (let [n (:durable-admission-failures raw)]
                (and (= :ok (:type final-op)) (number? n) (pos? n)))
              (conj {:type :mrf-durable-admission-failed
                     :count (:durable-admission-failures raw)})

              (and v (pos? (or (:pending-mrf v) 0)))
              (conj {:type :undischarged-mrf-loop :pending (:pending-mrf v)})

              (and v (pos? (or (:recreate-failed-loops v) 0)))
              (conj {:type :absent-object-recreate-failed-loop :count (:recreate-failed-loops v)})

              (and (or (empty? nodes) covered?) v (some? (:scanner-heal-executed v)) (zero? (:scanner-heal-executed v)))
              (conj {:type :scanner-heal-starved-by-mrf-burst})

              (and (or (empty? nodes) covered?) v (some? (:read-repair-executed v)) (zero? (:read-repair-executed v)))
              (conj {:type :read-repair-starved-by-mrf-burst})

              (and v (false? (:stranded-backup-converged? v)))
              (conj {:type :stranded-rollback-backup-stalled})

              (and v (false? (:valid-child-preserved? v)))
              (conj {:type :parent-heal-deleted-valid-child}))]
        (let [res (verdict :scanner-mrf-verify final-op v errors)]
          (if (and (seq nodes) (or (not covered?) (not (true? (:checkpoint-readable? raw)))))
            (-> res
                (assoc :valid? (if (seq errors) false :unknown))
                (update :missing-evidence conj :complete-mrf-checkpoints))
            res))))))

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
            raw (when (= :ok (:type final-op)) (:value final-op))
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
              (conj {:type :odm-backfill-resurrected-tombstone :count (:odm-resurrected-tombstones v)})

              ;; Sibling startup & transition latch invariants (rustfs#10949 family):
              ;; Bugs 1, 3, 4A/4B, 5, 6, 7A/7B, 8A/8B, 9A/9B (optional fields on raw value)
              (and raw (false? (:cutover-write-fence-armed-on-read-error? raw)))
              (conj {:type :cutover-write-fence-failed-open-on-startup-read-error})

              (and raw (number? (:cross-generation-writes-accepted raw))
                   (pos? (:cross-generation-writes-accepted raw)))
              (conj {:type :cutover-cross-generation-split-brain-write
                     :count (:cross-generation-writes-accepted raw)})

              (and raw (false? (:cleanup-pending-resumed-on-enabled-start? raw)))
              (conj {:type :scanner-stuck-cleanup-pending-on-enabled-start})

              (and raw (true? (:dirty-journal-overwritten-null-on-read-error? raw)))
              (conj {:type :scanner-dirty-journal-clobbered-null-on-startup-read-error})

              (and raw (false? (:root-heal-startup-recovered? raw)))
              (conj {:type :heal-root-recovery-permanently-deferred})

              (and raw (false? (:guarded-mrf-unknown-recovered-and-fenced? raw)))
              (conj {:type :heal-mrf-guarded-manifest-unknown-latched})

              (and raw (false? (:replication-startup-resync-and-force-delete-recovered? raw)))
              (conj {:type :replication-startup-resync-or-force-delete-abandoned})

              (and raw (false? (:audit-and-kms-startup-recovered? raw)))
              (conj {:type :audit-or-kms-startup-permanently-degraded}))]
        (verdict :scanner-pool-fence-verify final-op v errors)))))

;; ---------------------------------------------------------------------------
;; S8. HDD Slow-Disk & Orphan Payload Convergence + Foreground SLA (Issue #10746)
;; ---------------------------------------------------------------------------

(defn- normalize-cycle-point
  [pt]
  (cond
    (map? pt) (when (number? (:cycle pt))
                [(long (or (:epoch pt) 0)) (long (:cycle pt))])
    (number? pt) [0 (long pt)]
    :else nil))

(defn- resolve-cycle-points
  [history v]
  (let [sample-pts (->> history
                        (filter #(and (= :scanner-hdd-sample (:f %))
                                      (= :ok (:type %))
                                      (map? (:value %))))
                        (keep #(normalize-cycle-point (:value %)))
                        vec)
        explicit-pts (when (seq (:cycle-observations v))
                       (vec (keep normalize-cycle-point (:cycle-observations v))))
        pair-pts (when (and (number? (:baseline-cycle v))
                            (number? (:final-cycle v)))
                   [[(long (or (:baseline-epoch v) 0)) (long (:baseline-cycle v))]
                    [(long (or (:final-epoch v) 0)) (long (:final-cycle v))]])]
    (cond
      (seq explicit-pts) explicit-pts
      (seq sample-pts) (if-let [end-pt (when (number? (:final-cycle v))
                                         [(long (or (:final-epoch v) 0)) (long (:final-cycle v))])]
                         (conj sample-pts end-pt)
                         sample-pts)
      (seq pair-pts) pair-pts
      :else [])))

(defn- cycle-regressed?
  [pts]
  (some (fn [[a b]] (neg? (compare b a))) (partition 2 1 pts)))

(defn- bkp-timeout-loop-detected?
  [v max-bkp-timeouts]
  (let [save-res (some-> (:last-usage-save-result v) str/lower-case)
        deferred (some-> (:last-deferred-reason v) str/lower-case)]
    (or (true? (:bkp-timeout-loop? v))
        (> (long (or (:bkp-timeout-loops v) 0)) (long max-bkp-timeouts))
        (and save-res (or (str/includes? save-res "bkp_timeout")
                          (= "timeout" save-res)))
        (and deferred (str/includes? deferred "bkp") (str/includes? deferred "timeout")))))

(defn- hdd-run-evidence [test history v]
  (let [nodes (set (:nodes test))
        replicas (:replicas v)
        events (vec history)
        first-index (fn [f pred]
                      (first (keep-indexed (fn [i op]
                                             (when (and (= f (:f op)) (pred op)) i))
                                           events)))
        nem? #(and (= :nemesis (:process %)) (= :info (:type %)))
        start (first-index :slow-disk #(and (nem? %) (map? (:value %))))
        {:keys [node dir mode]} (:value (get events start))
        stop (first-index :restore-slow-disk nem?)
        restored (first-index :restore-slow-disk
                              #(and (nem? %) (= [[node dir]] (:value %))))
        final (first-index :scanner-hdd-verify #(= :ok (:type %)))
        window (when (and start stop restored final (< start stop) (<= stop restored) (< restored final)
                          (nodes node) (seq dir) (#{"io-stress" "cgroup-v2"} mode))
                 (subvec events (inc start) stop))
        samples (filter #(and (= :scanner-hdd-sample (:f %)) (= :ok (:type %))
                              (nodes (get-in % [:value :node]))
                              (normalize-cycle-point (:value %))) window)
        during (sla/analyze-phase-ops window)
        fence (normalize-cycle-point (:fence v))
        bad (keep (fn [[n row]]
                    (when (or (:error row) (false? (:payloads-match? row)) (false? (:list-matches? row))
                              (and (number? (:observed-objects row))
                                   (not= (:expected-objects v) (:observed-objects row))))
                      {:type :replica-mismatch :node n :row row}))
                  replicas)
        complete? (fn [{:keys [certificate observed-objects usage-state bkp-timeouts
                                payloads-match? list-matches?]}]
                    (and fence (= 2 (count certificate)) (every? nat-int? certificate)
                         (pos? (compare certificate fence))
                         (= :certified usage-state) (number? observed-objects)
                         (nat-int? bkp-timeouts) (true? payloads-match?) (true? list-matches?)))]
    {:missing (cond-> []
                (not (true? (:orphan-residue-injected? v))) (conj :orphan-residue)
                (or (not (seq window)) (< (count samples) 2)
                    (not-every? #(pos? (get-in during [:scanner-fault :by-op % :ok-ops] 0))
                                [:put :get])) (conj :slow-disk-window)
                (or (< (count nodes) 3) (not= nodes (set (keys replicas)))
                    (not-every? complete? (vals replicas))) (conj :replica-evidence))
     :errors (cond-> (vec bad)
               (some #(and (= :get (:f %)) (#{:ok :fail} (:type %))
                           (let [{:keys [found? sha256 expected-sha256]} (:value %)]
                             (or (false? found?)
                                 (and (= :ok (:type %))
                                      (not (and (true? found?) (seq sha256)
                                                (= sha256 expected-sha256))))))) events)
               (conj {:type :seeded-object-unreadable})
               (some #(pos? (or (:bkp-timeouts %) 0)) (vals replicas))
               (conj {:type :usage-cache-bkp-timeout-loop}))}))

(defn scanner-hdd-convergence-checker
  "Verify Scanner convergence and foreground S3 SLA under HDD `:slow-disk` and
  unhealable orphan erasure payload / missing-`xl.meta` residue (rustfs/rustfs#10746):
    1. Scanner cycle certification advances monotonically without stalling or
       regressing, and certifies all expected healthy objects (`:usage-state :certified`).
    2. `bucket_failure_debt` converges to zero (no infinite retry debt).
    3. No `.usage-cache.bin.bkp` timeout / retry loop occurs.
    4. Foreground S3 `:put` and `:get` operations satisfy latency and error-rate
       SLA bounds in the target phase (and optional ratio against `:baseline`)."
  ([] (scanner-hdd-convergence-checker {}))
  ([opts]
   (reify checker/Checker
     (check [_ test history _checker-opts]
       (let [cfg (merge {:sla-put-p99-ms 500.0
                         :sla-get-p99-ms 500.0
                         :sla-p99-ratio nil
                         :max-fg-error-rate 0.0
                         :max-bkp-timeouts 0
                         :target-phase nil}
                        (select-keys (or test {})
                                     [:sla-put-p99-ms :sla-get-p99-ms :sla-p99-ratio
                                      :max-fg-error-rate :max-bkp-timeouts :target-phase])
                        opts)
             final-op (last-verification history :scanner-hdd-verify)
             v (when (= :ok (:type final-op)) (:value final-op))
             run (hdd-run-evidence test history v)
             cycle-pts (when v (resolve-cycle-points history v))
             phases (sla/analyze-phase-ops history)
             fg-phase-key (or (:target-phase cfg)
                              (cond
                                (contains? phases :scanner-fault) :scanner-fault
                                (contains? phases :scanner-active) :scanner-active
                                :else :default))
             fg-phase (get phases fg-phase-key)
             put-stats (get-in fg-phase [:by-op :put])
             get-stats (get-in fg-phase [:by-op :get])
             baseline-phase (:baseline phases)
             scanner-missing (cond-> []
                               (or (not= :ok (:type final-op))
                                   (not (map? v))
                                   (:admin-unavailable? v))
                               (conj :scanner-hdd-verify)

                               (and v (< (count cycle-pts) 2))
                               (conj :cycle-observations)

                               (and v (not (contains? #{:certified :partial :usage-not-durable} (:usage-state v))))
                               (conj :usage-state)

                               (and v (not (evidence-value? :expected-objects (:expected-objects v))))
                               (conj :expected-objects)

                               (and v (not (evidence-value? :observed-objects (:observed-objects v))))
                               (conj :observed-objects)

                               (and v (not (evidence-value? :bucket-failure-debt (:bucket-failure-debt v))))
                               (conj :bucket-failure-debt)

                               (and v (not (evidence-value? :bkp-timeout-loops (:bkp-timeout-loops v))))
                               (conj :bkp-timeout-loops))
             fg-missing (cond-> []
                          (zero? (long (:total-ops put-stats 0))) (conj :foreground-put-ops)
                          (zero? (long (:total-ops get-stats 0))) (conj :foreground-get-ops))
             base-p99 (double (get-in baseline-phase [:latency-ms :p99] 0.0))
             fg-p99 (double (get-in fg-phase [:latency-ms :p99] 0.0))
             p99-ratio (when (and (pos? base-p99) (pos? fg-p99))
                         (/ fg-p99 base-p99))
             missing (cond-> (into scanner-missing (concat fg-missing (:missing run)))
                       (and (:sla-p99-ratio cfg) (nil? p99-ratio)) (conj :baseline)
                       (not-every? #(pos? (get-in % [:latency-ms :count] 0)) [put-stats get-stats])
                       (conj :timings))
             debt-series (:bucket-failure-debt-series v)
             errors
             (cond-> (:errors run)
               (and (>= (count cycle-pts) 2) (cycle-regressed? cycle-pts))
               (conj {:type :scanner-cycle-regressed :observations cycle-pts})

               (and (>= (count cycle-pts) 2)
                    (not (cycle-regressed? cycle-pts))
                    (not (pos? (compare (peek cycle-pts) (first cycle-pts)))))
               (conj {:type :scanner-cycle-certification-stalled :observations cycle-pts})

               (and v (contains? #{:partial :usage-not-durable} (:usage-state v)))
               (conj {:type :usage-not-certified :usage-state (:usage-state v)})

               (and v (number? (:expected-objects v)) (<= (long (:expected-objects v)) 0))
               (conj {:type :vacuous-healthy-objects :expected-objects (:expected-objects v)})

               (and v (= :certified (:usage-state v))
                    (number? (:expected-objects v)) (number? (:observed-objects v))
                    (not (== (:expected-objects v) (:observed-objects v))))
               (conj {:type :usage-count-mismatch
                      :expected (:expected-objects v)
                      :observed (:observed-objects v)})

               (and v (or (pos? (long (or (:bucket-failure-debt v) 0)))
                          (and (seq debt-series) (pos? (long (last debt-series))))))
               (conj {:type :stuck-bucket-failure-debt
                      :debt (:bucket-failure-debt v)
                      :series debt-series})

               (and v (bkp-timeout-loop-detected? v (:max-bkp-timeouts cfg)))
               (conj {:type :usage-cache-bkp-timeout-loop
                      :bkp-timeout-loops (:bkp-timeout-loops v)
                      :bkp-timeout-loop? (:bkp-timeout-loop? v)
                      :last-usage-save-result (:last-usage-save-result v)})

               (and (pos? (long (:total-ops put-stats 0)))
                    (> (double (:error-rate put-stats 0.0)) (double (:max-fg-error-rate cfg))))
               (conj {:type :foreground-s3-error-rate-breach
                      :op :put
                      :phase fg-phase-key
                      :error-rate (:error-rate put-stats)
                      :max-error-rate (:max-fg-error-rate cfg)})

               (and (pos? (long (:total-ops get-stats 0)))
                    (> (double (:error-rate get-stats 0.0)) (double (:max-fg-error-rate cfg))))
               (conj {:type :foreground-s3-error-rate-breach
                      :op :get
                      :phase fg-phase-key
                      :error-rate (:error-rate get-stats)
                      :max-error-rate (:max-fg-error-rate cfg)})

               (let [put-p99 (get-in put-stats [:latency-ms :p99])]
                 (and (number? put-p99) (number? (:sla-put-p99-ms cfg))
                      (> (double put-p99) (double (or (:sla-p99-ms test) (:sla-put-p99-ms cfg))))))
               (conj {:type :foreground-put-sla-breach
                      :phase fg-phase-key
                      :p99-ms (get-in put-stats [:latency-ms :p99])
                      :limit-ms (or (:sla-p99-ms test) (:sla-put-p99-ms cfg))})

               (let [get-p99 (get-in get-stats [:latency-ms :p99])]
                 (and (number? get-p99) (number? (:sla-get-p99-ms cfg))
                      (> (double get-p99) (double (or (:sla-p99-ms test) (:sla-get-p99-ms cfg))))))
               (conj {:type :foreground-get-sla-breach
                      :phase fg-phase-key
                      :p99-ms (get-in get-stats [:latency-ms :p99])
                      :limit-ms (or (:sla-p99-ms test) (:sla-get-p99-ms cfg))})

               (and p99-ratio (number? (:sla-p99-ratio cfg))
                    (> p99-ratio (double (:sla-p99-ratio cfg))))
               (conj {:type :foreground-sla-p99-ratio-breach
                      :phase fg-phase-key
                      :baseline-p99-ms base-p99
                      :phase-p99-ms fg-p99
                      :ratio p99-ratio
                      :limit (:sla-p99-ratio cfg)}))]
         {:valid? (cond
                    (seq errors) false
                    (seq missing) :unknown
                    :else true)
          :missing-evidence missing
          :fg-phase fg-phase-key
          :cycle-observations cycle-pts
          :put-stats put-stats
          :get-stats get-stats
          :errors errors})))))
