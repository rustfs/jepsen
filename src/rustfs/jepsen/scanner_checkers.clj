(ns rustfs.jepsen.scanner-checkers
  "Issue-driven Jepsen checkers for the 7 RustFS Scanner failure domains mapped
  directly to 75+ real `rustfs/rustfs` and `rustfs/backlog` issues.

  Every checker rejects non-2xx Admin HTTP responses or missing verification
  evidence as `:valid? :unknown` (never a vacuous `true`!), while failing closed
  (`:valid? false`) on any observed invariant violation."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [rustfs.jepsen.checkpoint-retry :as retry]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.scanner-hdd-debt :as hdd-debt]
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

(defn- verdict [f op evidence errors & [not-applicable]]
  (let [missing (into [] (remove #(or (contains? evidence %) (contains? not-applicable %)))
                      (required-evidence f))]
    {:valid? (cond
               (seq errors) false
               (or (not= :ok (:type op)) (:admin-unavailable? (:value op)) (seq missing)) :unknown
               :else true)
     :missing-evidence missing
     :errors errors}))

(defn- checkpoint-window
  "Last acknowledged drive fault. Require a full PUT inside it, the same
  mount's restoration and a subsequent readiness barrier before the fence."
  [history nodes]
  (let [ops (vec history)
        find-index (fn [pred] (first (keep-indexed (fn [i op] (when (pred op) i)) ops)))
        nem? (fn [op f] (and (= :nemesis (:process op)) (= :info (:type op)) (= f (:f op))))
        start (last (keep-indexed (fn [i op]
                                    (when (and (nem? op :slow-disk) (map? (:value op))) i)) ops))
        {:keys [node dir mode]} (:value (get ops start))
        after (fn [idx pred]
                (when idx (first (keep-indexed (fn [i op] (when (and (> i idx) (pred op)) i)) ops))))
        opened (after start #(and (= :checkpoint-open (:f %)) (= :ok (:type %))))
        closed (after opened #(and (= :checkpoint-close (:f %)) (= :ok (:type %))))
        stop (after start #(nem? % :restore-slow-disk))
        restored (after start #(and (nem? % :restore-slow-disk) (= [[node dir]] (:value %))))
        ready (after restored #(and (nem? % :wait-cluster-ready) (= :all-nodes-ready (:value %))))
        fence (after ready #(and (= :scanner-usage-fence (:f %)) (= :ok (:type %))))
        verify (find-index #(= :scanner-local-checkpoint-retry-verify (:f %)))
        put-id (juxt :process #(get-in % [:value :key]))
        overlap (when (and opened closed stop (< closed stop))
                  (reduce (fn [pending op]
                            (if (and (= :scanner-put (:f op)) (seq (get-in op [:value :key])))
                              (case (:type op)
                                :invoke (conj pending (put-id op))
                                :ok (if (pending (put-id op)) (reduced true) pending)
                                (disj pending (put-id op)))
                              pending))
                          #{} (subvec ops (inc opened) closed)))]
    (when (and (nodes node) (seq dir) (#{"io-stress" "cgroup-v2"} mode)
               (true? overlap) fence verify (< fence verify))
      (assoc (:value (get ops fence)) :before (:value (get ops opened)) :during (:value (get ops closed))))))

(defn scanner-local-checkpoint-retry-checker
  "A slow drive alone does not prove a local RetryBucket. Require the worker's
  checkpoint_retry_requeued event for the fixture, plus a fresh census on each node."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [done (filter #(not= :invoke (:type %)) history)
            final (filter #(= :scanner-local-checkpoint-retry-verify (:f %)) done)
            nodes (set (:nodes test))
            {:keys [epoch cycle node before during]} (checkpoint-window history nodes)
            ;; Retain faults witnessed at close even if the endpoint's
            ;; verification never returns. A placeholder cannot certify it.
            absent (remove (set (map #(get-in % [:value :node]) final)) nodes)
            rows (map (fn [{:keys [node events] :as row}]
                        (merge row (retry/analyze (get before node) (get during node) events)))
                      (concat (map :value final) (for [n absent] {:node n})))
            injected? (boolean (some :completed-retry? rows))
            hard? (some #(pos? (:hard-failures %)) rows)
            complete (fn [row]
                       (and (true? (:snapshot-fresh? row))
                            (number? epoch) (number? cycle)
                            (= 2 (count (:certificate row)))
                            (every? nat-int? (:certificate row))
                            (== epoch (first (:certificate row))) (< cycle (second (:certificate row)))
                            (pos-int? (:expected-objects row)) (>= (:expected-objects row) retry/minimum-seed)
                            (pos-int? (:expected-bytes row)) (true? (:continuous? row))
                            (every? nat-int? ((juxt :observed-objects :dirty-pending-buckets
                                                   :hard-failures :observed-bytes :requeued) row))
                            (true? (:inventory-matches? row))))
            errors (into
                    (cond-> []
                      (some #(= :fail (:type %)) final)
                      (conj {:type :endpoint-verification-failed})
                      (< 1 (count (set (map (juxt :expected-objects :expected-bytes)
                                              (filter #(and (:expected-objects %) (:expected-bytes %)) rows)))))
                      (conj {:type :inconsistent-acknowledged-counts}))
                    (for [{:keys [node observed-objects expected-objects inventory-matches?
                                  expected-bytes observed-bytes dirty-pending-buckets hard-failures]} rows
                          reason (cond-> []
                                   (pos? (or hard-failures 0)) (conj :scanner-disk-bucket-scan-failed)
                                   (and observed-bytes expected-bytes
                                        (not= observed-bytes expected-bytes)) (conj :usage-byte-count-mismatch)
                                   (pos? (or dirty-pending-buckets 0)) (conj :dirty-pending-buckets-nonzero)
                                   (false? inventory-matches?) (conj :inventory-mismatch)
                                   (and observed-objects expected-objects
                                        (not= observed-objects expected-objects)) (conj :usage-object-count-mismatch))]
                      {:node node :type reason}))
            missing (cond-> []
                      (or (< (count nodes) 3) (not= nodes (set (map :node rows)))
                          (not= (count nodes) (count final)) (not-every? complete rows)
                          (not-every? #(= :ok (:type %)) final)) (conj :all-endpoints)
                      (not (or injected? (some :failed-retry? rows))) (conj :local-checkpoint-retry)
                      (some :unmatched-retry? rows) (conj :unmatched-checkpoint-retry)
                      (or (not (nodes node)) (not= nodes (set (keys before)) (set (keys during))))
                      (conj :drive-contention))]
        ;; Diagnostics survive an unexercised retry path without attributing
        ;; unrelated dirty state to a RetryBucket that never happened.
        {:valid? (cond hard? false (not injected?) :unknown (seq errors) false (seq missing) :unknown :else true)
         :missing-evidence missing :errors errors
         :evidence (mapv #(select-keys % [:node :periodic-saves :save-failures :publication :requeued
                                          :completed-retry? :failed-retry? :unmatched-retry? :hard-failures]) rows)}))))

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

(defn- verified-observed-row?
  [row]
  (and (map? row)
       (explicit-converged-ok? row)
       (non-neg-int? (map-field row "objects" :objects "objects_count" :objects_count :objects-count))
       (non-neg-int? (map-field row "size" :size))
       (pos? (or (timestamp->ms (map-field row "completed_at" :completed_at :completed-at)) 0))))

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

(defn- observation
  "Normalize DataUsageInfo SystemTime and AccountInfo Unix milliseconds."
  [row]
  (when (verified-observed-row? row)
    [(bigint (map-field row "objects" :objects "objects_count" :objects_count :objects-count))
     (bigint (map-field row "size" :size))
     (timestamp->ms (map-field row "completed_at" :completed_at :completed-at))]))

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
        target-bucket (or (some-> (:bucket test) key-name-str)
                          (some-> (map-field v :bucket "bucket") key-name-str)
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
                           du-obs (observation du-obs-row)
                           acct-cert? (when acct-ok? (boolean (acct-certified-row? acct-row)))
                           ;; A completed scan_progress can reset on the next
                           ;; sweep. Only observed_usage proves retention.
                           acct-obs (observation (map-field acct-row "observed_usage" :observed_usage :observed-usage))]
                       [b {:du-certified? du-cert?
                           :du-observed? (some? du-obs)
                           :same-observation? (and (some? du-obs) (= du-obs acct-obs))
                           :du-incarnation (or (row-incarnation du-row)
                                               (row-incarnation du-obs-row)
                                               (when (= b target-bucket) target-inc))
                           :acct-certified? acct-cert?
                           :acct-observed? (some? acct-obs)
                           :acct-present? (map? acct-row)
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
        target (get bucket-views target-bucket)
        ;; Strict /rustfs/admin/v5/cluster?view=DETAIL only serves certified/carried totals once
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
     :target-observed? (and target-evidenced? (:same-observation? target))
     ;; The client reads DataUsageInfo before AccountInfo. On this workload
     ;; there is no bucket recreation. A later account row may already be
     ;; certified, but must not revert to progress alone after an observation.
     :missing-projection? (and (:scanner-append-only? test)
                               (not (:scanner-account-progress-only? test))
                               (:du-observed? target) acct-ok?
                               (:acct-present? target)
                               (not (:acct-observed? target))
                               (not (:acct-certified? target)))
     :measured-triad? (boolean measured-triad?)
     :bucket-views bucket-views
     :complete-coverage? (boolean complete-certified-coverage?)
     :info-unavailable? (and info-ok? (info-usage-unavailable? v))}))

(defn usage-poll-evidence?
  "Stop bounded sampling only when the same evidence the checker needs is present."
  [test op evidence]
  (and (= :scanner-usage-poll (:f op))
       (= :ok (:type op))
       (get (poll-triad-view (:value op) test) evidence)))

(defn- update-surface-state
  [prior prev surface cert-now? obs-now? inc-val init-entry poll-index bucket errors]
  ;; Only publications completed before this invocation can prove regression.
  ;; Merge evidence into the latest high-water mark, including concurrent reads.
  (let [prior-inc (:incarnation prior)
        prev-inc (:incarnation prev)
        regressed? (and (or (nil? inc-val) (nil? prior-inc) (= inc-val prior-inc))
                        (or (and (:certified? prior) (not cert-now?))
                            (and (:observed? prior) (not cert-now?) (not obs-now?))))
        next-prev (cond
                    (or (nil? inc-val) (nil? prev-inc) (= inc-val prev-inc))
                    {:certified? (or (:certified? prev) cert-now?)
                     :observed? (or (:observed? prev) obs-now?)
                     :incarnation (or inc-val prev-inc)}

                    ;; A late reply from the old incarnation must not undo a
                    ;; concurrent transition to a new bucket of the same name.
                    (= inc-val prior-inc) prev

                    :else {:certified? cert-now? :observed? obs-now? :incarnation inc-val})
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

(defn- record-poll
  [test {:keys [seen errors pending] :as state} [pos op]]
  (let [p (:process op)]
    (if (= :invoke (:type op))
      ;; Persistent maps share structure. Retain a snapshot only while in flight.
      (assoc-in state [:pending p] {:start pos :prior seen})
      (let [{:keys [start prior]} (get pending p {:start pos :prior seen})
            state (update state :pending dissoc p)]
        (if-not (map? (:value op))
          state
          (let [{:keys [du-ok? acct-ok? target-evidenced? target-observed? measured-triad?
                        bucket-views complete-coverage? info-unavailable? missing-projection?]}
                (poll-triad-view (:value op) test)
                [seen' errors']
                (reduce-kv
                 (fn [[s errs] b {:keys [du-certified? du-observed? du-incarnation
                                         acct-certified? acct-observed? acct-initial-scan acct-incarnation]}]
                   (let [;; RustFS 1.1.0 only exposes provisional observations
                         ;; for the active publication epoch. Certified rows
                         ;; remain comparable across leadership changes.
                         epoch (get-in op [:value :data-usage :scanner-epoch])
                         du-state (fn [snapshot]
                                    (let [du (get-in snapshot [b :du])]
                                      (if (and (:scanner-account-progress-only? test)
                                               (number? epoch) (number? (:epoch du))
                                               (> epoch (:epoch du)))
                                        (dissoc du :observed?)
                                        du)))
                         [du errs] (if du-ok?
                                     (update-surface-state (du-state prior) (du-state s)
                                                           :datausageinfo du-certified? du-observed? du-incarnation
                                                           ::not-found (:index op) b errs)
                                     [(get-in s [b :du]) errs])
                         [acct errs] (if acct-ok?
                                       (update-surface-state (get-in prior [b :acct]) (get-in s [b :acct])
                                                             :accountinfo acct-certified? acct-observed? acct-incarnation
                                                             acct-initial-scan (:index op) b errs)
                                       [(get-in s [b :acct]) errs])]
                     [(assoc s b {:du (if (and du-ok? (number? epoch))
                                        (assoc du :epoch (max epoch (or (get-in s [b :du :epoch]) 0)))
                                        du)
                                  :acct acct}) errs]))
                 [seen errors] bucket-views)]
            (cond-> (assoc state :seen seen' :errors errors')
              missing-projection?
              (update :errors conj {:type :missing-account-observed-usage
                                    :poll-index (:index op) :bucket (:bucket test)})
              (and complete-coverage? info-unavailable?)
              (update :errors conj {:type :server-info-usage-unavailable-after-complete-coverage
                                    :poll-index (:index op)})

              (and (= :ok (:type op)) target-evidenced?)
              (update :samples conj {:start start :end pos :observed? target-observed?
                                     :measured? measured-triad?}))))))))

(defn- restart-evidence
  "A dedicated restart campaign must actually stop a configured node, start
  every victim again, then finish the readiness barrier. Jepsen emits :info
  for both the request (e.g. :one) and the per-node result."
  [{:keys [scanner-append-only? faults nodes]} indexed]
  (let [[stop start] (case (set faults)
                       #{:kill} [:kill :start]
                       #{:crash-all} [:crash-all :restart-all]
                       nil)
        nodes (set nodes)]
    (when (and scanner-append-only? stop)
      (let [valid-report? (fn [v status]
                            (and (seq v) (every? nodes (keys v))
                                 (or (= :kill stop) (= nodes (set (keys v))))
                                 (every? #{status} (vals v))))
            {:keys [killed? pending ready-at invalid?]}
            (reduce
             (fn [state [i {:keys [process type f value exception error]}]]
               (if-not (= :nemesis process)
                 state
                 (let [transition? (or (= f stop) (= f start))
                       state (if transition? (dissoc state :ready-at) state)]
                   (cond
                     (or exception error (not (#{:info :ok} type))) state

                     (and transition? (map? value))
                     (cond
                       (and (= f stop) (valid-report? value :killed))
                       (-> state (assoc :killed? true) (update :pending into (keys value)))

                       (and (= f start) (valid-report? value :started))
                       (update state :pending #(apply disj % (keys value)))

                       :else (assoc state :invalid? true))

                     (and (= :wait-cluster-ready f) (= :all-nodes-ready value))
                     (assoc state :ready-at i)

                     :else state))))
             {:pending #{}} indexed)]
        {:ready-at ready-at
         :missing (cond-> []
                    (not killed?) (conj :confirmed-node-kill)
                    invalid? (conj :complete-restart-node-reports)
                    (seq pending) (conj :restart-of-killed-nodes)
                    (not ready-at) (conj :cluster-ready-after-restart))}))))

(defn- usage-poll-analysis
  "Test each surface independently, even if another route failed. Reset
  evidence must come from entire polls on the correct side of the reset.
  Completion-only archived histories use point observations."
  [test history legacy-mode?]
  (let [indexed (map-indexed vector history)
        resets (keep (fn [[i op]] (when (contains? usage-reset-ops (:f op)) i)) indexed)
        polls (filter (fn [[_ op]] (= :scanner-usage-poll (:f op))) indexed)
        {:keys [errors samples]} (reduce (partial record-poll test)
                                         {:seen {} :pending {} :errors [] :samples []} polls)
        recovery (restart-evidence test indexed)
        boundary (or (:ready-at recovery) (last resets))
        after (if boundary (filter #(> (:start %) boundary) samples) samples)
        acks (keep (fn [[i op]] (when (and (= :scanner-put (:f op)) (= :ok (:type op))) i)) indexed)
        last-ack (last acks)
        live (when last-ack
               (filter #(and (< (first acks) (:start %)) (< (:end %) last-ack)) samples))
        observed (count (filter :observed? live))
        missing (when-not legacy-mode?
                  (cond-> (vec (:missing recovery))
                    (empty? samples) (conj :triad-usage-polls)
                    (and (seq resets) (not-any? #(< (:end %) (first resets)) samples))
                    (conj :pre-reset-triad-usage-poll)
                    (and (seq resets) (empty? after)) (conj :post-reset-triad-usage-poll)
                    (not-any? :measured? after) (conj :measured-triad-usage-poll)
                    (and (:scanner-append-only? test) (empty? live))
                    (conj :triad-between-acknowledged-writes)
                    (and (:scanner-append-only? test) (zero? observed))
                    (conj :live-observed-usage)))]
    {:errors errors
     :poll-counts {:target (count samples)
                   :measured (count (filter :measured? after))
                   :live (count live)
                   :live-observed observed}
     :missing-evidence (vec missing)}))

(defn- append-only-analysis
  "Check acknowledged keys against the independent paginated LIST. Other keys
  may be preloaded or indeterminate writes. Never infer a loss from a failed LIST."
  [history raw-v]
  (let [listed (:listed-keys raw-v)
        acked (for [op history :when (and (= :scanner-put (:f op)) (= :ok (:type op)))]
                (get-in op [:value :key]))
        inventory (when (sequential? listed) (set listed))
        lost (when inventory (remove inventory (remove nil? acked)))]
    {:errors (cond-> []
               (some #(= :scanner-delete (:f %)) history)
               (conj {:type :delete-in-append-only-history})
               (not= (count acked) (count (set acked)))
               (conj {:type :overwrite-in-append-only-history})
               (and inventory (or (not= (count listed) (count inventory))
                                  (not= (count inventory) (:expected-objects raw-v))))
               (conj {:type :inconsistent-append-only-inventory})
               (seq lost)
               (conj {:type :acknowledged-put-missing-from-list :count (count lost)
                      :examples (vec (take 5 lost))}))
     :missing-evidence (cond-> []
                         (nil? inventory) (conj :append-only-inventory)
                         (or (empty? acked) (some nil? acked)) (conj :acknowledged-put-keys))}))

(defn- non-blank-str
  [s]
  (when (and (string? s) (not (str/blank? s)))
    s))

(defn- quiet-triad-verify-analysis
  "Verify numeric convergence, raw AccountInfo consistency, target-bucket
  identity, and certificate/incarnation fencing across `datausageinfo`,
  `accountinfo`, and `/rustfs/admin/v5/cluster?view=DETAIL` on the quiet, post-fence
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

            ;; The last response on timeout can predate the quiet fence.
            ;; It has diagnostic value, but is not a post-write certificate.
            (and (= :certified (:usage-state raw-v)) (not (:admin-unavailable? raw-v))
                 (or (and (non-neg-int? du-total-objs) (non-neg-int? expected-objs)
                          (< du-total-objs expected-objs))
                     (and (non-neg-int? du-total-bytes) (non-neg-int? expected-bytes)
                          (< du-total-bytes expected-bytes))))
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

(defn- check-usage-final
  [test history poll-analysis final-op]
  (let [raw-v (when (= :ok (:type final-op)) (:value final-op))
        v (when (= :ok (:type final-op)) (measured final-op))
        target-bucket (or (non-blank-str (key-name-str (map-field raw-v :bucket "bucket")))
                          (non-blank-str (key-name-str (:bucket test))))
        legacy-mode? (and (true? (:legacy-usage-poll? test)) (not (:scanner-append-only? test)))
        allow-unincarnated-acct? (or (true? (:allow-unincarnated-account-info? test))
                                     (true? (:legacy-account-info-incarnation? test)))
        {poll-errors :errors poll-missing :missing-evidence counts :poll-counts} poll-analysis
        append-only? (:scanner-append-only? test)
        inventory (when append-only? (append-only-analysis history raw-v))
        {quiet-errors :errors quiet-missing :missing-evidence}
        (quiet-triad-verify-analysis raw-v target-bucket legacy-mode? allow-unincarnated-acct?)
        errors
        (cond-> (into (vec poll-errors) (:errors inventory))
          (#{:usage-not-durable :partial} (:usage-state v))
          (conj {:type :usage-not-durable-or-partial :state (:usage-state v)})

          (and (= :certified (:usage-state v)) (number? (:expected-objects v))
               (number? (:observed-objects v)) (not (== (:expected-objects v) (:observed-objects v))))
          (conj {:type :usage-count-mismatch :expected (:expected-objects v) :observed (:observed-objects v)})

          (and v (pos? (or (:bucket-failure-debt v) 0)))
          (conj {:type :uncleared-bucket-failure-debt :debt (:bucket-failure-debt v)})

          ;; Older clients derived false from an empty durability timestamp
          ;; even when no scanner leader had been observed. Preserve explicit
          ;; save failures, but do not infer a failed restore from that gap.
          (or (= "failed" (str/lower-case (str (:usage-save-result raw-v))))
              (and (false? (:readonly-tmp-restore-ok? v))
                   (or (:usage-state v) (not (:admin-unavailable? raw-v)))))
          (conj {:type :readonly-tmp-usage-restore-failed})

          (and v (false? (:legacy-floor-self-healed? v)))
          (conj {:type :usage-floor-load-failed-deadlock})

          (and v (false? (:ilm-decrement-reflected? v)))
          (conj {:type :usage-did-not-decrement-after-ilm-expiry})

          (and v (pos? (or (:certified-bucket-quota-503s v) 0)))
          (conj {:type :cluster-wide-quota-503-during-scan :count (:certified-bucket-quota-503s v)})

          (seq quiet-errors)
          (into quiet-errors))
        ;; Some releases expose pending work without a failure counter.
        ;; A pending bucket is not proof of failed work or a failed save.
        ;; Keep explicit debt (including legacy history) authoritative.
        dirty? (contains? raw-v :dirty-pending-buckets)
        pending (:dirty-pending-buckets raw-v)
        counter-missing (when (and dirty? (not (and (number? pending) (zero? pending))))
                          [:pending-bucket-convergence])
        exempt (cond-> #{}
                 append-only? (conj :ilm-decrement-reflected? :certified-bucket-quota-503s)
                 (and dirty? (not (contains? raw-v :bucket-failure-debt)))
                 (conj :bucket-failure-debt))
        base-verdict (verdict :scanner-usage-verify final-op v errors exempt)
        missing (into [] (concat (:missing-evidence base-verdict) counter-missing poll-missing quiet-missing
                                 (:missing-evidence inventory)))
        fence-mode (cond
                     legacy-mode? :legacy-usage-poll
                     allow-unincarnated-acct? :account-info-unincarnated-compat
                     :else :strict-two-sided)]
    {:valid? (cond
               (seq errors) false
               (seq missing) :unknown
               :else (:valid? base-verdict))
     :incarnation-fence-mode fence-mode
     :poll-counts counts
     :missing-evidence missing
     :errors errors}))

(defn scanner-usage-convergence-checker
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [legacy? (and (:legacy-usage-poll? test) (not (:scanner-append-only? test)))
            polls (usage-poll-analysis test history legacy?)
            nodes (set (topo/site-a-nodes test))
            ;; A live regression invalidates the run, but does not turn a
            ;; successful post-heal LIST into a missing coordinator.
            check-final (partial check-usage-final test history
                                 (if (seq nodes) (select-keys polls [:poll-counts]) polls))]
        (if (empty? nodes)
          ;; Offline histories without a configured cluster use a single final.
          (check-final (last-verification history :scanner-usage-verify))
          (let [recovered (reduce (fn [ops op]
                                    (cond
                                      (usage-reset-ops (:f op)) []
                                      (and (= :scanner-usage-verify (:f op))
                                           (#{:ok :fail :info} (:type op))) (conj ops op)
                                      :else ops)) [] history)
                node-of #(some-> (get-in % [:value :node]) topo/node-name)
                checks (mapv #(assoc (check-final %) :node (node-of %)) recovered)
                valid-nodes (set (keep #(when (true? (:valid? %)) (:node %)) checks))
                missing (set (remove valid-nodes nodes))
                counts (frequencies (map :node checks))
                errors (vec (distinct (concat (:errors polls) (mapcat :errors checks))))
                values (keep #(when (= :ok (:type %)) (:value %)) recovered)
                divergent (filterv #(> (count (set (keep % values))) 1)
                                   [:bucket-incarnation :expected-objects :expected-bytes])
                errors (cond-> errors
                         (seq divergent) (conj {:type :usage-final-disagreement :fields divergent}))]
            {:valid? (cond
                       (seq errors) false
                       (or (seq (:missing-evidence polls)) (seq missing)
                           (not= counts (zipmap nodes (repeat 1)))) :unknown
                       :else true)
             :incarnation-fence-mode (:incarnation-fence-mode (first checks))
             :poll-counts (:poll-counts polls)
             :final-counts counts
             :missing-nodes missing
             :missing-evidence (vec (distinct (concat (:missing-evidence polls)
                                                      (mapcat :missing-evidence checks))))
             :errors errors}))))))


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

              (and v (false? (:same-set-recovered? raw)))
              (conj {:type :same-set-repair-incomplete})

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
        (let [res (verdict :scanner-mrf-verify final-op v errors)
              res (if (and (or (:mrf-same-set? test) (contains? raw :same-set-recovered?)) (nil? (:same-set-recovered? raw)))
                    (-> res (assoc :valid? (if (seq errors) false :unknown)) (update :missing-evidence conj :same-set-recovered?))
                    res)]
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
      (seq sample-pts) (if-let [end-pt (when (number? (:final-cycle v))
                                         [(long (or (:final-epoch v) 0)) (long (:final-cycle v))])]
                         (conj sample-pts end-pt)
                         sample-pts)
      (seq explicit-pts) explicit-pts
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
        boot (first-index :scanner-hdd-start #(= :ok (:type %)))
        {:keys [before after leader]} (:value (get events boot))
        switched? (and (= nodes (set (keys before)) (set (keys after)))
                       (nodes (:node leader))
                       (every? (fn [n]
                                 (let [a (before n) b (after n)]
                                   (and (false? (:enabled? a)) (true? (:enabled? b))
                                        (every? #(and (pos-int? (:pid %)) (seq (:start-ticks %)))
                                                [(:process a) (:process b)])
                                        (not= (:process a) (:process b))))) nodes))
        observation (:orphan-observations v)
        control? (true? (:scanner-hdd-control? test))
        covered? (and (= nodes (set (keys observation)))
                      (every? nat-int? (vals observation))
                      (= control? (:control? v))
                      (if control?
                        (and (false? (:orphan-residue-injected? v)) (every? zero? (vals observation)))
                        (and (true? (:orphan-residue-injected? v)) (some pos? (vals observation)))))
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
        end-point (when (and (nat-int? (:final-epoch v)) (nat-int? (:final-cycle v)))
                    [(:final-epoch v) (:final-cycle v)])
        post-write? (and (seq samples)
                         (= fence (normalize-cycle-point (:value (last samples))))
                         (not-any? #(= :put (:f %))
                                   (rest (drop-while #(not= % (last samples)) window))))
        bad (keep (fn [[n row]]
                    (when (or (:error row) (false? (:payloads-match? row)) (false? (:list-matches? row))
                              (and (number? (:observed-objects row))
                                   (not= (:expected-objects v) (:observed-objects row))))
                      {:type :replica-mismatch :node n :row row}))
                  replicas)
        complete? (fn [{:keys [certificate observed-objects usage-state bkp-timeouts
                                payloads-match? list-matches? status snapshot bucket-incarnation]}]
                    (and fence end-point (= 2 (count certificate)) (every? nat-int? certificate)
                         (= 200 status) (seq bucket-incarnation)
                         (true? (get snapshot "snapshot_view"))
                         (true? (get snapshot "usage_snapshot_complete"))
                         (true? (get snapshot "usage_snapshot_converged"))
                         (false? (get snapshot "usage_snapshot_partial"))
                         (= (first fence) (first certificate))
                         (pos? (compare certificate fence))
                         (not (neg? (compare end-point certificate)))
                         (= :certified usage-state) (number? observed-objects)
                         (nat-int? bkp-timeouts) (true? payloads-match?) (true? list-matches?)))]
    {:missing (cond-> []
                (not (and boot start (< boot start) switched?)) (conj :scanner-restart)
                (not covered?) (conj :orphan-residue)
                (not post-write?) (conj :post-write-fence)
                (not= 1 (count (set (map :bucket-incarnation (vals replicas))))) (conj :bucket-incarnation)
                (not (and (number? (:dirty-pending-buckets v))
                          (zero? (:dirty-pending-buckets v))
                          (#{"success" "saved"} (:last-usage-save-result v)))) (conj :settled-publication)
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
             debt-known? (and (evidence-value? :bucket-failure-debt (:bucket-failure-debt v))
                              (hdd-debt/valid-sample? test v))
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

                               (and v (not debt-known?))
                               (conj :bucket-failure-debt)

                               (and (number? (:dirty-pending-buckets v))
                                    (pos? (:dirty-pending-buckets v)))
                               (conj :pending-bucket-convergence)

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

               (and v (or (and debt-known? (pos? (:bucket-failure-debt v)))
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
          ;; The issue reports a stalled scan. Expose the observed scan outcome
          ;; separately from the latency policy and the internal debt gauge.
          :scanner-completion
          (cond
            (some #(not (str/starts-with? (name (:type %)) "foreground-")) errors) false
            (seq (remove #{:bucket-failure-debt} missing)) :unknown
            :else true)
          :failure-debt (when debt-known? (:bucket-failure-debt v))
          :debt-sample (when debt-known? (:debt-sample v))
          :expected-objects (:expected-objects v)
          :control? (boolean (:scanner-hdd-control? test))
          :orphan-observations (:orphan-observations v)
          :scanner-restart-verified? (not (some #{:scanner-restart} (:missing run)))
          :fg-phase fg-phase-key
          :cycle-observations cycle-pts
          :put-stats put-stats
          :get-stats get-stats
          :errors errors})))))
