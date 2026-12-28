(ns rustfs.jepsen.sla-checker
  "Phase-aware Foreground Performance SLA and Anti-Vacuity checker for RustFS
  Data Scanner Jepsen runs.

  Replaces plot-only perf inspection with hard SLA gates across phases:
    - `:baseline`       -> Scanner disabled (reference throughput & tail latency)
    - `:scanner-active` -> All 6 ScannerWorkSources active under default production pacing
    - `:scanner-fault`  -> Active scanner + injected faults (`:slow-disk`, `:silent-bitrot`, `:drive`)
    - `:recovery`       -> Post-heal steady-state recovery verification

  Enforces:
    1. Anti-Vacuity gate (`:vacuous-idle-scanner` if scanned objects == 0 or any
       required `ScannerWorkSource` produced zero delta)
    2. Steady-state tail latency ratio (`p99_active / p99_baseline <= sla-p99-ratio`),
       optional absolute p99 bound (`<= sla-p99-ms`), throughput retention
       (`tput_active / tput_baseline >= sla-min-tput-ratio`), and zero non-fault error rate
    3. Disk I/O budget adherence and active pacing/throttling engagement under load
    4. Post-fault recovery SLA and scanner concurrency limit recovery (`> 1`)."
  (:require [jepsen.checker :as checker]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.topology :as topo]))

(def ^:private control-ops
  #{:phase-marker
    :phase-transition
    :reconfigure-cluster
    :telemetry-sample
    :telemetry-summary
    :all-in-one-fence
    :all-in-one-verify
    :seed-scanner-debt})

(defn- percentile-at
  [sorted-vec p]
  (let [n (count sorted-vec)
        idx (-> (* (double p) (double n))
                Math/ceil
                long
                dec
                (max 0)
                (min (dec n)))]
    (double (nth sorted-vec idx))))

(defn compute-percentiles
  "Compute latency summary statistics (`:count`, `:min`, `:mean`, `:p50`, `:p90`,
  `:p95`, `:p99`, `:p999`, `:max`) over a numeric collection `values`.
  Returns `{:count 0}` when `values` is empty."
  [values]
  (let [nums (vec (sort (keep (fn [v]
                                (when (and (number? v) (not (Double/isNaN (double v))))
                                  (double v)))
                              values)))
        n (count nums)]
    (if (zero? n)
      {:count 0}
      {:count n
       :min (first nums)
       :mean (/ (reduce + 0.0 nums) (double n))
       :p50 (percentile-at nums 0.50)
       :p90 (percentile-at nums 0.90)
       :p95 (percentile-at nums 0.95)
       :p99 (percentile-at nums 0.99)
       :p999 (percentile-at nums 0.999)
       :max (peek nums)})))

(defn- op-latency-ms
  [invoke-op complete-op]
  (cond
    (number? (:latency-ns complete-op))
    (/ (double (:latency-ns complete-op)) 1e6)

    (number? (:latency-ms complete-op))
    (double (:latency-ms complete-op))

    (and (number? (:time invoke-op)) (number? (:time complete-op)))
    (max 0.0 (/ (double (- (long (:time complete-op)) (long (:time invoke-op)))) 1e6))

    :else nil))

(defn- summarize-op-records
  [records]
  (let [total (count records)
        ok-recs (filter #(= :ok (:type %)) records)
        fail-recs (filter #(= :fail (:type %)) records)
        info-recs (filter #(= :info (:type %)) records)
        ok-n (count ok-recs)
        fail-n (count fail-recs)
        info-n (count info-recs)
        starts (keep :invoke-time records)
        ends (keep :complete-time records)
        dur-s (if (and (seq starts) (seq ends))
                (max 1e-6 (/ (double (- (long (apply max ends)) (long (apply min starts)))) 1e9))
                0.0)
        lats (keep :latency-ms ok-recs)]
    {:total-ops total
     :ok-ops ok-n
     :fail-ops fail-n
     :info-ops info-n
     :error-rate (if (pos? total) (/ (double (+ fail-n info-n)) (double total)) 0.0)
     :duration-s dur-s
     :throughput-ops-s (if (pos? dur-s) (/ (double ok-n) dur-s) 0.0)
     :latency-ms (compute-percentiles lats)}))

(defn analyze-phase-ops
  "Analyze Jepsen `history` into per-phase and per-operation-type throughput,
  latency percentiles (in milliseconds), and error-rate statistics.

  Pairs `:invoke` events with matching `:ok`/`:fail`/`:info` completions by `:process`,
  preferring explicit `:latency-ns`/`:latency-ms` on completions and falling back to
  Jepsen nanosecond `:time` deltas. Phase membership is taken from `:phase` on the
  completion/invoke op or from `:phase-marker` events in the history."
  [history]
  (let [{:keys [completed]}
        (reduce
         (fn [{:keys [pending current-phase completed] :as acc} op]
           (cond
             (= :nemesis (:process op))
             acc

             (and (= :phase-marker (:f op)) (#{:ok :info :invoke} (:type op)))
             (if-let [p (or (:phase op) (get-in op [:value :phase]))]
               (assoc acc :current-phase p)
               acc)

             (contains? control-ops (:f op))
             acc

             (= :invoke (:type op))
             (let [p (or (:phase op) current-phase :default)]
               (assoc-in acc [:pending (:process op)] (assoc op :phase p)))

             (#{:ok :fail :info} (:type op))
             (let [inv (get pending (:process op))
                   phase (or (:phase op) (:phase inv) current-phase :default)
                   lat-ms (op-latency-ms inv op)
                   rec {:f (:f op)
                        :type (:type op)
                        :phase phase
                        :latency-ms lat-ms
                        :invoke-time (or (:time inv) (:time op))
                        :complete-time (:time op)}]
               (-> acc
                   (update :pending dissoc (:process op))
                   (update :completed conj rec)))

             :else acc))
         {:pending {} :current-phase :default :completed []}
         history)
        by-phase (group-by :phase completed)]
    (into (sorted-map)
          (for [[phase recs] by-phase]
            (let [overall (summarize-op-records recs)
                  by-op (into (sorted-map)
                              (for [[f op-recs] (group-by :f recs)]
                                [f (summarize-op-records op-recs)]))]
              [phase (assoc overall :by-op by-op)])))))

(defn- extract-phase-telemetry
  "Resolve per-phase telemetry delta summaries from `:telemetry-summary` ops,
  `:telemetry-sample` ops, or `(:telemetry-atom test)`."
  [test history opts]
  (let [summary-ops (filter #(and (= :telemetry-summary (:f %))
                                  (#{:ok :info} (:type %))
                                  (map? (:value %)))
                            history)
        explicit-by-phase (reduce (fn [acc op]
                                    (let [v (:value op)]
                                      (if (map? (:phases v))
                                        (merge acc (:phases v))
                                        (if-let [p (or (:phase op) (:phase v))]
                                          (assoc acc p v)
                                          acc))))
                                  {}
                                  summary-ops)
        sample-ops (->> history
                        (filter #(and (= :telemetry-sample (:f %))
                                      (#{:ok :info} (:type %))
                                      (map? (:value %))))
                        (map :value))
        atom-samples (when-let [a (:telemetry-atom test)] @a)
        all-samples (if (seq sample-ops) sample-ops atom-samples)
        derived-by-phase (if (seq all-samples)
                           (into {}
                                 (for [[phase snaps] (group-by #(or (:phase %) :default) all-samples)]
                                   [phase (metrics/telemetry-delta-summary snaps opts)]))
                           {})]
    (merge derived-by-phase explicit-by-phase)))

(defn- work-source-active?
  [src-delta]
  (and (map? src-delta)
       (pos? (long (:checked src-delta 0)))
       (pos? (+ (long (:queued src-delta 0))
                (long (:executed src-delta 0))))))

(defn- observed-phase-markers
  [history]
  (into #{}
        (keep (fn [op]
                (when (and (= :phase-marker (:f op))
                           (#{:ok :info :invoke} (:type op)))
                  (or (:phase op) (get-in op [:value :phase]))))
              history)))

(defn foreground-sla-checker
  "Jepsen checker enforcing Foreground SLA & Anti-Vacuity gates across phases.

  Options (may be provided via `opts` or on the `test` map):
    - `:sla-p99-ratio`          max `p99(:scanner-active) / p99(:baseline)` (default `1.20`)
    - `:sla-p99-ms`             optional absolute ceiling on `p99(:scanner-active)` in ms
    - `:sla-min-tput-ratio`     min `tput(:scanner-active) / tput(:baseline)` (default `0.92`)
    - `:fault-max-error-rate`   max error rate during `:scanner-fault` (default `0.50`)
    - `:fault-p99-ratio`        optional max `p99(:scanner-fault) / p99(:baseline)`
    - `:fault-p99-ms`           optional absolute ceiling on `p99(:scanner-fault)` in ms
    - `:recovery-p99-ratio`     max `p99(:recovery) / p99(:baseline)` (default `1.25`)
    - `:min-objects-scanned`    anti-vacuity floor on active phase scanned objects (default `1`)
    - `:required-work-sources`  sources that must show positive delta during `:scanner-active`
                                (default all 6 `metrics/canonical-work-sources`)
    - `:require-pacing-events?` require positive pacing/budget wait events under foreground load (default `true`)
    - `:budget-burst-tolerance` per-disk I/O budget burst multiplier (default `1.25`)"
  ([] (foreground-sla-checker {}))
  ([opts]
   (reify checker/Checker
     (check [_ test history _checker-opts]
       (let [cfg (merge {:sla-p99-ratio 1.20
                         :sla-p99-ms nil
                         :sla-min-tput-ratio 0.92
                         :fault-max-error-rate 0.50
                         :fault-p99-ratio nil
                         :fault-p99-ms nil
                         :recovery-p99-ratio 1.25
                         :min-objects-scanned 1
                         :required-work-sources metrics/canonical-work-sources
                         :require-pacing-events? true
                         :budget-burst-tolerance 1.25}
                        (select-keys (or test {})
                                     [:sla-p99-ratio :sla-p99-ms :sla-min-tput-ratio
                                      :fault-max-error-rate :fault-p99-ratio :fault-p99-ms
                                      :recovery-p99-ratio :min-objects-scanned
                                      :required-work-sources :require-pacing-events?
                                      :budget-burst-tolerance
                                      :require-fault-phase? :require-recovery?])
                        opts)
             phases (analyze-phase-ops history)
             markers (observed-phase-markers history)
             telemetry (extract-phase-telemetry test history cfg)
             baseline (:baseline phases)
             active (:scanner-active phases)
             fault-phase (:scanner-fault phases)
             recovery (:recovery phases)
             ;; Require explicit :scanner-active telemetry; never silently fall back to :default.
             active-tel (:scanner-active telemetry)
             recovery-tel (:recovery telemetry)
             fault-present? (or (some? fault-phase)
                                (contains? markers :scanner-fault)
                                (true? (:require-fault-phase? cfg)))
             recovery-present? (or (some? recovery)
                                   (contains? markers :recovery)
                                   (true? (:require-recovery? cfg)))]
         (if (or (nil? baseline) (zero? (:ok-ops baseline 0))
                 (nil? active) (zero? (:ok-ops active 0))
                 (nil? active-tel))
           {:valid? :unknown
            :reason :missing-sla-evidence
            :phases phases
            :telemetry telemetry
            :errors []}
           (let [base-p99 (double (get-in baseline [:latency-ms :p99] 0.0))
                 act-p99 (double (get-in active [:latency-ms :p99] 0.0))
                 base-tput (double (:throughput-ops-s baseline 0.0))
                 act-tput (double (:throughput-ops-s active 0.0))
                 invalid-baseline? (or (<= base-p99 0.0) (<= base-tput 0.0))
                 p99-ratio (when (pos? base-p99) (/ act-p99 base-p99))
                 tput-ratio (when (pos? base-tput) (/ act-tput base-tput))
                 scanned (long (:objects-scanned-delta active-tel 0))
                 ws-delta (:work-sources-delta active-tel {})
                 idle-sources (vec (remove #(work-source-active? (get ws-delta %))
                                           (:required-work-sources cfg)))
                 vacuous? (or (< scanned (long (:min-objects-scanned cfg 1)))
                              (seq idle-sources))
                 pacing-total (long (get-in active-tel [:pacing-delta :total-pacing-events]
                                            (+ (long (get-in active-tel [:pacing-delta :throttle-sleep-events] 0))
                                               (long (get-in active-tel [:pacing-delta :disk-io-budget-wait-events] 0))
                                               (long (get-in active-tel [:pacing-delta :yield-events] 0)))))
                 budget-ok? (not (false? (get-in active-tel [:disk-io-budget :within-budget?])))
                 budget-violations (vec (get-in active-tel [:disk-io-budget :violations] []))
                 fault-p99 (when (and fault-phase (pos? (:ok-ops fault-phase 0)))
                             (double (get-in fault-phase [:latency-ms :p99] 0.0)))
                 fault-p99-ratio (when (and fault-p99 (pos? base-p99))
                                   (/ fault-p99 base-p99))
                 fault-tput-ratio (when (and fault-phase (pos? base-tput))
                                    (/ (double (:throughput-ops-s fault-phase 0.0)) base-tput))
                 rec-p99 (when (and recovery (pos? (:ok-ops recovery 0)))
                           (double (get-in recovery [:latency-ms :p99] 0.0)))
                 rec-p99-ratio (when (and rec-p99 (pos? base-p99))
                                 (/ rec-p99 base-p99))
                 rec-concurrency (or (get-in recovery-tel [:concurrency-limit :last])
                                     (get-in recovery-tel [:concurrency-limit :min]))
                 errors
                 (cond-> []
                   ;; 0. Baseline Validity Gate
                   invalid-baseline?
                   (conj {:type :invalid-zero-baseline
                          :baseline-p99-ms base-p99
                          :baseline-tput base-tput})

                   ;; 1. Anti-Vacuity Gate
                   vacuous?
                   (conj {:type :vacuous-idle-scanner
                          :objects-scanned scanned
                          :min-objects-scanned (:min-objects-scanned cfg)
                          :idle-sources idle-sources})

                   ;; 2. Steady-State Foreground SLA Gates
                   (and p99-ratio (> p99-ratio (double (:sla-p99-ratio cfg))))
                   (conj {:type :p99-ratio-breach
                          :baseline-p99-ms base-p99
                          :active-p99-ms act-p99
                          :ratio p99-ratio
                          :limit (:sla-p99-ratio cfg)})

                   (and (number? (:sla-p99-ms cfg))
                        (> act-p99 (double (:sla-p99-ms cfg))))
                   (conj {:type :p99-absolute-breach
                          :active-p99-ms act-p99
                          :limit-ms (:sla-p99-ms cfg)})

                   (and tput-ratio (< tput-ratio (double (:sla-min-tput-ratio cfg))))
                   (conj {:type :throughput-collapse
                          :baseline-tput base-tput
                          :active-tput act-tput
                          :ratio tput-ratio
                          :min-ratio (:sla-min-tput-ratio cfg)})

                   (pos? (double (:error-rate baseline 0.0)))
                   (conj {:type :steady-state-error-rate-nonzero
                          :phase :baseline
                          :error-rate (:error-rate baseline)})

                   (pos? (double (:error-rate active 0.0)))
                   (conj {:type :steady-state-error-rate-nonzero
                          :phase :scanner-active
                          :error-rate (:error-rate active)})

                   ;; 3. Disk I/O Budget & Throttling Compliance Gate
                   (not budget-ok?)
                   (conj {:type :disk-io-budget-exceeded
                          :violations budget-violations})

                   (and (:require-pacing-events? cfg) (not vacuous?) (<= pacing-total 0))
                   (conj {:type :scanner-pacing-not-engaged
                          :pacing-delta (:pacing-delta active-tel)})

                   ;; 3b. Phase 3 (:scanner-fault) Liveness & Bounded-Degradation Gate
                   (and fault-present?
                        (or (nil? fault-phase)
                            (<= (long (:total-ops fault-phase 0)) 0)
                            (and (not (:fault-allow-zero-ok? cfg))
                                 (<= (long (:ok-ops fault-phase 0)) 0))))
                   (conj {:type :scanner-fault-phase-hung
                          :phase :scanner-fault
                          :total-ops (:total-ops fault-phase 0)
                          :ok-ops (:ok-ops fault-phase 0)})

                   (and fault-phase
                        (number? (:fault-max-error-rate cfg))
                        (> (double (:error-rate fault-phase 0.0))
                           (double (:fault-max-error-rate cfg))))
                   (conj {:type :scanner-fault-error-rate-breach
                          :phase :scanner-fault
                          :error-rate (:error-rate fault-phase)
                          :max-error-rate (:fault-max-error-rate cfg)})

                   (and fault-p99-ratio
                        (number? (:fault-p99-ratio cfg))
                        (> fault-p99-ratio (double (:fault-p99-ratio cfg))))
                   (conj {:type :scanner-fault-p99-breach
                          :baseline-p99-ms base-p99
                          :fault-p99-ms fault-p99
                          :ratio fault-p99-ratio
                          :limit (:fault-p99-ratio cfg)})

                   (and fault-p99
                        (number? (:fault-p99-ms cfg))
                        (> fault-p99 (double (:fault-p99-ms cfg))))
                   (conj {:type :scanner-fault-p99-absolute-breach
                          :fault-p99-ms fault-p99
                          :limit-ms (:fault-p99-ms cfg)})

                   ;; 4. Post-Fault Recovery SLA & Concurrency Gate
                   (and recovery-present?
                        (or (nil? recovery)
                            (<= (long (:ok-ops recovery 0)) 0)))
                   (conj {:type :recovery-no-ok-ops
                          :phase :recovery
                          :total-ops (:total-ops recovery 0)
                          :ok-ops (:ok-ops recovery 0)})

                   (and rec-p99-ratio (> rec-p99-ratio (double (:recovery-p99-ratio cfg))))
                   (conj {:type :recovery-p99-breach
                          :baseline-p99-ms base-p99
                          :recovery-p99-ms rec-p99
                          :ratio rec-p99-ratio
                          :limit (:recovery-p99-ratio cfg)})

                   (and recovery (pos? (double (:error-rate recovery 0.0))))
                   (conj {:type :recovery-error-rate-nonzero
                          :phase :recovery
                          :error-rate (:error-rate recovery)})

                   (and (or recovery-present? (some? recovery-tel))
                        (not (and (number? rec-concurrency)
                                  (>= (long rec-concurrency)
                                      (long (topo/expected-min-set-concurrency test))))))
                   (conj {:type :scanner-concurrency-not-recovered
                          :concurrency-limit rec-concurrency}))
                 primary-reason (cond
                                  invalid-baseline? :invalid-zero-baseline
                                  vacuous? :vacuous-idle-scanner
                                  (seq errors) (:type (first errors))
                                  :else :sla-passed)]
             {:valid? (empty? errors)
              :reason primary-reason
              :phases phases
              :ratios (cond-> {}
                        p99-ratio (assoc :p99-ratio p99-ratio)
                        tput-ratio (assoc :tput-ratio tput-ratio)
                        fault-p99-ratio (assoc :fault-p99-ratio fault-p99-ratio)
                        fault-tput-ratio (assoc :fault-tput-ratio fault-tput-ratio)
                        rec-p99-ratio (assoc :recovery-p99-ratio rec-p99-ratio))
              :telemetry telemetry
              :errors errors})))))))
