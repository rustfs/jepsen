(ns rustfs.jepsen.metrics
  "Pure-Clojure Prometheus text exposition parser and unified RustFS cluster
  telemetry collector.

  Scrapes per-node:
    1. `/rustfs/admin/v5/scanner?view=DETAIL` (all 6 `ScannerWorkSource` counters,
       `pacing_pressure`, `disk_io_budget`, `bitrot_status`, `lifecycle_expiry`,
       `lifecycle_transition`, `usage_freshness`)
    2. `/rustfs/admin/v5/dataUsage?view=DETAIL`
    3. `/rustfs/admin/v5/healResponsibilities?view=SUMMARY`
    4. `/rustfs/admin/v5/replicationMetrics?bucket=<bucket>&view=DETAIL` & `/rustfs/admin/v5/replicationFailures?bucket=<bucket>&view=DETAIL`
    5. `/rustfs/admin/v3/site-replication/status`
    6. Prometheus exposition endpoint (configurable `--metrics-path`, default `/metrics`)

  Persists time-series snapshots to `telemetry.jsonl` and computes per-phase
  deltas for Anti-Vacuity and Foreground SLA verification."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.topology :as topo]))

(def canonical-work-sources
  "All 6 background responsibilities driven by RustFS Data Scanner (`ScannerWorkSource`)."
  [:usage
   :lifecycle
   :bucket-replication
   :site-replication
   :heal
   :bitrot])

(def ^:private work-source-aliases
  {"usage"              :usage
   "lifecycle"          :lifecycle
   "bucket_replication" :bucket-replication
   "bucket-replication" :bucket-replication
   "site_replication"   :site-replication
   "site-replication"   :site-replication
   "heal"               :heal
   "bitrot"             :bitrot})

(def ^:private zero-work-counters
  {:checked 0 :queued 0 :executed 0 :failed 0 :skipped 0 :missed 0})

;; ---------------------------------------------------------------------------
;; Pure-Clojure Prometheus Text Exposition Format Parser
;; ---------------------------------------------------------------------------

(defn- unescape-prom-label
  [^String s]
  (let [n (.length s)
        sb (StringBuilder. n)]
    (loop [i 0]
      (if (< i n)
        (let [ch (.charAt s i)]
          (if (and (= ch \\) (< (inc i) n))
            (let [nxt (.charAt s (inc i))]
              (.append sb (case nxt
                            \n \newline
                            \t \tab
                            \\ \\
                            \" \"
                            nxt))
              (recur (+ i 2)))
            (do
              (.append sb ch)
              (recur (inc i)))))
        (.toString sb)))))

(defn- parse-prom-labels
  "Parse Prometheus `{k1=\"v1\",k2=\"v2\"}` interior (between `{` and `}`) into
  a string->string map, handling escaped quotes, backslashes, and commas inside values."
  [^String s]
  (let [n (.length s)]
    (loop [i 0
           acc {}]
      (let [i (loop [j i]
                (if (and (< j n)
                         (let [c (.charAt s j)]
                           (or (Character/isWhitespace c) (= c \,))))
                  (recur (inc j))
                  j))]
        (if (>= i n)
          acc
          (let [eq (.indexOf s (int \=) i)]
            (if (neg? eq)
              acc
              (let [k (str/trim (.substring s i eq))
                    q-start (loop [j (inc eq)]
                              (if (and (< j n) (Character/isWhitespace (.charAt s j)))
                                (recur (inc j))
                                j))]
                (if (or (>= q-start n) (not= \" (.charAt s q-start)))
                  acc
                  (let [[raw-val next-i]
                        (loop [j (inc q-start)
                               escaped? false]
                          (cond
                            (>= j n) [(.substring s (inc q-start) n) n]
                            escaped? (recur (inc j) false)
                            (= \\ (.charAt s j)) (recur (inc j) true)
                            (= \" (.charAt s j)) [(.substring s (inc q-start) j) (inc j)]
                            :else (recur (inc j) false)))]
                    (recur next-i
                           (if (seq k)
                             (assoc acc k (unescape-prom-label raw-val))
                             acc))))))))))))

(defn- parse-prom-number
  [^String token]
  (when-not (str/blank? token)
    (let [lc (str/lower-case (str/trim token))]
      (case lc
        "nan" Double/NaN
        ("+inf" "inf") Double/POSITIVE_INFINITY
        "-inf" Double/NEGATIVE_INFINITY
        (try
          (Double/parseDouble (str/trim token))
          (catch NumberFormatException _ nil))))))

(defn- find-closing-brace
  [^String s start-idx]
  (let [n (.length s)]
    (loop [i start-idx
           in-quote? false
           escaped? false]
      (cond
        (>= i n) -1
        escaped? (recur (inc i) in-quote? false)
        (and in-quote? (= \\ (.charAt s i))) (recur (inc i) true true)
        (= \" (.charAt s i)) (recur (inc i) (not in-quote?) false)
        (and (not in-quote?) (= \} (.charAt s i))) i
        :else (recur (inc i) in-quote? false)))))

(defn- parse-sample-line
  [^String line types]
  (let [brace-idx (.indexOf line (int \{))
        space-idx (let [sp (.indexOf line (int \space))
                        tb (.indexOf line (int \tab))]
                    (cond
                      (and (neg? sp) (neg? tb)) -1
                      (neg? sp) tb
                      (neg? tb) sp
                      :else (min sp tb)))]
    (cond
      (and (pos? brace-idx) (or (neg? space-idx) (< brace-idx space-idx)))
      (let [close-idx (find-closing-brace line (inc brace-idx))]
        (when (pos? close-idx)
          (let [mname (str/trim (.substring line 0 brace-idx))
                labels-str (.substring line (inc brace-idx) close-idx)
                rest-str (str/trim (.substring line (inc close-idx)))
                parts (str/split rest-str #"\s+")]
            (when-let [val (parse-prom-number (first parts))]
              (let [ts (when (second parts)
                         (try (Long/parseLong (second parts)) (catch NumberFormatException _ nil)))
                    mtype (or (get types mname)
                              (some (fn [suffix]
                                      (when (str/ends-with? mname suffix)
                                        (get types (subs mname 0 (- (count mname) (count suffix))))))
                                    ["_bucket" "_sum" "_count" "_total"]))]
                {:name mname
                 :labels (parse-prom-labels labels-str)
                 :value val
                 :type mtype
                 :timestamp ts})))))

      (pos? space-idx)
      (let [parts (str/split line #"\s+")]
        (when (>= (count parts) 2)
          (let [mname (first parts)
                val (parse-prom-number (second parts))
                ts (when (nth parts 2 nil)
                     (try (Long/parseLong (nth parts 2)) (catch NumberFormatException _ nil)))]
            (when (some? val)
              {:name mname
               :labels {}
               :value val
               :type (get types mname)
               :timestamp ts}))))

      :else nil)))

(defn parse-prometheus-text
  "Parse Prometheus text exposition format into a vector of sample maps:
  `[{:name string :labels {k v} :value double :type keyword-or-nil :timestamp long-or-nil}]`.
  Handles comments (`# HELP`, `# TYPE`), quoted label escapes, `NaN`, `+Inf`, `-Inf`,
  counters, gauges, histograms, and optional timestamps."
  [text]
  (if (or (nil? text) (not (string? text)) (str/blank? text))
    []
    (loop [lines (str/split-lines text)
           types {}
           samples []]
      (if-let [raw (first lines)]
        (let [line (str/trim raw)]
          (cond
            (str/blank? line)
            (recur (rest lines) types samples)

            (str/starts-with? line "# TYPE ")
            (let [[_ _ mname mtype] (str/split line #"\s+" 4)]
              (recur (rest lines)
                     (if (and (seq mname) (seq mtype))
                       (assoc types mname (keyword (str/lower-case mtype)))
                       types)
                     samples))

            (str/starts-with? line "#")
            (recur (rest lines) types samples)

            :else
            (if-let [sample (parse-sample-line line types)]
              (recur (rest lines) types (conj samples sample))
              (recur (rest lines) types samples))))
        samples))))

(defn- matches-labels?
  [sample-labels label-filter]
  (every? (fn [[k v]]
            (= (str v) (get sample-labels (name k))))
          label-filter))

(defn metric-value
  "Return the numeric value of the first Prometheus sample matching `metric-name`
  (and optional `label-filter` map), or `nil` when absent."
  ([samples metric-name]
   (metric-value samples metric-name nil))
  ([samples metric-name label-filter]
   (let [target (name metric-name)]
     (some (fn [{:keys [name labels value]}]
             (when (and (= name target)
                        (or (empty? label-filter) (matches-labels? labels label-filter)))
               value))
           samples))))

(defn metric-sum
  "Sum all non-NaN Prometheus sample values matching `metric-name` (and optional
  `label-filter` map). Returns `0.0` when no matching samples exist."
  ([samples metric-name]
   (metric-sum samples metric-name nil))
  ([samples metric-name label-filter]
   (let [target (name metric-name)]
     (reduce (fn [acc {:keys [name labels value]}]
               (if (and (= name target)
                        (number? value)
                        (not (Double/isNaN (double value)))
                        (or (empty? label-filter) (matches-labels? labels label-filter)))
                 (+ acc (double value))
                 acc))
             0.0
             samples))))

;; ---------------------------------------------------------------------------
;; Scanner Status & Telemetry Normalization
;; ---------------------------------------------------------------------------

(defn- to-long
  [v]
  (cond
    (integer? v) (long v)
    (number? v) (long v)
    (string? v) (try (Long/parseLong (str/trim v)) (catch Throwable _ 0))
    :else 0))

(defn- to-double
  [v]
  (cond
    (number? v) (double v)
    (string? v) (try (Double/parseDouble (str/trim v)) (catch Throwable _ 0.0))
    :else 0.0))

(defn- normalize-source-key
  [k]
  (let [s (if (keyword? k) (name k) (str k))]
    (get work-source-aliases (str/lower-case s))))

(defn- parse-work-source-entry
  [entry]
  {:checked  (to-long (or (get entry "checked") (:checked entry) 0))
   :queued   (to-long (or (get entry "queued") (:queued entry) 0))
   :executed (to-long (or (get entry "executed") (:executed entry) 0))
   :failed   (to-long (or (get entry "failed") (:failed entry) 0))
   :skipped  (to-long (or (get entry "skipped") (:skipped entry) 0))
   :missed   (to-long (or (get entry "missed") (:missed entry) 0))})

(defn normalize-work-sources
  "Extract the 6 canonical `ScannerWorkSource` counter maps from either the
  RustFS vector representation (`[{\"source\" \"usage\" ...}]`) or a map keyed
  by source name/keyword."
  [raw]
  (let [base (into {} (map (fn [s] [s zero-work-counters])) canonical-work-sources)]
    (cond
      (sequential? raw)
      (reduce (fn [acc entry]
                (if-let [sk (normalize-source-key (or (get entry "source") (:source entry)))]
                  (assoc acc sk (parse-work-source-entry entry))
                  acc))
              base
              raw)

      (map? raw)
      (reduce-kv (fn [acc k v]
                   (if-let [sk (normalize-source-key k)]
                     (assoc acc sk (parse-work-source-entry v))
                     acc))
                 base
                 raw)

      :else base)))

(defn- normalize-disk-io-budget
  [raw]
  (let [entries (cond
                  (sequential? raw) raw
                  (map? raw) (if (contains? raw "disks")
                               (get raw "disks")
                               (if (contains? raw :disks)
                                 (:disks raw)
                                 (for [[disk v] raw :when (map? v)]
                                   (assoc v "disk" (or (get v "disk") (name disk))))))
                  :else [])]
    (mapv (fn [d]
            (let [iops (or (get d "iops") (:iops d))
                  bps  (or (get d "bytes_per_sec") (:bytes-per-sec d))]
              {:disk (str (or (get d "disk") (:disk d) "unknown"))
               :media (str (or (get d "media") (:media d) "unknown"))
               :iops (when (number? iops) (long iops))
               :bytes-per-sec (when (number? bps) (long bps))
               :charged-ops (to-long (or (get d "charged_ops") (:charged-ops d) 0))
               :charged-bytes (to-long (or (get d "charged_bytes") (:charged-bytes d) 0))
               :wait-events (to-long (or (get d "wait_events") (:wait-events d) 0))
               :wait-seconds (to-double (or (get d "wait_seconds") (:wait-seconds d) 0.0))}))
          entries)))

(defn extract-scanner-status
  "Normalize a decoded `/rustfs/admin/v5/scanner?view=DETAIL` JSON document into
  canonical Clojure telemetry covering all 6 `ScannerWorkSource`s, pacing
  pressure, per-disk I/O budgets, bitrot status, lifecycle expiry/transition
  queues, and usage freshness."
  [doc]
  (when (map? doc)
    (let [m (or (get doc "metrics") (:metrics doc) {})
          work-sources (normalize-work-sources
                        (or (get m "source_work")
                            (get doc "work_sources")
                            (:work-sources doc)
                            (get m "last_cycle_source_work")))
          last-cycle-ws (normalize-work-sources (get m "last_cycle_source_work"))
          life-ops (or (get m "life_time_ops") {})
          usage-freshness (or (get m "usage_freshness") {})
          disk-budgets (normalize-disk-io-budget
                        (or (get doc "disk_io_budget")
                            (get m "disk_io_budget")
                            (:disk-io-budget doc)))
          budget-wait-sum (reduce + 0 (map :wait-events disk-budgets))
          objects-scanned (max (to-long (get life-ops "scan_object"))
                               (to-long (get m "versions_scanned"))
                               (to-long (get m "last_cycle_objects_scanned"))
                               (to-long (get m "current_cycle_objects_scanned"))
                               (get-in work-sources [:usage :checked] 0))
          throttle-events (max (to-long (get life-ops "throttle_sleep"))
                               (to-long (get m "last_cycle_throttle_sleep_events"))
                               (to-long (get m "current_cycle_throttle_sleep_events")))
          budget-wait-events (max (to-long (get usage-freshness "disk_io_budget_wait_events"))
                                  (to-long (get m "last_cycle_disk_io_budget_wait_events"))
                                  (to-long (get m "current_cycle_disk_io_budget_wait_events"))
                                  budget-wait-sum)
          yield-events (max (to-long (get life-ops "yield"))
                            (to-long (get m "last_cycle_yield_events"))
                            (to-long (get m "current_cycle_yield_events")))
          pacing (or (get m "pacing_pressure") {})
          bitrot (or (get doc "bitrot") (get doc "bitrot_status") {})]
      {:enabled? (boolean (get doc "enabled"))
       :current-cycle (to-long (get m "current_cycle"))
       :last-cycle-end (to-long (get m "last_cycle_end_unix_secs"))
       :last-cycle-result (get m "last_cycle_result")
       :objects-scanned objects-scanned
       :work-sources work-sources
       :last-cycle-work-sources last-cycle-ws
       :replication-repair (vec (or (get m "replication_repair") []))
       :pacing-pressure {:primary-pressure (get pacing "primary_pressure")
                         :last-cycle-pause-observed? (boolean (get pacing "last_cycle_pause_observed"))
                         :last-cycle-throttle-sleep-ratio (to-double (get pacing "last_cycle_throttle_sleep_ratio"))
                         :last-cycle-disk-io-budget-wait-ratio (to-double (get pacing "last_cycle_disk_io_budget_wait_ratio"))
                         :last-cycle-yield-ratio (to-double (get pacing "last_cycle_yield_ratio"))
                         :last-cycle-total-pause-ratio (to-double (get pacing "last_cycle_total_pause_ratio"))
                         :current-queued-scans (to-long (get pacing "current_queued_scans"))
                         :current-active-scans (to-long (get pacing "current_active_scans"))}
       :pacing-events {:throttle-sleep-events throttle-events
                       :disk-io-budget-wait-events budget-wait-events
                       :yield-events yield-events
                       :disk-io-budget-wait-millis (to-long (get usage-freshness "disk_io_budget_wait_millis"))}
       :disk-io-budget disk-budgets
       :bitrot-status {:enabled? (boolean (or (get m "bitrot_cycle_enabled")
                                              (get bitrot "enabled")))
                       :scan-mode (or (get bitrot "current_scan_mode")
                                      (get m "current_scan_mode"))
                       :cycle-seconds (to-double (get m "bitrot_cycle_seconds"))}
       :lifecycle-expiry (get m "lifecycle_expiry")
       :lifecycle-transition (get m "lifecycle_transition")
       :usage-freshness usage-freshness
       :concurrency-limit (let [cur (get m "current_set_scan_concurrency_limit")
                                last-c (get m "last_cycle_set_scan_concurrency_limit")
                                cur-l (when (number? cur) (long cur))
                                last-l (when (number? last-c) (long last-c))]
                            (cond
                              (and cur-l (pos? cur-l)) cur-l
                              (and last-l (pos? last-l)) last-l
                              (some? last-l) last-l
                              (some? cur-l) cur-l
                              :else nil))
       :leader-held? (boolean (get m "leader_lock_held_by_this_process"))
       :leader-epoch (or (get-in doc ["cycle_recovery" "leader_epoch"])
                         (get-in m ["usage_publication" "scanner_epoch"]))
       :failed-cycles (to-long (get m "failed_cycles"))
       :superseded-cycles (to-long (get m "superseded_cycles"))})))

;; ---------------------------------------------------------------------------
;; Pure-Clojure JSON Encoder (for telemetry.jsonl persistence)
;; ---------------------------------------------------------------------------

(defn- escape-json-string
  [^String s]
  (let [sb (StringBuilder. (+ 2 (.length s)))]
    (.append sb \")
    (dotimes [i (.length s)]
      (let [c (.charAt s i)]
        (case c
          \" (.append sb "\\\"")
          \\ (.append sb "\\\\")
          \backspace (.append sb "\\b")
          \formfeed (.append sb "\\f")
          \newline (.append sb "\\n")
          \return (.append sb "\\r")
          \tab (.append sb "\\t")
          (if (< (int c) 0x20)
            (.append sb (format "\\u%04x" (int c)))
            (.append sb c)))))
    (.append sb \")
    (.toString sb)))

(defn ->json
  "Serialize Clojure data structures to compact JSON text without external dependencies."
  [x]
  (cond
    (nil? x) "null"
    (boolean? x) (if x "true" "false")
    (number? x) (let [d (double x)]
                  (if (or (Double/isNaN d) (Double/isInfinite d))
                    "null"
                    (str x)))
    (string? x) (escape-json-string x)
    (keyword? x) (escape-json-string (if-let [ns-part (namespace x)]
                                       (str ns-part "/" (name x))
                                       (name x)))
    (symbol? x) (escape-json-string (str x))
    (map? x) (str "{"
                  (str/join ","
                            (for [[k v] x]
                              (str (escape-json-string (if (keyword? k) (name k) (str k)))
                                   ":"
                                   (->json v))))
                  "}")
    (or (sequential? x) (set? x))
    (str "[" (str/join "," (map ->json x)) "]")
    :else (escape-json-string (str x))))

;; ---------------------------------------------------------------------------
;; Live Node & Cluster Telemetry Scraping
;; ---------------------------------------------------------------------------

(defn- safe-admin-json
  [f]
  (try
    (let [resp (f)]
      {:status (:status resp)
       :ok? (and (number? (:status resp)) (<= 200 (:status resp) 299))
       :json (admin/response-json resp)})
    (catch Throwable e
      {:status 0 :ok? false :error (.getMessage e)})))

(defn- summarize-prometheus
  [samples]
  (when (seq samples)
    {:sample-count (count samples)
     :process-rss-bytes (or (metric-value samples "process_resident_memory_bytes")
                            (metric-value samples "rustfs_process_resident_memory_bytes"))
     :process-cpu-seconds (or (metric-value samples "process_cpu_seconds_total")
                              (metric-value samples "rustfs_process_cpu_seconds_total"))
     :scanner-objects-scanned (or (metric-sum samples "rustfs_scanner_objects_scanned_total")
                                  0.0)
     :scanner-versions-scanned (or (metric-sum samples "rustfs_scanner_versions_scanned_total")
                                   0.0)
     :scanner-disk-io-budget-waits (or (metric-sum samples "rustfs_scanner_disk_io_budget_waits_total")
                                       0.0)}))

(def extract-mrf-pending-count
  "Extract cluster MRF pending/queued count from RustFS `/v4/heal/mrf/cluster`
  `Observation` (`nodes[].reply.summary` and `snapshot.responsibilities`).
  Returns `nil` when unreachable."
  admin/extract-mrf-pending-count)

(defn collect-node-telemetry
  "Collect a structured telemetry snapshot from one RustFS `node`, scraping:
    - `/rustfs/admin/v5/scanner?view=DETAIL`
    - `/rustfs/admin/v5/dataUsage?view=DETAIL`
    - `/rustfs/admin/v5/healResponsibilities?view=SUMMARY`
    - `/rustfs/admin/v5/replicationMetrics?bucket=<bucket>&view=DETAIL`
    - `/rustfs/admin/v5/replicationFailures?bucket=<bucket>&view=DETAIL`
    - `/rustfs/admin/v3/site-replication/status`
    - Prometheus metrics endpoint (`(:metrics-path test \"/metrics\")`)."
  [http test node]
  (let [endpoint (topo/endpoint-url node (:s3-port test 9000))
        common {:http http
                :observation-route (admin/observation-route test)
                :endpoint endpoint
                :access-key (:access-key test)
                :secret-key (:secret-key test)
                :timeout-ms (:telemetry-timeout-ms test 4000)}
        bucket (or (:telemetry-bucket test) (:bucket test "jepsen"))
        repl-buckets (vec (distinct (remove str/blank?
                                            (or (seq (:telemetry-replication-buckets test))
                                                [bucket]))))
        scan-r (safe-admin-json #(admin/scanner-status! common))
        usage-r (safe-admin-json #(admin/data-usage! common))
        mrf-r (safe-admin-json #(admin/mrf-status! common))
        repl-metrics-r (safe-admin-json #(admin/get-replication-metrics! (assoc common :bucket bucket)))
        repl-mrf-results (mapv (fn [b]
                                 (try
                                   (let [r (admin/replication-mrf! (assoc common :bucket b :aggregate? true))
                                         counts (admin/parse-replication-mrf-counts r)]
                                     {:bucket b
                                      :status (:status r)
                                      :ok? (some? counts)
                                      :counts counts
                                      :json (admin/response-json r)})
                                   (catch Throwable e
                                     {:bucket b :status 0 :ok? false :error (.getMessage e)})))
                               repl-buckets)
        repl-mrf-summary (when (and (seq repl-mrf-results) (every? :ok? repl-mrf-results))
                           (reduce (fn [acc {:keys [counts]}]
                                     {:pending (+ (:pending acc) (long (:pending counts 0)))
                                      :queued  (+ (:queued acc)  (long (:queued counts 0)))
                                      :failed  (+ (:failed acc)  (long (:failed counts 0)))
                                      :total   (+ (:total acc)   (long (:total counts 0)))})
                                   {:pending 0 :queued 0 :failed 0 :total 0}
                                   repl-mrf-results))
        site-repl-r (safe-admin-json #(admin/site-replication-status! common))
        prom-r (try
                 (let [r (admin/scrape-prometheus-metrics
                          (assoc common
                                 :path (:metrics-path test "/metrics")
                                 :bearer-token (:metrics-bearer-token test)
                                 :auth-mode (:metrics-auth-mode test)))]
                   (if (:ok? r)
                     (let [samples (parse-prometheus-text (:body r))]
                       {:status (:status r)
                        :ok? true
                        :summary (summarize-prometheus samples)})
                     {:status (:status r) :ok? false}))
                 (catch Throwable e
                   {:status 0 :ok? false :error (.getMessage e)}))]
    {:timestamp-ms (System/currentTimeMillis)
     :node (topo/node-name node)
     :endpoint endpoint
     :scanner (when (:ok? scan-r) (extract-scanner-status (:json scan-r)))
     :scanner-status (:status scan-r)
     :data-usage (when (:ok? usage-r) (:json usage-r))
     :mrf (when (:ok? mrf-r) (:json mrf-r))
     :mrf-pending (when (:ok? mrf-r) (admin/extract-mrf-pending-count (:json mrf-r)))
     :replication-metrics (when (:ok? repl-metrics-r) (:json repl-metrics-r))
     :replication-mrf repl-mrf-summary
     :replication-mrf-status (:status (first repl-mrf-results))
     :site-replication (when (:ok? site-repl-r) (:json site-repl-r))
     :prometheus prom-r}))

(defn- add-work-counters
  [a b]
  {:checked  (+ (long (:checked a 0))  (long (:checked b 0)))
   :queued   (+ (long (:queued a 0))   (long (:queued b 0)))
   :executed (+ (long (:executed a 0)) (long (:executed b 0)))
   :failed   (+ (long (:failed a 0))   (long (:failed b 0)))
   :skipped  (+ (long (:skipped a 0))  (long (:skipped b 0)))
   :missed   (+ (long (:missed a 0))   (long (:missed b 0)))})

(defn- scope-site-a-node-snaps
  "When a node snapshot map contains both Site A (`a*`) and Site B (`b*`) nodes
  (e.g. `:dual-3x2`), restrict scanner aggregation/deltas to Site A nodes unless
  `include-site-b?` is true so idle Site B counters do not dilute Site A checks."
  ([node-snaps]
   (scope-site-a-node-snaps node-snaps false))
  ([node-snaps include-site-b?]
   (if (or include-site-b? (not (map? node-snaps)))
     node-snaps
     (let [ks (keys node-snaps)
           has-a? (some #(= :site-a (topo/node-site %)) ks)
           has-b? (some #(= :site-b (topo/node-site %)) ks)]
       (if (and has-a? has-b?)
         (into (sorted-map) (filter (fn [[k _]] (= :site-a (topo/node-site k))) node-snaps))
         node-snaps)))))

(defn aggregate-node-snapshots
  "Aggregate per-node telemetry snapshots into a single cluster-level summary."
  ([node-snaps]
   (aggregate-node-snapshots node-snaps false))
  ([node-snaps include-site-b?]
   (let [scoped (scope-site-a-node-snaps node-snaps include-site-b?)
         scanners (keep :scanner (vals scoped))
         work-sources (reduce (fn [acc sc]
                                (reduce (fn [m src]
                                          (update m src add-work-counters
                                                  (get-in sc [:work-sources src] zero-work-counters)))
                                        acc
                                        canonical-work-sources))
                              (into {} (map (fn [s] [s zero-work-counters])) canonical-work-sources)
                              scanners)
         objects-scanned (reduce + 0 (map #(long (:objects-scanned % 0)) scanners))
         pacing-events (reduce (fn [acc sc]
                                 (let [pe (:pacing-events sc)]
                                   {:throttle-sleep-events (+ (:throttle-sleep-events acc)
                                                              (long (:throttle-sleep-events pe 0)))
                                    :disk-io-budget-wait-events (+ (:disk-io-budget-wait-events acc)
                                                                   (long (:disk-io-budget-wait-events pe 0)))
                                    :yield-events (+ (:yield-events acc)
                                                     (long (:yield-events pe 0)))
                                    :disk-io-budget-wait-millis (+ (:disk-io-budget-wait-millis acc)
                                                                   (long (:disk-io-budget-wait-millis pe 0)))}))
                               {:throttle-sleep-events 0
                                :disk-io-budget-wait-events 0
                                :yield-events 0
                                :disk-io-budget-wait-millis 0}
                               scanners)
         disk-budgets (vec (for [[node-id snap] scoped
                                 d (get-in snap [:scanner :disk-io-budget])]
                             (assoc d :node node-id)))
         raw-concs (vec (keep :concurrency-limit scanners))
         pos-concs (vec (filter pos? raw-concs))
         concurrencies (if (seq pos-concs) pos-concs raw-concs)
         rss-vals (vec (keep #(get-in % [:prometheus :summary :process-rss-bytes]) (vals scoped)))
         cpu-vals (vec (keep #(get-in % [:prometheus :summary :process-cpu-seconds]) (vals scoped)))]
     {:responding-nodes (count scanners)
      :objects-scanned objects-scanned
      :work-sources work-sources
      :pacing-events pacing-events
      :disk-io-budget disk-budgets
      :concurrency-limit (when (seq concurrencies)
                           {:min (apply min concurrencies)
                            :max (apply max concurrencies)})
      :total-rss-bytes (when (seq rss-vals) (reduce + 0.0 rss-vals))
      :total-cpu-seconds (when (seq cpu-vals) (reduce + 0.0 cpu-vals))})))

(defn collect-cluster-telemetry
  "Concurrently scrape active cluster nodes (scoped to Site A on `:dual-3x2` by
  default unless `:nodes` or `:telemetry-include-site-b?` is specified) and
  return a cluster telemetry snapshot."
  ([test]
   (collect-cluster-telemetry test {}))
  ([test {:keys [phase nodes http include-site-b?]}]
   (let [own-http? (nil? http)
         inc-b? (boolean (or include-site-b? (:telemetry-include-site-b? test)))
         client (or http (admin/make-http-client (:telemetry-timeout-ms test 4000)))
         active-or-all (or (seq (rdb/active-cluster-nodes test)) (:nodes test))
         default-nodes (if (and (topo/dual-site? test) (not inc-b?))
                         (topo/site-a-nodes (assoc test :nodes active-or-all))
                         active-or-all)
         target-nodes (vec (or (seq nodes) default-nodes))]
     (try
       (let [results (doall (pmap (fn [n]
                                    [(topo/node-name n) (collect-node-telemetry client test n)])
                                  target-nodes))
             node-map (into (sorted-map) results)]
         {:timestamp-ms (System/currentTimeMillis)
          :phase phase
          :site (when (and (topo/dual-site? test) (not inc-b?)) :site-a)
          :nodes node-map
          :aggregate (aggregate-node-snapshots node-map inc-b?)})
       (finally
         (when own-http?
           (admin/close-http-client! client)))))))

;; ---------------------------------------------------------------------------
;; Background Telemetry Sampler & telemetry.jsonl Persistence
;; ---------------------------------------------------------------------------

(defn- append-jsonl!
  [path snapshot]
  (when (and (string? path) (not (str/blank? path)))
    (try
      (let [f (io/file path)]
        (when-let [parent (.getParentFile f)]
          (.mkdirs parent))
        (with-open [w (io/writer f :append true)]
          (.write w (->json snapshot))
          (.write w "\n")))
      (catch Throwable e
        (warn e "Failed to append telemetry snapshot to" path)))))

(defn start-telemetry-sampler!
  "Spawn a background daemon thread sampling cluster telemetry every `interval-ms`
  (default 2000ms), buffering snapshots in `(:samples sampler)` and appending
  JSON lines to `output-path` (e.g. `telemetry.jsonl`)."
  ([test]
   (start-telemetry-sampler! test {}))
  ([test {:keys [interval-ms phase-atom output-path nodes]
          :or {interval-ms 2000}}]
   (let [running? (atom true)
         samples (atom [])
         http (admin/make-http-client (:telemetry-timeout-ms test 4000))
         out-path (or output-path
                      (:telemetry-output-path test)
                      "telemetry.jsonl")
         worker (doto (Thread.
                       (fn []
                         (while @running?
                           (try
                             (let [phase (when phase-atom @phase-atom)
                                   snap (collect-cluster-telemetry test {:phase phase
                                                                         :nodes nodes
                                                                         :http http})]
                               (swap! samples conj snap)
                               (append-jsonl! out-path snap))
                             (catch Throwable e
                               (warn e "Telemetry sampler tick failed")))
                           (try
                             (Thread/sleep (long (max 200 interval-ms)))
                             (catch InterruptedException _
                               (reset! running? false)))))
                       "rustfs-jepsen-telemetry-sampler")
                  (.setDaemon true)
                  (.start))]
     (info "Started cluster telemetry sampler interval-ms=" interval-ms "output=" out-path)
     {:running? running?
      :samples samples
      :output-path out-path
      :http http
      :thread worker})))

(defn stop-telemetry-sampler!
  "Stop a running telemetry sampler cleanly and return the collected snapshots vector."
  [sampler]
  (when sampler
    (reset! (:running? sampler) false)
    (when-let [^Thread t (:thread sampler)]
      (.interrupt t)
      (try (.join t 5000) (catch InterruptedException _)))
    (admin/close-http-client! (:http sampler))
    @(:samples sampler)))

;; ---------------------------------------------------------------------------
;; Per-Phase Telemetry Delta Summary (Per-Node Monotonic Series)
;; ---------------------------------------------------------------------------

(defn- monotonic-delta
  "Compute monotonic counter delta across two consecutive valid observations on
  the SAME node:
    - `cur >= prev` -> `cur - prev` (handles normal ticks & missed scrapes without phantom spikes)
    - `cur < prev`  -> `(max 0 cur)` (process restarted and reset in-memory counter to 0)."
  [prev cur]
  (let [p (long (or prev 0))
        c (long (or cur 0))]
    (if (>= c p)
      (- c p)
      (max 0 c))))

(defn- monotonic-double-delta
  [prev cur]
  (let [p (double (or prev 0.0))
        c (double (or cur 0.0))]
    (if (>= c p)
      (- c p)
      (max 0.0 c))))

(defn- empty-work-sources-map
  []
  (into {} (map (fn [s] [s zero-work-counters])) canonical-work-sources))

(defn- snapshot-scoped-nodes
  "Resolve a per-node snapshot map from `snap`, scoping dual-site maps to Site A
  by default and supporting synthetic aggregate-only maps in unit tests."
  [snap include-site-b?]
  (cond
    (map? (:nodes snap))
    (scope-site-a-node-snaps (:nodes snap) include-site-b?)

    (and (map? (:aggregate snap))
         (or (contains? (:aggregate snap) :work-sources)
             (contains? (:aggregate snap) :objects-scanned)))
    (let [agg (:aggregate snap)]
      {"cluster" {:timestamp-ms (:timestamp-ms snap 0)
                  :node "cluster"
                  :scanner {:objects-scanned (:objects-scanned agg 0)
                            :work-sources (:work-sources agg (empty-work-sources-map))
                            :pacing-events (:pacing-events agg {})
                            :disk-io-budget (:disk-io-budget agg [])
                            :concurrency-limit (get-in agg [:concurrency-limit :min])}
                  :prometheus (when (or (:total-rss-bytes agg) (:total-cpu-seconds agg))
                                {:ok? true
                                 :summary {:process-rss-bytes (:total-rss-bytes agg)
                                           :process-cpu-seconds (:total-cpu-seconds agg)}})}})

    (and (map? snap)
         (or (contains? snap :work-sources)
             (contains? snap :objects-scanned)))
    {"cluster" {:timestamp-ms (:timestamp-ms snap 0)
                :node "cluster"
                :scanner {:objects-scanned (:objects-scanned snap 0)
                          :work-sources (:work-sources snap (empty-work-sources-map))
                          :pacing-events (:pacing-events snap {})
                          :disk-io-budget (:disk-io-budget snap [])
                          :concurrency-limit (or (get-in snap [:concurrency-limit :min])
                                                 (when (number? (:concurrency-limit snap))
                                                   (:concurrency-limit snap)))}}}

    :else {}))

(defn- node-work-sources-delta
  [node-scanners]
  (if (< (count node-scanners) 2)
    (empty-work-sources-map)
    (reduce (fn [acc [prev cur]]
              (reduce (fn [m src]
                        (let [p (get-in prev [:work-sources src] zero-work-counters)
                              c (get-in cur [:work-sources src] zero-work-counters)]
                          (update m src
                                  (fn [d]
                                    {:checked  (+ (:checked d)  (monotonic-delta (:checked p)  (:checked c)))
                                     :queued   (+ (:queued d)   (monotonic-delta (:queued p)   (:queued c)))
                                     :executed (+ (:executed d) (monotonic-delta (:executed p) (:executed c)))
                                     :failed   (+ (:failed d)   (monotonic-delta (:failed p)   (:failed c)))
                                     :skipped  (+ (:skipped d)  (monotonic-delta (:skipped p)  (:skipped c)))
                                     :missed   (+ (:missed d)   (monotonic-delta (:missed p)   (:missed c)))}))))
                      acc
                      canonical-work-sources))
            (empty-work-sources-map)
            (partition 2 1 node-scanners))))

(defn- per-node-disk-budget-summary
  [normalized-snaps phase-duration-s burst-tolerance]
  (let [series-by-disk
        (reduce (fn [acc {:keys [ts nodes]}]
                  (reduce-kv (fn [m node-id node-snap]
                               (if-let [sc (:scanner node-snap)]
                                 (reduce (fn [m2 d]
                                           (let [k [node-id (:disk d)]]
                                             (update m2 k (fnil conj []) (assoc d :node node-id :ts ts))))
                                         m
                                         (:disk-io-budget sc))
                                 m))
                             acc
                             nodes))
                (sorted-map)
                normalized-snaps)
        disks (mapv (fn [[_ ds]]
                      (let [latest (last ds)
                            pairs (partition 2 1 ds)
                            dops (reduce + 0 (map (fn [[p c]] (monotonic-delta (:charged-ops p) (:charged-ops c))) pairs))
                            dbytes (reduce + 0 (map (fn [[p c]] (monotonic-delta (:charged-bytes p) (:charged-bytes c))) pairs))
                            dwaits (reduce + 0 (map (fn [[p c]] (monotonic-delta (:wait-events p) (:wait-events c))) pairs))
                            span-s (/ (double (max 0 (- (long (:ts (last ds) 0))
                                                        (long (:ts (first ds) 0)))))
                                      1000.0)
                            eff-dur (max 1.0 (if (pos? span-s) span-s (double phase-duration-s)))
                            actual-iops (/ (double dops) eff-dur)
                            actual-bps (/ (double dbytes) eff-dur)
                            iops-lim (:iops latest)
                            bps-lim (:bytes-per-sec latest)
                            iops-ok? (or (nil? iops-lim)
                                         (<= actual-iops (* (double iops-lim) burst-tolerance)))
                            bps-ok? (or (nil? bps-lim)
                                        (<= actual-bps (* (double bps-lim) burst-tolerance)))]
                        {:node (:node latest)
                         :disk (:disk latest)
                         :media (:media latest)
                         :iops-limit iops-lim
                         :bytes-per-sec-limit bps-lim
                         :charged-ops-delta dops
                         :charged-bytes-delta dbytes
                         :wait-events-delta dwaits
                         :actual-iops actual-iops
                         :actual-bytes-per-sec actual-bps
                         :within-budget? (and iops-ok? bps-ok?)}))
                    series-by-disk)
        violations (vec (remove :within-budget? disks))]
    {:disks disks
     :within-budget? (empty? violations)
     :violations violations}))

(defn telemetry-delta-summary
  "Compute per-phase deltas for all 6 `ScannerWorkSource`s, scanned object count,
  pacing/budget waits, per-disk I/O budget adherence, scanner concurrency limits,
  and process RSS/CPU metrics.

  Monotonic counter deltas are computed **per-node across consecutive valid
  samples for that node** (ignoring transient scrape dropouts so missed ticks
  never fabricate lifetime counter spikes, and handling counter resets on node
  restart cleanly), then summed across Site A nodes.

  When `(<= (count valid-samples) 1)`, returns zero deltas and
  `:insufficient-samples? true` rather than treating cumulative lifetime counters
  from a single snapshot as a phase delta."
  ([samples]
   (telemetry-delta-summary samples {}))
  ([arg1 arg2]
   (let [[samples opts] (if (and (map? arg1) (map? arg2))
                          [[arg1 arg2] {}]
                          [(vec arg1) (if (map? arg2) arg2 {})])
         burst-tolerance (double (:budget-burst-tolerance opts 1.25))
         include-site-b? (boolean (:include-site-b? opts false))
         ordered (vec (sort-by #(long (:timestamp-ms % 0)) samples))
         n (count ordered)
         normalized (mapv (fn [snap]
                            (let [ts (long (:timestamp-ms snap 0))
                                  nodes (snapshot-scoped-nodes snap include-site-b?)
                                  agg (aggregate-node-snapshots nodes true)]
                              {:ts ts :nodes nodes :agg agg}))
                          ordered)
         valid-samples (vec (filter #(pos? (long (get-in % [:agg :responding-nodes] 0))) normalized))
         valid-n (count valid-samples)
         aggs (mapv :agg valid-samples)
         c-mins (keep #(get-in % [:concurrency-limit :min]) aggs)
         c-maxs (keep #(get-in % [:concurrency-limit :max]) aggs)
         last-c (when (seq aggs) (get-in (last aggs) [:concurrency-limit :min]))
         rss-vals (keep :total-rss-bytes aggs)]
     (if (<= valid-n 1)
       (let [first-ts (if (pos? n) (long (:ts (first normalized) 0)) 0)
             last-ts (if (pos? n) (long (:ts (last normalized) first-ts)) 0)
             dur-ms (max 0 (- last-ts first-ts))]
         {:sample-count n
          :valid-sample-count valid-n
          :insufficient-samples? true
          :duration-ms dur-ms
          :duration-s (/ (double dur-ms) 1000.0)
          :objects-scanned-delta 0
          :work-sources-delta (empty-work-sources-map)
          :pacing-delta {:throttle-sleep-events 0
                         :disk-io-budget-wait-events 0
                         :yield-events 0
                         :total-pacing-events 0}
          :disk-io-budget {:disks []
                           :within-budget? false
                           :insufficient-samples? true
                           :violations [{:reason :insufficient-samples
                                         :valid-sample-count valid-n}]}
          :concurrency-limit (when (seq c-mins)
                               {:min (apply min c-mins)
                                :max (apply max c-maxs)
                                :last last-c})
          :resource {:peak-rss-bytes (when (seq rss-vals) (apply max rss-vals))
                     :rss-delta-bytes nil
                     :cpu-seconds-delta nil}})
       (let [first-ts (long (:ts (first valid-samples) 0))
             last-ts (long (:ts (last valid-samples) first-ts))
             dur-ms (max 0 (- last-ts first-ts))
             dur-s (/ (double dur-ms) 1000.0)
             node-ids (vec (distinct (mapcat #(keys (:nodes %)) valid-samples)))
             per-node-scanners (into {}
                                     (map (fn [nid]
                                            [nid (vec (keep #(get-in % [:nodes nid :scanner]) valid-samples))])
                                          node-ids))
             obj-delta (reduce + 0
                               (for [[_ scs] per-node-scanners
                                     :when (>= (count scs) 2)
                                     [p c] (partition 2 1 scs)]
                                 (monotonic-delta (:objects-scanned p) (:objects-scanned c))))
             ws-delta (reduce (fn [acc [_ scs]]
                                (let [nd (node-work-sources-delta scs)]
                                  (reduce (fn [m src]
                                            (update m src add-work-counters (get nd src zero-work-counters)))
                                          acc
                                          canonical-work-sources)))
                              (empty-work-sources-map)
                              per-node-scanners)
             pacing-delta (let [t (reduce + 0
                                          (for [[_ scs] per-node-scanners
                                                :when (>= (count scs) 2)
                                                [p c] (partition 2 1 scs)]
                                            (monotonic-delta (get-in p [:pacing-events :throttle-sleep-events])
                                                             (get-in c [:pacing-events :throttle-sleep-events]))))
                                w (reduce + 0
                                          (for [[_ scs] per-node-scanners
                                                :when (>= (count scs) 2)
                                                [p c] (partition 2 1 scs)]
                                            (monotonic-delta (get-in p [:pacing-events :disk-io-budget-wait-events])
                                                             (get-in c [:pacing-events :disk-io-budget-wait-events]))))
                                y (reduce + 0
                                          (for [[_ scs] per-node-scanners
                                                :when (>= (count scs) 2)
                                                [p c] (partition 2 1 scs)]
                                            (monotonic-delta (get-in p [:pacing-events :yield-events])
                                                             (get-in c [:pacing-events :yield-events]))))]
                            {:throttle-sleep-events t
                             :disk-io-budget-wait-events w
                             :yield-events y
                             :total-pacing-events (+ t w y)})
             budget (per-node-disk-budget-summary valid-samples dur-s burst-tolerance)
             per-node-cpus (keep (fn [nid]
                                   (let [cs (vec (keep #(get-in % [:nodes nid :prometheus :summary :process-cpu-seconds])
                                                       valid-samples))]
                                     (when (>= (count cs) 2)
                                       (reduce + 0.0 (map (fn [[p c]] (monotonic-double-delta p c))
                                                          (partition 2 1 cs))))))
                                 node-ids)]
         {:sample-count n
          :valid-sample-count valid-n
          :insufficient-samples? false
          :duration-ms dur-ms
          :duration-s dur-s
          :objects-scanned-delta obj-delta
          :work-sources-delta ws-delta
          :pacing-delta pacing-delta
          :disk-io-budget budget
          :concurrency-limit (when (seq c-mins)
                               {:min (apply min c-mins)
                                :max (apply max c-maxs)
                                :last last-c})
          :resource {:peak-rss-bytes (when (seq rss-vals) (apply max rss-vals))
                     :rss-delta-bytes (when (>= (count rss-vals) 2)
                                        (- (double (last rss-vals)) (double (first rss-vals))))
                     :cpu-seconds-delta (when (seq per-node-cpus)
                                          (reduce + 0.0 per-node-cpus))}})))))
