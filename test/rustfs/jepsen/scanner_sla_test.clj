(ns rustfs.jepsen.scanner-sla-test
  "Unit tests for Prometheus exposition parsing, cluster telemetry delta
  computation, 4-phase foreground SLA gating (pass, p99 breach, throughput
  collapse, vacuous idle scanner rejection, I/O budget compliance, recovery),
  all-8-invariant Data Scanner checker (INV-1..INV-8), dual-3x2 topology, and
  db/admin environment helpers."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-all-in-one :as saio]
            [rustfs.jepsen.scanner-workloads :as sw]
            [rustfs.jepsen.sla-checker :as sla]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

;; ---------------------------------------------------------------------------
;; 1. Prometheus Text Exposition Parser Tests
;; ---------------------------------------------------------------------------

(deftest prometheus-exposition-parser-test
  (let [sample-text (str "# HELP rustfs_scanner_objects_scanned_total Total objects scanned\n"
                         "# TYPE rustfs_scanner_objects_scanned_total counter\n"
                         "rustfs_scanner_objects_scanned_total{node=\"n1\",bucket=\"bkt,1\"} 142 1700000000000\n"
                         "rustfs_scanner_objects_scanned_total{node=\"n2\",bucket=\"bkt\\\"2\\\\x\"} 58\n"
                         "# TYPE rustfs_scanner_disk_io_budget_wait_seconds histogram\n"
                         "rustfs_scanner_disk_io_budget_wait_seconds_bucket{disk=\"data1\",le=\"0.1\"} 12\n"
                         "rustfs_scanner_disk_io_budget_wait_seconds_bucket{disk=\"data1\",le=\"+Inf\"} 15\n"
                         "# TYPE process_resident_memory_bytes gauge\n"
                         "process_resident_memory_bytes 268435456\n"
                         "rustfs_edge_nan NaN\n"
                         "rustfs_edge_pos_inf +Inf\n"
                         "rustfs_edge_neg_inf -Inf\n")
        samples (metrics/parse-prometheus-text sample-text)]
    (testing "parses counters, gauges, histograms, escaped labels, and timestamps"
      (is (= 8 (count samples)))
      (is (= 142.0 (metrics/metric-value samples "rustfs_scanner_objects_scanned_total" {:node "n1"})))
      (is (= "bkt,1" (get-in (first samples) [:labels "bucket"])))
      (is (= 1700000000000 (:timestamp (first samples))))
      (is (= :counter (:type (first samples))))
      (is (= "bkt\"2\\x" (get-in (second samples) [:labels "bucket"])))
      (is (= 200.0 (metrics/metric-sum samples "rustfs_scanner_objects_scanned_total")))
      (is (= 15.0 (metrics/metric-value samples "rustfs_scanner_disk_io_budget_wait_seconds_bucket"
                                        {:disk "data1" :le "+Inf"})))
      (is (= :histogram (:type (nth samples 2))))
      (is (= 268435456.0 (metrics/metric-value samples "process_resident_memory_bytes"))))

    (testing "handles NaN, +Inf, and -Inf cleanly"
      (is (Double/isNaN (double (metrics/metric-value samples "rustfs_edge_nan"))))
      (is (= Double/POSITIVE_INFINITY (metrics/metric-value samples "rustfs_edge_pos_inf")))
      (is (= Double/NEGATIVE_INFINITY (metrics/metric-value samples "rustfs_edge_neg_inf")))
      (is (= 0.0 (metrics/metric-sum samples "rustfs_edge_nan")))
      (is (nil? (metrics/metric-value samples "nonexistent_metric"))))))

;; ---------------------------------------------------------------------------
;; 2. Scanner Status Extraction & Telemetry Delta Summary Tests
;; ---------------------------------------------------------------------------

(defn- mk-scanner-status-doc
  [{:keys [scanned usage lifecycle bucket-repl site-repl heal bitrot
           throttle-events budget-waits yield-events charged-ops charged-bytes
           iops-limit bps-limit concurrency]
    :or {scanned 100 usage 10 lifecycle 5 bucket-repl 4 site-repl 3 heal 2 bitrot 2
         throttle-events 2 budget-waits 3 yield-events 1
         charged-ops 50 charged-bytes 409600
         iops-limit 100 bps-limit 1048576 concurrency 4}}]
  {"enabled" true
   "metrics" {"current_cycle" 3
              "last_cycle_end_unix_secs" 1700000100
              "last_cycle_result" "completed"
              "current_set_scan_concurrency_limit" concurrency
              "leader_lock_held_by_this_process" true
              "life_time_ops" {"scan_object" scanned
                               "throttle_sleep" throttle-events
                               "yield" yield-events}
              "usage_freshness" {"dirty_pending_buckets" 0
                                 "disk_io_budget_wait_events" budget-waits
                                 "disk_io_budget_wait_millis" (* budget-waits 100)}
              "source_work" [{"source" "usage" "checked" usage "queued" 0 "executed" usage "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "lifecycle" "checked" lifecycle "queued" lifecycle "executed" lifecycle "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "bucket_replication" "checked" bucket-repl "queued" bucket-repl "executed" bucket-repl "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "site_replication" "checked" site-repl "queued" site-repl "executed" site-repl "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "heal" "checked" heal "queued" heal "executed" heal "failed" 0 "skipped" 0 "missed" 0}
                             {"source" "bitrot" "checked" bitrot "queued" bitrot "executed" bitrot "failed" 0 "skipped" 0 "missed" 0}]
              "pacing_pressure" {"primary_pressure" "disk_io_budget"
                                 "last_cycle_pause_observed" true
                                 "last_cycle_disk_io_budget_wait_ratio" 0.15}}
   "disk_io_budget" [{"disk" "/var/lib/rustfs/data1"
                      "media" "rotational"
                      "iops" iops-limit
                      "bytes_per_sec" bps-limit
                      "charged_ops" charged-ops
                      "charged_bytes" charged-bytes
                      "wait_events" budget-waits
                      "wait_seconds" (* 0.1 budget-waits)}]})

(defn- mk-cluster-snap
  [ts-ms phase status-opts & {:keys [rss cpu] :or {rss 1.0e8 cpu 10.0}}]
  (let [sc (metrics/extract-scanner-status (mk-scanner-status-doc status-opts))
        nodes {"n1" {:timestamp-ms ts-ms
                     :node "n1"
                     :scanner sc
                     :prometheus {:ok? true
                                  :summary {:process-rss-bytes rss
                                            :process-cpu-seconds cpu}}}}]
    {:timestamp-ms ts-ms
     :phase phase
     :nodes nodes
     :aggregate (metrics/aggregate-node-snapshots nodes)}))

(deftest telemetry-delta-summary-test
  (let [s1 (mk-cluster-snap 1000 :scanner-active
                            {:scanned 100 :usage 10 :lifecycle 2 :bucket-repl 2
                             :site-repl 2 :heal 1 :bitrot 1
                             :throttle-events 1 :budget-waits 1 :yield-events 1
                             :charged-ops 50 :charged-bytes 100000
                             :iops-limit 100 :bps-limit 1000000 :concurrency 4}
                            :rss 100000000.0 :cpu 10.0)
        s2 (mk-cluster-snap 11000 :scanner-active
                            {:scanned 350 :usage 60 :lifecycle 12 :bucket-repl 10
                             :site-repl 8 :heal 6 :bitrot 5
                             :throttle-events 6 :budget-waits 9 :yield-events 4
                             :charged-ops 350 :charged-bytes 2100000
                             :iops-limit 100 :bps-limit 1000000 :concurrency 4}
                            :rss 110000000.0 :cpu 12.5)
        delta (metrics/telemetry-delta-summary [s1 s2])]
    (testing "computes exact deltas across all 6 ScannerWorkSources, pacing, budget, and resources"
      (is (= 2 (:sample-count delta)))
      (is (= 10000 (:duration-ms delta)))
      (is (= 250 (:objects-scanned-delta delta)))
      (is (= 50 (get-in delta [:work-sources-delta :usage :checked])))
      (is (= 10 (get-in delta [:work-sources-delta :lifecycle :executed])))
      (is (= 8 (get-in delta [:work-sources-delta :bucket-replication :queued])))
      (is (= 6 (get-in delta [:work-sources-delta :site-replication :checked])))
      (is (= 5 (get-in delta [:work-sources-delta :heal :executed])))
      (is (= 4 (get-in delta [:work-sources-delta :bitrot :checked])))
      (is (= 5 (get-in delta [:pacing-delta :throttle-sleep-events])))
      (is (= 8 (get-in delta [:pacing-delta :disk-io-budget-wait-events])))
      (is (= 3 (get-in delta [:pacing-delta :yield-events])))
      (is (= 16 (get-in delta [:pacing-delta :total-pacing-events])))
      (is (true? (get-in delta [:disk-io-budget :within-budget?])))
      (is (= 4 (get-in delta [:concurrency-limit :last])))
      (is (= 10000000.0 (get-in delta [:resource :rss-delta-bytes])))
      (is (= 2.5 (get-in delta [:resource :cpu-seconds-delta])))))

  (testing "flags per-disk I/O budget violation when charged rate exceeds limit * tolerance"
    (let [s1 (mk-cluster-snap 0 :scanner-active {:charged-ops 0 :iops-limit 20})
          s2 (mk-cluster-snap 10000 :scanner-active {:charged-ops 500 :iops-limit 20})
          delta (metrics/telemetry-delta-summary [s1 s2] {:budget-burst-tolerance 1.25})]
      (is (false? (get-in delta [:disk-io-budget :within-budget?])))
      (is (= 1 (count (get-in delta [:disk-io-budget :violations]))))))

  (testing "node scrape dropout does NOT manufacture phantom lifetime counter spikes"
    (let [sc-n1-t1 (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 1000 :usage 100 :charged-ops 200}))
          sc-n2-t1 (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 2000 :usage 200 :charged-ops 400}))
          sc-n1-t2 (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 1020 :usage 105 :charged-ops 210}))
          sc-n1-t3 (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 1050 :usage 112 :charged-ops 225}))
          sc-n2-t3 (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 2040 :usage 210 :charged-ops 415}))
          t1 {:timestamp-ms 1000 :phase :scanner-active
              :nodes {"n1" {:node "n1" :scanner sc-n1-t1 :prometheus {:ok? true :summary {:process-cpu-seconds 10.0}}}
                      "n2" {:node "n2" :scanner sc-n2-t1 :prometheus {:ok? true :summary {:process-cpu-seconds 20.0}}}}}
          ;; n2 timed out at t2 (:scanner is nil)
          t2 {:timestamp-ms 3000 :phase :scanner-active
              :nodes {"n1" {:node "n1" :scanner sc-n1-t2 :prometheus {:ok? true :summary {:process-cpu-seconds 10.5}}}
                      "n2" {:node "n2" :scanner nil :prometheus {:ok? false}}}}
          ;; n2 returns at t3 with lifetime counter 2040 (delta since t1 is 40, NOT 2040!)
          t3 {:timestamp-ms 5000 :phase :scanner-active
              :nodes {"n1" {:node "n1" :scanner sc-n1-t3 :prometheus {:ok? true :summary {:process-cpu-seconds 11.0}}}
                      "n2" {:node "n2" :scanner sc-n2-t3 :prometheus {:ok? true :summary {:process-cpu-seconds 21.5}}}}}
          delta (metrics/telemetry-delta-summary [t1 t2 t3])]
      (is (= 90 (:objects-scanned-delta delta)))
      (is (= 22 (get-in delta [:work-sources-delta :usage :checked])))
      (is (= 2.5 (get-in delta [:resource :cpu-seconds-delta])))
      (is (= 40 (reduce + 0 (map :charged-ops-delta (get-in delta [:disk-io-budget :disks])))))))

  (testing "process restart counter reset (curr < prev) adds post-restart count cleanly"
    (let [s1 (mk-cluster-snap 1000 :scanner-active {:scanned 500 :usage 50})
          s2 (mk-cluster-snap 5000 :scanner-active {:scanned 35 :usage 7})
          delta (metrics/telemetry-delta-summary [s1 s2])]
      (is (= 35 (:objects-scanned-delta delta)))
      (is (= 7 (get-in delta [:work-sources-delta :usage :checked])))))

  (testing "single-sample (n = 1) and empty (n = 0) edge cases return zero deltas rather than lifetime totals"
    (let [s1 (mk-cluster-snap 1000 :scanner-active {:scanned 9999 :usage 500 :concurrency 4})
          d1 (metrics/telemetry-delta-summary [s1])
          d0 (metrics/telemetry-delta-summary [])]
      (is (true? (:insufficient-samples? d1)))
      (is (= 0 (:objects-scanned-delta d1)))
      (is (= 0 (get-in d1 [:work-sources-delta :usage :checked])))
      (is (= 0 (get-in d1 [:pacing-delta :total-pacing-events])))
      (is (false? (get-in d1 [:disk-io-budget :within-budget?])))
      (is (= 4 (get-in d1 [:concurrency-limit :last])))
      (is (true? (:insufficient-samples? d0)))
      (is (= 0 (:objects-scanned-delta d0)))))

  (testing "dual-3x2 snapshots scope scanner aggregation and deltas to Site A by default"
    (let [sc-a1 (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 100 :concurrency 4}))
          sc-a2 (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 180 :concurrency 4}))
          sc-b-idle (metrics/extract-scanner-status (mk-scanner-status-doc {:scanned 5000 :concurrency 1}))
          snap1 {:timestamp-ms 1000 :nodes {"a1" {:node "a1" :scanner sc-a1}
                                            "b1" {:node "b1" :scanner sc-b-idle}}}
          snap2 {:timestamp-ms 3000 :nodes {"a1" {:node "a1" :scanner sc-a2}
                                            "b1" {:node "b1" :scanner sc-b-idle}}}
          delta (metrics/telemetry-delta-summary [snap1 snap2])]
      (is (= 80 (:objects-scanned-delta delta)))
      (is (= 4 (get-in delta [:concurrency-limit :min]))))))

;; ---------------------------------------------------------------------------
;; 3. Foreground SLA Checker Tests (Pass, P99 Breach, Tput Collapse, Anti-Vacuity, Budget)
;; ---------------------------------------------------------------------------

(defn- mk-phase-ops
  "Generate paired `:invoke`/`:ok` (and optional `:fail`) ops for `phase` over
  `duration-s` seconds with given `latency-ms`."
  [phase start-ns count-ok duration-s latency-ms & {:keys [fail-count] :or {fail-count 0}}]
  (let [total (+ count-ok fail-count)
        step-ns (long (/ (* (double duration-s) 1e9) (max 1 total)))
        lat-ns (long (* (double latency-ms) 1e6))]
    (vec
     (mapcat (fn [i]
               (let [t0 (+ start-ns (* i step-ns))
                     t1 (+ t0 lat-ns)
                     proc (mod i 4)
                     f (nth [:get :put :head :list :delete] (mod i 5))
                     ok? (< i count-ok)]
                 [{:process proc :type :invoke :f f :phase phase :time t0}
                  {:process proc :type (if ok? :ok :fail) :f f :phase phase
                   :time t1 :latency-ns lat-ns}]))
             (range total)))))

(defn- healthy-active-telemetry
  []
  {:sample-count 10
   :duration-ms 60000
   :duration-s 60.0
   :objects-scanned-delta 1200
   :work-sources-delta {:usage {:checked 200 :queued 0 :executed 20 :failed 0 :skipped 0 :missed 0}
                        :lifecycle {:checked 100 :queued 15 :executed 15 :failed 0 :skipped 0 :missed 0}
                        :bucket-replication {:checked 80 :queued 12 :executed 12 :failed 0 :skipped 0 :missed 0}
                        :site-replication {:checked 60 :queued 10 :executed 10 :failed 0 :skipped 0 :missed 0}
                        :heal {:checked 40 :queued 5 :executed 5 :failed 0 :skipped 0 :missed 0}
                        :bitrot {:checked 30 :queued 4 :executed 4 :failed 0 :skipped 0 :missed 0}}
   :pacing-delta {:throttle-sleep-events 12
                  :disk-io-budget-wait-events 24
                  :yield-events 8
                  :total-pacing-events 44}
   :disk-io-budget {:disks [{:node "n1" :disk "data1" :within-budget? true}]
                    :within-budget? true
                    :violations []}
   :concurrency-limit {:min 4 :max 4 :last 4}})

(deftest foreground-sla-checker-test
  (let [chk (sla/foreground-sla-checker {:sla-p99-ratio 1.20
                                         :sla-p99-ms 50.0
                                         :sla-min-tput-ratio 0.92})
        base-ops (mk-phase-ops :baseline 0 100 10.0 10.0)
        act-ops (mk-phase-ops :scanner-active 20000000000 96 10.0 11.0)
        rec-ops (mk-phase-ops :recovery 40000000000 100 10.0 10.5)
        rec-tel (assoc (healthy-active-telemetry) :concurrency-limit {:min 4 :max 4 :last 4})]
    (testing "passes when all 6 sources are active, latency/throughput stay within SLA, and budget/pacing hold"
      (let [hist (mk-history (concat base-ops act-ops rec-ops
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)
                                                        :recovery rec-tel}}}]))
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)))
        (is (= :sla-passed (:reason res)))
        (is (empty? (:errors res)))
        (is (<= (get-in res [:ratios :p99-ratio]) 1.20))
        (is (>= (get-in res [:ratios :tput-ratio]) 0.92))))

    (testing "fails with :p99-ratio-breach and :p99-absolute-breach when tail latency regresses"
      (let [slow-act (mk-phase-ops :scanner-active 20000000000 96 10.0 60.0)
            hist (mk-history (concat base-ops slow-act
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)}}}]))
            res (checker/check chk {} hist {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :p99-ratio-breach))
        (is (contains? types :p99-absolute-breach))))

    (testing "fails with :throughput-collapse when active throughput drops below sla-min-tput-ratio"
      (let [low-tput-act (mk-phase-ops :scanner-active 20000000000 50 10.0 10.5)
            hist (mk-history (concat base-ops low-tput-act
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)}}}]))
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :throughput-collapse (:type %)) (:errors res)))))

    (testing "Anti-Vacuity: rejects idle scanner (objects-scanned == 0 or any of 6 work sources idle)"
      (let [idle-zero-scan (assoc (healthy-active-telemetry) :objects-scanned-delta 0)
            hist-zero (mk-history (concat base-ops act-ops
                                          [{:process 0 :type :ok :f :telemetry-summary
                                            :value {:phases {:scanner-active idle-zero-scan}}}]))
            res-zero (checker/check chk {} hist-zero {})
            idle-bitrot (assoc-in (healthy-active-telemetry)
                                  [:work-sources-delta :bitrot]
                                  {:checked 0 :queued 0 :executed 0 :failed 0 :skipped 0 :missed 0})
            hist-bitrot (mk-history (concat base-ops act-ops
                                            [{:process 0 :type :ok :f :telemetry-summary
                                              :value {:phases {:scanner-active idle-bitrot}}}]))
            res-bitrot (checker/check chk {} hist-bitrot {})
            checked-only (assoc-in (healthy-active-telemetry)
                                   [:work-sources-delta :heal]
                                   {:checked 40 :queued 0 :executed 0 :failed 0 :skipped 0 :missed 0})
            hist-checked-only (mk-history (concat base-ops act-ops
                                                  [{:process 0 :type :ok :f :telemetry-summary
                                                    :value {:phases {:scanner-active checked-only}}}]))
            res-checked-only (checker/check chk {} hist-checked-only {})]
        (is (false? (:valid? res-zero)))
        (is (= :vacuous-idle-scanner (:reason res-zero)))
        (is (false? (:valid? res-bitrot)))
        (is (= :vacuous-idle-scanner (:reason res-bitrot)))
        (is (false? (:valid? res-checked-only)))
        (is (= :vacuous-idle-scanner (:reason res-checked-only)))))

    (testing "rejects disk I/O budget violation, disengaged pacing, and pinned recovery concurrency"
      (let [bad-budget (-> (healthy-active-telemetry)
                           (assoc :disk-io-budget {:disks [{:disk "data1" :within-budget? false}]
                                                   :within-budget? false
                                                   :violations [{:disk "data1"}]})
                           (assoc :pacing-delta {:throttle-sleep-events 0
                                                 :disk-io-budget-wait-events 0
                                                 :yield-events 0
                                                 :total-pacing-events 0}))
            pinned-rec (assoc rec-tel :concurrency-limit {:min 1 :max 1 :last 1})
            hist (mk-history (concat base-ops act-ops rec-ops
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active bad-budget
                                                        :recovery pinned-rec}}}]))
            res (checker/check chk {} hist {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :disk-io-budget-exceeded))
        (is (contains? types :scanner-pacing-not-engaged))
        (is (contains? types :scanner-concurrency-not-recovered))))

    (testing "returns :unknown on missing history or when only :default telemetry exists without :scanner-active"
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (let [hist-default-only (mk-history (concat base-ops act-ops
                                                  [{:process 0 :type :ok :f :telemetry-summary
                                                    :value {:phases {:default (healthy-active-telemetry)}}}]))
            res (checker/check chk {} hist-default-only {})]
        (is (= :unknown (:valid? res)))
        (is (= :missing-sla-evidence (:reason res)))))

    (testing "rejects zero/non-positive baseline latency or throughput with :invalid-zero-baseline"
      (let [zero-base (mk-phase-ops :baseline 0 50 10.0 0.0)
            hist (mk-history (concat zero-base act-ops
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)}}}]))
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (= :invalid-zero-baseline (:reason res)))
        (is (some #(= :invalid-zero-baseline (:type %)) (:errors res)))))

    (testing "validates Phase 3 (:scanner-fault) liveness, error-rate cap, and fault p99 ceiling"
      (let [fault-chk (sla/foreground-sla-checker {:sla-p99-ratio 1.20
                                                   :sla-min-tput-ratio 0.92
                                                   :fault-max-error-rate 0.25
                                                   :fault-p99-ratio 2.0})
            ok-fault-ops (mk-phase-ops :scanner-fault 30000000000 45 10.0 15.0 :fail-count 5)
            pass-hist (mk-history (concat base-ops act-ops ok-fault-ops rec-ops
                                          [{:process 0 :type :ok :f :telemetry-summary
                                            :value {:phases {:scanner-active (healthy-active-telemetry)
                                                             :recovery rec-tel}}}]))
            pass-res (checker/check fault-chk {} pass-hist {})
            hung-hist (mk-history (concat base-ops act-ops
                                          [{:process 0 :type :ok :f :phase-marker :phase :scanner-fault :value {:phase :scanner-fault}}]
                                          rec-ops
                                          [{:process 0 :type :ok :f :telemetry-summary
                                            :value {:phases {:scanner-active (healthy-active-telemetry)
                                                             :recovery rec-tel}}}]))
            hung-res (checker/check fault-chk {} hung-hist {})
            bad-fault-ops (mk-phase-ops :scanner-fault 30000000000 20 10.0 35.0 :fail-count 20)
            bad-hist (mk-history (concat base-ops act-ops bad-fault-ops
                                         [{:process 0 :type :ok :f :telemetry-summary
                                           :value {:phases {:scanner-active (healthy-active-telemetry)}}}]))
            bad-res (checker/check fault-chk {} bad-hist {})
            bad-types (set (map :type (:errors bad-res)))]
        (is (true? (:valid? pass-res)))
        (is (number? (get-in pass-res [:ratios :fault-p99-ratio])))
        (is (false? (:valid? hung-res)))
        (is (some #(= :scanner-fault-phase-hung (:type %)) (:errors hung-res)))
        (is (false? (:valid? bad-res)))
        (is (contains? bad-types :scanner-fault-error-rate-breach))
        (is (contains? bad-types :scanner-fault-p99-breach))))

    (testing "rejects :recovery phase with 0 ok-ops or nil concurrency limit"
      (let [fail-only-rec (mk-phase-ops :recovery 40000000000 0 10.0 10.0 :fail-count 10)
            nil-conc-tel (assoc rec-tel :concurrency-limit nil)
            hist (mk-history (concat base-ops act-ops fail-only-rec
                                     [{:process 0 :type :ok :f :telemetry-summary
                                       :value {:phases {:scanner-active (healthy-active-telemetry)
                                                        :recovery nil-conc-tel}}}]))
            res (checker/check chk {} hist {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :recovery-no-ok-ops))
        (is (contains? types :scanner-concurrency-not-recovered))))))

;; ---------------------------------------------------------------------------
;; 4. All-in-One 8-Invariant Checker Tests (INV-1 through INV-8)
;; ---------------------------------------------------------------------------

(deftest scanner-all-responsibilities-checker-test
  (let [chk (saio/scanner-all-responsibilities-checker)
        good-ws (:work-sources-delta (healthy-active-telemetry))
        good-evidence {:inv1-propagated-checked 5
                       :inv1-corrupt-propagated 0
                       :inv2-deleted-checked 4
                       :inv2-resurrected-keys 0
                       :inv3-worm-checked 2
                       :inv3-worm-violations 0
                       :inv4-repl-stalled-count 0
                       :inv4-missing-delete-markers 0
                       :inv4-repl-loop-detected? false
                       :inv5-all-buckets-certified? true
                       :inv5-usage-mismatches 0
                       :inv5-site-repl-size-inflated? false
                       :inv6-objects-scanned-delta 400
                       :inv6-work-sources-delta good-ws
                       :inv6-checkpoint-stalled? false
                       :inv6-status-lock-timeouts 0
                       :inv7-scanner-wedged? false
                       :inv7-mrf-retry-storm? false
                       :inv7-healthy-duties-blocked? false
                       :inv8-post-recovery-errors 0
                       :inv8-disk-io-budget-ok? true
                       :inv8-pacing-engaged? true
                       :inv8-concurrency-recovered? true}]
    (testing "passes when all 8 invariants (INV-1..INV-8) hold"
      (let [res (checker/check chk {} (mk-history [{:process 0 :type :ok :f :all-in-one-verify :value good-evidence}]) {})]
        (is (true? (:valid? res)))
        (is (empty? (:errors res)))
        (is (every? true? (vals (:invariants res))))))

    (testing "returns :unknown when verification op is absent or incomplete"
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk {}
                                              (mk-history [{:process 0 :type :ok :f :all-in-one-verify
                                                            :value (dissoc good-evidence :inv5-all-buckets-certified?)}])
                                              {})))))

    (testing "detects violations of every single invariant INV-1 through INV-8"
      (doseq [[inv-key mutated expected-err]
              [[:inv1 (assoc good-evidence :inv1-corrupt-propagated 1) :inv1-corrupt-block-propagated]
               [:inv2 (assoc good-evidence :inv2-resurrected-keys 1) :inv2-tombstone-resurrected]
               [:inv2 (assoc good-evidence :inv2-deleted-checked 0) :inv2-tombstone-resurrected]
               [:inv3 (assoc good-evidence :inv3-worm-violations 1) :inv3-worm-violated]
               [:inv4 (assoc good-evidence :inv4-repl-loop-detected? true) :inv4-ilm-repl-divergence]
               [:inv5 (assoc good-evidence :inv5-all-buckets-certified? false) :inv5-usage-not-converged]
               [:inv6 (assoc good-evidence :inv6-objects-scanned-delta 0) :vacuous-idle-scanner]
               [:inv6 (assoc-in good-evidence [:inv6-work-sources-delta :site-replication :checked] 0) :inv6-work-source-starved]
               [:inv6 (assoc-in good-evidence [:inv6-work-sources-delta :heal]
                                {:checked 25 :queued 0 :executed 0 :failed 0 :skipped 0 :missed 0}) :inv6-work-source-starved]
               [:inv7 (assoc good-evidence :inv7-mrf-retry-storm? true) :inv7-unrecoverable-bitrot-not-contained]
               [:inv8 (assoc good-evidence :inv8-disk-io-budget-ok? false) :inv8-foreground-isolation-breach]]]
        (let [res (checker/check chk {} (mk-history [{:process 0 :type :ok :f :all-in-one-verify :value mutated}]) {})]
          (is (false? (:valid? res)) (str "expected false for " inv-key))
          (is (false? (get-in res [:invariants inv-key])) (str "expected invariant flag false for " inv-key))
          (is (some #(= expected-err (:type %)) (:errors res)) (str "expected " expected-err)))))))

;; ---------------------------------------------------------------------------
;; 5. Dual-3x2 Topology, DB Env Precedence, Admin Scrape & Suite Wiring Tests
;; ---------------------------------------------------------------------------

(deftest dual-3x2-db-env-and-suite-wiring-test
  (testing "dual-3x2 topology helpers split sites, map Site B peers to Site A, and generate isolated site RUSTFS_VOLUMES"
    (let [nodes (topo/resolve-nodes topo/default-jepsen-nodes :dual-3x2 "n%d")
          dual-test {:topology :dual-3x2 :nodes nodes :s3-port 9000}
          single-test {:topology :3x2 :nodes ["n1" "n2" "n3"] :s3-port 9000}]
      (is (true? (topo/dual-site? :dual-3x2)))
      (is (false? (topo/dual-site? :4x4)))
      (is (= ["a1" "a2" "a3" "b1" "b2" "b3"] nodes))
      (is (= ["a1" "a2" "a3"] (topo/site-a-nodes nodes)))
      (is (= ["b1" "b2" "b3"] (topo/site-b-nodes nodes)))
      (is (= :site-a (topo/node-site "a2")))
      (is (= :site-b (topo/node-site "b3")))
      (is (nil? (topo/node-site "n1")))
      (is (= ["a1" "a2" "a3" "a1" "a2" "a3"]
             (mapv #(topo/site-a-peer-for-node dual-test %) nodes)))
      (is (= ["n1" "n2" "n3"]
             (mapv #(topo/site-a-peer-for-node single-test %) ["n1" "n2" "n3"])))
      (is (= "http://a{1...3}:9000/var/lib/rustfs/data{1...2}"
             (topo/site-volumes-arg nodes :dual-3x2 9000 "a1")))
      (is (= "http://b{1...3}:9000/var/lib/rustfs/data{1...2}"
             (topo/site-volumes-arg nodes :dual-3x2 9000 "b2")))))

  (testing "client open! routes Site-A buckets to Site A peers on :dual-3x2 while preserving local active-active site-repl-put"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :s3-port 9000
                     :access-key "ak"
                     :secret-key "sk"}
          endpoints (atom [])]
      (with-redefs [s3/make-client (fn [{:keys [endpoint]}]
                                     (swap! endpoints conj endpoint)
                                     {:endpoint endpoint})
                    admin/make-http-client (constantly :fake-http)]
        (let [sla-w (saio/scanner-foreground-sla-workload dual-test)
              sla-b2 (client/open! (:client sla-w) dual-test "b2")
              s1-w (sw/scanner-checkpoint-failover-workload (assoc dual-test :bucket "jepsen"))
              s1-b3 (client/open! (:client s1-w) dual-test "b3")
              all-w (saio/scanner-all-responsibilities-workload dual-test)
              all-b1 (client/open! (:client all-w) dual-test "b1")]
          (is (= "a2" (:node sla-b2)))
          (is (= {:endpoint "http://a2:9000"} (:conn sla-b2)))
          (is (= "a3" (:node s1-b3)))
          (is (= {:endpoint "http://a3:9000"} (:conn s1-b3)))
          (is (= "a1" (:site-a-node all-b1)))
          (is (= "b1" (:node all-b1)))
          (is (= {:endpoint "http://a1:9000"} (:site-a-conn all-b1)))
          (is (= {:endpoint "http://b1:9000"} (:local-conn all-b1)))))))

  (testing "db/build-node-env gives CLI --rustfs-env top precedence over dynamic-env-atom and workload defaults"
    (let [dyn (atom {:RUSTFS_SCANNER_SPEED "slow" :RUSTFS_CUSTOM "dyn"})
          test {:topology :dual-3x2
                :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                :s3-port 9000
                :rpc-secret "my-secret"
                :workload-db-env {:RUSTFS_SCANNER_ENABLED "true"
                                  :RUSTFS_SCANNER_SPEED "default"}
                :rustfs-env {:RUSTFS_SCANNER_CYCLE "10"
                             :RUSTFS_SCANNER_SPEED "fast"}
                :dynamic-env-atom dyn}
          env-a (rdb/build-node-env test "a1" "http://a{1...3}:9000/var/lib/rustfs/data{1...2}" false)
          env-b (rdb/build-node-env test "b1" "http://b{1...3}:9000/var/lib/rustfs/data{1...2}" false)]
      (is (= "0.0.0.0:9001" (:RUSTFS_CONSOLE_ADDRESS env-a)))
      (let [custom (assoc test :s3-port 65535 :rustfs-env {:RUSTFS_CONSOLE_ADDRESS "0.0.0.0:19001"
                                            :RUSTFS_ADMIN_LEGACY_ON_S3 "false"})
            env (rdb/build-node-env custom "a1" "http://a{1...3}:65535/var/lib/rustfs/data{1...2}" false)]
        (is (= "false" (:RUSTFS_ADMIN_LEGACY_ON_S3 env)))
        (is (= "0.0.0.0:19001" (:RUSTFS_CONSOLE_ADDRESS env)))
        (is (= 19001 (:port (admin/observation-route custom)))))
      (is (= "true" (:RUSTFS_SCANNER_ENABLED env-a)))
      (is (= "10" (:RUSTFS_SCANNER_CYCLE env-a)))
      (is (= "fast" (:RUSTFS_SCANNER_SPEED env-a)))
      (is (= "dyn" (:RUSTFS_CUSTOM env-a)))
      (is (= "my-secret-site-a" (:RUSTFS_RPC_SECRET env-a)))
      (is (= "my-secret-site-b" (:RUSTFS_RPC_SECRET env-b)))))

  (testing "db/reconfigure-and-restart-cluster! stops all nodes before starting any node"
    (let [events (atom [])
          test {:topology :3x2 :nodes ["n1" "n2" "n3"] :dynamic-env-atom (atom {})}]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    rdb/stop-node! (fn [_ n] (swap! events conj [:stop n]))
                    rdb/start-node! (fn [_ n] (swap! events conj [:start n]))
                    rdb/wait-ready! (fn [_ n] (swap! events conj [:ready n]))]
        (rdb/reconfigure-and-restart-cluster! test {:RUSTFS_SCANNER_ENABLED "true"})
        (is (= [[:stop "n1"] [:stop "n2"] [:stop "n3"]
                [:start "n1"] [:start "n2"] [:start "n3"]
                [:ready "n1"] [:ready "n2"] [:ready "n3"]]
               @events)))))

  (testing "ForegroundSlaClient :phase-transition isolates seeding/restart under :transition before :scanner-active"
    (let [w (saio/scanner-foreground-sla-workload {:topology :3x2 :nodes ["n1" "n2" "n3"] :s3-port 9000})
          cl (:client w)
          st (:state cl)
          pa (atom :baseline)
          samples (atom [])
          observed-phases (atom [])]
      (swap! st assoc :phase-atom pa :sampler {:samples samples})
      (with-redefs [rdb/reconfigure-and-restart-cluster!
                    (fn [_ _]
                      (swap! observed-phases conj [:during-reconfigure @pa])
                      {:reconfigured? true})
                    metrics/collect-cluster-telemetry
                    (fn [_ {:keys [phase]}]
                      (swap! observed-phases conj [:boundary-collect @pa phase])
                      {:timestamp-ms 2000 :phase phase :nodes {}})
                    s3/make-client (constantly :fake-s3)
                    s3/close-client! (constantly nil)
                    s3/ensure-bucket! (constantly :ok)
                    s3/put-object! (constantly {:sha256 "h" :version-id "v1"})
                    s3/put-object-retention! (constantly :ok)
                    s3/put-object-legal-hold! (constantly :ok)
                    s3/put-object-tagging! (constantly :ok)
                    s3/delete-object! (constantly {:delete-marker? true})
                    s3/create-multipart! (constantly "u1")
                    s3/put-bucket-lifecycle-rules! (constantly :ok)
                    admin/make-http-client (constantly :fake-http)
                    admin/close-http-client! (constantly nil)
                    admin/add-s3-tier! (constantly {:status 200 :body "{}"})
                    admin/set-remote-replication-target! (constantly {:status 200 :body "\"arn:rustfs:repl\""})
                    s3/put-bucket-replication! (constantly :ok)]
        (client/invoke! cl {:topology :3x2 :nodes ["n1" "n2" "n3"] :s3-port 9000}
                        {:type :invoke :f :phase-transition :value {:to :scanner-active}})
        (is (= [[:during-reconfigure :transition]
                [:boundary-collect :transition :scanner-active]]
               @observed-phases))
        (is (= :scanner-active @pa)))))

  (testing "CLI parse-env-kv and scanner-full suite registration"
    (is (= ["RUSTFS_SCANNER_SPEED" "default"] (core/parse-env-kv "RUSTFS_SCANNER_SPEED=default")))
    (is (nil? (core/parse-env-kv "INVALID_NO_EQUALS")))
    (is (contains? workloads/scanner-workloads :scanner-all-responsibilities))
    (is (contains? workloads/scanner-workloads :scanner-foreground-sla))
    (is (contains? workloads/scanner-full-workloads :scanner-all-responsibilities))
    (is (contains? workloads/scanner-full-workloads :scanner-foreground-sla))
    (is (= "/rustfs/admin/v3/site-replication/add" (:site-repl-add admin/historical-paths)))
    (is (= "/rustfs/admin/v3/site-replication/remove" (:site-repl-remove admin/historical-paths)))
    (is (= "/rustfs/admin/v3/site-replication/resync/op" (:site-repl-resync admin/historical-paths)))))

;; ---------------------------------------------------------------------------
;; 6. Admin v3/v4 Request Serialization & Response Contract Tests
;; ---------------------------------------------------------------------------

(deftest admin-v3-v4-contracts-and-parsers-test
  (testing "site-replication-add! serializes PeerSite \"endpoints\" and checks body success"
    (let [captured (atom nil)]
      (with-redefs [admin/admin-request! (fn [req]
                                           (reset! captured req)
                                           {:status 200 :body "{\"success\":true}"})]
        (let [resp (admin/site-replication-add!
                    {:observation-route {:historical? true}
          :endpoint "http://a1:9000"
                     :sites [{:name "site-a" :endpoints "http://a1:9000" :access-key "ak" :secret-key "sk"}
                             {:name "site-b" :endpoint "http://b1:9000" :access-key "ak" :secret-key "sk"}]})]
          (is (= "PUT" (:method @captured)))
          (is (= "/rustfs/admin/v3/site-replication/add" (:path @captured)))
          (is (str/includes? (:body @captured) "\"endpoints\":\"http://a1:9000\""))
          (is (str/includes? (:body @captured) "\"endpoints\":\"http://b1:9000\""))
          (is (not (str/includes? (:body @captured) "\"endpoint\":")))
          (is (true? (admin/site-replication-response-ok? resp)))))
      (is (true? (admin/site-replication-response-ok? {:status 200 :body ""})))
      (is (false? (admin/site-replication-response-ok? {:status 200 :body "{\"success\":false,\"errorDetail\":\"peer unreachable\"}"})))
      (is (false? (admin/site-replication-response-ok? {:status 500 :body "{\"success\":true}"})))))

  (testing "site-replication-resync! uses PUT /resync/op?operation=... with PeerInfo JSON body"
    (let [captured (atom nil)]
      (with-redefs [admin/admin-request! (fn [req]
                                           (reset! captured req)
                                           {:status 200 :body "{}"})]
        (admin/site-replication-resync!
         {:observation-route {:historical? true}
          :endpoint "http://a1:9000"
          :operation "start"
          :deployment-id "dep-site-b"
          :peer-endpoint "http://b1:9000"})
        (is (= "PUT" (:method @captured)))
        (is (= "/rustfs/admin/v3/site-replication/resync/op?operation=start" (:path @captured)))
        (is (str/includes? (:body @captured) "\"deploymentId\":\"dep-site-b\""))
        (is (str/includes? (:body @captured) "\"endpoint\":\"http://b1:9000\"")))))

  (testing "background-heal-status! uses V5 GET and still parses historical BgHealStatus without fake zero counts"
    (let [captured (atom nil)]
      (with-redefs [admin/admin-request! (fn [req]
                                           (reset! captured req)
                                           {:status 200
                                            :body "{\"healQueueLength\":2,\"healActiveTasks\":1,\"healOperations\":9}"})]
        (let [resp (admin/background-heal-status! {:endpoint "http://a1:9000"})
              parsed (admin/parse-background-heal-status resp)]
          (is (= "GET" (:method @captured)))
          (is (= "/rustfs/admin/v5/backgroundHeal" (:path @captured)))
          (is (= {:queue-length 2 :active-tasks 1 :operations 9
                  :healed-items nil :read-repair-count nil :eexist-failures nil}
                 parsed))))
      (is (= {:queue-length 0 :active-tasks 0 :operations 14
              :healed-items nil :read-repair-count nil :eexist-failures nil}
             (admin/parse-background-heal-status
              {:status 200
               :body "{\"healQueueLength\":0,\"healActiveTasks\":0,\"healOperations\":{\"totalTasks\":14,\"completedTasks\":14}}"})))
      (is (nil? (admin/parse-background-heal-status {:status 405 :body "Method Not Allowed"})))
      (is (nil? (admin/parse-background-heal-status {:status 200 :body "{}"})))
      (is (nil? (admin/parse-background-heal-status {:status 500 :body "err"})))))

  (testing "replication-mrf! passes bucket & aggregate params and parses PascalCase, snake_case, and NDJSON"
    (let [paths-seen (atom [])]
      (with-redefs [admin/admin-request! (fn [req]
                                           (swap! paths-seen conj (:path req))
                                           {:status 200 :body "{\"TotalFailedCount\":3,\"QueuedCount\":2}"})]
        (let [resp (admin/replication-mrf! {:endpoint "http://a1:9000" :bucket "bkt-bucket-repl"})
              _ (admin/replication-mrf! {:endpoint "http://a1:9000" :bucket "bkt-bucket-repl" :aggregate? false
                                          :observation-route {:historical? true}})
              counts (admin/parse-replication-mrf-counts resp)]
          (is (= ["/rustfs/admin/v5/replicationFailures?bucket=bkt-bucket-repl&view=DETAIL"
                  "/rustfs/admin/v3/replication/mrf?bucket=bkt-bucket-repl"]
                 @paths-seen))
          (is (= 2 (:queued counts)))
          (is (= 3 (:failed counts)))
          (is (= 5 (:total counts)))))
      (is (= {:pending 4 :queued 4 :failed 1 :in-flight 0 :total 5 :head405-retries nil}
             (admin/parse-replication-mrf-counts {:status 200 :body "{\"pending_count\":4,\"failed_count\":1}"})))
      (is (= {:pending 2 :queued 2 :failed 1 :in-flight 0 :total 2 :ndjson-lines 2 :head405-retries nil}
             (admin/parse-replication-mrf-counts
              {:status 200
               :body "{\"bucket\":\"b1\",\"object\":\"k1\",\"retryCount\":0}\n{\"bucket\":\"b1\",\"object\":\"k2\",\"retryCount\":2}\n"})))
      (is (nil? (admin/parse-replication-mrf-counts {:status 400 :body "{\"Code\":\"InvalidArgument\"}"})))
      (is (nil? (admin/parse-replication-mrf-counts {:status 500 :body "internal error"})))
      (is (nil? (admin/parse-replication-mrf-counts {:status 200 :body "not JSON"})))
      (is (nil? (admin/parse-replication-mrf-counts {:status 200 :body "{}"})))))

  (testing "extract-mrf-pending-count parses nested v4 Observation (nodes[].reply.summary & snapshot.responsibilities)"
    (let [obs-doc {"nodes" [{"node" "a1" "reply" {"summary" {"queued" 600 "in_flight" 15}}}
                            {"node" "a2" "reply" {"summary" {"queued" 500 "in_flight" 10}}}
                            {"node" "a3" "reply" nil}]
                   "snapshot" {"responsibilities" [{"key" "k1" "state" "pending"}
                                                   {"key" "k2" "state" "discharged"}]}}
          snap-only {"snapshot" {"responsibilities" [{"key" "k1" "state" "pending"}
                                                     {"key" "k2" "state" "recreate_failed"}]}}
          legacy {"pending_count" 7}]
      (is (= 1125 (admin/extract-mrf-pending-count obs-doc)))
      (is (= 1125 (metrics/extract-mrf-pending-count {:status 200 :body (metrics/->json obs-doc)})))
      (is (= 2 (admin/extract-mrf-pending-count snap-only)))
      (is (= 7 (admin/extract-mrf-pending-count legacy)))
      (is (nil? (admin/extract-mrf-pending-count {:status 503 :body "{}"})))
      (is (nil? (admin/extract-mrf-pending-count {}))))))

(deftest all-in-one-verify-error-and-bootstrap-gates-test
  (testing "failed dual-3x2 site-repl bootstrap, non-404 S3 errors, list failures, and nil concurrency fail closed"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :s3-port 9000
                     :usage-wait-sec 0
                     :access-key "ak"
                     :secret-key "sk"}
          w (saio/scanner-all-responsibilities-workload dual-test)
          st (:state (:client w))
          usage-doc {"usage_snapshot_complete" true
                     "usage_snapshot_converged" true
                     "buckets_usage"
                     {"bkt-usage-ilm"   {"usage_value_state" "certified" "objects_count" 2 "size" 100}
                      "bkt-bucket-repl" {"usage_value_state" "certified" "objects_count" 2 "size" 100}
                      "bkt-site-repl"   {"usage_value_state" "certified" "objects_count" 1 "size" 100}
                      "bkt-bitrot-heal" {"usage_value_state" "certified" "objects_count" 1 "size" 100}
                      "bkt-fg-traffic"  {"usage_value_state" "certified" "objects_count" 2 "size" 100}}}]
      ;; Simulate failed site-repl bootstrap (:site-repl-configured? false) on :dual-3x2
      (reset! st {:site-repl-configured? false
                  :bucket-repl-configured? true
                  :ilm-configured? true
                  :propagated-keys {[:site-repl "site/seed-a-0"]
                                    {:kind :site-repl :bucket "bkt-site-repl" :key "site/seed-a-0" :sha256 "sha-site"}}
                  :fg-deleted #{"fg/del-0"}
                  :repl-deleted #{"prod/dyn-0"}
                  :expiring-keys {}
                  :worm-keys {"exp/worm-0" {:bucket "bkt-usage-ilm" :key "exp/worm-0" :version-id "v1" :sha256 "sha-worm"}}
                  :bitrot-healthy {"healthy/obj-0" {:bucket "bkt-bitrot-heal" :key "healthy/obj-0" :version-id "v2" :sha256 "sha-br"}}
                  :status-lock-timeouts 0})
      (with-redefs [s3/make-client (fn [{:keys [endpoint]}] {:endpoint endpoint})
                    s3/close-client! (constantly nil)
                    admin/make-http-client (constantly :fake-http)
                    admin/close-http-client! (constantly nil)
                    admin/data-usage! (constantly {:status 200 :body (metrics/->json usage-doc)})
                    admin/replication-mrf! (constantly {:status 200 :body "{\"TotalFailedCount\":0,\"QueuedCount\":0}"})
                    admin/mrf-status! (constantly {:status 200 :body "{\"nodes\":[{\"reply\":{\"summary\":{\"queued\":1500}}}]}"})
                    admin/mrf-responsibilities! (constantly {:status 200 :body "{\"responsibilities\":[]}"})
                    metrics/collect-cluster-telemetry (constantly {:timestamp-ms 1000 :nodes {}})
                    ;; Non-404 S3 500 error on get-object! and list-objects! failure
                    s3/get-object! (fn [& _] (throw (RuntimeException. "500 InternalError")))
                    s3/list-objects! (fn [& _] (throw (RuntimeException. "500 ListFailed")))
                    s3/list-versions! (constantly {:versions [] :delete-markers []})]
        (let [cl (client/open! (:client w) dual-test "b1")
              op (client/invoke! cl dual-test {:type :invoke :process 0 :f :all-in-one-verify})
              v (:value op)
              chk-res (checker/check (:checker w) dual-test (mk-history [op]) {})]
          (is (= 1 (:inv1-propagated-checked v)) ":site-repl must NOT be dropped on :dual-3x2")
          (is (= 1 (:inv1-corrupt-propagated v)))
          (is (= 2 (:inv2-deleted-checked v)))
          (is (= 2 (:inv2-resurrected-keys v)) "non-404 S3 errors on deleted keys must fail INV-2")
          (is (= 1 (:inv3-worm-violations v)) "non-404 S3 errors on WORM keys must fail INV-3")
          (is (pos? (:inv4-repl-stalled-count v)) "failed site-repl bootstrap must fail INV-4")
          (is (pos? (:inv5-usage-mismatches v)) "list-objects! failure must fail INV-5")
          (is (true? (:inv7-mrf-retry-storm? v)) "nested Observation queued=1500 must trigger INV-7 storm")
          (is (true? (:inv7-healthy-duties-blocked? v)))
          (is (pos? (:inv8-post-recovery-errors v)))
          (is (false? (:inv8-concurrency-recovered? v)) "nil concurrency must NOT default to true")
          (is (false? (:valid? chk-res)))
          (is (every? false? (vals (:invariants chk-res))))))))

  (testing "wait-fenced-usage-doc compares (epoch, cycle) lexicographically across leader failover"
    (let [mk-doc (fn [ep cy]
                   {"usage_snapshot_complete" true
                    "usage_snapshot_converged" true
                    "buckets_usage"
                    (into {}
                          (for [b ["bkt-usage-ilm" "bkt-bucket-repl" "bkt-site-repl" "bkt-bitrot-heal" "bkt-fg-traffic"]]
                            [b {"usage_value_state" "certified"
                                "objects_count" 2
                                "usage_certification" {"epoch" ep "cycle" cy}}]))})
          fence {:node "a2" :epoch 1 :cycle 3}]
      (with-redefs [admin/data-usage! (constantly {:status 200 :body (metrics/->json (mk-doc 2 0))})]
        (is (true? (:all-certified? (#'saio/wait-fenced-usage-doc :http {} "http://a1:9000" nil fence 0)))
            "cycle 0 of a newer scanner epoch must satisfy a prior epoch's fence"))
      (with-redefs [admin/data-usage! (constantly {:status 200 :body (metrics/->json (mk-doc 1 3))})]
        (is (false? (:all-certified? (#'saio/wait-fenced-usage-doc :http {} "http://a1:9000" nil fence 0)))
            "same epoch and equal cycle must not satisfy fence"))))

  (testing "terminal-prop-candidates supersedes non-overlapping writes and allows absence on indeterminate-only writes"
    (let [seq-overwritten (#'saio/terminal-prop-candidates
                           {:writes [{:type :ok :start 1 :end 2 :sha256 "sha-v1"}
                                     {:type :ok :start 3 :end 4 :sha256 "sha-v2"}]})
          indet-only (#'saio/terminal-prop-candidates
                      {:writes [{:type :info :start 1 :end Long/MAX_VALUE :sha256 "sha-indet"}]})
          concurrent (#'saio/terminal-prop-candidates
                      {:writes [{:type :info :start 1 :end Long/MAX_VALUE :sha256 "sha-indet"}
                                {:type :ok :start 2 :end 3 :sha256 "sha-v2"}]})]
      (is (true? (:must-exist? seq-overwritten)))
      (is (= #{"sha-v2"} (:valid-shas seq-overwritten))
          "non-overlapping v2 must supersede v1")
      (is (false? (:must-exist? indet-only))
          "indeterminate-only first write must allow consistent 404 on both sites")
      (is (= #{"sha-indet"} (:valid-shas indet-only)))
      (is (true? (:must-exist? concurrent)))
      (is (= #{"sha-indet" "sha-v2"} (:valid-shas concurrent)))))

  (testing "first indeterminate :repl-put initializes full :bucket-repl metadata entry"
    (let [dual-test {:topology :dual-3x2 :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :s3-port 9000 :access-key "k" :secret-key "s"}
          w (saio/scanner-all-responsibilities-workload dual-test)
          st (:state (:client w))]
      (with-redefs [s3/make-client (constantly :fake-s3)
                    admin/make-http-client (constantly :fake-http)
                    s3/put-object! (fn [& _] (throw (RuntimeException. "Client execution did not complete before the specified timeout")))]
        (let [cl (client/open! (:client w) dual-test "a1")
              res (client/invoke! cl dual-test {:type :invoke :process 0 :f :repl-put
                                                :value {:key "prod/first-indet" :body "payload-1"}})
              entry (get-in @st [:propagated-keys [:bucket-repl "prod/first-indet"]])]
          (is (= :info (:type res)))
          (is (= :bucket-repl (:kind entry)))
          (is (= "bkt-bucket-repl-replica" (:bucket entry)))
          (is (= "prod/first-indet" (:key entry)))
          (is (false? (:must-exist? (#'saio/terminal-prop-candidates entry)))))))))
