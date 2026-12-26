(ns rustfs.jepsen.temporal-checker-test
  "Unit tests for the non-quiescent sliding-window temporal checker:
    - Monotonic non-regressing `healed_items` and append-only `observed_usage`
    - Multi-pool degraded-read anti-resurrection (`200 OK(V1)` fails closed, `503` valid)
    - Sliding-window projection across live, unhealed (non-quiescent) histories
    - Anti-vacuity (`:unknown` on empty or missing required evidence)."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.temporal-checker :as tc]))

(defn- mk-history
  "Build a Jepsen history with explicit nanosecond timestamps (default 2s step)."
  ([ops] (mk-history ops 2000000000))
  ([ops step-ns]
   (h/history
    (map-indexed (fn [i op]
                   (merge {:index i :time (* i (long step-ns))} op))
                 ops))))

;; ---------------------------------------------------------------------------
;; 1. Monotonic Non-Regressing Counters (healed_items & append-only observed_usage)
;; ---------------------------------------------------------------------------

(deftest monotonic-counters-non-quiescent-test
  (let [chk (tc/non-quiescent-temporal-checker {:window-ms 6000 :slide-ms 3000})]
    (testing "accepts non-regressing healed_items and append-only observed_usage across nodes without quiescence"
      (let [hist (mk-history
                  [{:process 0 :type :ok :f :telemetry-sample :node "n1"
                    :value {:healed_items 0 :observed_usage {"bkt-a" {:bytes 1024 :objects 1}}}}
                   {:process 1 :type :ok :f :telemetry-sample :node "n2"
                    :value {:healed_items 10 :observed_usage {"bkt-a" {:bytes 1024 :objects 1}}}}
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1}}
                   {:process 0 :type :ok :f :telemetry-sample :node "n1"
                    :value {:healed_items 3 :observed_usage {"bkt-a" {:bytes 4096 :objects 4}
                                                             "bkt-b" {:bytes 512 :objects 1}}}}
                   {:process 1 :type :ok :f :telemetry-sample :node "n2"
                    :value {:healed_items 10 :observed_usage {"bkt-a" {:bytes 4096 :objects 4}}}}
                   {:process 0 :type :ok :f :telemetry-sample :node "n1"
                    :value {:healed_items 7 :observed_usage {"bkt-a" {:bytes 8192 :objects 8}
                                                             "bkt-b" {:bytes 2048 :objects 3}}}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)))
        (is (false? (:quiescence-required? res)))
        (is (empty? (:errors res)))
        (is (pos? (:window-count res)))
        (is (some :fault-active? (:windows res)))
        (is (every? :valid? (:windows res)))
        (is (true? (get-in res [:monotonic :valid?])))))

    (testing "immediately flags healed_items regression even across sliding-window boundaries"
      (let [hist (mk-history
                  [{:process 0 :type :ok :f :background-heal-status :node "n1"
                    :value {:healed_items 5}}
                   {:process 0 :type :ok :f :background-heal-status :node "n1"
                    :value {:healed_items 12}}
                   {:process 0 :type :ok :f :background-heal-status :node "n1"
                    :value {:healed_items 12}}
                   {:process 0 :type :ok :f :background-heal-status :node "n1"
                    :value {:healed_items 15}}
                   {:process 0 :type :ok :f :background-heal-status :node "n1"
                    :value {:healed_items 9}}])
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (= :monotonic-counter-regression (:reason res)))
        (is (= 1 (count (:errors res))))
        (is (= :healed_items (get-in res [:errors 0 :counter])))
        (is (= 15.0 (get-in res [:errors 0 :previous])))
        (is (= 9.0 (get-in res [:errors 0 :current])))
        (is (some #(false? (:valid? %)) (:windows res)))))

    (testing "immediately flags append-only observed_usage scalar decrease, per-bucket decrease, and dropped buckets"
      (let [scalar-drop (mk-history
                         [{:process 0 :type :ok :f :usage-sample :node "n1" :value {:observed_usage 4096}}
                          {:process 0 :type :ok :f :usage-sample :node "n1" :value {:observed_usage 8192}}
                          {:process 0 :type :ok :f :usage-sample :node "n1" :value {:observed_usage 2048}}])
            res-scalar (checker/check chk {} scalar-drop {})
            bucket-drop (mk-history
                         [{:process 0 :type :ok :f :usage-sample :node "n1"
                           :value {:observed_usage {"bkt-a" 100 "bkt-b" 200}}}
                          {:process 0 :type :ok :f :usage-sample :node "n1"
                           :value {:observed_usage {"bkt-a" 150}}}])
            res-bucket (checker/check chk {} bucket-drop {})
            all-dropped (mk-history
                         [{:process 0 :type :ok :f :usage-sample :node "n1"
                           :value {:observed_usage {"bkt-a" 100}}}
                          {:process 0 :type :ok :f :usage-sample :node "n1"
                           :value {:observed_usage {}}}])
            res-all-dropped (checker/check chk {} all-dropped {})]
        (is (false? (:valid? res-scalar)))
        (is (= :observed-usage-regression (get-in res-scalar [:errors 0 :type])))
        (is (false? (:valid? res-bucket)))
        (is (= 1 (count (:errors res-bucket))))
        (is (= :observed-usage-bucket-dropped (get-in res-bucket [:errors 0 :type])))
        (is (= ["bkt-b"] (get-in res-bucket [:errors 0 :dropped-buckets])))
        (is (false? (:valid? res-all-dropped)))
        (is (= :observed-usage-bucket-dropped (get-in res-all-dropped [:errors 0 :type])))))

    (testing "allow-restart-reset? permits healed_items reset on explicit restart while still enforcing append-only usage"
      (let [restart-chk (tc/non-quiescent-temporal-checker {:allow-restart-reset? true})
            hist-ok (mk-history
                     [{:process 0 :type :ok :f :telemetry-sample :node "n1"
                       :value {:healed_items 20 :observed_usage 4096 :epoch 1}}
                      {:process 0 :type :ok :f :telemetry-sample :node "n1"
                       :value {:healed_items 2 :observed_usage 4096 :epoch 2 :process-restarted? true}}])
            hist-bad-usage (mk-history
                            [{:process 0 :type :ok :f :telemetry-sample :node "n1"
                              :value {:healed_items 20 :observed_usage 4096 :epoch 1}}
                             {:process 0 :type :ok :f :telemetry-sample :node "n1"
                              :value {:healed_items 2 :observed_usage 1024 :epoch 2 :process-restarted? true}}])]
        (is (true? (:valid? (checker/check restart-chk {} hist-ok {}))))
        (is (false? (:valid? (checker/check restart-chk {} hist-bad-usage {}))))))))

;; ---------------------------------------------------------------------------
;; 2. Multi-Pool Degraded-Read Anti-Resurrection Invariant
;; ---------------------------------------------------------------------------

(deftest multipool-degraded-read-anti-resurrection-test
  (let [chk (tc/non-quiescent-temporal-checker {:window-ms 6000 :slide-ms 3000})]
    (testing "accepts 503 ServiceUnavailable and 200 OK(V2) during active Pool-1 fault without waiting for recovery"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :multipool-put :value {:key "obj-1" :pool :pool-0}}
                   {:process 0 :type :ok :f :multipool-put
                    :value {:key "obj-1" :version-id "v1" :sha256 "sha-v1" :pool :pool-0}}
                   {:process 0 :type :invoke :f :multipool-put :value {:key "obj-1" :pool :pool-1}}
                   {:process 0 :type :ok :f :multipool-put
                    :value {:key "obj-1" :version-id "v2" :sha256 "sha-v2" :pool :pool-1}}
                   ;; Pool-1 fault starts and stays active (no quiescence / no heal!)
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1}}
                   {:process 1 :type :invoke :f :multipool-get :value {:key "obj-1"}}
                   {:process 1 :type :fail :f :multipool-get
                    :value {:key "obj-1" :status 503 :code "ServiceUnavailable"}
                    :error [:unavailable 503 "ServiceUnavailable" "pool 1 degraded"]}
                   {:process 2 :type :invoke :f :multipool-get :value {:key "obj-1"}}
                   {:process 2 :type :ok :f :multipool-get
                    :value {:key "obj-1" :status 200 :found? true :version-id "v2" :sha256 "sha-v2"}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)))
        (is (empty? (:errors res)))
        (is (= 2 (get-in res [:multipool-degraded-reads :reads-checked])))
        (is (= 2 (get-in res [:multipool-degraded-reads :degraded-fault-reads])))
        (is (= 1 (get-in res [:multipool-degraded-reads :valid-503-reads])))
        (is (= 1 (get-in res [:multipool-degraded-reads :ok-200-reads])))))

    (testing "immediately flags 200 OK(V1) during Pool-1 fault after V2 was acknowledged as linearizability violation"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :multipool-put :value {:key "obj-1" :pool :pool-0}}
                   {:process 0 :type :ok :f :multipool-put
                    :value {:key "obj-1" :version-id "v1" :sha256 "sha-v1" :pool :pool-0}}
                   {:process 0 :type :invoke :f :multipool-put :value {:key "obj-1" :pool :pool-1}}
                   {:process 0 :type :ok :f :multipool-put
                    :value {:key "obj-1" :version-id "v2" :sha256 "sha-v2" :pool :pool-1}}
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1}}
                   {:process 1 :type :invoke :f :multipool-get :value {:key "obj-1"}}
                   {:process 1 :type :ok :f :multipool-get
                    :value {:key "obj-1" :status 200 :found? true :version-id "v1" :sha256 "sha-v1"}}])
            res (checker/check chk {} hist {})
            err (first (:errors res))]
        (is (false? (:valid? res)))
        (is (= :multipool-stale-version-resurrection (:reason res)))
        (is (= 1 (count (:errors res))))
        (is (= :multipool-stale-version-resurrection (:type err)))
        (is (true? (:during-pool-fault? err)))
        (is (= #{:pool-1} (:faulty-pools err)))
        (is (= "v1" (get-in err [:observed :version-id])))
        (is (= "v2" (get-in err [:superseded-by :version-id])))
        (is (some #(false? (:valid? %)) (:windows res)))))

    (testing "immediately flags 200 OK(V1) during Pool-1 fault after DeleteMarker was acknowledged, while accepting 404 and 503"
      (let [base [{:process 0 :type :invoke :f :multipool-put :value {:key "obj-dm" :pool :pool-0}}
                  {:process 0 :type :ok :f :multipool-put
                   :value {:key "obj-dm" :version-id "v1" :sha256 "sha-v1" :pool :pool-0}}
                  {:process 0 :type :invoke :f :multipool-delete-marker :value {:key "obj-dm" :pool :pool-1}}
                  {:process 0 :type :ok :f :multipool-delete-marker
                   :value {:key "obj-dm" :version-id "dm-1" :delete-marker? true :pool :pool-1}}
                  {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1}}]
            ok-404-and-503 (mk-history
                            (concat base
                                    [{:process 1 :type :invoke :f :multipool-get :value {:key "obj-dm"}}
                                     {:process 1 :type :fail :f :multipool-get
                                      :error [:unavailable 503 "SlowDown" "pool 1 unavailable"]}
                                     {:process 2 :type :invoke :f :multipool-get :value {:key "obj-dm"}}
                                     {:process 2 :type :ok :f :multipool-get
                                      :value {:key "obj-dm" :status 404 :found? false}}]))
            res-ok (checker/check chk {} ok-404-and-503 {})
            resurrected (mk-history
                         (concat base
                                 [{:process 1 :type :invoke :f :multipool-get :value {:key "obj-dm"}}
                                  {:process 1 :type :ok :f :multipool-get
                                   :value {:key "obj-dm" :status 200 :found? true :version-id "v1" :sha256 "sha-v1"}}]))
            res-bad (checker/check chk {} resurrected {})]
        (is (true? (:valid? res-ok)))
        (is (= 1 (get-in res-ok [:multipool-degraded-reads :valid-503-reads])))
        (is (false? (:valid? res-bad)))
        (is (= :multipool-resurrection-past-delete-marker (get-in res-bad [:errors 0 :type])))
        (is (true? (get-in res-bad [:errors 0 :during-pool-fault?])))))

    (testing "accepts concurrent overlapping writes without false positives and still catches stale V1 during concurrent V3"
      (let [concurrent-ok (mk-history
                           [{:process 0 :type :invoke :f :multipool-put :value {:key "obj-c"}}
                            {:process 1 :type :invoke :f :multipool-put :value {:key "obj-c"}}
                            {:process 1 :type :ok :f :multipool-put
                             :value {:key "obj-c" :version-id "v2" :sha256 "sha-v2"}}
                            {:process 0 :type :ok :f :multipool-put
                             :value {:key "obj-c" :version-id "v1" :sha256 "sha-v1"}}
                            {:process 2 :type :invoke :f :multipool-get :value {:key "obj-c"}}
                            {:process 2 :type :ok :f :multipool-get
                             :value {:key "obj-c" :status 200 :found? true :version-id "v1" :sha256 "sha-v1"}}])
            stale-during-v3 (mk-history
                             [{:process 0 :type :invoke :f :multipool-put :value {:key "obj-c2"}}
                              {:process 0 :type :ok :f :multipool-put
                               :value {:key "obj-c2" :version-id "v1" :sha256 "sha-v1"}}
                              {:process 0 :type :invoke :f :multipool-put :value {:key "obj-c2"}}
                              {:process 0 :type :ok :f :multipool-put
                               :value {:key "obj-c2" :version-id "v2" :sha256 "sha-v2"}}
                              ;; Unfinished V3 invoke (non-quiescent in-flight write)
                              {:process 1 :type :invoke :f :multipool-put :value {:key "obj-c2" :sha256 "sha-v3"}}
                              {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1}}
                              {:process 2 :type :invoke :f :multipool-get :value {:key "obj-c2"}}
                              {:process 2 :type :ok :f :multipool-get
                               :value {:key "obj-c2" :status 200 :found? true :version-id "v1" :sha256 "sha-v1"}}])]
        (is (true? (:valid? (checker/check chk {} concurrent-ok {}))))
        (is (false? (:valid? (checker/check chk {} stale-during-v3 {}))))
        (is (= :multipool-stale-version-resurrection
               (get-in (checker/check chk {} stale-during-v3 {}) [:errors 0 :type])))))

    (testing "healthy client :pool/:pools placement metadata is not misattributed as an active pool fault"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :multipool-put :value {:key "obj-h" :pool :pool-0}}
                   {:process 0 :type :ok :f :multipool-put
                    :value {:key "obj-h" :version-id "v1" :sha256 "sha-v1" :pool :pool-0}}
                   {:process 1 :type :invoke :f :multipool-get :value {:key "obj-h" :pool :pool-0}}
                   {:process 1 :type :ok :f :multipool-get
                    :value {:key "obj-h" :status 200 :found? true :version-id "v1" :sha256 "sha-v1" :pool :pool-0}}
                   ;; Explicit client :degraded-pools annotation still marks that read as degraded without leaking
                   {:process 2 :type :invoke :f :multipool-get :value {:key "obj-h" :degraded-pools [:pool-1]}}
                   {:process 2 :type :ok :f :multipool-get
                    :value {:key "obj-h" :status 200 :found? true :version-id "v1" :sha256 "sha-v1"}}
                   ;; Subsequent healthy client read with :pools placement metadata remains healthy
                   {:process 1 :type :invoke :f :multipool-get :value {:key "obj-h" :pools [:pool-0 :pool-1]}}
                   {:process 1 :type :ok :f :multipool-get
                    :value {:key "obj-h" :status 200 :found? true :version-id "v1" :sha256 "sha-v1" :pools [:pool-0 :pool-1]}}
                   ;; Nemesis :pool start/stop still controls active pool faults accurately
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-2}}
                   {:process 1 :type :invoke :f :multipool-get :value {:key "obj-h" :pool :pool-0}}
                   {:process 1 :type :ok :f :multipool-get
                    :value {:key "obj-h" :status 200 :found? true :version-id "v1" :sha256 "sha-v1" :pool :pool-0}}
                   {:process :nemesis :type :info :f :pool-fault-end :value {:pool :pool-2}}])
            res (checker/check (tc/non-quiescent-temporal-checker {:window-ops 4 :slide-ops 4}) {} hist {})
            [pre-fault-window degraded-window nemesis-window] (:windows res)]
        (is (true? (:valid? res)))
        (is (false? (:fault-active? pre-fault-window)))
        (is (= #{} (:faulty-pools pre-fault-window)))
        (is (true? (:fault-active? degraded-window)))
        (is (= #{:pool-1} (:faulty-pools degraded-window)))
        (is (true? (:fault-active? nemesis-window)))
        (is (= #{:pool-2} (:faulty-pools nemesis-window)))
        (is (= 4 (get-in res [:multipool-degraded-reads :reads-checked])))
        (is (= 2 (get-in res [:multipool-degraded-reads :degraded-fault-reads])))))

    (testing "ignores explicit pinned historical version reads (:requested-version-id)"
      (let [hist (mk-history
                  [{:process 0 :type :ok :f :multipool-put :value {:key "obj-v" :version-id "v1" :sha256 "sha-v1"}}
                   {:process 0 :type :ok :f :multipool-put :value {:key "obj-v" :version-id "v2" :sha256 "sha-v2"}}
                   {:process 1 :type :invoke :f :multipool-get :value {:key "obj-v" :requested-version-id "v1"}}
                   {:process 1 :type :ok :f :multipool-get
                    :value {:key "obj-v" :status 200 :found? true :version-id "v1" :sha256 "sha-v1"}}
                   {:process 2 :type :invoke :f :multipool-get :value {:key "obj-v"}}
                   {:process 2 :type :ok :f :multipool-get
                    :value {:key "obj-v" :status 200 :found? true :version-id "v2" :sha256 "sha-v2"}}])
            res (checker/check chk {} hist {})]
        (is (true? (:valid? res)))
        (is (= 1 (get-in res [:multipool-degraded-reads :reads-checked])))))))

;; ---------------------------------------------------------------------------
;; 3. Anti-Vacuity, Index-Window Mode & Combined Live Monitoring
;; ---------------------------------------------------------------------------

(deftest temporal-checker-anti-vacuity-and-windowing-test
  (testing "returns :unknown on empty history or missing required evidence (never vacuous true)"
    (let [chk (tc/non-quiescent-temporal-checker)
          strict-chk (tc/non-quiescent-temporal-checker {:require-monotonic-evidence? true
                                                         :require-multipool-evidence? true})
          counters-only (mk-history
                         [{:process 0 :type :ok :f :telemetry-sample :node "n1"
                           :value {:healed_items 4 :observed_usage 1024}}])]
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (= :insufficient-temporal-evidence (:reason (checker/check chk {} (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check strict-chk {} counters-only {}))))
      (is (= :missing-multipool-read-evidence (:reason (checker/check strict-chk {} counters-only {}))))))

  (testing "supports index-based sliding windows when ops lack timestamps"
    (let [chk (tc/non-quiescent-temporal-checker {:window-ops 3 :slide-ops 2})
          raw-ops [{:process 0 :type :ok :f :telemetry-sample :node "n1" :value {:healed_items 1}}
                   {:process 0 :type :ok :f :telemetry-sample :node "n1" :value {:healed_items 2}}
                   {:process 0 :type :ok :f :telemetry-sample :node "n1" :value {:healed_items 3}}
                   {:process 0 :type :ok :f :telemetry-sample :node "n1" :value {:healed_items 4}}
                   {:process 0 :type :ok :f :telemetry-sample :node "n1" :value {:healed_items 2}}]
          res (checker/check chk {} raw-ops {})]
      (is (false? (:valid? res)))
      (is (= 2 (:window-count res)))
      (is (true? (:valid? (first (:windows res)))))
      (is (false? (:valid? (second (:windows res))))))))
