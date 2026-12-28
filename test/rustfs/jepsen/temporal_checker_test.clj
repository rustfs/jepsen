(ns rustfs.jepsen.temporal-checker-test
  "Unit tests for the non-quiescent sliding-window temporal checker:
    - Monotonic non-regressing `healed_items` and append-only `observed_usage`
    - Multi-pool degraded-read anti-resurrection (`200 OK(V1)` fails closed, `503` valid)
    - Sliding-window projection across live, unhealed (non-quiescent) histories
    - Anti-vacuity (`:unknown` on empty or missing required evidence)."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.core :as core]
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
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1 :success? true}}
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
        (is (every? true? (map :valid? (:windows res))))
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
        (is (== 15.0 (get-in res [:errors 0 :previous])))
        (is (== 9.0 (get-in res [:errors 0 :current])))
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
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1 :success? true}}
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
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1 :success? true}}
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
                  {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1 :success? true}}]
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
                              {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1 :success? true}}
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
                   {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-2 :success? true}}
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

(defn- object-ops
  "The bucket and key often appear only on the invocation in recorded histories."
  [f bucket k result]
  [{:type :invoke :process 0 :f f :value {:bucket bucket :key k}}
   {:type :ok :process 0 :f f :value result}])

(defn- put-version [bucket version pool]
  (object-ops :put bucket "k" {:pool pool :version-id version}))

(def ^:private fault-start
  {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1 :success? true}})

(def ^:private strict-pool
  {:target-pool :pool-1 :require-multipool-evidence? true})

(deftest object-identity-includes-bucket-test
  (let [a (put-version "a" "v1" :pool-0)
        b (put-version "b" "v2" :pool-1)
        read-a (object-ops :get "a" "k" {:version-id "v1"})
        independent (concat a b read-a)
        stale (concat a (put-version "a" "v2" :pool-1)
                      (put-version "b" "v1" :pool-0) read-a)]
    (is (true? (:valid? (tc/evaluate-sliding-windows independent))))
    (is (= :unknown (:valid? (tc/evaluate-sliding-windows independent strict-pool))))
    (is (= {:type :multipool-stale-version-resurrection :bucket "a" :key "k"}
           (select-keys (first (:errors (tc/evaluate-sliding-windows stale strict-pool)))
                        [:type :bucket :key])))
    (is (= :unknown (:valid? (tc/evaluate-sliding-windows
                              (concat a (object-ops :get "b" "k" {:version-id "v1"}))))))))

(deftest multipool-evidence-must-exercise-the-target-test
  (let [v1 (put-version "a" "v1" :pool-0)
        v2 (put-version "a" "v2" :pool-1)
        writes (concat v1 v2)
        read-v2 (object-ops :get "a" "k" {:version-id "v2" :status 200})
        fail (fn [k status]
               (-> (object-ops :get "a" k {:status status})
                   (assoc-in [1 :type] :fail)))
        strict (fn [& chunks]
                 (tc/evaluate-sliding-windows (apply concat chunks) strict-pool))
        valid (fn [& chunks] (:valid? (apply strict chunks)))]
    (testing "a write anywhere and a failed read of k2 do not establish coverage"
      (is (= :unknown (valid v1 (fail "k2" 500))))
      (is (= :unknown (:valid? (tc/check-multipool-degraded-reads (concat v1 (fail "k2" 500)))))))
    (testing "fault proof must be specific, effective, and continuous throughout the read"
      (doseq [fault [(assoc fault-start :type :invoke)
                     (assoc fault-start :type :fail)
                     (assoc fault-start :error :failed)
                     (assoc-in fault-start [:value :skipped?] true)
                     (assoc-in fault-start [:value :success?] false)
                     (assoc fault-start :failed? true)
                     (assoc fault-start :f :kill :value nil)
                     (assoc-in fault-start [:value :pool] :pool-0)]]
        (is (= :unknown (valid writes [fault] read-v2)) (pr-str fault)))
      (is (= :unknown (valid writes read-v2)))
      (is (= :unknown (valid writes [(first read-v2) fault-start (last read-v2)])))
      (is (= :unknown (valid writes [fault-start (first read-v2)
                                    (assoc fault-start :f :pool-fault-end)
                                    fault-start (last read-v2)])))
      (is (= :unknown (valid writes [fault-start (last read-v2)]))))
    (testing "the acknowledged replacement, fault, and GET refer to the same object and target"
      (is (= :unknown (valid v1 [fault-start] (fail "k" 503))))
      (is (= :unknown (valid v1 (put-version "a" "v2" :pool-2) [fault-start] read-v2)))
      (is (= :unknown (valid writes [fault-start] (fail "k2" 503))))
      (is (= :unknown (valid writes [fault-start] (object-ops :get "b" "k" {:status 503}))))
      (is (= :unknown (valid v1 [fault-start (first read-v2)] v2 [(last read-v2)])))
      (is (= :unknown (valid writes [fault-start] (assoc-in read-v2 [0 :value :requested-version-id] "v2")))))
    (testing "timeouts, HTTP 500s and unidentifiable observations cannot prove safe reads"
      (doseq [bad [(fail "k" 500)
                   (assoc-in (fail "k" 500) [1 :value :code] "SlowDown")
                   (assoc-in (fail "k" nil) [1 :error] :timeout)
                   (object-ops :get "a" "k" {:status 200})
                   (object-ops :get "a" "k" {:sha256 "no-comparable-version"})
                   (assoc-in (object-ops :get "a" "k" {:status 200}) [0 :value :sha256] "input")]]
        (is (= :unknown (valid writes [fault-start] bad)) (pr-str bad))))
    (testing "accept an observed V2 or explicit fail-closed reply and still reject any V1"
      (is (true? (valid writes [fault-start] read-v2)))
      (is (true? (valid writes [fault-start] (fail "k" 503))))
      (is (true? (valid v1 (object-ops :delete-marker "a" "k" {:pool :pool-1})
                        [fault-start] (fail "k" 404))))
      (is (false? (valid v1 (object-ops :delete-marker "a" "k" {:pool :pool-1})
                         [fault-start] (object-ops :get "a" "k" {:status 200 :found? true}))))
      (is (false? (valid writes [fault-start] (fail "k" 503)
                         (object-ops :get "a" "k" {:version-id "v1"})))))))

(defn- sample [process type usage]
  {:type type :process process :f :usage-sample :node "n1"
   :value (when usage {:observed_usage usage})})

(deftest counter-read-intervals-and-evidence-test
  (let [strict {:require-monotonic-evidence? true :window-ops 2 :slide-ops 2}
        check #(tc/evaluate-sliding-windows % strict)
        first-sample (sample 0 :ok {"a" 1})
        overlapping [(sample 0 :invoke nil)
                     (sample 1 :invoke nil)
                     (sample 1 :ok {"a" 3 "b" 1})
                     (sample 0 :ok {"a" 2})]]
    (testing "a single sample or only overlapping observations prove no monotonic comparison"
      (is (= :unknown (:valid? (check [first-sample]))))
      (is (= :unknown (:valid? (check [first-sample (assoc first-sample :node "n2")]))))
      (is (= :unknown (:valid? (check overlapping)))))
    (testing "a delayed response cannot cause a spurious decrease or erase the new high water mark"
      (is (true? (:valid? (check (cons first-sample overlapping)))))
      (let [r (check (conj overlapping (sample 1 :ok {"a" 2})))]
        (is (false? (:valid? r)))
        (is (= #{:observed-usage-regression :observed-usage-bucket-dropped}
               (set (map :type (:errors r)))))
        (is (false? (-> r :windows last :valid?))))
      (is (false? (:valid? (check (cons (sample 3 :ok {"a" 3}) overlapping))))))
    (testing "a one-byte decrease in a large bucket is not lost to floating-point rounding"
      (is (false? (:valid? (check [(sample 0 :ok 9007199254740993)
                                    (sample 0 :ok 9007199254740992)])))))))

(deftest append-only-scanner-poll-test
  (let [poll (fn [row]
               {:type :ok :process 0 :f :scanner-usage-poll
                :value {:node "n1" :bucket "a" :account-bucket row}})
        observed (poll {"observed_usage" {"objects" 12 "size" 100}})
        certified (poll {"usage_value_state" "certified" "objects" 13 "size" 110})
        check #(tc/evaluate-sliding-windows % {:require-monotonic-evidence? true
                                               :append-only-usage? true})]
    (is (= :unknown (:valid? (tc/evaluate-sliding-windows [observed certified]))))
    (is (true? (:valid? (check [observed certified]))))
    (is (= :observed-usage-regression (:reason (check [certified observed]))))
    (is (= :unknown (:valid? (check [observed (assoc-in certified [:value :bucket] "b")]))))))

(deftest scanner-surfaces-are-not-interchangeable-test
  (let [poll (fn [a d]
               {:type :ok :process 0 :f :scanner-usage-poll
                :value {:node "n1" :bucket "a"
                        :account-bucket {"observed_usage" {"size" a}}
                        :data-usage {:observed-buckets {"a" {"size" d}}}}})
        result (fn [ops]
                 (checker/check (tc/non-quiescent-temporal-checker)
                                {:scanner-append-only? true} (mk-history ops)
                                {:require-monotonic-evidence? true}))
        h [(poll 110M 100M) (poll 115M 105M)]
        bad (result (conj h (poll 120M 104M)))]
    (is (true? (:valid? (result h))))
    (is (false? (:valid? bad)))
    (is (= [:data-usage [:bucket "a" :bytes]] (get-in bad [:errors 0 :subscope])))
    (is (= -1M (get-in bad [:errors 0 :delta])))
    (is (= :unknown (:valid? (result [(poll nil 12) (poll 15 nil)]))))))

(deftest strict-evidence-window-and-concurrent-identity-test
  (let [v1 (put-version "a" "v1" :pool-0)
        v2 (put-version "a" "v2" :pool-1)
        get-v (fn [v] (object-ops :get "a" "k" {:version-id v}))
        check (fn [& chunks]
                (checker/check (tc/non-quiescent-temporal-checker) {}
                               (mk-history (apply concat chunks))
                               (assoc strict-pool :window-ops 2 :slide-ops 10)))
        r (check v1 v2 [fault-start] (get-v "v2"))]
    (is (true? (:valid? r)))
    (is (= 1 (get-in r [:multipool-degraded-reads :evidence-reads])))
    (is (= [:unknown :unknown :unknown true] (mapv :valid? (:windows r))))
    (is (= :unknown (:valid? (check v1 (assoc-in v2 [1 :value :status] 500)
                                    [fault-start] (get-v "v1")))))
    (is (= :unknown (:valid? (check v1 (put-version "a" "v1" :pool-1)
                                    [fault-start] (get-v "v1")))))
    (is (false? (:valid? (check v1 v2 [fault-start
                                       {:process 2 :type :invoke :f :put
                                        :value {:bucket "a" :key "k"}}]
                                (get-v "v1")))))
    (is (false? (:valid? (check v1 (assoc-in v2 [1 :value :sha256] "expected")
                                [fault-start]
                                (assoc-in (get-v "v2") [1 :value :sha256] "wrong")))))))

(deftest append-only-workload-enforces-temporal-checks
  (let [build (fn [append-only?]
                (with-redefs [checker/compose identity]
                  (core/rustfs-test {:workload :scanner-usage-convergence
                                     :scanner-append-only? append-only?
                                     :bucket "hot" :topology :4x4 :pools 1
                                     :nodes ["n1" "n2" "n3" "n4"]
                                     :faults #{} :rate 10 :time-limit 30})))
        test (build true)
        ack {:type :ok :f :scanner-put :process 1}
        poll (fn [node n]
               (let [obs {"objects" n "size" (* n 10)}]
                 [{:type :invoke :process 0 :f :scanner-usage-poll}
                  {:type :ok :process 0 :f :scanner-usage-poll
                   :value {:node node :bucket "hot"
                           :data-usage {:observed-buckets {"hot" obs}}
                           :account-bucket {"observed_usage" obs}}}]))
        live (fn [nodes] (mapcat #(concat (poll % 12) (poll % 13)) nodes))
        check (fn [ops]
                (checker/check (get-in test [:checker :temporal]) test (mk-history ops) {}))
        body (live (:nodes test))
        under-load #(check (concat [ack] % [ack]))]
    (is (some? (get-in test [:checker :workload])))
    (is (nil? (get-in (build false) [:checker :temporal])))
    (is (true? (:valid? (under-load body))))
    (testing "test and per-check options require the same live coordinator evidence as the CLI"
      (let [chk (tc/non-quiescent-temporal-checker)
            opts {:scanner-append-only? true :scanner-nodes (:nodes test) :bucket "hot"}
            full (mk-history (concat [ack] body [ack]))
            partial (mk-history (concat [ack] (live ["n1"]) [ack]))]
        (is (true? (:valid? (checker/check chk opts full {}))))
        (is (= :unknown (:valid? (checker/check chk opts partial {}))))
        (is (= :unknown (:valid? (checker/check chk {} partial opts))))))

    (is (= :unknown (:valid? (check (concat [ack ack] body)))) "recovery only")
    (let [partial (under-load (concat (live ["n1" "n2" "n3"]) (poll "n1" 14)))]
      (is (= :unknown (:valid? partial)))
      (is (= ["n4" "n4" "n4" "n4"] (mapv first (get-in partial [:monotonic :missing-live-scopes])))))
    (is (= :unknown (:valid? (under-load (map #(update % :value dissoc :account-bucket) body)))))
    (is (= :unknown (:valid? (under-load (filter #(= :ok (:type %)) body)))))
    (is (= :observed-usage-regression
           (:reason (under-load (concat (poll "n1" 12) (poll "n1" 7) (poll "n1" 13))))))))

(deftest strict-fault-requires-an-acknowledgement
  (let [writes (concat (put-version "a" "v1" :pool-0) (put-version "a" "v2" :pool-1))
        read-v2 (object-ops :get "a" "k" {:version-id "v2"})
        command {:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1}}
        result (assoc-in command [:value :success?] true)
        verdict (fn [& events]
                  (:valid? (tc/evaluate-sliding-windows (concat writes events read-v2) strict-pool)))]
    (is (= :unknown (verdict command)))
    (is (= :unknown (verdict command (assoc-in command [:value :success?] false))))
    (is (= :unknown (verdict command (assoc-in result [:value :injected?] false))))
    (is (= :unknown (verdict command (assoc result :injected? false))))
    (is (= :unknown (verdict command (assoc-in result [:value :status] 500))))
    (is (= :unknown (:valid? (tc/evaluate-sliding-windows
                              (concat writes [command] read-v2 [result]) strict-pool))))
    (is (true? (verdict command result)))
    (is (true? (verdict (assoc command :type :ok))))
    (is (true? (verdict (assoc-in command [:value :injected?] true))))))

(deftest conflicting-request-response-identity-cannot-prove-coverage
  (let [v1 (put-version "a" "v1" :pool-0)
        v2 (put-version "a" "v2" :pool-1)
        get-v2 (object-ops :get "a" "k" {:version-id "v2"})
        run (fn [write read]
              (:valid? (tc/evaluate-sliding-windows (concat v1 write [fault-start] read) strict-pool)))]
    (doseq [[field requested replied] [[:bucket "other" "a"] [:key "other" "k"]]]
      (let [conflict #(-> % (assoc-in [0 :value field] requested)
                            (assoc-in [1 :value field] replied))]
        (is (= :unknown (run v2 (conflict get-v2))))
        (is (= :unknown (run (conflict v2) get-v2)))))))

(defn- hot-poll [state measured observed]
  (let [row (when state {"usage_value_state" state "size" (* 10 measured)})
        estimate (when observed {"objects" observed "size" (* 10 observed) "completed_at" 1000})]
    {:type :ok :process 0 :f :scanner-usage-poll
     :value {:node "n1" :bucket "hot" :data-usage-status 200 :account-info-status 200
             :account-bucket (cond-> {"name" "hot"}
                               state (merge row {"objects" measured})
                               estimate (assoc "observed_usage" estimate))
             :data-usage (cond-> {}
                           state (assoc :buckets-usage {"hot" (assoc row "objects_count" measured)})
                           estimate (assoc :observed-buckets {"hot" estimate}))}}))

(deftest completed-estimates-survive-carried-baselines-and-promotion
  (let [run (fn [& polls]
              (tc/evaluate-sliding-windows polls {:scanner-append-only? true
                                                  :require-monotonic-evidence? true
                                                  :window-ops 1}))
        first-poll (hot-poll "carried" 5 18)]
    (is (false? (:valid? (run first-poll (hot-poll "carried" 5 12)))))
    (is (false? (:valid? (run first-poll (hot-poll "carried" 4 19)))))
    (is (false? (:valid? (run first-poll (hot-poll "certified" 16 nil)))))
    (is (true? (:valid? (run first-poll (hot-poll "certified" 21 nil)))))
    (is (true? (:valid? (run (hot-poll nil nil 17) first-poll (hot-poll "carried" 5 19)))))
    (is (true? (:valid? (run first-poll (hot-poll "certified" 6 20)))))
    (is (false? (:valid? (run first-poll (hot-poll "certified" 6 20) (hot-poll "certified" 19 nil)))))))

(deftest successful-scanner-surfaces-survive-failed-poll
  (let [run (fn [op]
              (tc/evaluate-sliding-windows [(hot-poll nil nil 18) op (hot-poll nil nil 20)]
                                           {:scanner-append-only? true :require-monotonic-evidence? true}))
        partial (-> (hot-poll nil nil 1)
                    (assoc :type :fail :error [:usage-triad-unavailable {:server-info-status 503}])
                    (assoc-in [:value :server-info-status] 503))
        surfaces #(set (map (comp first :subscope) (:errors (run %))))]
    (is (= #{:account-info :data-usage} (surfaces partial)))
    (is (= #{:account-info} (surfaces (assoc-in partial [:value :data-usage-status] 503))))
    (is (= #{:data-usage} (surfaces (assoc-in partial [:value :account-info-status] 0))))
    (is (true? (:valid? (run (update partial :value dissoc :account-info-status :data-usage-status)))))))
