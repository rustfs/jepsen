(ns rustfs.jepsen.scanner-hdd-convergence-test
  "Unit tests for RustFS Issue #10746 (Scanner fails to complete on Docker
  running on traditional HDD):
    1. Orphan erasure payload / missing-`xl.meta` fault injection & cleanup helpers.
    2. Positive convergence: healthy objects certified, monotonic scanner cycle
       advancement, zero stuck `bucket_failure_debt`, zero `.usage-cache.bin.bkp`
       timeout loops, and foreground S3 `put`/`get` SLA satisfaction under
       `:slow-disk` / orphan residue.
    3. Negative detection: flags stuck `bucket_failure_debt`, non-advancing or
       regressive scanner certification, `.bkp` timeout loops, uncertified/mismatched
       usage, and foreground S3 `put`/`get` SLA or error-rate breaches."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-checkers :as sc]
            [rustfs.jepsen.scanner-workloads :as sw]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history
  [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(defn- mk-fg-ops
  "Generate paired `:invoke`/`:ok` (or `:fail`) foreground `:put` and `:get` ops."
  [phase start-ns count-ok latency-ms & {:keys [fail-count op-kinds]
                                        :or {fail-count 0 op-kinds [:put :get]}}]
  (let [total (+ count-ok fail-count)
        lat-ns (long (* (double latency-ms) 1e6))]
    (vec
     (mapcat (fn [i]
               (let [t0 (+ start-ns (* i 10000000))
                     t1 (+ t0 lat-ns)
                     proc (mod i 2)
                     f (nth op-kinds (mod i (count op-kinds)))
                     ok? (< i count-ok)]
                 [{:process proc :type :invoke :f f :phase phase :time t0}
                  {:process proc :type (if ok? :ok :fail) :f f :phase phase
                   :time t1 :latency-ns lat-ns
                   :value (if (= f :get)
                            {:found? true :sha256 "seed" :expected-sha256 "seed"}
                            {:sha256 "new"})}]))
             (range total)))))

;; ---------------------------------------------------------------------------
;; 1. Orphan Erasure Payload / Missing xl.meta Fault Helper Tests
;; ---------------------------------------------------------------------------

(deftest orphan-erasure-payload-fault-helper-test
  (let [test {:nodes ["n1"] :topology :3x2}]
    (testing "creates an orphan part.1 without xl.meta when no existing victim directory exists"
      (let [scripts (atom [])]
        (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                      c/exec (fn [_ _ script]
                               (swap! scripts conj script)
                               "0|1|/var/lib/rustfs/data1/bkt/orphan-residue/unhealable-0/00000000-0000-0000-0000-000000000001/part.1")]
          (let [res (rnem/inject-orphan-erasure-payload-on-node! test "n1" 1 "bkt")]
            (is (true? (:injected? res)))
            (is (false? (:xl-meta-removed? res)))
            (is (true? (:orphan-part-created? res)))
            (is (= "/var/lib/rustfs/data1/bkt/orphan-residue/unhealable-0" (:orphan-dir res)))
            (is (= "/var/lib/rustfs/data1/bkt/orphan-residue/unhealable-0/00000000-0000-0000-0000-000000000001/part.1"
                   (:part-path res)))
            (is (= 1 (count @scripts)))))))

    (testing "removes xl.meta from an existing object directory while leaving part.* shards"
      (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [_ _ _]
                             "1|0|/var/lib/rustfs/data1/bkt/victim/0/part.1")]
        (let [res (rnem/inject-orphan-erasure-payload-on-node!
                   test "n1" 1 "bkt" {:orphan-key "victim/0"})]
          (is (true? (:injected? res)))
          (is (true? (:xl-meta-removed? res)))
          (is (false? (:orphan-part-created? res)))
          (is (= "/var/lib/rustfs/data1/bkt/victim/0/part.1" (:part-path res))))))

    (testing "cleanup removes only the targeted orphan directory"
      (let [execs (atom [])]
        (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                      c/exec (fn [& args] (swap! execs conj (vec args)) "")]
          (let [res (rnem/cleanup-orphan-erasure-payload-on-node! test "n1" 1 "bkt")]
            (is (true? (:cleaned? res)))
            (is (= [[:rm :-rf "--" "/var/lib/rustfs/data1/bkt/orphan-residue/unhealable-0"]]
                   @execs))))))

    (testing "rejects unsafe orphan-key paths targeting system metadata or parent traversal"
      (doseq [bad ["../etc/passwd" "/abs/path" ".rustfs.sys/usage" "dir/format.json" "" "bad key!"]]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Invalid orphan-key"
                              (rnem/inject-orphan-erasure-payload-on-node!
                               test "n1" 1 "bkt" {:orphan-key bad})))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Invalid orphan-key"
                              (rnem/cleanup-orphan-erasure-payload-on-node!
                               test "n1" 1 "bkt" {:orphan-key bad})))))))

;; ---------------------------------------------------------------------------
;; 2. Scanner HDD Convergence & Foreground S3 SLA Checker Tests (#10746)
;; ---------------------------------------------------------------------------

(def cluster {:nodes ["n1" "n2" "n3"] :topology :3x2 :faults #{:slow-disk}})
(def replica {:usage-state :certified :observed-objects 4 :bkp-timeouts 0
              :status 200 :bucket-incarnation "inc"
              :snapshot {"snapshot_view" true "usage_snapshot_complete" true
                         "usage_snapshot_converged" true "usage_snapshot_partial" false}
              :certificate [1 4] :list-matches? true :payloads-match? true})
(defn members [enabled? pid]
  (zipmap (:nodes cluster)
          (repeat {:enabled? enabled? :process {:pid pid :start-ticks (str pid)}})))
(def boot {:process 0 :type :ok :f :scanner-hdd-start
           :value {:before (members false 3) :after (members true 4) :leader {:node "n1"}}})
(def start {:process :nemesis :type :info :f :slow-disk
            :value {:node "n1" :dir "data1" :mode "io-stress"}})
(def stop {:process :nemesis :type :info :f :restore-slow-disk :value [["n1" "data1"]]})
(defn- sample [n]
  {:process 0 :type :ok :f :scanner-hdd-sample :value {:epoch 1 :cycle n :node "n1"}})

(deftest scanner-hdd-convergence-checker-positive-test
  (let [chk (sc/scanner-hdd-convergence-checker {:sla-put-p99-ms 100.0
                                                 :sla-get-p99-ms 80.0
                                                 :sla-p99-ratio 2.0})
        base-ops (mk-fg-ops :baseline 0 10 20.0)
        fault-ops (mk-fg-ops :scanner-fault 1000000000 12 30.0)
        final {:process 0 :type :ok :f :scanner-hdd-verify
               :value {:usage-state :certified :orphan-residue-injected? true
                       :control? false :orphan-observations {"n1" 1 "n2" 0 "n3" 0}
                       :replicas (zipmap (:nodes cluster) (repeat replica))
                       :fence {:epoch 1 :cycle 2} :dirty-pending-buckets 0
                       :expected-objects 4 :observed-objects 4
                       :bucket-failure-debt 0 :bkp-timeout-loops 0
                       :last-usage-save-result "saved" :final-epoch 1 :final-cycle 4}}
        run (fn [ops] (checker/check chk cluster (mk-history ops) {}))
        window (concat base-ops [boot start (sample 1)] fault-ops [(sample 2) stop])
        result (fn [f] (run (concat window [f])))]
    (let [res (result final)]
      (is (true? (:valid? res)) (pr-str res))
      (is (= :scanner-fault (:fg-phase res)))
      (is (= [[1 1] [1 2] [1 4]] (:cycle-observations res))))
    (testing "scanner must actually restart after a disabled baseline on every member"
      (doseq [invalid [(assoc-in boot [:value :before "n1" :enabled?] true)
                       (assoc-in boot [:value :after "n2" :enabled?] false)
                       (assoc-in boot [:value :after "n3" :process] {:pid 3 :start-ticks "3"})
                       (update-in boot [:value :after] dissoc "n1")]]
        (is (= :unknown (:valid? (run (concat (replace {boot invalid} window) [final])))))))
    (testing "an unobserved orphan cannot pass as a regression or a control"
      (let [f (assoc-in final [:value :orphan-observations "n1"] 0)
            ctl (update f :value assoc :control? true :orphan-residue-injected? false)]
        (is (= :unknown (:valid? (result f))))
        (is (= :unknown (:valid? (result ctl))))
        (is (true? (:valid? (checker/check chk (assoc cluster :scanner-hdd-control? true)
                                          (mk-history (concat window [ctl])) {}))))))
    (testing "completion evidence is distinct from a missing debt metric"
      (let [r (result (update final :value dissoc :bucket-failure-debt))]
        (is (= :unknown (:valid? r)))
        (is (true? (:scanner-completion r)))
        (is (nil? (:failure-debt r)))))
    (testing "a requested OTLP sample must substantiate even a zero debt"
      (let [r (checker/check chk (assoc cluster :scanner-hdd-debt-log "metrics.jsonl")
                             (mk-history (concat window [final])) {})]
        (is (= :unknown (:valid? r)))
        (is (= [:bucket-failure-debt] (:missing-evidence r)))
        (is (nil? (:failure-debt r)))))
    (testing "a higher epoch may reset the local cycle"
      (is (true? (:valid? (result (update final :value assoc :final-epoch 2 :final-cycle 1))))))
    (testing "a phase label alone, a failed injection or an unmatched restore never count"
      (doseq [ops [(concat base-ops fault-ops [final])
                   (concat base-ops fault-ops [start (sample 1) (sample 2) stop final])
                   (concat (butlast window) [(assoc stop :value []) final])]]
        (is (= :unknown (:valid? (run ops))))))
    (testing "all nodes need fresh evidence even when the last endpoint passed"
      (doseq [op [(assoc-in final [:value :orphan-residue-injected?] false)
                  (update-in final [:value :replicas] dissoc "n2")
                  (assoc-in final [:value :replicas "n2" :certificate] [1 2])
                  (assoc-in final [:value :replicas "n2" :certificate] [1 6])
                  (assoc-in final [:value :replicas "n2" :certificate] [2 1])
                  (assoc-in final [:value :replicas "n2" :status] 503)
                  (assoc-in final [:value :replicas "n2" :snapshot "usage_snapshot_partial"] true)
                  (assoc-in final [:value :replicas "n2" :bucket-incarnation] "wrong")
                  (assoc-in final [:value :fence :cycle] 1)
                  (update final :value dissoc :dirty-pending-buckets)
                  (update-in final [:value :replicas "n1"] dissoc :bkp-timeouts)]]
        (is (= :unknown (:valid? (result op)))))
      (doseq [change [{:error "timeout"} {:bkp-timeouts 3} {:list-matches? false}
                      {:payloads-match? false} {:observed-objects 3}]]
        (is (false? (:valid? (result (update-in final [:value :replicas "n1"] merge change)))))))
    (testing "an :ok GET of a seeded key must prove presence and exact content"
      (doseq [change [{:found? false} {:sha256 "other"} {:expected-sha256 nil}]]
        (is (false? (:valid? (run (concat window
                                          [{:f :get :type :ok :process 1
                                            :value (merge {:found? true :sha256 "seed"
                                                           :expected-sha256 "seed"} change)} final])))))))))

(deftest scanner-hdd-convergence-checker-negative-and-anti-vacuity-test
  (let [chk (sc/scanner-hdd-convergence-checker {:sla-put-p99-ms 100.0
                                                 :sla-get-p99-ms 80.0
                                                 :sla-p99-ratio 1.5
                                                 :max-fg-error-rate 0.0})
        base-ops (mk-fg-ops :baseline 0 10 20.0)
        good-fault-ops (mk-fg-ops :scanner-fault 1000000000 10 25.0)
        good-val {:usage-state :certified
                  :expected-objects 4
                  :observed-objects 4
                  :bucket-failure-debt 0
                  :bkp-timeout-loops 0
                  :bkp-timeout-loop? false
                  :last-usage-save-result "saved"
                  :cycle-observations [{:epoch 1 :cycle 2} {:epoch 1 :cycle 4}]}]
    (testing "a dirty bucket alone does not establish a stuck failure"
      (doseq [row [(assoc good-val :dirty-pending-buckets 1)
                   (-> good-val (dissoc :bucket-failure-debt) (assoc :dirty-pending-buckets 0))]]
        (let [hist (mk-history (concat good-fault-ops
                                       [{:process 0 :type :ok :f :scanner-hdd-verify :value row}]))
              res (checker/check chk {} hist {})]
          (is (= :unknown (:valid? res)))
          (is (not-any? #(= :stuck-bucket-failure-debt (:type %)) (:errors res))))))

    (testing "flags stuck bucket_failure_debt"
      (let [hist (mk-history (concat good-fault-ops
                                     [{:process 0 :type :ok :f :scanner-hdd-verify
                                       :value (assoc good-val :bucket-failure-debt 3)}]))
            res (checker/check chk {} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :stuck-bucket-failure-debt (:type %)) (:errors res)))))

    (testing "flags non-advancing scanner certification and cycle regression"
      (let [stalled-hist (mk-history (concat good-fault-ops
                                             [{:process 0 :type :ok :f :scanner-hdd-verify
                                               :value (assoc good-val :cycle-observations [{:epoch 1 :cycle 2}
                                                                                           {:epoch 1 :cycle 2}])}]))
            regressed-hist (mk-history (concat good-fault-ops
                                               [{:process 0 :type :ok :f :scanner-hdd-verify
                                                 :value (assoc good-val :cycle-observations [{:epoch 1 :cycle 4}
                                                                                             {:epoch 1 :cycle 3}])}]))]
        (is (false? (:valid? (checker/check chk {} stalled-hist {}))))
        (is (some #(= :scanner-cycle-certification-stalled (:type %))
                  (:errors (checker/check chk {} stalled-hist {}))))
        (is (false? (:valid? (checker/check chk {} regressed-hist {}))))
        (is (some #(= :scanner-cycle-regressed (:type %))
                  (:errors (checker/check chk {} regressed-hist {}))))))

    (testing "flags .usage-cache.bin.bkp timeout loops"
      (doseq [bad [(assoc good-val :bkp-timeout-loops 4)
                   (assoc good-val :bkp-timeout-loop? true)
                   (assoc good-val :last-usage-save-result "bkp_timeout")]]
        (let [hist (mk-history (concat good-fault-ops
                                       [{:process 0 :type :ok :f :scanner-hdd-verify :value bad}]))
              res (checker/check chk {} hist {})]
          (is (false? (:valid? res)))
          (is (some #(= :usage-cache-bkp-timeout-loop (:type %)) (:errors res))))))

    (testing "flags uncertified usage and healthy object count mismatch"
      (doseq [[bad err-type] [[(assoc good-val :usage-state :partial) :usage-not-certified]
                              [(assoc good-val :observed-objects 2) :usage-count-mismatch]
                              [(assoc good-val :expected-objects 0 :observed-objects 0) :vacuous-healthy-objects]]]
        (let [hist (mk-history (concat good-fault-ops
                                       [{:process 0 :type :ok :f :scanner-hdd-verify :value bad}]))
              res (checker/check chk {} hist {})]
          (is (false? (:valid? res)))
          (is (some #(= err-type (:type %)) (:errors res))))))

    (testing "flags foreground S3 put/get latency SLA breaches, ratio breach, and error-rate breach"
      (let [slow-puts (mk-fg-ops :scanner-fault 1000000000 8 150.0 :op-kinds [:put])
            fast-gets (mk-fg-ops :scanner-fault 2000000000 8 20.0 :op-kinds [:get])
            slow-gets (mk-fg-ops :scanner-fault 2000000000 8 120.0 :op-kinds [:get])
            fast-puts (mk-fg-ops :scanner-fault 1000000000 8 20.0 :op-kinds [:put])
            err-puts (mk-fg-ops :scanner-fault 1000000000 4 20.0 :fail-count 4 :op-kinds [:put])
            res-put (checker/check chk {} (mk-history (concat base-ops slow-puts fast-gets
                                                              [{:process 0 :type :ok :f :scanner-hdd-verify :value good-val}])) {})
            res-get (checker/check chk {} (mk-history (concat base-ops fast-puts slow-gets
                                                              [{:process 0 :type :ok :f :scanner-hdd-verify :value good-val}])) {})
            res-err (checker/check chk {} (mk-history (concat err-puts fast-gets
                                                              [{:process 0 :type :ok :f :scanner-hdd-verify :value good-val}])) {})]
        (is (false? (:valid? res-put)))
        (is (some #(= :foreground-put-sla-breach (:type %)) (:errors res-put)))
        (is (some #(= :foreground-sla-p99-ratio-breach (:type %)) (:errors res-put)))
        (is (false? (:valid? res-get)))
        (is (some #(= :foreground-get-sla-breach (:type %)) (:errors res-get)))
        (is (false? (:valid? res-err)))
        (is (some #(= :foreground-s3-error-rate-breach (:type %)) (:errors res-err)))))

    (testing "returns :unknown on missing evidence or missing foreground operations"
      (is (= :unknown (:valid? (checker/check chk {} (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk {}
                                              (mk-history [{:process 0 :type :ok :f :scanner-hdd-verify :value good-val}])
                                              {}))))
      (is (= :unknown (:valid? (checker/check chk {}
                                              (mk-history (concat good-fault-ops
                                                                  [{:process 0 :type :ok :f :scanner-hdd-verify
                                                                    :value (assoc good-val :admin-unavailable? true)}]))
                                              {})))))))

;; ---------------------------------------------------------------------------
;; 3. Workload Wiring & Client Probe Tests
;; ---------------------------------------------------------------------------

(deftest scanner-hdd-convergence-workload-client-test
  (testing ":scanner-hdd-convergence is registered in cli-workloads without altering 9-item scanner-workloads"
    (is (not (contains? workloads/scanner-workloads :scanner-hdd-convergence)))
    (is (contains? core/cli-workloads :scanner-hdd-convergence)))

  (testing "workload client executes setup!, timed :put/:get, :scanner-hdd-sample, and :scanner-hdd-verify cleanly"
    (let [test-cfg (assoc cluster :s3-port 9000 :usage-wait-sec 0 :bucket "hdd-bkt"
                    :access-key "ak" :secret-key "sk"
                    :sla-put-p99-ms 250.0 :sla-get-p99-ms 250.0)
          w ((get core/cli-workloads :scanner-hdd-convergence) test-cfg)
          cycle-num (atom 1)]
      (with-redefs [c/on-nodes (fn [_ ns _] (if (= ns (:nodes cluster))
                                              {"n1" 1 "n2" 0 "n3" 0}
                                              {(first ns) "0"}))
                    s3/make-client (constantly :fake-s3)
                    s3/close-client! (constantly nil)
                    s3/ensure-bucket! (constantly :ok)
                    s3/put-object! (fn [_ _ k _ & _] {:sha256 (str "sha-" k) :version-id "v1"})
                    s3/get-object! (fn [_ _ k & _] {:sha256 (str "sha-" k) :body "ok"})
                    s3/list-objects! (fn [_ _ & _] (mapv #(hash-map :key (str "hdd/healthy-" %)) (range 4)))
                    rnem/inject-orphan-erasure-payload-on-node! (fn [_ node idx bkt]
                                                                  {:node node :drive-idx idx :bucket bkt :injected? true :part-path "part.1"})
                    admin/make-http-client (constantly :fake-http)
                    admin/close-http-client! (constantly nil)
                    admin/admin-request!
                    (fn [{:keys [path endpoint]}]
                      (if (= path (:scanner-status admin/paths))
                        (let [cyc (swap! cycle-num inc)]
                          {:status 200
                           :body (str "{\"enabled\":true,\"metrics\":{\"current_cycle\":" cyc
                                      ",\"leader_lock_held_by_this_process\":" (= "http://n1:9000" endpoint)
                                      ",\"usage_freshness\":{\"bucket_failure_debt\":0,\"dirty_pending_buckets\":0"
                                      ",\"bkp_timeout_loops\":0"
                                      ",\"last_usage_save_result\":\"saved\"}"
                                      ",\"usage_publication\":{\"scanner_epoch\":1,\"cycle\":" cyc "}}}")})
                        {:status 200
                         :body "{\"snapshot_view\":true,\"usage_snapshot_partial\":false,\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":true,\"buckets_usage\":{\"hdd-bkt\":{\"bucket_incarnation\":\"inc\",\"usage_value_state\":\"certified\",\"usage_certification\":{\"epoch\":1,\"cycle\":7},\"objects_count\":4}}}"}))]
        (let [cl (client/open! (:client w) test-cfg "n1")]
          (client/setup! cl test-cfg)
          (let [put-op (client/invoke! cl test-cfg {:type :invoke :process 0 :f :put :phase :scanner-fault
                                                    :value {:key "hdd/healthy-0" :body "data"}})
                get-op (client/invoke! cl test-cfg {:type :invoke :process 0 :f :get :phase :scanner-fault
                                                    :value {:key "hdd/healthy-0"}})
                first-sample (client/invoke! cl test-cfg {:type :invoke :process 0 :f :scanner-hdd-sample})
                samp-op (client/invoke! cl test-cfg {:type :invoke :process 0 :f :scanner-hdd-sample})
                ver-op (client/invoke! cl test-cfg {:type :invoke :process 0 :f :scanner-hdd-verify})
                chk-res (checker/check (:checker w) test-cfg
                                       (mk-history [boot start first-sample
                                                    {:process 0 :type :invoke :f :put :phase :scanner-fault}
                                                    (assoc put-op :process 0)
                                                    {:process 0 :type :invoke :f :get :phase :scanner-fault}
                                                    (assoc get-op :process 0)
                                                    samp-op stop
                                                    ver-op])
                                       {})]
            (is (= :ok (:type put-op)))
            (is (= :ok (:type get-op)))
            (is (true? (:orphan-residue-injected? (:value ver-op))))
            (is (= :certified (:usage-state (:value ver-op))))
            (is (= 0 (:bucket-failure-debt (:value ver-op))))
            (is (= 0 (:bkp-timeout-loops (:value ver-op))))
            (is (true? (:valid? chk-res)) (pr-str [chk-res ver-op]))
            (doseq [get-fn [(constantly {:sha256 "corrupted"})
                            (fn [& _] (throw (ex-info "missing" {})))]]
              (with-redefs [s3/get-object! get-fn]
                (is (= :fail (:type (client/invoke! cl test-cfg {:f :get :value {:key "hdd/healthy-0"}}))))))))))))


(deftest idle-scanner-keeps-published-position
  (let [publication {"scanner_epoch" 1M "cycle" 7M}
        idle {"current_cycle" 0M "current_cycle_active" false "usage_publication" publication}
        walking (assoc idle "current_cycle" 8M "current_cycle_active" true)]
    (is (= {:epoch 1 :cycle 7} (#'sw/hdd-position idle) (#'sw/hdd-position walking)))
    (is (nil? (#'sw/hdd-position (dissoc idle "usage_publication"))))
    (is (nil? (#'sw/hdd-position (update idle "usage_publication" dissoc "cycle"))))))
