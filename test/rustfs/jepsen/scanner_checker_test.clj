(ns rustfs.jepsen.scanner-checker-test
  "Positive and negative unit tests for all 7 issue-driven RustFS Scanner Jepsen
  checkers, proving each catches real `rustfs/rustfs` failure regressions."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as core-checker]
            [rustfs.jepsen.enterprise-checkers :as ec]
            [rustfs.jepsen.scanner-checkers :as sc]
            [rustfs.jepsen.scanner-workloads :as sw]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest scanner-admin-routes-and-registry-test
  (is (= 9 (count workloads/scanner-workloads)))
  (is (= "/rustfs/admin/v3/scanner/status" (:scanner-status admin/paths)))
  (is (= "/rustfs/admin/v3/accountinfo" (:account-info admin/paths)))
  (is (= "/rustfs/admin/v3/datausageinfo" (:data-usage admin/paths)))
  (is (= "/rustfs/admin/v3/decommission/status" (:pool-decommission admin/paths))))

(deftest scanner-checkpoint-failover-checker-test
  (let [chk (sc/scanner-checkpoint-failover-checker)
        base {:cycle-state :completed
              :checkpoint-resumed-after-failover? true
              :checkpoint-advanced-after-fault? true
              :unresolved-cycle-mismatch 0
              :follower-permanently-paused? false
              :resumed-after-max-dirs? true}]
    (testing "accepts converged SATB cycle with checkpoint failover & recovery"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-checkpoint-verify :value base}]) {})))))
    (testing "rejects Superseded loop (#7108/#8494), lost failover checkpoint (#8461), mismatch (#8141), paused follower (#8297)"
      (doseq [bad [(assoc base :cycle-state :superseded)
                   (assoc base :checkpoint-resumed-after-failover? false)
                   (assoc base :checkpoint-advanced-after-fault? false)
                   (assoc base :unresolved-cycle-mismatch 1)
                   (assoc base :follower-permanently-paused? true)
                   (assoc base :resumed-after-max-dirs? false)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-checkpoint-verify :value bad}]) {}))))))))

(deftest scanner-usage-convergence-checker-test
  (let [chk (sc/scanner-usage-convergence-checker)
        base {:usage-state :certified
              :expected-objects 20
              :observed-objects 20
              :bucket-failure-debt 0
              :readonly-tmp-restore-ok? true
              :legacy-floor-self-healed? true
              :ilm-decrement-reflected? true
              :certified-bucket-quota-503s 0}]
    (testing "accepts durable certified usage census"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-usage-verify :value base}]) {})))))
    (testing "rejects usage_not_durable (#9520), 0 baseline (#9471), ENOENT debt (#9543), readonly /tmp (#9672), ILM leak (#8106), quota 503 (#8924)"
      (doseq [bad [(assoc base :usage-state :usage-not-durable)
                   (assoc base :observed-objects 0)
                   (assoc base :bucket-failure-debt 3)
                   (assoc base :readonly-tmp-restore-ok? false)
                   (assoc base :legacy-floor-self-healed? false)
                   (assoc base :ilm-decrement-reflected? false)
                   (assoc base :certified-bucket-quota-503s 2)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-usage-verify :value bad}]) {}))))))))

(deftest scanner-mrf-discharge-checker-test
  (let [chk (sc/scanner-mrf-discharge-checker)
        base {:pending-mrf 0
              :recreate-failed-loops 0
              :scanner-heal-executed 8
              :read-repair-executed 8
              :stranded-backup-converged? true
              :valid-child-preserved? true}]
    (testing "accepts clean MRF discharge and unstarved heal lanes"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-mrf-verify :value base}]) {})))))
    (testing "rejects undischarged MRF (#9629/#9370), recreate_failed (#7997), starvation (#7951), stranded bkp (#8608), deleted child (#9154)"
      (doseq [bad [(assoc base :pending-mrf 4)
                   (assoc base :recreate-failed-loops 1)
                   (assoc base :scanner-heal-executed 0)
                   (assoc base :read-repair-executed 0)
                   (assoc base :stranded-backup-converged? false)
                   (assoc base :valid-child-preserved? false)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-mrf-verify :value bad}]) {}))))))))

(deftest scanner-deep-bitrot-checker-test
  (let [chk (sc/scanner-deep-bitrot-checker)
        base {:eexist-failures 0
              :xl-meta-bitrot-healed? true
              :tail-truncation-healed? true
              :stale-delete-marker-reconciled? true
              :drives-healed-accurate? true
              :stuck-in-permanent-deep-mode? false}]
    (testing "accepts full deep bitrot + tail truncation + stale delete marker heal"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-bitrot-verify :value base}]) {})))))
    (testing "rejects EEXIST (#5821), unhealed xl.meta (#5837), missed 1-byte truncation (#8005), stale DM (#8007), permanent Deep (#8015)"
      (doseq [bad [(assoc base :eexist-failures 1)
                   (assoc base :xl-meta-bitrot-healed? false)
                   (assoc base :tail-truncation-healed? false)
                   (assoc base :stale-delete-marker-reconciled? false)
                   (assoc base :drives-healed-accurate? false)
                   (assoc base :stuck-in-permanent-deep-mode? true)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-bitrot-verify :value bad}]) {}))))))))

(deftest scanner-delete-recovery-checker-test
  (let [chk (sc/scanner-delete-recovery-checker)
        base {:phantom-keys 0
              :resurrected-buckets 0
              :outdated-gen-reconciled? true
              :system-dir-deferred 0
              :infinite-retry-storm? false
              :enospc-delete-succeeded? true
              :sub-quorum-mp-cleaned? true}]
    (testing "accepts crash-consistent deletes, bounded recovery, and ENOSPC DeleteObject"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-delete-verify :value base}]) {})))))
    (testing "rejects phantoms (#8464), resurrected bucket (#9647), .rustfs defer (#9594), retry storm (#9517), ENOSPC 503 (#9461)"
      (doseq [bad [(assoc base :phantom-keys 1)
                   (assoc base :resurrected-buckets 1)
                   (assoc base :outdated-gen-reconciled? false)
                   (assoc base :system-dir-deferred 1)
                   (assoc base :infinite-retry-storm? true)
                   (assoc base :enospc-delete-succeeded? false)
                   (assoc base :sub-quorum-mp-cleaned? false)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-delete-verify :value bad}]) {}))))))))

(deftest scanner-ilm-repl-coupling-checker-test
  (let [chk (sc/scanner-ilm-repl-coupling-checker)
        base {:deleted-rule-still-expiring? false
              :already-deleted-error-storm 0
              :backfill-completed? true
              :site-repl-size-inflated? false
              :head405-heal-retries 0
              :premature-restore-expiry? false
              :tierless-bucket-walks 0
              :tier-corrupt-orphan-skipped? true
              :in-flight 0
              :repl-delete-converged? true}]
    (testing "accepts clean scanner ILM/replication/tier coupling with 0 in-flight and 100% delete convergence"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-ilm-repl-verify :value base}]) {})))))
    (testing "returns :unknown when :in-flight or :repl-delete-converged? evidence is absent"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-ilm-repl-verify :value (dissoc base :in-flight)}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-ilm-repl-verify :value (dissoc base :repl-delete-converged?)}]) {})))))
    (testing "rejects deleted ILM resurrection (#8620), backfill abandon (#8768), HEAD 405 loop (#7959), restore race (#8834), tierless walk (#8758), leaked in-flight & unconverged deletes (#9892)"
      (doseq [bad [(assoc base :deleted-rule-still-expiring? true)
                   (assoc base :already-deleted-error-storm 31000)
                   (assoc base :backfill-completed? false)
                   (assoc base :site-repl-size-inflated? true)
                   (assoc base :head405-heal-retries 12)
                   (assoc base :premature-restore-expiry? true)
                   (assoc base :tierless-bucket-walks 5)
                   (assoc base :tier-corrupt-orphan-skipped? false)
                   (assoc base :in-flight 2)
                   (assoc base :repl-delete-converged? false)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-ilm-repl-verify :value bad}]) {})))))
      (is (= :replication-in-flight-leaked
             (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-ilm-repl-verify :value (assoc base :in-flight 3)}]) {})
                 :errors first :type)))
      (is (= :replication-delete-convergence-failed
             (-> (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-ilm-repl-verify :value (assoc base :repl-delete-converged? false)}]) {})
                 :errors first :type))))))

(deftest scanner-pool-fence-checker-test
  (let [chk (sc/scanner-pool-fence-checker)
        base {:peak-cache-entries 64
              :cache-cap 1024
              :concurrency-recovered? true
              :drive-recovered-without-restart? true
              :status-read-lock-timeouts 0
              :over-64-parts-probed? true
              :source-orphans-after-cleanup 0
              :list-file-corrupt-errors 0
              :odm-resurrected-tombstones 0}]
    (testing "accepts bounded scanner memory, concurrency recovery, and clean pool/migration fence"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-pool-fence-verify :value base}]) {})))))
    (testing "rejects O(N) cache growth (#8456), pinned concurrency (#8477), stuck faulty drive (#9469), lock timeout (#9196), FileCorrupt (#8564)"
      (doseq [bad [(assoc base :peak-cache-entries 50000)
                   (assoc base :concurrency-recovered? false)
                   (assoc base :drive-recovered-without-restart? false)
                   (assoc base :status-read-lock-timeouts 3)
                   (assoc base :over-64-parts-probed? false)
                   (assoc base :source-orphans-after-cleanup 2)
                   (assoc base :list-file-corrupt-errors 1)
                   (assoc base :odm-resurrected-tombstones 1)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-pool-fence-verify :value bad}]) {}))))))))

(deftest carbon-audit-anti-vacuous-and-concurrency-partial-order-test
  (testing "[J-01 / J-02] empty or unconfigured/HTTP-403 histories yield :unknown instead of vacuous true"
    (is (= :unknown (:valid? (checker/check (ec/worm-checker) nil (mk-history []) {}))))
    (is (= :unknown (:valid? (checker/check (ec/lifecycle-expiration-checker) nil (mk-history []) {}))))
    (is (= :unknown (:valid? (checker/check (ec/lifecycle-tag-checker) nil (mk-history []) {}))))
    (is (= :unknown (:valid? (checker/check (ec/s3-tables-checker) nil (mk-history []) {}))))
    (is (= :unknown (:valid? (checker/check (sc/scanner-usage-convergence-checker) nil
                                            (mk-history [{:process 0 :type :ok :f :scanner-usage-verify
                                                          :value {:admin-unavailable? true :admin-status 403}}])
                                            {})))))

  (testing "[J-04] list-consistency-checker & versioned-checker accept concurrent PUT + DELETE completing out of order"
    (let [list-chk (core-checker/list-consistency-checker)
          ;; Process 0 invokes PUT at idx 0 (completes at idx 3); Process 1 invokes DELETE at idx 1 (completes at idx 2).
          ;; DELETE legally serialized AFTER PUT on the server even though PUT's :ok arrived later!
          concurrent-del-wins
          (mk-history
           [{:process 0 :type :invoke :f :put :value {:key "k1" :body "v1"}}
            {:process 1 :type :invoke :f :delete :value {:key "k1"}}
            {:process 1 :type :ok :f :delete :value {:key "k1"}}
            {:process 0 :type :ok :f :put :value {:key "k1" :sha256 "h1"}}
            {:process 2 :type :invoke :f :final-list}
            {:process 2 :type :ok :f :final-list :value []}])
          ;; Strictly sequential: DELETE finishes at idx 1 BEFORE PUT starts at idx 2 -> k1 MUST be in final-list!
          sequential-put-lost
          (mk-history
           [{:process 1 :type :invoke :f :delete :value {:key "k1"}}
            {:process 1 :type :ok :f :delete :value {:key "k1"}}
            {:process 0 :type :invoke :f :put :value {:key "k1" :body "v1"}}
            {:process 0 :type :ok :f :put :value {:key "k1" :sha256 "h1"}}
            {:process 2 :type :invoke :f :final-list}
            {:process 2 :type :ok :f :final-list :value []}])]
      (is (true? (:valid? (checker/check list-chk nil concurrent-del-wins {}))))
      (is (false? (:valid? (checker/check list-chk nil sequential-put-lost {})))))

    (let [ver-chk (core-checker/versioned-checker)
          ;; Concurrent PUT v1 [0, 3] and PUT v2 [1, 2]: v2 serialized second on server!
          concurrent-v2-wins
          (mk-history
           [{:process 0 :type :invoke :f :put-version :value {:key "ver-0" :body "v1"}}
            {:process 1 :type :invoke :f :put-version :value {:key "ver-0" :body "v2"}}
            {:process 1 :type :ok :f :put-version :value {:key "ver-0" :version-id "vid-2" :sha256 "sha-2"}}
            {:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "vid-1" :sha256 "sha-1"}}
            {:process 2 :type :invoke :f :final-list-versions}
            {:process 2 :type :ok :f :final-list-versions
             :value {:versions [{:key "ver-0" :version-id "vid-1" :latest? false}
                                {:key "ver-0" :version-id "vid-2" :latest? true}]
                     :delete-markers []}}
            {:process 2 :type :invoke :f :final-get-current :value {:key "ver-0"}}
            {:process 2 :type :ok :f :final-get-current :value {:key "ver-0" :found? true :sha256 "sha-2" :version-id "vid-2"}}])]
      (is (true? (:valid? (checker/check ver-chk nil concurrent-v2-wins {})))))))

(defn- scanner-result [domain operation response initial-state]
  (let [{:keys [client checker]} ((sw/scanner-workloads domain) {:bucket "fixture"})
        client (assoc client :node "n1" :state (atom initial-state))]
    (with-redefs [admin/admin-request! (constantly response)]
      (let [op (client/invoke! client {:s3-port 9000} {:type :invoke :process 0 :f operation})]
        [(checker/check checker {} (mk-history [op]) {}) (:value op)]))))

(deftest responses-without-measurements-cannot-qualify-scanner-workloads
  (with-redefs [s3/list-objects! (constantly [])]
    (doseq [[domain op] [[:scanner-checkpoint-failover :scanner-checkpoint-verify]
                         [:scanner-usage-convergence :scanner-usage-verify]
                         [:scanner-mrf-discharge :scanner-mrf-verify]
                         [:scanner-deep-bitrot :scanner-bitrot-verify]
                         [:scanner-delete-recovery :scanner-delete-verify]
                         [:scanner-ilm-repl-coupling :scanner-ilm-repl-verify]
                         [:scanner-pool-fence :scanner-pool-fence-verify]]
            body ["{}" "{\"message\":\"healthy and completed\"}" "not JSON"]]
      (let [[result _] (scanner-result domain op {:status 200 :body body} {})]
        (is (= :unknown (:valid? result)) [domain body])
        (is (seq (:missing-evidence result)) [domain body])))))

(deftest checkpoint-requires-observed-progress-and-failover
  (let [body (str "{\"enabled\":true,\"metrics\":{\"current_cycle\":3,\"last_cycle_end_unix_secs\":12},"
                  "\"cycle_recovery\":{\"state\":\"healthy\"},\"data_movement_pause\":{\"paused\":false}}")
        [result sample] (scanner-result :scanner-checkpoint-failover :scanner-checkpoint-verify
                                        {:status 200 :body body} {:baseline {"n1" {:last-cycle-end 9}}})]
    (is (= :completed (:cycle-state sample)))
    (is (= :unknown (:valid? result)))
    (is (empty? (:errors result)))
    (is (some #{:checkpoint-resumed-after-failover?} (:missing-evidence result)))))

(deftest usage-requires-a-fresh-certified-count-for-the-fixture-bucket
  (with-redefs [s3/list-objects! (fn [& _] [{:key "one"} {:key "two"}])]
    (let [body (str "{\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":true,\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"certified\",\"objects_count\":1,"
                    "\"usage_certification\":{\"epoch\":2,\"cycle\":12}}}}")
          probe (fn [last-cycle]
                  (scanner-result :scanner-usage-convergence :scanner-usage-verify {:status 200 :body body}
                                  {:usage-fence {:epoch 2 :cycle last-cycle} :written {"one" {} "two" {}}}))]
      (is (= :unknown (:valid? (first (probe 13)))))
      (is (= :usage-count-mismatch (-> (probe 11) first :errors first :type))))))

(deftest unavailable-read-is-distinct-from-a-visible-deleted-key
  (doseq [[read-fn expected] [[(fn [& _] (throw (RuntimeException. "transport unavailable"))) :unknown]
                               [(constantly {:body "returned data"}) false]]]
    (with-redefs [s3/get-object! read-fn]
      (let [[result _] (scanner-result :scanner-delete-recovery :scanner-delete-verify
                                       {:status 200 :body "{}"} {:deleted #{"acknowledged-key"}})]
        (is (= expected (:valid? result)))))))

(deftest scanner-live-telemetry-extraction-test
  (testing "S1 extracts real failover, cycle mismatch, retryable recovery, and partial-dirs metrics"
    (let [body (str "{\"enabled\":true,\"metrics\":{\"current_cycle\":5,\"last_cycle_end_unix_secs\":20,"
                    "\"last_cycle_result\":\"completed\",\"partial_cycles_directories\":1},"
                    "\"cycle_recovery\":{\"state\":\"healthy\",\"retryable\":true,\"retry_count\":0},"
                    "\"data_movement_pause\":{\"paused\":false}}")
          [result sample] (scanner-result :scanner-checkpoint-failover :scanner-checkpoint-verify
                                          {:status 200 :body body}
                                          {:baseline {"n1" {:last-cycle-end 10}}
                                           :observed-leaders #{["n1" 1] ["n2" 2]}})]
      (is (true? (:valid? result)))
      (is (true? (:checkpoint-resumed-after-failover? sample)))
      (is (zero? (:unresolved-cycle-mismatch sample)))
      (is (false? (:follower-permanently-paused? sample)))
      (is (true? (:resumed-after-max-dirs? sample)))))

  (testing "S7 detects pinned scanner concurrency (=1) and offline disks from live telemetry"
    (let [body (str "{\"enabled\":true,\"metrics\":{\"current_cycle\":2,\"last_cycle_end_unix_secs\":10,"
                    "\"current_set_scan_concurrency_limit\":1},"
                    "\"backend\":{\"offlineDisks\":1},"
                    "\"data_movement_pause\":{\"paused\":false}}")]
      (with-redefs [s3/list-objects! (constantly [])]
        (let [[result _] (scanner-result :scanner-pool-fence :scanner-pool-fence-verify
                                         {:status 200 :body body} {:baseline {"n1" {:last-cycle-end 5}}})]
          (is (false? (:valid? result)))
          (is (some #(= :scanner-concurrency-pinned-at-one (:type %)) (:errors result)))
          (is (some #(= :online-drive-stuck-faulty-until-restart (:type %)) (:errors result)))))))

  (testing "S6 :scanner-repl-config-reload churns replication config and :scanner-ilm-repl-verify captures :in-flight and delete convergence"
    (let [{:keys [client]} ((sw/scanner-workloads :scanner-ilm-repl-coupling) {:bucket "fixture"})
          st (atom {:repl-configured? true
                    :repl-arn "arn:rustfs:replication::fixture-replica"
                    :repl-target-endpoint "http://n1:9000"
                    :repl-target-bucket "fixture-replica"
                    :repl-deleted-keys #{"ilm-repl/del-churn-0"}})
          c (assoc client :node "n1" :conn :mock-conn :http :mock-http :state st)
          reloads (atom [])]
      (with-redefs [s3/put-bucket-replication! (fn [_ b arn & {:keys [priority rule-id]}]
                                                 (swap! reloads conj {:bucket b :arn arn :priority priority :rule-id rule-id})
                                                 :ok)
                    s3/make-client (constantly :mock-tc)
                    s3/close-client! (constantly nil)
                    s3/list-versions! (fn [_ _ & _]
                                        {:versions []
                                         :delete-markers [{:key "ilm-repl/del-churn-0" :version-id "dm-1" :latest? true}]})
                    admin/admin-request! (fn [{:keys [path]}]
                                           (if (clojure.string/includes? path "replication/mrf")
                                             {:status 200 :body "{\"PendingCount\":0,\"QueuedCount\":0,\"TotalFailedCount\":0,\"InFlightCount\":0}"}
                                             {:status 200 :body "{}"}))]
        (let [rel-op (client/invoke! c {:s3-port 9000}
                                     {:type :invoke :f :scanner-repl-config-reload
                                      :value {:priority 2 :rule-id "s6-repl-reload-churn"}})
              ver-op (client/invoke! c {:s3-port 9000}
                                     {:type :invoke :f :scanner-ilm-repl-verify})]
          (is (= :ok (:type rel-op)))
          (is (= 1 (count @reloads)))
          (is (= 2 (:priority (first @reloads))))
          (is (= 0 (get-in ver-op [:value :in-flight])))
          (is (true? (get-in ver-op [:value :repl-delete-converged?])))
          (is (= 1 (get-in ver-op [:value :repl-config-reloads]))))))))

(deftest scanner-ilm-repl-per-key-lock-serialization-test
  (testing "ScannerJepsenClient serializes S3 put/delete + :repl-deleted-keys state updates per key"
    (let [{:keys [client]} ((sw/scanner-workloads :scanner-ilm-repl-coupling) {:bucket "fixture"})
          _ (swap! (:state client) assoc
                   :repl-configured? true
                   :repl-arn "arn:rustfs:replication::fixture-replica"
                   :repl-target-endpoint "http://n1:9000"
                   :repl-target-bucket "fixture-replica")
          c1 (assoc client :node "n1" :conn :c1 :http :h1)
          c2 (assoc client :node "n2" :conn :c2 :http :h2)
          s3-latest (atom {})
          s3-lock (Object.)
          target-key "ilm-repl/del-churn-0"]
      (with-redefs [s3/put-object! (fn [_ _ k body & _]
                                     (Thread/sleep 2)
                                     (locking s3-lock
                                       (swap! s3-latest assoc k :live))
                                     {:sha256 (s3/sha256-hex body) :version-id "v1"})
                    s3/delete-object! (fn [_ _ k & _]
                                        (Thread/sleep 2)
                                        (locking s3-lock
                                          (swap! s3-latest assoc k :deleted))
                                        {:version-id "dm-1" :delete-marker? true})
                    s3/make-client (constantly :mock-tc)
                    s3/close-client! (constantly nil)
                    s3/list-versions! (fn [_ _ & _]
                                        (let [st (get @s3-latest target-key)]
                                          (if (= :deleted st)
                                            {:versions []
                                             :delete-markers [{:key target-key :version-id "dm-1" :latest? true}]}
                                            {:versions [{:key target-key :version-id "v1" :latest? true}]
                                             :delete-markers []})))
                    admin/admin-request! (fn [{:keys [path]}]
                                           (if (clojure.string/includes? path "replication/mrf")
                                             {:status 200 :body "{\"PendingCount\":0,\"QueuedCount\":0,\"TotalFailedCount\":0,\"InFlightCount\":0}"}
                                             {:status 200 :body "{}"}))]
        (let [f1 (future
                   (dotimes [i 15]
                     (client/invoke! c1 {:s3-port 9000}
                                     {:type :invoke :f (if (even? i) :scanner-put :scanner-delete)
                                      :value {:key target-key}})))
              f2 (future
                   (dotimes [i 15]
                     (client/invoke! c2 {:s3-port 9000}
                                     {:type :invoke :f (if (odd? i) :scanner-put :scanner-delete)
                                      :value {:key target-key}})))]
          @f1
          @f2
          (let [s3-is-deleted? (= :deleted (get @s3-latest target-key))
                state-has-deleted? (contains? (:repl-deleted-keys @(:state client)) target-key)
                ver-op (client/invoke! c1 {:s3-port 9000} {:type :invoke :f :scanner-ilm-repl-verify})]
            (is (= s3-is-deleted? state-has-deleted?))
            (when s3-is-deleted?
              (is (true? (get-in ver-op [:value :repl-delete-converged?]))))))))))

(deftest scanner-usage-poll-triad-non-regression-test
  (let [chk (sc/scanner-usage-convergence-checker)
        verify-base {:usage-state :certified
                     :expected-objects 6
                     :observed-objects 6
                     :bucket-failure-debt 0
                     :readonly-tmp-restore-ok? true
                     :legacy-floor-self-healed? true
                     :ilm-decrement-reflected? true
                     :certified-bucket-quota-503s 0}
        verify-op {:process 0 :type :ok :f :scanner-usage-verify :value verify-base}]

    (testing ":scanner-usage-poll queries the User-Facing API Triad and tolerates absent optional fields"
      (let [{:keys [client]} ((sw/scanner-workloads :scanner-usage-convergence) {:bucket "fixture"})
            c (assoc client :node "n1" :state (atom {}))
            seen-paths (atom [])]
        (with-redefs [admin/admin-request!
                      (fn [{:keys [path]}]
                        (swap! seen-paths conj path)
                        (cond
                          (clojure.string/starts-with? path "/rustfs/admin/v3/datausageinfo")
                          {:status 200
                           :body (str "{\"snapshot_view\":true,\"buckets_count\":1,"
                                      "\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"certified\",\"objects_count\":4,\"bucket_incarnation\":\"inc-1\"}},"
                                      "\"observed_buckets\":{\"fixture\":{\"objects\":4,\"size\":40,\"completed_at\":1000}},"
                                      "\"unmeasured_buckets\":[]}")}

                          (clojure.string/starts-with? path "/rustfs/admin/v3/accountinfo")
                          {:status 200
                           :body (str "{\"usage_snapshot_converged\":true,\"buckets\":[{\"name\":\"fixture\",\"initial_scan\":false,"
                                      "\"usage_value_state\":\"certified\",\"objects\":4,\"size\":40,"
                                      "\"scan_progress\":{\"stage\":\"completed\",\"updated_at\":1000,\"objects\":4,\"size\":40,\"sources_observed\":1,\"sources_total\":1}}]}")}

                          (= path "/rustfs/admin/v3/info")
                          {:status 200 :body "{\"buckets\":{\"count\":1},\"objects\":{\"count\":4},\"usage\":{\"size\":40}}"}

                          :else {:status 200 :body "{}"}))]
          (let [op (client/invoke! c {:s3-port 9000} {:type :invoke :process 0 :f :scanner-usage-poll})]
            (is (= :ok (:type op)))
            (is (some #{"/rustfs/admin/v3/datausageinfo?view=snapshot"} @seen-paths))
            (is (some #{"/rustfs/admin/v3/accountinfo?view=snapshot"} @seen-paths))
            (is (some #{"/rustfs/admin/v3/info"} @seen-paths))
            (is (== 4 (get-in op [:value :bucket-usage "objects_count"])))
            (is (false? (get-in op [:value :account-bucket "initial_scan"])))
            (is (== 4 (get-in op [:value :server-info :objects "count"])))))

        ;; Backward-compatibility: older synthetic fixture without accountinfo/info fields
        (with-redefs [admin/admin-request!
                      (fn [{:keys [path]}]
                        (if (clojure.string/starts-with? path "/rustfs/admin/v3/datausageinfo")
                          {:status 200 :body "{\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"certified\",\"objects_count\":6}}}"}
                          {:status 404 :body ""}))]
          (let [op (client/invoke! c {:s3-port 9000} {:type :invoke :process 0 :f :scanner-usage-poll})
                res (checker/check chk {:bucket "fixture"} (mk-history [op verify-op]) {})]
            (is (= :ok (:type op)))
            (is (true? (:valid? res)))))))

    (testing "passes when non-quiescent observed_usage survives live scan_progress resets and promotes to certified"
      (let [ops [{:process 0 :type :ok :f :scanner-usage-poll
                  :value {:bucket "fixture"
                          :bucket-usage nil
                          :account-bucket {"name" "fixture" "initial_scan" true
                                           "scan_progress" {"stage" "scanning"}}
                          :account-buckets [{"name" "fixture" "initial_scan" true}]
                          :data-usage {:buckets-usage {} :unmeasured-buckets ["fixture"] :buckets-count 1}
                          :server-info {:objects {"error" "data usage snapshot unavailable"}
                                        :usage {"error" "data usage snapshot unavailable"}}}}
                 {:process 0 :type :ok :f :scanner-usage-poll
                  :value {:bucket "fixture"
                          :bucket-usage nil
                          :account-bucket {"name" "fixture" "initial_scan" true
                                           "observed_usage" {"objects" 10 "size" 100 "completed_at" 1000}
                                           "scan_progress" {"stage" "scanning" "objects" 2 "partial" true}}
                          :account-buckets [{"name" "fixture" "initial_scan" true
                                             "observed_usage" {"objects" 10 "size" 100 "completed_at" 1000}}]
                          :data-usage {:buckets-usage {}
                                       :observed-buckets {"fixture" {"objects" 10 "size" 100 "completed_at" 1000}}
                                       :unmeasured-buckets ["fixture"]
                                       :buckets-count 1}
                          :server-info {:objects {"error" "data usage snapshot unavailable"}
                                        :usage {"error" "data usage snapshot unavailable"}}}}
                 {:process 0 :type :ok :f :scanner-usage-poll
                  :value {:bucket "fixture"
                          :bucket-usage {"usage_value_state" "certified" "objects_count" 10 "bucket_incarnation" "inc-1"}
                          :account-bucket {"name" "fixture" "initial_scan" false "objects" 10 "usage_value_state" "certified"}
                          :account-buckets [{"name" "fixture" "initial_scan" false "objects" 10 "usage_value_state" "certified"}]
                          :data-usage {:buckets-usage {"fixture" {"usage_value_state" "certified" "objects_count" 10 "bucket_incarnation" "inc-1"}}
                                       :buckets-count 1}
                          :server-info {:objects {"count" 10} :usage {"size" 100}}}}
                 {:process 1 :type :ok :f :scanner-delete :value {:key "usage/p-0/k-1"}}
                 {:process 0 :type :ok :f :scanner-usage-poll
                  :value {:bucket "fixture"
                          :bucket-usage {"usage_value_state" "carried" "objects_count" 10 "bucket_incarnation" "inc-1"}
                          :account-bucket {"name" "fixture" "initial_scan" false "objects" 10 "usage_value_state" "carried"
                                           "scan_progress" {"stage" "scanning"}}
                          :account-buckets [{"name" "fixture" "initial_scan" false "objects" 10 "usage_value_state" "carried"}]
                          :data-usage {:buckets-usage {"fixture" {"usage_value_state" "carried" "objects_count" 10 "bucket_incarnation" "inc-1"}}
                                       :buckets-count 1}
                          :server-info {:objects {"count" 10} :usage {"size" 100}}}}
                 {:process 0 :type :ok :f :scanner-usage-poll
                  :value {:bucket "fixture"
                          :bucket-usage {"usage_value_state" "certified" "objects_count" 6 "bucket_incarnation" "inc-1"}
                          :account-bucket {"name" "fixture" "initial_scan" false "objects" 6 "usage_value_state" "certified"
                                           "scan_progress" {"stage" "completed" "objects" 6}}
                          :account-buckets [{"name" "fixture" "initial_scan" false "objects" 6 "usage_value_state" "certified"}]
                          :data-usage {:buckets-usage {"fixture" {"usage_value_state" "certified" "objects_count" 6 "bucket_incarnation" "inc-1"}}
                                       :buckets-count 1}
                          :server-info {:objects {"count" 6} :usage {"size" 60}}}}
                 verify-op]
            res (checker/check chk {:bucket "fixture"} (mk-history ops) {})]
        (is (true? (:valid? res)) (pr-str res))
        (is (empty? (:errors res)))))

    (testing "catches :initial-scan-regression-under-live-writes when certified regresses to initial_scan=true or observed_usage disappears"
      (let [completed-poll {:process 0 :type :ok :f :scanner-usage-poll
                            :value {:bucket "fixture"
                                    :bucket-usage {"usage_value_state" "certified" "objects_count" 8 "bucket_incarnation" "inc-1"}
                                    :account-bucket {"name" "fixture" "initial_scan" false "objects" 8 "usage_value_state" "certified"}}}
            observed-poll {:process 0 :type :ok :f :scanner-usage-poll
                           :value {:bucket "fixture"
                                   :bucket-usage nil
                                   :bucket-incarnation "inc-1"
                                   :account-bucket {"name" "fixture" "initial_scan" true
                                                    "observed_usage" {"objects" 8 "size" 80 "completed_at" 1000}}}}
            regress-initial-true {:process 0 :type :ok :f :scanner-usage-poll
                                  :value {:bucket "fixture"
                                          :bucket-usage nil
                                          :account-bucket {"name" "fixture" "initial_scan" true
                                                           "scan_progress" {"stage" "scanning"}}}}
            regress-lost-both {:process 0 :type :ok :f :scanner-usage-poll
                               :value {:bucket "fixture"
                                       :bucket-usage nil
                                       :account-bucket {"name" "fixture" "initial_scan" false
                                                        "scan_progress" {"stage" "scanning"}}}}
            new-incarnation {:process 0 :type :ok :f :scanner-usage-poll
                             :value {:bucket "fixture"
                                     :bucket-usage nil
                                     :bucket-incarnation "inc-2"
                                     :account-bucket {"name" "fixture" "initial_scan" true
                                                      "scan_progress" {"stage" "scanning"}}}}]
        (doseq [bad-poll [regress-initial-true regress-lost-both]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [completed-poll bad-poll verify-op]) {})]
            (is (false? (:valid? res)))
            (is (some #(= :initial-scan-regression-under-live-writes (:type %)) (:errors res)))))
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [observed-poll regress-lost-both verify-op]) {})]
          (is (false? (:valid? res)))
          (is (some #(= :initial-scan-regression-under-live-writes (:type %)) (:errors res))))
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [completed-poll new-incarnation verify-op]) {})]
          (is (true? (:valid? res)) "new bucket incarnation must not trigger false regression"))))

    (testing "catches :server-info-usage-unavailable-after-complete-coverage only when all visible buckets are certified/carried"
      (let [observed-only-poll {:process 0 :type :ok :f :scanner-usage-poll
                                :value {:bucket "fixture"
                                        :bucket-usage {"usage_value_state" "carried" "objects_count" 5}
                                        :account-buckets [{"name" "fixture" "initial_scan" false "objects" 5}
                                                          {"name" "other" "initial_scan" true
                                                           "observed_usage" {"objects" 2 "size" 20 "completed_at" 1000}}]
                                        :data-usage {:buckets-usage {"fixture" {"usage_value_state" "carried" "objects_count" 5}}
                                                     :observed-buckets {"other" {"objects" 2 "size" 20 "completed_at" 1000}}
                                                     :unmeasured-buckets ["other"]
                                                     :buckets-count 2}
                                        :server-info {:objects {"error" "data usage snapshot unavailable"}
                                                      :usage {"error" "data usage snapshot unavailable"}}}}
            certified-obj-err {:process 0 :type :ok :f :scanner-usage-poll
                               :value {:bucket "fixture"
                                       :bucket-usage {"usage_value_state" "certified" "objects_count" 5}
                                       :account-buckets [{"name" "fixture" "initial_scan" false "objects" 5}
                                                         {"name" "other" "initial_scan" false "objects" 2}]
                                       :data-usage {:buckets-usage {"fixture" {"usage_value_state" "certified" "objects_count" 5}
                                                                    "other" {"usage_value_state" "certified" "objects_count" 2}}
                                                    :buckets-count 2}
                                       :server-info {:objects {"error" "data usage snapshot unavailable"}
                                                     :usage {"size" 70}}}}
            certified-usage-err (assoc-in certified-obj-err [:value :server-info]
                                          {:objects {"count" 7}
                                           :usage {"error" "data usage snapshot unavailable"}})]
        (is (true? (:valid? (checker/check chk {:bucket "fixture"} (mk-history [observed-only-poll verify-op]) {})))
            "uncertified observed buckets keep /info fail-closed under #10828")
        (doseq [bad-poll [certified-obj-err certified-usage-err]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [bad-poll verify-op]) {})]
            (is (false? (:valid? res)))
            (is (some #(= :server-info-usage-unavailable-after-complete-coverage (:type %)) (:errors res)))))))))
