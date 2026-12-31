(ns rustfs.jepsen.scanner-checker-test
  "Positive and negative unit tests for all 7 issue-driven RustFS Scanner Jepsen
  checkers, proving each catches real `rustfs/rustfs` failure regressions."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as tools-cli]
            [jepsen.checker :as checker]
            [jepsen.checker.timeline :as timeline]
            [jepsen.cli :as jcli]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as core-checker]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.enterprise-checkers :as ec]
            [rustfs.jepsen.scanner-checkers :as sc]
            [rustfs.jepsen.scanner-workloads :as sw]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest scanner-admin-routes-and-registry-test
  (is (= 9 (count workloads/scanner-workloads)))
  (is (= "/rustfs/admin/v5/scanner?view=DETAIL" (:scanner-status admin/paths)))
  (is (= "/rustfs/admin/v5/account/usage?view=DETAIL" (:account-info admin/paths)))
  (is (= "/rustfs/admin/v5/dataUsage?view=DETAIL" (:data-usage admin/paths)))
  (is (= "/rustfs/admin/v3/decommission/status" (:pool-decommission admin/historical-paths))))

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
    (testing "accepts durable certified usage census in explicit legacy mode"
      (is (true? (:valid? (checker/check chk {:legacy-usage-poll? true} (mk-history [{:process 0 :type :ok :f :scanner-usage-verify :value base}]) {})))))
    (testing "returns :unknown for verify-only no-poll history in default triad mode"
      (let [res (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-usage-verify :value base}]) {})]
        (is (= :unknown (:valid? res)))
        (is (some #{:triad-usage-polls} (:missing-evidence res)))))
    (testing "rejects usage_not_durable (#9520), 0 baseline (#9471), ENOENT debt (#9543), readonly /tmp (#9672), ILM leak (#8106), quota 503 (#8924)"
      (doseq [bad [(assoc base :usage-state :usage-not-durable)
                   (assoc base :observed-objects 0)
                   (assoc base :bucket-failure-debt 3)
                   (assoc base :readonly-tmp-restore-ok? false)
                   (assoc base :legacy-floor-self-healed? false)
                   (assoc base :ilm-decrement-reflected? false)
                   (assoc base :certified-bucket-quota-503s 2)]]
        (is (false? (:valid? (checker/check chk {:legacy-usage-poll? true} (mk-history [{:process 0 :type :ok :f :scanner-usage-verify :value bad}]) {}))))))))

(deftest scanner-mrf-discharge-checker-test
  (let [chk (sc/scanner-mrf-discharge-checker)
        base {:pending-mrf 0
              :recreate-failed-loops 0
              :scanner-heal-executed 8
              :read-repair-executed 8
              :stranded-backup-converged? true
              :valid-child-preserved? true}]
    (testing "accepts clean MRF discharge and unstarved heal lanes"
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-mrf-verify :value base}]) {}))))
      (is (true? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-mrf-verify
                                                               :value (assoc base :checkpoint-readable? true :durable-admission-failures 0)}]) {})))))
    (testing "rejects undischarged MRF (#9629/#9370), unreadable startup checkpoint (#10949), recreate_failed (#7997), starvation (#7951), stranded bkp (#8608), deleted child (#9154)"
      (doseq [bad [(assoc base :pending-mrf 4)
                   (assoc base :checkpoint-readable? false)
                   (assoc base :durable-admission-failures 1)
                   (assoc base :recreate-failed-loops 1)
                   (assoc base :scanner-heal-executed 0)
                   (assoc base :read-repair-executed 0)
                   (assoc base :stranded-backup-converged? false)
                   (assoc base :valid-child-preserved? false)]]
        (is (false? (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :scanner-mrf-verify :value bad}]) {}))))))
    (testing "extracts node-level MRF checkpointReadable and durableAdmissionFailures (#10949)"
      (is (false? (admin/extract-mrf-checkpoint-readable
                   {"nodes" [{"reply" {"summary" {"checkpointReadable" true "queued" 0}}}
                             {"reply" {"summary" {"checkpointReadable" false "queued" 0}}}]})))
      (is (false? (admin/extract-mrf-checkpoint-readable
                   {"nodes" [{"reply" {"error" "CheckpointUnreadable: the MRF checkpoint is unreadable"}}]})))
      (is (true? (admin/extract-mrf-checkpoint-readable
                  {"nodes" [{"reply" {"summary" {"checkpointReadable" true "queued" 0}}}]})))
      (is (= 3 (admin/extract-mrf-durable-admission-failures
                {"nodes" [{"reply" {"summary" {"durableAdmissionFailures" 1}}}
                          {"reply" {"summary" {"durable_admission_failures" 2}}}]}))))))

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
                                           (if (clojure.string/includes? path "replicationFailures")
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
                                           (if (clojure.string/includes? path "replicationFailures")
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
                     :expected-bytes 60
                     :observed-objects 6
                     :observed-bytes 60
                     :certified-at-ms 1798252385000
                     :bucket-incarnation "inc-1"
                     :data-usage-total-objects 6
                     :data-usage-total-bytes 60
                     :account-info-status 200
                     :account-bucket {"name" "fixture"
                                      "bucket_incarnation" "inc-1"
                                      "initial_scan" false
                                      "usage_value_state" "certified"
                                      "objects" 6
                                      "size" 60
                                      "usage_updated_at" 1798252385000}
                     :account-objects 6
                     :account-bytes 60
                     :server-info-status 200
                     :server-info {:buckets {"count" 1 "error" nil}
                                   :objects {"count" 6 "error" nil}
                                   :usage {"size" 60 "error" nil}}
                     :server-info-objects 6
                     :server-info-bytes 60
                     :bucket-failure-debt 0
                     :readonly-tmp-restore-ok? true
                     :legacy-floor-self-healed? true
                     :ilm-decrement-reflected? true
                     :certified-bucket-quota-503s 0}
        verify-op {:process 0 :type :ok :f :scanner-usage-verify :value verify-base}
        du-cert (fn [bucket n sz cycle]
                  {"usage_value_state" "certified"
                   "objects_count" n
                   "size" sz
                   "bucket_incarnation" "inc-1"
                   "usage_certification" {"epoch" 1 "cycle" cycle}})
        du-carried (fn [bucket n sz cycle]
                     {"usage_value_state" "carried"
                      "objects_count" n
                      "size" sz
                      "bucket_incarnation" "inc-1"
                      "usage_certification" {"epoch" 1 "cycle" cycle}})
        acct-cert (fn [bucket n sz ts stage]
                    {"name" bucket
                     "initial_scan" false
                     "usage_value_state" "certified"
                     "objects" n
                     "size" sz
                     "bucket_incarnation" "inc-1"
                     "scan_progress" {"stage" stage "updated_at" ts}})
        acct-carried (fn [bucket n sz ts stage]
                       {"name" bucket
                        "initial_scan" false
                        "usage_value_state" "carried"
                        "objects" n
                        "size" sz
                        "bucket_incarnation" "inc-1"
                        "scan_progress" {"stage" stage "updated_at" ts}})
        obs-row (fn [n sz ts]
                  {"objects" n "size" sz "completed_at" ts})
        triad-poll (fn [du acct-buckets server-info]
                     {:process 0 :type :ok :f :scanner-usage-poll
                      :value {:bucket "fixture"
                              :data-usage-status 200
                              :account-info-status 200
                              :server-info-status 200
                              :bucket-usage (get-in du [:buckets-usage "fixture"])
                              :bucket-observed (get-in du [:observed-buckets "fixture"])
                              :account-bucket (some #(when (= "fixture" (get % "name")) %) acct-buckets)
                              :account-buckets acct-buckets
                              :data-usage du
                              :server-info server-info}})
        healthy-du-body (str "{\"snapshot_view\":true,\"buckets_count\":1,"
                             "\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":true,"
                             "\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"certified\",\"objects_count\":4,\"size\":40,\"bucket_incarnation\":\"inc-1\",\"usage_certification\":{\"epoch\":1,\"cycle\":2}}},"
                             "\"unmeasured_buckets\":[]}")
        healthy-acct-body (str "{\"usage_snapshot_converged\":true,\"buckets\":[{\"name\":\"fixture\",\"initial_scan\":false,"
                               "\"usage_value_state\":\"certified\",\"objects\":4,\"size\":40,"
                               "\"scan_progress\":{\"stage\":\"completed\",\"updated_at\":1000,\"objects\":4,\"size\":40,\"sources_observed\":1,\"sources_total\":1}}]}")
        healthy-info-body "{\"buckets\":{\"count\":1},\"objects\":{\"count\":4},\"usage\":{\"size\":40}}"]

    (testing ":scanner-usage-poll queries the User-Facing API Triad and requires valid 2xx responses unless legacy opt-in is set"
      (let [{:keys [client]} ((sw/scanner-workloads :scanner-usage-convergence) {:bucket "fixture"})
            c (assoc client :node "n1" :state (atom {}))
            seen-paths (atom [])]
        (with-redefs [admin/admin-request!
                      (fn [{:keys [path]}]
                        (swap! seen-paths conj path)
                        (cond
                          (clojure.string/starts-with? path "/rustfs/admin/v5/dataUsage?view=DETAIL")
                          {:status 200 :body healthy-du-body}

                          (clojure.string/starts-with? path "/rustfs/admin/v5/account/usage?view=DETAIL")
                          {:status 200 :body healthy-acct-body}

                          (= path "/rustfs/admin/v5/cluster?view=DETAIL")
                          {:status 200 :body healthy-info-body}

                          :else {:status 200 :body "{}"}))]
          (let [op (client/invoke! c {:s3-port 9000} {:type :invoke :process 0 :f :scanner-usage-poll})
                res (checker/check chk {:bucket "fixture"} (mk-history [op verify-op]) {})]
            (is (= :ok (:type op)))
            (is (true? (:valid? res)) (pr-str res))
            (is (some #{"/rustfs/admin/v5/dataUsage?view=DETAIL"} @seen-paths))
            (is (some #{"/rustfs/admin/v5/account/usage?view=DETAIL"} @seen-paths))
            (is (some #{"/rustfs/admin/v5/cluster?view=DETAIL"} @seen-paths))
            (is (== 4 (get-in op [:value :bucket-usage "objects_count"])))
            (is (false? (get-in op [:value :account-bucket "initial_scan"])))
            (is (== 4 (get-in op [:value :server-info :objects "count"])))))

        ;; Default mode MUST fail closed (:fail / :unknown) when any triad endpoint fails or returns invalid body
        (doseq [[label du-resp acct-resp info-resp]
                [["accountinfo 404" {:status 200 :body healthy-du-body} {:status 404 :body ""} {:status 200 :body healthy-info-body}]
                 ["accountinfo 503" {:status 200 :body healthy-du-body} {:status 503 :body ""} {:status 200 :body healthy-info-body}]
                 ["accountinfo invalid body" {:status 200 :body healthy-du-body} {:status 200 :body "{}"} {:status 200 :body healthy-info-body}]
                 ["info 404" {:status 200 :body healthy-du-body} {:status 200 :body healthy-acct-body} {:status 404 :body ""}]
                 ["info 503" {:status 200 :body healthy-du-body} {:status 200 :body healthy-acct-body} {:status 503 :body ""}]
                 ["info invalid body" {:status 200 :body healthy-du-body} {:status 200 :body healthy-acct-body} {:status 200 :body "{\"buckets\":{\"count\":1}}"}]
                 ["datausageinfo 503" {:status 503 :body ""} {:status 200 :body healthy-acct-body} {:status 200 :body healthy-info-body}]
                 ["all failed" {:status 503 :body ""} {:status 503 :body ""} {:status 503 :body ""}]]]
          (with-redefs [admin/admin-request!
                        (fn [{:keys [path]}]
                          (cond
                            (clojure.string/starts-with? path "/rustfs/admin/v5/dataUsage?view=DETAIL") du-resp
                            (clojure.string/starts-with? path "/rustfs/admin/v5/account/usage?view=DETAIL") acct-resp
                            (= path "/rustfs/admin/v5/cluster?view=DETAIL") info-resp
                            :else {:status 200 :body "{}"}))]
            (let [op (client/invoke! c {:s3-port 9000} {:type :invoke :process 0 :f :scanner-usage-poll})
                  res (checker/check chk {:bucket "fixture"} (mk-history [op verify-op]) {})]
              (is (= :fail (:type op)) label)
              (is (= :unknown (:valid? res)) label)
              (is (some #{:triad-usage-polls} (:missing-evidence res)) label))))

        ;; Checker also rejects synthetic :ok polls with non-2xx or missing endpoint statuses
        (doseq [bad-poll [{:process 0 :type :ok :f :scanner-usage-poll
                           :value {:bucket "fixture" :data-usage-status 200 :account-info-status 404 :server-info-status 200
                                   :data-usage {:buckets-usage {"fixture" (du-cert "fixture" 6 60 2)}}
                                   :account-buckets [(acct-cert "fixture" 6 60 1000 "completed")]
                                   :server-info {:objects {"count" 6} :usage {"size" 60}}}}
                          {:process 0 :type :ok :f :scanner-usage-poll
                           :value {:bucket "fixture" :data-usage-status 200 :account-info-status 200 :server-info-status 503
                                   :data-usage {:buckets-usage {"fixture" (du-cert "fixture" 6 60 2)}}
                                   :account-buckets [(acct-cert "fixture" 6 60 1000 "completed")]
                                   :server-info {:objects {"count" 6} :usage {"size" 60}}}}
                          {:process 0 :type :ok :f :scanner-usage-poll
                           :value {:bucket "fixture" :data-usage-status 503 :account-info-status 200 :server-info-status 200
                                   :data-usage {:buckets-usage {"fixture" (du-cert "fixture" 6 60 2)}}
                                   :account-buckets [(acct-cert "fixture" 6 60 1000 "completed")]
                                   :server-info {:objects {"count" 6} :usage {"size" 60}}}}]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [bad-poll verify-op]) {})]
            (is (= :unknown (:valid? res)) (pr-str bad-poll))
            (is (some #{:triad-usage-polls} (:missing-evidence res)))))

        ;; Explicit legacy opt-in preserves datausageinfo-only compatibility
        (with-redefs [admin/admin-request!
                      (fn [{:keys [path]}]
                        (if (clojure.string/starts-with? path "/rustfs/admin/v5/dataUsage?view=DETAIL")
                          {:status 200 :body healthy-du-body}
                          {:status 404 :body ""}))]
          (let [op (client/invoke! c {:s3-port 9000 :legacy-usage-poll? true} {:type :invoke :process 0 :f :scanner-usage-poll})
                res (checker/check chk {:bucket "fixture" :legacy-usage-poll? true} (mk-history [op verify-op]) {})]
            (is (= :ok (:type op)))
            (is (true? (:valid? res)))))))

    (testing "requires valid target-bucket triad evidence before AND after resets plus eventual error-free measured triad in default mode"
      (let [good-poll (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 6 60 2)} :buckets-count 1}
                                  [(acct-cert "fixture" 6 60 1000 "completed")]
                                  {:objects {"count" 6} :usage {"size" 60}})
            empty-poll (triad-poll {:buckets-usage {}} [] {:objects {} :usage {}})
            unmeasured-poll (triad-poll {:buckets-usage {} :unmeasured-buckets ["fixture"] :buckets-count 1}
                                        [{"name" "fixture" "initial_scan" true
                                          "scan_progress" {"stage" "scanning"}}]
                                        {:objects {"count" 0 "error" "data usage snapshot unavailable"}
                                         :usage {"size" 0 "error" "data usage snapshot unavailable"}})
            observed-poll (triad-poll {:buckets-usage {}
                                       :observed-buckets {"fixture" (obs-row 6 60 1000)}
                                       :unmeasured-buckets ["fixture"]
                                       :buckets-count 1}
                                      [{"name" "fixture" "initial_scan" true
                                        "observed_usage" (obs-row 6 60 1000)}]
                                      {:objects {"count" 0 "error" "data usage snapshot unavailable"}
                                       :usage {"size" 0 "error" "data usage snapshot unavailable"}})
            certified-empty-info (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 6 60 2)} :buckets-count 1}
                                             [(acct-cert "fixture" 6 60 1000 "completed")]
                                             {:objects {} :usage {}})
            restart {:process :nemesis :type :info :f :restart-all}
            failed-post {:process 0 :type :fail :f :scanner-usage-poll :error [:usage-triad-unavailable {:account-info-status 503}]}]
        (is (= :unknown (:valid? (checker/check chk {:bucket "fixture"} (mk-history [good-poll restart verify-op]) {}))))
        (is (= :unknown (:valid? (checker/check chk {:bucket "fixture"} (mk-history [good-poll restart failed-post verify-op]) {}))))
        (is (= :unknown (:valid? (checker/check chk {:bucket "fixture"} (mk-history [restart good-poll verify-op]) {}))))
        (let [empty-res (checker/check chk {:bucket "fixture"} (mk-history [empty-poll restart empty-poll verify-op]) {})]
          (is (= :unknown (:valid? empty-res)) (pr-str empty-res))
          (is (some #{:triad-usage-polls} (:missing-evidence empty-res)))
          (is (some #{:pre-reset-triad-usage-poll} (:missing-evidence empty-res)))
          (is (some #{:post-reset-triad-usage-poll} (:missing-evidence empty-res)))
          (is (some #{:measured-triad-usage-poll} (:missing-evidence empty-res))))
        (let [obs-only-res (checker/check chk {:bucket "fixture"} (mk-history [observed-poll restart observed-poll verify-op]) {})]
          (is (= :unknown (:valid? obs-only-res)) (pr-str obs-only-res))
          (is (empty? (:errors obs-only-res)))
          (is (some #{:measured-triad-usage-poll} (:missing-evidence obs-only-res))))
        (let [empty-info-res (checker/check chk {:bucket "fixture"} (mk-history [observed-poll restart certified-empty-info verify-op]) {})]
          (is (= :unknown (:valid? empty-info-res)) (pr-str empty-info-res))
          (is (empty? (:errors empty-info-res)))
          (is (some #{:measured-triad-usage-poll} (:missing-evidence empty-info-res))))
        (is (true? (:valid? (checker/check chk {:bucket "fixture"}
                                           (mk-history [unmeasured-poll observed-poll restart observed-poll good-poll verify-op]) {})))
            "target legitimately starting unmeasured then converging to error-free measured triad must pass")
        (is (true? (:valid? (checker/check chk {:bucket "fixture"} (mk-history [good-poll restart good-poll verify-op]) {}))))))

    (testing ":scanner-usage-poll rejects empty-but-2xx /info objects:{} usage:{} in default mode"
      (let [{:keys [client]} ((sw/scanner-workloads :scanner-usage-convergence) {:bucket "fixture"})
            c (assoc client :node "n1" :state (atom {}))]
        (with-redefs [admin/admin-request!
                      (fn [{:keys [path]}]
                        (cond
                          (clojure.string/starts-with? path "/rustfs/admin/v5/dataUsage?view=DETAIL")
                          {:status 200 :body "{\"buckets_usage\":{}}"}

                          (clojure.string/starts-with? path "/rustfs/admin/v5/account/usage?view=DETAIL")
                          {:status 200 :body "{\"buckets\":[]}"}

                          (= path "/rustfs/admin/v5/cluster?view=DETAIL")
                          {:status 200 :body "{\"objects\":{},\"usage\":{}}"}

                          :else {:status 200 :body "{}"}))]
          (let [op (client/invoke! c {:s3-port 9000} {:type :invoke :process 0 :f :scanner-usage-poll})
                res (checker/check chk {:bucket "fixture"} (mk-history [op verify-op]) {})]
            (is (= :fail (:type op)))
            (is (= :unknown (:valid? res)))
            (is (some #{:triad-usage-polls} (:missing-evidence res)))
            (is (some #{:measured-triad-usage-poll} (:missing-evidence res)))))))

    (testing "passes when non-quiescent observed_usage survives live scan_progress resets and promotes to certified"
      (let [ops [(triad-poll {:buckets-usage {} :unmeasured-buckets ["fixture"] :buckets-count 1}
                             [{"name" "fixture" "initial_scan" true
                               "scan_progress" {"stage" "scanning"}}]
                             {:objects {"error" "data usage snapshot unavailable"}
                              :usage {"error" "data usage snapshot unavailable"}})
                 (triad-poll {:buckets-usage {}
                              :observed-buckets {"fixture" (obs-row 10 100 1000)}
                              :unmeasured-buckets ["fixture"]
                              :buckets-count 1}
                             [{"name" "fixture" "initial_scan" true
                               "observed_usage" (obs-row 10 100 1000)
                               "scan_progress" {"stage" "scanning" "objects" 2 "partial" true}}]
                             {:objects {"error" "data usage snapshot unavailable"}
                              :usage {"error" "data usage snapshot unavailable"}})
                 (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 10 100 2)}
                              :buckets-count 1}
                             [(acct-cert "fixture" 10 100 1000 "completed")]
                             {:objects {"count" 10} :usage {"size" 100}})
                 {:process 1 :type :ok :f :scanner-delete :value {:key "usage/p-0/k-1"}}
                 (triad-poll {:buckets-usage {"fixture" (du-carried "fixture" 10 100 2)}
                              :buckets-count 1}
                             [(acct-carried "fixture" 10 100 1100 "scanning")]
                             {:objects {"count" 10} :usage {"size" 100}})
                 (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 6 60 3)}
                              :buckets-count 1}
                             [(acct-cert "fixture" 6 60 1200 "completed")]
                             {:objects {"count" 6} :usage {"size" 60}})
                 verify-op]
            res (checker/check chk {:bucket "fixture"} (mk-history ops) {})]
        (is (true? (:valid? res)) (pr-str res))
        (is (empty? (:errors res)))))

    (testing "preserves explicit false values (converged=false) and rejects missing initial_scan"
      (let [observed-ok (triad-poll {:buckets-usage {}
                                     :observed-buckets {"fixture" (obs-row 8 80 1000)}
                                     :unmeasured-buckets ["fixture"]
                                     :buckets-count 1}
                                    [{"name" "fixture" "initial_scan" true
                                      "observed_usage" (obs-row 8 80 1000)}]
                                    {:objects {"error" "data usage snapshot unavailable"}
                                     :usage {"error" "data usage snapshot unavailable"}})
            acct-obs-false-converged (triad-poll {:buckets-usage {}
                                                  :observed-buckets {"fixture" (obs-row 8 80 1000)}
                                                  :unmeasured-buckets ["fixture"]
                                                  :buckets-count 1}
                                                 [{"name" "fixture" "initial_scan" true
                                                   "observed_usage" (assoc (obs-row 8 80 1000) "converged" false)}]
                                                 {:objects {"error" "data usage snapshot unavailable"}
                                                  :usage {"error" "data usage snapshot unavailable"}})
            du-obs-false-converged (triad-poll {:buckets-usage {}
                                                :observed-buckets {"fixture" (assoc (obs-row 8 80 1000) "converged" false)}
                                                :unmeasured-buckets ["fixture"]
                                                :buckets-count 1}
                                               [{"name" "fixture" "initial_scan" true
                                                 "observed_usage" (obs-row 8 80 1000)}]
                                               {:objects {"error" "data usage snapshot unavailable"}
                                                :usage {"error" "data usage snapshot unavailable"}})
            certified-poll (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 8 80 2)}
                                        :buckets-count 1}
                                       [(acct-cert "fixture" 8 80 1000 "completed")]
                                       {:objects {"count" 8} :usage {"size" 80}})
            missing-initial-scan (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 8 80 2)}
                                              :buckets-count 1}
                                             [(dissoc (acct-cert "fixture" 8 80 1000 "completed") "initial_scan")]
                                             {:objects {"count" 8} :usage {"size" 80}})
            single-missing-initial-scan-err (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 8 80 2)}
                                                         :buckets-count 1}
                                                        [(dissoc (acct-cert "fixture" 8 80 1000 "completed") "initial_scan")]
                                                        {:objects {"error" "data usage snapshot unavailable"}
                                                         :usage {"error" "data usage snapshot unavailable"}})]
        (doseq [bad-poll [acct-obs-false-converged du-obs-false-converged]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [observed-ok bad-poll verify-op]) {})]
            (is (false? (:valid? res)) (pr-str bad-poll))
            (is (some #(= :initial-scan-regression-under-live-writes (:type %)) (:errors res)))))
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [certified-poll missing-initial-scan verify-op]) {})]
          (is (false? (:valid? res)))
          (is (some #(and (= :initial-scan-regression-under-live-writes (:type %))
                          (= :accountinfo (:surface %))
                          (= :missing (:initial-scan %)))
                    (:errors res))))
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [single-missing-initial-scan-err verify-op]) {})]
          (is (= :unknown (:valid? res))
              "missing initial_scan must not be treated as certified or complete triad evidence")
          (is (empty? (:errors res)))
          (is (some #{:measured-triad-usage-poll} (:missing-evidence res))))))

    (testing "tracks datausageinfo and accountinfo independently without cross-endpoint masking"
      (let [certified-poll (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 8 80 2)}
                                        :buckets-count 1}
                                       [(acct-cert "fixture" 8 80 1000 "completed")]
                                       {:objects {"count" 8} :usage {"size" 80}})
            observed-poll (triad-poll {:buckets-usage {}
                                       :observed-buckets {"fixture" (obs-row 8 80 1000)}
                                       :unmeasured-buckets ["fixture"]
                                       :buckets-count 1}
                                      [{"name" "fixture" "initial_scan" true
                                        "observed_usage" (obs-row 8 80 1000)}]
                                      {:objects {"error" "data usage snapshot unavailable"}
                                       :usage {"error" "data usage snapshot unavailable"}})
            restart {:process :nemesis :type :info :f :restart-all}
            ;; ONLY accountinfo regresses (datausageinfo remains certified)
            only-acct-regressed (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 8 80 2)}
                                             :buckets-count 1}
                                            [{"name" "fixture" "initial_scan" true
                                              "scan_progress" {"stage" "scanning"}}]
                                            {:objects {"count" 8} :usage {"size" 80}})
            ;; ONLY accountinfo loses observed_usage (datausageinfo retains observed_buckets)
            only-acct-lost-obs (triad-poll {:buckets-usage {}
                                            :observed-buckets {"fixture" (obs-row 8 80 1000)}
                                            :unmeasured-buckets ["fixture"]
                                            :buckets-count 1}
                                           [{"name" "fixture" "initial_scan" true
                                             "scan_progress" {"stage" "scanning"}}]
                                           {:objects {"error" "data usage snapshot unavailable"}
                                            :usage {"error" "data usage snapshot unavailable"}})
            ;; ONLY datausageinfo loses observed_buckets (accountinfo retains observed_usage)
            only-du-lost-obs (triad-poll {:buckets-usage {}
                                          :observed-buckets {}
                                          :unmeasured-buckets ["fixture"]
                                          :buckets-count 1}
                                         [{"name" "fixture" "initial_scan" true
                                           "observed_usage" (obs-row 8 80 1000)}]
                                         {:objects {"error" "data usage snapshot unavailable"}
                                          :usage {"error" "data usage snapshot unavailable"}})
            ;; Confirmed regression even when /info fails 503 (emitted as :fail poll)
            acct-regressed-info-503 (-> only-acct-regressed
                                        (assoc :type :fail :error [:usage-triad-unavailable {:server-info-status 503}])
                                        (assoc-in [:value :server-info-status] 503))
            ;; Partial certified row (missing size or usage_certification) is NOT certified
            du-missing-cert (triad-poll {:buckets-usage {"fixture" (dissoc (du-cert "fixture" 8 80 2) "usage_certification")}
                                         :buckets-count 1}
                                        [(acct-cert "fixture" 8 80 1000 "completed")]
                                        {:objects {"count" 8} :usage {"size" 80}})
            acct-missing-size (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 8 80 2)}
                                           :buckets-count 1}
                                          [(dissoc (acct-cert "fixture" 8 80 1000 "completed") "size")]
                                          {:objects {"count" 8} :usage {"size" 80}})
            certified-control-poll (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 8 80 2)}
                                                :buckets-count 1}
                                               [(acct-cert "fixture" 8 80 1000 "completed")]
                                               {:objects {"count" 8} :usage {"size" 80}})
            new-incarnation (triad-poll {:buckets-usage {}
                                         :unmeasured-buckets ["fixture"]
                                         :buckets-count 1}
                                        [{"name" "fixture" "initial_scan" true
                                          "bucket_incarnation" "inc-2"
                                          "scan_progress" {"stage" "scanning"}}]
                                        {:objects {"error" "data usage snapshot unavailable"}
                                         :usage {"error" "data usage snapshot unavailable"}})
            new-incarnation (assoc-in new-incarnation [:value :bucket-incarnation] "inc-2")]
        (is (true? (:valid? (checker/check chk {:bucket "fixture"} (mk-history [observed-poll restart observed-poll certified-control-poll verify-op]) {})))
            "valid observed-only control survives restart and reaches measured triad")
        (doseq [[label bad-poll surface] [["only accountinfo regressed" only-acct-regressed :accountinfo]
                                          ["accountinfo regressed with info 503" acct-regressed-info-503 :accountinfo]
                                          ["datausageinfo missing certificate" du-missing-cert :datausageinfo]
                                          ["accountinfo missing size" acct-missing-size :accountinfo]]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [certified-poll restart bad-poll verify-op]) {})]
            (is (false? (:valid? res)) label)
            (is (some #(and (= :initial-scan-regression-under-live-writes (:type %))
                            (= surface (:surface %)))
                      (:errors res))
                label)))
        (doseq [[label bad-poll surface] [["only accountinfo lost observation" only-acct-lost-obs :accountinfo]
                                          ["only datausageinfo lost observation" only-du-lost-obs :datausageinfo]]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [observed-poll restart bad-poll verify-op]) {})]
            (is (false? (:valid? res)) label)
            (is (some #(and (= :initial-scan-regression-under-live-writes (:type %))
                            (= surface (:surface %)))
                      (:errors res))
                label)))
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [certified-poll new-incarnation verify-op]) {})]
          (is (true? (:valid? res)) "new bucket incarnation must not trigger false regression"))))

    (testing "catches :server-info-usage-unavailable-after-complete-coverage only when BOTH endpoints independently certify all visible buckets"
      (let [observed-only-poll (triad-poll {:buckets-usage {"fixture" (du-carried "fixture" 5 50 2)}
                                            :observed-buckets {"other" (obs-row 2 20 1000)}
                                            :unmeasured-buckets ["other"]
                                            :buckets-count 2}
                                           [(acct-carried "fixture" 5 50 1000 "completed")
                                            {"name" "other" "initial_scan" true
                                             "observed_usage" (obs-row 2 20 1000)}]
                                           {:objects {"error" "data usage snapshot unavailable"}
                                            :usage {"error" "data usage snapshot unavailable"}})
            du-only-certified (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 5 50 2)
                                                           "other" (du-cert "other" 2 20 2)}
                                           :buckets-count 2}
                                          [(acct-cert "fixture" 5 50 1000 "completed")
                                           {"name" "other" "initial_scan" false "objects" 2}]
                                          {:objects {"error" "data usage snapshot unavailable"}
                                           :usage {"error" "data usage snapshot unavailable"}})
            certified-obj-err (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 5 50 2)
                                                           "other" (du-cert "other" 2 20 2)}
                                           :buckets-count 2}
                                          [(acct-cert "fixture" 5 50 1000 "completed")
                                           (acct-cert "other" 2 20 1000 "completed")]
                                          {:objects {"error" "data usage snapshot unavailable"}
                                           :usage {"size" 70}})
            final-both-certified (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 5 50 3)
                                                              "other" (du-cert "other" 2 20 3)}
                                              :buckets-count 2}
                                             [(acct-cert "fixture" 5 50 1100 "completed")
                                              (acct-cert "other" 2 20 1100 "completed")]
                                             {:objects {"count" 7} :usage {"size" 70}})
            certified-usage-err (assoc-in certified-obj-err [:value :server-info]
                                          {:objects {"count" 7}
                                           :usage {"error" "data usage snapshot unavailable"}})]
        (is (true? (:valid? (checker/check chk {:bucket "fixture"} (mk-history [observed-only-poll final-both-certified verify-op]) {})))
            "uncertified observed buckets keep /info fail-closed under #10828 before converging")
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [observed-only-poll verify-op]) {})]
          (is (= :unknown (:valid? res)))
          (is (empty? (:errors res)))
          (is (some #{:measured-triad-usage-poll} (:missing-evidence res))))
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [du-only-certified verify-op]) {})]
          (is (= :unknown (:valid? res))
              "accountinfo row missing state/size/timestamp must not union with datausageinfo to claim complete coverage")
          (is (empty? (:errors res)))
          (is (some #{:measured-triad-usage-poll} (:missing-evidence res))))
        (doseq [bad-poll [certified-obj-err certified-usage-err]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [bad-poll verify-op]) {})]
            (is (false? (:valid? res)))
            (is (some #(= :server-info-usage-unavailable-after-complete-coverage (:type %)) (:errors res))))))

      (testing "accepts real RustFS SystemTime observed_buckets, accountinfo usage_updated_at, and carried+pending-observation /info fail-closed"
        (let [real-systemtime-obs {"objects" 101 "size" 2778
                                   "completed_at" {"secs_since_epoch" 1798252383 "nanos_since_epoch" 601000000}}
              real-acct-carried-pending {"name" "fixture"
                                         "initial_scan" false
                                         "usage_value_state" "carried"
                                         "usage_updated_at" 1798252380000
                                         "objects" 80
                                         "size" 2200
                                         "observed_usage" {"objects" 101 "size" 2778 "completed_at" 1798252383601}}
              real-acct-certified {"name" "fixture"
                                   "initial_scan" false
                                   "usage_value_state" "certified"
                                   "usage_updated_at" 1798252385000
                                   "objects" 101
                                   "size" 2778}
              poll-observed-systemtime (triad-poll {:buckets-usage {}
                                                    :observed-buckets {"fixture" real-systemtime-obs}
                                                    :unmeasured-buckets ["fixture"]
                                                    :usage-snapshot-complete false
                                                    :usage-snapshot-converged false
                                                    :buckets-count 1}
                                                   [{"name" "fixture" "initial_scan" true
                                                     "observed_usage" {"objects" 101 "size" 2778 "completed_at" 1798252383601}}]
                                                   {:objects {"error" "data usage snapshot unavailable"}
                                                    :usage {"error" "data usage snapshot unavailable"}})
              poll-carried-with-pending-obs (assoc-in
                                             (triad-poll {:buckets-usage {"fixture" (du-carried "fixture" 80 2200 2)}
                                                          :observed-buckets {"fixture" real-systemtime-obs}
                                                          :usage-snapshot-complete false
                                                          :usage-snapshot-converged false
                                                          :buckets-count 1}
                                                         [real-acct-carried-pending]
                                                         {:objects {"error" "data usage snapshot unavailable"}
                                                          :usage {"error" "data usage snapshot unavailable"}})
                                             [:value :account-usage-snapshot-converged] false)
              poll-converged-real-cert (assoc-in
                                        (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 101 2778 3)}
                                                     :usage-snapshot-complete true
                                                     :usage-snapshot-converged true
                                                     :buckets-count 1}
                                                    [real-acct-certified]
                                                    {:objects {"count" 101} :usage {"size" 2778}})
                                        [:value :account-usage-snapshot-converged] true)
              poll-converged-real-cert-info-err (assoc-in poll-converged-real-cert [:value :server-info]
                                                          {:objects {"error" "data usage snapshot unavailable"}
                                                           :usage {"error" "data usage snapshot unavailable"}})
              poll-du-lost-systemtime-obs (triad-poll {:buckets-usage {}
                                                       :observed-buckets {}
                                                       :unmeasured-buckets ["fixture"]
                                                       :buckets-count 1}
                                                      [{"name" "fixture" "initial_scan" true
                                                        "observed_usage" {"objects" 101 "size" 2778 "completed_at" 1798252383601}}]
                                                      {:objects {"error" "data usage snapshot unavailable"}
                                                       :usage {"error" "data usage snapshot unavailable"}})]
          (is (true? (:valid? (checker/check chk {:bucket "fixture"}
                                             (mk-history [poll-observed-systemtime poll-carried-with-pending-obs poll-converged-real-cert verify-op]) {})))
              "real RustFS SystemTime observed_buckets + carried-with-pending-obs + converged usage_updated_at must pass")
          (is (false? (:valid? (checker/check chk {:bucket "fixture"}
                                              (mk-history [poll-observed-systemtime poll-du-lost-systemtime-obs verify-op]) {})))
              "losing a real SystemTime observed_buckets entry on datausageinfo must fail regression check")
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [poll-converged-real-cert-info-err verify-op]) {})]
            (is (false? (:valid? res))
                "converged certified row with usage_updated_at must fail when /info reports snapshot unavailable")
            (is (some #(= :server-info-usage-unavailable-after-complete-coverage (:type %)) (:errors res)))))))

    (testing "quiet three-surface :scanner-usage-verify enforces numeric convergence without requiring equality during active writes"
      (let [active-du-poll (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 10 100 2)}
                                        :buckets-count 1}
                                       [(acct-cert "fixture" 10 100 1000 "completed")]
                                       ;; Transient numeric lag during active writes is allowed in :scanner-usage-poll
                                       {:objects {"count" 8 "error" nil} :usage {"size" 80 "error" nil}})
            multi-bucket-verify (assoc verify-op :value
                                       (assoc verify-base
                                              :data-usage-total-objects 10
                                              :data-usage-total-bytes 100
                                              :server-info {:buckets {"count" 2 "error" nil}
                                                            :objects {"count" 10 "error" nil}
                                                            :usage {"size" 100 "error" nil}}
                                              :server-info-objects 10
                                              :server-info-bytes 100))
            bad-info-low (update multi-bucket-verify :value
                                 #(assoc % :server-info {:objects {"count" 9 "error" nil}
                                                         :usage {"size" 100 "error" nil}}
                                         :server-info-objects 9))
            bad-info-high (update multi-bucket-verify :value
                                  #(assoc % :server-info {:objects {"count" 11 "error" nil}
                                                          :usage {"size" 100 "error" nil}}
                                          :server-info-objects 11))
            bad-info-bytes (update multi-bucket-verify :value
                                   #(assoc % :server-info {:objects {"count" 10 "error" nil}
                                                           :usage {"size" 99 "error" nil}}
                                           :server-info-bytes 99))
            bad-info-below-list (update verify-op :value
                                        #(-> %
                                             (dissoc :data-usage-total-objects :data-usage-total-bytes)
                                             (assoc :server-info {:objects {"count" 5 "error" nil}
                                                                  :usage {"size" 60 "error" nil}}
                                                    :server-info-objects 5)))
            bad-acct-objs (update verify-op :value
                                  #(assoc % :account-objects 5
                                          :account-bucket (assoc (:account-bucket %) "objects" 5)))
            bad-acct-bytes (update verify-op :value
                                   #(assoc % :account-bytes 50
                                           :account-bucket (assoc (:account-bucket %) "size" 50)))
            bad-acct-uninit (update verify-op :value
                                    #(assoc % :account-bucket (assoc (:account-bucket %) "initial_scan" true)))
            bad-acct-raw-objs (update-in verify-op [:value :account-bucket] #(assoc % "objects" 5))
            bad-acct-raw-bytes (update-in verify-op [:value :account-bucket] #(assoc % "size" 50))
            bad-acct-wrong-bkt (update-in verify-op [:value :account-bucket] #(assoc % "name" "other"))
            bad-acct-stale-cert (update-in verify-op [:value :account-bucket] #(assoc % "usage_updated_at" 1798252380000))
            bad-acct-inc (update-in verify-op [:value :account-bucket] #(assoc % "bucket_incarnation" "inc-stale"))
            missing-expected-bytes (update verify-op :value #(dissoc % :expected-bytes))
            missing-observed-bytes (update verify-op :value #(dissoc % :observed-bytes))
            invalid-observed-bytes (update verify-op :value #(assoc % :observed-bytes "60"))
            missing-cert-at (update verify-op :value #(dissoc % :certified-at-ms))
            missing-du-inc (update verify-op :value #(dissoc % :bucket-incarnation))
            missing-acct-inc (update-in verify-op [:value :account-bucket] #(dissoc % "bucket_incarnation"))
            blank-acct-inc (update-in verify-op [:value :account-bucket] #(assoc % "bucket_incarnation" "  "))
            missing-quiet (update verify-op :value
                                  #(dissoc % :expected-bytes :observed-bytes :certified-at-ms :bucket-incarnation
                                           :data-usage-total-objects :data-usage-total-bytes
                                           :account-info-status :account-bucket :account-objects :account-bytes
                                           :server-info-status :server-info :server-info-objects :server-info-bytes))]
        (is (true? (:valid? (checker/check chk {:bucket "fixture"} (mk-history [active-du-poll multi-bucket-verify]) {})))
            "multi-bucket quiet totals (10/100) with target (6/60) and transient active-write lag must pass")
        (doseq [[label bad-verify] [["info objects lower than datausage total" bad-info-low]
                                    ["info objects higher than datausage total" bad-info-high]
                                    ["info bytes mismatch datausage total" bad-info-bytes]
                                    ["info objects below LIST without datausage totals" bad-info-below-list]]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [active-du-poll bad-verify]) {})]
            (is (false? (:valid? res)) label)
            (is (some #(= :quiet-verify-server-info-mismatch (:type %)) (:errors res)) label)))
        (doseq [[label bad-verify err-type] [["accountinfo wrong objects" bad-acct-objs :quiet-verify-account-info-mismatch]
                                             ["accountinfo wrong bytes" bad-acct-bytes :quiet-verify-account-info-mismatch]
                                             ["accountinfo raw objects altered while convenience retained" bad-acct-raw-objs :quiet-verify-account-info-mismatch]
                                             ["accountinfo raw size altered while convenience retained" bad-acct-raw-bytes :quiet-verify-account-info-mismatch]
                                             ["accountinfo wrong bucket name" bad-acct-wrong-bkt :quiet-verify-account-info-wrong-bucket]
                                             ["accountinfo stale usage_updated_at" bad-acct-stale-cert :quiet-verify-account-info-certificate-mismatch]
                                             ["accountinfo mismatched bucket_incarnation" bad-acct-inc :quiet-verify-account-info-incarnation-mismatch]
                                             ["accountinfo not certified" bad-acct-uninit :quiet-verify-account-info-not-certified]]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [active-du-poll bad-verify]) {})]
            (is (false? (:valid? res)) label)
            (is (some #(= err-type (:type %)) (:errors res)) label)))
        (doseq [[label bad-verify miss-key] [["missing expected-bytes" missing-expected-bytes :quiet-verify-expected-bytes]
                                             ["missing observed-bytes" missing-observed-bytes :quiet-verify-observed-bytes]
                                             ["invalid observed-bytes" invalid-observed-bytes :quiet-verify-observed-bytes]
                                             ["missing certified-at-ms" missing-cert-at :quiet-verify-certified-at-ms]
                                             ["one-sided deletion of datausageinfo bucket_incarnation" missing-du-inc :quiet-verify-data-usage-incarnation]
                                             ["one-sided deletion of accountinfo bucket_incarnation" missing-acct-inc :quiet-verify-account-info-incarnation]
                                             ["blank accountinfo bucket_incarnation" blank-acct-inc :quiet-verify-account-info-incarnation]]]
          (let [res (checker/check chk {:bucket "fixture"} (mk-history [active-du-poll bad-verify]) {})]
            (is (= :unknown (:valid? res)) label)
            (is (some #{miss-key} (:missing-evidence res)) label)))
        ;; Explicit legacy/wire-schema exception exempts ONLY AccountInfo incarnation absence,
        ;; while still requiring DataUsageInfo :bucket-incarnation and rejecting mismatched incarnations.
        (is (true? (:valid? (checker/check chk {:bucket "fixture" :allow-unincarnated-account-info? true}
                                           (mk-history [active-du-poll missing-acct-inc]) {}))))
        (is (= :unknown (:valid? (checker/check chk {:bucket "fixture" :allow-unincarnated-account-info? true}
                                                (mk-history [active-du-poll missing-du-inc]) {}))))
        (is (false? (:valid? (checker/check chk {:bucket "fixture" :allow-unincarnated-account-info? true}
                                            (mk-history [active-du-poll bad-acct-inc]) {}))))
        (let [res (checker/check chk {:bucket "fixture"} (mk-history [active-du-poll missing-quiet]) {})]
          (is (= :unknown (:valid? res)))
          (is (some #{:quiet-verify-expected-bytes} (:missing-evidence res)))
          (is (some #{:quiet-verify-observed-bytes} (:missing-evidence res)))
          (is (some #{:quiet-verify-certified-at-ms} (:missing-evidence res)))
          (is (some #{:quiet-verify-data-usage-incarnation} (:missing-evidence res)))
          (is (some #{:quiet-verify-account-info-incarnation} (:missing-evidence res)))
          (is (some #{:quiet-verify-data-usage-totals} (:missing-evidence res)))
          (is (some #{:quiet-verify-account-info} (:missing-evidence res)))
          (is (some #{:quiet-verify-server-info} (:missing-evidence res)))))

      ;; Direct client invocation test: :scanner-usage-verify collects all 3 quiet surfaces,
      ;; rejects absent LIST object :size, and re-polls datausageinfo across bounded-retry skew
      (let [{:keys [client]} ((sw/scanner-workloads :scanner-usage-convergence) {:bucket "fixture"})
            poll-op (triad-poll {:buckets-usage {"fixture" (du-cert "fixture" 2 20 3)}
                                 :usage-snapshot-complete true
                                 :usage-snapshot-converged true
                                 :buckets-count 1}
                                [(acct-cert "fixture" 2 20 1200 "completed")]
                                {:objects {"count" 2 "error" nil} :usage {"size" 20 "error" nil}})
            du-body (str "{\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":true,"
                         "\"objects_total_count\":5,\"objects_total_size\":50,"
                         "\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"certified\",\"objects_count\":2,\"size\":20,\"bucket_incarnation\":\"inc-1\","
                         "\"usage_certification\":{\"epoch\":2,\"cycle\":12,\"certified_at\":{\"secs_since_epoch\":1798256773,\"nanos_since_epoch\":500000000}}}}}")
            du-body-next (str "{\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":true,"
                              "\"objects_total_count\":5,\"objects_total_size\":50,"
                              "\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"certified\",\"objects_count\":2,\"size\":20,\"bucket_incarnation\":\"inc-1\","
                              "\"usage_certification\":{\"epoch\":2,\"cycle\":13,\"certified_at\":{\"secs_since_epoch\":1798256774,\"nanos_since_epoch\":500000000}}}}}")
            acct-body (str "{\"usage_snapshot_converged\":true,\"buckets\":[{\"name\":\"fixture\",\"bucket_incarnation\":\"inc-1\",\"initial_scan\":false,"
                           "\"usage_value_state\":\"certified\",\"objects\":2,\"size\":20,\"usage_updated_at\":1798256773500}]}")
            acct-body-next (str "{\"usage_snapshot_converged\":true,\"buckets\":[{\"name\":\"fixture\",\"bucket_incarnation\":\"inc-1\",\"initial_scan\":false,"
                                "\"usage_value_state\":\"certified\",\"objects\":2,\"size\":20,\"usage_updated_at\":1798256774500}]}")
            scan-body "{\"metrics\":{\"usage_freshness\":{\"dirty_pending_buckets\":0,\"last_usage_save_result\":\"saved\",\"last_durable_success_unix_secs\":1798256773}}}"
            run-verify (fn [info-body & {:keys [listed test-cfg du-seq acct-seq]
                                         :or {listed [{:key "a" :size 10} {:key "b" :size 10}]
                                              test-cfg {:s3-port 9000}
                                              du-seq [du-body]
                                              acct-seq [acct-body]}}]
                         (let [du-calls (atom 0)
                               acct-calls (atom 0)
                               pick (fn [xs idx] (nth xs (min idx (dec (count xs)))))
                               c (assoc client :node "n1" :state (atom {:usage-fence {:epoch 2 :cycle 11}
                                                                        :ilm-seeded-key "usage/ilm-expire-0"
                                                                        :written {"a" {} "b" {}}}))]
                           (with-redefs [s3/list-objects! (constantly listed)
                                         admin/admin-request!
                                         (fn [{:keys [path]}]
                                           (cond
                                             (clojure.string/starts-with? path "/rustfs/admin/v5/dataUsage?view=DETAIL")
                                             {:status 200 :body (pick du-seq (dec (swap! du-calls inc)))}
                                             (clojure.string/starts-with? path "/rustfs/admin/v5/account/usage?view=DETAIL")
                                             {:status 200 :body (pick acct-seq (dec (swap! acct-calls inc)))}
                                             (= path "/rustfs/admin/v5/cluster?view=DETAIL")
                                             {:status 200 :body info-body}
                                             (= path "/rustfs/admin/v5/scanner?view=DETAIL")
                                             {:status 200 :body scan-body}
                                             :else {:status 200 :body "{}"}))]
                             (let [vop (client/invoke! c test-cfg {:type :invoke :process 0 :f :scanner-usage-verify})]
                               [(checker/check chk {:bucket "fixture"} (mk-history [poll-op vop]) {}) vop]))))]
        (let [info-ok "{\"buckets\":{\"count\":2},\"objects\":{\"count\":5,\"error\":null},\"usage\":{\"size\":50,\"error\":null}}"
              acct-no-inc (str "{\"usage_snapshot_converged\":true,\"buckets\":[{\"name\":\"fixture\",\"initial_scan\":false,"
                               "\"usage_value_state\":\"certified\",\"objects\":2,\"size\":20,\"usage_updated_at\":1798256773500}]}")
              [ok-res ok-vop] (run-verify info-ok)
              [bad-res _] (run-verify "{\"buckets\":{\"count\":2},\"objects\":{\"count\":4,\"error\":null},\"usage\":{\"size\":50,\"error\":null}}")
              [no-size-res _] (run-verify info-ok :listed [{:key "a"} {:key "b"}])
              [no-acct-inc-res _] (run-verify info-ok :acct-seq [acct-no-inc])
              [inc-retry-res _] (run-verify info-ok
                                            :test-cfg {:nodes ["n1"] :s3-port 9000 :quiet-triad-wait-sec 2}
                                            :du-seq [du-body du-body]
                                            :acct-seq [acct-no-inc acct-body])
              [skew-res skew-vop] (run-verify info-ok
                                              :test-cfg {:nodes ["n1"] :s3-port 9000 :quiet-triad-wait-sec 2}
                                              :du-seq [du-body du-body-next]
                                              :acct-seq [acct-body-next])]
          (is (true? (:valid? ok-res)) (pr-str ok-res))
          (is (== 5 (get-in ok-vop [:value :data-usage-total-objects])))
          (is (== 50 (get-in ok-vop [:value :data-usage-total-bytes])))
          (is (== 2 (get-in ok-vop [:value :account-objects])))
          (is (== 20 (get-in ok-vop [:value :account-bytes])))
          (is (== 5 (get-in ok-vop [:value :server-info-objects])))
          (is (== 50 (get-in ok-vop [:value :server-info-bytes])))
          (is (== 1798256773500 (get-in ok-vop [:value :certified-at-ms])))
          (is (= "inc-1" (get-in ok-vop [:value :bucket-incarnation])))
          (is (false? (:valid? bad-res)) (pr-str bad-res))
          (is (some #(= :quiet-verify-server-info-mismatch (:type %)) (:errors bad-res)))
          (is (= :unknown (:valid? no-size-res)) (pr-str no-size-res))
          (is (some #{:quiet-verify-expected-bytes} (:missing-evidence no-size-res)))
          (is (= :unknown (:valid? no-acct-inc-res)) (pr-str no-acct-inc-res))
          (is (some #{:quiet-verify-account-info-incarnation} (:missing-evidence no-acct-inc-res)))
          (is (true? (:valid? inc-retry-res)) (pr-str inc-retry-res))
          (is (true? (:valid? skew-res)) (pr-str skew-res))
          (is (== 1798256774500 (get-in skew-vop [:value :certified-at-ms]))))

        ;; Active-write :scanner-usage-poll straddle guard: re-samples only when
        ;; datausageinfo publication generation/state actually changed between
        ;; datausageinfo and /info, while still failing genuine /info regressions.
        (let [du-c14 (str "{\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":true,\"buckets_count\":1,"
                          "\"scanner_epoch\":1,\"scanner_cycle\":14,"
                          "\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"certified\",\"objects_count\":2,\"size\":20,"
                          "\"usage_certification\":{\"epoch\":1,\"cycle\":14}}}}")
              du-c15 (str "{\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":false,\"buckets_count\":1,"
                          "\"scanner_epoch\":1,\"scanner_cycle\":15,"
                          "\"observed_buckets\":{\"fixture\":{\"objects\":2,\"size\":20,\"completed_at\":1798256773500}},"
                          "\"buckets_usage\":{\"fixture\":{\"usage_value_state\":\"carried\",\"objects_count\":2,\"size\":20}}}")
              acct-c14 (str "{\"usage_snapshot_converged\":true,\"buckets\":[{\"name\":\"fixture\",\"initial_scan\":false,"
                            "\"usage_value_state\":\"certified\",\"objects\":2,\"size\":20,\"usage_updated_at\":1798256773500}]}")
              acct-c15 (str "{\"usage_snapshot_converged\":false,\"buckets\":[{\"name\":\"fixture\",\"initial_scan\":false,"
                            "\"usage_value_state\":\"carried\",\"objects\":2,\"size\":20,\"usage_updated_at\":1798256773500,"
                            "\"observed_usage\":{\"objects\":2,\"size\":20,\"completed_at\":1798256773500}}]}")
              info-unavail "{\"buckets\":{\"count\":1,\"error\":null},\"objects\":{\"count\":0,\"error\":\"data usage snapshot unavailable\"},\"usage\":{\"size\":0,\"error\":\"data usage snapshot unavailable\"}}"
              run-poll (fn [du-seq acct-seq info-seq]
                         (let [du-i (atom 0) acct-i (atom 0) info-i (atom 0)
                               pick (fn [xs idx] (nth xs (min idx (dec (count xs)))))
                               c (assoc client :node "n1" :state (atom {}))]
                           (with-redefs [admin/admin-request!
                                         (fn [{:keys [path]}]
                                           (cond
                                             (clojure.string/starts-with? path "/rustfs/admin/v5/dataUsage?view=DETAIL")
                                             {:status 200 :body (pick du-seq (dec (swap! du-i inc)))}
                                             (clojure.string/starts-with? path "/rustfs/admin/v5/account/usage?view=DETAIL")
                                             {:status 200 :body (pick acct-seq (dec (swap! acct-i inc)))}
                                             (= path "/rustfs/admin/v5/cluster?view=DETAIL")
                                             {:status 200 :body (pick info-seq (dec (swap! info-i inc)))}
                                             :else {:status 200 :body "{}"}))]
                             (client/invoke! c {:s3-port 9000} {:type :invoke :process 0 :f :scanner-usage-poll}))))
              straddled-poll (run-poll [du-c14 du-c15] [acct-c14 acct-c15] [info-unavail info-unavail])
              genuine-bug-poll (run-poll [du-c14 du-c14] [acct-c14] [info-unavail])
              [_ ok-vop] (run-verify "{\"buckets\":{\"count\":2},\"objects\":{\"count\":5,\"error\":null},\"usage\":{\"size\":50,\"error\":null}}")
              straddled-res (checker/check chk {:bucket "fixture"} (mk-history [straddled-poll poll-op ok-vop]) {})
              bug-res (checker/check chk {:bucket "fixture"} (mk-history [genuine-bug-poll poll-op ok-vop]) {})]
          (is (== 15 (get-in straddled-poll [:value :data-usage :scanner-cycle])))
          (is (true? (:valid? straddled-res)) (pr-str straddled-res))
          (is (false? (:valid? bug-res)) (pr-str bug-res))
          (is (some #(= :server-info-usage-unavailable-after-complete-coverage (:type %)) (:errors bug-res))))))))

(deftest scanner-usage-convergence-cli-incarnation-flag-test
  (testing "CLI --allow-unincarnated-account-info is default-off and propagates through rustfs-test and all-tests"
    (with-redefs [timeline/html (fn [& _] (checker/unbridled-optimism))
                  checker/perf (fn [& _] (checker/unbridled-optimism))]
      (let [single-cmd (get (jcli/single-test-cmd {:test-fn core/rustfs-test :opt-spec core/cli-opts}) "test")
            all-cmd (get (jcli/test-all-cmd {:tests-fn core/all-tests :opt-spec core/cli-opts}) "test-all")
            parse-cmd (fn [{:keys [opt-spec opt-fn]} args]
                        (let [parsed (tools-cli/parse-opts args opt-spec)
                              {:keys [options errors]} ((or opt-fn identity) parsed)]
                          (is (empty? errors) (pr-str errors))
                          options))
            default-test (core/rustfs-test (parse-cmd single-cmd ["-w" "scanner-usage-convergence" "--topology" "1x4" "--bucket" "fixture" "--time-limit" "5"]))
            compat-test (core/rustfs-test (parse-cmd single-cmd ["-w" "scanner-usage-convergence" "--topology" "1x4" "--bucket" "fixture" "--time-limit" "5"
                                                                 "--allow-unincarnated-account-info"]))
            suite-tests (vec (core/all-tests (parse-cmd all-cmd ["--suite" "scanner" "--topology" "4x4" "--bucket" "fixture" "--time-limit" "5"
                                                                 "--allow-unincarnated-account-info"])))
            suite-usage-test (some #(when (= "rustfs-4x4-scanner-usage-convergence" (:name %)) %) suite-tests)
          poll-op {:process 0 :type :ok :f :scanner-usage-poll
                   :value {:bucket "fixture"
                           :data-usage-status 200
                           :account-info-status 200
                           :server-info-status 200
                           :bucket-usage {"usage_value_state" "certified"
                                          "objects_count" 6
                                          "size" 60
                                          "bucket_incarnation" "inc-1"
                                          "usage_certification" {"epoch" 1 "cycle" 3}}
                           :account-bucket {"name" "fixture"
                                            "initial_scan" false
                                            "usage_value_state" "certified"
                                            "objects" 6
                                            "size" 60
                                            "usage_updated_at" 1798252385000}
                           :account-buckets [{"name" "fixture"
                                              "initial_scan" false
                                              "usage_value_state" "certified"
                                              "objects" 6
                                              "size" 60
                                              "usage_updated_at" 1798252385000}]
                           :data-usage {:buckets-usage {"fixture" {"usage_value_state" "certified"
                                                                   "objects_count" 6
                                                                   "size" 60
                                                                   "bucket_incarnation" "inc-1"
                                                                   "usage_certification" {"epoch" 1 "cycle" 3}}}
                                        :usage-snapshot-complete true
                                        :usage-snapshot-converged true
                                        :buckets-count 1}
                           :server-info {:objects {"count" 6 "error" nil}
                                         :usage {"size" 60 "error" nil}}}}
          uninc-verify {:process 0 :type :ok :f :scanner-usage-verify
                        :value {:usage-state :certified
                                :expected-objects 6
                                :expected-bytes 60
                                :observed-objects 6
                                :observed-bytes 60
                                :certified-at-ms 1798252385000
                                :bucket-incarnation "inc-1"
                                :data-usage-total-objects 6
                                :data-usage-total-bytes 60
                                :account-info-status 200
                                :account-bucket {"name" "fixture"
                                                 "initial_scan" false
                                                 "usage_value_state" "certified"
                                                 "objects" 6
                                                 "size" 60
                                                 "usage_updated_at" 1798252385000}
                                :account-objects 6
                                :account-bytes 60
                                :server-info-status 200
                                :server-info {:buckets {"count" 1 "error" nil}
                                              :objects {"count" 6 "error" nil}
                                              :usage {"size" 60 "error" nil}}
                                :server-info-objects 6
                                :server-info-bytes 60
                                :bucket-failure-debt 0
                                :readonly-tmp-restore-ok? true
                                :legacy-floor-self-healed? true
                                :ilm-decrement-reflected? true
                                :certified-bucket-quota-503s 0}}
          mismatch-verify (assoc-in uninc-verify [:value :account-bucket "bucket_incarnation"] "inc-other")
          no-du-inc-verify (update uninc-verify :value dissoc :bucket-incarnation)
          run-workload-chk (fn [t vop]
                             (let [ops (into [poll-op] (map #(assoc-in vop [:value :node] %) (:nodes t)))]
                               (:workload (checker/check (:checker t) t (mk-history ops) {}))))]
      (is (false? (:allow-unincarnated-account-info? default-test)))
      (is (true? (:allow-unincarnated-account-info? compat-test)))
      (is (some? suite-usage-test))
      (is (true? (:allow-unincarnated-account-info? suite-usage-test)))

      ;; 1. Default strict CLI returns :unknown when AccountInfo omits bucket_incarnation
      (let [strict-res (run-workload-chk default-test uninc-verify)]
        (is (= :unknown (:valid? strict-res)) (pr-str strict-res))
        (is (= :strict-two-sided (:incarnation-fence-mode strict-res)))
        (is (some #{:quiet-verify-account-info-incarnation} (:missing-evidence strict-res))))

      ;; 2. Explicit --allow-unincarnated-account-info passes numeric/certificate convergence (single & test-all)
      (doseq [t [compat-test suite-usage-test]]
        (let [compat-res (run-workload-chk t uninc-verify)]
          (is (true? (:valid? compat-res)) (pr-str compat-res))
          (is (= :account-info-unincarnated-compat (:incarnation-fence-mode compat-res)))
          (is (empty? (:missing-evidence compat-res)))
          (is (empty? (:errors compat-res)))))

      ;; 3. Populated mismatched AccountInfo incarnation is still rejected with --allow-unincarnated-account-info
      (let [mismatch-res (run-workload-chk compat-test mismatch-verify)]
        (is (false? (:valid? mismatch-res)) (pr-str mismatch-res))
        (is (= :account-info-unincarnated-compat (:incarnation-fence-mode mismatch-res)))
        (is (some #(= :quiet-verify-account-info-incarnation-mismatch (:type %)) (:errors mismatch-res))))

      ;; 4. Deleting DataUsageInfo :bucket-incarnation still returns :unknown with --allow-unincarnated-account-info
      (let [no-du-res (run-workload-chk compat-test no-du-inc-verify)]
        (is (= :unknown (:valid? no-du-res)) (pr-str no-du-res))
        (is (some #{:quiet-verify-data-usage-incarnation} (:missing-evidence no-du-res))))))))

(defn- usage-sample [state]
  (let [row {"name" "fixture" "initial_scan" false "usage_value_state" "certified"
             "usage_updated_at" 1000 "objects" 2 "size" 20 "bucket_incarnation" "inc"}
        measured {"objects_count" 2 "size" 20 "usage_value_state" "certified"
                  "usage_certification" {"epoch" 1 "cycle" 2} "bucket_incarnation" "inc"}
        obs {"objects" 1 "size" 10 "completed_at" 990}
        estimate? (= :observed state)
        cert? (= :certified state)
        acct (if cert? row
                 (cond-> {"name" "fixture" "initial_scan" true}
                   estimate? (assoc "observed_usage" obs)))]
    {:type :ok :process 0 :f :scanner-usage-poll
     :value {:bucket "fixture" :data-usage-status 200 :account-info-status 200 :server-info-status 200
             :account-buckets [acct] :account-bucket acct
             :data-usage {:buckets-usage (if cert? {"fixture" measured} {})
                          :observed-buckets (if estimate? {"fixture" obs} {})
                          :usage-snapshot-converged cert?}
             :server-info (if cert?
                            {:objects {"count" 2} :usage {"size" 20}}
                            {:objects {"error" "data usage snapshot unavailable"}
                             :usage {"error" "data usage snapshot unavailable"}})}}))

(defn- usage-final []
  {:type :ok :process 0 :f :scanner-usage-verify
   :value (merge (:value (usage-sample :certified))
                 {:usage-state :certified
                  :expected-objects 2 :expected-bytes 20 :observed-objects 2 :observed-bytes 20
                  :data-usage-total-objects 2 :data-usage-total-bytes 20
                  :certified-at-ms 1000 :bucket-incarnation "inc"
                  :bucket-failure-debt 0 :readonly-tmp-restore-ok? true :legacy-floor-self-healed? true
                  :ilm-decrement-reflected? true :certified-bucket-quota-503s 0})})

(defn- check-usage [opts history]
  (checker/check (sc/scanner-usage-convergence-checker)
                 (merge {:bucket "fixture"} opts) (mk-history history) {}))

(deftest usage-polls-use-real-time-order
  (let [start {:type :invoke :process 1 :f :scanner-usage-poll}
        fresh (usage-sample :certified)
        old (assoc (usage-sample :initial) :process 1)
        restart {:process :nemesis :type :info :f :restart-all}
        check #(check-usage {} (conj % (usage-final)))]
    (testing "an overlapping older reply can arrive last without proving a regression"
      (is (true? (:valid? (check [start (assoc start :process 0) fresh old]))))
      (is (false? (:valid? (check [fresh start fresh old]))))
      (is (false? (:valid? (check [start fresh old start old])))))
    (testing "a poll spanning a reset proves neither pre-reset nor recovery coverage"
      (let [spanning [start restart (assoc fresh :process 1)]
            res (check spanning)]
        (is (= :unknown (:valid? res)))
        (is (= #{:pre-reset-triad-usage-poll :post-reset-triad-usage-poll :measured-triad-usage-poll}
               (set (:missing-evidence res))))
        (is (= :unknown (:valid? (check (into [fresh] spanning)))))
        (is (true? (:valid? (check [fresh restart start (assoc fresh :process 1)]))))))))

(deftest usage-append-only-requires-live-projection-and-independent-inventory
  (let [put #(hash-map :process 1 :type :ok :f :scanner-put :value {:key %})
        final (update (usage-final) :value
                      #(-> % (assoc :listed-keys ["k1" "k2"])
                           (dissoc :ilm-decrement-reflected? :certified-bucket-quota-503s)))
        obs (usage-sample :observed)
        cert (usage-sample :certified)
        run (fn [poll end]
              (check-usage {:scanner-append-only? true} [(put "k1") poll (put "k2") cert end]))
        good (run obs final)]
    (is (true? (:valid? good)) (pr-str good))
    (is (= 1 (get-in good [:poll-counts :live-observed])))
    (is (= :unknown (:valid? (run cert final))) "a certified-only history never exercises #10810")
    (let [path [:value :data-usage :observed-buckets "fixture"]]
      (is (= :unknown (:valid? (run (assoc-in obs (conj path "objects") 2) final)))
          "a publication race cannot satisfy the matched estimate requirement")
      (is (true? (:valid? (run (assoc-in obs (conj path "completed_at")
                                         {"secs_since_epoch" 0 "nanos_since_epoch" 990000000}) final)))))
    (is (= :unknown (:valid? (run obs (update final :value dissoc :listed-keys)))))
    (is (false? (:valid? (run obs (assoc-in final [:value :listed-keys] ["k1" "other"])))))
    (is (false? (:valid? (run obs (assoc-in final [:value :listed-keys] ["k1" "k1"])))))
    (let [progress {"name" "fixture" "initial_scan" true
                    "scan_progress" {"stage" "completed" "objects" 1 "size" 10 "updated_at" 990}}
          broken (update obs :value assoc :account-bucket progress :account-buckets [progress])
          res (run broken final)]
      (is (false? (:valid? res)))
      (is (some #(= :missing-account-observed-usage (:type %)) (:errors res))))
    (is (= :unknown (:valid? (check-usage {:scanner-append-only? true}
                                          [obs (put "k1") (put "k2") cert final]))))
    (is (false? (:valid? (check-usage {:scanner-append-only? true}
                                       [(put "k1") obs (put "k2") {:f :scanner-delete :type :ok :process 1}
                                        cert final]))))))

(deftest scanner-usage-cli-schedules-samples-outside-the-nemesis
  (let [cmd (get (jcli/single-test-cmd {:test-fn core/rustfs-test :opt-spec core/cli-opts}) "test")]
    (doseq [faults [nil "none" "kill" "crash-all"]
            append-only? [false true]]
      (let [args (cond-> ["-w" "scanner-usage-convergence" "--topology" "4x4"
                          "--bucket" "fixture" "--time-limit" "15" "--scanner-usage-wait-sec" "5"]
                   faults (into ["--faults" faults])
                   append-only? (conj "--scanner-append-only"))
            parsed (tools-cli/parse-opts args (:opt-spec cmd))
            {:keys [options errors]} ((or (:opt-fn cmd) identity) parsed)
            test (core/rustfs-test (assoc options :concurrency 4))
            events (vec (gtest/perfect* test (gen/context test) (:generator test)))
            invocations (filter #(= :invoke (:type %)) events)
            positions (fn [fs] (keep-indexed #(when (fs (:f %2)) %1) events))
            resets (positions #{:kill :start :crash-all :restart-all})
            polls (positions #{:scanner-usage-poll})
            fence (last (positions #{:scanner-usage-fence}))
            keys (map #(get-in % [:value :key]) (filter #(= :scanner-put (:f %)) invocations))]
        (is (empty? errors) (pr-str errors))
        (is (= append-only? (:scanner-append-only? test)))
        (is (= (sort (:nodes test))
               (sort (for [op invocations :when (= :scanner-usage-verify (:f op))]
                       (get-in op [:value :node])))))
        (is (= 5 (:scanner-usage-wait-sec test)))
        (is (< (first polls) fence (last polls) (first (positions #{:scanner-usage-verify}))))
        (when-not (= "none" faults)
          (is (seq resets))
          (is (< (first polls) (first resets) (last resets) fence)))
        (when append-only?
          (is (empty? (positions #{:scanner-delete})))
          (is (seq keys))
          (is (= (count keys) (count (set keys)))))))))

(deftest append-only-restart-evidence
  (let [event (fn [f value] {:type :info :process :nemesis :f f :value value})
        put (fn [k] {:type :ok :process 1 :f :scanner-put :value {:key k}})
        warm [(put "k1") (usage-sample :observed) (put "k2")]
        final (assoc-in (usage-final) [:value :listed-keys] ["k1" "k2"])
        measured (usage-sample :certified)
        ready (event :wait-cluster-ready :all-nodes-ready)
        run (fn [faults events]
              (check-usage {:scanner-append-only? true :nodes ["n1" "n2"] :faults faults}
                           (concat warm events [measured (assoc-in final [:value :node] "n1")
                                                         (assoc-in final [:value :node] "n2")])))
        kill (event :kill {"n1" :killed})
        start (event :start {"n1" :started "n2" :started})
        crash (event :crash-all {"n1" :killed "n2" :killed})
        restart (assoc start :f :restart-all)]
    (testing "only dedicated append-only campaigns require a specific fault"
      (doseq [faults [#{} #{:kill :pause :partition :packet}]]
        (is (true? (:valid? (run faults [])))))
      (is (true? (:valid? (check-usage {:faults #{:kill}} [measured (usage-final)])))))
    (testing "Jepsen records both nemesis requests and results as :info"
      (is (true? (:valid? (run #{:kill} [(event :kill :one) kill (event :start :all)
                                         start (event :wait-cluster-ready nil) ready]))))
      (is (true? (:valid? (run #{:crash-all} [(event :crash-all nil) crash
                                              (event :restart-all nil) restart ready])))))
    (testing "no-op, wrong node, missing restart or a premature readiness check is inconclusive"
      (doseq [events [[]
                      [(event :kill :one) start ready]
                      [(assoc kill :type :fail) start ready]
                      [(assoc kill :process 0) start ready]
                      [(event :kill {"n9" :killed}) start ready]
                      [(event :kill {"n1" :inactive-pool-node}) start ready]
                      [kill (event :start {"n2" :started}) ready]
                      [kill (assoc start :exception :timeout) ready]
                      [start kill ready]
                      [kill start (event :wait-cluster-ready nil)]
                      [kill ready start]
                      [kill start ready kill start]
                      [kill start ready (event :kill {"n2" :killed}) ready]]]
        (is (= :unknown (:valid? (run #{:kill} events))) (pr-str events)))
      (doseq [events [[kill start ready]
                      [(event :crash-all {"n1" :killed}) restart ready]
                      [crash (event :restart-all {"n1" :started}) ready]
                      [crash restart (assoc ready :exception :timeout)]]]
        (is (= :unknown (:valid? (run #{:crash-all} events))) (pr-str events))))
    (testing "only measured polls invoked after the readiness barrier count for recovery"
      (let [result (check-usage {:scanner-append-only? true :nodes ["n1" "n2"] :faults #{:kill}}
                                (concat warm [kill start measured ready
                                              (assoc-in final [:value :node] "n1")
                                              (assoc-in final [:value :node] "n2")]))]
        (is (= :unknown (:valid? result)))
        (is (some #{:post-reset-triad-usage-poll} (:missing-evidence result)))))))

(deftest usage-final-requires-every-recovered-coordinator
  (let [final #(assoc-in (usage-final) [:value :node] %)
        n1 (final "n1")
        n2 (final "n2")
        restart {:process :nemesis :type :info :f :restart-all}
        poll (usage-sample :certified)
        run (fn [& finals] (check-usage {:nodes [:n1 :n2]}
                                        (into [poll n2 restart poll] finals)))]
    (is (true? (:valid? (run n1 n2))))
    (testing "live evidence and recovered coordinator coverage are independent"
      (let [regression (run (usage-sample :initial) n1 n2)
            uncovered (check-usage {:nodes [:n1 :n2]} [n1 n2])]
        (is (false? (:valid? regression)))
        (is (empty? (:missing-nodes regression)))
        (is (= :unknown (:valid? uncovered)))
        (is (seq (:missing-evidence uncovered)))
        (is (empty? (:missing-nodes uncovered)))))
    (doseq [res [(run n1) (run n1 n1) (run n1 (final "other"))
                 (run n1 (assoc n2 :type :fail)) (run n1 (assoc n2 :type :info))
                 (run n1 (assoc-in n2 [:value :admin-unavailable?] true))
                 (run n1 (update n2 :value dissoc :server-info))]]
      (is (= :unknown (:valid? res)) (pr-str res))
      (is (= #{"n2"} (:missing-nodes res))))
    (is (false? (:valid? (run (assoc-in n1 [:value :observed-objects] 9)))))
    (is (false? (:valid? (run (assoc-in n1 [:value :observed-objects] 9) n2))))))

(deftest replay-110-progress-only-and-unfenced-totals
  ;; Minimized from a 4x1 kill run, polls 102 / 4163 and final 4208.
  (let [progress {"name" "fixture" "initial_scan" true
                  "scan_progress" {"stage" "completed" "objects" 0 "size" 0
                                   "partial" false "converged" true "updated_at" 1798420783839}}
        poll (fn [state epoch]
               (-> (usage-sample state)
                   (assoc-in [:value :data-usage :scanner-epoch] epoch)
                   (update :value assoc :account-buckets [progress] :account-bucket progress)))
        observed (assoc-in (poll :observed 1) [:value :data-usage :observed-buckets "fixture"]
                           {"objects" 0 "size" 0
                            "completed_at" {"secs_since_epoch" 1798420783 "nanos_since_epoch" 839720930}})
        fresh (poll :initial 2)
        cert (assoc-in (usage-sample :certified) [:value :data-usage :scanner-epoch] 1)
        timeout {:process 1 :type :ok :f :scanner-usage-verify
                 :value {:admin-unavailable? true :expected-objects 550 :expected-bytes 12808
                         :data-usage-total-objects 546 :data-usage-total-bytes 12716}}
        compat {:scanner-append-only? true :scanner-account-progress-only? true}
        result (check-usage compat [observed fresh timeout])]
    (is (= :unknown (:valid? result)) (pr-str result))
    (is (empty? (:errors result)))
    (is (= 0 (get-in result [:poll-counts :live-observed])))
    (is (false? (:valid? (check-usage compat [observed (poll :initial 1) timeout]))))
    (is (false? (:valid? (check-usage compat [cert fresh timeout]))))
    (is (false? (:valid? (check-usage {:scanner-append-only? true} [observed fresh timeout]))))
    (let [bad (assoc-in (usage-final) [:value :data-usage-total-objects] 1)]
      (is (some #(= :quiet-verify-data-usage-totals-mismatch (:type %))
                (:errors (check-usage {} [cert bad])))))))

(deftest startup-transient-latch-recovery-checker-invariants-test
  (testing "S7 checker flags all 8 sibling startup/transition transient latch violations"
    (let [chk (sc/scanner-pool-fence-checker)
          base-ok {:peak-cache-entries 64
                   :cache-cap 128
                   :concurrency-recovered? true
                   :drive-recovered-without-restart? true
                   :status-read-lock-timeouts 0
                   :over-64-parts-probed? true
                   :source-orphans-after-cleanup 0
                   :list-file-corrupt-errors 0
                   :odm-resurrected-tombstones 0
                   :cutover-write-fence-armed-on-read-error? true
                   :cross-generation-writes-accepted 0
                   :cleanup-pending-resumed-on-enabled-start? true
                   :dirty-journal-overwritten-null-on-read-error? false
                   :root-heal-startup-recovered? true
                   :guarded-mrf-unknown-recovered-and-fenced? true
                   :replication-startup-resync-and-force-delete-recovered? true
                   :audit-and-kms-startup-recovered? true}]
      (is (true? (:valid? (checker/check chk nil
                                         (mk-history [{:process 0 :type :ok :f :scanner-pool-fence-verify :value base-ok}])
                                         {}))))
      (doseq [[patch expected-err]
              [[{:cutover-write-fence-armed-on-read-error? false} :cutover-write-fence-failed-open-on-startup-read-error]
               [{:cross-generation-writes-accepted 1} :cutover-cross-generation-split-brain-write]
               [{:cleanup-pending-resumed-on-enabled-start? false} :scanner-stuck-cleanup-pending-on-enabled-start]
               [{:dirty-journal-overwritten-null-on-read-error? true} :scanner-dirty-journal-clobbered-null-on-startup-read-error]
               [{:root-heal-startup-recovered? false} :heal-root-recovery-permanently-deferred]
               [{:guarded-mrf-unknown-recovered-and-fenced? false} :heal-mrf-guarded-manifest-unknown-latched]
               [{:replication-startup-resync-and-force-delete-recovered? false} :replication-startup-resync-or-force-delete-abandoned]
               [{:audit-and-kms-startup-recovered? false} :audit-or-kms-startup-permanently-degraded]]]
        (let [res (checker/check chk nil
                                 (mk-history [{:process 0 :type :ok :f :scanner-pool-fence-verify :value (merge base-ok patch)}])
                                 {})]
          (is (false? (:valid? res)) (str "expected failure for " expected-err))
          (is (some #(= expected-err (:type %)) (:errors res))
              (str "missing error " expected-err " in " (:errors res))))))))

(deftest scanner-election-can-follow-s3-readiness
  (let [calls (atom 0)
        probe (fn [_]
                (if (< (swap! calls inc) 3)
                  {:status 503 :body "{}"}
                  {:status 200
                   :body "{\"metrics\":{\"leader_lock_held_by_this_process\":true,\"current_cycle\":7,\"usage_publication\":{\"scanner_epoch\":2}}}"}))
        opts {:nodes ["n1" "n2"] :topology :4x4 :s3-port 9000}]
    (with-redefs [admin/admin-request! probe]
      (let [fence (#'sw/wait-for-usage-leader nil (assoc opts :scanner-usage-wait-sec 2))]
        (is (= "n1" (:node fence)))
        (is (== 2 (:epoch fence)))
        (is (== 7 (:cycle fence)))
        (is (= 3 @calls))))
    (with-redefs [admin/admin-request! (constantly {:status 200 :body "{\"metrics\":{\"current_cycle\":3}}"})]
      (is (nil? (#'sw/wait-for-usage-leader nil (assoc opts :scanner-usage-wait-sec 0)))))))

(deftest missing-usage-fence-is-not-a-restore-failure
  (let [unfenced {:type :ok :process 0 :f :scanner-usage-verify
                  :value {:admin-unavailable? true :readonly-tmp-restore-ok? false
                          :bucket-failure-debt 0 :expected-objects 180 :expected-bytes 4057}}
        run (fn [op] (check-usage {} [(usage-sample :observed) op]))]
    (is (= :unknown (:valid? (run unfenced))))
    (is (empty? (:errors (run unfenced))))
    (is (false? (:valid? (run (assoc-in unfenced [:value :usage-save-result] "failed")))))
    (is (false? (:valid? (run (assoc-in (usage-final) [:value :readonly-tmp-restore-ok?] false)))))))
