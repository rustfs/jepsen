(ns rustfs.jepsen.enterprise-checker-test
  "Positive, negative, and anti-vacuous unit tests for all 19 enterprise RustFS
  Jepsen checkers and workload registry completeness (51 total workloads)."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.composite-workloads :as cw]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.enterprise-checkers :as ec]
            [rustfs.jepsen.enterprise-workloads :as ew]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.webhook-sink :as sink]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest workload-registry-and-admin-helpers-test
  (is (= 61 (count workloads/workloads)))
  (is (= 6 (count workloads/express-workloads)))
  (is (= 3 (count workloads/ephyra-workloads)))
  (is (= 5 (count workloads/core-workloads)))
  (is (= 7 (count workloads/storage-workloads)))
  (is (= 12 (count workloads/enterprise-workloads)))
  (is (= 7 (count workloads/enterprise-stubs)))
  (doseq [k [:pool-expansion :pool-decommission :pool-rebalance :audit :tiering :tiered-restore :s3-tables]]
    (is (not (some #{k} (core/suite-workloads :enterprise))))
    (is (not (some #{k} (core/suite-workloads :all))))
    (is (:unimplemented-stub? ((get core/cli-workloads k) {:bucket "test"}))))
  (is (= 9 (count workloads/scanner-workloads)))
  (is (contains? workloads/scanner-full-workloads :scanner-all-responsibilities))
  (is (contains? workloads/scanner-full-workloads :scanner-foreground-sla))
  (is (= 2 (count workloads/composite-workloads)))
  (is (= 14 (count workloads/advanced-workloads)))
  (is (= 2 (count workloads/upgrade-workloads)))
  (is (= "/rustfs/admin/v3/set-remote-target" (:set-remote-target admin/historical-paths)))
  (is (= "/rustfs/admin/v5/replicationMetrics" (:replication-metrics admin/paths)))
  (is (= "/rustfs/admin/v3/ilm/transition/run" (:ilm-transition-run admin/historical-paths)))
  (is (= "/rustfs/admin/v3/site-replication/info" (:site-repl-info admin/historical-paths)))
  (is (= "/rustfs/admin/v3/site-replication/status" (:site-repl-status admin/historical-paths)))
  (is (= "/rustfs/admin/v5/auditTargets" (:audit-targets admin/paths)))
  (is (= "/rustfs/admin/v5/identityProviders" (:oidc-config admin/paths)))
  (is (= "/rustfs/admin/v3/oidc/validate" (:oidc-validate admin/historical-paths)))
  (is (= "/rustfs/admin/v5/healResponsibilities?view=SUMMARY" (:mrf-status admin/paths)))
  (is (= "/rustfs/admin/v5/healJobs" (:heal admin/paths)))
  (is (= "/iceberg/v1/config" (:s3-tables-config admin/paths)))
  (is (= "/rustfs/admin/v5/buckets/my-bucket/quota?view=CONFIG" (admin/quota-bucket-path "my-bucket")))
  (is (= "/rustfs/admin/v5/buckets/my-bucket/quota?view=FULL" (admin/quota-stats-path "my-bucket")))
  (is (= "/rustfs/admin/v5/topLocks" (:top-locks admin/paths)))
  (is (= "http://n{1...3}:9000/var/lib/rustfs/data{1...2} http://n{4...6}:9000/var/lib/rustfs/data{1...2}"
         (topo/volumes-arg ["n1" "n2" "n3" "n4" "n5" "n6"] :3x2 9000 2)))
  (is (= "http://n{1...4}:9000/var/lib/rustfs/data{1...4} http://n{5...8}:9000/var/lib/rustfs/data{1...4}"
         (topo/volumes-arg ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8"] :4x4 9000 2)))
  (let [chk (cw/expansion-movement-composite-checker)
        good (mk-history [{:process 0 :type :ok :f :admin-movement-probe :value {:movement-state :active}}
                          {:process 1 :type :ok :f :crud-put}
                          {:process 0 :type :ok :f :admin-movement-probe :value {:movement-state :active}}
                          {:process 0 :type :ok :f :composite-final-verify
                           :value {:mode :decommission
                                   :movement-started? true
                                   :movement-id 0
                                   :listed-pools 2
                                   :endpoint "http://n1:9000"
                                   :final-movement-status 200
                                   :final-movement-body "[{\"id\":0,\"status\":\"Complete\",\"poolStatus\":\"Decommissioned\",\"decommissionInfo\":{\"complete\":true,\"failed\":false,\"canceled\":false,\"queued\":false,\"objectsDecommissioned\":1}}]"
                                   :checked-crud 1 :checked-versions 1 :checked-worm 1 :checked-tags 1
                                   :crud-mismatches []
                                   :resurrected []
                                   :duplicate-in-list? false
                                   :list-missing []
                                   :version-mismatches []
                                   :worm-failures []
                                   :tag-mismatches []}}])
        bad (mk-history [{:process 0 :type :ok :f :composite-final-verify
                          :value {:mode :rebalance
                                  :movement-started? true
                                  :pools-list-status 200
                                  :final-movement-status 200
                                  :crud-mismatches [{:key "k1"}]
                                  :resurrected []
                                  :duplicate-in-list? false
                                  :list-missing []
                                  :version-mismatches []
                                  :worm-failures []
                                  :tag-mismatches []}}])]
    (is (true? (:valid? (checker/check chk {:nodes ["n1"] :s3-port 9000} good {}))))
    (is (= :unknown (:valid? (checker/check chk {:nodes ["n1" "n2"] :s3-port 9000} good {}))))
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [(dissoc (last good) :index :time)]) {}))))
    (is (false? (:valid? (checker/check chk nil bad {})))))
  (is (= 64 (count (admin/sigv4-derive-key "secret" "20261128" "us-east-1" "s3")))))

(deftest movement-requires-a-correlated-terminal-state-and-object-progress
  (let [state (fn [id status progress]
                (admin/movement-state :rebalance "run-1"
                                      {"id" id "pools" [{"status" status "progress" progress}]}))
        decomm (fn [status pool-status complete? obj-count]
                 (admin/movement-state :decommission 0
                                       [{"id" 0
                                         "status" status
                                         "poolStatus" pool-status
                                         "decommissionInfo" {"complete" complete?
                                                             "failed" false
                                                             "canceled" false
                                                             "queued" false
                                                             "queuedBuckets" []
                                                             "objectsDecommissioned" obj-count}}]))]
    (is (= :unknown (admin/movement-state :rebalance "run-1" (admin/response-json {:status 200 :body "{}"}))))
    (is (= :unknown (state "other-run" "Completed" {"objects" 1})))
    (is (= :active (state "run-1" "Started" {"objects" 1})))
    (is (= :unknown (state "run-1" "Completed" {"elapsed" 20})))
    (is (= :completed (state "run-1" "Completed" {"objects" 1})))
    (is (= :failed (state "run-1" "Stopped" {"objects" 1})))

    (testing "rebalance status normalization matches PascalCase and lowercase payloads identically"
      (is (= :active (state "run-1" "started" {"objects" 0})))
      (is (= :active (state "run-1" "running" {"objects" 0})))
      (is (= :active (state "run-1" "inprogress" {"objects" 0})))
      (is (= :active (state "run-1" "in_progress" {"objects" 0})))
      (is (= :completed (state "run-1" "completed" {"objects" 3})))
      (is (= :completed (admin/movement-state :rebalance "run-1"
                                              {"id" "run-1"
                                               "pools" [{"status" "completed" "progress" {"objects" 3}}
                                                        {"status" "none" "progress" {"objects" 0}}]})))
      (is (= :completed (admin/movement-state :rebalance "run-1"
                                              {"id" "run-1"
                                               "pools" [{"status" "Completed" "progress" {"objects" 3}}
                                                        {"status" "None" "progress" {"objects" 0}}]})))
      (is (= :failed (state "run-1" "failed" {"objects" 1})))
      (is (= :failed (state "run-1" "stopped" {"objects" 1}))))

    (testing "decommission status normalization matches PascalCase and lowercase RustFS responses identically"
      (is (= :completed (decomm "Complete" "Decommissioned" true 4)))
      (is (= :completed (decomm "complete" "decommissioned" true 4)))
      (is (= :active (decomm "Running" "Decommissioning" false 0)))
      (is (= :active (decomm "running" "decommissioning" false 0)))
      (is (= :active (decomm "started" "decommissioning" false 0)))
      (is (= :active (decomm "inprogress" "decommissioning" false 0)))
      (is (= :active (decomm "in_progress" "decommissioning" false 0)))
      (is (= :failed (decomm "failed" "decommissioning" false 0)))
      (is (= :failed (decomm "stopped" "decommissioning" false 0)))
      (is (= :unknown (decomm "none" "active" false 0))))))

(deftest composite-first-ambiguous-write-may-remain-absent
  (let [opts {:bucket "fixture" :s3-port 9000}
        workload (cw/expansion-rebalance-all-features-workload opts)
        c (:client workload)
        put {:process 0 :type :invoke :f :crud-put :value {:key "new" :body "value"}}
        verify {:process 0 :type :invoke :f :composite-final-verify}]
    (swap! (:state c) assoc :movement-started? true :movement-id "test" :listed-pools 2)
    (with-redefs [s3/put-object! (fn [& _] (throw (ex-info "lost response" {:class :indeterminate})))
                  s3/get-object! (fn [& _] (throw (ex-info "absent" {:class :not-found})))
                  s3/classify-exception ex-data
                  s3/list-objects! (constantly [])
                  admin/admin-request! (constantly {:status 200 :body "{\"id\":\"test\",\"pools\":[{\"status\":\"Completed\",\"progress\":{\"objects\":1}}]}"})]
      (is (= :info (:type (client/invoke! c opts put))))
      (is (empty? (get-in (client/invoke! c opts verify) [:value :crud-mismatches])))
      (swap! (:state c) assoc-in [:crud "new"] "acknowledged")
      (is (= "new" (get-in (client/invoke! c opts verify) [:value :crud-mismatches 0 :key]))))))

(deftest migration-probe-needs-source-activity-and-exact-payload
  (let [opts {:nodes ["n1"] :bucket "fixture" :s3-port 9000
              :migration-fixture-key "source-only" :migration-fixture-sha256 "expected"}
        workload (ew/on-demand-migration-workload opts)
        c (assoc (:client workload) :node "n1")
        pulled (atom 2)
        digest (atom "expected")
        verify {:process 0 :type :invoke :f :migration-check}]
    (with-redefs [admin/admin-request!
                  (fn [{:keys [path]}]
                    (is (= "/rustfs/admin/v5/buckets/fixture/migrationStatus" path))
                    {:status 200 :body (format (str "{\"configured\":true,\"enabled\":true,\"moduleEnabled\":true,\"name\":\"buckets/fixture/migrationStatus\","
                                                   "\"counters\":{\"pulledObjectsTotal\":{\"inline\":\"%d\",\"background\":\"0\"}}}") @pulled)})
                  s3/get-object! (fn [_ bucket key]
                                   (is (= ["fixture" "source-only"] [bucket key]))
                                   {:sha256 @digest})]
      (client/invoke! c opts {:f :migration-probe})
      (is (true? (get-in (client/invoke! c opts verify) [:value :unconfigured?])))
      (swap! pulled inc)
      (is (true? (:valid? (checker/check (:checker workload) opts (mk-history [(client/invoke! c opts verify)]) {}))))
      (reset! digest "different")
      (is (false? (:valid? (checker/check (:checker workload) opts (mk-history [(client/invoke! c opts verify)]) {})))))))

(deftest site-replication-snapshot-verifies-a-configured-peer
  (let [opts {:nodes ["n1"] :bucket "fixture" :s3-port 9000
              :site-peer-endpoint "http://peer:9000" :site-peer-bucket "peer-fixture"}
        workload (ew/site-replication-workload opts)
        c (assoc (:client workload) :node "n1" :conn :source)
        put {:process 0 :type :ok :f :site-write :value {:entity-key "k" :sha256 "hash"}}
        snap {:process 0 :type :invoke :f :site-snapshot}
        observed (atom [])]
    (swap! (:state c) assoc :puts {"k" {:sha256 "hash"}})
    (with-redefs [admin/admin-request! (constantly {:status 200 :body "{\"enabled\":true}"})
                  s3/make-client (constantly :peer)
                  s3/close-client! (constantly nil)
                  s3/get-object! (fn [scope bucket key]
                                   (swap! observed conj [scope bucket key])
                                   {:sha256 "hash"})]
      (is (true? (get-in (client/invoke! c (assoc opts :site-peer-endpoint "http://n1:9000") snap)
                         [:value :unconfigured?])))
      (let [report (client/invoke! c opts snap)]
        (is (= [[:source "fixture" "k"] [:peer "peer-fixture" "k"]] @observed))
        (is (= {:valid? true :sites-checked 2 :tracked-entities 1 :errors []}
               (checker/check (:checker workload) opts (mk-history [put report]) {})))))))

(deftest replication-checkers-test
  (testing "#1 site-replication accepts converged mesh and rejects site divergence or loops"
    (let [chk (ec/site-replication-checker)
          good (mk-history
                [{:process 0 :type :ok :f :site-write :value {:entity-key "iam:user:alice"}}
                 {:process 0 :type :ok :f :site-snapshot :value {:site "site-a" :entities {"iam:user:alice" "ok"}}}
                 {:process 1 :type :ok :f :site-snapshot :value {:site "site-b" :entities {"iam:user:alice" "ok"}}}])
          diverged (mk-history
                    [{:process 0 :type :ok :f :site-write :value {:entity-key "iam:user:alice"}}
                     {:process 0 :type :ok :f :site-snapshot :value {:site "site-a" :entities {"iam:user:alice" "v1"}}}
                     {:process 1 :type :ok :f :site-snapshot :value {:site "site-b" :entities {"iam:user:alice" "v2"}}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil diverged {}))))))

  (testing "#2 bucket-replication accepts matching replicas and rejects stale out-of-order overwrite"
    (let [chk (ec/bucket-replication-checker)
          good (mk-history
                [{:process 0 :type :ok :f :source-put :value {:key "prod/a" :generation 2 :sha256 "h2" :matches-rule? true}}
                 {:process 0 :type :ok :f :source-put :value {:key "tmp/b" :generation 1 :sha256 "hb" :matches-rule? false}}
                 {:process 1 :type :ok :f :target-snapshot :value {"prod/a" {:generation 2 :sha256 "h2" :status :replica}}}])
          stale (mk-history
                 [{:process 0 :type :ok :f :source-put :value {:key "prod/a" :generation 2 :sha256 "h2" :matches-rule? true}}
                  {:process 1 :type :ok :f :target-snapshot :value {"prod/a" {:generation 1 :sha256 "h1" :status :replica}}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil stale {})))))))

(deftest worm-and-lifecycle-checkers-test
  (testing "#3 worm rejects early COMPLIANCE delete, retention downgrade, and post-heal metadata stripping"
    (let [chk (ec/worm-checker)
          good (mk-history
                [{:process 0 :type :ok :f :delete-locked
                  :value {:key "g1" :mode :governance :retain-until-ms 2000 :now-ms 1000 :legal-hold? false :bypass? true}}
                 {:process 0 :type :ok :f :worm-final-verify
                  :value {:endpoint "http://n1:9000"
                          :checks [{:key "c1" :found? true :sha-ok? true
                                    :expected-mode :compliance :actual-mode :compliance
                                    :expected-retain-until-ms 90000 :actual-retain-until-ms 90000
                                    :expected-legal-hold? true :actual-legal-hold? true}]}}])
          bad-comp (mk-history
                    [{:process 0 :type :ok :f :delete-locked
                      :value {:key "c1" :mode :compliance :retain-until-ms 2000 :now-ms 1000 :legal-hold? false :bypass? true}}])
          bad-lh (mk-history
                  [{:process 0 :type :ok :f :delete-locked
                    :value {:key "g1" :mode :governance :retain-until-ms 2000 :now-ms 1000 :legal-hold? true :bypass? true}}])
          bad-downgrade (mk-history
                         [{:process 0 :type :ok :f :update-retention
                           :value {:key "c1" :old-mode :compliance :new-mode :governance}}])
          bad-stripped (mk-history
                        [{:process 0 :type :ok :f :worm-final-verify
                          :value {:endpoint "http://n1:9000"
                                  :checks [{:key "c1" :found? true :sha-ok? true
                                            :expected-mode :compliance :actual-mode nil
                                            :expected-legal-hold? true :actual-legal-hold? false}]}}])
          bad-lost (mk-history
                    [{:process 0 :type :ok :f :worm-final-verify
                      :value {:endpoint "http://n1:9000"
                              :checks [{:key "c1" :found? false :sha-ok? false}]}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad-comp {}))))
      (is (false? (:valid? (checker/check chk nil bad-lh {}))))
      (is (false? (:valid? (checker/check chk nil bad-downgrade {}))))
      (is (false? (:valid? (checker/check chk nil bad-stripped {}))))
      (is (false? (:valid? (checker/check chk nil bad-lost {}))))))

  (testing "#4 lifecycle-transition rejects stale transition clobbering newer overwrite"
    (let [chk (ec/lifecycle-transition-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put :value {:key "a" :generation 2 :sha256 "h2"}}
                 {:process 1 :type :ok :f :verify-object :value {:key "a" :generation 2 :sha256 "h2" :found? true :storage-class "GLACIER"}}])
          bad (mk-history
               [{:process 0 :type :ok :f :put :value {:key "a" :generation 2 :sha256 "h2"}}
                {:process 1 :type :ok :f :verify-object :value {:key "a" :generation 1 :sha256 "h1" :found? true :storage-class "GLACIER"}}])]
      (is (= :unknown (:valid? (checker/check chk nil good {}))))
      (is (true? (:valid? (checker/check chk {:transition-storage-class "GLACIER"} good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#5 lifecycle-expiration rejects WORM expiry and premature deletion"
    (let [chk (ec/lifecycle-expiration-checker)
          good (mk-history
                [{:process 0 :type :ok :f :lifecycle-check :value {:key "k1" :age-days 10 :expiry-days 7 :worm-locked? true :exists? true}}
                 {:process 0 :type :ok :f :lifecycle-check :value {:key "k2" :age-days 10 :expiry-days 7 :worm-locked? false :exists? false}}])
          bad (mk-history
               [{:process 0 :type :ok :f :lifecycle-check :value {:key "k1" :age-days 10 :expiry-days 7 :worm-locked? true :exists? false}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#6 lifecycle-tag rejects TOCTOU deletion of re-tagged object"
    (let [chk (ec/lifecycle-tag-checker)
          good (mk-history
                [{:process 0 :type :ok :f :tag-lifecycle-check :value {:key "logs/a" :matches-and-filter? true :past-age? true :retagged-safe? true :exists? true}}
                 {:process 0 :type :ok :f :tag-lifecycle-check :value {:key "logs/b" :matches-and-filter? true :past-age? true :retagged-safe? false :exists? false}}])
          bad (mk-history
               [{:process 0 :type :ok :f :tag-lifecycle-check :value {:key "logs/a" :matches-and-filter? true :past-age? true :retagged-safe? true :exists? false}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {})))))))

(deftest pool-lifecycle-and-safety-checkers-test
  (testing "#7 pool-expansion verifies cross-pool union & zero duplicates"
    (let [chk (ec/pool-expansion-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "s1"}}
                 {:process 0 :type :ok :f :put :value {:key "k2" :sha256 "s2"}}
                 {:process 1 :type :ok :f :expansion-verify
                  :value {:listed-keys ["k1" "k2"] :pools-used [0 1] :read-results {"k1" "s1" "k2" "s2"}}}])
          dup (mk-history
               [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "s1"}}
                {:process 1 :type :ok :f :expansion-verify
                 :value {:listed-keys ["k1" "k1"] :pools-used [0 1] :read-results {"k1" "s1"}}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil dup {}))))))

  (testing "#8 pool-decommission rejects writes landing on decommissioning pool"
    (let [chk (ec/pool-decommission-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "s1" :landed-on-decommissioning-pool? false}}
                 {:process 1 :type :ok :f :decommission-verify :value {:source-remaining 0 :read-results {"k1" "s1"}}}])
          bad (mk-history
               [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "s1" :landed-on-decommissioning-pool? true}}
                {:process 1 :type :ok :f :decommission-verify :value {:source-remaining 0 :read-results {"k1" "s1"}}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#9 pool-rebalance verifies skew reduction & key preservation"
    (let [chk (ec/pool-rebalance-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "s1"}}
                 {:process 1 :type :ok :f :rebalance-verify
                  :value {:before-spread 12 :after-spread 2 :listed-keys ["k1"] :read-results {"k1" "s1"}}}])
          bad (mk-history
               [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "s1"}}
                {:process 1 :type :ok :f :rebalance-verify
                 :value {:before-spread 12 :after-spread 12 :listed-keys ["k1"] :read-results {"k1" "s1"}}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#10 decommission-safety catches delete resurrection and WORM stripping"
    (let [chk (ec/decommission-safety-checker)
          good (mk-history
                [{:process 0 :type :ok :f :decommission-safety-check
                  :value {:key "w1" :expected-sha "s1" :actual-sha "s1" :deleted? false :exists? true
                          :movement-observed? true
                          :worm-expected {:mode :compliance} :worm-actual {:mode :compliance}}}])
          resurrected (mk-history
                       [{:process 0 :type :ok :f :decommission-safety-check
                         :value {:key "d1" :deleted? true :exists? true}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil resurrected {}))))))

  (testing "#11 rebalance-safety catches source deletion before dest durable & bitrot propagation"
    (let [chk (ec/rebalance-safety-checker)
          good (mk-history
                [{:process 0 :type :ok :f :rebalance-safety-check
                  :value {:key "r1" :expected-sha "s1" :actual-sha "s1" :deleted? false :exists? true
                          :movement-observed? true :dest-durable-before-delete? true :duplicate-in-list? false}}])
          bad (mk-history
               [{:process 0 :type :ok :f :rebalance-safety-check
                 :value {:key "r1" :expected-sha "s1" :actual-sha "s1" :deleted? false :exists? true
                         :dest-durable-before-delete? false :duplicate-in-list? false}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {})))))))

(deftest security-tiering-tables-quota-migration-checkers-test
  (testing "#12 oidc rejects fail-open forged/expired/revoked tokens"
    (let [chk (ec/oidc-checker)
          good (mk-history [{:process 0 :type :ok :f :oidc-auth :value {:token-kind :forged :allowed? false}}
                            {:process 0 :type :ok :f :oidc-auth :value {:token-kind :valid-rotated-kid :allowed? true}}])
          bad (mk-history [{:process 0 :type :ok :f :oidc-auth :value {:token-kind :expired :allowed? true}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#13 notification detects missing event or blocked S3 data path"
    (let [chk (ec/notification-checker)
          good (mk-history [{:process 0 :type :ok :f :mutate-object :value {:event-id 1 :matches-filter? true :blocked-by-target-outage? false}}
                            {:process 1 :type :ok :f :notification-verify :value [1]}])
          bad (mk-history [{:process 0 :type :ok :f :mutate-object :value {:event-id 1 :matches-filter? true :blocked-by-target-outage? false}}
                           {:process 1 :type :ok :f :notification-verify :value []}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#14 audit detects broken hash chain and secret leaks"
    (let [chk (ec/audit-checker)
          good (mk-history [{:process 0 :type :ok :f :audited-op :value {:request-id "r1"}}
                            {:process 1 :type :ok :f :audit-verify :value {:recorded-ids ["r1"] :chain-valid? true :leaked-secrets []}}])
          leaked (mk-history [{:process 0 :type :ok :f :audited-op :value {:request-id "r1"}}
                              {:process 1 :type :ok :f :audit-verify :value {:recorded-ids ["r1"] :chain-valid? true :leaked-secrets ["secret-key"]}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil leaked {}))))))

  (testing "#15 tiering rejects removal of in-use tier"
    (let [chk (ec/tiering-checker)
          good (mk-history [{:process 0 :type :ok :f :tier-check :value {:tier "COLD-S3" :in-use? true :removed? false :stub-readable? true}}])
          bad (mk-history [{:process 0 :type :ok :f :tier-check :value {:tier "COLD-S3" :in-use? true :removed? true :stub-readable? false}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#16 tiered-restore rejects version rollback (#3074)"
    (let [chk (ec/tiered-restore-checker)
          good (mk-history [{:process 0 :type :ok :f :restore-check :value {:key "r1" :expected-sha "h1" :actual-sha "h1" :rolled-back-newer-version? false :stub-intact-after-ttl? true}}])
          bad (mk-history [{:process 0 :type :ok :f :restore-check :value {:key "r1" :expected-sha "h1" :actual-sha "h1" :rolled-back-newer-version? true :stub-intact-after-ttl? true}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "#17 s3-tables rejects double-commit on same versionToken"
    (let [chk (ec/s3-tables-checker)
          good (mk-history [{:process 0 :type :ok :f :table-cas-commit :value {:base-token "t0" :snapshot-id "s1"}}
                            {:process 1 :type :ok :f :table-cas-commit :value {:base-token "t1" :snapshot-id "s2"}}
                            {:process 2 :type :ok :f :table-verify :value {:snapshot-lineage ["s1" "s2"]}}])
          race (mk-history [{:process 0 :type :ok :f :table-cas-commit :value {:base-token "t0" :snapshot-id "s1"}}
                            {:process 1 :type :ok :f :table-cas-commit :value {:base-token "t0" :snapshot-id "s2"}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil race {}))))))

  (testing "#18 quota rejects over-limit HARD bucket and FIFO WORM eviction"
    (let [chk (ec/quota-checker)
          good (mk-history [{:process 0 :type :ok :f :quota-check :value {:bucket "b" :mode :hard :used-bytes 800 :limit-bytes 1000 :leaked-bytes 0 :worm-evicted? false :extract-error-code "InvalidRequest" :extract-partial-stored? false}}])
          over (mk-history [{:process 0 :type :ok :f :quota-check :value {:bucket "b" :mode :hard :used-bytes 1200 :limit-bytes 1000 :leaked-bytes 0 :worm-evicted? false}}])
          worm (mk-history [{:process 0 :type :ok :f :quota-check :value {:bucket "b" :mode :fifo :used-bytes 900 :limit-bytes 1000 :leaked-bytes 0 :worm-evicted? true}}])
          incomplete-body (mk-history [{:process 0 :type :ok :f :quota-check :value {:bucket "b" :mode :hard :used-bytes 30 :limit-bytes 1024 :leaked-bytes 0 :worm-evicted? false :extract-error-code "IncompleteBody" :extract-partial-stored? false}}])
          partial-stored (mk-history [{:process 0 :type :ok :f :quota-check :value {:bucket "b" :mode :hard :used-bytes 30 :limit-bytes 1024 :leaked-bytes 0 :worm-evicted? false :extract-error-code "InvalidRequest" :extract-partial-stored? true}}])]
      (is (= :unknown (:valid? (checker/check chk nil good {}))) "one stats snapshot alone is insufficient")
      (is (false? (:valid? (checker/check chk nil over {}))))
      (is (false? (:valid? (checker/check chk nil worm {}))))
      (is (false? (:valid? (checker/check chk nil incomplete-body {}))))
      (is (false? (:valid? (checker/check chk nil partial-stored {}))))))

  (testing "#19 on-demand-migration rejects tombstone resurrection and shadow clobber"
    (let [chk (ec/on-demand-migration-checker)
          good (mk-history [{:process 0 :type :ok :f :migration-check :value {:key "a" :state :local-overwrite :expected-sha "h2" :actual-sha "h2" :found? true}}
                            {:process 0 :type :ok :f :migration-check :value {:key "d" :state :tombstone :found? false}}])
          resurrected (mk-history [{:process 0 :type :ok :f :migration-check :value {:key "d" :state :tombstone :found? true}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil resurrected {})))))))

(deftest native-quota-and-oidc-probes-collect-real-evidence
  (testing "quota-check queries the V5 FULL view and detects over-limit usage"
    (let [opts {:nodes ["n1"] :bucket "q-bkt" :s3-port 9000}
          workload (ew/quota-workload opts)
          c (assoc (:client workload) :node "n1")]
      (with-redefs [admin/admin-request!
                    (fn [{:keys [path]}]
                      {:status 200 :body (if (= path (admin/quota-bucket-path "q-bkt"))
                                           "{\"name\":\"buckets/q-bkt/quota\",\"limitBytes\":\"4096\",\"mode\":\"HARD\",\"reservationProtocol\":1}"
                                           "{\"name\":\"buckets/q-bkt/quota\",\"limitBytes\":\"4096\",\"usageState\":\"MEASURED\",\"usedBytes\":\"8192\"}")})
                    s3/list-objects! (constantly [{:key "q-1" :size 8192}])]
        (let [op (client/invoke! c opts {:process 0 :type :invoke :f :quota-check})
              res (checker/check (:checker workload) opts (mk-history [op]) {})]
          (is (false? (:valid? res)))
          (is (= :quota-limit-exceeded (-> res :errors first :type)))))))

  (testing "oidc-auth rejects forged JWT acceptance (200) and accepts 401/403 denial"
    (let [opts {:nodes ["n1"] :bucket "oidc-bkt" :s3-port 9000}
          workload (ew/oidc-workload opts)
          c (assoc (:client workload) :node "n1")]
      (with-redefs [admin/admin-request! (constantly {:status 401 :body "unauthorized"})]
        (let [op (client/invoke! c opts {:process 0 :type :invoke :f :oidc-auth})]
          (is (true? (:valid? (checker/check (:checker workload) opts (mk-history [op]) {}))))))
      (with-redefs [admin/admin-request! (constantly {:status 200 :body "{\"valid\":true}"})]
        (let [op (client/invoke! c opts {:process 0 :type :invoke :f :oidc-auth})]
          (is (false? (:valid? (checker/check (:checker workload) opts (mk-history [op]) {})))))))))

(deftest embedded-webhook-sink-and-self-contained-enterprise-chaos-test
  (testing "embedded webhook sink parses S3 event payloads and injects 500 / slow faults"
    (let [ws (sink/start-sink! {:advertise-host "127.0.0.1" :slow-delay-ms 100})
          http (admin/make-http-client 2000)]
      (try
        (let [r1 (admin/admin-request!
                  {:http http :endpoint (str "http://127.0.0.1:" (:port ws))
                   :method "POST" :path "/webhook"
                   :body "{\"Records\":[{\"s3\":{\"object\":{\"key\":\"uploads%2Fev-2.json\"}}}]}"})]
          (is (= 200 (:status r1)))
          (is (= #{"uploads/ev-2.json"} (sink/delivered-keys ws))))
        (sink/set-mode! ws :error-500)
        (let [r2 (admin/admin-request!
                  {:http http :endpoint (str "http://127.0.0.1:" (:port ws))
                   :method "POST" :path "/webhook"
                   :body "{\"Records\":[{\"s3\":{\"object\":{\"key\":\"uploads%2Fev-4.json\"}}}]}"})]
          (is (= 500 (:status r2)))
          (is (not (contains? (sink/delivered-keys ws) "uploads/ev-4.json"))))
        (sink/set-mode! ws :blackhole-slow)
        (let [r3 (admin/admin-request!
                  {:http http :endpoint (str "http://127.0.0.1:" (:port ws))
                   :method "POST" :path "/webhook" :body "{}"})]
          (is (= 503 (:status r3))))
        (finally
          (admin/close-http-client! http)
          (sink/stop-sink! ws)))))

  (testing "self-contained notification-verify reads embedded sink and passes notification-checker"
    (let [ws (sink/start-sink! {:advertise-host "127.0.0.1"})
          opts {:nodes ["n1"] :bucket "notify-bkt" :s3-port 9000}
          workload (ew/notification-workload opts)
          c (assoc (:client workload) :node "n1")]
      (try
        (swap! (:state c) assoc
               :notification-configured? true
               :webhook-sink ws
               :puts {"uploads/ev-2.json" {:event-id 2 :matches-filter? true}})
        (swap! (:events ws) conj "uploads/ev-2.json")
        (let [mut {:process 0 :type :ok :f :mutate-object
                   :value {:event-id 2 :matches-filter? true :blocked-by-target-outage? false}}
              ver (client/invoke! c opts {:process 0 :type :invoke :f :notification-verify})]
          (is (= [2] (:value ver)))
          (is (true? (:valid? (checker/check (:checker workload) opts (mk-history [mut ver]) {})))))
        (finally
          (sink/stop-sink! ws)))))

  (testing "self-contained lifecycle-expiration & lifecycle-tag checks enforce anti-vacuous evidence and clock-jump safety"
    (let [exp-chk (ec/lifecycle-expiration-checker)
          tag-chk (ec/lifecycle-tag-checker)
          ;; Unelapsed 0-day run where nothing expired -> :unknown (never vacuous true)
          exp-unelapsed (mk-history [{:process 0 :type :ok :f :lifecycle-check
                                      :value {:checks [{:key "exp/worm-0" :worm-locked? true :age-days 0 :expiry-days 1 :exists? true}
                                                       {:key "exp/plain-1" :worm-locked? false :age-days 0 :expiry-days 1 :exists? true}]}}])
          ;; Clock-jump or elapsed day where plain object expired while WORM survived -> true
          exp-good (mk-history [{:process 0 :type :ok :f :lifecycle-check
                                 :value {:checks [{:key "exp/worm-0" :worm-locked? true :age-days 0 :max-age-days 45 :expiry-days 1 :exists? true}
                                                  {:key "exp/plain-1" :worm-locked? false :age-days 0 :max-age-days 45 :expiry-days 1 :exists? false}]}}])
          ;; Premature expiration when max-age-days < expiry-days -> false
          exp-premature (mk-history [{:process 0 :type :ok :f :lifecycle-check
                                      :value {:checks [{:key "exp/plain-1" :worm-locked? false :age-days 0 :max-age-days 0 :expiry-days 1 :exists? false}]}}])
          exp-worm-lost (mk-history [{:process 0 :type :ok :f :lifecycle-check
                                      :value {:checks [{:key "exp/worm-0" :worm-locked? true :age-days 0 :expiry-days 1 :exists? false}]}}])
          tag-unelapsed (mk-history [{:process 0 :type :ok :f :tag-lifecycle-check
                                      :value {:checks [{:key "logs/tag-1" :matches-and-filter? true :past-age? false :may-expire? false :retagged-safe? false :exists? true}]}}])
          tag-good (mk-history [{:process 0 :type :ok :f :tag-lifecycle-check
                                 :value {:checks [{:key "logs/tag-1" :matches-and-filter? true :past-age? false :may-expire? true :retagged-safe? false :exists? false}
                                                  {:key "logs/tag-2" :matches-and-filter? true :past-age? false :may-expire? true :retagged-safe? true :exists? true}]}}])
          tag-toctou (mk-history [{:process 0 :type :ok :f :tag-lifecycle-check
                                   :value {:checks [{:key "logs/tag-1" :matches-and-filter? true :past-age? false :retagged-safe? true :exists? false}]}}])]
      (is (= :unknown (:valid? (checker/check exp-chk nil exp-unelapsed {}))))
      (is (true? (:valid? (checker/check exp-chk nil exp-good {}))))
      (is (false? (:valid? (checker/check exp-chk nil exp-premature {}))))
      (is (false? (:valid? (checker/check exp-chk nil exp-worm-lost {}))))
      (is (= :unknown (:valid? (checker/check tag-chk nil tag-unelapsed {}))))
      (is (true? (:valid? (checker/check tag-chk nil tag-good {}))))
      (is (false? (:valid? (checker/check tag-chk nil tag-toctou {}))))))

  (testing "bucket-replication-checker and notification-checker reject empty write histories and validate delete markers"
    (let [chk (ec/bucket-replication-checker)
          nchk (ec/notification-checker)
          empty-repl (mk-history [{:process 1 :type :ok :f :target-snapshot :value {}}])
          empty-notif (mk-history [{:process 1 :type :ok :f :notification-verify :value []}])
          ok-hist (mk-history [{:process 0 :type :ok :f :source-put :value {:key "prod/a" :generation 1 :sha256 "h1" :matches-rule? true}}
                               {:process 0 :type :ok :f :source-delete-marker :value {:key "prod/a" :matches-rule? true}}
                               {:process 1 :type :ok :f :target-snapshot :value {"prod/a" {:delete-marker? true :status :replica}}}])
          missing-dm (mk-history [{:process 0 :type :ok :f :source-delete-marker :value {:key "prod/a" :matches-rule? true}}
                                  {:process 1 :type :ok :f :target-snapshot :value {"prod/a" {:delete-marker? false :status :replica}}}])
          reload-churn-ok (mk-history [{:process 0 :type :ok :f :source-put :value {:key "prod/a" :generation 1 :sha256 "h1" :matches-rule? true}}
                                       {:process 1 :type :ok :f :reload-replication-config :value {:rule-id "jepsen-repl-churn" :priority 2 :reloaded? true}}
                                       {:process 0 :type :ok :f :source-delete-marker :value {:key "prod/a" :matches-rule? true}}
                                       {:process 0 :type :ok :f :source-delete-marker :value {:key "prod/a" :matches-rule? true}}
                                       {:process 1 :type :ok :f :target-snapshot :in-flight 0 :config-reloads 1
                                        :value {"prod/a" {:delete-marker? true :status :replica}}}])
          reload-leaked (assoc-in (vec reload-churn-ok) [4 :in-flight] 2)
          reload-unobserved (update (vec reload-churn-ok) 4 dissoc :in-flight)]
      (is (= :unknown (:valid? (checker/check chk nil empty-repl {}))))
      (is (= :unknown (:valid? (checker/check nchk nil empty-notif {}))))
      (is (true? (:valid? (checker/check chk nil ok-hist {}))))
      (is (false? (:valid? (checker/check chk nil missing-dm {}))))
      (is (true? (:valid? (checker/check chk nil reload-churn-ok {}))))
      (is (= :replication-in-flight-nonzero
             (-> (checker/check chk nil (mk-history reload-leaked) {}) :errors first :type)))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history reload-unobserved) {}))))))

  (testing "EnterpriseS3Client setup! and teardown! execute once across concurrent workers"
    (let [opts {:nodes ["n1"] :bucket "once-bkt" :s3-port 9000}
          workload (ew/notification-workload opts)
          c1 (:client workload)
          c2 (:client workload)
          setup-calls (atom 0)
          stop-calls (atom 0)]
      (with-redefs [s3/make-client (constantly :c)
                    s3/close-client! (constantly nil)
                    s3/ensure-bucket! (fn [& _] (swap! setup-calls inc))
                    s3/put-bucket-notification-webhook! (constantly :ok)
                    admin/make-http-client (constantly :h)
                    admin/close-http-client! (constantly nil)
                    admin/set-webhook-notification-target! (constantly {:status 200 :historical? true :body "{}"})
                    admin/list-notification-arns! (constantly {:status 200 :body "[\"arn:rustfs:sqs::jepsen:webhook\"]"})
                    admin/remove-webhook-notification-target! (constantly {:status 200 :body "{}"})
                    sink/start-sink! (constantly {:url "http://control:12345/webhook" :mode (atom :healthy)})
                    sink/stop-sink! (fn [_] (swap! stop-calls inc))]
        (client/setup! c1 opts)
        (client/setup! c2 opts)
        (is (= 1 @setup-calls))
        (client/teardown! c1 opts)
        (client/teardown! c2 opts)
        (is (= 1 @stop-calls)))))

  (testing "quota-workload retries q-seed PUT during setup and warms up :put q-seed before :copy"
    (let [opts {:nodes ["n1"] :bucket "q-bkt" :s3-port 9000 :quota-limit-bytes 4096}
          wl (ew/quota-workload opts)
          attempts (atom 0)
          seeded (atom [])]
      (with-redefs [s3/make-client (constantly :c)
                    s3/close-client! (constantly nil)
                    s3/ensure-bucket! (constantly :ok)
                    s3/put-object! (fn [_ b k body & _]
                                     (if (< (swap! attempts inc) 3)
                                       (throw (RuntimeException. "transient startup jitter"))
                                       (do (swap! seeded conj [b k (count body)])
                                           {:etag "e" :sha256 "s"})))
                    admin/make-http-client (constantly :h)
                    admin/close-http-client! (constantly nil)
                    admin/set-bucket-quota! (constantly {:status 200 :body "{}"})]
        (client/setup! (:client wl) opts)
        (is (= 3 @attempts))
        (is (= [["q-bkt" "q-seed" 64]] @seeded))))

    (let [opts {:workload :quota :topology :1x4 :host-template "n%d" :pools 1
                :nodes ["n1"] :concurrency 1 :rate 100 :time-limit 0 :faults #{} :bucket "q-bkt"
                :s3-port 9000 :access-key "k" :secret-key "s"}
          test (core/rustfs-test opts)
          complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 10000000)))
          events (gtest/simulate test (gen/context test) (:generator test) complete)
          invokes (vec (gtest/invocations events))
          put-seed-idx (first (keep-indexed (fn [i op]
                                              (when (and (= :put (:f op))
                                                         (= "q-seed" (get-in op [:value :key])))
                                                i))
                                            invokes))
          copy-seed-idx (first (keep-indexed (fn [i op]
                                               (when (and (= :copy (:f op))
                                                          (= "q-seed" (get-in op [:value :src-key])))
                                                 i))
                                             invokes))]
      (is (number? put-seed-idx))
      (is (number? copy-seed-idx))
      (is (< put-seed-idx copy-seed-idx)))))

(defn- quota-http-503 [code cause]
  (let [response (-> (software.amazon.awssdk.http.SdkHttpResponse/builder)
                     (.statusCode 503) (.putHeader "x-rustfs-error-cause" cause) .build)
        details (-> (software.amazon.awssdk.awscore.exception.AwsErrorDetails/builder)
                    (.errorCode code) (.sdkHttpResponse response) .build)]
    (-> (software.amazon.awssdk.services.s3.model.S3Exception/builder)
        (.statusCode 503) (.awsErrorDetails details) (.message "Service unavailable") .build)))

(defn- run-quota-fixture [scenario]
  (let [nodes (if (= :four scenario) ["n1" "n2" "n3" "n4"] ["n1" "n2"])
        opts {:nodes nodes :bucket "q" :s3-port 9000 :quota-wait-ms 0 :quota-reclaim-wait-ms 100 :quota-retry-interval-ms 10}
        {:keys [client checker]} (ew/quota-workload opts)
        c (assoc client :node "n1")
        inventory (atom {"q" {"q-seed" 64 "q-1" 1728} "q-burst" {} "q-control" {}})
        sent (atom [])
        cold? (atom (= :cold scenario))
        recovered? (atom false)
        put! (fn [conn bucket k v]
               (when (re-matches #"q-burst-\d+" k)
                 (swap! sent conj [bucket conn k (count v)])
                 (Thread/sleep 30))
               (when (and (= k "q-release") (= :release-unavailable scenario))
                 (throw (ex-info "outage" {:status 503 :message "Service unavailable"})))
               (when (or (and (= k "q-release") (= :release-refused scenario))
                         (and (= k "q-refill") (= :refill-refused scenario))
                         (and (or (and (= k "q-release") (= :release-recovered scenario))
                                  (and (= k "q-refill") (= :refill-recovered scenario)))
                              (compare-and-set! recovered? false true)))
                 (throw (ex-info "refused" {:status 400 :message "Bucket quota exceeded"})))
               (when (and (= bucket "q-burst") (= k "q-ready") (compare-and-set! cold? true false))
                 (throw (quota-http-503 "SlowDown" "storage_slowdown")))
               (when (and (= bucket "q-burst") (not= k "q-ready") (= :slowdown scenario))
                 (throw (quota-http-503 "SlowDown" "storage_slowdown")))
               (when (and (= k "q-burst-0")
                          (or (and (= bucket "q-burst") (= :burst-timeout scenario))
                              (= :both-timeout scenario)))
                 (throw (quota-http-503 "ServiceUnavailable" "namespace_lock_timeout")))
               (swap! inventory assoc-in [bucket k] (count v)))
        invoke (fn [node f]
                 (client/invoke! (assoc c :node node) opts {:process 0 :type :invoke :f f}))
        run (fn [ops] (checker/check checker opts (mk-history ops) {}))
        classify s3/classify-exception]
    (swap! (:state c) assoc :quota-limit-bytes 4096 :burst-limit-bytes 4096)
    (with-redefs [s3/put-object! put!
                  s3/make-client :endpoint s3/close-client! (constantly nil)
                  s3/classify-exception #(or (ex-data %) (classify %))
                  s3/list-objects! (fn [_ bucket] (mapv (fn [[k size]] {:key k :size size}) (get @inventory bucket)))
                  s3/delete-object! (fn [_ bucket k] (swap! inventory update bucket dissoc k))
                  admin/admin-request!
                  (fn [{:keys [path]}]
                    (let [bucket (nth (clojure.string/split path #"/") 5)]
                      {:status 200
                       :body (if (= bucket "q-control")
                               "{\"name\":\"buckets/q-control/quota\",\"mode\":\"UNLIMITED\"}"
                               (format "{\"name\":\"buckets/%s/quota\",\"reservationProtocol\":1,\"limitBytes\":\"4096\",\"mode\":\"HARD\"}" bucket))}))
                  admin/get-bucket-quota-stats!
                  (fn [{:keys [bucket]}]
                    {:status 200 :body (format "{\"name\":\"buckets/%s/quota\",\"limitBytes\":\"4096\",%s}"
                                               bucket (if (and (= scenario :unmeasured) (= bucket "q-burst"))
                                                        "\"usageState\":\"UNKNOWN\""
                                                        (format "\"usageState\":\"MEASURED\",\"usedBytes\":\"%s\""
                                                                (reduce + 0 (vals (get @inventory bucket))))))})]
      (let [ops (vec (concat [(invoke "n1" :quota-release) (invoke "n2" :quota-concurrency)]
                             (mapv #(invoke % :quota-check) nodes)
                             (mapv #(invoke % :quota-burst-check) nodes)
                             [(invoke "n1" :quota-control)]
                             (mapv #(invoke % :quota-control-check) nodes)))]
        {:ops ops :sent @sent :inventory @inventory :run run :result (run ops)}))))

(deftest quota-reservation-deletes-and-quiet-burst
  (let [{:keys [ops inventory run result]} (run-quota-fixture :normal)]
    (is (true? (:valid? result)) (pr-str result))
    (is (= {"q-refill" 3072} (get inventory "q")))
    (is (= 576 (reduce + (vals (get inventory "q-burst")))))
    (is (true? (get-in ops [0 :value :empty-after-delete?])))
    (doseq [h [(pop ops) (assoc ops 3 (nth ops 2)) (assoc-in ops [2 :type] :fail)
               (assoc-in ops [1 :value :outcomes 0 :outcome] :unavailable)
               (assoc-in ops [2 :value :protocol] 2)
               (assoc-in ops [3 :value :protocol] nil)
               (assoc-in ops [3 :value :stats-status] 503)
               (assoc-in ops [2 :value :config-status] 503)
               (assoc-in ops [3 :value :stats-bucket] "another")
               (assoc-in ops [2 :value :config-limit-bytes] 1024)
               (assoc-in ops [3 :value :reported-used-bytes] nil)
               (assoc-in ops [5 :value :protocol] 2)
               (assoc-in ops [4 :value :bucket] "q")
               (assoc-in ops [1 :value :bucket] "q")
               (assoc-in ops [1 :value :initially-empty?] false)
               (conj ops (assoc (last ops) :type :fail))
               (assoc-in ops [0 :value :empty-after-delete?] false)
               (update-in ops [1 :value :outcomes]
                          #(mapv (fn [v i] (assoc v :start (* 2 i) :end (inc (* 2 i)))) % (range)))]]
      (is (= :unknown (:valid? (run h))) (pr-str (run h))))
    (doseq [[path value expected]
            [[[1 :value :outcomes 2] (assoc (get-in ops [1 :value :outcomes 2])
                                             :outcome :quota-exceeded :status 400 :code "QuotaExceeded")
              :quota-burst-refused-below-limit]
             [[2 :value :reported-used-bytes] 4096 :quota-usage-did-not-converge]
             [[3 :value :objects] {} :quota-final-inventory-mismatch]
             [[4 :value :objects] {} :quota-final-inventory-mismatch]]]
      (let [result (run (assoc-in ops path value))]
        (is (false? (:valid? result)))
        (is (some #(= expected (:type %)) (:errors result)))))))

(deftest quota-retains-initial-denial-and-checks-recount
  (doseq [[scenario stage] [[:release-recovered :after-cleanup] [:refill-recovered :after-delete]]]
    (let [{:keys [result]} (run-quota-fixture scenario)
          phase (get-in result [:delete-credit stage])]
      (is (= (= :after-cleanup stage) (:valid? result)) (pr-str result))
      (when (= :after-delete stage)
        (is (= :quota-delete-credit-delayed (get-in result [:errors 0 :type]))))
      (is (= :denied (:immediate phase)))
      (is (= 1 (:denial-count phase)))
      (is (= 2 (:attempt-count phase)))
      (is (= :admitted (:terminal phase)))))
  (let [{:keys [result run ops]} (run-quota-fixture :refill-refused)]
    (is (false? (:valid? result)))
    (is (true? (get-in result [:concurrent-puts :valid?])))
    (is (= :quota-delete-did-not-free-bytes (get-in result [:delete-credit :errors 0 :type])))
    (is (= :denied (get-in result [:delete-credit :after-delete :terminal])))
    (is (<= 2 (get-in result [:delete-credit :after-delete :elapsed-ms])))
    (doseq [h [(assoc-in ops [0 :value :second-put-retries] [])
               (assoc-in ops [0 :value :second-put-retries 0 :empty-before?] false)
               (assoc-in ops [0 :value :second-put-retries 0 :key] "wrong")
               (assoc-in ops [0 :value :second-put-retries 0 :status] 503)]]
      (is (false? (:valid? (run h))))
      (is (= :unknown (get-in (run h) [:delete-credit :after-delete :terminal])))))
  (let [{:keys [result ops]} (run-quota-fixture :release-unavailable)]
    (is (= :unknown (get-in result [:delete-credit :valid?])))
    (is (empty? (get-in ops [0 :value :first-put-retries])))))

(deftest quota-fenced-refill-and-deadline
  (let [{:keys [ops run result]} (run-quota-fixture :four)
        refill (get-in ops [0 :value :second-put])
        delayed (assoc refill :outcome :quota-exceeded :status 400 :code "InvalidRequest"
                       :message "Bucket quota exceeded")
        later (-> refill (update :start + 10000000) (update :end + 10000000))
        history (-> ops (assoc-in [0 :value :second-put] delayed)
                    (assoc-in [0 :value :second-put-retries] [later]))
        verdict (run history)]
    (is (= 4 (count (get-in result [:delete-credit :empty-list-endpoints]))))
    (is (false? (:valid? verdict)))
    (is (= :quota-delete-credit-delayed (get-in verdict [:errors 0 :type])))
    (is (= "http://n1:9000" (get-in verdict [:errors 0 :endpoint])))
    (is (= :admitted (get-in verdict [:delete-credit :after-delete :terminal])))
    (is (true? (:released? verdict)))
    (doseq [bad [(update-in history [0 :value :post-delete-lists] pop)
                 (assoc-in history [0 :value :post-delete-lists 3] (get-in history [0 :value :post-delete-lists 2]))
                 (assoc-in history [0 :value :post-delete-lists 0 :objects] {"q-release" 3072})
                 (assoc-in history [0 :value :post-delete-lists 1 :end] (inc (:start delayed)))
                 (assoc-in history [0 :value :post-delete-lists 2 :endpoint] "http://unknown:9000")
                 (assoc-in history [0 :value :second-put :endpoint] "http://n2:9000")
                 (assoc-in history [0 :value :delete :outcome] :unavailable)]]
      (is (= :unknown (:valid? (run bad)))))
    (let [late (run (assoc-in ops [0 :value :second-put :end] (+ (:start refill) 100000001)))]
      (is (= :unknown (:valid? late)))
      (is (= :late-admission (get-in late [:delete-credit :after-delete :terminal]))))
    (is (false? (:valid? (run (update-in history [0 :value :second-put-retries 0 :end] + 100000000)))))))

(deftest quota-kill-requires-a-real-outage-and-in-window-mutation
  (let [opts {:nodes ["n1" "n2"] :bucket "q" :s3-port 9000 :faults #{:kill} :quota-reclaim-wait-ms 100}
        {:keys [ops]} (run-quota-fixture :normal)
        event (fn [f v] {:type :info :process :nemesis :f f :value v})
        invoke {:process 1 :type :invoke :f :put}
        ok (assoc invoke :type :ok)
        kill (event :kill {"n1" :killed})
        start (event :start {"n1" :started "n2" :started})
        ready (event :wait-cluster-ready :all-nodes-ready)
        run (fn [prefix] (checker/check (ec/quota-checker) opts (mk-history (concat prefix ops)) {}))
        r (run [(event :kill :one) kill invoke ok (event :start :all) start ready])]
    (is (true? (:valid? r)) (pr-str r))
    (is (= 1 (get-in r [:kill-evidence :writes-while-down])))
    (doseq [events [[] [(event :kill :one) invoke ok start ready] [kill invoke ok ready]
                    [kill invoke ok start] [kill invoke ok (event :start {"n2" :started}) ready]
                    [invoke kill ok start ready] [kill invoke (event :start :all) ok start ready]
                    [kill invoke (assoc ok :type :fail) start ready] [kill start invoke ok ready]]]
      (is (= :unknown (:valid? (run events)))))))

(deftest quota-independent-issue-verdicts
  (let [verdicts (fn [r] [(get-in r [:delete-credit :valid?]) (get-in r [:concurrent-puts :valid?])])
        {:keys [ops inventory run result]} (run-quota-fixture :release-refused)]
    (is (false? (:valid? result)))
    (is (= [false true] (verdicts result)))
    (is (= 9 (count (get inventory "q-burst"))))
    (is (= [false :unknown] (verdicts (run (pop ops)))))
    (is (= [:unknown true] (verdicts (run (subvec ops 1)))))
    (is (= [false false] (verdicts (run (update-in ops [1 :value :outcomes 0]
                                                  assoc :outcome :lock-timeout :status 503
                                                  :error-cause "namespace_lock_timeout")))))
    (is (= [true false] (verdicts (:result (run-quota-fixture :burst-timeout)))))))

(deftest quota-burst-readiness-and-diagnostics
  (let [{:keys [ops result inventory]} (run-quota-fixture :unmeasured)]
    (is (true? (get-in result [:delete-credit :valid?])))
    (is (= :unknown (get-in result [:concurrent-puts :valid?])))
    (is (some #{:unverified-burst-baseline} (get-in result [:concurrent-puts :missing-evidence])))
    (is (= :quota-unmeasured (get-in ops [1 :value :baseline :reason])))
    (is (nil? (get-in ops [1 :value :outcomes])))
    (is (empty? (get inventory "q-burst"))))
  (let [{:keys [ops run result]} (run-quota-fixture :slowdown)
        admission (:concurrent-puts result)]
    (is (true? (:baseline-ready? admission)))
    (is (true? (:concurrent? result)))
    (is (= :unknown (:valid? admission)))
    (is (= [:indeterminate-burst-writes] (:missing-evidence admission)))
    (is (= {:unavailable 8} (:outcome-counts admission)))
    (is (= {503 8} (:status-counts admission)))
    (is (= {"SlowDown" 8} (:error-code-counts admission)))
    (is (= {"storage_slowdown" 8}
           (get-in (run (update-in ops [1 :value :outcomes]
                                   #(mapv (fn [m] (assoc m :error-cause "storage_slowdown")) %)))
                   [:concurrent-puts :error-cause-counts]))))
  (let [{:keys [ops run]} (run-quota-fixture :normal)]
    (doseq [path [[:endpoint] [:config-status] [:mode] [:bucket] [:reported-used-bytes] [:objects]]]
      (let [history (assoc-in ops (into [1 :value :baseline] path) nil)]
        (is (= :unknown (get-in (run history) [:concurrent-puts :valid?]))))))
  (let [{:keys [ops run]} (run-quota-fixture :release-refused)]
    (is (true? (get-in ops [0 :value :empty-after-cleanup?])))
    (is (nil? (get-in ops [0 :value :empty-after-delete?])))
    (is (= :unknown (get-in (run (assoc-in ops [0 :value :empty-after-cleanup?] false))
                             [:delete-credit :valid?])))
    (is (= :unknown (get-in (run (assoc-in ops [0 :value :first-put :status] 503))
                             [:delete-credit :valid?])))
    (is (= :unknown (get-in (run (assoc-in ops [2 :value :protocol] 2))
                             [:delete-credit :valid?])))
    (is (= :unknown (get-in (run (assoc-in ops [0 :value :first-put :size] 4097))
                             [:delete-credit :valid?])))))

(deftest quota-lock-timeout-requires-specific-evidence
  (let [probe (fn [cause]
                (with-redefs [s3/put-object! (fn [& _] (throw (quota-http-503 "ServiceUnavailable" cause)))]
                  (#'ew/quota-put :c "q" "k" 64)))]
    (is (= :lock-timeout (:outcome (probe "namespace_lock_timeout"))))
    (is (= :unavailable (:outcome (probe "scanner_pending"))))))

(deftest quota-burst-control-comparison
  (let [{:keys [result ops run]} (run-quota-fixture :burst-timeout)]
    (is (true? (get-in result [:unlimited-control :valid?])))
    (is (= :quota-only-namespace-lock-timeout (get-in result [:concurrent-puts :errors 0 :type])))
    (doseq [h [(pop ops)
               (update-in ops [6 :value :baseline] dissoc :config-limit-bytes)
               (assoc-in ops [7 :value :config-limit-bytes] 4096)
               (assoc-in ops [4 :value :protocol] 2)
               (assoc-in ops [1 :value :seeded-objects] {})
               (update-in ops [1 :value :outcomes 0] assoc :start 0 :end 1)
               (assoc-in ops [6 :value :outcomes 0 :endpoint] "http://n2:9000")
               (assoc-in ops [1 :value :outcomes 0 :error-cause] "storage_slowdown")]]
      (is (= :unknown (get-in (run h) [:concurrent-puts :valid?])))))
  (let [r (:result (run-quota-fixture :both-timeout))]
    (is (= :unknown (:valid? r)))
    (is (= :unknown (get-in r [:unlimited-control :valid?])))
    (is (= :unknown (get-in r [:concurrent-puts :valid?]))))
  (let [{:keys [result sent]} (run-quota-fixture :four)]
    (is (true? (:valid? result)) (pr-str result))
    (is (= 16 (count sent)))
    (is (= (frequencies (for [bucket ["q-control" "q-burst"] i (range 8)]
                          [bucket (str "http://n" (inc (mod i 4)) ":9000") (str "q-burst-" i) 64]))
           (frequencies sent)))
    (is (= 4 (:verified-endpoints result))))
  (let [{:keys [ops result sent]} (run-quota-fixture :cold)]
    (is (true? (:valid? result)) (pr-str result))
    (is (= 16 (count sent)))
    (is (= ["storage_slowdown" nil] (mapv :error-cause (get-in ops [1 :value :warmup-attempts]))))))

(deftest quota-v1-wire-evidence-per-endpoint
  (let [opts {:nodes ["n1" "n2"] :bucket "q" :s3-port 9100 :quota-wait-ms 0}
        c (:client (ew/quota-workload opts))
        requests (atom [])
        response (fn [{:keys [method path endpoint] :as request}]
                   (swap! requests conj request)
                   (let [bucket (nth (clojure.string/split path #"/") 5)]
                     {:status 200
                      :body (format "{\"name\":\"buckets/%s/quota\",\"mode\":\"HARD\",\"etag\":\"\\\"r1\\\"\",\"reloadState\":\"COMPLETE\",\"limitBytes\":\"4096\",\"reservationProtocol\":1,%s}"
                                    bucket (if (= "http://n2:9100" endpoint)
                                             "\"usageState\":\"UNKNOWN\"" "\"usageState\":\"MEASURED\",\"usedBytes\":\"0\""))}))
        invoke (fn [node]
                 (:value (client/invoke! (assoc c :node node) opts {:type :invoke :f :quota-check})))]
    (with-redefs [s3/make-client (constantly :c) s3/close-client! (constantly nil)
                  admin/make-http-client (constantly :h) admin/close-http-client! (constantly nil)
                  s3/ensure-bucket! (constantly nil) s3/list-objects! (constantly [])
                  s3/put-object! (constantly {}) admin/admin-request! response]
      (client/setup! c opts)
      (with-redefs [s3/put-object! (fn [& _] (throw (ex-info "outage" {:status 503 :message "quota service exceeded timeout"})))
                    s3/classify-exception ex-data]
        (is (= :unavailable (:outcome (#'ew/quota-put :c "q" "k" 4)))))
      (let [writes (filter #(= "PATCH" (:method %)) @requests)]
        (is (= #{"/rustfs/admin/v5/buckets/q/quota?updateMask=limitBytes%2CreservationProtocol"
                 "/rustfs/admin/v5/buckets/q-burst/quota?updateMask=limitBytes%2CreservationProtocol"}
               (set (map :path writes))))
        (is (every? #(== 1 (get (admin/parse-json-body %) "reservationProtocol")) writes)))
      (let [measured (invoke "n1") unknown (invoke "n2")]
        (is (admin/quota-evidence? "q" 1 4096 measured))
        (is (= 0 (:reported-used-bytes measured)))
        (is (= 200 (:stats-status unknown)))
        (is (nil? (:reported-used-bytes unknown)))
        (is (= :quota-unmeasured (:reason unknown)))
        (is (= ["http://n2:9100" "http://n2:9100"] (mapv :endpoint (take-last 2 @requests))))))))
