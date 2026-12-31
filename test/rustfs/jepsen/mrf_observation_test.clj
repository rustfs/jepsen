(ns rustfs.jepsen.mrf-observation-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-workloads :as sw]))

(defn- row [n kind]
  {"nodeId" (str "opaque-" n) "host" (str "http://n" n ":9000") "state" "ok"
   "reply" (if (= :summary kind)
             {"result" "summary" "summary" {"checkpointReadable" true
                                             "activeResponsibilityCount" 0 "bestEffortQueueDepth" 0}}
             {"result" "list" "snapshot" {"responsibilities" []}})})

(defn- page [kind]
  (cond-> {"expectedNodes" 2 "pageComplete" true "topologyFingerprint" "cluster"
           "nodes" [(row 1 kind) (row 2 kind)]}
    (= :summary kind) (assoc "pending_count" 0 "recreate_failed_loops" 0
                             "scanner_heal_executed" 1 "read_repair_executed" 1)))

(defn- run-mrf [summary listing & [next-pages overrides]]
  (let [{:keys [client checker]} (sw/scanner-mrf-discharge-workload {:bucket "fixture"})
        client (assoc client :node "n1" :state (atom {:valid-child {:key "k" :sha256 "ok"}}))
        test (merge {:nodes ["n1" "n2"] :s3-port 9000 :mrf-wait-ms 0} overrides)
        routes (merge {(:mrf-status admin/paths) summary
                       (:mrf-responsibilities admin/paths) listing} next-pages)]
    (with-redefs [admin/admin-request! (fn [{:keys [path]}]
                                        (if-let [doc (get routes path)]
                                          {:status 200 :body (metrics/->json (if (fn? doc) (doc) doc))}
                                          {:status 503 :body "{}"}))
                  admin/background-heal-status! (constantly {:status 503 :body "{}"})
                  s3/get-object! (constantly {:sha256 "ok"})
                  sw/count-stranded-backups! (constantly 0)]
      (let [op (client/invoke! client test {:process 0 :type :invoke :f :scanner-mrf-verify})]
        (checker/check checker test [op] {})))))

(deftest mrf-discharge-after-rejoin-11068
  (let [nodes {:nodes ["n1" "n2" "n3" "n4"]}
        ;; The first three peers drained. Only the second summary page can
        ;; witness the durable work owned by n4. The legacy list is empty.
        first-page (assoc (page :summary) "expectedNodes" 4 "nextCursor" "last"
                          "nodes" (mapv #(row % :summary) [1 2 3]))
        listing (assoc (page :listing) "expectedNodes" 4 "nodes" (mapv #(row % :listing) [1 2 3 4]))
        last-page (fn [active executed]
                    (-> (page :summary)
                        (assoc "expectedNodes" 4 "pending_count" active
                               "scanner_heal_executed" executed "read_repair_executed" executed
                               "nodes" [(row 4 :summary)])
                        (assoc-in ["nodes" 0 "reply" "summary" "activeResponsibilityCount"] active)))
        tail-path (str (:mrf-status admin/paths) "?cursor=last")
        verify #(run-mrf first-page listing {tail-path %} nodes)]
    (testing "scanner activity and empty siblings do not discharge the final peer"
      (doseq [[active executed] [[1332 180] [1312 360] [1 540]]]
        (let [result (verify (last-page active executed))]
          (is (false? (:valid? result)))
          (is (= [{:type :undischarged-mrf-loop :pending (bigdec active)}] (:errors result))))))
    (testing "a missing or timed-out owner cannot prove convergence"
      (is (= :unknown (:valid? (verify nil))))
      (is (= :unknown (:valid? (verify (-> (last-page 0 720)
                                          (assoc "pageComplete" false)
                                          (dissoc "pending_count" "scanner_heal_executed" "read_repair_executed" "recreate_failed_loops")
                                          (assoc-in ["nodes" 0 "state"] "timed_out")
                                          (update-in ["nodes" 0] dissoc "reply")))))))
    (testing "poll again until the final owner has cleared its durable repairs"
      (let [polls (atom 0)
            final-owner #(if (= 1 (swap! polls inc)) (last-page 1332 180) (last-page 0 360))
            result (run-mrf first-page listing {tail-path final-owner} (assoc nodes :mrf-wait-ms 5000))]
        (is (true? (:valid? result)))
        (is (= 2 @polls))))))

(deftest mrf-cluster-coverage
  (let [s (page :summary) l (page :listing)
        timeout (-> s (assoc "pageComplete" false) (assoc-in ["nodes" 1 "state"] "timed_out")
                    (update-in ["nodes" 1] dissoc "reply"))
        unreadable (-> l (assoc "pageComplete" false)
                       (assoc-in ["nodes" 1 "state"] "error")
                       (assoc-in ["nodes" 1 "reply"] {"result" "error" "code" "checkpoint_unreadable"}))]
    (is (true? (:valid? (run-mrf s l))))
    (is (nil? (admin/extract-mrf-checkpoint-readable timeout)))
    (is (false? (admin/extract-mrf-checkpoint-readable unreadable)))
    (is (false? (:valid? (run-mrf timeout unreadable))))
    (is (false? (:valid? (run-mrf (assoc-in s ["nodes" 1 "reply" "summary" "checkpointReadable"] false) nil))))
    (is (false? (:valid? (run-mrf (assoc s "durableAdmissionFailures" 0)
                                  (assoc l "durableAdmissionFailures" 1)))))
    (doseq [[summary listing] [[s nil] [timeout l] [(assoc timeout "read_repair_executed" 0) l]
                               [(assoc s "pageComplete" false) l]
                               [(update-in s ["nodes" 1 "reply" "summary"] dissoc "checkpointReadable") l]
                               [(assoc-in s ["nodes" 1] (row 1 :summary)) l]
                               [s (assoc l "topologyFingerprint" "other")]
                               [s (assoc l "expectedNodes" 1)]
                               [s (assoc-in l ["nodes" 1 "nodeId"] "other")]
                               [s (assoc-in l ["nodes" 1 "host"] "http://n3:9000")]
                               [s (assoc l "nextCursor" "missing")]]]
      (is (= :unknown (:valid? (run-mrf summary listing))) (str summary listing)))
    (testing "independent summary and list cursors, including cyclic continuation"
      (let [head #(assoc % "nodes" [(first (get % "nodes"))] "nextCursor" "token")
            tail #(assoc % "nodes" [(last (get % "nodes"))])
            routes {(str (:mrf-status admin/paths) "?cursor=token") (tail s)
                    (str (:mrf-responsibilities admin/paths) "?cursor=token") (tail l)}]
        (is (true? (:valid? (run-mrf (head s) (head l) routes))))
        (is (= :unknown (:valid? (run-mrf (head s) l {(str (:mrf-status admin/paths) "?cursor=token") (head s)}))))
        (is (false? (:valid? (run-mrf (head s) (head l)
                                     (assoc routes (str (:mrf-responsibilities admin/paths) "?cursor=token")
                                            (tail unreadable))))))))))

(deftest same-set-fixture-rejects-unsupported-layouts
  (doseq [test [{:nodes ["n1" "n2"] :topology :4x4}
                {:nodes ["n1" "n2" "n3" "n4"] :topology :4x2}
                {:nodes ["n1" "n2" "n3" "n4"] :topology :4x4 :pools 2}]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"disposable single-pool"
                          (#'sw/same-set-rejoin! test nil "fixture")))))

(deftest same-set-physical-proof-is-required
  (let [check (:checker (sw/scanner-mrf-discharge-workload {:bucket "fixture"}))
        verify (fn [proof]
                 (checker/check check {} [{:type :ok :f :scanner-mrf-verify
                                           :value {:pending-mrf 0 :recreate-failed-loops 0
                                                   :scanner-heal-executed 1 :read-repair-executed 1
                                                   :stranded-backup-converged? true :valid-child-preserved? true
                                                   :same-set-recovered? proof}}] {}))]
    (is (true? (:valid? (verify true))))
    (is (= :unknown (:valid? (verify nil))))
    (is (= [{:type :same-set-repair-incomplete}] (:errors (verify false))))))

(deftest repair-read-classification
  (doseq [[status expected] [[404 false] [500 false] [nil nil]]]
    (with-redefs [s3/get-object! (fn [& _] (throw (ex-info "read failed" {})))
                  s3/classify-exception (constantly {:status status})]
      (is (= expected (#'sw/repaired-payload? nil "fixture" {:key "key" :sha256 "ok"})))))
  (with-redefs [s3/get-object! (constantly {:sha256 "changed"})]
    (is (false? (#'sw/repaired-payload? nil "fixture" {:key "key" :sha256 "ok"})))))
