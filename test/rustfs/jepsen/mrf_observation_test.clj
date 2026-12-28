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

(defn- run-mrf [summary listing & [next-pages]]
  (let [{:keys [client checker]} (sw/scanner-mrf-discharge-workload {:bucket "fixture"})
        client (assoc client :node "n1" :state (atom {:valid-child {:key "k" :sha256 "ok"}}))
        test {:nodes ["n1" "n2"] :s3-port 9000 :mrf-wait-ms 0}
        routes (merge {(:mrf-status admin/paths) summary
                       (:mrf-responsibilities admin/paths) listing} next-pages)]
    (with-redefs [admin/admin-request! (fn [{:keys [path]}]
                                        (if-let [doc (get routes path)]
                                          {:status 200 :body (metrics/->json doc)}
                                          {:status 503 :body "{}"}))
                  admin/background-heal-status! (constantly {:status 503 :body "{}"})
                  s3/get-object! (constantly {:sha256 "ok"})
                  sw/count-stranded-backups! (constantly 0)]
      (let [op (client/invoke! client test {:process 0 :type :invoke :f :scanner-mrf-verify})]
        (checker/check checker test [op] {})))))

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
