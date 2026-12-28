(ns rustfs.jepsen.delete-marker-recovery-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.generator.context :as gctx]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.delete-marker-recovery :as markers]))

(def ^:private nodes ["n1" "n2" "n3" "n4"])

(def ^:private marker {:key "suspended-delete-history" :version-id "null" :latest? true})

(def ^:private empty-mrf
  {:complete? true :counts (zipmap nodes (repeat {:active 0 :bytes 0}))})

(def ^:private successful-history
  (vec
   (concat [{:type :ok :f :seed-marker-history :value {:version-id "retained" :sha256 "sha"}}
            {:type :ok :f :delete-marker :value {:version-id "null" :delete-marker? true}}
            {:type :ok :f :mrf-empty-before :value empty-mrf}
            {:type :info :f :isolate-stale-node :value {:isolated-node "n2"}}
            {:type :ok :f :delete-marker :value {:version-id "null" :delete-marker? true}}
            {:type :ok :f :mrf-degraded :value {:complete? false :counts {"n1" {:active 1 :bytes 1500}}}}
            {:type :info :f :rejoin-stale-node :value {:rejoined-node "n2"}}
            {:type :ok :f :delete-marker :value {:version-id "null" :delete-marker? true}}
            {:type :ok :f :mrf-empty-after :value empty-mrf}]
           (for [node nodes]
             {:type :ok :f :verify-marker-history
              :value {:node node :latest-missing? true :older-sha256 "sha"
                      :versions [(assoc marker :version-id "retained" :latest? false)]
                      :markers [marker]}}))))

(defn- checked [ops]
  (checker/check (markers/marker-recovery-checker) {:nodes nodes}
                 (map-indexed #(assoc %2 :index %1) ops) {}))

(deftest delete-marker-history-checks-degradation-and-recovery
  (is (:valid? (checked successful-history)))
  (testing "loss of the historical version or resurrection of the current key"
    (is (false? (:valid? (checked (assoc-in successful-history [9 :value :older-sha256] "corrupt")))))
    (is (false? (:valid? (checked (assoc-in successful-history [9 :value :latest-missing?] false))))))
  (testing "no evidence of MRF admission, wrong victim, and missing or early endpoint verification"
    (is (false? (:valid? (checked (assoc-in successful-history [5 :value] empty-mrf)))))
    (is (false? (:valid? (checked (assoc-in successful-history [6 :value :rejoined-node] "n3")))))
    (is (false? (:valid? (checked (pop successful-history)))))
    (is (false? (:valid? (checked (assoc successful-history
                                         8 (successful-history 9)
                                         9 (successful-history 8)))))))
  (testing "retained parked bytes prevent a false pass when the active count is zero"
    (is (false? (:valid? (checked (assoc-in successful-history [8 :value :counts "n1" :bytes] 1500))))))
  (testing "duplicate null markers and an explicit version masquerading as the null marker"
    (is (false? (:valid? (checked (assoc-in successful-history [9 :value :markers] [marker marker])))))
    (is (false? (:valid? (checked (assoc-in successful-history [9 :value :markers 0 :version-id] "other")))))))

(deftest empty-mrf-requires-a-complete-checkpoint-observation
  (let [body (str "{\"pageComplete\":true,\"expectedNodes\":1,\"nodes\":["
                  "{\"state\":\"ok\",\"nodeId\":\"n1\",\"reply\":{\"summary\":"
                  "{\"checkpointReadable\":true,\"activeResponsibilityCount\":0,\"responsibilityBytes\":0}}}]}")
        observe (fn [body]
                  (with-redefs [admin/mrf-status! (constantly {:status 200 :body body})]
                    (#'markers/mrf-observation {})))]
    (is (true? (#'markers/empty-mrf? 1 (observe body))))
    (is (false? (#'markers/empty-mrf? 2 (observe body))))
    (doseq [bad [(str "{\"nextCursor\":\"more\"," (subs body 1))
                 (.replace body "\"checkpointReadable\":true" "\"checkpointReadable\":false")
                 (.replace body "\"pageComplete\":true" "\"pageComplete\":false")]]
      (is (false? (#'markers/empty-mrf? 1 (observe bad)))))))

(deftest workload-is-an-explicit-opt-in
  (is (= markers/workload (get core/cli-workloads :delete-marker-recovery)))
  (is (not (some #{:delete-marker-recovery} (core/suite-workloads :all))))
  (is (thrown? clojure.lang.ExceptionInfo
               (markers/workload {:topology :4x4 :pools 1 :faults #{:drive}})))
  (is (fn? (:phased-generator-fn
            (markers/workload {:nodes nodes :topology :4x4 :pools 1 :faults #{:stale-disk-rejoin}})))))

(deftest registered-workload-schedules-rejoin-before-verification
  (let [test (core/rustfs-test {:nodes nodes :topology :4x4 :pools 1 :faults #{:stale-disk-rejoin}
                                :workload :delete-marker-recovery :rate 4 :time-limit 1
                                :concurrency 4 :nemesis-interval 30})
        ops (->> (gtest/perfect* test (gctx/context test) (:generator test))
                 (filter #(#{:info :invoke} (:type %))))]
    (is (= [:seed-marker-history :delete-marker :mrf-empty-before :isolate-stale-node
            :delete-marker :mrf-degraded :rejoin-stale-node :wait-cluster-ready
            :delete-marker :mrf-empty-after
            :verify-marker-history :verify-marker-history :verify-marker-history :verify-marker-history]
           (mapv :f (filter :f ops))))
    (is (= "n2" (get-in (some #(when (= :isolate-stale-node (:f %)) %) ops) [:value :node])))
    (is (= #{0 1 2 3} (set (map :process (filter #(= :verify-marker-history (:f %)) ops)))))))
