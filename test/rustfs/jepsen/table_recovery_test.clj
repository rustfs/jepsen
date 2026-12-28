(ns rustfs.jepsen.table-recovery-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.table-recovery :as tables]))

(def opts {:topology :4x1 :pools 1 :nodes ["n1" "n2" "n3" "n4"] :faults #{:kill}
           :workload :s3-tables-rename-chaos :concurrency 4 :rate 5 :time-limit 5 :s3-port 9000})
(def base {:uuid "table-id" :token "v1" :location "s3://warehouse/a" :generation 1
           :ns "ns_a" :schema-id 0 :fields ["id"]})
(def committed (assoc base :token "v2" :generation 2 :schema-id 1
                           :location "s3://warehouse/b" :fields ["id" "left_col"]))
(defn op [f value] {:f f :type :ok :value value})
(defn nem [f value] {:f f :process :nemesis :type :info :value value})
(def good
  (into [(op :table-setup {:ordinary-sha "payload" :base base :nodes (:nodes opts)})
         (assoc (op :table-schema-commit {:start 10 :end 30 :base-token "v1" :column "left_col"
                                          :status 200 :location "s3://warehouse/b"}) :node "n1")
         (assoc (op :table-schema-commit {:start 20 :end 40 :base-token "v1" :column "right_col"
                                          :status 409}) :type :fail :node "n2")
         (op :table-committed committed)
         (nem :kill {"n4" :killed})
         (op :table-rename {:from "ns_a" :to "ns_b"})
         (nem :start {"n4" :started})
         (nem :wait-cluster-ready :all-nodes-ready)
         (op :table-recovered-rename {:from "ns_b" :to "ns_a"})]
        (for [n (:nodes opts)]
          (assoc (op :table-rename-final-verify {:head committed :ordinary-sha "payload"}) :node n))))

(deftest commit-request-contains-real-schema-guard
  (let [body (admin/parse-json-body (#'tables/commit-body base "left_col"))]
    (is (= ["assert-table-uuid" "assert-current-schema-id"]
           (mapv #(get % "type") (get body "requirements"))))
    (is (= 0M (get-in body ["requirements" 1 "current-schema-id"])))
    (is (= "left_col" (get-in body ["updates" 0 "schema" "fields" 1 "name"])))
    (is (= "set-current-schema" (get-in body ["updates" 1 "action"])))
    (is (= -1M (get-in body ["updates" 1 "schema-id"])))))

(deftest no-vacuous-table-commit
  (let [check #(:valid? (checker/check (tables/recovery-checker) opts % {}))]
    (is (true? (check good)))
    (testing "missing evidence does not certify the run"
      (doseq [h [(pop good) (assoc-in good [9 :node] "n2")
                 (assoc-in good [2 :value :start] 31) (assoc-in good [2 :node] "n1")
                 (assoc-in good [1 :value :base-token] "other")
                 (assoc-in good [2 :value :status] 400)
                 (update-in good [9 :value] dissoc :head)
                 (assoc-in good [3 :value] nil)
                 (assoc-in good [1 :type] :fail)
                 (assoc-in good [5 :type] :info)
                 (assoc-in good [7 :value] :unknown)]]
        (is (= :unknown (check h)))))
    (testing "dual commit, stuck warehouse, missing or divergent table and partial endpoint failure"
      (doseq [h [(-> good (assoc-in [2 :value :status] 200) (assoc-in [2 :type] :ok))
                 (assoc-in good [8 :type] :fail)
                 (assoc-in good [3 :value :fields] ["id" "right_col"])
                 (assoc-in good [10 :value :head :ns] "ns_b")
                 (assoc-in good [10 :value :head :token] "other")
                 (assoc-in good [10 :value :ordinary-sha] "other")
                 (assoc-in good [10 :type] :fail)]]
        (is (false? (check h)))))))

(deftest rename-fault-order
  (let [test (core/rustfs-test opts)
        events (gtest/simulate test gtest/default-context (:generator test)
                               (fn [_ op] (-> op (assoc :type :ok) (update :time inc))))
        ops (gtest/invocations events)]
    (is (= 2 (count (filter #(= :table-schema-commit (:f %)) ops))))
    (is (= (:nodes opts) (mapv :node (filter #(= :table-rename-final-verify (:f %)) ops))))
    (is (some #(= :table-rename (:f %)) ops))))

(deftest lost-or-duplicated-table
  (doseq [ids ["[]" "[{\"name\":\"tbl_chaos\",\"namespace\":[\"ns_a\"]}]"]]
    (with-redefs [admin/s3-tables-list-tables!
                  (fn [{:keys [namespace]}]
                    {:status 200 :body (str "{\"identifiers\":" (.replace ids "ns_a" namespace) "}")})]
      (is (thrown? clojure.lang.ExceptionInfo (#'tables/locate! {}))))))
