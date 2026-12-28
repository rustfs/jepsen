(ns rustfs.jepsen.replacement-delete-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.control :as c]
            [rustfs.jepsen.advanced-workloads :as aw]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.advanced-checkers :as ac]
            [rustfs.jepsen.core :as core]))

(def cluster {:topology :4x1 :pools 1 :nodes ["n1" "n2" "n3" "n4"] :faults #{}
              :concurrency 4 :rate 10 :time-limit 10 :s3-port 9000})

(deftest replacement-during-delete
  (let [slot "http://n4:9000/var/lib/rustfs/data1"
        check #(:valid? (checker/check (ac/replacement-heal-delete-checker) cluster % {}))
        disks (vec (repeat 4 {"state" "ok" "healing" false}))
        storage {"info" {"disks" disks} "backend" {"OfflineDisks" {"n1" 0 "n2" 0 "n3" 0 "n4" 0}}}
        rows (into [{:f :rhd-trigger-replacement :type :ok
                     :value {:node "n4" :replaced? true :hashes {"live" "A" "gone" "B"}}}
                    {:f :rhd-delete :type :ok :value {:removed #{"gone"} :overlap #{"gone"}}}
                    {:f :rhd-proof :type :ok
                     :value {:slot slot :cluster-definitive? true
                             :proof {"targetSlots" [slot] "taskId" "task" "state" "completed" "verifiedAt" 123}}}]
                   (for [n (:nodes cluster)]
                     {:f :rhd-final-verify :type :ok
                      :value {:node n :survivors {"live" "A"} :absent #{"gone"}
                              :storage (ac/analyze-storage-info-healing storage)}}))]
    (is (true? (check rows)))
    (testing "no concurrent delete, wrong slot, incomplete report, missing or duplicate node"
      (doseq [incomplete [(pop rows) (assoc-in rows [1 :value :overlap] #{})
                          (assoc-in rows [2 :value :proof "targetSlots"] ["other"])
                          (assoc-in rows [2 :value :cluster-definitive?] false)
                          (assoc-in rows [4 :value :node] "n1")]]
        (is (= :unknown (check incomplete)))))
    (testing "a passing final node cannot hide another node's error"
      (is (false? (check (assoc-in rows [3 :type] :fail))))
      (doseq [bad [{:survivors {}} {:survivors {"live" "bad"}} {:absent #{}} {:storage nil}]]
        (is (false? (check (update-in rows [4 :value] merge bad)))))
      (doseq [bad [(assoc-in storage ["backend" "OfflineDisks" "n1"] 1)
                   (assoc-in storage ["info" "disks" 3 "healing"] true)
                   (assoc-in storage ["info" "disks" 0 "state"] "unrecoverable")]]
        (is (false? (check (assoc-in rows [4 :value :storage] (ac/analyze-storage-info-healing bad)))))))))

(deftest explicit-issue-workloads
  (let [test (core/rustfs-test (assoc cluster :workload :replacement-heal-delete))
        simulated (gtest/simulate test gtest/default-context (:generator test)
                                  (fn [_ op] (-> op (assoc :type :ok) (update :time inc))))
        ops (gtest/invocations simulated)]
    (is (= [:rhd-trigger-replacement :rhd-delete :rhd-proof] (mapv :f (take 3 ops))))
    (is (= (:nodes cluster) (mapv :node (drop 3 ops))))))

(deftest detect-stacked-test-mount
  (let [visible (atom "0:73")]
    (with-redefs [c/exec (fn [command & _]
                           (case command
                             :stat @visible
                             :findmnt "7:3 /dev/loop3\n0:73 jepsen-delete-during-heal\n"))]
      (is (#'aw/rhd-mounted?))
      (reset! visible "7:3")
      (is (not (#'aw/rhd-mounted?))))))
