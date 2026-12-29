(ns rustfs.jepsen.rpc-clock-recovery-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator.test :as gt]
            [rustfs.jepsen.rpc-clock-recovery :as rpc]
            [rustfs.jepsen.s3 :as s3]))

(def opts {:topology :4x1 :nodes ["n1" "n2" "n3" "n4"] :pools 1 :faults #{:clock} :concurrency 4})

(defn- history [workload]
  (let [offset (atom 0)]
    (gt/simulate
     opts (gt/n+nemesis-context 4) ((:phased-generator-fn workload) opts nil nil)
     (fn [_ op]
       (let [done (update op :time + 1000)]
         (if (= :nemesis (:process op))
           (do
             (is (= (set (:nodes opts)) (set (keys (:value op)))))
             (is (apply = (vals (:value op))))
             (swap! offset + (/ (first (vals (:value op))) 1000))
             (assoc done :clock-offsets (zipmap (:nodes opts) (repeat @offset))))
           (assoc done :type :ok :value (nth (:nodes opts) (:process op)))))))))

(deftest clock-recovery-schedule-and-checker
  (let [workload (rpc/workload opts)
        events (history workload)
        valid? #(:valid? (checker/check (:checker workload) opts % {}))]
    (is (true? (valid? events)))
    (testing "A failed first post-correction request must not be hidden by healthy peers"
      (is (false? (valid? (map #(if (and (= :restored (:f %)) (= "n1" (:value %)))
                                  (assoc % :type :fail :error {:status 503}) %) events)))))
    (testing "Later success cannot hide a slow intermediate recovery"
      (is (false? (valid? (map #(if (= :restored (:f %)) (update % :time + 60000000000) %) events)))))
    (testing "Reject a missing, uncorrected or delayed endpoint"
      (is (false? (valid? (butlast events))))
      (is (false? (valid? (map #(if (:clock-offsets %)
                                  (assoc-in % [:clock-offsets "n4"] 360) %) events))))
      (is (false? (valid? (concat (butlast events) [(update (last events) :time + 60000000000)])))))))

(deftest require-explicit-clock-fault
  (doseq [change [{:faults #{}} {:faults #{:clock :kill}} {:topology :1x4} {:concurrency 2}]]
    (is (thrown? clojure.lang.ExceptionInfo (rpc/workload (merge opts change))))))

(deftest read-back-requires-both-fresh-and-baseline-data
  (let [probe (assoc (:client (rpc/workload opts)) :node "n1")
        objects (atom {"baseline/n2" "baseline/n2"})
        run #(client/invoke! probe opts {:type :invoke :f :restored})]
    (with-redefs [s3/put-object! (fn [_ _ k v] (swap! objects assoc k v))
                  s3/get-object! (fn [_ _ k] {:body (get @objects k)})]
      (is (= :ok (:type (run))))
      (swap! objects dissoc "baseline/n2")
      (is (= :fail (:type (run))))
      (reset! objects {"baseline/n2" "baseline/n2"})
      (with-redefs [s3/put-object! (fn [& _] nil)]
        (is (= :fail (:type (run))))))))
