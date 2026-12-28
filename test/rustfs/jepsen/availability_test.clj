(ns rustfs.jepsen.availability-test
  (:require [clojure.test :refer [deftest is]]
            [rustfs.jepsen.availability :as a]))

(def nodes ["n1" "n2" "n3" "n4"])
(def ok {:ok? true :ms 5.0})
(defn pair [[key body]]
  {:key key :head (assoc ok :content-length (count body)) :get (assoc ok :match? true)})
(def fixture
  {:victim "n2" :terminated? true :before {:pid 4 :start-ticks "45"} :after {:pid 7 :start-ticks "49"}
   :pairs (mapv #(assoc (pair ["small" a/small]) :node %) nodes)
   :mpu (mapv #(hash-map :key % :create (assoc ok :issued? true) :abort (assoc ok :aborted? true)) a/sessions)
   :puts (mapv #(assoc ok :key %) (keys a/writes))
   :final (mapv #(hash-map :node % :reads (mapv pair (assoc a/writes "small" a/small))) nodes)})
(defn verdict [sample] (:valid? (a/verdict {:nodes nodes} sample)))

(deftest availability-requires-success-and-coverage
  (is (true? (verdict fixture)))
  (doseq [sample [(update fixture :mpu pop) (update fixture :puts pop)
                  (assoc fixture :terminated? false) (assoc fixture :after (:before fixture))
                  (update fixture :final pop) (assoc-in fixture [:final 3 :node] "n2")
                  (assoc-in fixture [:mpu 3 :abort] nil) (update-in fixture [:final 1 :reads] pop)
                  (assoc-in fixture [:puts 0 :ms] nil)]]
    (is (= :unknown (verdict sample))))
  (doseq [sample [(assoc-in fixture [:pairs 0 :get :status] 503)
                  (assoc-in fixture [:final 2 :reads 1 :get :match?] false)
                  (assoc-in fixture [:mpu 4 :abort :ms] 5000)
                  (assoc-in fixture [:puts 5 :ms] 5000)
                  (update fixture :mpu #(mapv (fn [x] (assoc x :create {:ok? false :ms 1 :status 500})) %))
                  (update fixture :puts #(mapv (fn [x] (assoc x :status 500 :ok? false :ms 1)) %))]]
    (is (false? (verdict sample))))
  (is (thrown? Exception (a/workload {:topology :4x1 :pools 1 :faults #{:kill}})))
  (is (thrown? Exception (a/workload {:topology :2x2 :pools 1 :faults #{}}))))
