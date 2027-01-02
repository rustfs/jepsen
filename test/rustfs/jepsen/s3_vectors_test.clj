(ns rustfs.jepsen.s3-vectors-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator.test :as gt]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3-vectors :as vectors]
            [rustfs.jepsen.workloads :as workloads]))

(def opts {:nodes ["n1" "n2" "n3" "n4"] :topology :4x1 :faults #{:kill} :concurrency 4})
(def view {:listed vectors/current :fetched (vec (reverse vectors/current))
           :matches [{"key" "shared" "distance" 1.0 "metadata" {"lane" "hit" "revision" "new"}}]})
(defn done [f node value] {:type :ok :f f :node node :value value})
(defn nem [f value] {:type :info :process :nemesis :f f :value value})
(def history
  (into [(done :vector-seed "n4" [(first vectors/initial)])
         (nem :kill {"n4" :killed})
         (done :vector-put "n1" {:start 1 :end 5})
         (done :vector-delete "n2" {:start 2 :end 6})
         (done :vector-during "n3" (assoc view :pinned vectors/initial))
         (nem :start {"n4" :started})
         (nem :wait-cluster-ready :all-nodes-ready)]
        (map #(done :vector-final % view) (:nodes opts))))

(defn verdict [h] (:valid? (checker/check (vectors/vector-checker) opts h {})))

(deftest requires-a-real-overlap-and-a-complete-recovery
  (is (true? (verdict history)))
  (is (true? (verdict (assoc history 2 (history 3) 3 (history 2)))))
  (is (true? (verdict (mapcat (fn [op] [(if (= :nemesis (:process op))
                                          (assoc op :value ["n4"])
                                          (assoc op :type :invoke :value nil)) op]) history))))
  (doseq [incomplete [(pop history) (subvec history 1)
                      (assoc-in history [1 :value] {"n1" :killed})
                      (assoc-in history [2 :type] :info)
                      (assoc-in history [3 :value :start] 5)
                      (assoc-in history [3 :node] "n1")
                      (assoc-in history [4 :node] "n4")
                      (assoc-in history [5 :value] {"n3" :started})
                      (assoc-in history [6 :value] :timeout)
                      (assoc-in history [10 :node] "n2")]]
    (is (= :unknown (verdict incomplete)))))

(deftest rejects-mixed-scans-lost-updates-and-resurrection
  (is (false? (verdict (assoc-in history [3 :type] :fail))))
  (is (false? (verdict (assoc-in history [4 :value :pinned] vectors/current))))
  (is (false? (verdict (assoc-in history [0 :value] [(second vectors/initial)]))))
  (doseq [i (range 4 11) :when (not (#{5 6} i))
          [path value] [[[:listed] vectors/initial]
                        [[:listed] (conj vectors/current (first vectors/current))]
                        [[:fetched] (conj vectors/current (last vectors/initial))]
                        [[:fetched 1 "data" "float32"] [5.0 1.0]]
                        [[:listed 1 "metadata" "revision"] "old"]
                        [[:matches] []]
                        [[:matches 0 "key"] "retired"]
                        [[:matches 0 "distance"] 0.0]]]
    (is (false? (verdict (assoc-in history (into [i :value] path) value))))))

(deftest opt-in-schedule
  (is (nil? (:s3-vectors workloads/workloads)))
  (let [workload ((:s3-vectors workloads/explicitly-configured-workloads) opts)
        gen ((:phased-generator-fn workload) opts nil nil)
        schedule (take-nth 2 (gt/perfect* opts (gt/n+nemesis-context 4) gen))]
    ;; The two writers and the post-restart readers can each run in either order.
    (let [phases (fn [ops] (mapv #(frequencies (map (juxt :f :node) %))
                                 (partition-by #(case (:f %)
                                                  (:vector-put :vector-delete) :race
                                                  (:f %)) ops)))]
      (is (= (phases history) (phases schedule))))
    (is (= [["n4"] ["n4"]] (mapv :value (filter #(#{:kill :start} (:f %)) schedule)))))
  (doseq [bad [{:concurrency 1} {:faults #{:partition}} {:topology :dual-3x2} {:nodes ["a" "b" "c"]}]]
    (is (thrown? clojure.lang.ExceptionInfo (vectors/workload (merge opts bad))))))

(deftest pinned-page-crosses-nodes-without-leaking-the-token
  (let [{:keys [client]} (vectors/workload opts)
        requests (atom [])
        replies (atom [{} {} {} {"vectors" [(first vectors/initial)] "nextToken" "before"}
                       {"vectors" [(second vectors/initial)] "nextToken" "more"}
                       {"vectors" [(last vectors/initial)]}
                       {"vectors" [(first vectors/current)] "nextToken" "after"}
                       {"vectors" [(second vectors/current)] "nextToken" "last"}
                       {"vectors" [(last vectors/current)]}
                       {"vectors" (:fetched view)} {"vectors" (:matches view)}])
        invoke (fn [f node] (client/invoke! client opts {:type :invoke :node node :f f}))]
    (with-redefs [admin/admin-request!
                  (fn [{:keys [method service path endpoint body]}]
                    (is (= ["POST" "s3vectors"] [method service]))
                    (swap! requests conj [endpoint path (json/read-str body)])
                    (let [reply (first @replies)]
                      (swap! replies next)
                      {:status 200 :body (json/write-str reply)}))]
      (is (= [(first vectors/initial)] (:value (invoke :vector-seed "n4"))))
      (is (= (assoc view :pinned vectors/initial) (:value (invoke :vector-during "n3"))))
      (is (= ["/CreateVectorBucket" "/CreateIndex" "/PutVectors" "/ListVectors"]
             (mapv second (take 4 @requests))))
      (is (not= (ffirst @requests) (first (nth @requests 4))))
      (is (= [nil "before" "more" nil "after" "last"]
             (mapv #(get (last %) "nextToken") (subvec @requests 3 9))))
      (is (= {"lane" {"$eq" "hit"}} (get-in @requests [10 2 "filter"])))
      (testing "a repeated token cannot cause an infinite scan"
        (reset! replies [{"vectors" [] "nextToken" "before"}])
        (is (= :fail (:type (invoke :vector-during "n3"))))))))
