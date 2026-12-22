(ns rustfs.jepsen.scanner-hot-observation-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.scanner-hot-observation :as hot]))

(def opts {:workload :scanner-hot-observation :topology :4x4 :pools 1
           :nodes ["n1" "n2" "n3" "n4"] :faults #{:kill}
           :concurrency 2 :rate 10 :time-limit 6 :s3-port 9000})

(defn- ok [f value] {:type :ok :f f :value value})
(defn- nem [f value] {:type :info :process :nemesis :f f :value value})

(defn- live [epoch cycle n]
  (let [observation [n (* n 1024) (* n 1000)]]
    (ok :hot-read {:observed observation :complete? true :position [epoch cycle]
                   :pending? true :unmeasured? true :converged? false
                   :totals [2 700] :measured-sum [2 700]
                   :account {:measured-fields? false :estimate observation}})))

(def quiet
  (ok :hot-quiet {:complete? true :position [2 3] :pending? false :unmeasured? false
                  :inventory {:keys ["a" "b" "c"] :counts [3 3072]}
                  :totals [5 3772] :measured-sum [5 3772]
                  :measured {:state "certified" :position [2 3] :certified-at 4000
                             :counts [3 3072]}
                  :account {:state "certified" :initial? false :counts [3 3072]}}))

(def history
  [(ok :hot-create "bucket")
   (ok :hot-put "a")
   (live 1 8 1)
   (ok :hot-leader "n1")
   (nem :kill {"n1" :killed})
   (ok :hot-put "b")
   (assoc-in (live 2 1 2) [:value :account :progress] [1 2100])
   (ok :hot-successor "n3")
   (nem :start {"n1" :started})
   (nem :wait-cluster-ready :all-nodes-ready)
   (ok :hot-put "c")
   (live 2 2 3)
   quiet])

(defn- check [events]
  (let [invocations (mapcat #(if (= :hot-put (:f %)) [(assoc % :type :invoke) %] [%]) events)]
    (checker/check (hot/observation-checker) opts invocations {})))

(deftest check-live-history-even-if-quiescence-is-perfect
  (is (true? (:valid? (check history))))
  (doseq [[expected path mutant]
          [[:account-mismatch [6 :value :account :estimate] nil]        ; 1.1.0
           [:account-mismatch [6 :value :account :estimate] [1 1024 2100]] ; progress
           [:account-mismatch [6 :value :account :estimate] [2 2048 1000]] ; stale
           [:account-mismatch [6 :value :account :estimate] [2 2047 2000]]
           [:lost-observation [6 :value :observed] nil]
           [:regressed-observation [11] (live 2 2 1)]
           [:regressed-observation [11] (live 1 9 3)]
           [:invalid-observation [6 :value :observed] [2 2047 2000]]
           [:invalid-observation [2] (live 1 8 2)] ; future write
           [:invalid-observation [6 :value :observed] [2 2048 nil]]
           [:invalid-pending-state [6 :value :unmeasured?] false]
           [:invalid-pending-state [6 :value :converged?] true]
           [:estimate-promoted [6 :value :account :measured-fields?] true]
           [:certified-during-churn [6 :value :measured] {:state "certified"}]
           [:totals-leak [6 :value :totals] [4 2748]]
           [:missing-live-phase [11] (live 2 1 2)]
           [:missing-live-phase [11 :value] {:raced? true}]
           [:missing-live-phase [5 :type] :info]
           [:no-progress-reset [6 :value :account :progress] [1 1900]]
           [:missing-leader-handoff [4 :value] {"n3" :killed}]
           [:missing-leader-handoff [7 :value] "n1"]
           [:missing-leader-handoff [8 :value] {"n2" :started}]
           [:inventory-mismatch [12 :value :inventory :keys] ["a" "b" "x"]]
           [:inventory-mismatch [12 :value :inventory :keys] ["a" "b" "b"]]
           [:quiet-mismatch [12 :value :account :counts] [3 3071]]
           [:quiet-mismatch [12 :value :measured :position] [2 2]]
           [:quiet-mismatch [12 :value :measured :certified-at] nil]
           [:quiet-mismatch [12 :value :pending?] true]]]
    (testing (str expected " at " path)
      (let [result (check (assoc-in history path mutant))]
        (is (false? (:valid? result)))
        (is (some #{expected} (map :type (:errors result))) result))))
  (doseq [bad [[] [quiet] (pop history) (remove #(= :hot-put (:f %)) history)
               (assoc-in history [6 :type] :fail)]]
    (is (false? (:valid? (check bad))))))

(deftest intermediate-and-indeterminate-operations
  (is (true? (:valid? (check (-> history
                                (assoc 6 (live 1 8 1))
                                (assoc-in [11 :value :account :progress] [1 3100]))))))
  (let [insert #(concat (take 7 history) [%] (drop 7 history))]
    ;; A disappearing estimate on just one poll is still a user-visible gap.
    (is (false? (:valid? (check (insert (update-in (live 2 1 2) [:value :account] dissoc :estimate))))))
    (is (true? (:valid? (check (insert (ok :hot-read {:raced? true}))))))
    (is (true? (:valid? (check (insert {:type :info :f :hot-put :value "unknown"})))))
    (is (false? (:valid? (check (insert (ok :hot-put "missing"))))))))

(deftest bracket-actual-wire-shapes
  (let [usage (str "{\"snapshot_view\":true,\"scanner_epoch\":1,\"scanner_cycle\":2,"
                   "\"buckets_usage\":{\"cold\":{\"objects_count\":2,\"size\":700}},"
                   "\"objects_total_count\":2,\"objects_total_size\":700,"
                   "\"usage_snapshot_complete\":true,\"usage_snapshot_converged\":false,"
                   "\"usage_snapshot_pending_buckets\":[\"hot\"],\"unmeasured_buckets\":[\"hot\"],"
                   "\"observed_buckets\":{\"hot\":{\"objects\":2116,\"size\":2166784,"
                   "\"completed_at\":{\"secs_since_epoch\":10,\"nanos_since_epoch\":123456789}}}}")
        old "{\"buckets\":[{\"name\":\"hot\",\"initial_scan\":true,\"scan_progress\":{\"partial\":true,\"objects\":1023,\"updated_at\":10124}}]}"
        fixed "{\"buckets\":[{\"name\":\"hot\",\"observed_usage\":{\"objects\":2116,\"size\":2166784,\"completed_at\":10123}}]}"
        sample (fn [account after]
                 (let [bodies (atom [usage account after])
                       paths (atom [])]
                   (with-redefs [admin/admin-request!
                                 (fn [{:keys [path]}]
                                   (swap! paths conj path)
                                   {:status 200 :body (first (first (swap-vals! bodies rest)))})]
                     (let [result (#'hot/sample! {} "hot")]
                       (is (= ["/rustfs/admin/v3/datausageinfo?view=snapshot"
                               "/rustfs/admin/v3/accountinfo?view=snapshot"
                               "/rustfs/admin/v3/datausageinfo?view=snapshot"] @paths))
                       result))))]
    (is (= [1023 10124] (get-in (sample old usage) [:account :progress])))
    (is (= :account-mismatch (#'hot/sample-error (sample old usage) nil 2116)))
    (is (nil? (#'hot/sample-error (sample fixed usage) nil 2116)))
    (is (= {:raced? true} (sample old (.replace usage "2116" "2117"))))
    (is (thrown? Exception (sample "{}" usage)))
    (with-redefs [admin/admin-request! (constantly {:status 503 :body usage})]
      (is (thrown? Exception (#'hot/sample! {} "hot"))))))

(deftest cli-schedules-writes-on-both-sides-of-the-real-leader-outage
  (let [test (core/rustfs-test opts)
        events (gtest/simulate
                test gtest/default-context (:generator test)
                (fn [_ op]
                  (when (= :hot-leader (:f op)) (reset! (:victim (:client test)) "n2"))
                  (-> op (update :time + 1000000)
                      (assoc :type (if (= :nemesis (:process op)) :info :ok)))))
        invokes (filter #(= :invoke (:type %)) events)
        faults (filter #(= :nemesis (:process %)) events)
        [cut _ rejoin _] faults]
    (is (= :hot-create (:f (first invokes))))
    (is (= :hot-quiet (:f (last invokes))))
    (is (= [:kill :kill :start :start :wait-cluster-ready :wait-cluster-ready] (mapv :f faults)))
    (is (= ["n2"] (:value cut) (:value rejoin)))
    (doseq [[start stop] [[0 (:time cut)] [(:time cut) (:time rejoin)] [(:time rejoin) Long/MAX_VALUE]]]
      (let [fs (set (map :f (filter #(< start (:time %) stop) invokes)))]
        (is (every? fs [:hot-put :hot-read])))))
  (doseq [invalid [{:concurrency 1} {:faults #{}} {:topology :dual-3x2}]]
    (is (thrown? Exception (hot/workload (merge opts invalid))))))
