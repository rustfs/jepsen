(ns rustfs.jepsen.bucket-resync-scan-failure-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.bucket-resync-scan-failure :as resync]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]))

(deftest seed-uses-the-registered-rule-destination
  (let [arn "arn:rustfs:replication:us-east-1:target:source-replica"
        config (atom nil)]
    (with-redefs [s3/make-client (fn [_] (reify java.lang.AutoCloseable (close [_] nil)))
                  s3/ensure-bucket! (constantly nil)
                  s3/put-object! (constantly nil)
                  admin/set-remote-replication-target! (constantly {:status 200 :body (pr-str arn)})
                  s3/put-bucket-replication! (fn [_ bucket target & {:as opts}]
                                              (reset! config {:bucket bucket :target target :options opts}))]
      (is (= arn (#'resync/seed! {:bucket "source"} "src" "dst" nil)))
      (is (= {:bucket "source" :target arn
              :options {:role "" :prefix "resync/" :existing-object-replication? true}}
             @config)))))

(deftest requires-durable-scan-error-and-a-clean-retry
  (let [test (with-redefs [checker/compose :workload]
               (core/rustfs-test {:workload :bucket-resync-scan-failure
                                   :topology :dual-3x2
                                   :pools 1
                                   :faults #{}
                                   :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                                   :rate 10
                                   :time-limit 5}))
        arn "arn:rustfs:replication::target"
        record (fn [status reset-id count]
                 {"arn" arn "resetid" reset-id "resyncStatus" status
                  "replicationCount" (bigdec count) "failedReplicationCount" 0M
                  "endTime" "2026-01-01T00:00:00Z"})
        complete (fn [_ {:keys [f reset-id] :as op}]
                   (assoc op :type :ok :time (inc (:time op))
                          :value (case f
                                   :seed-resync arn
                                   (:observe-replica-before-failure :observe-replica-before-retry)
                                   {:present? false :status 404}
                                   :retry-resync
                                   {:status (record "Completed" reset-id 1)
                                    :replica-sha (s3/sha256-hex "resync after an interrupted source walk")}
                                   (assoc (record "Failed" reset-id 0)
                                          "Error" "Bucket resync scan incomplete"))))
        events (gtest/simulate test gtest/default-context (:generator test) complete)
        check-workload (fn [history]
                         (:valid? (checker/check (:checker test) test history {})))
        change-ok (fn [phase f]
                    (mapv #(if (and (= :ok (:type %)) (= phase (:f %))) (f %) %) events))]
    (is (= [:seed-resync :observe-replica-before-failure :resync-with-unreadable-source
            :read-failed-resync-on-peer :read-failed-resync-after-restart
            :observe-replica-before-retry :retry-resync]
           (mapv :f (gtest/invocations events))))
    (is (true? (check-workload events)))
    (testing "an empty history or an ordinary object failure does not pass"
      (is (false? (check-workload [])))
      (is (false? (check-workload (change-ok :resync-with-unreadable-source #(update % :value dissoc "Error")))))
      (is (false? (check-workload (change-ok :resync-with-unreadable-source
                                            #(update % :value assoc "Error" "AccessDenied"
                                                     "failedReplicationCount" 1M))))))
    (testing "peer and post-restart status must identify the interrupted run"
      (is (false? (check-workload (change-ok :read-failed-resync-on-peer #(assoc-in % [:value "resetid"] "stale")))))
      (is (false? (check-workload (change-ok :read-failed-resync-after-restart #(update % :value dissoc "Error"))))))
    (testing "absence must be observed on the destination before either reset"
      (doseq [phase [:observe-replica-before-failure :observe-replica-before-retry]]
        (is (false? (check-workload (change-ok phase #(assoc % :value {:present? true :status 200})))))
        (is (false? (check-workload (change-ok phase #(assoc % :value {:present? false :status 403})))))
        (is (false? (check-workload (remove #(and (= phase (:f %)) (= :ok (:type %))) events))))))
    (testing "a successful retry clears the error and delivers the seeded object"
      (is (false? (check-workload (change-ok :retry-resync #(assoc-in % [:value :status "Error"]
                                                                     "Bucket resync scan incomplete")))))
      (is (false? (check-workload (change-ok :retry-resync #(assoc-in % [:value :replica-sha] "wrong bytes"))))))))

(deftest retry-polls-the-source-that-started-the-reset
  (let [calls (atom [])
        conn (reify java.lang.AutoCloseable (close [_] nil))
        instance (resync/->BucketResyncScanFailureClient ["source" "peer"] "target" (atom "arn:test"))
        test {:bucket "source-bucket"}
        op {:type :invoke :f :retry-resync :reset-id "new-run"}]
    (with-redefs [admin/make-http-client (constantly nil)
                  admin/close-http-client! (constantly nil)
                  resync/start! (fn [_ node _ arn reset-id]
                                  (swap! calls conj [:start node arn reset-id]))
                  resync/await-status! (fn [_ node _ arn reset-id]
                                         (swap! calls conj [:poll node arn reset-id])
                                         {"resyncStatus" "Completed"})
                  resync/node-client (fn [_ node] (swap! calls conj [:client node]) conn)
                  s3/get-object! (fn [_ bucket key]
                                   (swap! calls conj [:get bucket key])
                                   {:sha256 "digest"})]
      (is (= {:status {"resyncStatus" "Completed"} :replica-sha "digest"}
             (:value (client/invoke! instance test op))))
      (is (= [[:start "source" "arn:test" "new-run"]
              [:poll "source" "arn:test" "new-run"]
              [:client "target"]
              [:get "source-bucket-replica" "resync/seed"]]
             @calls)))))
