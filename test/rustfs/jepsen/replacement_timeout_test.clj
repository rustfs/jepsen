(ns rustfs.jepsen.replacement-timeout-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.replacement-timeout :as replacement]))

(def ^:private opts
  {:workload :replacement-timeout :topology :4x1 :pools 1 :faults #{}
   :nodes ["n1" "n2" "n3" "n4"] :s3-port 9000 :rate 10 :time-limit 2})

(deftest proof-must-be-definitive-and-match-the-replaced-slot
  (let [slot "http://n1:9000/var/lib/rustfs/data1"
        record (admin/parse-json-body
                (str "{\"targetSlots\":[\"" slot "\"],\"taskId\":\"task\","
                     "\"state\":\"completed\",\"verifiedAt\":1796083200}"))
        records #'replacement/target-records]
    (is (= [record] (records {"definitive" true "records" [record]} slot)))
    (is (empty? (records {"definitive" true "records" [record]} "other")))
    (is (nil? (records {"definitive" false "records" [record]} slot)))
    (is (#'replacement/completed-record? record))
    (is (not (#'replacement/completed-record? (assoc record "state" "cleanup_pending"))))
    (is (not (#'replacement/completed-record? (dissoc record "verifiedAt"))))
    (is (not (#'replacement/completed-record? (dissoc record "taskId"))))
    (is (not (#'replacement/completed-record? (assoc record "verifiedAt" 0))))))

(deftest checker-requires-the-replacement-proof-and-restored-shards
  (let [test (core/rustfs-test opts)
        workload (replacement/workload opts)
        hashes {"replacement/a" "shard-a" "replacement/nested/b" "shard-b"}
        complete (fn [_ op]
                   (-> op
                       (assoc :type :ok :value (case (:f op)
                                                (:before-shards :replacement-shards) hashes
                                                (:degraded-read :recovered-read) @#'replacement/expected-hashes
                                                nil))
                       (update :time inc)))
        events (gtest/simulate test gtest/default-context (:generator test) complete)
        check #(checker/check (:checker workload) test % {})]
    (is (= "0" (get-in test [:workload-db-env :RUSTFS_HEAL_TASK_TIMEOUT_SECS])))
    (is (= 11 (count (gtest/invocations events))))
    (is (true? (:valid? (check events))))
    (is (false? (:valid? (check (remove #(= :replacement-proof (:f %)) events)))))
    (is (false? (:valid? (check (remove #(and (= :recovered-read (:f %)) (= "n4" (:node %))) events)))))
    (is (false? (:valid? (check (map #(if (and (= :ok (:type %)) (= :recovered-read (:f %)) (= "n4" (:node %)))
                                      (assoc-in % [:value "replacement/a"] "wrong-digest")
                                      %)
                                    events)))))
    (is (false? (:valid? (check (map #(if (and (= :ok (:type %)) (= :replacement-shards (:f %)))
                                      (assoc-in % [:value "replacement/nested/b"] "corrupt")
                                      %)
                                    events)))))))

(deftest remount-requires-the-original-timeout-and-its-verified-successor
  (let [upgrade (assoc opts :upgrade-from-binary "pre-deadline-fix" :local-binary "candidate")
        test (core/rustfs-test upgrade)
        workload (replacement/workload upgrade)
        slot "http://n1:9000/var/lib/rustfs/data1"
        old {"targetSlots" [slot] "setDiskId" "pool_0_set_0" "taskId" "old" "generation" "old"}
        expired (assoc old "state" "unrecoverable" "reason" "Heal task timeout")
        prior (assoc old "state" "transferred" "successorTaskId" "new")
        proof (assoc old "state" "completed" "taskId" "new" "generation" "new" "verifiedAt" 1796083200)
        root {:root "64770:2" :marker "pool_0_set_0:old" :mount 9090}
        hashes {"replacement/a" "shard-a" "replacement/nested/b" "shard-b"}
        snapshot {:slot slot :cluster-definitive? true}
        values {:before-shards hashes
                :degraded-read @#'replacement/expected-hashes
                :recovered-read @#'replacement/expected-hashes
                :legacy-timeout (assoc snapshot :timeout expired :binary {:binary-sha256 "old-binary"})
                :remount {:before root :after (assoc root :mount 8469)}
                :restart {:binary-sha256 "candidate-binary"}
                :replacement-proof (assoc snapshot :records [prior proof] :proof proof)
                :replacement-shards hashes}
        events (gtest/simulate test gtest/default-context (:generator test)
                               (fn [_ op] (-> op (assoc :type :ok) (update :time inc))))
        valid? (fn [evidence]
                 (let [history (map #(if (= :ok (:type %)) (assoc % :value (evidence (:f %))) %) events)]
                   (:valid? (checker/check (:checker workload) test history {}))))]
    (is (thrown? clojure.lang.ExceptionInfo (replacement/workload (dissoc upgrade :local-binary))))
    (is (= "1" (get-in test [:workload-db-env :RUSTFS_HEAL_TASK_TIMEOUT_SECS])))
    (is (= 13 (count (gtest/invocations events))))
    (is (true? (valid? values)))
    (doseq [[path invalid] [[[:legacy-timeout :timeout "reason"] "other failure"]
                            [[:legacy-timeout :timeout "verifiedAt"] 1796083200]
                            [[:legacy-timeout :timeout "successorTaskId"] "new"]
                            [[:legacy-timeout :cluster-definitive?] false]
                            [[:degraded-read "replacement/a"] "wrong-digest"]
                            [[:recovered-read "replacement/nested/b"] "wrong-digest"]
                            [[:remount :after :mount] 9090]
                            [[:remount :after :root] "64771:2"]
                            [[:remount :after :marker] "pool_0_set_0:alien"]
                            [[:restart :binary-sha256] "old-binary"]
                            [[:replacement-proof :records] [proof]]
                            [[:replacement-proof :records 0 "taskId"] "unrelated"]
                            [[:replacement-proof :records 0 "verifiedAt"] 1796083200]
                            [[:replacement-proof :records 0 "successorTaskId"] "other"]
                            [[:replacement-proof :records 0 "successorTaskId"] nil]
                            [[:replacement-proof :records 0 "successorTaskId"] "old"]
                            [[:replacement-proof :cluster-definitive?] false]
                            [[:replacement-proof :proof "verifiedAt"] nil]
                            [[:replacement-shards "replacement/a"] "corrupt"]]]
      (is (false? (valid? (assoc-in values path invalid))) (str path)))))
