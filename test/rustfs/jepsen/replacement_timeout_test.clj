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
                       (assoc :type :ok :value (when (#{:before-shards :replacement-shards} (:f op))
                                                hashes))
                       (update :time inc)))
        events (gtest/simulate test gtest/default-context (:generator test) complete)
        check #(checker/check (:checker workload) test % {})]
    (is (= "0" (get-in test [:workload-db-env :RUSTFS_HEAL_TASK_TIMEOUT_SECS])))
    (is (= 11 (count (gtest/invocations events))))
    (is (true? (:valid? (check events))))
    (is (false? (:valid? (check (remove #(= :replacement-proof (:f %)) events)))))
    (is (false? (:valid? (check (remove #(and (= :recovered-read (:f %)) (= "n4" (:node %))) events)))))
    (is (false? (:valid? (check (map #(if (and (= :ok (:type %)) (= :replacement-shards (:f %)))
                                      (assoc-in % [:value "replacement/nested/b"] "corrupt")
                                      %)
                                    events)))))))
