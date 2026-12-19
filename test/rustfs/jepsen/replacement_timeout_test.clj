(ns rustfs.jepsen.replacement-timeout-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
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

(def ^:private remnant-opts
  (assoc opts :workload :replacement-delete-remnant :topology :3x1 :nodes ["n1" "n2" "n3"]))

(deftest replacement-after-delete-requires-a-witnessed-remnant-and-all-endpoints
  (let [test (core/rustfs-test remnant-opts)
        workload (replacement/workload remnant-opts)
        hashes {"replacement/a" "shard-a" "replacement/nested/b" "shard-b"}
        complete (fn [_ op]
                   (cond-> (-> op (assoc :type :ok) (update :time inc))
                     (#{:before-shards :replacement-shards} (:f op)) (assoc :value hashes)))
        events (gtest/simulate test gtest/default-context (:generator test) complete)
        check #(:valid? (checker/check (:checker workload) test % {}))]
    (is (= "EC:1" (get-in test [:workload-db-env :RUSTFS_STORAGE_CLASS_STANDARD])))
    (is (= [[:seed "n2"] [:before-shards "n1"]
            [:create-bucket "n2"] [:stop "n3"] [:delete-bucket "n2"] [:restart "n3"]
            [:check-absence "n3"] [:check-remnant "n3"]
            [:swap-drive "n1"] [:degraded-read "n2"] [:restart "n1"]
            [:replacement-proof "n2"] [:replacement-shards "n1"]
            [:recovered-read "n1"] [:recovered-read "n2"] [:recovered-read "n3"]
            [:check-absence "n1"] [:check-absence "n2"] [:check-absence "n3"]]
           (mapv (juxt :f :node) (gtest/invocations events))))
    (is (true? (check events)))
    (doseq [i (keep-indexed #(when (= :ok (:type %2)) %1) events)]
      (is (false? (check (assoc-in (vec events) [i :type] :fail))) (str "failed step " i)))
    (is (thrown? clojure.lang.ExceptionInfo (replacement/workload (assoc remnant-opts :topology :4x1))))))

(deftest remnant-client-rejects-unexercised-fixtures-and-resurrection
  (let [client (:client (replacement/workload remnant-opts))
        dirs {"n1" :absent "n2" :absent "n3" :empty}
        absent {:exists? false :listed? false :control-listed? true}
        invoke (fn [f value]
                 (with-redefs-fn {#'replacement/bucket-directories! (constantly value)
                                  #'replacement/observe-s3! (constantly value)}
                   #(:type (client/invoke! client remnant-opts {:f f :node "n3"}))))]
    (is (= :ok (invoke :check-remnant dirs)))
    (is (= :fail (invoke :check-remnant (assoc dirs "n3" :absent))))
    (is (= :fail (invoke :check-remnant (assoc dirs "n3" :nonempty))))
    (is (= :fail (invoke :check-remnant (assoc dirs "n2" :empty))))
    (is (= :fail (invoke :delete-bucket nil)))
    (is (= :ok (invoke :check-absence absent)))
    (is (= :fail (invoke :check-absence (assoc absent :exists? true))))
    (is (= :fail (invoke :check-absence (assoc absent :listed? true))))
    (is (= :fail (invoke :check-absence (assoc absent :control-listed? false))))))
