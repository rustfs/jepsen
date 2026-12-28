(ns rustfs.jepsen.scanner-hdd-debt-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as cli]
            [jepsen.client :as client]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.scanner-hdd-debt :as debt]
            [rustfs.jepsen.scanner-workloads :as sw]))

(def nodes ["127.0.0.1" "127.0.0.2" "127.0.0.3" "127.0.0.4"])
(def config {:nodes nodes :topology :4x1 :pools 1 :faults #{:slow-disk}
             :scanner-hdd-debt-log "missing-debt-log.jsonl"})
(def leader {:node (first nodes) :epoch 1 :cycle 2})
(def row {"metric" debt/metric-name "ip" (first nodes) "pool" "0" "set" "0"
          "value" 0.0M "point_ns" 1001M "received_ns" 1002M})

(defn latest [& rows]
  (#'debt/latest rows (first nodes) (first nodes) 1000 1100))

(deftest optional-controller-log
  (let [parse #(cli/parse-opts % core/cli-opts)]
    (is (nil? (get-in (parse []) [:options :scanner-hdd-debt-log])))
    (is (= "/tmp/gauge.jsonl"
           (get-in (parse ["--scanner-hdd-debt-log" "/tmp/gauge.jsonl"])
                   [:options :scanner-hdd-debt-log]))))
  (is (nil? (debt/read-sample! config leader leader)))
  (is (debt/valid-sample? {} {}))
  (is (not (debt/valid-sample? config {:bucket-failure-debt 0})))
  (doseq [bad [{:topology :4x2} {:pools 2} {:nodes (pop nodes)}
               {:nodes (conj (pop nodes) (first nodes))}]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (sw/scanner-hdd-convergence-workload (merge config bad))))))

(deftest exact-current-leader-gauge
  (is (= 0 (:value (latest row))))
  (is (= 2 (:value (latest (assoc row "value" 2 "point_ns" 1003 "received_ns" 1004)
                           (assoc row "received_ns" 1005)))))
  (is (nil? (latest row (assoc row "point_ns" 1002 "value" 0.5M))))
  (doseq [bad [{"metric" "other"} {"ip" (last nodes)} {"pool" "1"} {"set" nil}
               {"point_ns" 1000} {"point_ns" 1003} {"received_ns" 1101}
               {"value" nil} {"value" -1} {"value" "0"} {"value" 0.1M}]]
    (is (nil? (latest (merge row bad))) (str bad))))

(deftest tail-only-after-verification
  (let [file (java.io.File/createTempFile "hdd-debt" ".jsonl")
        test (assoc config :scanner-hdd-debt-log (.getPath file))
        first-read? (atom true)]
    (try
      ;; A previously written record with a higher timestamp cannot win.
      (spit file "{\"ip\":\"127.0.0.1\",\"metric\":\"rustfs_scanner_bucket_failure_debt\",\"pool\":\"0\",\"set\":\"0\",\"point_ns\":1004,\"received_ns\":1005,\"value\":0}\n")
      (with-redefs [debt/now-ns
                    (fn []
                      (if (compare-and-set! first-read? true false)
                        (do
                          (spit file "{\"ip\":\"127.0.0.1\",\"metric\":\"rustfs_scanner_bucket_failure_debt\",\"pool\":\"0\",\"set\":\"0\",\"point_ns\":1001,\"received_ns\":1002,\"value\":1.0}\n" :append true)
                          1000)
                        1100))]
        (is (= 1 (:value (debt/read-sample! test leader leader)))))
      (finally (.delete file)))))

(deftest final-read-rechecks-leadership
  (let [verify (fn [end failed-node]
                 (let [polls (atom 0)
                       cl (sw/->ScannerJepsenClient nil nil nil "bucket" :scanner-hdd-convergence
                                                    (atom {:written {} :hdd-fence leader}))]
                   (with-redefs [sw/hdd-replica (fn [_ _ _ _ _ n]
                                                  (if (= n failed-node) {:error "timeout"}
                                                      {:usage-state :certified}))
                                 sw/hdd-orphan-observations (constantly {})
                                 sw/hdd-leader (fn [& _] (if (= 1 (swap! polls inc)) leader end))
                                 debt/read-sample! (constantly (latest row))]
                     (:value (client/invoke! cl config {:f :scanner-hdd-verify :type :invoke})))))
        result (verify leader nil)]
    (is (debt/valid-sample? config result))
    (is (= 0 (:bucket-failure-debt result)))
    (doseq [bad [(verify (assoc leader :node (last nodes)) nil)
                 (verify (assoc leader :epoch 2) nil)
                 (verify leader (last nodes))
                 (assoc result :bucket-failure-debt 1)
                 (assoc-in result [:debt-sample :leader] (last nodes))
                 (assoc-in result [:debt-sample :after-ns] 1001)]]
      (is (not (debt/valid-sample? config bad))))))
