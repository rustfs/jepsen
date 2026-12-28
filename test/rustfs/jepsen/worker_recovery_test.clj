(ns rustfs.jepsen.worker-recovery-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.control :as c]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.checkpoint-retry :as retry]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.scanner-workloads :as sw]
            [rustfs.jepsen.scanner-checkers :as sc]))

(def cluster {:topology :4x1 :pools 1 :nodes ["n1" "n2" "n3" "n4"] :faults #{}
              :concurrency 4 :rate 10 :time-limit 10 :s3-port 9000})

(def retry-failure {:kind :checkpoint-failed :cause :cas-conflict})
(def requeued {:kind :requeued :cause :cas-conflict :position [0 0 4] :attempt 1 :limit 3})
(def plan {:kind :plan :epoch 2 :cycle 4})
(def completed {:kind :completed})
(def set-end {:kind :set-completed :position [0 0 4] :coverage? true :completed 1 :total 1})
(def recovery [plan completed set-end])

(deftest local-checkpoint-events
  (is (= (str "\"" @#'retry/log-filter "\"") (c/escape @#'retry/log-filter)))
  (let [line "{\"event\":\"scanner_disk_bucket_state\",\"bucket\":\"jepsen\",\"state\":\"checkpoint_retry_requeued\",\"error\":\"Precondition failed\",\"pool\":0,\"set\":0,\"cycle\":4,\"attempt\":1,\"max_attempts\":3}"]
    (is (= [(assoc requeued :time nil)] (retry/events "jepsen" line)))
    (is (empty? (retry/events "jepsen-2" line)))
    (is (empty? (retry/events "jepsen" "Scanner requeued a bucket after a checkpoint persist retry")))
    (is (empty? (retry/events "jepsen" "{\"event\":\"scanner_disk_bucket_state\",\"bucket\":\"jepsen\",\"state\":\"remote_zero_progress_requeued\"}"))))
  (doseq [cause [:cas-conflict :unconfirmed-revision]]
    (let [failed (assoc retry-failure :cause cause)
          queued (assoc requeued :cause cause)
          pair [failed queued]
          all (into pair recovery)]
      (is (:completed-retry? (retry/analyze [] pair all)))
      (is (:failed-retry? (retry/analyze [] [failed] [failed {:kind :hard-failure :cause cause}])))
      (doseq [[before during final] [[pair pair all]
                                     [[] [failed] all]
                                     [[] pair pair]
                                     [[] pair []]
                                     [[] [queued] [queued completed]]
                                     [[] [(dissoc failed :cause) queued] [(dissoc failed :cause) queued completed]]
                                     [[] [failed (assoc queued :attempt 4)]
                                      [failed (assoc queued :attempt 4) completed]]]]
        (is (not (:completed-retry? (retry/analyze before during final))))))))

(deftest structured-local-checkpoint-chain
  ;; Only the set completion carries the pool/set position. A disk
  ;; completion is bucket-specific and does not include a cycle.
  (let [line (fn [event fields]
               (str "{\"fields\":{\"event\":\"" event "\"," fields "}}"))
        disk (fn [state fields]
               (line "scanner_disk_bucket_state"
                     (str "\"state\":\"" state "\"" fields)))
        bucket ",\"bucket\":\"fixture\""
        position ",\"pool\":0,\"set\":0,\"cycle\":4"
        save (line "scanner_cache_persist_state"
                   (str "\"state\":\"periodic_checkpoint_save_failed\",\"error\":\"Precondition failed\"" bucket))
        queue (disk "checkpoint_retry_requeued"
                    (str bucket position ",\"attempt\":1,\"max_attempts\":3,\"error\":\"Precondition failed\""))
        planned (disk "bucket_checkpoint_plan" (str bucket ",\"cycle\":4,\"leader_epoch\":2"))
        done (disk "scan_completed" bucket)
        end (disk "set_scan_completed"
                  (str position ",\"completed_buckets\":1,\"total_buckets\":1,\"coverage_complete\":true"))
        inside (retry/events "fixture" (str save "\n" queue))
        final (into inside (retry/events "fixture" (str planned "\n" done "\n" end)))]
    (is (= [retry-failure requeued plan completed set-end] (mapv #(dissoc % :time) final)))
    (is (:completed-retry? (retry/analyze [] inside final)))
    (is (empty? (retry/events "other" (str planned "\n" done))))))

(deftest retry-requires-correlated-recovery
  (let [pair [retry-failure requeued]
        receipt (fn [suffix] (retry/analyze [] pair (into pair suffix)))
        twice (into pair [plan retry-failure (assoc requeued :attempt 2)])]
    (is (:completed-retry? (retry/analyze [] twice (into twice recovery))))
    (doseq [unrelated [[completed]
                       [completed set-end]
                       [plan completed]
                       [plan plan completed set-end]
                       [(assoc plan :cycle 5) completed set-end]
                       [plan completed (assoc set-end :position [0 0 5])]
                       [plan completed (assoc set-end :position [0 1 4])]
                       [plan completed (assoc set-end :coverage? false)]
                       [plan completed (assoc set-end :completed 0)]
                       [plan set-end plan completed set-end]
                       [plan (assoc plan :epoch 3) completed set-end]
                       [plan completed retry-failure set-end]
                       [plan retry-failure (assoc requeued :attempt 3) plan completed set-end]
                       [plan retry-failure (assoc requeued :cause :unconfirmed-revision) plan completed set-end]]]
      (is (:unmatched-retry? (receipt unrelated)) (pr-str unrelated))
      (is (not (:completed-retry? (receipt unrelated)))))
    (doseq [orphan [retry-failure requeued]]
      (let [inside (conj pair orphan)
            result (retry/analyze [] inside (into inside recovery))]
        (is (:unmatched-retry? result))
        (is (not (:completed-retry? result)))))
    (let [missing-first [retry-failure (assoc requeued :attempt 2)]]
      (is (:unmatched-retry? (retry/analyze [] missing-first (into missing-first recovery)))))
    (is (:unmatched-retry? (receipt (conj recovery retry-failure))))
    (is (not (:completed-retry? (receipt (conj recovery {:kind :hard-failure})))))))

(deftest checkpoint-evidence
  (let [check #(:valid? (checker/check (sc/scanner-local-checkpoint-retry-checker) cluster % {}))
        status {:observed-objects 1560 :expected-objects 1560 :dirty-pending-buckets 0
                :expected-bytes 31200 :observed-bytes 31200
                :snapshot-fresh? true :certificate [2 5] :inventory-matches? true}
        empty-logs (zipmap (:nodes cluster) (repeat []))
        window (assoc empty-logs "n2" [retry-failure requeued])
        nem (fn [f v] {:process :nemesis :f f :type :info :value v})
        put {:f :scanner-put :process 1 :value {:key "ckpt-retry/key"}}
        rows (into [(nem :slow-disk {:node "n1" :dir "/data" :mode "io-stress"})
                    {:f :checkpoint-open :type :ok :value empty-logs}
                    (assoc put :type :invoke)
                    (assoc put :type :ok)
                    {:f :checkpoint-close :type :ok :value window}
                    (nem :restore-slow-disk nil)
                    (nem :restore-slow-disk [["n1" "/data"]])
                    (nem :wait-cluster-ready :all-nodes-ready)
                    {:f :scanner-usage-fence :type :ok :value {:node "n1" :epoch 2 :cycle 4}}]
                   (for [n (:nodes cluster)]
                     {:f :scanner-local-checkpoint-retry-verify :type :ok
                      :value (assoc status :node n :events (into (window n) recovery))}))]
    (is (true? (check rows)))
    (testing "an unpaired conflict at another node cannot hide behind n2's complete chain"
      (is (= :unknown (check (-> rows
                                 (assoc-in [4 :value "n3"] [retry-failure])
                                 (assoc-in [11 :value :events] [retry-failure completed]))))))
    (testing "a lone hard failure or exhaustion forbids success, even without any retry"
      (doseq [kind [:hard-failure :exhausted]]
        (is (false? (check (-> rows (assoc-in [4 :value] empty-logs)
                               (assoc-in [10 :value :events] [{:kind kind}])))))
        (is (false? (check (update-in rows [10 :value :events] conj {:kind kind}))))
        (let [fault-at-close (assoc-in rows [4 :value "n4"] [{:kind kind}])]
          (is (false? (check (assoc-in fault-at-close [12 :value :events] []))))
          (is (false? (check (pop fault-at-close)))))))
    (doseq [incomplete [(rest rows) (pop rows) (assoc-in rows [10 :value :events] [])
                        (assoc-in rows [1 :value] window)
                        (assoc-in rows [4 :value] empty-logs)
                        (assoc-in rows [2 :process] 2)
                        (assoc-in rows [3 :type] :fail)
                        (assoc-in rows [6 :value] [["n2" "/data"]])
                        (assoc-in rows [7 :value] nil)
                        (assoc-in rows [8 :type] :fail)
                        (assoc-in rows [10 :value :certificate] [2 4])
                        (assoc-in rows [10 :value :certificate] [3 5])
                        (assoc-in rows [10 :value :snapshot-fresh?] false)
                        (assoc-in rows [10 :value :node] "n4")
                        (update-in rows [10 :value] dissoc :observed-objects)
                        (update-in rows [10 :value] dissoc :expected-objects)]]
      (is (= :unknown (check incomplete))))
    (is (false? (check (assoc-in rows [9 :type] :fail))))
    (let [hard [retry-failure {:kind :hard-failure :cause :cas-conflict}]]
      (is (false? (check (-> rows (assoc-in [4 :value "n2"] hard) (assoc-in [10 :value :events] hard))))))
    (doseq [bad [{:dirty-pending-buckets 1} {:events [{:kind :exhausted}]}
                 {:observed-objects 3} {:inventory-matches? false}
                 {:observed-bytes 4} {:expected-objects 1561 :observed-objects 1561}]]
      (is (false? (check (update-in rows [9 :value] merge bad)))))))

(deftest checkpoint-requires-published-snapshot
  (let [test (assoc cluster :workload :scanner-local-checkpoint-retry :usage-wait-sec 0)
        published {"metrics" {"current_cycle" 0 "leader_lock_held_by_this_process" true
                              "usage_publication" {"scanner_epoch" 2 "cycle" 4}}}
        snapshot {"snapshot_view" true "usage_snapshot_complete" true "usage_snapshot_converged" true
                  "buckets_usage" {"bucket" {"usage_certification" {"epoch" 2 "cycle" 5}
                                             "usage_value_state" "certified" "objects_count" 16}}}
        reply (atom published)
        seen (atom nil)]
    (with-redefs-fn {#'sw/probe-admin (fn [_ _ _ path] (reset! seen path) @reply)
                     #'admin/response-json identity}
      (fn []
        (let [fence (#'sw/wait-for-usage-leader nil test)
              sample #(:measured (#'sw/wait-for-certified-usage nil (assoc test :snapshot-view? true)
                                                                 "endpoint" "bucket" fence))]
          (is (= {:node "n1" :epoch 2 :cycle 4} fence))
          (reset! reply snapshot)
          (is (= 16 (:observed-objects (sample))))
          (is (= (str (:data-usage admin/paths) "?view=snapshot") @seen))
          (swap! reply dissoc "snapshot_view")
          (is (nil? (sample))))))))

(deftest explicit-checkpoint-workload
  (let [test (core/rustfs-test (assoc cluster :workload :scanner-local-checkpoint-retry
                                      :faults #{:slow-disk} :time-limit 2))
        scheduled (remove #(= :ok (:type %))
                          (gtest/perfect* test (gtest/n+nemesis-context 4) (:generator test)))]
    (is (= "1000000" (get-in test [:workload-db-env :RUSTFS_SCANNER_BUCKET_QUANTUM_ENTRIES])))
    (is (= [:slow-disk :checkpoint-open :scanner-put :checkpoint-close :restore-slow-disk
            :wait-cluster-ready :scanner-usage-fence :scanner-local-checkpoint-retry-verify]
           (dedupe (map :f scheduled))))
    (is (= (frequencies (:nodes test)) (frequencies (map :target-node (take-last 4 scheduled)))))))
