;; Test-only negative control for a disposable 4x1 cluster.
;; Stop only the final verifier's endpoint after the successful restart barrier.
(require '[jepsen.cli :as cli]
         '[jepsen.client :as client]
         '[jepsen.control :as c]
         '[rustfs.jepsen.core :as core]
         '[rustfs.jepsen.db :as db])

(defrecord WithFinalOutage [delegate phase node]
  client/Client
  (open! [this test n]
    (assoc this :delegate (client/open! delegate test n) :node n))
  (setup! [_ t] (client/setup! delegate t))
  (invoke! [_ t op]
    (if (and (= phase (:f op)) (= node (last (:nodes t))))
      (do
        (println "CONTROL stopping" node "for" phase)
        (c/on-nodes t [node] (fn [test n] (c/su (db/stop-node! test n))))
        (try
          (client/invoke! delegate t op)
          (finally
            (c/on-nodes t [node] (fn [test n]
                                   (c/su (db/start-node! test n))
                                   (db/wait-ready! test n)))
            (println "CONTROL restored" node "after" phase))))
      (client/invoke! delegate t op)))
  (teardown! [_ t] (client/teardown! delegate t))
  (close! [_ t] (client/close! delegate t)))

(let [[phase & args] *command-line-args*
      test-fn (fn [opts]
                (let [test (core/rustfs-test opts)]
                  (when-not (and (= :4x1 (:topology test)) (= 4 (count (:nodes test)))
                                 (= :unversioned-overwrite-recovery (:workload test))
                                 (empty? (:faults test)))
                    (throw (IllegalArgumentException. "Use a disposable 4x1 overwrite cluster without other faults.")))
                  (update test :client ->WithFinalOutage (keyword phase) nil)))]
  (when-not (#{"versioned-tag-restart-verify" "overwrite-final-verify"} phase)
    (throw (IllegalArgumentException. "Choose versioned-tag-restart-verify or overwrite-final-verify.")))
  (cli/run! (cli/single-test-cmd {:test-fn test-fn :opt-spec core/cli-opts})
            (concat ["test" "--workload" "unversioned-overwrite-recovery"
                     "--topology" "4x1" "--concurrency" "4" "--faults" "none"
                     "--time-limit" "4" "--rate" "2"]
                    args)))
