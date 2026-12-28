;; Recheck a saved run with clojure.main scripts/check-overwrite-recovery.clj DIR FAULT.
(require '[clojure.edn :as edn]
         '[clojure.java.io :as io]
         '[jepsen.checker :as checker]
         '[jepsen.history :as h]
         '[rustfs.jepsen.checker :as rcheck])

(defn check! [ok message]
  (when-not ok (throw (ex-info message {}))))

(defn read-history [file]
  (with-open [r (java.io.PushbackReader. (io/reader file))]
    (into [] (take-while #(not= ::end %)) (repeatedly #(edn/read {:eof ::end} r)))))

(defn nemesis-replies [ops]
  ;; Jepsen records both the call and its reply as :info.
  (for [[call reply] (partition-all 2 (filter #(= :nemesis (:process %)) ops))]
    (do (check! (and (= :info (:type call) (:type reply)) (= (:f call) (:f reply))
                     (not (:error reply)) (not (:exception reply)))
                (str "Incomplete nemesis operation at " (:index call)))
        (assoc reply :called (:index call)))))

(defn cycle-ok? [fault nodes a b]
  (case fault
    ("kill" "pause")
    (and (map? a) (seq a) (every? nodes (keys a))
         (every? #{(if (= fault "kill") :killed :paused)} (vals a))
         (map? b) (= nodes (set (keys b)))
         (every? #{(if (= fault "kill") :started :resumed)} (vals b)))
    "partition"
    (and (= :isolated (first a)) (map? (second a))
         (some (fn [[node peers]] (and (nodes node) (some (disj nodes node) peers))) (second a))
         (= :network-healed b))
    "drive"
    (and (nodes (:node a)) (= "/var/lib/rustfs/data1" (:dir a))
         (some #{[(:node a) (:dir a)]} b))))

(defn check-faults! [fault nodes ops ec2-start]
  (let [replies (nemesis-replies ops)]
    (if (= "none" fault)
      (check! (empty? replies) "Unexpected nemesis in baseline")
      (let [[start stop] ({"kill" [:kill :start] "pause" [:pause :resume]
                          "partition" [:start-partition :stop-partition]
                          "drive" [:fail-drive :restore-drive]} fault)
            ready (last replies)
            cycles (filter #(= start (:f (first %))) (partition 2 1 replies))]
        (check! (and start (number? ec2-start) (= :wait-cluster-ready (:f ready)) (= :all-nodes-ready (:value ready))
                     (< (:index ready) ec2-start)
                     (every? #{start stop} (map :f (butlast replies))))
                "Expected fault, recovery and readiness before EC:2")
        (check! (seq cycles) "No completed fault injection")
        (doseq [[inject heal] cycles]
          (check! (and (= stop (:f heal)) (cycle-ok? fault nodes (:value inject) (:value heal)))
                  (str "Missing or mismatched recovery at " (:index inject))))
        ;; Use invocation time even when a PUT completes after recovery.
        (let [calls (for [op ops
                          :when (and (= :invoke (:type op)) (= :overwrite-put (:f op))
                                     (some (fn [[inject heal]]
                                             (< (:index inject) (:index op) (:called heal))) cycles))]
                      op)
              acknowledged (count (for [call calls
                                        :let [reply (h/completion ops call)]
                                        :when (and (= :overwrite-put (:f reply)) (= :ok (:type reply)))]
                                    reply))]
          (prn {:fault fault :cycles (count cycles) :puts-during-fault (count calls)
                :acknowledged-during-fault acknowledged :zero-acknowledgements? (zero? acknowledged)})
          (check! (seq calls) "No overwrite PUT started during a confirmed fault")
          ;; A 2+2 network split leaves neither side with the three required writers.
          (check! (or (= "partition" fault) (pos? acknowledged))
                  "No acknowledged overwrite PUT started during a confirmed fault"))))))

(let [[dir fault] *command-line-args*
      file #(io/file dir %)
      result (edn/read-string (slurp (file "results.edn")))
      workload (:workload result)
      ops (h/history (read-history (file "history.edn")))
      events (fn [f t] (filter #(and (= f (:f %)) (= t (:type %))) ops))
      ec2 (first (events :ec2-split-slowtail-probe :ok))
      restart (first (events :overwrite-restart-barrier :ok))
      nodes (set (get-in restart [:value :nodes]))
      endpoints (set (keys (get-in ec2 [:value :endpoint-shas])))]
  ;; Preserve coverage diagnostics even when the CLI reported a violation.
  (check-faults! fault nodes ops (:index (first (events :ec2-split-slowtail-probe :invoke))))
  (check! (and ec2 restart) "Missing a successful EC:2 probe or restart")
  (check! (and (apply < (map :index ops)) (true? (get-in restart [:value :restarted?]))
               (< (:index ec2) (:index restart))
               (= 4 (count nodes) (count endpoints))
               (= 2 (get-in ec2 [:value :required-offline]))
               (= nodes (set (map #(second (re-matches #"http://(.+):[0-9]+" %)) endpoints))))
          "Expected the same four hosts for EC:2 and restart")
  (let [port (.getPort (java.net.URI/create (first endpoints)))
        test {:topology :4x1 :pools 1 :nodes (get-in restart [:value :nodes]) :s3-port port}
        replay (checker/check (rcheck/unversioned-overwrite-recovery-checker) test ops {})]
    (check! (= workload replay)
            (str "Workload replay disagrees with saved result: "
                 (select-keys replay [:valid? :errors :missing-final-endpoints :missing-tag-endpoints]))))
  (check! (zero? (edn/read-string (slurp (file "exit-code")))) "Jepsen exited unsuccessfully")
  (check! (and (true? (:valid? result))
               (every? #(true? (workload %)) [:valid? :restart-observed? :seed-complete? :split-confirmed?])
               (true? (get-in result [:nemesis-exceptions :valid?]))
               (pos-int? (:acknowledged-overwrites workload))
               (= (:acknowledged-overwrites workload) (count (events :overwrite-put :ok)))
               (= 4 (:verified-endpoints workload) (:tag-restart-verifies workload))
               (= #{} (:missing-final-endpoints workload) (:missing-tag-endpoints workload)))
          "Expected valid overall and workload results with four complete endpoints per phase")
  (doseq [f [:versioned-tag-restart-verify :overwrite-final-verify]]
    (let [calls (events f :invoke) replies (events f :ok)]
      (check! (and (= 4 (count calls) (count replies))
                   (every? #(< (:index restart) (:index %)) calls)
                   (= endpoints (set (map #(get-in % [:value :endpoint]) replies))))
              (str "Incomplete post-restart coverage for " f))))
  (println fault "verified both phases on" (sort endpoints)))

(shutdown-agents)
