(ns rustfs.jepsen.rpc-clock-recovery
  "Cluster-wide wall-clock correction with active internode RPCs (RustFS #11014)."
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defrecord ClockClient [bucket node conn]
  client/Client
  (open! [this test n]
    (assoc this :node n
           :conn (s3/make-client {:endpoint (topo/endpoint-url n (:s3-port test))
                                  :access-key (:access-key test)
                                  :secret-key (:secret-key test)
                                  :timeout-ms (:request-timeout-ms test 5000)})))
  (setup! [_ _] (s3/ensure-bucket! conn bucket))
  (invoke! [_ {:keys [nodes]} op]
    (let [phase (:f op)
          key (str (name phase) "/" node)
          peer (nth nodes (mod (inc (.indexOf nodes node)) (count nodes)))
          seed (str "baseline/" peer)]
      (try
        (s3/put-object! conn bucket key key)
        (let [fresh? (= key (:body (s3/get-object! conn bucket key)))
              prior? (or (= phase :baseline) (= seed (:body (s3/get-object! conn bucket seed))))]
          (assoc op :type (if (and fresh? prior?) :ok :fail)
                 :value node :fresh? fresh? :prior? prior?))
        (catch Exception e
          (assoc op :type :fail :value node
                 :error (select-keys (s3/classify-exception e) [:class :code :status]))))))
  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn)))

(defn- schedule [nodes]
  (let [probe #(gen/clients (gen/each-node (gen/once {:type :invoke :f %})))
        bump #(gen/nemesis (gen/once {:type :info :f :bump-clock
                                      :value (zipmap nodes (repeat (* 1000 %)))}))]
    ;; Probe immediately, before any readiness barrier or NTP cleanup can hide the outage.
    (gen/phases (probe :baseline)
                (bump 240) (probe :control-peak)
                (bump -240) (probe :control-restored)
                (bump 360) (probe :peak)
                (bump -360) (probe :restored)
                (bump 720) (probe :second-peak)
                (bump -720) (probe :second-restored))))

(defn- offsets-match? [nodes offsets seconds]
  (and (= (set nodes) (set (keys offsets)))
       (every? #(and (number? %) (<= (abs (- % seconds)) 2)) (vals offsets))))

(defn- verdict [nodes history]
  (let [events (filter #(if (= :nemesis (:process %))
                          (and (= :bump-clock (:f %)) (:clock-offsets %))
                          (not= :invoke (:type %))) history)
        groups (partition-by :f events)
        phases (mapv (comp :f first) groups)
        bumps (filter #(= :bump-clock (:f %)) events)
        probes (remove #(= :bump-clock (-> % first :f)) groups)
        complete? (and (= [:baseline :bump-clock :control-peak :bump-clock :control-restored
                           :bump-clock :peak :bump-clock :restored
                           :bump-clock :second-peak :bump-clock :second-restored] phases)
                       (= 6 (count bumps))
                       (every? true? (map #(offsets-match? nodes (:clock-offsets %1) %2)
                                          bumps [240 0 360 0 720 0])))
        failed (for [group probes
                     :when (or (not-every? #(= :ok (:type %)) group)
                               (not= (frequencies nodes) (frequencies (map :value group))))]
                 (:f (first group)))
        elapsed (when complete?
                  (mapv #(- (:time (last %2)) (:time %1))
                        (take-nth 2 (rest bumps))
                        (take-nth 2 (drop 2 probes))))]
    {:valid? (and complete? (empty? failed) (every? #(<= 0 % 30000000000) elapsed))
     :clock-sequence-confirmed? complete?
     :failed-phases (vec failed)
     :recovery-ns (last elapsed)
     :all-recovery-ns elapsed}))

(defn workload [{:keys [nodes topology pools faults concurrency]}]
  (when-not (and (= :4x1 topology) (= 1 pools) (= 4 (count (set nodes)))
                 (= #{:clock} faults) (>= concurrency 4))
    (throw (ex-info "Use four independent disposable VMs, --topology 4x1 --pools 1 --faults clock --concurrency 4." {})))
  {:client (->ClockClient (str "rpc-clock-" (random-uuid)) nil nil)
   :phased-generator-fn (fn [_ _ _] (schedule nodes))
   :checker (reify checker/Checker
              (check [_ _ history _] (verdict nodes history)))})
