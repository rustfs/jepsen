(ns rustfs.jepsen.scanner-hot-observation
  "First observation of a continuously growing bucket across scanner leader
  loss and restart (rustfs/rustfs#10810). Only fixture counters enter history."
  (:require [clojure.set :as set]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def ^:private payload (byte-array 1024))
(def ^:private usage-path (:data-usage admin/paths))
(def ^:private account-path (:account-info admin/paths))

(defn- options [test node http]
  (assoc (select-keys test [:access-key :secret-key])
         :endpoint (topo/endpoint-url node (:s3-port test 9000))
         :observation-route (admin/observation-route test)
         :timeout-ms (:request-timeout-ms test 5000)
         :http http))

(defn- read-admin [opts path]
  (let [response (admin/admin-request! (assoc opts :path path))
        doc (admin/response-json response)]
    (when-not (map? doc)
      (throw (ex-info "Missing Admin snapshot" {:path path :status (:status response)})))
    doc))

(defn- counter [n]
  ;; admin/response-json decodes numbers as BigDecimal.
  (when (number? n)
    (let [v (.longValueExact (bigdec n))]
      (when-not (neg? v) v))))

(defn- timestamp [clock]
  (let [seconds (counter (get clock "secs_since_epoch"))
        nanos (counter (get clock "nanos_since_epoch"))]
    (when (and seconds nanos (< nanos 1000000000))
      (+ (* seconds 1000) (quot nanos 1000000)))))

(defn- counts [row]
  [(counter (get row "objects_count")) (counter (get row "size"))])

(defn- snapshot [doc bucket]
  (let [rows (get doc "buckets_usage")
        measured (get rows bucket)
        cert (get measured "usage_certification")
        observed (get-in doc ["observed_buckets" bucket])
        pending (get doc "usage_snapshot_pending_buckets" [])
        unmeasured (get doc "unmeasured_buckets")]
    (when-not (and (true? (get doc "snapshot_view")) (map? rows)
                   (vector? pending) (vector? unmeasured))
      (throw (ex-info "Expected strict DataUsageInfo snapshot" {})))
    {:position (mapv #(counter (get doc %)) ["scanner_epoch" "scanner_cycle"])
     :complete? (and (true? (get doc "usage_snapshot_complete"))
                     (not (get doc "usage_snapshot_partial"))
                     (not (get doc "usage_snapshot_observational")))
     :pending? (boolean (some #{bucket} pending))
     :unmeasured? (boolean (some #{bucket} unmeasured))
     :converged? (get doc "usage_snapshot_converged")
     :totals (mapv #(counter (get doc %)) ["objects_total_count" "objects_total_size"])
     :measured-sum (reduce #(mapv + %1 (counts %2)) [0 0] (vals rows))
     :measured (when (contains? rows bucket)
                 {:counts (counts measured)
                  :state (get measured "usage_value_state")
                  :position (mapv #(counter (get cert %)) ["epoch" "cycle"])
                  :certified-at (timestamp (get cert "certified_at"))})
     :observed (when observed
                 [(counter (get observed "objects")) (counter (get observed "size"))
                  (timestamp (get observed "completed_at"))])}))

(defn- account [doc bucket]
  (let [[row :as rows] (filter #(= bucket (get % "name")) (get doc "buckets"))
        observed (get row "observed_usage")
        progress (get row "scan_progress")]
    (when-not (= 1 (count rows))
      (throw (ex-info "Missing or duplicate AccountInfo bucket" {})))
    {:estimate (when observed
                 (mapv #(counter (get observed %)) ["objects" "size" "completed_at"]))
     :counts (mapv #(counter (get row %)) ["objects" "size"])
     :state (get row "usage_value_state")
     :initial? (get row "initial_scan")
     :measured-fields? (boolean (some #(contains? row %)
                                      ["objects" "size" "usage_value_state" "usage_updated_at"]))
     :progress (when (true? (get progress "partial"))
                 [(counter (get progress "objects")) (counter (get progress "updated_at"))])}))

(defn- sample! [opts bucket]
  ;; No cross-route transaction. Fence both the publication and the independently
  ;; updated observation, never the live progress which can change between reads.
  (let [before (snapshot (read-admin opts usage-path) bucket)
        row (account (read-admin opts account-path) bucket)
        after (snapshot (read-admin opts usage-path) bucket)]
    (if (= before after)
      (assoc before :account row)
      {:raced? true})))

(defn- leader! [test http nodes]
  (let [holders (filterv (fn [node]
                           (true? (get-in (read-admin (options test node http)
                                                      (:scanner-status admin/paths))
                                          ["metrics" "leader_lock_held_by_this_process"])))
                         nodes)]
    (when-not (= 1 (count holders))
      (throw (ex-info "Expected one scanner leader" {:holders holders})))
    (first holders)))

(defn- inventory! [conn bucket]
  (let [{:keys [objects truncated?]} (s3/list-objects-v2! conn bucket :max-keys 500 :paginate? true)
        keys (mapv :key objects)]
    (when-not (and (false? truncated?) (seq keys) (= (count keys) (count (set keys)))
                   (every? #(= (alength payload) (:size %)) objects))
      (throw (ex-info "Invalid LIST result for append-only fixture" {})))
    {:keys keys :counts [(count keys) (reduce + 0 (map :size objects))]}))

(defn- quiet! [test opts conn bucket]
  (let [listed (inventory! conn bucket)
        deadline (+ (System/nanoTime) (* 1000000000 (:time-limit test)))]
    (loop []
      (let [sample (sample! opts bucket)]
        (cond
          (and (= "certified" (get-in sample [:measured :state]))
               (not (:pending? sample)) (= (:counts listed) (get-in sample [:measured :counts])))
          (assoc sample :inventory listed)

          (< (System/nanoTime) deadline) (do (Thread/sleep 1000) (recur))
          :else (throw (ex-info "No exact post-write certificate" {:last-sample sample})))))))

(defrecord HotClient [bucket victim conns http]
  client/Client
  (open! [this test _]
    ;; Keep issuing PUTs on a survivor even while the targeted node is down.
    (assoc this :http (admin/make-http-client (:request-timeout-ms test 5000))
                :conns (into {} (for [node (take 2 (:nodes test))]
                                  [node (delay (s3/make-client (options test node nil)))]))))
  (setup! [_ _])
  (invoke! [_ test op]
    (let [survivors (remove #{@victim} (:nodes test))
          node (first survivors)
          opts (options test node http)]
      (try
        (assoc op :type :ok :value
               (case (:f op)
                 :hot-create (do (s3/ensure-bucket! @(conns node) bucket) bucket)
                 :hot-put (do (s3/put-object! @(conns node) bucket (:value op) payload)
                              (:value op))
                 :hot-read (sample! opts bucket)
                 :hot-leader (reset! victim (leader! test http (:nodes test)))
                 :hot-successor (leader! test http survivors)
                 :hot-quiet (quiet! test opts @(conns node) bucket)))
        (catch Exception e
          (let [{:keys [class status code]} (s3/classify-exception e)]
            (assoc op :type (if (and (= :hot-put (:f op)) (= :indeterminate class)) :info :fail)
                      :error [class status code (select-keys (ex-data e) [:status :path :holders])]))))))
  (teardown! [_ _])
  (close! [_ _]
    (doseq [conn (vals conns) :when (realized? conn)] (s3/close-client! @conn))
    (admin/close-http-client! http)))

(defn- exact? [{:keys [measured account inventory pending? unmeasured? complete?
                       totals measured-sum position] :as sample} last-position]
  (let [cert (:position measured)]
    (and sample complete? (false? pending?) (false? unmeasured?)
         (every? #(and (= 2 (count %)) (every? nat-int? %))
                 [cert position last-position totals])
         (pos-int? (:certified-at measured))
         (pos? (compare cert last-position)) (not (pos? (compare cert position)))
         (= "certified" (:state measured) (:state account))
         (false? (:initial? account)) (= totals measured-sum)
         (= (:counts inventory) (:counts measured) (:counts account)))))

(defn- sample-error [{:keys [observed measured position totals measured-sum account
                             pending? unmeasured? converged? complete?]} previous limit]
  (let [[n bytes t] observed
        [prior-n _ prior-t] (:observed previous)]
    (cond
      measured :certified-during-churn
      (not (false? (:measured-fields? account))) :estimate-promoted
      (and complete? (not (and (= 2 (count totals)) (every? nat-int? totals)
                               (= totals measured-sum)))) :totals-leak
      (and previous (nil? observed)) :lost-observation
      (nil? observed) (when (:estimate account) :account-mismatch)
      (not (and (= 3 (count observed)) (every? pos-int? observed)
                (<= n limit) (= bytes (* n (alength payload))))) :invalid-observation
      (not= observed (:estimate account)) :account-mismatch
      (and complete? (not (and pending? unmeasured? (false? converged?)
                               (= 2 (count position)) (every? nat-int? position))))
      :invalid-pending-state
      (and previous (or (< t prior-t) (< n prior-n)
                        (and (= t prior-t) (not= observed (:observed previous)))
                        (and complete? (neg? (compare position (:position previous))))))
      :regressed-observation)))

(defn- reset-visible? [{:keys [observed account]}]
  (let [[n _ t] observed
        [progress updated] (:progress account)]
    (and (every? nat-int? [n t progress updated]) (< progress n) (>= updated t))))

(defn- check-read [{:keys [phase previous anchor writes issued] :as state} op limit]
  ;; Keep every stable read for safety. Only newer completed publications
  ;; separated by acknowledged appends count for progress.
  (let [value (:value op)
        problem (sample-error value previous (min issued limit))
        full? (and (not problem) (:complete? value) (:observed value))
        fresh? (and full? (pos? writes)
                    (or (nil? anchor)
                        (and (pos? (compare (:position value) (:position anchor)))
                             (> (last (:observed value)) (last (:observed anchor)))
                             (> (first (:observed value)) (first (:observed anchor))))))]
    (cond-> state
      problem (update :errors conj {:type problem :index (:index op)})
      full? (assoc :previous value)
      (and full? (reset-visible? value)) (assoc :reset? true)
      ;; During the outage the cluster may retain the last full observation
      ;; until all sources rejoin. It must remain readable under live PUTs.
      (and full? (= :down phase) (pos? writes)) (update :phases conj :down)
      fresh? (assoc :anchor value :writes 0)
      fresh? (update :phases conj phase))))

(defn- hot-errors [events limit]
  (let [step (fn [state {:keys [f type value] :as op}]
               (cond
                 (and (= :hot-put f) (= :invoke type)) (update state :issued inc)
                 (and (= :hot-put f) (= :ok type)) (update state :writes inc)
                 (and (= :hot-read f) (= :ok type) (not (:raced? value)))
                 (check-read state op limit)
                 (and (= :kill f) (map? value)) (assoc state :phase :down :writes 0)
                 (and (= :start f) (map? value)) (assoc state :phase :starting :writes 0)
                 (and (= :wait-cluster-ready f) (= :all-nodes-ready value))
                 (assoc state :phase :rejoined :writes 0)
                 :else state))
        {:keys [previous reset? phases errors]}
        (reduce step {:issued 0 :writes 0 :phase :before :phases #{} :errors []} events)]
    {:errors (cond-> errors
               (not= phases #{:before :down :rejoined}) (conj {:type :missing-live-phase :seen phases})
               (not reset?) (conj {:type :no-progress-reset}))
     :last-position (:position previous)}))

(defn observation-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [events (vec history)
            ops (->> events
                     (filter #(or (#{:ok :fail} (:type %))
                                  (and (= :info (:type %))
                                       (or (= :hot-put (:f %)) (map? (:value %))
                                           (= :all-nodes-ready (:value %))))))
                     vec)
            control (remove #(#{:hot-put :hot-read} (:f %)) ops)
            [_ leader kill-op successor restart ready final-op] control
            victim (:value leader)
            quiet (:value final-op)
            listed (get-in quiet [:inventory :keys])
            puts (filter #(= :hot-put (:f %)) ops)
            acked (set (map :value (filter #(= :ok (:type %)) puts)))
            issued (map :value (filter #(and (= :hot-put (:f %)) (= :invoke (:type %))) events))
            attempted (map :value puts)
            {:keys [errors last-position]} (hot-errors events (count listed))
            errors (cond-> errors
                     (or (some #(= :fail (:type %)) ops)
                         (not= [:hot-create :hot-leader :kill :hot-successor :start
                                :wait-cluster-ready :hot-quiet] (mapv :f control))
                         (not= :hot-quiet (:f (peek ops))))
                     (conj {:type :incomplete-run})
                     (not (and (every? (set (:nodes test)) [victim (:value successor)])
                               (not= victim (:value successor))
                               (= {victim :killed} (:value kill-op))
                               (= {victim :started} (:value restart))
                               (= :all-nodes-ready (:value ready))))
                     (conj {:type :missing-leader-handoff})
                     (not (and (seq acked) (seq listed)
                               (= (count listed) (count (set listed)))
                               (= (count issued) (count attempted) (count (set attempted)))
                               (= (set issued) (set attempted))
                               (set/subset? acked (set listed))
                               (set/subset? (set listed) (set attempted))
                               (= [(count listed) (* (count listed) (alength payload))]
                                  (get-in quiet [:inventory :counts]))))
                     (conj {:type :inventory-mismatch})
                     (not (exact? quiet last-position)) (conj {:type :quiet-mismatch}))]
        {:valid? (empty? errors) :errors (take 20 errors) :error-count (count errors)
         :acked (count acked) :listed (count listed)
         :raced (count (filter #(get-in % [:value :raced?]) ops))}))))

(defn workload [{:keys [nodes topology faults concurrency] :as opts}]
  (when-not (and (= #{:kill} faults) (>= (count nodes) 3) (not (topo/dual-site? topology))
                 (>= (or concurrency 0) 2))
    (throw (ex-info "Requires a single site with >=3 nodes, --faults kill and --concurrency >=2"
                    (select-keys opts [:topology :faults :concurrency]))))
  (let [victim (atom nil)
        one (fn [f] (gen/clients (gen/once {:f f})))
        target (fn [f] (gen/nemesis (gen/once (fn [_ _]
                                                (when-let [node @victim]
                                                  {:type :info :f f :value [node]})))))]
    {:client (->HotClient (str "hot-" (random-uuid)) victim nil nil)
     :db-env {:RUSTFS_SCANNER_ENABLED "true" :RUSTFS_SCANNER_CYCLE "1"
              :RUSTFS_SCANNER_START_DELAY_SECS "20" :RUSTFS_SCANNER_SPEED "fastest"
              :RUSTFS_SCANNER_DISK_IO_BUDGET_IOPS "400"}
     :checker (observation-checker)
     :phased-generator-fn
     (fn [{:keys [rate time-limit key-count]} _ _]
       (let [window #(gen/clients (gen/time-limit (/ time-limit 3.0)
                                                  (gen/delay 0.5 (gen/repeat {:f :hot-read}))))
             control (gen/phases (window) (one :hot-leader) (target :kill)
                                 (window) (one :hot-successor) (target :start)
                                 (gen/nemesis (gen/once {:type :info :f :wait-cluster-ready}))
                                 (window))
             ;; Start the first sweep under load. Never wait for a certified baseline.
             [burst stream] (split-at (or key-count 0)
                                      (map (fn [i] {:f :hot-put :value (str "live/" i)}) (range)))
             writes [burst (gen/delay (/ 1.0 rate) stream)]]
         (gen/phases
          (one :hot-create)
          (gen/shortest-any (gen/on-threads #{0 :nemesis} control)
                            (gen/on-threads (complement #{0 :nemesis}) writes))
          (one :hot-quiet))))}))
