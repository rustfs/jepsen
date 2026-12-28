(ns rustfs.jepsen.mixed-replication
  "Source-driven deletion from a legacy cluster to a distinct candidate
  cluster. Includes an explicit old versionId (#9670) and an independent
  soft-delete-only rule (#5442) and a marker-disabled control."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.util Base64]))

(defn- endpoint [test node] (topo/endpoint-url node (:s3-port test 9000)))

(defn- connect [test node]
  (s3/make-client (assoc (select-keys test [:access-key :secret-key])
                         :endpoint (endpoint test node) :timeout-ms (:request-timeout-ms test 5000))))

(defn- running-binaries! [test]
  (c/on-nodes test (:nodes test)
    (fn [_ _]
      (c/su
       (let [process (db/node-process!)
             exe (str "/proc/" (:pid process) "/exe")]
         {:process process
          :sha256 (first (str/split (c/exec :sha256sum exe) #"\s+"))
          :version (str/trim (c/exec exe :--version))})))))

(defn- config-xml [arn]
  ;; The SDK's DeleteMarkerReplication switch alone does not configure the
  ;; RustFS extension DeleteReplication used by version-specific DELETE.
  (str "<ReplicationConfiguration><Role></Role>"
       (apply str
              (for [[prefix priority marker deletion] [["wal/" 1 "Enabled" "Enabled"]
                                                        ["keep/" 2 "Disabled" "Enabled"]
                                                        ["soft/" 3 "Enabled" "Disabled"]]]
                (str "<Rule><ID>rule-" priority "</ID><Priority>" priority "</Priority>"
                     "<Status>Enabled</Status><Filter><Prefix>" prefix "</Prefix></Filter>"
                     "<DeleteMarkerReplication><Status>" marker "</Status></DeleteMarkerReplication>"
                     "<DeleteReplication><Status>" deletion "</Status></DeleteReplication>"
                     "<ExistingObjectReplication><Status>Enabled</Status></ExistingObjectReplication>"
                     "<Destination><Bucket>" arn "</Bucket></Destination></Rule>")))
       "</ReplicationConfiguration>"))

(defn- configure! [test src dst]
  (let [a (first (topo/site-a-nodes test))
        b (first (topo/site-b-nodes test))
        source (connect test a)
        target (connect test b)
        http (admin/make-http-client (:request-timeout-ms test 5000))
        req (assoc (select-keys test [:access-key :secret-key])
                   :http http :endpoint (endpoint test a))]
    (try
      (s3/ensure-bucket! source src :versioned? true)
      (s3/ensure-bucket! target dst :versioned? true)
      (let [resp (admin/set-remote-replication-target!
                  (assoc req :source-bucket src :target-bucket dst :target-endpoint (endpoint test b)
                         :target-access-key (:access-key test) :target-secret-key (:secret-key test)))
            doc (admin/response-json resp)
            arn (if (string? doc) doc (get doc "arn"))]
        (when-not (and (string? arn) (str/starts-with? arn "arn:"))
          (throw (ex-info "Replication target was not registered" {:status (:status resp)})))
        (let [xml (config-xml arn)
              md5 (.encodeToString (Base64/getEncoder)
                                   (.digest (MessageDigest/getInstance "MD5")
                                            (.getBytes xml StandardCharsets/UTF_8)))
              result (admin/admin-request!
                      (assoc req :method "PUT" :path (str "/" src "?replication")
                             :headers {"content-type" "application/xml" "content-md5" md5}
                             :body xml))]
          (when-not (#{200 204} (:status result))
            (throw (ex-info "Could not configure delete rules" {:status (:status result)})))))
      (finally (s3/close-client! source) (s3/close-client! target)
               (admin/close-http-client! http)))))

(defn- put! [conn bucket k payload]
  (let [{:keys [version-id sha256]} (s3/put-object! conn bucket k payload)]
    (when (or (str/blank? version-id) (= "null" version-id) (str/blank? sha256))
      (throw (ex-info "Expected an attributed version" {:key k})))
    {:key k :version-id version-id :sha256 sha256}))

(defn- seed! [test bucket]
  (let [conn (connect test (first (topo/site-a-nodes test)))]
    (try
      {:old (put! conn bucket "wal/archive" "old")
       :new (put! conn bucket "wal/archive" "new")
       :on (put! conn bucket "wal/marker" "on")
       :off (put! conn bucket "keep/marker" "off")
       :soft (put! conn bucket "soft/archive" "soft")}
      (finally (s3/close-client! conn)))))

(defn- mark! [conn bucket k]
  (let [r (s3/delete-object! conn bucket k)]
    (when-not (and (true? (:delete-marker? r)) (seq (:version-id r)))
      (throw (ex-info "Source did not acknowledge a delete marker" {:key k})))
    (:version-id r)))

(defn- remove-versions! [test bucket versions]
  (let [conn (connect test (first (topo/site-a-nodes test)))
        victim (get-in versions [:old :version-id])
        soft-ids [(get-in versions [:soft :version-id]) (:soft-marker versions)]]
    (try
      (when-not (every? seq (conj soft-ids victim))
        (throw (ex-info "Refusing an unattributed version DELETE" {})))
      (s3/delete-object! conn bucket "wal/archive" :version-id victim)
      (doseq [id soft-ids]
        (s3/delete-object! conn bucket "soft/archive" :version-id id))
      (let [enabled (mark! conn bucket "wal/marker")
            disabled (mark! conn bucket "keep/marker")]
        {:removed victim :removed-soft soft-ids :on-marker enabled :off-marker disabled
         :wal-control (put! conn bucket "wal/later" "after deletion")
         :keep-control (put! conn bucket "keep/later" "after disabled marker")
         :soft-control (put! conn bucket "soft/later" "after hard deletes")})
      (finally (s3/close-client! conn)))))

(defn- read! [conn bucket k id]
  (try (let [r (s3/get-object! conn bucket k :version-id id)]
         [(:version-id r) (:sha256 r)])
       (catch Exception e
         (let [{:keys [class status]} (s3/classify-exception e)]
           (if (and (= :not-found class) (= 404 status)) :absent (throw e))))))

(defn- inventory! [test node bucket seed]
  (let [conn (connect test node)]
    (try
      (let [{:keys [versions delete-markers]} (s3/list-versions! conn bucket)
            listed (fn [entries] (frequencies (map (juxt :key :version-id :latest?) entries)))]
        {:versions (listed versions)
         :markers (listed delete-markers)
         :current (into {} (for [k ["wal/archive" "wal/marker" "keep/marker" "soft/archive"]]
                             [k (read! conn bucket k nil)]))
         :soft (read! conn bucket "soft/archive" (get-in seed [:soft :version-id]))
         :older (read! conn bucket "wal/archive" (get-in seed [:old :version-id]))})
      (finally (s3/close-client! conn)))))

(defn- expected [seed deletion source?]
  (let [{:keys [old new on off soft soft-marker]} seed
        {:keys [on-marker off-marker wal-control keep-control soft-control]} deletion
        keep-soft? (not (and deletion source?))
        version (fn [v latest?] [(:key v) (:version-id v) latest?])
        object (juxt :version-id :sha256)]
    {:versions (frequencies
                (cond-> [(version new true) (version on (nil? deletion))
                         (version off (not (and deletion source?)))]
                  keep-soft? (conj (version soft (nil? soft-marker)))
                  (nil? deletion) (conj (version old false))
                  deletion (conj (version wal-control true) (version keep-control true) (version soft-control true))))
     :markers (frequencies
               (cond-> []
                 (and soft-marker keep-soft?) (conj ["soft/archive" soft-marker true])
                 deletion (conj ["wal/marker" on-marker true])
                 (and deletion source?) (conj ["keep/marker" off-marker true])))
     :soft (if keep-soft? (object soft) :absent)
     :current {"soft/archive" (if soft-marker :absent (object soft))
               "wal/archive" (object new)
               "wal/marker" (if deletion :absent (object on))
               "keep/marker" (if (and deletion source?) :absent (object off))}
     :older (if deletion :absent (object old))}))

(defn- observations! [test src dst seed deletion wait?]
  (let [source (set (topo/site-a-nodes test))
        deadline (+ (System/nanoTime) (* 1000000000 (:time-limit test)))]
    (loop []
      ;; Keep one complete pass. Never splice successful endpoints from different passes.
      (let [rows (into {} (for [n (:nodes test)]
                            [n (inventory! test n (if (source n) src dst) seed)]))]
        (if (and wait? (< (System/nanoTime) deadline)
                 (some (fn [[n row]] (not= row (expected seed deletion (source n)))) rows))
          (do (Thread/sleep 500) (recur))
          rows)))))

(defn- witness-seed! [test source target seed]
  (let [rows (observations! test source target seed nil true)]
    (when-not (and (= (set (:nodes test)) (set (keys rows)))
                   (every? #(= % (expected seed nil true)) (vals rows)))
      (throw (ex-info "A version failed to arrive before deletion" {:rows rows})))
    rows))

(defn- victim-down! [test victim process]
  (let [rows (c/on-nodes test [victim]
               (fn [_ _]
                 (c/su
                  (c/exec :test :! :-e (str "/proc/" (:pid process) "/exe"))
                  :down)))]
    (when-not (= {victim :down} rows)
      (throw (ex-info "Missing evidence of target downtime" {:node victim})))
    rows))

(defrecord MixedClient [source target state]
  client/Client
  (open! [this _ _] this)
  (setup! [_ _])
  (invoke! [_ test {:keys [f] :as op}]
    (let [{:keys [seed deleted victim-process]} @state
          victim (last (topo/site-b-nodes test))]
      (try
        (let [result (case f
                       :mixed-prepare
                       (let [binaries (running-binaries! test)
                             _ (configure! test source target)
                             written (seed! test source)
                             baseline (witness-seed! test source target written)
                             conn (connect test (first (topo/site-a-nodes test)))
                             marker (try (mark! conn source "soft/archive")
                                         (finally (s3/close-client! conn)))
                             marked (assoc written :soft-marker marker)
                             rows (witness-seed! test source target marked)]
                         (swap! state assoc :seed marked :victim-process (get-in binaries [victim :process]))
                         {:binaries binaries :seed marked :baseline baseline :rows rows})
                       :mixed-delete
                       (when seed
                         (let [down-before (victim-down! test victim victim-process)
                               deletes (remove-versions! test source seed)
                               down-after (victim-down! test victim victim-process)
                               result (assoc deletes :outage [down-before down-after])]
                           (swap! state assoc :deleted result)
                           result))
                       :mixed-converged (when deleted (observations! test source target seed deleted true))
                       :mixed-final (when deleted {:binaries (running-binaries! test)
                                                   :rows (observations! test source target seed deleted false)}))]
          (assoc op :type :ok :value result))
        (catch Exception e
          (assoc op :type :fail :error [:replication-operation-failed f (select-keys (ex-data e) [:status :rows])])))))
  (teardown! [_ _])
  (close! [_ _]))

(defn- correct-binaries? [test binaries]
  (let [source (set (topo/site-a-nodes test))]
    (and (seq (:source-sha256 test)) (seq (:candidate-sha256 test))
         (not= (:source-sha256 test) (:candidate-sha256 test))
         (= (set (:nodes test)) (set (keys binaries)))
         (every? (fn [[n {:keys [sha256 version process]}]]
                   (and (pos-int? (:pid process)) (seq (:start-ticks process))
                        (if (source n)
                          (and (= sha256 (:source-sha256 test))
                               (re-find #"(?<![0-9.])1\.0\.3(?![0-9.])" (str version)))
                          (= sha256 (:candidate-sha256 test)))))
                 binaries))))

(defn replication-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [source (set (topo/site-a-nodes test))
            target (topo/site-b-nodes test)
            victim (last target)
            ops (filterv #(and (not= :invoke (:type %))
                               (or (not= :nemesis (:process %)) (map? (:value %))
                                   (= :all-nodes-ready (:value %)))) history)
            [before kill-op deletion restart ready converged final] (map :value ops)
            seed (:seed before)
            nodes (set (:nodes test))
            rows [(:baseline before) (:rows before) converged (:rows final)]
            complete? (and (= :dual-3x2 (:topology test)) (= 3 (count source) (count target))
                           (= 6 (count nodes))
                           (= [:mixed-prepare :kill :mixed-delete :start :wait-cluster-ready
                               :mixed-converged :mixed-final] (mapv :f ops))
                           (= {victim :killed} kill-op) (= {victim :started} restart)
                           (= :all-nodes-ready ready)
                           (= [{victim :down} {victim :down}] (:outage deletion))
                           (not= (get-in before [:binaries victim :process])
                                 (get-in final [:binaries victim :process]))
                           (correct-binaries? test (:binaries before))
                           (correct-binaries? test (:binaries final))
                           (every? #(= nodes (set (keys %))) rows)
                           (every? #(and (seq (:version-id %)) (seq (:sha256 %)))
                                   (concat ((juxt :old :new :on :off :soft) seed)
                                           ((juxt :wal-control :keep-control :soft-control) deletion)))
                           (not= (get-in seed [:old :version-id]) (get-in seed [:new :version-id]))
                           (= (:removed deletion) (get-in seed [:old :version-id]))
                           (seq (:soft-marker seed))
                           (not= (get-in seed [:soft :version-id]) (:soft-marker seed))
                           (= [(get-in seed [:soft :version-id]) (:soft-marker seed)] (:removed-soft deletion))
                           (seq (:on-marker deletion)) (seq (:off-marker deletion)))
            errors (concat
                    (for [op ops :when (not= :nemesis (:process op)) :when (not= :ok (:type op))]
                      {:type :operation-failed :f (:f op)})
                    (when complete?
                      (for [[phase observations] (map vector [:baseline :before :recovered :final] rows)
                            [n row] observations
                            :when (not= row (expected (if (= :baseline phase) (dissoc seed :soft-marker) seed)
                                                        (when (#{:recovered :final} phase) deletion) (source n)))]
                        {:type :replication-mismatch :phase phase :node n})))]
        {:valid? (cond (seq errors) false complete? true :else :unknown)
         :errors (vec errors)}))))

(defn workload [{:keys [topology nodes pools faults upgrade-from-binary local-binary
                         source-sha256 candidate-sha256] :as opts}]
  (when-not (and (= :dual-3x2 topology) (= 1 pools) (= #{:kill} faults)
                 (= 6 (count nodes) (count (set nodes)))
                 (= 3 (count (topo/site-a-nodes opts)) (count (topo/site-b-nodes opts)))
                 (= (set nodes) (set (concat (topo/site-a-nodes opts) (topo/site-b-nodes opts))))
                 (seq upgrade-from-binary) (seq local-binary) (seq source-sha256) (seq candidate-sha256)
                 (not= source-sha256 candidate-sha256))
    (throw (ex-info "Requires --topology dual-3x2 --faults kill, a 1.0.3 source binary and pinned target" {})))
  (let [bucket (str "wal-" (random-uuid))
        victim (last (topo/site-b-nodes {:topology topology :nodes nodes}))
        one (fn [f] (gen/clients (gen/once {:f f})))
        action (fn [f] (gen/nemesis (gen/once {:type :info :f f :value [victim]})))]
    {:client (->MixedClient bucket (str bucket "-replica") (atom {}))
     :checker (replication-checker)
     :phased-generator-fn
     (fn [_ _ _]
       (gen/phases (one :mixed-prepare) (action :kill) (one :mixed-delete) (action :start)
                   (gen/nemesis (gen/once {:type :info :f :wait-cluster-ready}))
                   (one :mixed-converged) (gen/sleep 5) (one :mixed-final)))}))
