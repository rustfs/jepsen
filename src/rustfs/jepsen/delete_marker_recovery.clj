(ns rustfs.jepsen.delete-marker-recovery
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.io IOException]))

(def ^:private object-key "suspended-delete-history")

(defn- admin-options [test http node]
  {:http http
   :endpoint (topo/endpoint-url node (:s3-port test 9000))
   :access-key (:access-key test)
   :secret-key (:secret-key test)
   :timeout-ms (max 10000 (:request-timeout-ms test 15000))})

(defn- null-version? [version-id]
  (or (str/blank? version-id)
      (#{"null" "00000000-0000-0000-0000-000000000000"} version-id)))

(defn- mrf-observation [opts]
  (let [doc (admin/response-json (admin/mrf-status! opts))
        nodes (get doc "nodes")
        counts (into {}
                     (for [node nodes
                           :let [id (get node "nodeId")
                                 summary (get-in node ["reply" "summary"])
                                 active (get summary "activeResponsibilityCount")
                                 bytes (get summary "responsibilityBytes")]
                           :when (and (= "ok" (get node "state"))
                                      (not (str/blank? id))
                                      (true? (get summary "checkpointReadable"))
                                      (number? active)
                                      (number? bytes))]
                       [id {:active active :bytes bytes}]))]
    {:complete? (and (true? (get doc "pageComplete"))
                     (nil? (get doc "nextCursor"))
                     (number? (get doc "expectedNodes"))
                     (== (get doc "expectedNodes") (count nodes) (count counts)))
     :counts counts}))

(defn- empty-mrf? [node-count {:keys [complete? counts]}]
  (and complete? (= node-count (count counts))
       (every? #(and (zero? (:active %)) (zero? (:bytes %))) (vals counts))))

(defn- degraded-mrf? [{:keys [counts]}]
  (boolean (some #(and (pos? (:active %)) (pos? (:bytes %))) (vals counts))))

(defn- wait-for-mrf [opts match?]
  (let [deadline (+ (System/nanoTime) 90000000000)]
    (loop []
      (let [sample (try (mrf-observation opts) (catch IOException _ nil))]
        (cond
          (match? sample) sample
          (< (System/nanoTime) deadline) (do (Thread/sleep 500) (recur))
          :else (throw (ex-info "Expected MRF state was not observed" {:sample sample})))))))

(defn- latest-missing? [conn bucket]
  (try
    (s3/get-object! conn bucket object-key)
    false
    (catch Exception e
      (if (= :not-found (:class (s3/classify-exception e)))
        true
        (throw e)))))

(defrecord DeleteMarkerRecoveryClient [bucket node conn http seed]
  client/Client
  (open! [this test n]
    (assoc this :node n
                :conn (s3/make-client (admin-options test nil n))
                :http (admin/make-http-client 5000)))

  (setup! [_ _test])

  (invoke! [_ test op]
    (try
      (let [coordinator (first (:nodes test))
            opts (admin-options test http coordinator)
            value (case (:f op)
                    :seed-marker-history
                    (with-open [writer (s3/make-client opts)]
                      (s3/ensure-bucket! writer bucket :versioned? true)
                      (let [original (s3/put-object! writer bucket object-key
                                                    (s3/deterministic-payload-bytes 1 4096))
                            version (:version-id original)]
                        (when (null-version? version)
                          (throw (ex-info "Expected explicit version from seed PUT" {})))
                        (s3/set-bucket-versioning! writer bucket :suspended)
                        (reset! seed (select-keys original [:version-id :sha256]))))

                    :delete-marker
                    (with-open [writer (s3/make-client opts)]
                      (select-keys (s3/delete-object! writer bucket object-key)
                                   [:delete-marker? :version-id]))

                    (:mrf-empty-before :mrf-empty-after)
                    (wait-for-mrf opts (partial empty-mrf? (count (:nodes test))))

                    :mrf-degraded
                    (wait-for-mrf opts degraded-mrf?)

                    :verify-marker-history
                    (let [{:keys [version-id]} @seed
                          {:keys [versions delete-markers]} (s3/list-versions! conn bucket)]
                      {:node node
                       :latest-missing? (latest-missing? conn bucket)
                       :older-sha256 (:sha256 (s3/get-object! conn bucket object-key :version-id version-id))
                       :versions (mapv #(select-keys % [:key :version-id :latest?]) versions)
                       :markers delete-markers}))]
        (assoc op :type :ok :value value))
      (catch Exception e
        (assoc op :type :fail :error (.getMessage e)))))

  (teardown! [_ _test])

  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn marker-recovery-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [[seed :as seeds] (filter #(and (= :ok (:type %)) (= :seed-marker-history (:f %))) history)
            {:keys [version-id sha256]} (:value seed)
            deletes (filter #(and (= :ok (:type %)) (= :delete-marker (:f %))) history)
            [before degraded after] (map :index deletes)
            isolate (some #(when (= (second (:nodes test)) (get-in % [:value :isolated-node])) %) history)
            rejoin (some #(when (= (second (:nodes test)) (get-in % [:value :rejoined-node])) %) history)
            [empty-before] (filter #(and (= :ok (:type %)) (= :mrf-empty-before (:f %))) history)
            [degraded-mrf] (filter #(and (= :ok (:type %)) (= :mrf-degraded (:f %))) history)
            [empty-after] (filter #(and (= :ok (:type %)) (= :mrf-empty-after (:f %))) history)
            final-reads (filter #(and (= :ok (:type %)) (= :verify-marker-history (:f %))) history)
            nodes (set (map #(get-in % [:value :node]) final-reads))
            failures (filter #(and (= :fail (:type %)) (not= :nemesis (:process %))) history)
            correct-marker? (fn [{:keys [key latest? version-id]}]
                              (and (= object-key key) latest? (= "null" version-id)))
            valid-read? (fn [{:keys [latest-missing? older-sha256 versions markers]}]
                          (and latest-missing?
                               (= sha256 older-sha256)
                               (= [{:key object-key :version-id version-id :latest? false}] versions)
                               (= 1 (count markers))
                               (correct-marker? (first markers))))
            bad-reads (into [] (comp (map :value) (remove valid-read?)) final-reads)
            ordered (mapv #(if (map? %) (:index %) %)
                          [seed before empty-before isolate degraded degraded-mrf rejoin after empty-after])
            valid-history? (and (= 1 (count seeds))
                                (not (null-version? version-id))
                                (not (str/blank? sha256))
                                (= 3 (count deletes))
                                (every? (fn [{:keys [value]}]
                                          (and (:delete-marker? value) (null-version? (:version-id value))))
                                        deletes)
                                (every? integer? ordered)
                                (apply < ordered)
                                (empty-mrf? (count (:nodes test)) (:value empty-before))
                                (degraded-mrf? (:value degraded-mrf))
                                (empty-mrf? (count (:nodes test)) (:value empty-after))
                                (every? #(> (:index %) (:index empty-after)) final-reads))]
        {:valid? (and valid-history? (empty? failures) (empty? bad-reads)
                      (= (set (:nodes test)) nodes) (= (count nodes) (count final-reads)))
         :valid-delete-history? valid-history?
         :marker-deletes (mapv :value deletes)
         :isolated-node (get-in isolate [:value :isolated-node])
         :rejoined-node (get-in rejoin [:value :rejoined-node])
         :mrf-before (:value empty-before)
         :mrf-degraded (:value degraded-mrf)
         :mrf-after (:value empty-after)
         :verified-nodes nodes
         :bad-reads bad-reads
         :failures (mapv #(select-keys % [:f :error]) failures)}))))

(defn workload [{:keys [nodes topology pools faults]}]
  (when-not (and (= :4x4 topology) (= 1 pools) (= #{:stale-disk-rejoin} faults))
    (throw (ex-info "Delete-marker recovery requires --topology 4x4 --pools 1 --faults stale-disk-rejoin"
                    {:topology topology :pools pools :faults faults})))
  (let [bucket (str "delete-marker-rejoin-" (random-uuid))
        seed (atom nil)
        one-client (fn [f] (gen/clients (gen/once {:type :invoke :f f})))]
    {:client (->DeleteMarkerRecoveryClient bucket nil nil nil seed)
     :checker (marker-recovery-checker)
     :db-env {:RUSTFS_HEAL_MRF_ENABLE "true"}
     :phased-generator-fn
     (fn [_ _ recovery-gen]
       (gen/phases
        (one-client :seed-marker-history)
        (one-client :delete-marker)
        (one-client :mrf-empty-before)
        (gen/nemesis (gen/once {:type :info :f :isolate-stale-node :value {:node (second nodes)}}))
        (one-client :delete-marker)
        (one-client :mrf-degraded)
        recovery-gen
        (one-client :delete-marker)
        (one-client :mrf-empty-after)
        (gen/clients (gen/each-node (gen/once {:type :invoke :f :verify-marker-history})))))}))
