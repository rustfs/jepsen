(ns rustfs.jepsen.suspended-versioning
  "Reproduce rustfs/rustfs#9713 with two real, non-null versions."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- listing [conn bucket key]
  (let [rows (s3/list-versions! conn bucket :prefix key)
        entries (fn [k] (mapv #(select-keys % [:key :version-id :latest?]) (k rows)))]
    {:versions (entries :versions) :markers (entries :delete-markers)}))

(defn- read-version [conn bucket key id]
  (try
    (select-keys (s3/get-object! conn bucket key :version-id id) [:status :version-id :sha256])
    (catch Exception e
      (select-keys (s3/classify-exception e) [:status :code]))))

(defn- observe! [conn bucket key]
  ;; Keep an unexpected successful GET even when the next LIST fails.
  (let [current (read-version conn bucket key nil)]
    (try
      (let [rows (listing conn bucket key)]
        (assoc rows :current current
               :historical (into {} (for [{:keys [version-id]} (:versions rows)]
                                      [version-id (read-version conn bucket key version-id)]))))
      (catch Exception e
        {:current current :list-error (s3/classify-exception e)}))))

(defn- seed! [conn bucket key]
  (s3/ensure-bucket! conn bucket)
  (s3/set-bucket-versioning! conn bucket :enabled)
  (let [v1 (:version-id (s3/put-object! conn bucket key "v1"))
        _ (s3/set-bucket-versioning! conn bucket :suspended)
        first-delete (s3/delete-object! conn bucket key)
        _ (s3/set-bucket-versioning! conn bucket :enabled)
        v2 (:version-id (s3/put-object! conn bucket key "v2"))
        _ (s3/set-bucket-versioning! conn bucket :suspended)
        before (listing conn bucket key)
        final-delete (s3/delete-object! conn bucket key)]
    {:v1 v1 :v2 v2 :first-delete first-delete :before before :final-delete final-delete
     :immediate (observe! conn bucket key)}))

(defrecord SuspendedClient [bucket key conn node]
  client/Client
  (open! [this test n]
    (assoc this :node n :conn (s3/make-client
                              (assoc (select-keys test [:access-key :secret-key])
                                     :endpoint (topo/endpoint-url n (:s3-port test 9000))
                                     :timeout-ms (:request-timeout-ms test 5000)))))
  (setup! [_ _])
  (invoke! [_ _ op]
    (try
      (assoc op :type :ok :node node :key key
             :value (case (:f op)
                      :suspended-versioning (seed! conn bucket key)
                      :suspended-read (observe! conn bucket key)))
      (catch Exception e
        (assoc op :type :info :node node :key key :error (s3/classify-exception e)))))
  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn)))

(defn- expected-rows [key {:keys [v1 v2]} deleted?]
  {:versions #{{:key key :version-id v1 :latest? false}
               {:key key :version-id v2 :latest? (not deleted?)}}
   :markers [{:key key :version-id "null" :latest? deleted?}]})

(defn- matches? [expected {:keys [versions markers]}]
  (and (= 2 (count versions)) (= (:versions expected) (set versions))
       (= (:markers expected) markers)))

(defn- inspect-read [rows digests {:keys [current historical versions markers] :as sample}]
  (let [wrong-history? (some (fn [[id sha]]
                               (let [r (get historical id)]
                                 (or (= 404 (:status r))
                                     (and (= 200 (:status r))
                                          (or (and (:sha256 r) (not= sha (:sha256 r)))
                                              (and (:version-id r) (not= id (:version-id r))))))))
                             digests)]
    (cond
      (#{200 206} (:status current)) :suspended-delete-left-newer-version
      (and versions markers (not (matches? rows sample))) :wrong-version-or-null-marker
      wrong-history? :lost-or-corrupt-version
      (and (= 404 (:status current)) (= "NoSuchKey" (:code current))
           (matches? rows sample)
           (every? (fn [[id sha]]
                     (= {:status 200 :version-id id :sha256 sha} (get historical id)))
                   digests)) :verified
      :else :unknown)))

(defn suspended-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [seed (first (filter #(and (= :suspended-versioning (:f %)) (= :ok (:type %))) history))
            {:keys [key value]} seed
            {:keys [v1 v2 first-delete final-delete before immediate]} value
            marker {:delete-marker? true :version-id "null"}
            prepared? (and key (not-any? str/blank? [v1 v2]) (not= v1 v2)
                           (not-any? #{"null"} [v1 v2]) (= marker first-delete)
                           (matches? (expected-rows key value false) before))
            nodes (set (:nodes test))
            faults (filter #(= :nemesis (:process %)) history)
            barrier (last (filter #(and (= :wait-cluster-ready (:f %)) (= :info (:type %))
                                        (= :all-nodes-ready (:value %)) (not (:exception %))
                                        (not (:error %))) faults))
            rows (when prepared? (expected-rows key value true))
            digests (when prepared?
                      {v1 (s3/sha256-hex (.getBytes "v1" "UTF-8"))
                       v2 (s3/sha256-hex (.getBytes "v2" "UTF-8"))})
            reads (when prepared?
                    (for [op history
                          :when (and (= :suspended-read (:f op)) (= :ok (:type op))
                                     (= key (:key op)) (nodes (:node op)))
                          :let [start (h/invocation history op)
                                phase (:phase op)]
                          :when (and start (= phase (:phase start)) (< (:index seed) (:index start))
                                     (case phase
                                       :baseline (or (empty? faults) (< (:index op) (:index (first faults))))
                                       :final (or (empty? (:faults test))
                                                  (and barrier (< (:index barrier) (:index start))))
                                       :during true
                                       false))]
                      {:node (:node op) :phase phase :index (:index op)
                       :outcome (inspect-read rows digests (:value op))}))
            immediate-result (when prepared? (inspect-read rows digests immediate))
            missing (fn [phase] (set/difference nodes (set (for [r reads
                                                                  :when (and (= phase (:phase r))
                                                                             (= :verified (:outcome r)))]
                                                              (:node r)))))
            initial (missing :baseline)
            final (missing :final)
            errors (cond-> (vec (remove #(#{:unknown :verified} (:outcome %)) reads))
                     (and prepared? (not= marker final-delete))
                     (conj {:outcome :missing-null-delete-ack :actual final-delete})
                     (and prepared? (not (#{:verified :unknown} immediate-result)))
                     (conj {:outcome immediate-result :phase :immediate}))]
        {:valid? (cond (seq errors) false
                       (and (seq nodes) prepared? (= :verified immediate-result)
                            (empty? initial) (empty? final)) true
                       :else :unknown)
         :prepared? (boolean prepared?) :immediate immediate-result
         :missing-baseline-nodes initial :missing-final-nodes final
         :errors (vec (take 10 errors))}))))

(defn workload [{:keys [bucket nodes]}]
  (let [each-node (fn [phase]
                    (gen/on-threads #(and (integer? %) (< % (count nodes)))
                                    (gen/each-thread (gen/once {:type :invoke :f :suspended-read :phase phase}))))]
    {:client (->SuspendedClient bucket (str "sv/" (random-uuid)) nil nil)
     :warmup-generator (gen/phases (gen/once {:type :invoke :f :suspended-versioning})
                                   (each-node :baseline))
     :generator (repeat {:type :invoke :f :suspended-read :phase :during})
     :final-generator (each-node :final)
     :checker (suspended-checker)}))
