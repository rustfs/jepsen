(ns rustfs.jepsen.encrypted-versions
  "Version-pinned encrypted histories, including an ILM transition retry after overwrite."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.util Arrays UUID]))

(def ^:private first-byte 65529)
(def ^:private last-byte 65549)
(def ^:private fixtures
  (into {} (for [[slot seed length] [[:old 71 131073] [:new 82 131097]]
                 :let [body (s3/deterministic-payload-bytes seed length)
                       slice (Arrays/copyOfRange ^bytes body (int first-byte) (int (inc last-byte)))]]
             [slot {:body body :full {:sha256 (s3/sha256-hex body) :length length :status 200}
                    :range {:sha256 (s3/sha256-hex slice) :length (alength ^bytes slice) :status 206
                            :content-range (str "bytes " first-byte "-" last-byte "/" length)}}])))

(def ^:private selections [[:old :full] [:old :range] [:new :full] [:new :range] [:current :full]])
(defn- good-id? [id] (and (string? id) (not (str/blank? id)) (not= "null" id)))
(defn- sse-s3? [test] (= :sse-s3-without-kms-default (:workload test)))

(defn- check-missing-default! [conn bucket key op]
  (try
    (s3/put-object! conn bucket key "KMS default control" :encryption "aws:kms")
    (assoc op :type :fail :error :unexpected-kms-write)
    (catch Exception e
      (let [{:keys [status code message]} (s3/classify-exception e)]
        (if (and (= [400 "InvalidRequest"] [status code])
                 (some-> message (str/includes? "KMS service has no default key")))
          (assoc op :type :ok)
          (assoc op :type :fail :error [:unverified-kms-default status code]))))))

(defn- install-tier! [http conn test endpoint bucket key]
  (let [{:keys [cold-tier-endpoint cold-tier-bucket transition-storage-class]} test]
    (if-not (every? #(and (string? %) (not (str/blank? %)))
                    [cold-tier-endpoint cold-tier-bucket transition-storage-class])
      :missing-cold-target
      (try
        (let [response (admin/add-s3-tier! {:http http :endpoint endpoint :tier-type :rustfs
                                            :observation-route (admin/observation-route test)
                                            :tier-name transition-storage-class :target-endpoint cold-tier-endpoint
                                            :target-bucket cold-tier-bucket :prefix (str key "/")
                                            :target-access-key (:access-key test) :target-secret-key (:secret-key test)
                                            :access-key (:access-key test) :secret-key (:secret-key test)})]
          (if (<= 200 (:status response) 299)
            (do (s3/put-bucket-lifecycle-rules! conn bucket [{:id "encrypted-history" :prefix key :transition-days 0
                                                              :transition-storage-class transition-storage-class}])
                :installed)
            [:tier-registration-failed (:status response)]))
        (catch Exception e
          (select-keys (s3/classify-exception e) [:class :status :code]))))))

(defrecord EncryptedClient [conn http node endpoint bucket versions cold? fixture-key]
  client/Client
  (open! [this test actual-node]
    (let [ep (topo/endpoint-url actual-node (:s3-port test))]
      (assoc this :node actual-node :endpoint ep :http (admin/make-http-client (:request-timeout-ms test 5000))
             :conn (s3/make-client {:endpoint ep :access-key (:access-key test) :secret-key (:secret-key test)
                                    :timeout-ms (:request-timeout-ms test 5000)}))))
  (setup! [_ test]
    (when (or (sse-s3? test) (seq (:kms-key-id test)))
      (locking versions
        (when-not (:bucket-ready? @versions)
          (s3/ensure-bucket! conn bucket :versioned? true)
          (when cold?
            (swap! versions assoc :tier-setup (install-tier! http conn test endpoint bucket fixture-key)))
          (swap! versions assoc :bucket-ready? true)))))
  (invoke! [_ test op]
    (let [{:keys [key slot part]} (:value op)
          sse-s3 (sse-s3? test)
          key-id (when-not sse-s3 (:kms-key-id test))
          tier (:transition-storage-class test)
          slot-id (get-in @versions [key slot])
          op (update op :value assoc :node node)]
      (try
        (cond
          (= :kms-default-probe (:f op))
          (check-missing-default! conn bucket (str key "-probe-" node) op)

          (and (not sse-s3) (str/blank? key-id)) (assoc op :type :fail :error :kms-key-not-configured)
          (= :kms-put (:f op))
          (let [res (s3/put-object! conn bucket key (get-in fixtures [slot :body])
                                    :encryption (when sse-s3 "AES256") :kms-key-id key-id)]
            (when (good-id? (:version-id res))
              (swap! versions assoc-in [key slot] (:version-id res)))
            (-> op (assoc :type :ok)
                (update :value merge (select-keys res [:version-id :encryption :kms-key-id]))))

          (= :kms-transition (:f op))
          (if (not= :installed (:tier-setup @versions))
            (assoc op :type :fail :error [:cold-tier-not-configured (:tier-setup @versions)])
            (let [result (admin/trigger-ilm-transition-run!
                          {:http http :endpoint endpoint :bucket bucket :prefix key :tier tier :async? false
                           :observation-route (admin/observation-route test)
                           :access-key (:access-key test) :secret-key (:secret-key test)
                           :timeout-ms (:request-timeout-ms test 5000)})]
              (-> op (assoc :type (if (<= 200 (:status result) 299) :ok :fail))
                  (update :value assoc :tier tier :status (:status result)))))

          (and (not= slot :current) (not (good-id? slot-id)))
          (assoc op :type :fail :error :no-acknowledged-version)

          :else
          (let [res (if (= part :range)
                      (s3/get-object-range! conn bucket key first-byte last-byte :version-id slot-id)
                      (s3/get-object! conn bucket key :version-id slot-id))]
            (when (and (= :kms-cold-observation (:f op)) (seq tier) (= tier (:storage-class res)))
              (swap! versions assoc :cold-observed? true))
            (-> op (assoc :type :ok)
                (update :value merge {:requested-version slot-id}
                        (select-keys res [:sha256 :version-id :storage-class :length :encryption :kms-key-id :status :content-range])))))
        (catch Exception e
          (let [{:keys [class status code]} (s3/classify-exception e)]
            (-> op
                (assoc :type (if (and (= :kms-put (:f op)) (= :indeterminate class)) :info :fail)
                       :error [class status code])
                (update :value assoc :requested-version slot-id :status status)))))))
  (teardown! [_ _])
  (close! [_ _] (try (s3/close-client! conn) (finally (admin/close-http-client! http)))))

(defn- paired-ops [history]
  (second
   (reduce (fn [[pending done] {:keys [process type index f value] :as op}]
             (if-not (#{:kms-default-probe :kms-put :kms-transition :kms-cold-observation :kms-load-get :kms-final-get} f)
               [pending done]
               (if (= :invoke type)
                 [(assoc pending process {:f f :start index :query value}) done]
                 (let [call (get pending process)]
                   [(dissoc pending process) (cond-> done (= f (:f call)) (conj (merge op call)))]))))
           [{} []] history)))

(defn- observed-errors [op acks encryption key-id ready?]
  (let [{:keys [key slot part]} (:query op)
        {:keys [requested-version] :as actual} (:value op)
        written-slot (if (= :current slot) :new slot)
        ack (get acks [key written-slot])
        vid (get-in ack [:value :version-id])
        expected (merge (get-in fixtures [written-slot part])
                        {:version-id vid :kms-key-id key-id :encryption encryption
                         :requested-version (when-not (= :current slot) vid)})]
    (when (and ack (< (:index ack) (:start op)))
      (cond
        (= :ok (:type op))
        (when-not (= expected (select-keys actual (keys expected)))
          {:type :incorrect-encrypted-read :expected expected :actual (select-keys actual (keys expected))})
        (= :no-acknowledged-version (:error op)) {:type :acknowledged-id-missing-in-client}
        (or (= 404 (:status actual)) (and ready? (= :kms-final-get (:f op))))
        {:type :acknowledged-version-unreadable :requested-version requested-version :error (:error op)}))))

(defn version-checker [cold?]
  (reify checker/Checker
    (check [_ test history _]
      (let [ops (paired-ops history)
            nodes (set (:nodes test))
            sse-s3 (sse-s3? test)
            encryption (if sse-s3 "AES256" "aws:kms")
            key-id (when-not sse-s3 (:kms-key-id test))
            default-probes (filter #(= :kms-default-probe (:f %)) ops)
            verified-defaults (into #{} (map #(get-in % [:value :node])) (filter #(= :ok (:type %)) default-probes))
            tier (:transition-storage-class test)
            puts (filter #(and (= :kms-put (:f %)) (= :ok (:type %))) ops)
            acks (into {} (map (fn [op] [(mapv (:query op) [:key :slot]) op]) puts))
            keys-written (set (map #(get-in % [:query :key]) puts))
            k (first keys-written)
            old (get acks [k :old])
            new (get acks [k :new])
            read? #(#{:kms-final-get :kms-load-get :kms-cold-observation} (:f %))
            reads (filter read? ops)
            last-load (reduce max -1 (map :index (filter #(= :kms-load-get (:f %)) reads)))
            barrier (when (seq (:faults test))
                      (some #(when (and (= :nemesis (:process %)) (= :info (:type %)) (nil? (:exception %))
                                        (= :wait-cluster-ready (:f %)) (= :all-nodes-ready (:value %))
                                        (> (:index %) (max last-load (or (:index new) -1)))) (:index %)) history))
            ready? (fn [op] (or (empty? (:faults test)) (and barrier (< barrier (:start op)))))
            errors (vec
                    (concat
                     (when sse-s3
                       (for [op ops
                             :when (and (= :fail (:type op)) (#{:kms-default-probe :kms-put} (:f op)))]
                         {:type :sse-s3-setup-failure :index (:index op) :error (:error op)}))
                     (for [op puts
                           :let [v (:value op)]
                           :when (or (not (good-id? (:version-id v)))
                                     (not= key-id (:kms-key-id v)) (not= encryption (:encryption v)))]
                       {:type :invalid-encrypted-write-ack :index (:index op) :value v})
                     (when (and old new (= (get-in old [:value :version-id]) (get-in new [:value :version-id])))
                       [{:type :reused-version-id}])
                     (keep (fn [op] (when-let [err (observed-errors op acks encryption key-id (ready? op))]
                                      (assoc err :index (:index op) :node (get-in op [:value :node])
                                             :selection (select-keys (:query op) [:slot :part])))) reads)))
            transition (fn [attempt] (first (filter #(and (= :ok (:type %)) (= :kms-transition (:f %))
                                                          (= [k attempt] (mapv (:query %) [:key :attempt]))
                                                          (= tier (get-in % [:value :tier]))
                                                          (<= 200 (get-in % [:value :status] 0) 299)) ops)))
            move (transition :initial)
            retry (transition :retry)
            witnessed (first (filter #(and (= :kms-cold-observation (:f %)) (= :ok (:type %))
                                           (= [k :old :full] (mapv (:query %) [:key :slot :part]))
                                           (= tier (get-in % [:value :storage-class]))
                                           move (< (:index move) (:start %))) reads))
            cold-order? (and (seq tier) old move witnessed new retry
                             (< (:index old) (:start move))
                             (< (:index witnessed) (:start new))
                             (< (:index new) (:start retry)))
            final-after (max (or (:index new) -1) (or (:index retry) -1) (or barrier -1))
            good-final (filter #(and (= :kms-final-get (:f %)) (= :ok (:type %))
                                     (= k (get-in % [:query :key])) (< final-after (:start %))
                                     (or (not cold?) (not= :old (get-in % [:query :slot]))
                                         (= tier (get-in % [:value :storage-class])))) reads)
            seen (set (map (fn [op] [(get-in op [:value :node]) (get-in op [:query :slot]) (get-in op [:query :part])]) good-final))
            missing (vec (for [n (sort nodes) [slot part] selections :when (not (seen [n slot part]))] [n slot part]))
            load-sample? (some #(and (= :kms-load-get (:f %)) (= :ok (:type %)) new
                                     (= k (get-in % [:query :key])) (< (:index new) (:start %))) reads)
            complete? (and (if sse-s3 (= nodes verified-defaults) (seq key-id))
                           (= 1 (count keys-written)) (= 2 (count puts)) old new
                           (< (:index old) (:start new)) (seq nodes) (empty? missing) load-sample?
                           (or (empty? (:faults test)) barrier) (or (not cold?) cold-order?))]
        {:valid? (cond (seq errors) false complete? true :else :unknown)
         :acknowledged-writes (count puts) :load-read-sampled? (boolean load-sample?)
         :load-read-failures (count (filter #(and (= :kms-load-get (:f %)) (= :fail (:type %))) ops))
         :cold-transition-and-retry-observed? (boolean cold-order?)
         :missing-final-reads missing :errors (vec (take 12 errors))}))))

(defn workload [cold? opts]
  (let [run-id (UUID/randomUUID)
        key (str "cold-jepsen-" run-id)
        bucket (if cold? (str "jepsen-cold-" run-id) (:bucket opts))
        op (fn [f fields] {:type :invoke :f f :value (assoc fields :key key)})
        one (fn [f fields] (gen/once (op f fields)))
        versions (atom {})
        poll-cold (fn [_ _] (when (and (= :installed (:tier-setup @versions)) (not (:cold-observed? @versions)))
                              (op :kms-cold-observation {:slot :old :part :full})))
        during (atom -1)]
    {:client (->EncryptedClient nil nil nil nil bucket versions cold? key)
     :warmup-generator (gen/phases
                        (when (sse-s3? opts) (gen/each-node (one :kms-default-probe {})))
                        (one :kms-put {:slot :old})
                        (when cold? (one :kms-transition {:attempt :initial}))
                        (when (and cold? (seq (:kms-key-id opts)) (seq (:transition-storage-class opts)))
                          (gen/limit 30 (gen/concurrency-limit 1 (gen/delay 1 poll-cold))))
                        (one :kms-put {:slot :new})
                        (when cold? (one :kms-transition {:attempt :retry})))
     :generator (fn [_ _]
                  (let [[slot part] (nth selections (mod (swap! during inc) (count selections)))]
                    (op :kms-load-get {:slot slot :part part})))
     :final-generator (apply gen/phases (for [[slot part] selections]
                                          (gen/each-node (one :kms-final-get {:slot slot :part part}))))
     :checker (version-checker cold?)}))
