(ns rustfs.jepsen.api-compat
  "S3 client compatibility probes split from #21."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [software.amazon.awssdk.services.s3 S3Client]
           [software.amazon.awssdk.services.s3.model CreateBucketConfiguration CreateBucketRequest]))

(def ^:private blue {"color" "blue"})
(def ^:private green {"color" "green"})
(def ^:private served-regions "us-east-1,us-west-2")
(def ^:private variants [:plain :location :ownership :invalid-east])

(defn- variant-client [{:keys [conn west]} variant]
  (if (= :location variant) west conn))

(defn- sha [^String text]
  (s3/sha256-hex (.getBytes text "UTF-8")))

(defn- attempt [f]
  (try (f)
       (catch Exception e
         (select-keys (s3/classify-exception e) [:status :code :message]))))

(defn- quoted [etag] (str "\"" etag "\""))

(defn- read! [conn bucket key & opts]
  (attempt #(select-keys (apply s3/get-object! conn bucket key opts)
                         [:status :etag :sha256 :metadata :content-range])))

(defn- create! [^S3Client conn bucket variant]
  ;; Use the actual SDK CreateBucket operation, without HEAD or 409 fallback.
  (let [b (-> (CreateBucketRequest/builder) (.bucket ^String bucket))]
    (case variant
      :plain nil
      (:location :invalid-east)
      (.createBucketConfiguration b (-> (CreateBucketConfiguration/builder)
                                        (.locationConstraint ^String (if (= variant :location)
                                                                       "us-west-2" "us-east-1"))
                                        (.build)))
      :ownership (-> b (.acl "private") (.objectOwnership "BucketOwnerEnforced")))
    (let [resp (.createBucket conn (.build b))]
      {:status (.statusCode (.sdkHttpResponse resp)) :location (.location resp)})))

(defn- part-copy! [conn src dst key]
  (let [uid (s3/create-multipart! conn dst key)
        part (try
               (s3/upload-part-copy! conn src "source" dst key uid 1)
               (catch Exception e
                 (try (s3/abort-multipart! conn dst key uid) (catch Exception _))
                 (throw e)))]
    (s3/complete-multipart! conn dst key uid [part])
    {:completed? true}))

(defn- seed! [{:keys [kind conn bucket token etag] :as client}]
  (case kind
    :create-bucket-compat
    (into {} (for [v variants]
               [v (attempt #(create! (variant-client client v) (str token "-" (name v)) v))]))

    :conditional-get
    (do (s3/ensure-bucket! conn bucket)
        (let [put (s3/put-object! conn bucket token "inline-meta" :metadata blue)]
          (reset! etag (:etag put))
          {:source (select-keys put [:etag :sha256])}))

    :copy-object
    (let [src (str token "-src")
          _ (s3/ensure-bucket! conn src)
          _ (s3/ensure-bucket! conn bucket)
          put (s3/put-object! conn src "source" "copy-bytes" :metadata blue)
          tag (:etag put)
          copy! (fn [suffix match]
                  (attempt #(do (s3/copy-object! conn src "source" bucket (str token suffix)
                                                 :if-match match :metadata-directive :replace :metadata green)
                                {:copied? true})))]
      (cond-> {:source (select-keys put [:etag :sha256])}
        (not (str/blank? tag))
        (assoc :unquoted (copy! "/bare" tag)
               :quoted (copy! "/quoted" (quoted tag))
               :conflict (copy! "/rejected" "deadbeef")
               :part (attempt #(part-copy! conn src bucket (str token "/part"))))))))

(defn- sample! [{:keys [kind conn bucket token etag] :as client}]
  (case kind
    :create-bucket-compat
    (into {} (for [v variants]
               [v (attempt #(hash-map :exists? (s3/head-bucket! (variant-client client v)
                                                                (str token "-" (name v)))))]))

    :conditional-get
    (when-let [tag @etag]
      {:unquoted (read! conn bucket token :if-match tag)
       :quoted (read! conn bucket token :if-match (quoted tag))
       :unquoted-none (read! conn bucket token :if-none-match tag)
       :quoted-none (read! conn bucket token :if-none-match (quoted tag))
       :conflict (read! conn bucket token :if-match "deadbeef")})

    :copy-object
    {:source (read! conn (str token "-src") "source")
     :unquoted (read! conn bucket (str token "/bare"))
     :quoted (read! conn bucket (str token "/quoted"))
     :conflict (read! conn bucket (str token "/rejected"))
     :part (read! conn bucket (str token "/part"))
     :range (read! conn bucket (str token "/part") :range [0 3])}))

(defrecord ApiClient [kind bucket token etag node conn]
  client/Client
  (open! [this test n]
    (let [opts (assoc (select-keys test [:access-key :secret-key])
                      :endpoint (topo/endpoint-url n (:s3-port test 9000))
                      :timeout-ms (:request-timeout-ms test 5000))]
      (cond-> (assoc this :node n :conn (s3/make-client opts))
        (= kind :create-bucket-compat) (assoc :west (s3/make-client (assoc opts :region "us-west-2"))))))
  (setup! [_ _])
  (invoke! [this _ op]
    (try
      (assoc op :type :ok :node node :fixture token
             :value (if (= :seed (:phase op)) (seed! this) (sample! this)))
      (catch Exception e
        (assoc op :type :info :node node :fixture token :error (s3/classify-exception e)))))
  (teardown! [_ _])
  (close! [this _] (s3/close-client! conn) (s3/close-client! (:west this))))

(defn- contracts [kind etag]
  (case kind
    :create-bucket-compat
    [(assoc (zipmap variants (repeat {:created? true}))
            :invalid-east {:status 400 :code "InvalidLocationConstraint"})
     (assoc (zipmap variants (repeat {:exists? true})) :invalid-east {:exists? false})]

    :conditional-get
    (let [digest (sha "inline-meta")
          ok {:status 200 :sha256 digest :metadata blue :etag etag}]
      [{:source {:sha256 digest}}
       {:unquoted ok :quoted ok :unquoted-none {:status 304} :quoted-none {:status 304}
        :conflict {:status 412}}])

    :copy-object
    (let [digest (sha "copy-bytes")
          ok {:status 200 :sha256 digest :metadata green}]
      [{:source {:sha256 digest} :unquoted {:copied? true} :quoted {:copied? true}
        :conflict {:status 412} :part {:completed? true}}
       {:source (assoc ok :metadata blue) :unquoted ok :quoted ok
        :conflict {:status 404 :code "NoSuchKey"} :part {:status 200 :sha256 digest}
        :range {:status 206 :sha256 (sha "copy") :content-range "bytes 0-3/10"}}])))

(defn- assess [sample contract fault-window?]
  (let [issues (for [[variant expected] contract
                     :let [{:keys [status location] :as observed} (get sample variant)
                           created? (or (= status 200) (and (= status 201) (not (str/blank? location))))
                           verified? (if (:created? expected) created?
                                         (= expected (select-keys observed (keys expected))))]
                     :when (not verified?)]
                 {:variant variant :expected expected :observed observed
                  :missing? (or (empty? observed)
                                (and fault-window? (or (and (nil? status) (:code observed))
                                                       (and status (>= status 500)))))})]
    {:verified? (empty? issues) :errors (vec (remove :missing? issues))}))

(defn api-checker [kind]
  (reify checker/Checker
    (check [_ test history _]
      (let [nodes (set (:nodes test))
            samples (filter #(and (= kind (:f %)) (= :ok (:type %)) (nodes (:node %))) history)
            seed (first (filter #(= :seed (:phase %)) samples))
            etag (get-in seed [:value :source :etag])
            [seed-contract read-contract] (contracts kind etag)
            setup (assess (:value seed) seed-contract false)
            prepared? (and (seq (:fixture seed)) (:verified? setup)
                           (or (= kind :create-bucket-compat) (not (str/blank? etag))))
            faults (filter #(= :nemesis (:process %)) history)
            ready (last (filter #(and (= :wait-cluster-ready (:f %)) (= :info (:type %))
                                      (= :all-nodes-ready (:value %)) (not (:exception %))
                                      (not (:error %))) faults))
            reads (when prepared?
                    (for [op samples
                          :let [phase (:phase op)]
                          :when (and (not= :seed phase) (= (:fixture seed) (:fixture op)))
                          :let [start (h/invocation history op)]
                          :when (and start (= phase (:phase start)) (< (:index seed) (:index start))
                                     (case phase
                                       :baseline (or (empty? faults) (< (:index op) (:index (first faults))))
                                       :during true
                                       :final (or (empty? (:faults test))
                                                  (and ready (< (:index ready) (:index start))))
                                       false))]
                      (merge (select-keys op [:phase :node :index])
                             (assess (:value op) read-contract
                                     (and (= :during phase) (seq (:faults test)))))))
            missing (fn [phase] (set/difference nodes (set (for [r reads
                                                                  :when (and (= phase (:phase r)) (:verified? r))]
                                                              (:node r)))))
            initial (missing :baseline)
            final (missing :final)
            errors (concat (:errors setup) (filter (comp seq :errors) reads))]
        {:valid? (cond (seq errors) false
                       (and (seq nodes) prepared? (empty? initial) (empty? final)) true
                       :else :unknown)
         :prepared? (boolean prepared?) :missing-baseline-nodes initial :missing-final-nodes final
         :errors (vec (take 10 errors))}))))

(defn workload [kind {:keys [nodes bucket rustfs-env]}]
  (let [override (or (:RUSTFS_REGION rustfs-env) (get rustfs-env "RUSTFS_REGION"))
        _ (when (and (= kind :create-bucket-compat) override (not= served-regions override))
            (throw (IllegalArgumentException. "CreateBucket compatibility requires us-east-1,us-west-2.")))
        op (fn [phase] {:type :invoke :f kind :phase phase})
        each-node (fn [phase]
                    (gen/on-threads #(and (integer? %) (< % (count nodes)))
                                    (gen/each-thread (gen/once (op phase)))))]
    {:db-env (when (= kind :create-bucket-compat) {:RUSTFS_REGION served-regions})
     :client (->ApiClient kind bucket (str "api-" (random-uuid)) (atom nil) nil nil)
     :warmup-generator (gen/phases (gen/once (op :seed)) (each-node :baseline))
     :generator (repeat (op :during))
     :final-generator (each-node :final)
     :checker (api-checker kind)}))
