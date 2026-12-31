(ns rustfs.jepsen.composite-workloads
  "Composite multi-pool expansion + concurrent Decommission / Rebalance functional
  & chaos Jepsen workloads (`3x2 -> 6x2` and `4x4 -> 8x4`):
    - :expansion-decommission-all-features
    - :expansion-rebalance-all-features

  Lifecycle executed end-to-end against real RustFS clusters:
    1. Boot Pool 0 (`3x2` or `4x4`) as a single-pool cluster and seed baseline
       objects across 4 buckets (S3 CRUD/Copy/CAS/Multipart, Versioned, WORM
       COMPLIANCE + LegalHold, and Tagged objects).
    2. Cold-expand the cluster to Pool 0 + Pool 1 (`6x2` or `8x4`) via
       `db/expand-cluster-pools!` and verify `/rustfs/admin/v5/pools?view=DETAIL`.
    3. Trigger background Pool 0 Decommission (`/rustfs/admin/v5/decommissions`)
       or Cross-Pool Rebalance (`/rustfs/admin/v5/cluster:startRebalance`).
    4. Concurrently drive mixed S3 CRUD, Overwrite, Delete, CopyObject,
       Conditional `If-Match` CAS, Multipart Upload, Bucket Versioning, WORM
       Compliance/LegalHold enforcement, Object Tagging, and Admin v3
       scanner/usage/movement probes across all nodes while shards migrate.
    5. Verify post-movement convergence and bit-for-bit SHA-256 durability,
       non-resurrection of deletes, intact version chains, intact WORM retention,
       intact tags, and exact ListObjectsV2 results."
  (:require [clojure.set :as set]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.time Instant]
           [java.util.concurrent ConcurrentHashMap]))

(defn- key-lock
  "Return a per-key stripe lock so operations on distinct keys run 100%
  concurrently across client threads while keeping per-key bookkeeping exact."
  [^ConcurrentHashMap lock-map k]
  (.computeIfAbsent lock-map (str k) (reify java.util.function.Function
                                       (apply [_ _] (Object.)))))

(defn- write-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- buckets-for
  [base]
  {:crud (str base "-crud")
   :ver  (str base "-ver")
   :worm (str base "-worm")
   :tag  (str base "-tag")})

(defn- do-multipart-upload!
  [conn bucket key seed]
  (let [p1 (s3/multipart-part-bytes seed 1 s3/s3-min-part-size)
        p2 (s3/multipart-part-bytes seed 2 65536)
        sha (s3/sha256-hex-chunks [p1 p2])
        uid (s3/create-multipart! conn bucket key)
        complete-attempted? (atom false)]
    (try
      (let [r1 (s3/upload-part! conn bucket key uid 1 p1)
            r2 (s3/upload-part! conn bucket key uid 2 p2)]
        (reset! complete-attempted? true)
        (s3/complete-multipart! conn bucket key uid [r1 r2])
        {:key key :sha256 sha})
      (catch Throwable e
        (let [cls (:class (s3/classify-exception e))]
          ;; Only abort if CompleteMultipartUpload was not attempted or definitely rejected.
          (when (or (not @complete-attempted?)
                    (#{:definite-fail :precondition :not-found} cls))
            (try (s3/abort-multipart! conn bucket key uid) (catch Throwable _))))
        (throw e)))))

(defn- seed-pool0-and-expand!
  [test state base-bucket mode]
  (locking state
    (when-not (:expanded? @state)
      (let [pool0-node (first (:nodes test))
            endpoint (topo/endpoint-url pool0-node (:s3-port test))
            conn (s3/make-client {:endpoint endpoint
                                  :access-key (:access-key test)
                                  :secret-key (:secret-key test)
                                  :timeout-ms 15000})
            http (admin/make-http-client 10000)
            bkts (buckets-for base-bucket)]
        (try
          (info "Phase 1: Creating multi-feature buckets & seeding Pool 0 via" endpoint)
          (s3/ensure-bucket! conn (:crud bkts) :versioned? false)
          (s3/ensure-bucket! conn (:ver bkts) :versioned? true)
          (s3/ensure-bucket! conn (:worm bkts) :object-lock? true)
          (s3/ensure-bucket! conn (:tag bkts) :versioned? false)

          ;; 1. Seed 8 standard CRUD objects on Pool 0
          (doseq [i (range 8)]
            (let [k (str "seed-crud-" i)
                  body (str "pool0-seed-payload-" i "-" (apply str (repeat 128 "S")))
                  {:keys [sha256]} (s3/put-object! conn (:crud bkts) k body)]
              (swap! state assoc-in [:crud k] sha256)))

          ;; 2. Seed CAS hot register on Pool 0
          (let [{:keys [sha256]} (s3/put-object! conn (:crud bkts) "cas-hot" "cas-v0")]
            (swap! state assoc-in [:crud "cas-hot"] sha256))

          ;; 3. Seed 5 MiB+ Multipart object on Pool 0
          (let [{:keys [sha256]} (do-multipart-upload! conn (:crud bkts) "mp-seed-0" 1001)]
            (swap! state assoc-in [:crud "mp-seed-0"] sha256))

          ;; 4. Seed multi-version objects on Pool 0
          (doseq [k ["ver-seed-0" "ver-seed-1"]
                  v [1 2]]
            (let [body (str k "-version-" v "-" (apply str (repeat 64 "V")))
                  {:keys [version-id sha256]} (s3/put-object! conn (:ver bkts) k body)]
              (swap! state update :versions conj {:key k :version-id version-id :sha256 sha256})))

          ;; 5. Seed WORM Compliance + LegalHold objects on Pool 0
          (let [retain-until (.plusSeconds (Instant/now) 3600)]
            (doseq [k ["worm-seed-0" "worm-seed-1"]]
              (let [body (str "worm-immutable-" k)
                    {:keys [version-id sha256]} (s3/put-object! conn (:worm bkts) k body)]
                (s3/put-object-retention! conn (:worm bkts) k :compliance retain-until :version-id version-id)
                (s3/put-object-legal-hold! conn (:worm bkts) k true :version-id version-id)
                (swap! state assoc-in [:worm k] {:version-id version-id :sha256 sha256}))))

          ;; 6. Seed Tagged objects on Pool 0
          (doseq [[k tags] [["tag-seed-0" {"env" "production" "pool" "zero"}]
                            ["tag-seed-1" {"env" "staging" "tier" "hot"}]]]
            (let [body (str "tagged-" k)
                  {:keys [sha256]} (s3/put-object! conn (:tag bkts) k body)]
              (s3/put-object-tagging! conn (:tag bkts) k tags)
              (swap! state assoc-in [:tags k] {:sha256 sha256 :tags tags})))

          ;; Phase 2: Cold expand to Pool 0 + Pool 1 (`3x2 -> 6x2` or `4x4 -> 8x4`).
          (let [target-pools (max 2 (long (:pools test 2)))]
            (when (> (count (:nodes test))
                     (:nodes (get topo/topologies (:topology test))))
              (rdb/expand-cluster-pools! test target-pools)))

          ;; Verify Admin V5 pools & start Decommission or Rebalance!
          (let [pools-resp (admin/admin-request! {:observation-route (admin/observation-route test) :http http
                                                  :endpoint endpoint
                                                  :path (:pools-list admin/paths)
                                                  :access-key (:access-key test)
                                                  :secret-key (:secret-key test)
                                                  :timeout-ms 10000})]
            (info "Admin V5 pools after expansion:" (:status pools-resp) (:body pools-resp))
            (swap! state assoc
                   :pools-list-status (:status pools-resp)
                   :listed-pools (count (admin/pool-entries (admin/response-json pools-resp)))))

          (if (= mode :decommission)
            (let [resp (admin/start-pool-decommission! {:observation-route (admin/observation-route test) :http http
                                                        :endpoint endpoint
                                                        :pool-id 0
                                                        :access-key (:access-key test)
                                                        :secret-key (:secret-key test)})]
              (info "Started Pool 0 Decommission:" (:status resp) (:body resp))
              (swap! state assoc :movement-started? true :movement-id 0))
            (let [resp (admin/start-pool-rebalance! {:observation-route (admin/observation-route test) :http http
                                                     :endpoint endpoint
                                                     :access-key (:access-key test)
                                                     :secret-key (:secret-key test)})]
              (info "Started Cross-Pool Rebalance:" (:status resp) (:body resp))
              (swap! state assoc :movement-started? true
                     :movement-id (get (admin/response-json resp) "id"))))

          (swap! state assoc :expanded? true)
          (finally
            (s3/close-client! conn)
            (admin/close-http-client! http)))))))

(defn- record-indeterminate-write
  [state key sha256]
  (cond-> (update-in state [:maybe-crud key] (fnil conj #{}) sha256)
    (contains? (:deleted state) key)
    (-> (update :deleted disj key)
        (update :maybe-deleted (fnil conj #{}) key))))

(defn- observe-sha256 [conn bucket key & {:keys [version-id]}]
  (try
    {:found? true :sha256 (:sha256 (s3/get-object! conn bucket key :version-id version-id))}
    (catch Throwable e
      (if (= :not-found (:class (s3/classify-exception e)))
        {:found? false}
        (throw e)))))

(defrecord ExpansionCompositeClient [conn http endpoint base-bucket mode state lock-map]
  client/Client
  (open! [this test node]
    (let [ep (topo/endpoint-url node (:s3-port test))]
      (assoc this
             :endpoint ep
             :http (admin/make-http-client 8000)
             :conn (s3/make-client {:endpoint ep
                                    :access-key (:access-key test)
                                    :secret-key (:secret-key test)
                                    :timeout-ms (:request-timeout-ms test 10000)}))))

  (setup! [_ test]
    (seed-pool0-and-expand! test state base-bucket mode))

  (invoke! [_ test op]
    (let [bkts (buckets-for base-bucket)]
      (case (:f op)
        :crud-put
        (let [{:keys [key body]} (:value op)
              cand-sha (s3/sha256-hex body)]
          (locking (key-lock lock-map [:crud key])
            (try
              (let [{:keys [sha256]} (s3/put-object! conn (:crud bkts) key body)]
                (swap! state (fn [s]
                               (-> s
                                   (assoc-in [:crud key] sha256)
                                   (assoc-in [:maybe-crud key] #{sha256})
                                   (update :deleted disj key)
                                   (update :maybe-deleted (fnil disj #{}) key))))
                (assoc op :type :ok :value {:key key :sha256 sha256}))
              (catch Throwable e
                (let [res (write-err op e)]
                  (when (= :info (:type res))
                    (swap! state record-indeterminate-write key cand-sha))
                  res)))))

        :crud-delete
        (let [{:keys [key]} (:value op)]
          (locking (key-lock lock-map [:crud key])
            (try
              (s3/delete-object! conn (:crud bkts) key)
              (swap! state (fn [s]
                             (-> s
                                 (update :crud dissoc key)
                                 (update :maybe-crud dissoc key)
                                 (update :deleted (fnil conj #{}) key)
                                 (update :maybe-deleted (fnil disj #{}) key))))
              (assoc op :type :ok :value {:key key})
              (catch Throwable e
                (let [res (write-err op e)]
                  (when (= :info (:type res))
                    (swap! state update :maybe-deleted (fnil conj #{}) key))
                  res)))))

        :crud-copy
        (let [{:keys [src-key dst-key]} (:value op)]
          (locking (key-lock lock-map [:crud dst-key])
            (if-let [src-sha (and (not (contains? (:maybe-deleted @state) src-key))
                                  (get-in @state [:crud src-key]))]
              (try
                (s3/copy-object! conn (:crud bkts) src-key (:crud bkts) dst-key)
                (swap! state (fn [s]
                               (-> s
                                   (assoc-in [:crud dst-key] src-sha)
                                   (assoc-in [:maybe-crud dst-key] #{src-sha})
                                   (update :deleted disj dst-key)
                                   (update :maybe-deleted (fnil disj #{}) dst-key))))
                (assoc op :type :ok :value {:src-key src-key :dst-key dst-key :sha256 src-sha})
                (catch Throwable e
                  (let [res (write-err op e)]
                    (when (= :info (:type res))
                      (swap! state record-indeterminate-write dst-key src-sha))
                    res)))
              (assoc op :type :fail :error :source-absent))))

        :cas-update
        ;; Never hold a client lock across S3 Get + conditional Put so concurrent
        ;; threads genuinely contend on If-Match CAS during pool movement!
        (let [{:keys [body]} (:value op)
              cand-sha (s3/sha256-hex body)]
          (try
            (let [{:keys [etag]} (s3/get-object! conn (:crud bkts) "cas-hot")
                  {:keys [sha256]} (s3/put-object! conn (:crud bkts) "cas-hot" body
                                                   :if-match (str "\"" etag "\""))]
              (swap! state (fn [s]
                             (-> s
                                 (assoc-in [:crud "cas-hot"] sha256)
                                 (update-in [:maybe-crud "cas-hot"] (fnil conj #{}) sha256))))
              (assoc op :type :ok :value {:key "cas-hot" :sha256 sha256}))
            (catch Throwable e
              (let [res (write-err op e)]
                (when (= :info (:type res))
                  (swap! state update-in [:maybe-crud "cas-hot"] (fnil conj #{}) cand-sha))
                res))))

        :multipart-put
        (let [{:keys [key seed]} (:value op)
              p1 (s3/multipart-part-bytes seed 1 s3/s3-min-part-size)
              p2 (s3/multipart-part-bytes seed 2 65536)
              cand-sha (s3/sha256-hex-chunks [p1 p2])]
          (locking (key-lock lock-map [:crud key])
            (try
              (let [{:keys [sha256]} (do-multipart-upload! conn (:crud bkts) key seed)]
                (swap! state (fn [s]
                               (-> s
                                   (assoc-in [:crud key] sha256)
                                   (assoc-in [:maybe-crud key] #{sha256})
                                   (update :deleted disj key)
                                   (update :maybe-deleted (fnil disj #{}) key))))
                (assoc op :type :ok :value {:key key :sha256 sha256}))
              (catch Throwable e
                (let [res (write-err op e)]
                  (when (= :info (:type res))
                    (swap! state record-indeterminate-write key cand-sha))
                  res)))))

        :versioned-put
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [version-id sha256]} (s3/put-object! conn (:ver bkts) key body)]
              (swap! state update :versions conj {:key key :version-id version-id :sha256 sha256})
              (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256}))
            (catch Throwable e
              (write-err op e))))

        :worm-verify-and-put
        (let [{:keys [key body]} (:value op)
              seed-worm (get-in @state [:worm "worm-seed-0"])]
          (try
            ;; 1. Verify existing WORM Compliance+LegalHold object CANNOT be deleted during movement!
            ;; Note: Peer nodes in RustFS 1.0.7 may reject cross-pool WORM DeleteObject with 503 SlowDown
            ;; instead of 403 AccessDenied; any thrown HTTP rejection that leaves the object intact is
            ;; recorded with its status code so both safety (2xx = breach!) and 503-vs-403 anomalies are tracked.
            (let [del-outcome
                  (try
                    (s3/delete-object-with-bypass! conn (:worm bkts) "worm-seed-0"
                                                   :version-id (:version-id seed-worm)
                                                   :bypass-governance? true)
                    {:deleted? true :status 204}
                    (catch Throwable e
                      (let [{:keys [status code]} (s3/classify-exception e)]
                        {:deleted? false :status status :code code})))
                  retain-until (.plusSeconds (Instant/now) 3600)
                  {:keys [version-id sha256]} (s3/put-object! conn (:worm bkts) key body)]
              (s3/put-object-retention! conn (:worm bkts) key :governance retain-until :version-id version-id)
              (s3/put-object-legal-hold! conn (:worm bkts) key true :version-id version-id)
              (swap! state assoc-in [:worm key] {:version-id version-id :sha256 sha256})
              (assoc op :type :ok :value {:key key
                                          :version-id version-id
                                          :sha256 sha256
                                          :worm-delete-blocked? (not (:deleted? del-outcome))
                                          :worm-reject-status (:status del-outcome)
                                          :worm-reject-code (:code del-outcome)}))
            (catch Throwable e
              (write-err op e))))

        :tag-put-and-retag
        (let [{:keys [key body tags]} (:value op)
              cand-sha (s3/sha256-hex body)]
          (locking (key-lock lock-map [:tag key])
            (try
              (let [{:keys [sha256]} (s3/put-object! conn (:tag bkts) key body)]
                (s3/put-object-tagging! conn (:tag bkts) key tags)
                (swap! state (fn [s]
                               (-> s
                                   (assoc-in [:tags key] {:sha256 sha256 :tags tags})
                                   (assoc-in [:maybe-tags key] #{{:sha256 sha256 :tags tags}}))))
                (assoc op :type :ok :value {:key key :sha256 sha256 :tags tags}))
              (catch Throwable e
                (let [res (write-err op e)]
                  (when (= :info (:type res))
                    (swap! state update-in [:maybe-tags key]
                           (fn [cur]
                             (let [prev (when-let [p (get-in @state [:tags key])] #{p})]
                               (into (or cur prev #{})
                                     ;; Partial failure between put-object! and put-object-tagging! may leave empty tags
                                     [{:sha256 cand-sha :tags tags}
                                      {:sha256 cand-sha :tags {}}])))))
                  res)))))

        :admin-movement-probe
        (try
          (let [status-path (if (= mode :decommission)
                              (:pool-decommission admin/paths)
                              (:rebalance-status admin/paths))
                m-resp (admin/admin-request! {:observation-route (admin/observation-route test) :http http
                                              :endpoint endpoint
                                              :path status-path
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)})
                u-resp (admin/admin-request! {:http http
                                              :endpoint endpoint
                                              :path (:data-usage admin/paths)
                                              :observation-route (admin/observation-route test)
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)})]
            (assoc op :type :ok :value {:movement-status (:status m-resp)
                                        :movement-state (admin/movement-state mode (:movement-id @state)
                                                                              (admin/response-json m-resp))
                                        :usage-status (:status u-resp)}))
          (catch Throwable e
            (read-err op e)))

        :composite-final-verify
        (try
          (let [status-path (if (= mode :decommission)
                              (:pool-decommission admin/paths)
                              (:rebalance-status admin/paths))
                pool0-ep (topo/endpoint-url (first (:nodes test)) (:s3-port test 9000))
                started-ms (System/currentTimeMillis)
                deadline (+ started-ms (:movement-verify-timeout-ms test 180000))
                final-move-resp
                (loop []
                  (let [r (admin/admin-request! {:observation-route (admin/observation-route test) :http http
                                                 :endpoint endpoint
                                                 :path status-path
                                                 :access-key (:access-key test)
                                                 :secret-key (:secret-key test)
                                                 :timeout-ms 10000})
                        cur-id (:movement-id @state)
                        st (admin/movement-state mode cur-id (admin/response-json r))
                        now (System/currentTimeMillis)]
                    (cond
                      (or (= :completed st) (> now deadline))
                      r

                      (and (not (:post-chaos-resumed? @state))
                           (or (= :failed st)
                               (and (= mode :rebalance) (> (- now started-ms) 45000))))
                      (do
                        (locking state
                          (when-not (:post-chaos-resumed? @state)
                            (try
                              (if (= mode :decommission)
                                (let [sr (admin/start-pool-decommission! {:observation-route (admin/observation-route test) :http http
                                                                          :endpoint pool0-ep
                                                                          :pool-id 0
                                                                          :access-key (:access-key test)
                                                                          :secret-key (:secret-key test)
                                                                          :budget-ms 30000})]
                                  (info "Post-chaos resumed Pool 0 Decommission:" (:status sr)))
                                (let [sr (admin/start-pool-rebalance! {:observation-route (admin/observation-route test) :http http
                                                                       :endpoint pool0-ep
                                                                       :access-key (:access-key test)
                                                                       :secret-key (:secret-key test)
                                                                       :budget-ms 30000})
                                      new-id (get (admin/response-json sr) "id")]
                                  (info "Post-chaos resumed Cross-Pool Rebalance:" (:status sr) "id=" new-id)
                                  (when (and (string? new-id) (seq new-id))
                                    (swap! state assoc :movement-id new-id))))
                              (catch Throwable e
                                (warn e "Post-chaos movement resume attempt returned error")))
                            (swap! state assoc :post-chaos-resumed? true)))
                        (Thread/sleep 1500)
                        (recur))

                      :else
                      (do (Thread/sleep 1500) (recur)))))
                movement-id (:movement-id @state)
                snap @state
                maybe-del (set (:maybe-deleted snap))
                all-crud-keys (set (concat (keys (:crud snap)) (keys (:maybe-crud snap))))
                crud-mismatches
                (vec
                 (for [k all-crud-keys
                       :let [allowed (cond-> (set (get-in snap [:maybe-crud k]))
                                       (get-in snap [:crud k]) (conj (get-in snap [:crud k])))
                             outcome (observe-sha256 conn (:crud bkts) k)
                             ok? (if (:found? outcome)
                                   (contains? allowed (:sha256 outcome))
                                   (or (contains? maybe-del k) (not (contains? (:crud snap) k))))]
                       :when (not ok?)]
                   {:key k :allowed allowed :maybe-deleted? (contains? maybe-del k) :actual outcome}))
                resurrected
                (vec
                 (for [dk (set/difference (set (:deleted snap)) maybe-del)
                       :let [exists? (:found? (observe-sha256 conn (:crud bkts) dk))]
                       :when exists?]
                   dk))
                listed-crud (mapv :key (s3/list-objects! conn (:crud bkts)))
                must-exist-keys (set/difference (set (keys (:crud snap))) maybe-del)
                version-mismatches
                (vec
                 (for [{:keys [key version-id sha256]} (:versions snap)
                       :let [got (when (and (seq version-id) (not= "null" version-id))
                                   (:sha256 (observe-sha256 conn (:ver bkts) key :version-id version-id)))]
                       :when (not= got sha256)]
                   {:key key :version-id version-id :expected sha256 :actual got}))
                worm-results
                (vec
                 (for [[k {:keys [version-id sha256]}] (:worm snap)
                       :let [del-res (try
                                       (s3/delete-object-with-bypass! conn (:worm bkts) k
                                                                      :version-id version-id
                                                                      :bypass-governance? true)
                                       {:blocked? false :status 204}
                                       (catch Throwable e
                                         (let [{:keys [status code]} (s3/classify-exception e)]
                                           {:blocked? true :status status :code code})))
                             got-sha (:sha256 (observe-sha256 conn (:worm bkts) k :version-id version-id))]]
                   {:key k
                    :version-id version-id
                    :sha-ok? (= got-sha sha256)
                    :delete-blocked? (:blocked? del-res)
                    :reject-status (:status del-res)
                    :reject-code (:code del-res)}))
                worm-failures (vec (filter #(or (not (:sha-ok? %)) (not (:delete-blocked? %))) worm-results))
                worm-503-anomalies (vec (filter #(and (:delete-blocked? %) (not= 403 (:reject-status %))) worm-results))
                tag-mismatches
                (vec
                 (for [[k exp] (:tags snap)
                       :let [allowed (conj (set (get-in snap [:maybe-tags k])) exp)
                             {:keys [sha256 found?]} (observe-sha256 conn (:tag bkts) k)
                             got-tags (when found? (s3/get-object-tagging! conn (:tag bkts) k))]
                       :when (not (contains? allowed {:sha256 sha256 :tags got-tags}))]
                   {:key k :allowed allowed :actual {:sha256 sha256 :tags got-tags}}))]
            (assoc op :type :ok
                   :value {:mode mode
                           :endpoint endpoint
                           :movement-started? (boolean (:movement-started? snap))
                           :movement-id movement-id
                           :pools-list-status (:pools-list-status snap)
                           :listed-pools (:listed-pools snap)
                           :final-movement-status (:status final-move-resp)
                           :final-movement-body (:body final-move-resp)
                           :checked-crud (count all-crud-keys)
                           :checked-versions (count (:versions snap))
                           :checked-worm (count (:worm snap))
                           :checked-tags (count (:tags snap))
                           :crud-mismatches crud-mismatches
                           :resurrected resurrected
                           :duplicate-in-list? (not= (count listed-crud) (count (set listed-crud)))
                           :list-missing (vec (set/difference must-exist-keys (set listed-crud)))
                           :list-phantoms (vec (set/difference (set listed-crud) all-crud-keys))
                           :version-mismatches version-mismatches
                           :worm-failures worm-failures
                           :worm-non403-rejections worm-503-anomalies
                           :tag-mismatches tag-mismatches}))
          (catch Throwable e
            (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn- check-movement-snapshot [test v]
  (let [movement (admin/movement-state (:mode v) (:movement-id v)
                                       (admin/response-json {:status (:final-movement-status v)
                                                             :body (:final-movement-body v)}))
        errors (cond-> []
                 (= :failed movement) (conj {:type :pool-movement-failed})
                 (seq (:crud-mismatches v))
                 (conj {:type :crud-or-multipart-or-cas-corruption :details (:crud-mismatches v)})
                 (seq (:resurrected v)) (conj {:type :deleted-keys-resurrected :keys (:resurrected v)})
                 (:duplicate-in-list? v) (conj {:type :duplicate-keys-in-cross-pool-list})
                 (seq (:list-missing v)) (conj {:type :missing-keys-in-cross-pool-list :keys (:list-missing v)})
                 (seq (:list-phantoms v)) (conj {:type :phantom-keys-in-cross-pool-list :keys (:list-phantoms v)})
                 (seq (:version-mismatches v))
                 (conj {:type :versioned-history-corruption :details (:version-mismatches v)})
                 (seq (:worm-failures v)) (conj {:type :worm-lock-or-payload-compromised :details (:worm-failures v)})
                 (seq (:tag-mismatches v)) (conj {:type :object-tags-lost-or-corrupted :details (:tag-mismatches v)}))]
    {:valid? (cond
               (seq errors) false
               (and (:movement-started? v) (= :completed movement)
                    (<= (or (:pools test) 2) (or (:listed-pools v) 0))
                    (every? #(pos? (get v % 0)) [:checked-crud :checked-versions :checked-worm :checked-tags])
                    (empty? (:worm-non403-rejections v))) true
               :else :unknown)
     :movement-state movement
     :summary (select-keys v [:checked-crud :checked-versions :checked-worm :checked-tags
                              :final-movement-status :worm-non403-rejections])
     :errors errors}))

(defn expansion-movement-composite-checker
  "Check movement identity and completion, in-movement IO, and all final endpoints."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [ok (filter #(= :ok (:type %)) history)
            mid-worm-leaks (filter #(and (= :worm-verify-and-put (:f %))
                                        (false? (get-in % [:value :worm-delete-blocked?]))) ok)
            active-probes (filter #(and (= :admin-movement-probe (:f %))
                                        (= :active (get-in % [:value :movement-state]))) ok)
            snapshots (filter #(= :composite-final-verify (:f %)) ok)
            first-final-idx (if (seq snapshots) (apply min (map :index snapshots)) Long/MAX_VALUE)
            io-op? #(#{:crud-put :crud-delete :crud-copy :cas-update :multipart-put
                       :versioned-put :worm-verify-and-put :tag-put-and-retag} (:f %))
            io-in-window? (when (seq active-probes)
                            (let [start (:index (first active-probes))
                                  end (:index (last active-probes))]
                              (if (< start end)
                                (some #(and (io-op? %) (< start (:index %) end)) ok)
                                ;; Single active probe: require at least one concurrent S3 mutation before final verify
                                (some #(and (io-op? %) (< (:index %) first-final-idx)) ok))))
            by-endpoint (into {} (map (fn [{:keys [value]}] [(:endpoint value) (check-movement-snapshot test value)])) snapshots)
            expected (set (map #(topo/endpoint-url % (:s3-port test)) (:nodes test)))
            missing (set/difference expected (set (keys by-endpoint)))
            errors (cond-> (vec (mapcat :errors (vals by-endpoint)))
                     (seq mid-worm-leaks)
                     (conj {:type :worm-deleted-during-pool-movement :count (count mid-worm-leaks)}))]
        {:valid? (cond
                   (seq errors) false
                   (and io-in-window? (empty? missing) (seq by-endpoint)
                        (every? #(true? (:valid? %)) (vals by-endpoint))) true
                   :else :unknown)
         :io-during-movement-observed? (boolean io-in-window?)
         :missing-endpoints missing
         :endpoints by-endpoint
         :errors errors}))))

(defn- build-composite-workload
  [mode opts]
  (let [seq-n (atom 0)
        mp-n (atom 2000)
        lock-map (ConcurrentHashMap.)
        state (atom {:expanded? false
                     :crud {}
                     :deleted #{}
                     :versions []
                     :worm {}
                     :tags {}})]
    {:expand-from-single-pool? true
     :client (ExpansionCompositeClient. nil nil nil (:bucket opts) mode state lock-map)
     :generator
     (gen/mix
      [(fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :crud-put
            :value {:key (str "live-crud-" (mod i 12))
                    :body (str "live-val-" i "-" (apply str (repeat 96 "L")))}}))
       (fn [_ _]
         {:type :invoke :f :crud-delete
          :value {:key (str "live-crud-" (rand-int 4))}})
       (fn [_ _]
         {:type :invoke :f :crud-copy
          :value {:src-key (str "seed-crud-" (rand-int 6))
                  :dst-key (str "copy-crud-" (rand-int 6))}})
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :cas-update
            :value {:body (str "cas-v-" i)}}))
       (fn [_ _]
         (let [s (swap! mp-n inc)]
           {:type :invoke :f :multipart-put
            :value {:key (str "mp-live-" (mod s 3)) :seed s}}))
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :versioned-put
            :value {:key (str "ver-live-" (mod i 4))
                    :body (str "ver-body-" i)}}))
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :worm-verify-and-put
            :value {:key (str "worm-live-" (mod i 4))
                    :body (str "worm-body-" i)}}))
       (fn [_ _]
         (let [i (swap! seq-n inc)]
           {:type :invoke :f :tag-put-and-retag
            :value {:key (str "tag-live-" (mod i 4))
                    :body (str "tag-body-" i)
                    :tags {"env" (if (even? i) "production" "ephemeral")
                           "seq" (str i)}}}))
       (fn [_ _]
         {:type :invoke :f :admin-movement-probe})])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :composite-final-verify}))
     :checker (expansion-movement-composite-checker)}))

(defn expansion-decommission-all-features-workload
  [opts]
  (build-composite-workload :decommission opts))

(defn expansion-rebalance-all-features-workload
  [opts]
  (build-composite-workload :rebalance opts))

(def composite-workloads
  {:expansion-decommission-all-features expansion-decommission-all-features-workload
   :expansion-rebalance-all-features    expansion-rebalance-all-features-workload})
