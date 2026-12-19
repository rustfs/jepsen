(ns rustfs.jepsen.replacement-timeout
  "Exercise automatic replacement after a degraded delete or with a zero task deadline."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def ^:private drive (topo/data-dir 1))
(def ^:private original-mount "jepsen-replacement-original")
(def ^:private replacement-mount "jepsen-replacement-new")
(def ^:private deleted-bucket "jepsen-deleted-10671")

(defn- mount-source! []
  (str/trim (c/exec :sh :-ec "findmnt -nro SOURCE -M \"$1\" || test $? -eq 1" :sh drive)))

(defn- drive-empty? []
  (str/blank? (c/exec :find drive :-mindepth 1 :-maxdepth 1 :-print :-quit)))

(defn- mount-empty! [source]
  (when-not (and (str/blank? (mount-source!)) (drive-empty?))
    (throw (ex-info "Expected an empty mount point for the Jepsen fixture." {:path drive})))
  (c/exec :mount :-t :tmpfs :-o "size=128m" source drive)
  (when-not (and (= source (mount-source!)) (drive-empty?))
    (throw (ex-info "Expected an empty independently mounted fixture drive." {:path drive :source source}))))

(defn- fixture []
  (reify db/DB
    (setup! [_ _test _node]
      (c/su
       (c/exec :install :-d drive)
       (mount-empty! original-mount)))
    (teardown! [_ test node]
      (c/su
       (rdb/stop-node! test node)
       (when (#{original-mount replacement-mount} (mount-source!))
         (c/exec :umount drive))
       (when-not (and (str/blank? (mount-source!)) (drive-empty?))
         (throw (ex-info "Refusing to clean a non-fixture drive." {:path drive})))))))

(def ^:private payloads
  (let [bytes (topo/non-inline-object-bytes :4x1)]
    (sorted-map "replacement/a" (s3/deterministic-payload-bytes 10282 bytes)
                "replacement/nested/b" (s3/deterministic-payload-bytes 10283 bytes))))

(def ^:private expected-hashes
  (update-vals payloads s3/sha256-hex))

(defn- shard-digests! [test node source]
  (get (c/on-nodes
        test [node]
        (fn [test _node]
          (c/su
           (when-not (= source (mount-source!))
             (throw (ex-info "Unexpected drive during shard verification." {:path drive :source source})))
           (into {}
                 (for [key (keys payloads)
                       :let [path (str drive "/" (:bucket test) "/" key)
                             part (str/trim (c/exec :find path :-maxdepth 2 :-type :f :-name "part.1" :-print :-quit))]]
                   (do (c/exec :test :-s (str path "/xl.meta"))
                       (c/exec :test :-s part)
                       [key (first (str/split (c/exec :sha256sum part) #"\s+"))]))))))
       node))

(defn- swap-drive! [test node]
  (get (c/on-nodes
        test [node]
        (fn [test node]
          (c/su
           (rdb/stop-node! test node)
           (when-not (= original-mount (mount-source!))
             (throw (ex-info "Refusing to unmount a non-fixture drive." {:path drive :node node})))
           (c/exec :umount drive)
           (mount-empty! replacement-mount)
           (c/exec :chown rdb/daemon-user drive)
           {:empty-replacement? true})))
       node))

(defn- bucket-directories! [test]
  (c/on-nodes test (:nodes test)
              (fn [_test node]
                (c/su
                 (when-not (= original-mount (mount-source!))
                   (throw (ex-info "Expected the original drive before replacement." {:node node})))
                 (let [path (str drive "/" deleted-bucket)]
                   (cond
                     (str/blank? (c/exec :find drive :-maxdepth 1 :-type :d :-name deleted-bucket))
                     :absent
                     (str/blank? (c/exec :find path :-mindepth 1 :-print :-quit))
                     :empty
                     :else :nonempty))))))

(defn- target-records [cluster slot]
  (when (true? (get cluster "definitive"))
    (filterv #(= [slot] (get % "targetSlots")) (get cluster "records"))))

(defn- completed-record? [record]
  (let [task-id (get record "taskId")
        verified-at (get record "verifiedAt")]
    (and (= "completed" (get record "state"))
         (string? task-id)
         (not (str/blank? task-id))
         (number? verified-at)
         (pos? verified-at))))

(defn- wait-for-proof! [test witness target]
  (let [slot (str (str/lower-case (topo/endpoint-url target (:s3-port test))) drive)
        timeout-ms (:request-timeout-ms test 5000)
        http (admin/make-http-client timeout-ms)
        deadline (+ (System/nanoTime) (* 120 1000000000))
        request {:http http
                 :endpoint (topo/endpoint-url witness (:s3-port test))
                 :method "GET"
                 :path (:replacement-recovery admin/paths)
                 :access-key (:access-key test)
                 :secret-key (:secret-key test)
                 :timeout-ms timeout-ms}]
    (try
      (loop []
        (let [{:keys [status] :as response}
              (try
                (admin/admin-request! request)
                (catch java.io.IOException e
                  {:transport-error (.getMessage e)}))
              cluster (when (= 200 status) (get (admin/response-json response) "cluster"))
              records (target-records cluster slot)
              proof (some #(when (completed-record? %) %) records)
              terminal (some #(when (= "unrecoverable" (get % "state")) %) records)
              evidence {:slot slot :status status :cluster-definitive? (get cluster "definitive")
                        :cluster-reason (get cluster "reason")
                        :records records :transport-error (:transport-error response)}]
          (cond
            terminal (assoc evidence :error :unrecoverable)
            proof (assoc evidence :proof proof)
            (>= (System/nanoTime) deadline) (assoc evidence :error :completion-not-observed)
            :else (do (Thread/sleep 500) (recur)))))
      (finally (admin/close-http-client! http)))))

(defn- observe-s3! [test node f]
  (let [conn (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                             :access-key (:access-key test)
                             :secret-key (:secret-key test)
                             :timeout-ms (:request-timeout-ms test)})
        bucket (:bucket test)]
    (try
      (case f
        :create-bucket (s3/ensure-bucket! conn deleted-bucket)
        :delete-bucket (s3/delete-bucket! conn deleted-bucket)
        :check-absence (let [listed (set (s3/list-buckets! conn))]
                         {:exists? (s3/head-bucket! conn deleted-bucket)
                          :listed? (contains? listed deleted-bucket)
                          :control-listed? (contains? listed bucket)})
        :seed (do
                (s3/ensure-bucket! conn bucket :versioned? false)
                (doseq [[key bytes] payloads]
                  (s3/put-object! conn bucket key bytes))
                {:written-keys (vec (keys payloads))})
        (into {} (for [key (keys payloads)]
                   [key (:sha256 (s3/get-object! conn bucket key))])))
      (finally (s3/close-client! conn)))))

(defrecord ReplacementClient []
  client/Client
  (open! [this _test _node] this)
  (setup! [_ _test])
  (invoke! [_ test {:keys [f node] :as op}]
    (let [[target witness stale] (:nodes test)
          [success? evidence]
          (case f
            (:seed :create-bucket) [true (observe-s3! test node f)]
            :stop (do
                    (c/on-nodes test [node] (fn [test node] (c/su (rdb/stop-node! test node))))
                    [true nil])
            :delete-bucket (let [result (observe-s3! test node f)] [(= :deleted result) result])
            :check-absence (let [result (observe-s3! test node f)]
                             [(= {:exists? false :listed? false :control-listed? true} result) result])
            :check-remnant (let [dirs (bucket-directories! test)]
                              [(= {target :absent witness :absent stale :empty} dirs) dirs])
            :before-shards [true (shard-digests! test node original-mount)]
            :swap-drive (let [result (swap-drive! test node)] [(:empty-replacement? result) result])
            :degraded-read (let [result (observe-s3! test node f)] [(= expected-hashes result) result])
            :restart (do
                       (c/on-nodes test [node] (fn [test node] (c/su (rdb/start-node! test node))))
                       (rdb/wait-ready! test node)
                       [true nil])
            :replacement-proof (let [result (wait-for-proof! test witness target)] [(:proof result) result])
            :replacement-shards [true (shard-digests! test node replacement-mount)]
            :recovered-read (let [result (observe-s3! test node f)] [(= expected-hashes result) result]))]
      (assoc op :type (if success? :ok :fail) :value evidence)))
  (teardown! [_ _test])
  (close! [_ _test]))

(defn- plan [[target witness stale :as nodes] remnant?]
  (vec (concat
        [{:f :seed :node witness}
         {:f :before-shards :node target}]
        (when remnant?
          [{:f :create-bucket :node witness}
           {:f :stop :node stale}
           {:f :delete-bucket :node witness}
           {:f :restart :node stale}
           {:f :check-absence :node stale}
           {:f :check-remnant :node stale}])
        [{:f :swap-drive :node target}
         {:f :degraded-read :node witness}
         {:f :restart :node target}
         {:f :replacement-proof :node witness}
         {:f :replacement-shards :node target}]
        (for [node nodes] {:f :recovered-read :node node})
        (when remnant?
          (for [node nodes] {:f :check-absence :node node})))))

(defn- workload-checker [expected]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [events (filterv #(= :ok (:type %)) history)
            actual (mapv #(select-keys % [:f :node]) events)
            observations (group-by :f events)
            originals (get-in observations [:before-shards 0 :value])
            repaired (get-in observations [:replacement-shards 0 :value])
            same-shards? (and (= (set (keys payloads)) (set (keys originals)))
                              (= originals repaired))]
        {:valid? (and (= expected actual) same-shards?)
         :same-shards? same-shards?
         :expected expected
         :successful actual
         :replacement (some #(when (= :replacement-proof (:f %)) (:value %))
                            (remove #(= :invoke (:type %)) history))}))))

(defn workload [{:keys [nodes topology pools faults rustfs-env workload bucket]}]
  (let [remnant? (= :replacement-delete-remnant workload)
        required-topology (if remnant? :3x1 :4x1)
        required-env (cond-> {:RUSTFS_HEAL_REPLACEMENT_MOUNT_ROOTS drive
                              :RUSTFS_STORAGE_CLASS_STANDARD (if remnant? "EC:1" "EC:2")}
                       (not remnant?) (assoc :RUSTFS_HEAL_TASK_TIMEOUT_SECS "0"))
        steps (plan nodes remnant?)]
    (when-not (and (= required-topology topology) (= 1 pools) (empty? faults)
                   (= (:nodes (topo/topologies topology)) (count (distinct nodes)) (count nodes)))
      (throw (ex-info (str "Use --topology " (name required-topology) " --pools 1 --faults none.")
                      {:topology topology :pools pools :faults faults})))
    (when (and remnant? (= bucket deleted-bucket))
      (throw (ex-info "The control bucket must be distinct from the deleted bucket." {:bucket bucket})))
    (doseq [[k value] required-env
            :let [override (find rustfs-env k)]
            :when (and override (not= value (val override)))]
      (throw (ex-info "A RustFS environment override conflicts with the replacement fixture."
                      {:variable k :required value})))
    {:client (->ReplacementClient)
     :db-fixture (fixture)
     :db-env required-env
     :phased-generator-fn (fn [_test _nemesis _recovery]
                            (gen/clients
                             (apply gen/phases
                                    (map #(gen/once (assoc % :type :invoke)) steps))))
     :checker (workload-checker steps)}))
