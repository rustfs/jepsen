(ns rustfs.jepsen.replacement-timeout
  "Exercise automatic recovery across the generic deadline and a legacy remount."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as nemesis]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def ^:private drive (topo/data-dir 1))
(def ^:private original-mount "jepsen-replacement-original")
(def ^:private replacement-mount "jepsen-replacement-new")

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

(defn- remount! [test node]
  (get (c/on-nodes
        test [node]
        (fn [test node]
          (c/su
           (rdb/stop-node! test node)
           (when-not (= replacement-mount (mount-source!))
             (throw (ex-info "Refusing to rebind a non-fixture drive." {:node node})))
           (let [identity! #(hash-map :mount (parse-long (str/trim (c/exec :findmnt :-nro :ID :-M drive)))
                                      :root (str/trim (c/exec :stat :-c "%d:%i" drive))
                                      :marker (str/trim (c/exec :cat (str drive "/.rustfs.sys/healing.bin"))))
                 before (identity!)
                 hold (str/trim (c/exec :mktemp :-d))]
             ;; Allocate the bind mount before unmounting so Linux cannot reuse the old ID.
             (try
               (c/exec :mount :--bind drive hold)
               (try
                 (c/exec :umount drive)
                 (c/exec :mount :--move hold drive)
                 (catch Exception e
                   (c/exec :umount hold)
                   (throw e)))
               (finally (c/exec :rmdir hold)))
             {:before before :after (identity!)}))))
       node))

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

(defn- wait-for-record! [test witness target legacy?]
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
            (and legacy? terminal) (assoc evidence :timeout terminal)
            (and legacy? proof) (assoc evidence :error :legacy-did-not-time-out)
            (and terminal (not (:upgrade-from-binary test))) (assoc evidence :error :unrecoverable)
            (and proof (not terminal)) (assoc evidence :proof proof)
            (>= (System/nanoTime) deadline) (assoc evidence :error :record-not-observed)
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
        :seed (do
                (s3/ensure-bucket! conn bucket :versioned? false)
                (when (:upgrade-from-binary test)
                  ;; Keep serial legacy reconstruction busy past the one-second deadline.
                  (let [small (s3/deterministic-payload-bytes 10284 1024)]
                    (dotimes [n 2048]
                      (s3/put-object! conn bucket (str "bulk/" n) small))))
                (doseq [[key bytes] payloads]
                  (s3/put-object! conn bucket key bytes))
                {:written-keys (vec (keys payloads))})
        (into {} (for [key (keys payloads)]
                   [key (:sha256 (s3/get-object! conn bucket key))])))
      (finally (s3/close-client! conn)))))

(defrecord ReplacementTimeoutClient [staged]
  client/Client
  (open! [this _test _node] this)
  (setup! [_ _test])
  (invoke! [_ test {:keys [f node] :as op}]
    (let [[target witness] (:nodes test)
          [success? evidence]
          (case f
            :seed [true (observe-s3! test node f)]
            :before-shards [true (shard-digests! test node original-mount)]
            :swap-drive (let [result (swap-drive! test node)] [(:empty-replacement? result) result])
            :degraded-read (let [result (observe-s3! test node f)] [(= expected-hashes result) result])
            :legacy-timeout (let [binary (nemesis/swap-node-binary! test node :old staged)
                                  result (wait-for-record! test witness target true)]
                              [(= "Heal task timeout" (get-in result [:timeout "reason"]))
                               (assoc result :binary binary)])
            :remount [true (remount! test node)]
            :restart (if (:upgrade-from-binary test)
                       [true (nemesis/swap-node-binary! test node :new staged)]
                       (do
                         (c/on-nodes test [node] (fn [test node] (c/su (rdb/start-node! test node))))
                         (rdb/wait-ready! test node)
                         [true nil]))
            :replacement-proof (let [result (wait-for-record! test witness target false)] [(:proof result) result])
            :replacement-shards [true (shard-digests! test node replacement-mount)]
            :recovered-read (let [result (observe-s3! test node f)] [(= expected-hashes result) result]))]
      (assoc op :type (if success? :ok :fail) :value evidence)))
  (teardown! [_ _test])
  (close! [_ _test]))

(defn- plan [[target witness :as nodes] upgrade?]
  (vec (concat [{:f :seed :node witness}
                {:f :before-shards :node target}
                {:f :swap-drive :node target}
                {:f :degraded-read :node witness}]
               (when upgrade?
                 [{:f :legacy-timeout :node target}
                  {:f :remount :node target}])
               [{:f :restart :node target}
                {:f :replacement-proof :node witness}
                {:f :replacement-shards :node target}]
               (for [node nodes] {:f :recovered-read :node node}))))

(defn- verified-handoff? [observations]
  (let [legacy (get-in observations [:legacy-timeout 0 :value])
        {:keys [before after]} (get-in observations [:remount 0 :value])
        {:keys [proof records slot] :as recovery} (get-in observations [:replacement-proof 0 :value])
        old-sha (get-in legacy [:binary :binary-sha256])
        new-sha (get-in observations [:restart 0 :value :binary-sha256])
        old (:timeout legacy)
        id (get old "taskId")
        prior (some #(when (= id (get % "taskId")) %) records)
        successor (get prior "successorTaskId")]
    (and (not (str/blank? old-sha)) (not (str/blank? new-sha)) (not= old-sha new-sha)
         (true? (:cluster-definitive? legacy))
         (true? (:cluster-definitive? recovery))
         (= "unrecoverable" (get old "state"))
         (= "Heal task timeout" (get old "reason"))
         (nil? (get old "verifiedAt"))
         (nil? (get old "successorTaskId"))
         (not (str/blank? id))
         (= id (get old "generation") (get prior "generation"))
         (= (:slot legacy) slot)
         (= [slot] (get old "targetSlots") (get prior "targetSlots") (get proof "targetSlots"))
         (= "pool_0_set_0" (get old "setDiskId") (get prior "setDiskId") (get proof "setDiskId"))
         (= (str "pool_0_set_0:" id) (:marker before) (:marker after))
         (not (str/blank? (:root before)))
         (= (:root before) (:root after))
         (pos-int? (:mount before)) (pos-int? (:mount after))
         (not= (:mount before) (:mount after))
         (= "transferred" (get prior "state"))
         (nil? (get prior "verifiedAt"))
         (not= id successor)
         (= successor (get proof "taskId") (get proof "generation"))
         (completed-record? proof)
         (nil? (get proof "successorTaskId"))
         (= #{prior proof} (set records)))))

(defn- workload-checker [expected upgrade?]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [events (filterv #(= :ok (:type %)) history)
            actual (mapv #(select-keys % [:f :node]) events)
            observations (group-by :f events)
            originals (get-in observations [:before-shards 0 :value])
            repaired (get-in observations [:replacement-shards 0 :value])
            reads (concat (:degraded-read observations) (:recovered-read observations))
            exact-reads? (every? #(= expected-hashes (:value %)) reads)
            same-shards? (and (= (set (keys payloads)) (set (keys originals)))
                              (= originals repaired))]
        {:valid? (boolean (and (= expected actual) same-shards? exact-reads?
                               (or (not upgrade?) (verified-handoff? observations))))
         :same-shards? same-shards?
         :expected expected
         :successful actual
         :replacement (some #(when (= :replacement-proof (:f %)) (:value %))
                            (remove #(= :invoke (:type %)) history))}))))

(defn workload [{:keys [nodes topology pools faults rustfs-env local-binary upgrade-from-binary]}]
  (when-not (and (= :4x1 topology) (= 1 pools) (empty? faults) (= 4 (count nodes)))
    (throw (ex-info "Use --topology 4x1 --pools 1 --faults none for replacement timeout."
                    {:topology topology :pools pools :faults faults})))
  (when (and upgrade-from-binary (or (str/blank? upgrade-from-binary) (str/blank? local-binary)))
    (throw (ex-info "The remount scenario needs both --upgrade-from-binary and --local-binary." {})))
  (let [upgrade? (some? upgrade-from-binary)
        steps (plan nodes upgrade?)
        required-env (cond-> {:RUSTFS_HEAL_REPLACEMENT_MOUNT_ROOTS drive
                              :RUSTFS_HEAL_TASK_TIMEOUT_SECS (if upgrade? "1" "0")
                              :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
                       upgrade? (assoc :RUSTFS_HEAL_PAGE_PARALLEL_ENABLE "false"))]
    (doseq [[k value] required-env
            :let [override (find rustfs-env k)]
            :when (and override (not= value (val override)))]
      (throw (ex-info "A RustFS environment override conflicts with the replacement timeout fixture."
                      {:variable k :required value})))
    {:client (->ReplacementTimeoutClient (atom #{}))
     :db-fixture (fixture)
     :db-env required-env
     :phased-generator-fn (fn [_test _nemesis _recovery]
                            (gen/clients
                             (apply gen/phases
                                    (map #(gen/once (assoc % :type :invoke)) steps))))
     :checker (workload-checker steps upgrade?)}))
