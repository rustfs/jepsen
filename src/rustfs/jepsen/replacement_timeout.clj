(ns rustfs.jepsen.replacement-timeout
  "Exercise automatic replacement after a degraded delete, a zero deadline or a legacy remount."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.util Base64]))

(def ^:private drive (topo/data-dir 1))
(def ^:private original-mount "jepsen-replacement-original")
(def ^:private replacement-mount "jepsen-replacement-new")
(def ^:private deleted-bucket "jepsen-deleted-10671")
(def ^:private marker (str drive "/.rustfs.sys/healing.bin"))
(def ^:private sentinel "bulk/0")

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

(def ^:private remount-payloads
  (assoc payloads sentinel (s3/deterministic-payload-bytes 10285 (topo/non-inline-object-bytes :4x1))))

(def ^:private expected-hashes (update-vals payloads s3/sha256-hex))
(def ^:private remount-hashes (update-vals remount-payloads s3/sha256-hex))

(defn- shard-digests! [test node source]
  (get (c/on-nodes
        test [node]
        (fn [test _node]
          (c/su
           (when-not (= source (mount-source!))
             (throw (ex-info "Unexpected drive during shard verification." {:path drive :source source})))
           (when (and (:upgrade-from-binary test) (= source replacement-mount))
             (c/exec :test "!" :-e marker))
           (into {}
                 (for [key (keys (if (:upgrade-from-binary test) remount-payloads payloads))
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

(def ^:private rebind-script
  ;; A shared source parent prevents MS_MOVE. Only change propagation on our
  ;; private staging mount. Preserve the original failure if cleanup also fails.
  "set -eu
stage=$(mktemp -d)
hold=$stage/hold
cleanup() {
  rc=$?
  trap - EXIT
  cleanup_rc=0
  if [ \"$held\" = yes ]; then umount \"$hold\" || cleanup_rc=$?; fi
  if [ -d \"$hold\" ]; then rmdir \"$hold\" || cleanup_rc=$?; fi
  if [ \"$bound\" = yes ]; then umount \"$stage\" || cleanup_rc=$?; fi
  rmdir \"$stage\" || cleanup_rc=$?
  if [ \"$rc\" -ne 0 ]; then exit \"$rc\"; fi
  exit \"$cleanup_rc\"
}
bound=no
held=no
trap cleanup EXIT
mount --bind \"$stage\" \"$stage\"
bound=yes
mount --make-private \"$stage\"
mkdir \"$hold\"
mount --bind \"$1\" \"$hold\"
held=yes
umount \"$1\"
mount --move \"$hold\" \"$1\"
held=no")

(defn- mount-identity! []
  {:mount (parse-long (str/trim (c/exec :findmnt :-nro :ID :-M drive)))
   :root (str/trim (c/exec :stat :-c "%d:%i" drive))
   :marker (str/trim (c/exec :cat marker))})

(defn- legacy-forward-key [intent bucket task-id]
  (let [token (get intent "resume_cursor")]
    (when (and (= task-id (get intent "task_id") (get intent "replacement_generation"))
               (= bucket (get intent "current_bucket"))
               (= "pool_0_set_0" (get intent "set_disk_id"))
               (= "rebuilding" (get intent "replacement_phase"))
               (= "Heal task timeout" (get intent "error_message"))
               (string? token) (str/starts-with? token "dw1:"))
      (String. (.decode (Base64/getUrlDecoder) (subs token 4)) "UTF-8"))))

(defn- remount! [test node]
  (c/on-nodes test (:nodes test) (fn [t n] (c/su (rdb/stop-node! t n))))
  (let [before (get (c/on-nodes test [node] (fn [_ _] (c/su (mount-identity!)))) node)
        [_ task-id] (re-matches #"pool_0_set_0:([0-9a-f-]{36})" (:marker before))
        path (str drive "/.rustfs.sys/buckets/ahm-replacement/" task-id "_ahm_replacement_intent.json")
        copies (c/on-nodes test (rest (:nodes test))
                           (fn [_ _] (c/su (c/exec :sh :-ec "if test -f \"$1\"; then cat \"$1\"; fi" :sh path))))
        intents (remove str/blank? (vals copies))
        forward (when (and task-id (= 1 (count intents)))
                  (legacy-forward-key (admin/parse-json-body (first intents)) (:bucket test) task-id))]
    (when-not (and forward (pos? (compare forward sentinel)))
      (throw (ex-info "Legacy timeout did not persist a cursor beyond the first bulk key." {:forward forward})))
    (get (c/on-nodes
          test [node]
          (fn [_ _]
            (c/su
             (when-not (= replacement-mount (mount-source!))
               (throw (ex-info "Refusing to rebind a non-fixture drive." {:node node})))
             ;; Force work behind the old cursor. Reads from survivors alone
             ;; cannot prove that this shard was rebuilt on the successor.
             (let [key (str drive "/" (:bucket test) "/" sentinel)]
               (when-not (re-matches #"[a-z0-9][a-z0-9.-]*" (:bucket test))
                 (throw (ex-info "Refusing to move a non-fixture key." {})))
               (c/exec :test :-s (str key "/xl.meta"))
               (c/exec :mv :-T key (str drive "/.rustfs.sys/jepsen-held-" task-id))
               (c/exec :test "!" :-e key)
               (c/exec :sh :-ec rebind-script :sh drive)
               {:before before :after (mount-identity!) :forward forward :missing sentinel}))))
         node)))

(defn- running-binaries! [test]
  (c/on-nodes test (:nodes test)
              (fn [_ _]
                (c/su
                 (let [exe (str "/proc/" (:pid (rdb/node-process!)) "/exe")]
                   (first (str/split (c/exec :sha256sum exe) #"\s+")))))))

(defn- start! [test nodes]
  (c/on-nodes test nodes (fn [t n] (c/su (rdb/start-node! t n))))
  (c/on-nodes test nodes rdb/wait-ready!))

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
        bucket (:bucket test)
        objects (if (:upgrade-from-binary test) remount-payloads payloads)]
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
                (when (:upgrade-from-binary test)
                  ;; Keep serial legacy reconstruction busy past the one-second deadline.
                  (let [small (s3/deterministic-payload-bytes 10284 1024)]
                    (doseq [n (range 1 2048)]
                      (s3/put-object! conn bucket (str "bulk/" n) small))))
                (doseq [[key bytes] objects]
                  (s3/put-object! conn bucket key bytes))
                {:written-keys (vec (keys objects))})
        (into {} (for [key (keys objects)]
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
            (:degraded-read :recovered-read)
            (let [result (observe-s3! test node f)]
              [(= (if (:upgrade-from-binary test) remount-hashes expected-hashes) result) result])
            :legacy-timeout (let [_ (start! test [node])
                                  result (wait-for-record! test witness target true)]
                              [(= "Heal task timeout" (get-in result [:timeout "reason"]))
                               (assoc result :binaries (running-binaries! test))])
            :remount [true (remount! test node)]
            :upgrade (let [nodes (:nodes test)]
                       (c/on-nodes test nodes (fn [_ _] (c/su (c/exec :test "!" :-e rdb/pid-file))))
                       (c/on-nodes test nodes (fn [t _] (c/su (rdb/install-release! t))))
                       (start! test nodes)
                       [true (running-binaries! test)])
            :restart (do (start! test [node]) [true nil])
            :replacement-proof (let [result (wait-for-record! test witness target false)] [(:proof result) result])
            :replacement-shards (let [hashes (shard-digests! test node replacement-mount)]
                                  [true (if (:upgrade-from-binary test)
                                          {:hashes hashes :marker-cleared? true}
                                          hashes)]))]
      (assoc op :type (if success? :ok :fail) :value evidence)))
  (teardown! [_ _test])
  (close! [_ _test]))

(defn- verified-handoff? [nodes observations]
  (let [legacy (get-in observations [:legacy-timeout 0 :value])
        {:keys [before after forward missing]} (get-in observations [:remount 0 :value])
        {:keys [proof records slot] :as recovery} (get-in observations [:replacement-proof 0 :value])
        old-binaries (:binaries legacy)
        new-binaries (get-in observations [:upgrade 0 :value])
        old (:timeout legacy)
        id (get old "taskId")
        prior (some #(when (= id (get % "taskId")) %) records)
        successor (get prior "successorTaskId")]
    (and (= (set nodes) (set (keys old-binaries)) (set (keys new-binaries)))
         (every? #(and (= 1 (count (set (vals %)))) (not (str/blank? (first (vals %)))))
                 [old-binaries new-binaries])
         (not= old-binaries new-binaries)
         (true? (get-in observations [:replacement-shards 0 :value :marker-cleared?]))
         (= sentinel missing)
         (string? forward) (pos? (compare forward sentinel))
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

(defn- plan [[target witness stale :as nodes] remnant? upgrade?]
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
         {:f :degraded-read :node witness}]
        (if upgrade?
          [{:f :legacy-timeout :node target}
           {:f :remount :node target}
           {:f :upgrade :node target}]
          [{:f :restart :node target}])
        [{:f :replacement-proof :node witness}
         {:f :replacement-shards :node target}]
        (for [node nodes] {:f :recovered-read :node node})
        (when remnant?
          (for [node nodes] {:f :check-absence :node node})))))

(defn- workload-checker [expected upgrade?]
  (reify checker/Checker
    (check [_ test history _opts]
      (let [events (filterv #(= :ok (:type %)) history)
            actual (mapv #(select-keys % [:f :node]) events)
            observations (group-by :f events)
            originals (get-in observations [:before-shards 0 :value])
            target (get-in observations [:replacement-shards 0 :value])
            repaired (if upgrade? (:hashes target) target)
            reads (concat (:degraded-read observations) (:recovered-read observations))
            hashes (if upgrade? remount-hashes expected-hashes)
            exact-reads? (every? #(= hashes (:value %)) reads)
            same-shards? (and (= (set (keys hashes)) (set (keys originals)))
                              (= originals repaired))]
        {:valid? (boolean (and (= expected actual) same-shards? exact-reads?
                               (or (not upgrade?) (verified-handoff? (:nodes test) observations))))
         :same-shards? same-shards?
         :expected expected
         :successful actual
         :replacement (some #(when (= :replacement-proof (:f %)) (:value %))
                            (remove #(= :invoke (:type %)) history))}))))

(defn workload [{:keys [nodes topology pools faults rustfs-env workload bucket local-binary upgrade-from-binary]}]
  (let [remnant? (= :replacement-delete-remnant workload)
        upgrade? (some? upgrade-from-binary)
        required-topology (if remnant? :3x1 :4x1)
        required-env (cond-> {:RUSTFS_HEAL_REPLACEMENT_MOUNT_ROOTS drive
                              :RUSTFS_STORAGE_CLASS_STANDARD (if remnant? "EC:1" "EC:2")}
                       (not remnant?) (assoc :RUSTFS_HEAL_TASK_TIMEOUT_SECS (if upgrade? "1" "0"))
                       upgrade? (assoc :RUSTFS_HEAL_PAGE_PARALLEL_ENABLE "false"))
        steps (plan nodes remnant? upgrade?)]
    (when (and upgrade? (or remnant? (str/blank? upgrade-from-binary) (str/blank? local-binary)))
      (throw (ex-info "Use both binaries only with replacement-timeout." {})))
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
     :checker (workload-checker steps upgrade?)}))
