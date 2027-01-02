(ns rustfs.jepsen.missing-shard
  "A reversible, single-file fixture for rustfs/rustfs#9764 and #8953."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.util Arrays UUID]))

(def ^:private marker "control")
(def ^:private marker-sha (s3/sha256-hex (.getBytes marker "UTF-8")))

(defn- guard! [condition message]
  (when-not condition (throw (ex-info message {}))))

(defn- fixture [parity test id]
  (guard! (= id (str (UUID/fromString id))) "Expected a generated fixture UUID")
  (let [bucket (str "jepsen-ec" parity "-" id)
        key (str "object-" id)
        drive (if (= :3x2 (:topology test)) 2 1)]
    {:id id :bucket bucket :key key :parity parity
     :target (nth (:nodes test) parity)
     :dir (str (topo/data-dir drive) "/" bucket "/" key)
     :backup (str db/runtime-dir "/" bucket ".part.1.bak")}))

(defn- unique-part [dir paths]
  (let [parts (str/split-lines paths)
        path (first parts)]
    (guard! (and (= 1 (count parts))
                 (str/starts-with? path (str dir "/"))
                 (re-matches #"(?:[a-fA-F0-9-]{32,36}/)?part\.1" (subs path (inc (count dir)))))
            "Need exactly one non-inline part.1 for this fixture object")
    path))

(defn- file-sha! [path]
  (guard! (= path (str/trim (c/exec :realpath :-e :-- path))) "Unexpected shard path")
  (c/exec :test :-f path)
  (c/exec :test :-s path)
  (let [sha (first (str/split (c/exec :sha256sum :-- path) #"\s+"))]
    (guard! (re-matches #"[a-f0-9]{64}" sha) "Missing shard checksum")
    sha))

(defn- require-absent! [path]
  (c/exec :test :! :-e path)
  (c/exec :test :! :-L path))

(defn- shard-command! [{:keys [dir backup]} action {:keys [path sha]}]
  (guard! (= dir (str/trim (c/exec :realpath :-e :-- dir))) "Unexpected object directory")
  (guard! (= backup (str/trim (c/exec :realpath :-m :-- backup))) "Unexpected backup path")
  (when-not (= :identify action)
    (guard! (and (string? path) (string? sha) (re-matches #"[a-f0-9]{64}" sha))
            "Missing shard identity")
    (unique-part dir path))
  (case action
    :identify
    (let [part (unique-part dir (c/exec :find dir :-maxdepth 2 :-type :f :-name "part.1" :-print))]
      (require-absent! backup)
      {:path part :sha (file-sha! part)})

    :displace
    (do (require-absent! backup)
        (guard! (= sha (file-sha! path)) "Shard changed before injection")
        (c/exec :mv :-n :-- path backup)
        (require-absent! path)
        (guard! (= sha (file-sha! backup)) "Backup checksum mismatch")
        {:absent? true :backup-sha sha})

    :inspect
    (do (guard! (= sha (file-sha! backup)) "Backup changed during the trial")
        (if (cu/exists? path) {:present? true :sha (file-sha! path)} {:present? false}))

    :restore
    (do
      ;; Never replace a repaired shard. Keep the backup on any mismatch.
      (when-not (cu/exists? path)
        (require-absent! path)
        (guard! (= sha (file-sha! backup)) "Cannot restore an invalid backup")
        (c/exec :mv :-n :-- backup path))
      (guard! (= sha (file-sha! path)) "Original shard contents were not recovered")
      (when (cu/exists? backup)
        (guard! (= sha (file-sha! backup)) "Unexpected backup contents")
        (c/exec :rm :-- backup))
      {:restored-sha sha})))

(defn remote-shard! [test plan action descriptor]
  (let [{:keys [target parity id]} plan]
    (guard! (= plan (fixture parity test id)) "The fixture does not match this run")
    (get (c/on-nodes test [target]
                     (fn [_ _] (c/su (shard-command! plan action descriptor)))) target)))

(defn- get-result [conn bucket key & args]
  (try
    (select-keys (apply s3/get-object! conn bucket key args)
                 (if (seq args) [:status :sha256 :content-range] [:status :sha256]))
    (catch Exception e
      (select-keys (s3/classify-exception e) [:status :code]))))

(defn- observe! [conn {:keys [bucket key]}]
  {:full (get-result conn bucket key)
   :range (get-result conn bucket key :range [0 4095])
   :control (get-result conn bucket marker)})

(defn- expected [^bytes data]
  {:full {:status 200 :sha256 (s3/sha256-hex data)}
   :range {:status 206 :sha256 (s3/sha256-hex (Arrays/copyOfRange data 0 4096))
           :content-range (str "bytes 0-4095/" (alength data))}
   :control {:status 200 :sha256 marker-sha}})

(defn- geometry! [opts]
  (let [backend (get (admin/response-json (admin/get-storage-info! opts)) "backend")]
    (into {} (for [[k name] [[:online "onlineDisks"] [:offline "offlineDisks"]
                             [:unknown "unknownDisks"] [:parity "standardSCParity"]]
                   :let [v (get backend name)] :when (number? v)]
               [k (.longValueExact (bigdec v))]))))

(defn- geometry-ok? [test plan geometry]
  (and (= 0 (:offline geometry) (:unknown geometry))
       (= (:online geometry) (get-in topo/topologies [(:topology test) :drives]))
       (= (:parity plan) (:parity geometry))))

(defn- wait-for-shard! [test plan descriptor]
  (let [deadline (+ (System/nanoTime) 30000000000)]
    (loop []
      (let [state (remote-shard! test plan :inspect descriptor)]
        (if (or (:present? state) (>= (System/nanoTime) deadline))
          state
          (do (Thread/sleep 500) (recur)))))))

(defn- trial! [{:keys [conn opts plan]} test]
  (let [descriptor (remote-shard! test plan :identify nil)
        restored (atom nil)
        result (try
                 (let [taken (remote-shard! test plan :displace descriptor)
                       _ (guard! (true? (:absent? taken)) "No shard removal confirmation")
                       reads (observe! conn plan)
                       after-reads (remote-shard! test plan :inspect descriptor)]
                   (merge descriptor taken {:reads reads :after-reads after-reads}
                          (when (= 1 (:parity plan))
                            (let [response (admin/wait-bucket-heal!
                                            (assoc opts :bucket (:bucket plan) :scan-mode 2
                                                   :recursive? true :timeout-ms 30000 :wait-timeout-ms 45000))]
                              {:heal-status (:status response)
                               :after-heal (wait-for-shard! test plan descriptor)}))))
                 (finally
                   ;; Do not use this rollback as evidence of a server heal.
                   (reset! restored (remote-shard! test plan :restore descriptor))))]
    (merge result @restored)))

(defrecord ShardClient [plan data controls node conn opts]
  client/Client
  (open! [this test n]
    (let [opts (assoc (select-keys test [:access-key :secret-key])
                      :endpoint (topo/endpoint-url n (:s3-port test 9000))
                      :timeout-ms (:request-timeout-ms test 5000))]
      (assoc this :node n :conn (s3/make-client opts)
             :opts (assoc opts :http (admin/make-http-client (:timeout-ms opts))
                          :observation-route (admin/observation-route test)))))
  (setup! [_ _])
  (invoke! [this test op]
    (let [{:keys [bucket key]} plan
          sample (assoc op :node node :fixture (:id plan))]
      (try
        (assoc sample :type :ok
               :value (case (:f op)
                        :shard-seed
                        (do (guard! (false? (s3/head-bucket! conn bucket)) "Expected a fresh bucket")
                            (s3/ensure-bucket! conn bucket)
                            (s3/put-object! conn bucket marker marker)
                            (let [put (s3/put-object! conn bucket key data)
                                  geometry (geometry! opts)]
                              (when (and (= (:sha256 put) (get-in (expected data) [:full :sha256]))
                                         (geometry-ok? test plan geometry))
                                (swap! controls assoc :seeded? true))
                              {:sha256 (:sha256 put) :geometry geometry}))
                        :shard-before
                        (let [reads (observe! conn plan)]
                          (when (= (expected data) reads)
                            (swap! controls update :nodes conj node))
                          reads)
                        :shard-trial
                        (if (and (:seeded? @controls) (= (set (:nodes test)) (:nodes @controls)))
                          (trial! this test)
                          {:skipped? true})
                        :shard-final (observe! conn plan)))
        (catch Exception e
          (assoc sample :type :fail :error (s3/classify-exception e)
                 :backup (:backup plan) :target (:target plan))))))
  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn) (admin/close-http-client! (:http opts))))

(defn- ec0-rejected? [{:keys [status code]}]
  (and (#{404 500 503} status) (not (str/blank? code))))

(defn shard-checker [plan wanted]
  (reify checker/Checker
    (check [_ test history _]
      (let [nodes (set (:nodes test))
            ops (filter #(and (= (:id plan) (:fixture %)) (nodes (:node %))) history)
            groups (group-by :f (filter #(= :ok (:type %)) ops))
            seed (first (:shard-seed groups))
            before (:shard-before groups)
            trial (first (:shard-trial groups))
            final (:shard-final groups)
            {:keys [path sha backup-sha restored-sha absent? reads after-reads heal-status after-heal]} (:value trial)
            ec0? (zero? (:parity plan))
            injected? (and (true? absent?) (string? path)
                           (try (= path (unique-part (:dir plan) path)) (catch Exception _ false))
                           (string? sha) (re-matches #"[a-f0-9]{64}" sha)
                           (= sha backup-sha))
            ordered? (fn [op idx] (when-let [start (h/invocation history op)]
                                     (< idx (:index start))))
            covered? (fn [checks idx]
                       (and (= nodes (set (map :node checks))) (= (count nodes) (count checks))
                            (every? #(ordered? % idx) checks)))
            complete? (and seed trial (seq nodes) (h/invocation history seed)
                           (= (:node trial) (first (:nodes test)))
                           (= 1 (count (:shard-seed groups)))
                           (= 1 (count (:shard-trial groups)))
                           (geometry-ok? test plan (get-in seed [:value :geometry]))
                           (= (get-in wanted [:full :sha256]) (get-in seed [:value :sha256]))
                           (covered? before (:index seed)) (ordered? trial (apply max (map :index before)))
                           (covered? final (:index trial)) injected? (= sha restored-sha)
                           (if ec0?
                             (and (false? (:present? after-reads))
                                  (every? ec0-rejected? [(:full reads) (:range reads)]))
                             (and (boolean? (:present? after-reads))
                                  heal-status (<= 200 heal-status 299)
                                  (true? (:present? after-heal)) (= sha (:sha after-heal)))))
            errors (cond-> []
                     (some #(= :fail (:type %)) ops) (conj :probe-failed)
                     (some #(not= wanted (:value %)) (concat before final))
                     (conj :baseline-or-recovery-mismatch)
                     (and injected? (not= (:control wanted) (:control reads))) (conj :control-unreadable)
                     (and injected? ec0? (some #(#{200 206} (:status %)) [(:full reads) (:range reads)]))
                     (conj :missing-data-returned-success)
                     (and injected? (not ec0?) (not= wanted reads)) (conj :ec1-reconstruction-failed)
                     (and injected? (not ec0?) heal-status (not (<= 200 heal-status 299))) (conj :heal-rejected)
                     (and injected? (not ec0?) after-heal (not= sha (:sha after-heal))) (conj :shard-not-healed)
                     (and injected? restored-sha (not= sha restored-sha)) (conj :rollback-mismatch))]
        {:valid? (cond (seq errors) false complete? true :else :unknown)
         :geometry (get-in seed [:value :geometry]) :victim (:target plan)
         :degraded-reads reads :heal-status heal-status :after-heal after-heal
         :after-reads after-reads :restored-sha restored-sha
         :repaired-before-admin-call? (:present? after-reads) :errors errors}))))

(defn workload [parity {:keys [nodes topology pools faults rustfs-env] :as test}]
  (let [storage-class (str "EC:" parity)
        override (or (:RUSTFS_STORAGE_CLASS_STANDARD rustfs-env)
                     (get rustfs-env "RUSTFS_STORAGE_CLASS_STANDARD"))]
    (when-not (and (empty? faults) (= 1 pools)
                   (= (count nodes) (count (distinct nodes)) (get-in topo/topologies [topology :nodes]))
                   (case parity 0 (= :1x1 topology) 1 (#{:3x1 :3x2} topology) false)
                   (or (nil? override) (= override storage-class)))
      (throw (IllegalArgumentException. "Missing-shard probes require one pool, --faults none, and 1x1 EC:0 or 3x1/3x2 EC:1.")))
    (let [plan (fixture parity test (str (random-uuid)))
          data (s3/deterministic-payload-bytes 9764 (* 2 1024 1024))
          each-node (fn [f]
                      (gen/on-threads #(and (integer? %) (< % (count nodes)))
                                      (gen/each-thread (gen/once {:type :invoke :f f}))))]
      {:client (->ShardClient plan data (atom {:nodes #{}}) nil nil nil)
       :checker (shard-checker plan (expected data))
       :db-env {:RUSTFS_STORAGE_CLASS_STANDARD storage-class}
       :phased-generator-fn
       (fn [_ _ _]
         (gen/clients
          (gen/phases (gen/once {:type :invoke :f :shard-seed})
                      (each-node :shard-before)
                      (gen/on-threads #{0} (gen/once {:type :invoke :f :shard-trial}))
                      (each-node :shard-final))))})))
