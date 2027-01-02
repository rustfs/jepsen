(ns rustfs.jepsen.iceberg-noop
  "Iceberg v2 competing appends and no-op overwrite of an empty date partition (#9631, #9766, #9768).
  One live file is inherited from the parent, even after snapshot expiration."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [com.fasterxml.jackson.databind ObjectMapper]
           [java.io ByteArrayInputStream]
           [java.nio.charset StandardCharsets]
           [java.util Base64]
           [java.util.concurrent CyclicBarrier TimeUnit]
           [java.util.zip GZIPInputStream]))

(def ^:private mapper (ObjectMapper.))
(def ^:private placeholder
  "s3://catalog-00000000-0000-0000-0000-000000000000/tables/11111111-1111-1111-1111-111111111111")
(def ^:private data-key "data/dt=2024-01-01/part-1.parquet")
(def ^:private manifest-key "metadata/append.avro")
(defn- list-key [id] (str "metadata/snap-" id ".avro"))
(defn- valid-root? [bucket root]
  (and (string? root) (= (count root) (count placeholder))
       (str/starts-with? root (str "s3://" bucket "/tables/"))
       (re-matches #"s3://catalog-[a-f0-9-]{36}/tables/[a-f0-9-]{36}" root)))

(defn- key-for [bucket root name] (str (subs root (+ 6 (count bucket))) "/" name))
(defn- path [bucket] (str "/iceberg/v1/" bucket "/namespaces/ns_a/tables"))

(defn- unpack [bucket root resource]
  ;; Avro uses uncompressed records. Equal-width ASCII substitution leaves
  ;; the encoded string lengths, OCF blocks and manifest sizes untouched.
  (when-not (valid-root? bucket root)
    (throw (ex-info "Invalid warehouse fixture name" {})))
  (into {}
    (for [[name packed] (edn/read-string (slurp (io/resource (str "rustfs/jepsen/" resource))))]
      (with-open [stream (GZIPInputStream. (ByteArrayInputStream. (.decode (Base64/getDecoder) ^String packed)))]
        (let [raw (.readAllBytes stream)]
          [name (if (str/ends-with? name ".parquet") raw
                    (let [s (String. raw StandardCharsets/ISO_8859_1)]
                      (when-not (and (str/starts-with? s "Obj\u0001") (str/includes? s placeholder))
                        (throw (ex-info "Missing Avro warehouse" {:file name})))
                      (.getBytes (str/replace s placeholder root) StandardCharsets/ISO_8859_1)))])))))

(defn- fixture [bucket root] (unpack bucket root "iceberg_fixture.edn"))

(defn- append-files [bucket root]
  (merge (dissoc (fixture bucket root) (list-key 102))
         (unpack bucket root "iceberg_append_fixture.edn")))

(defn- checked [stage resp]
  (if (= 200 (:status resp))
    (admin/response-json resp)
    (throw (ex-info "Unexpected table response"
                    {:stage stage :status (:status resp)
                     :error (get-in (admin/parse-json-body resp) ["error" "message"])}))))

(defn- post! [req stage url doc]
  (checked stage (admin/admin-request!
                  (assoc req :path url :method "POST" :headers {"content-type" "application/json"}
                         :body (.writeValueAsString mapper doc)))))

(def create-table
  {"name" "txn" "properties" {"format-version" "2"}
   "schema" {"type" "struct" "schema-id" 0
             "fields" [{"id" 1 "name" "id" "type" "long" "required" true}
                       {"id" 2 "name" "dt" "type" "date" "required" true}]}
   "partition-spec" {"spec-id" 0 "fields" [{"source-id" 2 "field-id" 1000
                                            "name" "dt" "transform" "identity"}]}})

(defn- commit [root uuid stage]
  (let [id (if (= :append stage) 101 102)
        parent (case stage :append nil :overwrite 101 :expire 102)
        snapshot (cond-> {"snapshot-id" id "sequence-number" (- id 100) "schema-id" 0
                          "timestamp-ms" (System/currentTimeMillis)
                          "manifest-list" (str root "/" (list-key id))
                          "summary" (merge {"operation" (name stage) "total-data-files" "1"
                                            "total-records" "1" "total-delete-files" "0"}
                                           (if (= :append stage)
                                             {"added-data-files" "1" "added-records" "1"}
                                             {"changed-partition-count" "0" "manifests-kept" "1"}))}
                   parent (assoc "parent-snapshot-id" parent))]
    {"requirements" [{"type" "assert-table-uuid" "uuid" uuid}
                     {"type" "assert-ref-snapshot-id" "ref" "main" "snapshot-id" parent}]
     "updates" (if (= :expire stage)
                 [{"action" "remove-snapshots" "snapshot-ids" [101]}]
                 [{"action" "add-snapshot" "snapshot" snapshot}
                  {"action" "set-snapshot-ref" "ref-name" "main" "type" "branch" "snapshot-id" id}])}))

(defn- head! [{:keys [prefix] :as req}]
  (let [doc (checked :load (admin/admin-request! (assoc req :path (str (path prefix) "/txn"))))
        meta (get doc "metadata")
        ptr (checked :pointer (admin/admin-request!
                               (assoc req :path (str (path prefix) "/txn/metadata-location"))))
        uri (get doc "metadata-location")]
    (when-not (and (valid-root? prefix (get meta "location"))
                   (= uri (get ptr "metadata-location")) (seq uri)
                   (seq (get meta "table-uuid")) (seq (get ptr "version-token"))
                   (= 2 (some-> (get meta "format-version") long)))
      (throw (ex-info "Incomplete Iceberg table head" {:stage :head :location (get meta "location")})))
    {:root (get meta "location") :uuid (get meta "table-uuid") :location uri :token (get ptr "version-token")
     :generation (long (get ptr "generation"))
     :current (some-> (get meta "current-snapshot-id") long)
     :main (some-> (get-in meta ["refs" "main" "snapshot-id"]) long)
     :branch (get-in meta ["refs" "main" "type"])
     :snapshots (mapv (fn [s]
                        {:id (long (get s "snapshot-id")) :parent (some-> (get s "parent-snapshot-id") long)
                         :seq (long (get s "sequence-number"))
                         :operation (get-in s ["summary" "operation"]) :list (get s "manifest-list")})
                      (sort-by #(get % "snapshot-id") (get meta "snapshots")))}))

(defn- transact! [{:keys [prefix] :as req} stage {:keys [uuid root]}]
  (when-not (and (seq uuid) (valid-root? prefix root))
    (throw (ex-info "Missing initial Iceberg head" {:stage :prerequisite})))
  (post! req stage (str (path prefix) "/txn") (commit root uuid stage))
  (head! req))

(defn- prepare! [{:keys [prefix] :as req} conn files]
  (s3/ensure-bucket! conn prefix)
  (checked :enable (admin/admin-request! (assoc req :path (admin/table-bucket-path prefix) :method "PUT")))
  (post! req :namespace (str "/iceberg/v1/" prefix "/namespaces") {"namespace" ["ns_a"]})
  (post! req :create (path prefix) create-table)
  (let [{:keys [root] :as base} (head! req)]
    (doseq [[name payload] (files prefix root)]
      (s3/put-object! conn prefix (key-for prefix root name) payload))
    base))

(defn- hashes! [conn bucket root names]
  (into {} (for [name names] [name (:sha256 (s3/get-object! conn bucket (key-for bucket root name)))])))

(defn- retry-list [id] (str "metadata/snap-" id "-retry.avro"))

(defn- append-body [{:keys [root uuid]} id parent]
  ;; A failed append can reuse its staged data and manifest. Its new list
  ;; retains the winner and assigns sequence 2 to the unpublished manifest.
  (let [seq-no (if parent 2 1)
        snapshot (cond-> {"snapshot-id" id "sequence-number" seq-no "schema-id" 0
                          "timestamp-ms" (System/currentTimeMillis)
                          "manifest-list" (str root "/" (if parent (retry-list id) (list-key id)))
                          "summary" {"operation" "append" "added-data-files" "1" "added-records" "1"
                                     "total-data-files" (str seq-no) "total-records" (str seq-no)
                                     "total-delete-files" "0"}}
                   parent (assoc "parent-snapshot-id" parent))]
    {"requirements" [{"type" "assert-table-uuid" "uuid" uuid}
                     {"type" "assert-ref-snapshot-id" "ref" "main" "snapshot-id" parent}]
     "updates" [{"action" "add-snapshot" "snapshot" snapshot}
                {"action" "set-snapshot-ref" "ref-name" "main" "type" "branch" "snapshot-id" id}]}))

(defn- commit-conflict? [{:keys [status error-type]}]
  (and (= 409 status) (= "CommitFailedException" error-type)))

(defn- race! [req state id]
  (let [{:keys [head barrier]} @state
        url (str (path (:prefix req)) "/txn")
        request (assoc req :path url :method "POST" :headers {"content-type" "application/json"}
                       :body (.writeValueAsString mapper (append-body head id nil)))]
    (when-not (= head (head! req))
      (throw (ex-info "Different starting table head" {:stage :base})))
    (.await ^CyclicBarrier barrier 15 TimeUnit/SECONDS)
    (let [start (System/nanoTime)
          response (admin/admin-request! request)
          end (System/nanoTime)
          doc (admin/parse-json-body response)
          outcome {:status (:status response) :start start :end end :base-token (:token head)
                   :location (get doc "metadata-location") :error-type (get-in doc ["error" "type"])}]
      (swap! state assoc-in [:attempts id] outcome)
      outcome)))

(def ^:private other-writer {101 201, 201 101})

(defn- rebase! [req {:keys [attempts head]}]
  (let [winner (head! req)
        parent (:current winner)
        id (other-writer parent)]
    (when-not (and id (= (:uuid head) (:uuid winner))
                   (= 200 (get-in attempts [parent :status]))
                   (= (:location winner) (get-in attempts [parent :location]))
                   (commit-conflict? (get attempts id)))
      (throw (ex-info "No unique winner for retry" {:stage :rebase})))
    (let [response (post! req :retry (str (path (:prefix req)) "/txn") (append-body winner id parent))]
      {:winner winner :retried id :location (get response "metadata-location") :head (head! req)})))

(defn- live-files [winner loser]
  [data-key manifest-key "data/dt=2024-01-02/part-2.parquet" "metadata/second.avro"
   (list-key winner) (retry-list loser)])

(defrecord IcebergClient [bucket state service http]
  client/Client
  (open! [this test _]
    (assoc this :http (admin/make-http-client (:request-timeout-ms test 10000))))
  (setup! [_ _])
  (invoke! [_ test {:keys [node f] :as op}]
    (let [req (assoc (select-keys test [:access-key :secret-key])
                     :endpoint (topo/endpoint-url node (:s3-port test 9000)) :http http
                     :timeout-ms (:request-timeout-ms test 10000) :prefix bucket :service service)
          conn (s3/make-client req)]
      (try
        (let [base (:head @state)
              result (case f
                       :noop-seed (reset! state {:bucket bucket :head (transact! req :append (prepare! req conn fixture))})
                       :append-seed (let [base {:bucket bucket :head (prepare! req conn append-files)}]
                                      (reset! state (assoc base :barrier (CyclicBarrier. 2)))
                                      base)
                       :append-race (race! req state (:candidate op))
                       :append-retry (rebase! req @state)
                       :append-final (let [head (head! req)
                                           loser (:current head)
                                           winner (other-writer loser)]
                                       {:head head :hashes (hashes! conn bucket (:root base) (live-files winner loser))})
                       :noop-overwrite (transact! req :overwrite base)
                       :noop-expire (transact! req :expire base)
                       (:noop-recovered :noop-final)
                       {:head (head! req)
                        :hashes (hashes! conn bucket (:root base) (cond-> [data-key manifest-key (list-key 102)]
                                                     (= :noop-recovered f) (conj (list-key 101))))})]
          (assoc op :type (if (and (= f :append-race) (not= 200 (:status result))) :fail :ok)
                 :value result))
        (catch Exception e
          (assoc op :type :fail :error [:iceberg-operation-failed f
                                       (select-keys (ex-data e) [:stage :status :error :location])
                                       (.getSimpleName (class e))]))
        (finally (s3/close-client! conn)))))
  (teardown! [_ _])
  (close! [_ _] (admin/close-http-client! http)))

(defn- valid-head? [bucket head ids]
  (let [id (last ids)]
    (and (valid-root? bucket (:root head)) (seq (:uuid head)) (seq (:token head)) (seq (:location head)) (pos-int? (:generation head))
         (= id (:main head) (:current head)) (= "branch" (:branch head))
         (= (:snapshots head)
            (mapv (fn [i] {:id i :parent (when (= 102 i) 101) :seq (- i 100)
                           :operation (if (= 101 i) "append" "overwrite")
                           :list (str (:root head) "/" (list-key i))}) ids)))))

(defn noop-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [nodes (set (:nodes test))
            victim (last (:nodes test))
            ops (filterv #(and (not= :invoke (:type %))
                               (or (not= :nemesis (:process %)) (map? (:value %))
                                   (= :all-nodes-ready (:value %)))) history)
            [seed kill-op overwrite restart ready] ops
            {:keys [head bucket]} (:value seed)
            middle (:value overwrite)
            expired (:value (first (filter #(= :noop-expire (:f %)) ops)))
            heads [head middle expired]
            complete? (and (>= (count nodes) 4)
                           (= (mapv :f ops)
                              (vec (concat [:noop-seed :kill :noop-overwrite :start :wait-cluster-ready]
                                           (repeat (count nodes) :noop-recovered) [:noop-expire]
                                           (repeat (count nodes) :noop-final))))
                           (= {victim :killed} (:value kill-op)) (= {victim :started} (:value restart))
                           (= :all-nodes-ready (:value ready))
                           (every? (fn [f] (= nodes (set (map :node (filter #(= f (:f %)) ops)))))
                                   [:noop-recovered :noop-final]))
            expected (when (valid-root? bucket (:root head))
                       (update-vals (fixture bucket (:root head)) s3/sha256-hex))
            errors (concat
                    (for [op ops :when (and (not= :nemesis (:process op)) (not= :ok (:type op)))]
                      {:type :operation-failed :node (:node op) :op (:f op) :error (:error op)})
                    (when (and complete? (every? some? heads))
                      (when-not (and (every? true? (map #(valid-head? bucket %1 %2) heads [[101] [101 102] [102]]))
                                     (apply = (map :uuid heads)) (apply = (map :root heads)) (apply < (map :generation heads))
                                     (apply distinct? (map :location heads)) (apply distinct? (map :token heads)))
                        [{:type :broken-snapshot-lineage}]))
                    (for [{:keys [node f value]} ops
                          :when (#{:noop-recovered :noop-final} f)
                          :let [recovered? (= :noop-recovered f)]
                          :when (or (not= (:head value) (if recovered? middle expired))
                                    (not= (:hashes value) (if recovered? expected (dissoc expected (list-key 101)))))]
                      {:type :lost-live-file-or-stale-head :node node :phase f}))]
        {:valid? (cond (seq errors) false (and complete? (every? some? heads) bucket) true :else :unknown)
         :errors (vec errors)}))))

(defn workload [{:keys [nodes faults topology]}]
  (when-not (and (>= (count (set nodes)) 4) (= #{:kill} faults) (not (topo/dual-site? topology)))
    (throw (ex-info "Requires at least four nodes on one site and --faults kill" {})))
  (let [[a b c] nodes
        bucket (str "catalog-" (random-uuid))
        one (fn [f n] (gen/clients (gen/once {:f f :node n})))
        all (fn [f] (gen/clients (map (fn [n] {:f f :node n}) nodes)))
        action (fn [f] (gen/nemesis (gen/once {:type :info :f f :value [(last nodes)]})))]
    {:client (->IcebergClient bucket (atom {}) "s3" nil)
     :checker (noop-checker)
     :db-env {:RUSTFS_TABLE_CATALOG_BACKING "object"}
     :phased-generator-fn
     (fn [_ _ _]
       (gen/phases (one :noop-seed a) (action :kill) (one :noop-overwrite b) (action :start)
                   (gen/nemesis (gen/once {:type :info :f :wait-cluster-ready}))
                   (all :noop-recovered) (one :noop-expire c) (all :noop-final)))}))

(defn- append-lineage? [bucket base {:keys [winner retried location head]} first-id first-location]
  (and (valid-root? bucket (:root base)) (seq (:uuid base))
       (every? #(and (nat-int? (:generation %)) (seq (:location %)) (seq (:token %))) [base winner head])
       (apply = (map :uuid [base winner head])) (apply = (map :root [base winner head]))
       (apply distinct? (map :token [base winner head])) (apply distinct? (map :location [base winner head]))
       (= (inc (:generation base)) (:generation winner) (dec (:generation head)))
       (empty? (:snapshots base)) (contains? #{nil -1} (:current base)) (nil? (:main base))
       (= first-location (:location winner)) (= location (:location head))
       (= first-id (:current winner) (:main winner))
       (= retried (:current head) (:main head)) (= #{101 201} (set [first-id retried]))
       (= "branch" (:branch winner) (:branch head))
       (let [initial {:id first-id :parent nil :seq 1 :operation "append"
                      :list (str (:root base) "/" (list-key first-id))}
             appended {:id retried :parent first-id :seq 2 :operation "append"
                       :list (str (:root base) "/" (retry-list retried))}]
         (and (= [initial] (:snapshots winner))
              (= [initial appended] (sort-by :seq (:snapshots head)))))))

(defn append-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [nodes (set (:nodes test))
            victim (last (:nodes test))
            ops (filterv #(and (not= :invoke (:type %))
                               (or (not= :nemesis (:process %)) (map? (:value %))
                                   (= :all-nodes-ready (:value %)))) history)
            [seed kill-op _ _ retry restart ready & finals] ops
            {:keys [head bucket]} (:value seed)
            attempts (filterv #(= :append-race (:f %)) ops)
            winners (filterv #(and (= :ok (:type %)) (= 200 (get-in % [:value :status]))) attempts)
            conflicts (filterv #(and (= :fail (:type %)) (commit-conflict? (:value %))) attempts)
            winner (first winners)
            first-id (:candidate winner)
            [x y] (map :value attempts)
            complete? (and (>= (count nodes) 4)
                           (= (mapv :f ops)
                              (into [:append-seed :kill :append-race :append-race :append-retry
                                     :start :wait-cluster-ready] (repeat (count nodes) :append-final)))
                           (every? #(and (= :nemesis (:process %)) (= :info (:type %))) [kill-op restart ready])
                           (= {victim :killed} (:value kill-op)) (= {victim :started} (:value restart))
                           (= :all-nodes-ready (:value ready))
                           (= (first (:nodes test)) (:node seed))
                           (= #{101 201} (set (map :candidate attempts)))
                           (= (set (take 2 (:nodes test))) (set (map :node attempts)))
                           (= (nth (:nodes test) 2) (:node retry))
                           (= nodes (set (map :node finals)))
                           (every? number? [(:start x) (:end x) (:start y) (:end y)])
                           (< (max (:start x) (:start y)) (min (:end x) (:end y))))
            expected (when (and complete? (valid-root? bucket (:root head)))
                       (-> (append-files bucket (:root head))
                           (select-keys (live-files first-id (get-in retry [:value :retried])))
                           (update-vals s3/sha256-hex)))
            errors (cond-> []
                     (some #(and (not= :nemesis (:process %)) (not= :append-race (:f %))
                                 (not= :ok (:type %))) ops) (conj :append-probe-failed)
                     (and (= 2 (count attempts)) (not= 1 (count winners) (count conflicts)))
                     (conj :expected-one-commit-and-one-conflict)
                     (and complete?
                          (not (and (= (:token head) (:base-token x) (:base-token y))
                                    (append-lineage? bucket head (:value retry) first-id
                                                     (get-in winner [:value :location])))))
                     (conj :broken-append-lineage)
                     (and complete? (some #(not= {:head (get-in retry [:value :head]) :hashes expected}
                                                (:value %)) finals))
                     (conj :stale-head-or-lost-append))]
        {:valid? (cond (seq errors) false complete? true :else :unknown)
         :errors errors :winner first-id :verified-endpoints (count finals)}))))

(defn append-workload [{:keys [nodes faults topology concurrency]}]
  (when-not (and (>= (count (set nodes)) 4) (= #{:kill} faults)
                 (>= (or concurrency 0) 2) (not (topo/dual-site? topology)))
    (throw (ex-info "Use a single site with >=4 nodes, --faults kill and --concurrency >=2" {})))
  (let [[a b c] nodes
        action (fn [f] (gen/nemesis (gen/once {:type :info :f f :value [(last nodes)]})))]
    {:client (->IcebergClient (str "catalog-" (random-uuid)) (atom {}) "s3tables" nil)
     :checker (append-checker)
     :db-env {:RUSTFS_TABLE_CATALOG_BACKING "object"}
     :phased-generator-fn
     (fn [_ _ _]
       (gen/phases
        (gen/clients (gen/once {:f :append-seed :node a}))
        (action :kill)
        (gen/clients [{:f :append-race :node a :candidate 101}
                      {:f :append-race :node b :candidate 201}])
        (gen/clients (gen/once {:f :append-retry :node c}))
        (action :start)
        (gen/nemesis (gen/once {:type :info :f :wait-cluster-ready}))
        (gen/clients (map (fn [n] {:f :append-final :node n}) nodes))))}))
