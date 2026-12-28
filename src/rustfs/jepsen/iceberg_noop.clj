(ns rustfs.jepsen.iceberg-noop
  "Iceberg v2 no-op overwrite of an empty date partition (#9631, #9766, #9768).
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

(defn- fixture [bucket root]
  ;; Avro uses uncompressed records. Equal-width ASCII substitution leaves
  ;; the encoded string lengths, OCF blocks and manifest sizes untouched.
  (when-not (valid-root? bucket root)
    (throw (ex-info "Invalid warehouse fixture name" {})))
  (into {}
    (for [[name packed] (edn/read-string (slurp (io/resource "rustfs/jepsen/iceberg_fixture.edn")))]
      (with-open [stream (GZIPInputStream. (ByteArrayInputStream. (.decode (Base64/getDecoder) ^String packed)))]
        (let [raw (.readAllBytes stream)]
          [name (if (= data-key name) raw
                    (let [s (String. raw StandardCharsets/ISO_8859_1)]
                      (when-not (and (str/starts-with? s "Obj\u0001") (str/includes? s placeholder))
                        (throw (ex-info "Missing Avro warehouse" {:file name})))
                      (.getBytes (str/replace s placeholder root) StandardCharsets/ISO_8859_1)))])))))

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
  (let [doc (checked :load (admin/s3-tables-load-table! req))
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

(defn- seed! [{:keys [prefix] :as req} conn]
  (s3/ensure-bucket! conn prefix)
  (checked :enable (admin/admin-request! (assoc req :path (admin/table-bucket-path prefix) :method "PUT")))
  (checked :namespace (admin/s3-tables-create-namespace! req))
  (post! req :create (path prefix) create-table)
  (let [{:keys [root] :as base} (head! req)]
    (doseq [[name payload] (fixture prefix root)]
      (s3/put-object! conn prefix (key-for prefix root name) payload))
    {:bucket prefix :head (transact! req :append base)}))

(defn- hashes! [conn bucket root names]
  (into {} (for [name names] [name (:sha256 (s3/get-object! conn bucket (key-for bucket root name)))])))

(defrecord IcebergClient [bucket state http]
  client/Client
  (open! [this test _]
    (assoc this :http (admin/make-http-client (:request-timeout-ms test 10000))))
  (setup! [_ _])
  (invoke! [_ test {:keys [node f] :as op}]
    (let [req (assoc (select-keys test [:access-key :secret-key])
                     :endpoint (topo/endpoint-url node (:s3-port test 9000)) :http http
                     :timeout-ms (:request-timeout-ms test 10000) :prefix bucket :namespace "ns_a" :table "txn")
          conn (s3/make-client req)]
      (try
        (let [base (:head @state)
              result (case f
                       :noop-seed (reset! state (seed! req conn))
                       :noop-overwrite (transact! req :overwrite base)
                       :noop-expire (transact! req :expire base)
                       (:noop-recovered :noop-final)
                       {:head (head! req)
                        :hashes (hashes! conn bucket (:root base) (cond-> [data-key manifest-key (list-key 102)]
                                                     (= :noop-recovered f) (conj (list-key 101))))})]
          (assoc op :type :ok :value result))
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
    {:client (->IcebergClient bucket (atom {}) nil)
     :checker (noop-checker)
     :db-env {:RUSTFS_TABLE_CATALOG_BACKING "object"}
     :phased-generator-fn
     (fn [_ _ _]
       (gen/phases (one :noop-seed a) (action :kill) (one :noop-overwrite b) (action :start)
                   (gen/nemesis (gen/once {:type :info :f :wait-cluster-ready}))
                   (all :noop-recovered) (one :noop-expire c) (all :noop-final)))}))
