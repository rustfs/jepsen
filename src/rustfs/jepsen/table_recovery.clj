(ns rustfs.jepsen.table-recovery
  "Object-backed Iceberg catalog toggles, competing commits and rename recovery
  (rustfs/rustfs#9421 and #8993)."
  (:require [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.util.concurrent CyclicBarrier TimeUnit]))

(def ^:private table "tbl_chaos")
(def ^:private namespaces ["ns_a" "ns_b"])

(defn- endpoint [test n] (topo/endpoint-url n (:s3-port test 9000)))

(defn- opts [test http warehouse n]
  (assoc (select-keys test [:access-key :secret-key])
         :endpoint (endpoint test n) :prefix warehouse :table table
         :http http :timeout-ms (:request-timeout-ms test 5000)))

(defn- checked [resp status]
  (when-not (= status (:status resp))
    (throw (ex-info "Unexpected Iceberg REST status" {:status (:status resp) :expected status})))
  (admin/response-json resp))

(defn- marker [opts method]
  (admin/admin-request! (assoc opts :path (admin/table-bucket-path (:prefix opts)) :method method)))

(defn- namespace-path [opts] (str "/iceberg/v1/" (:prefix opts) "/namespaces"))
(defn- path [opts ns] (str (namespace-path opts) "/" ns "/tables/" table))

(defn- assert-state! [members enabled?]
  ;; First response on *every* peer. Retrying would hide #9421.
  (doseq [req members]
    (let [doc (checked (marker req "GET") 200)]
      (when-not (and (= enabled? (get doc "enabled")) (= (:prefix req) (get doc "table-bucket")))
        (throw (ex-info "Stale table enablement" {:endpoint (:endpoint req)})))
      (checked (admin/admin-request! (assoc req :path (namespace-path req)))
               (if enabled? 200 400)))))

(defn- head! [req ns]
  (let [doc (checked (admin/s3-tables-load-table! (assoc req :namespace ns)) 200)
        pointer (checked (admin/admin-request! (assoc req :path (str (path req ns) "/metadata-location"))) 200)
        m (get doc "metadata")
        id (get m "current-schema-id")
        schema (some #(when (= id (get % "schema-id")) %) (get m "schemas"))
        loc (get doc "metadata-location")]
    (when-not (and (seq loc) (= loc (get pointer "metadata-location"))
                   (seq (get pointer "version-token")) (number? (get pointer "generation"))
                   (seq (get m "table-uuid")) (number? id) (seq (get schema "fields")))
      (throw (ex-info "Incomplete Iceberg head" {:endpoint (:endpoint req)})))
    {:ns ns :uuid (get m "table-uuid") :token (get pointer "version-token")
     :location loc :generation (long (get pointer "generation")) :schema-id (long id)
     :fields (mapv #(get % "name") (get schema "fields"))}))

(defn- setup! [test members]
  (let [[a b c d] members
        warehouse (:prefix a)
        conn (s3/make-client a)]
    (try
      (s3/ensure-bucket! conn warehouse)
      (let [payload (:sha256 (s3/put-object! conn warehouse "ordinary.txt" "ordinary bucket object"))]
        (assert-state! members false)
        (doseq [[req method expected] [[a "PUT" true] [b "DELETE" false] [c "PUT" true]]]
          (checked (marker req method) 200)
          (assert-state! members expected))
        (doseq [ns namespaces]
          (checked (admin/s3-tables-create-namespace! (assoc d :namespace ns)) 200))
        (checked (admin/s3-tables-create-table! (assoc a :namespace "ns_a")) 200)
        (let [initial (head! d "ns_a")]
          (checked (marker b "DELETE") 409)
          (assert-state! members true)
          (doseq [req members]
            (when-not (= initial (head! req "ns_a"))
              (throw (ex-info "Initial table pointer diverged" {:endpoint (:endpoint req)}))))
          {:base initial :nodes (:nodes test) :ordinary-sha payload}))
      (finally (s3/close-client! conn)))))

(defn- commit-body [{:keys [uuid schema-id]} column]
  ;; The standard REST update path writes real Iceberg metadata server-side.
  ;; Both independent commits require the very same current schema. A field
  ;; addition changes that schema, so only one can win even if one arrives late.
  (format (str "{\"requirements\":[{\"type\":\"assert-table-uuid\",\"uuid\":\"%s\"},"
               "{\"type\":\"assert-current-schema-id\",\"current-schema-id\":%d}],"
               "\"updates\":[{\"action\":\"add-schema\",\"schema\":{\"type\":\"struct\",\"fields\":["
               "{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"long\"},"
               "{\"id\":2,\"name\":\"%s\",\"required\":false,\"type\":\"string\"}]}},"
               "{\"action\":\"set-current-schema\",\"schema-id\":-1}]}")
          uuid schema-id column))

(defn- commit! [req base barrier column]
  (when-not (= base (head! req "ns_a"))
    (throw (ex-info "Contender observed a different base" {})))
  (let [request (assoc req :method "POST" :path (path req "ns_a")
                       :headers {"content-type" "application/json"} :body (commit-body base column))]
    (.await ^CyclicBarrier barrier 15 TimeUnit/SECONDS)
    (let [start (System/nanoTime)
          response (admin/admin-request! request)
          finish (System/nanoTime)]
      {:status (:status response) :base-token (:token base) :column column
       :start start :end finish :location (get (admin/response-json response) "metadata-location")})))

(defn- locate! [req]
  (let [matches (filterv (fn [ns]
                           (let [doc (checked (admin/s3-tables-list-tables! (assoc req :namespace ns)) 200)
                                 rows (get doc "identifiers")]
                             (when-not (and (vector? rows) (<= (count rows) 1)
                                            (every? #(and (= table (get % "name"))
                                                          (= [ns] (get % "namespace"))) rows))
                               (throw (ex-info "Invalid table list" {:namespace ns})))
                             (seq rows)))
                         namespaces)]
    (when-not (= 1 (count matches))
      (throw (ex-info "Lost or duplicate table" {:namespaces matches})))
    (first matches)))

(defn- rename! [req]
  (let [src (locate! req)
        dest (first (remove #{src} namespaces))
        resp (admin/s3-tables-rename-table!
              (assoc req :src-ns src :src-table table :dst-ns dest :dst-table table))]
    (when-not (#{200 204} (:status resp))
      (throw (ex-info "Rename failed" {:status (:status resp)})))
    {:from src :to dest}))

(defn- verify! [req]
  (let [head (head! req (locate! req))
        conn (s3/make-client req)]
    (try
      {:head head :ordinary-sha (:sha256 (s3/get-object! conn (:prefix req) "ordinary.txt"))}
      (finally (s3/close-client! conn)))))

(defrecord TablesClient [warehouse state barrier http]
  client/Client
  (open! [this test _]
    (assoc this :http (admin/make-http-client (:request-timeout-ms test 5000))))
  (setup! [_ test]
    ;; Validate at execution time. Suite enumeration also constructs workloads
    ;; for configurations that will not run this fixture.
    (when-not (and (>= (count (set (:nodes test))) 4) (not (topo/dual-site? (:topology test)))
                   (contains? (:faults test) :kill) (>= (or (:concurrency test) 0) 2))
      (throw (ex-info "Use a single site with >=4 nodes, --faults kill and --concurrency >=2" {}))))
  (invoke! [_ test {:keys [f node column] :as op}]
    (let [request #(opts test http warehouse %)
          req (request node)]
      (try
        (let [value (case f
                      :table-setup (reset! state (setup! test (mapv request (:nodes test))))
                      :table-schema-commit (commit! req (:base @state) barrier column)
                      :table-committed (head! req "ns_a")
                      (:table-rename :table-recovered-rename) (rename! req)
                      :table-rename-final-verify (verify! req))]
          (assoc op :value value
                 :type (if (and (= :table-schema-commit f) (not= 200 (:status value))) :fail :ok)))
        (catch Exception e
          (assoc op :type (if (= f :table-rename) :info :fail)
                 :error [(.getMessage e) (select-keys (ex-data e) [:status :expected :endpoint])])))))
  (teardown! [_ _])
  (close! [_ _] (admin/close-http-client! http)))

(defn- competing? [attempts nodes token]
  (let [[x y] (map :value attempts)]
    (and (= 2 (count attempts)) (seq token)
         (= 2 (count (set (map :node attempts)))) (every? nodes (map :node attempts))
         (= #{"left_col" "right_col"} (set (map :column [x y])))
         (= token (:base-token x) (:base-token y))
         (every? number? [(:start x) (:start y) (:end x) (:end y)])
         (< (max (:start x) (:start y)) (min (:end x) (:end y))))))

(defn- complete-head? [{:keys [ns uuid token location generation schema-id fields]}]
  (and (some #{ns} namespaces) (seq uuid) (seq token) (seq location)
       (nat-int? generation) (nat-int? schema-id) (seq fields)))

(defn recovery-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [nodes (set (:nodes test))
            victim (last (:nodes test))
            ops (->> history
                     (filter #(and (not= :invoke (:type %))
                                   (or (not= :nemesis (:process %)) (map? (:value %))
                                       (= :all-nodes-ready (:value %)))))
                     vec)
            attempts (filterv #(= :table-schema-commit (:f %)) ops)
            winners (filterv #(and (= 200 (get-in % [:value :status])) (= :ok (:type %))) attempts)
            conflict (filterv #(and (= 409 (get-in % [:value :status])) (= :fail (:type %))) attempts)
            winner (:value (first winners))
            [setup _ _ census kill-op] ops
            {:keys [base ordinary-sha]} (:value setup)
            committed (:value census)
            [during after] (split-with #(= :table-rename (:f %)) (drop 5 ops))
            [start ready recovered & finals] after
            heads (map #(get-in % [:value :head]) finals)
            final (first heads)
            errors (cond-> []
                     (> (count winners) 1) (conj :s3-tables-double-commit)
                     (some #(and (#{:table-setup :table-committed :table-recovered-rename
                                     :table-rename-final-verify} (:f %))
                                 (not= :ok (:type %))) ops) (conj :failed-catalog-probe)
                     (and (seq heads) (every? some? heads) (not (apply = heads))) (conj :divergent-catalog)
                     (and winner committed
                          (not (and (seq (:location winner)) (= (:location winner) (:location committed))
                                    (= (:uuid base) (:uuid committed))
                                    (not= (:token base) (:token committed))
                                    (not= (:schema-id base) (:schema-id committed))
                                    (= ["id" (:column winner)] (:fields committed))
                                    (> (or (:generation committed) -1) (or (:generation base) -1)))))
                     (conj :lost-commit)
                     (and committed final (= :table-recovered-rename (:f recovered))
                          (not (and (= (select-keys committed [:uuid :fields :schema-id])
                                       (select-keys final [:uuid :fields :schema-id]))
                                    (= (:ns final) (get-in recovered [:value :to]))
                                    (every? #(= ordinary-sha (get-in % [:value :ordinary-sha])) finals))))
                     (conj :failed-recovery))
            complete? (and (>= (count nodes) 4) (seq ordinary-sha)
                           (every? complete-head? (concat [base committed] heads))
                           (= nodes (set (get-in setup [:value :nodes])))
                           (= [:table-setup :table-schema-commit :table-schema-commit :table-committed :kill]
                              (mapv :f (take 5 ops)))
                           (= 1 (count winners) (count conflict))
                           (competing? attempts nodes (:token base))
                           (= {victim :killed} (:value kill-op))
                           (some #(= :ok (:type %)) during)
                           (= [:start :wait-cluster-ready :table-recovered-rename] (mapv :f (take 3 after)))
                           (= {victim :started} (:value start)) (= :all-nodes-ready (:value ready))
                           (= (count nodes) (count finals)) (= nodes (set (map :node finals)))
                           (every? #(= :table-rename-final-verify (:f %)) finals)
                           (= (set namespaces) (set ((juxt :from :to) (:value recovered)))))]
        {:valid? (cond (seq errors) false complete? true :else :unknown)
         :errors errors :commits (count winners) :conflicts (count conflict)
         :verified-endpoints (count finals)}))))

(defn workload [{:keys [nodes] :as opts}]
  (let [[a b c] nodes
        victim (last nodes)
        one (fn [f] (gen/clients (gen/once {:f f :node a})))
        action (fn [f] (gen/nemesis (gen/once {:type :info :f f :value [victim]})))]
    {:client (->TablesClient (str "catalog-" (random-uuid)) (atom {}) (CyclicBarrier. 2) nil)
     :checker (recovery-checker)
     :db-env {:RUSTFS_TABLE_CATALOG_BACKING "object"}
     :phased-generator-fn
     (fn [_ _ _]
       (gen/phases
        (one :table-setup)
        (gen/clients [{:f :table-schema-commit :node a :column "left_col"}
                      {:f :table-schema-commit :node b :column "right_col"}])
        (gen/clients (gen/once {:f :table-committed :node c}))
        (action :kill)
        (gen/on-threads #{0}
          (gen/time-limit (:time-limit opts)
            (gen/delay (/ 1.0 (:rate opts)) (gen/repeat {:f :table-rename :node a}))))
        (action :start)
        (gen/nemesis (gen/once {:type :info :f :wait-cluster-ready}))
        (one :table-recovered-rename)
        (gen/clients (map (fn [n] {:f :table-rename-final-verify :node n}) nodes))))}))
