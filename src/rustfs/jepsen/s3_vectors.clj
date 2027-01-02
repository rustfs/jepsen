(ns rustfs.jepsen.s3-vectors
  "Compare a pinned ListVectors scan with fresh reads across a peer outage."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.topology :as topo])
  (:import (java.util.concurrent CyclicBarrier TimeUnit)))

(defn- row [key x lane revision]
  {"key" key "data" {"float32" [x 1.0]} "metadata" {"lane" lane "revision" revision}})

(def initial [(row "anchor" 1.0 "skip" "base")
              (row "shared" 5.0 "skip" "old")
              (row "retired" 1.0 "hit" "old")])
(def upserts [(row "shared" 2.0 "hit" "new")
              (row "added" 3.0 "skip" "new")])
(def current (into [(first initial)] upserts))

(defn- request! [{:keys [bucket] :as req} operation params]
  (let [payload (cond-> (assoc params :vectorBucketName bucket)
               (not= "CreateVectorBucket" operation) (assoc :indexName "records"))
        {:keys [status body]} (admin/admin-request!
                               (assoc req :method "POST" :path (str "/" operation)
                                      :headers {"content-type" "application/json"}
                                      :body (json/write-str payload)))]
    (when-not (= 200 status)
      (throw (ex-info "S3 Vectors request failed" {:operation operation :status status})))
    (when-not (str/blank? body) (json/read-str body))))

(def projection {:returnData true :returnMetadata true})

(defn- page! [req token]
  (let [page (request! req "ListVectors" (cond-> (assoc projection :maxResults 1)
                                           token (assoc :nextToken token)))
        rows (get page "vectors")
        more (get page "nextToken")]
    (when-not (and (vector? rows) (<= (count rows) 1)
                   (or (nil? more) (and (string? more) (not (str/blank? more)))))
      (throw (ex-info "Malformed ListVectors page" {:operation "ListVectors"})))
    {:rows rows :token more}))

(defn- scan! [req first-page]
  ;; Bound the scan even if the service keeps issuing distinct tokens.
  (loop [{:keys [rows token]} first-page, seen #{}]
    (if-not token
      rows
      (do
        (when (or (seen token) (>= (count seen) 4))
          (throw (ex-info "ListVectors did not terminate" {:operation "ListVectors"})))
        (let [page (page! req token)]
          (recur (assoc page :rows (into rows (:rows page))) (conj seen token)))))))

(defn- seed! [req state]
  (request! req "CreateVectorBucket" {})
  (request! req "CreateIndex" {:dataType "float32" :dimension 2 :distanceMetric "euclidean"})
  (request! req "PutVectors" {:vectors initial})
  (let [{:keys [rows token] :as page} (page! req nil)]
    (when-not (and (= 1 (count rows)) token)
      (throw (ex-info "Expected a resumable first page" {:operation "ListVectors"})))
    ;; Keep the continuation out of the recorded Jepsen history.
    (reset! state {:page page :barrier (CyclicBarrier. 2)})
    rows))

(defn- mutate! [req state f]
  (.await ^CyclicBarrier (:barrier @state) 15 TimeUnit/SECONDS)
  (let [start (System/nanoTime)]
    (case f
      :vector-put (request! req "PutVectors" {:vectors upserts})
      :vector-delete (request! req "DeleteVectors" {:keys ["retired"]}))
    {:start start :end (System/nanoTime)}))

(defn- observe! [req]
  {:listed (scan! req (page! req nil))
   :fetched (get (request! req "GetVectors"
                           (assoc projection :keys ["anchor" "shared" "retired" "added"])) "vectors")
   :matches (get (request! req "QueryVectors"
                           {:queryVector {:float32 [1.0 1.0]} :topK 3
                            :filter {"lane" {"$eq" "hit"}} :returnDistance true :returnMetadata true})
                 "vectors")})

(defrecord VectorClient [bucket state http]
  client/Client
  (open! [this test _]
    (assoc this :http (admin/make-http-client (:request-timeout-ms test 10000))))
  (setup! [_ _])
  (invoke! [_ test {:keys [node f] :as op}]
    (let [req (assoc (select-keys test [:access-key :secret-key])
                     :endpoint (topo/endpoint-url node (:s3-port test 9000)) :http http
                     :timeout-ms (:request-timeout-ms test 10000) :bucket bucket :service "s3vectors")]
      (try
        (assoc op :type :ok :value
               (case f
                 :vector-seed (seed! req state)
                 (:vector-put :vector-delete) (mutate! req state f)
                 :vector-during (let [pinned (scan! req (:page @state))]
                                  (assoc (observe! req) :pinned pinned))
                 :vector-final (observe! req)))
        (catch java.io.IOException e
          (assoc op :type :info :error [:vector-io f (.getSimpleName (class e))]))
        (catch Exception e
          (assoc op :type :fail :error [:vector-request-failed f
                                       (select-keys (ex-data e) [:operation :status])
                                       (.getSimpleName (class e))])))))
  (teardown! [_ _])
  (close! [_ _] (admin/close-http-client! http)))

(defn- same-rows? [expected actual]
  ;; Get and List can return different orders. Do not lose duplicate keys.
  (and (vector? actual) (= (frequencies expected) (frequencies actual))))

(defn- current? [{:keys [listed fetched matches]}]
  (and (same-rows? current listed) (same-rows? current fetched)
       (= [{"key" "shared" "distance" 1.0 "metadata" {"lane" "hit" "revision" "new"}}] matches)))

(defn- overlap? [x y]
  (and (every? number? [(:start x) (:end x) (:start y) (:end y)])
       (< (max (:start x) (:start y)) (min (:end x) (:end y)))))

(defn vector-checker []
  (reify checker/Checker
    (check [_ {:keys [nodes]} history _]
      (let [[a b c] nodes
            victim (last nodes)
            ops (filterv #(if (= :nemesis (:process %))
                            (and (= :info (:type %))
                                 (or (map? (:value %)) (= :all-nodes-ready (:value %))))
                            (not= :invoke (:type %))) history)
            [seed kill-op x y during restart ready & finals] ops
            probes (filter #(and (= :ok (:type %)) (#{:vector-during :vector-final} (:f %))) ops)
            complete? (and (>= (count (set nodes)) 4)
                           (= [:vector-seed :kill :vector-during :start :wait-cluster-ready]
                              (mapv :f [seed kill-op during restart ready]))
                           (every? #(= :nemesis (:process %)) [kill-op restart ready])
                           (= {victim :killed} (:value kill-op))
                           (= {victim :started} (:value restart))
                           (= :all-nodes-ready (:value ready))
                           (= victim (:node seed)) (= c (:node during))
                           (= #{[:vector-put a] [:vector-delete b]} (set (map (juxt :f :node) [x y])))
                           (overlap? (:value x) (:value y))
                           (every? #(= :vector-final (:f %)) finals)
                           (= (frequencies nodes) (frequencies (map :node finals)))
                           (every? #(= :ok (:type %)) (concat [seed x y during] finals)))
            errors (cond-> []
                     (some #(= :fail (:type %)) ops) (conj :vector-request-failed)
                     (and (= :vector-seed (:f seed)) (= :ok (:type seed))
                          (= :vector-during (:f during)) (= :ok (:type during))
                          (not (and (= 1 (count (:value seed)))
                                    (same-rows? initial (:pinned (:value during)))
                                    (= (first (:value seed)) (first (:pinned (:value during)))))))
                     (conj :changed-pinned-snapshot)
                     (some #(not (current? (:value %))) probes) (conj :incorrect-current-view))]
        {:valid? (cond (seq errors) false complete? true :else :unknown)
         :errors errors
         :verified-endpoints (count (filter #(and (= :vector-final (:f %)) (current? (:value %))) probes))}))))

(defn workload [{:keys [nodes faults topology concurrency]}]
  (when-not (and (>= (count (set nodes)) 4) (= #{:kill} faults)
                 (>= (or concurrency 0) 2) (not (topo/dual-site? topology)))
    (throw (ex-info "Use a single site with >=4 nodes, --faults kill and --concurrency >=2" {})))
  (let [[a b c] nodes
        victim (last nodes)
        action (fn [f] (gen/nemesis (gen/once {:type :info :f f :value [victim]})))]
    {:client (->VectorClient (str "vectors-" (random-uuid)) (atom {}) nil)
     :checker (vector-checker)
     :db-env {:RUSTFS_S3VECTORS_ENABLE "true"}
     :phased-generator-fn
     (fn [_ _ _]
       (gen/phases
        (gen/clients (gen/once {:f :vector-seed :node victim}))
        (action :kill)
        (gen/clients [{:f :vector-put :node a} {:f :vector-delete :node b}])
        (gen/clients (gen/once {:f :vector-during :node c}))
        (action :start)
        (gen/nemesis (gen/once {:type :info :f :wait-cluster-ready}))
        (gen/clients (map (fn [n] {:f :vector-final :node n}) nodes))))}))
