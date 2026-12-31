(ns rustfs.jepsen.bucket-resync-scan-failure
  "Durable bucket resync status after a source listing failure (rustfs/rustfs#10283)."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.util UUID]))

(def ^:private object-key "resync/seed")
(def ^:private payload "resync after an interrupted source walk")
(def ^:private incomplete-error "Bucket resync scan incomplete")
(def ^:private terminal-statuses #{"Failed" "Completed" "Canceled"})

(defn- endpoint [test node]
  (topo/endpoint-url node (:s3-port test 9000)))

(defn- request-options [test node http]
  (assoc (select-keys test [:access-key :secret-key])
         :http http
         :endpoint (endpoint test node)
         :timeout-ms (:request-timeout-ms test 5000)))

(defn- node-client [test node]
  (s3/make-client (assoc (select-keys test [:access-key :secret-key])
                         :endpoint (endpoint test node)
                         :timeout-ms (:request-timeout-ms test 5000))))

(defn- seed! [test source target http]
  (let [bucket (:bucket test)
        replica (str bucket "-replica")]
    (with-open [src (node-client test source)
                dst (node-client test target)]
      (s3/ensure-bucket! src bucket :versioned? true)
      (s3/ensure-bucket! dst replica :versioned? true)
      (s3/put-object! src bucket object-key payload)
      (let [response (admin/set-remote-replication-target!
                      (assoc (request-options test source http)
                             :observation-route (admin/observation-route test)
                             :source-bucket bucket
                             :target-bucket replica
                             :target-endpoint (endpoint test target)
                             :target-access-key (:access-key test)
                             :target-secret-key (:secret-key test)))
            arn (admin/replication-target-arn response)]
        (when-not (and (string? arn) (str/starts-with? arn "arn:"))
          (throw (ex-info "Failed to register the replication target" {:status (:status response)})))
        (s3/put-bucket-replication! src bucket arn
                                    :role ""
                                    :prefix "resync/"
                                    :existing-object-replication? true)
        arn))))

(defn- start! [test node http arn reset-id]
  (let [response (admin/admin-request!
                  (assoc (request-options test node http)
                         :method "PUT"
                         :path (str "/" (:bucket test) "?replication-reset&reset-id=" reset-id)))
        started (first (get (admin/response-json response) "target"))]
    (when-not (= {"arn" arn "resetid" reset-id} started)
      (throw (ex-info "Unexpected response to bucket resync start"
                      {:status (:status response) :reset-id reset-id :target started})))))

(defn- await-status! [test node http arn reset-id]
  (let [deadline (+ (System/nanoTime) (* 1000000000 60))]
    (loop []
      (let [response (admin/admin-request!
                      (assoc (request-options test node http)
                             :path (str "/" (:bucket test) "?replication-reset-status")))
            target (some #(when (= arn (get % "arn")) %)
                         (get (admin/response-json response) "target"))]
        (if (and (= reset-id (get target "resetid"))
                 (terminal-statuses (get target "resyncStatus")))
          target
          (if (< (System/nanoTime) deadline)
            (do (Thread/sleep 200) (recur))
            (throw (ex-info "Bucket resync did not report a terminal status"
                            {:node node :status (:status response) :reset-id reset-id :target target}))))))))

(defn- source-directory-modes! [test nodes]
  (c/on-nodes test nodes
              (fn [test node]
                (into {}
                      (for [drive (range 1 (inc (db/node-drives test node)))
                            :let [dir (str (topo/data-dir drive) "/" (:bucket test))]]
                        [dir (str/trim (c/exec :stat :-c "%a" dir))])))))

(defn- with-unreadable-source! [test nodes run!]
  (let [modes (source-directory-modes! test nodes)]
    (try
      ;; Keep search permission so the bucket and its metadata remain reachable.
      ;; Revoke only enumeration of this bucket on every source drive.
      (c/on-nodes test nodes
                  (fn [_ node]
                    (doseq [dir (keys (modes node))]
                      (c/su (c/exec :chmod :a-r dir))
                      (c/sudo db/daemon-user
                        (c/exec :test :-x dir)
                        (c/exec :test "!" :-r dir)))))
      (run!)
      (finally
        (c/on-nodes test nodes
                    (fn [_ node]
                      (c/su
                       (doseq [[dir mode] (modes node)]
                         (c/exec :chmod mode dir)))))))))

(defn- restart! [test node]
  (c/on-nodes test [node]
              (fn [test node]
                (c/su
                 (db/stop-node! test node)
                 (db/start-node! test node))))
  (db/wait-ready! test node))

(defn- observe-replica [test target]
  (with-open [dst (node-client test target)]
    (try
      (s3/head-object! dst (str (:bucket test) "-replica") object-key)
      {:present? true :status 200}
      (catch Exception e
        (let [{:keys [class status]} (s3/classify-exception e)]
          (if (and (= :not-found class) (= 404 status))
            {:present? false :status 404}
            (throw e)))))))

(defrecord BucketResyncScanFailureClient [source-nodes target arn]
  client/Client
  (open! [this _test _node] this)
  (setup! [_ _test])
  (invoke! [_ test {:keys [f reset-id] :as op}]
    (let [[source peer] source-nodes
          http (admin/make-http-client (:request-timeout-ms test 5000))]
      (try
        (let [evidence
              (case f
                :seed-resync (reset! arn (seed! test source target http))
                (:observe-replica-before-failure :observe-replica-before-retry) (observe-replica test target)
                :resync-with-unreadable-source
                (with-unreadable-source! test source-nodes
                  #(do (start! test source http @arn reset-id)
                       (await-status! test source http @arn reset-id)))
                :read-failed-resync-on-peer (await-status! test peer http @arn reset-id)
                :read-failed-resync-after-restart
                (do (restart! test source)
                    (await-status! test source http @arn reset-id))
                :retry-resync
                (do (start! test source http @arn reset-id)
                    (let [status (await-status! test source http @arn reset-id)]
                      (with-open [dst (node-client test target)]
                        {:status status
                         :replica-sha (:sha256 (s3/get-object! dst (str (:bucket test) "-replica") object-key))}))))]
          (assoc op :type :ok :value evidence))
        (finally
          (admin/close-http-client! http)))))
  (teardown! [_ _test])
  (close! [_ _test]))

(defn- incomplete? [arn reset-id status]
  (and (= arn (get status "arn"))
       (= reset-id (get status "resetid"))
       (= "Failed" (get status "resyncStatus"))
       (= incomplete-error (get status "Error"))
       (some? (get status "endTime"))
       (zero? (get status "replicationCount" -1))
       (zero? (get status "failedReplicationCount" -1))))

(defn- resync-checker [operations]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [observed (filterv #(= :ok (:type %)) history)
            [seed before-failure failed on-peer after-restart before-retry retry] observed
            arn (:value seed)
            failed-id (:reset-id failed)
            {:keys [status replica-sha]} (:value retry)]
        {:valid? (and (= operations (mapv #(select-keys % [:f :reset-id]) observed))
                      (every? #(incomplete? arn failed-id (:value %)) [failed on-peer after-restart])
                      (= {:present? false :status 404} (:value before-failure) (:value before-retry))
                      (= arn (get status "arn"))
                      (= (:reset-id retry) (get status "resetid"))
                      (= "Completed" (get status "resyncStatus"))
                      (nil? (get status "Error"))
                      (== 1 (get status "replicationCount" -1))
                      (zero? (get status "failedReplicationCount" -1))
                      (= (s3/sha256-hex payload) replica-sha))
         :observed (mapv #(select-keys % [:f :reset-id :value]) observed)}))))

(defn workload [{:keys [topology pools faults] :as test}]
  (when-not (and (= :dual-3x2 topology) (= 1 pools) (empty? faults))
    (throw (ex-info "Use --topology dual-3x2 --pools 1 --faults none for this workload."
                    {:topology topology :pools pools :faults faults})))
  (let [failed-id (str (UUID/randomUUID))
        operations [{:f :seed-resync}
                    {:f :observe-replica-before-failure}
                    {:f :resync-with-unreadable-source :reset-id failed-id}
                    {:f :read-failed-resync-on-peer :reset-id failed-id}
                    {:f :read-failed-resync-after-restart :reset-id failed-id}
                    {:f :observe-replica-before-retry}
                    {:f :retry-resync :reset-id (str (UUID/randomUUID))}]]
    {:client (->BucketResyncScanFailureClient (topo/site-a-nodes test) (first (topo/site-b-nodes test)) (atom nil))
     :db-env {:RUSTFS_SCANNER_ENABLED "false"}
     :checker (resync-checker operations)
     :phased-generator-fn (fn [_test _nemesis _recovery]
                            (gen/clients
                             (apply gen/phases
                                    (map #(gen/once (assoc % :type :invoke)) operations))))}))
