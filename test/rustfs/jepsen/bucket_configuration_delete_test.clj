(ns rustfs.jepsen.bucket-configuration-delete-test
  "Cross-node regression for concurrent configuration-only bucket deletes."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.nio.charset StandardCharsets]
           [java.util UUID]
           [java.util.concurrent Callable CyclicBarrier Executors TimeUnit]))

(defn- empty-config? [{:keys [status body]} root configured]
  (and (= 200 status)
       (string? body)
       (re-find (re-pattern (str "<" root "[\\s/>]")) body)
       (not (str/includes? body configured))))

(defn- valid-clear? [endpoints sha deletions observations]
  (boolean
   (and (= 2 (count deletions))
        (every? #(and (= 204 (:status %)) (= "" (:body %))) deletions)
        (= (set endpoints) (set (keys observations)))
        (every? (fn [{:keys [notification logging object-sha]}]
                  (and (empty-config? notification "NotificationConfiguration" "<EventBridgeConfiguration")
                       (empty-config? logging "BucketLoggingStatus" "<LoggingEnabled")
                       (= sha object-sha)))
                (vals observations)))))

(deftest concurrent-config-clear-checker-test
  (let [deleted [{:status 204 :body ""} {:status 204 :body ""}]
        observation {:notification {:status 200 :body "<NotificationConfiguration/>"}
                     :logging {:status 200 :body "<BucketLoggingStatus/>"}
                     :object-sha "expected"}
        reads {"node-a" observation "node-b" observation}]
    (is (valid-clear? ["node-a" "node-b"] "expected" deleted reads))
    (is (not (valid-clear? ["node-a" "node-b"] "expected" (pop deleted) reads)))
    (is (not (valid-clear? ["node-a" "node-b"] "expected" deleted (dissoc reads "node-b"))))
    (is (not (valid-clear? ["node-a" "node-b"] "expected" deleted
                           (assoc-in reads ["node-b" :logging :body]
                                     "<BucketLoggingStatus><LoggingEnabled/></BucketLoggingStatus>"))))
    (is (not (valid-clear? ["node-a" "node-b"] "expected" deleted
                           (assoc-in reads ["node-b" :object-sha] "changed"))))))

(defn- run-config-clear [endpoints opts]
  (let [bucket (str "jepsen-config-clear-" (UUID/randomUUID))
        [writer-endpoint] endpoints
        object "retained-object"
        payload "configuration isolation canary"
        writer (s3/make-client (assoc opts :endpoint writer-endpoint))
        http (admin/make-http-client (:timeout-ms opts))
        pool (Executors/newFixedThreadPool 2)
        start (CyclicBarrier. 2)
        created? (atom false)
        request! (fn [endpoint method configuration & [xml]]
                   (admin/admin-request!
                    (cond-> (assoc opts :http http :endpoint endpoint :method method
                                   :path (str "/" bucket "?" configuration))
                      xml (assoc :body xml :headers {"content-type" "application/xml"}))))]
    (try
      (s3/ensure-bucket! writer bucket :versioned? false)
      (reset! created? true)
      (s3/put-object! writer bucket object payload)
      (let [expected (s3/sha256-hex (.getBytes payload StandardCharsets/UTF_8))]
        (doseq [[configuration marker xml]
                [["notification" "<EventBridgeConfiguration"
                  "<NotificationConfiguration><EventBridgeConfiguration/></NotificationConfiguration>"]
                 ["logging" "<LoggingEnabled"
                  (str "<BucketLoggingStatus><LoggingEnabled><TargetBucket>" bucket
                       "</TargetBucket><TargetPrefix>logs/</TargetPrefix></LoggingEnabled></BucketLoggingStatus>")]]]
          (when-not (= 200 (:status (request! writer-endpoint "PUT" configuration xml)))
            (throw (ex-info "Configuration fixture PUT failed" {:configuration configuration})))
          (let [{:keys [status body]} (request! writer-endpoint "GET" configuration)]
            (when-not (and (= 200 status) (str/includes? body marker))
              (throw (ex-info "Configuration fixture was not populated" {:configuration configuration})))))
        (let [pending (mapv (fn [endpoint configuration]
                              (.submit pool ^Callable
                                       (fn []
                                         (.await start 10 TimeUnit/SECONDS)
                                         (request! endpoint "DELETE" configuration))))
                            (take 2 endpoints) ["notification" "logging"])
              deletions (mapv #(.get % 25 TimeUnit/SECONDS) pending)
              observations (into {}
                                 (for [endpoint endpoints]
                                   (with-open [reader (s3/make-client (assoc opts :endpoint endpoint))]
                                     [endpoint {:notification (request! endpoint "GET" "notification")
                                                :logging (request! endpoint "GET" "logging")
                                                :object-sha (:sha256 (s3/get-object! reader bucket object))}])))]
          (is (valid-clear? endpoints expected deletions observations)
              "Both concurrent clears must survive on every node with the bucket's original object")))
      (finally
        (.shutdownNow pool)
        (try
          (when @created?
            (s3/delete-object! writer bucket object)
            (s3/delete-bucket! writer bucket))
          (finally
            (s3/close-client! writer)
            (admin/close-http-client! http)))))))

(deftest concurrent-config-clear-multi-node-test
  (when-let [raw (some-> (System/getenv "JEPSEN_BUCKET_CONFIG_ENDPOINTS") str/trim not-empty)]
    (let [endpoints (mapv str/trim (str/split raw #"," -1))
          access-key (System/getenv "AWS_ACCESS_KEY_ID")
          secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")]
      (if (and (<= 2 (count endpoints)) (= (count endpoints) (count (distinct endpoints)))
               (not-any? str/blank? endpoints) (not (str/blank? access-key)) (not (str/blank? secret-key)))
        (run-config-clear endpoints {:access-key access-key :secret-key secret-key :timeout-ms 10000})
        (is false "Supply distinct candidate endpoints and test credentials")))))
