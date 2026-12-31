(ns rustfs.jepsen.heal-admin-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.admin :as admin])
  (:import [com.sun.net.httpserver HttpHandler HttpServer]
           [java.net InetSocketAddress]))

(deftest background-heal-observations
  (is (= {:queue-length 2 :active-tasks 0 :operations nil
          :healed-items 9 :read-repair-count 3 :eexist-failures nil}
         (admin/parse-background-heal-status
          {"queueLength" "2" "activeTasks" "0" "healedItems" "9" "readRepairCount" "3"})))
  (is (nil? (admin/parse-background-heal-status {"partial" true "activeTasks" "0"})))
  (is (nil? (admin/parse-background-heal-status {"name" "backgroundHeal"}))))

(defn- listener [seen]
  (doto (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
    (.createContext "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (try
                          (swap! seen conj [(.getRequestMethod exchange)
                                            (str (.getRequestURI exchange))
                                            (some? (.getFirst (.getRequestHeaders exchange) "Authorization"))])
                          (.sendResponseHeaders exchange 200 -1)
                          (finally (.close exchange))))))
    (.start)))

(deftest signed-management-and-historical-reads
  (let [objects (atom [])
        management (atom [])
        s3 (listener objects)
        api (listener management)
        origin (fn [s] (str "http://127.0.0.1:" (.getPort (.getAddress s))))
        http (admin/make-http-client 5000)
        opts {:http http :endpoint (origin s3) :admin-endpoint (origin api)
              :access-key "test-user" :secret-key "test-signing-fixture"}
        read-all (fn [options]
                   (admin/get-object-data-cache-stats! options)
                   (admin/ilm-expiry-status! options)
                   (admin/query-account-permissions! (assoc options :checks [{:id "1" :action "s3:ListAllMyBuckets"}]))
                   (admin/tier-stats! options)
                   (admin/admin-request! (assoc options :path (:oidc-config admin/paths)))
                   (admin/admin-request! (assoc options :path (admin/migration-status-path "photos")))
                   (admin/get-replication-metrics! (assoc options :bucket "photos"))
                   (admin/replication-mrf! (assoc options :bucket "photos"))
                   (admin/background-heal-status! options)
                   (admin/mrf-status! options)
                   (admin/mrf-responsibilities! (assoc options :cursor "a+b"))
                   (admin/mrf-responsibility! (assoc options :node "peer" :id "record")))]
    (try
      (testing "current nodes never contact the object listener"
        (read-all opts)
        (is (empty? @objects))
        (is (thrown? clojure.lang.ExceptionInfo
                     (admin/replication-mrf! (assoc opts :bucket "photos" :aggregate? false))))
        (is (= [["GET" "/rustfs/admin/v5/objectDataCache?view=DETAIL" true]
                ["GET" "/rustfs/admin/v5/expiryStatus?view=DETAIL" true]
                ["POST" "/rustfs/admin/v5/account:checkPermissions" true]
                ["GET" "/rustfs/admin/v5/tierStats" true]
                ["GET" "/rustfs/admin/v5/identityProviders" true]
                ["GET" "/rustfs/admin/v5/buckets/photos/migrationStatus" true]
                ["GET" "/rustfs/admin/v5/replicationMetrics?bucket=photos&view=DETAIL" true]
                ["GET" "/rustfs/admin/v5/replicationFailures?bucket=photos&view=DETAIL" true]
                ["GET" "/rustfs/admin/v5/backgroundHeal" true]
                ["GET" "/rustfs/admin/v5/healResponsibilities?view=SUMMARY" true]
                ["GET" "/rustfs/admin/v5/healResponsibilities?view=DETAIL&cursor=a%2Bb" true]
                ["GET" "/rustfs/admin/v5/nodes/peer/healResponsibilities/record?view=DETAIL" true]]
               @management)))
      (testing "only explicitly historical nodes retain the old methods and cursors"
        (read-all (assoc opts :observation-route (admin/observation-route {:version "1.0.7"})))
        (is (= [["GET" "/rustfs/admin/v3/object-data-cache/stats" true]
                ["GET" "/rustfs/admin/v3/ilm/expiry/status" true]
                ["POST" "/rustfs/admin/v4/account/permissions" true]
                ["GET" "/rustfs/admin/v3/tier-stats" true]
                ["GET" "/rustfs/admin/v3/oidc/config" true]
                ["GET" "/rustfs/admin/v3/on-demand-migration/photos/status" true]
                ["GET" "/rustfs/admin/v3/replicationmetrics?bucket=photos" true]
                ["GET" "/rustfs/admin/v3/replication/mrf?bucket=photos&aggregate=true" true]
                ["POST" "/rustfs/admin/v3/background-heal/status" true]
                ["GET" "/rustfs/admin/v4/heal/mrf/cluster" true]
                ["GET" "/rustfs/admin/v4/heal/mrf/cluster/responsibilities?cursor=a%2Bb" true]
                ["GET" "/rustfs/admin/v4/heal/mrf/cluster/responsibilities/peer/record" true]]
               @objects))
        (is (= 12 (count @management))))
      (finally
        (.stop api 0)
        (.stop s3 0)
        (admin/close-http-client! http)))))

(deftest diagnostic-counts-keep-missing-measurements-unknown
  (is (= {"peak_entries" 19 "entries" 4 "max_entries" 64}
         (admin/cache-counts {"name" "objectDataCache" "peakEntries" "19" "entries" "4" "maxEntries" "64"})))
  (is (= {"entries" 4} (admin/cache-counts {"entries" 4})))
  (doseq [unknown [nil "-1" "01" 3 "18446744073709551616"]]
    (is (nil? (get (admin/cache-counts {"name" "objectDataCache" "entries" unknown}) "entries"))))
  (is (= {"delete_failed" 3} (admin/expiry-counters {"name" "expiryStatus" "lifecycleExpiry" {"delete_failed" 3}})))
  (is (= {"delete_failed" 1} (admin/expiry-counters {"lifecycle_expiry" {"delete_failed" 1}})))
  (is (nil? (admin/expiry-counters {"name" "expiryStatus" "pending" "0"}))))

(deftest signed-replication-target-registration
  (let [objects (atom [])
        management (atom [])
        s3 (listener objects)
        api (listener management)
        http (admin/make-http-client 5000)
        origin (fn [^HttpServer server] (str "http://127.0.0.1:" (.getPort (.getAddress server))))
        opts {:http http :endpoint (origin s3) :admin-endpoint (origin api)
              :source-bucket "photos" :target-bucket "archive" :target-endpoint (origin s3)
              :access-key "test-user" :secret-key "test-signing-fixture"
              :target-access-key "remote" :target-secret-key "remote-signing-fixture"}]
    (try
      (admin/set-remote-replication-target! opts)
      (is (empty? @objects))
      (is (= [["POST" "/rustfs/admin/v5/buckets/photos/replicationTargets" true]] @management))
      (admin/set-remote-replication-target! (assoc opts :observation-route {:historical? true}))
      (is (= [["PUT" "/rustfs/admin/v3/set-remote-target?bucket=photos" true]] @objects))
      (is (= "arn:target" (admin/replication-target-arn {:status 200 :body "{\"arn\":\"arn:target\"}"})))
      (is (= "arn:target" (admin/replication-target-arn {:status 200 :body "\"arn:target\""})))
      (is (= "arn:target" (admin/replication-target-arn {:status 200 :body "arn:target"})))
      (is (nil? (admin/replication-target-arn {:status 500 :body "{\"arn\":\"arn:target\"}"})))
      (is (nil? (admin/replication-target-arn {:status 200 :body "{\"name\":\"unexpected\"}"})))
      (finally
        (admin/close-http-client! http)
        (.stop s3 0)
        (.stop api 0)))))

(deftest tier-and-transition-job-identity
  (let [opts {:endpoint "http://node:9000" :bucket "source" :tier-name "COLD"
              :tier "COLD" :prefix "a/" :target-endpoint "http://target:9000" :target-bucket "cold"}
        job (str "transitionJobs/" (random-uuid))
        result (fn [name state]
                 {:status 200 :body (str "{\"name\":\"" name "\",\"bucket\":\"source\","
                                         "\"progress\":{\"state\":\"" state "\"}}")})
        calls (atom [])]
    (with-redefs [admin/admin-request!
                  (fn [{:keys [path method] :as request}]
                    (swap! calls conj request)
                    (cond
                      (str/starts-with? path "/rustfs/admin/v5/tiers?") {:status 200 :body "{\"name\":\"tiers/COLD\"}"}
                      (= "POST" method) (result job "RUNNING")
                      :else (result job "SUCCEEDED")))]
      (admin/add-s3-tier! opts)
      (admin/trigger-ilm-transition-run! opts)
      (is (= ["POST" "POST" "GET"] (mapv :method @calls)))
      (is (str/starts-with? (:path (first @calls)) "/rustfs/admin/v5/tiers?tierId=COLD&requestId="))
      (is (str/starts-with? (:path (second @calls)) "/rustfs/admin/v5/transitionJobs?requestId="))
      (is (= {"mode" "ASYNC" "bucket" "source" "prefix" "a/" "tier" "COLD"}
             (admin/parse-json-body (second @calls))))
      (is (= (str "/rustfs/admin/v5/" job) (:path (last @calls))))
      (admin/trigger-ilm-transition-run! (assoc opts :async? true))
      (is (= 4 (count @calls))))
    (doseq [terminal [(result job "FAILED") (result job "PARTIAL") (result job "UNKNOWN")
                      (result (str "transitionJobs/" (random-uuid)) "SUCCEEDED")]]
      (with-redefs [admin/admin-request! #(if (= "POST" (:method %)) (result job "RUNNING") terminal)]
        (is (thrown? clojure.lang.ExceptionInfo (admin/trigger-ilm-transition-run! opts)))))
    (with-redefs [admin/admin-request! identity]
      (let [historical (assoc opts :observation-route {:historical? true})]
        (is (= "/rustfs/admin/v3/tier" (:path (admin/add-s3-tier! historical))))
        (is (str/starts-with? (:path (admin/trigger-ilm-transition-run! historical))
                              "/rustfs/admin/v3/ilm/transition/run?"))))))

(deftest tier-registration-confirms-the-destination
  (let [opts {:endpoint "http://node:9000" :tier-name "COLD+1"
              :target-endpoint "http://target:9000" :target-bucket "cold"}
        conflict (fn [reason] {:status 409 :body (str "{\"error\":{\"details\":[{\"reason\":\"" reason "\"}]}}")})
        existing (fn [bucket] {:status 200 :body (str "{\"tiers\":[{\"name\":\"COLD+1\",\"provider\":\"s3\","
                                                    "\"endpoint\":\"http://target:9000\",\"bucket\":\"" bucket "\","
                                                    "\"prefix\":\"cold/\",\"region\":\"us-east-1\"}]}")})]
    (with-redefs [admin/admin-request! (fn [req]
                                        (is (str/includes? (:path req) "tierId=COLD%2B1&"))
                                        {:status 200 :body "{\"name\":\"tiers/COLD%2B1\"}"})]
      (is (admin/tier-registered? (admin/add-s3-tier! opts))))
    (doseq [[reason bucket ok?] [["TIER_ALREADY_EXISTS" "cold" true]
                                 ["TIER_ALREADY_EXISTS" "different" false]
                                 ["TIER_IN_USE" "cold" false]]]
      (with-redefs [admin/admin-request! (fn [req]
                                          (if (= "POST" (:method req))
                                            (conflict reason)
                                            (existing bucket)))]
        (is (= ok? (admin/tier-registered? (admin/add-s3-tier! opts))))))))

(deftest notification-cleanup-uses-only-the-created-revision
  (let [opts {:endpoint "http://node:9000" :webhook-url "http://control:9999/hook"}
        created {:status 200 :body (str "{\"name\":\"notificationTargets/webhook:jepsen\",\"enabled\":true,"
                                        "\"arn\":\"arn:rustfs:sqs:region:jepsen:webhook\",\"etag\":\"\\\"v1\\\"\"}")}
        calls (atom [])]
    (with-redefs [admin/admin-request! (fn [req] (swap! calls conj req) created)]
      (let [registration (admin/set-webhook-notification-target! opts)]
        (is (= "arn:rustfs:sqs:region:jepsen:webhook" (admin/webhook-arn opts registration)))
        (admin/remove-webhook-notification-target! (assoc opts :registration registration))
        (is (thrown? clojure.lang.ExceptionInfo
                     (admin/remove-webhook-notification-target! (assoc opts :target-name "other" :registration registration))))
        (is (thrown? clojure.lang.ExceptionInfo (admin/remove-webhook-notification-target! opts)))
        (is (= ["POST" "DELETE"] (mapv :method @calls)))
        (is (str/starts-with? (:path (first @calls)) "/rustfs/admin/v5/notificationTargets?targetId=webhook%3Ajepsen&"))
        (is (str/starts-with? (:path (last @calls)) "/rustfs/admin/v5/notificationTargets/webhook%3Ajepsen?etag=%22v1%22&"))))))

(deftest notification-rule-cleanup-stops-on-stale-revision
  (let [created {:status 200 :body "{\"name\":\"notificationTargets/webhook:jepsen\",\"etag\":\"v1\"}"}
        opts {:bucket "source" :registration created}
        doc {:status 200 :body (str "{\"rules\":{\"etag\":\"r1\"},\"subscriptions\":["
                                    "{\"ruleId\":\"jepsen-notify\",\"readOnly\":false,\"rule\":{\"target\":\"arn:owned\"}}]}")}
        calls (atom [])]
    (with-redefs [admin/admin-request! (constantly doc)]
      (is (= "r1" (admin/webhook-rule-revision opts "arn:owned")))
      (is (thrown? clojure.lang.ExceptionInfo (admin/webhook-rule-revision opts "arn:other"))))
    (with-redefs [admin/admin-request! (fn [req] (swap! calls conj req) {:status 412})]
      (is (thrown? clojure.lang.ExceptionInfo
                   (admin/remove-webhook-notification-target! (assoc opts :rule-revision "r1"))))
      (is (= ["POST"] (mapv :method @calls)))
      (is (= {"etag" "r1" "ruleId" "jepsen-notify"} (admin/parse-json-body (first @calls)))))))

(deftest migration-pulls-preserve-evidence
  (let [doc {"name" "buckets/photos/migrationStatus" "configured" true "enabled" true "moduleEnabled" true
             "counters" {"pulledObjectsTotal" {"inline" "3" "background" "1" "backfill" "7"}}}
        old {"configured" true "enabled" true "module_enabled" true
             "counters" {"pulled_objects_total" {"inline" 3 "background" 1}}}]
    (is (= 4 (admin/migration-pull-count doc "photos")))
    (is (= 4 (admin/migration-pull-count old "photos")))
    (is (nil? (admin/migration-pull-count doc "foreign")))
    (is (nil? (admin/migration-pull-count (dissoc doc "counters") "photos")))
    (is (nil? (admin/migration-pull-count (assoc doc "moduleEnabled" false) "photos")))
    (is (nil? (admin/migration-pull-count (assoc-in doc ["counters" "pulledObjectsTotal" "inline"] "-1") "photos")))))
