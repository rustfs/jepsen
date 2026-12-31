(ns rustfs.jepsen.heal-admin-test
  (:require [clojure.test :refer [deftest is testing]]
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
                   (admin/background-heal-status! options)
                   (admin/mrf-status! options)
                   (admin/mrf-responsibilities! (assoc options :cursor "a+b"))
                   (admin/mrf-responsibility! (assoc options :node "peer" :id "record")))]
    (try
      (testing "current nodes never contact the object listener"
        (read-all opts)
        (is (empty? @objects))
        (is (= [["GET" "/rustfs/admin/v5/backgroundHeal" true]
                ["GET" "/rustfs/admin/v5/healResponsibilities?view=SUMMARY" true]
                ["GET" "/rustfs/admin/v5/healResponsibilities?view=DETAIL&cursor=a%2Bb" true]
                ["GET" "/rustfs/admin/v5/nodes/peer/healResponsibilities/record?view=DETAIL" true]]
               @management)))
      (testing "only explicitly historical nodes retain the old methods and cursors"
        (read-all (assoc opts :observation-route (admin/observation-route {:version "1.0.7"})))
        (is (= [["POST" "/rustfs/admin/v3/background-heal/status" true]
                ["GET" "/rustfs/admin/v4/heal/mrf/cluster" true]
                ["GET" "/rustfs/admin/v4/heal/mrf/cluster/responsibilities?cursor=a%2Bb" true]
                ["GET" "/rustfs/admin/v4/heal/mrf/cluster/responsibilities/peer/record" true]]
               @objects))
        (is (= 4 (count @management))))
      (finally
        (.stop api 0)
        (.stop s3 0)
        (admin/close-http-client! http)))))
