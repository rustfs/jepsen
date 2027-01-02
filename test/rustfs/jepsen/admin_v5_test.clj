(ns rustfs.jepsen.admin-v5-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.admin :as admin]))

(def opts {:endpoint "http://node:9000"})
(defn ok [doc] {:status 200 :body (json/write-str doc)})
(defn pool [i]
  {:poolIndex i :name (format "pools/%064x" (inc i))
   :stripeWidth 4 :standardParity 2 :rrsParity 1})
(defn page [idx] {:snapshotEtag "inventory" :pools [(pool idx)]})

(deftest v5-routes-use-the-management-origin
  (let [path "/rustfs/admin/v5/cluster?view=DETAIL"
        origin (:endpoint opts)]
    (is (= ["http://node:9001" path] (#'admin/request-target origin nil path nil)))
    (is (= ["https://admin:9090" path] (#'admin/request-target origin "https://admin:9090" path nil)))
    (is (= [origin "/rustfs/admin/v3/info"] (#'admin/request-target origin nil path {:historical? true})))))

(deftest decommission-requires-a-stable-pool-inventory
  (let [seen (atom [])
        second-page (atom (page 1))]
    (with-redefs [admin/admin-request!
                  (fn [{:keys [method path body]}]
                    (if (= "GET" method)
                      (ok (if (re-find #"pageToken=" path) @second-page (assoc (page 0) :nextPageToken "next")))
                      (do (swap! seen conj [path (json/read-str body)]) (ok {}))))]
      (admin/try-start-decommission! (assoc opts :pool-id 1))
      (is (re-matches #"/rustfs/admin/v5/decommissions\?requestId=[a-f0-9-]{36}" (ffirst @seen)))
      (is (= {"pools" [(:name (pool 1))] "etag" "inventory"} (second (first @seen))))
      (doseq [bad [(assoc (page 1) :snapshotEtag "changed") (page 0)
                   (assoc (page 1) :nextPageToken "next") (page 3)]]
        (reset! second-page bad)
        (is (thrown? clojure.lang.ExceptionInfo (admin/try-start-decommission! opts))))
      (is (= 1 (count @seen))))))

(deftest preflight-invalidates-an-earlier-approval
  (let [trace (atom [] :meta {::admin/entered {"maintenanceId" "owned"}})
        etag (atom "inventory")
        window (atom "owned")
        submit #(admin/pool-request! opts trace :pool-preflight (json/write-str {:volumesSpec "old new"}))]
    (with-redefs [admin/admin-request!
                  (fn [{:keys [path body]}]
                    (cond
                      (= path "/rustfs/admin/v5/poolMaintenance?view=DETAIL")
                      (ok {:name "poolMaintenance" :maintenanceId @window :topologyGeneration "0"
                           :active true :activePools [(pool 0)] :activePoolCount 1 :pendingCommit false})
                      (= path "/rustfs/admin/v5/pools?view=OPERATIONS") (ok (page 0))
                      (= path (:pool-preflight admin/paths))
                      (let [input (json/read-str body)]
                        (is (= "owned" (get input "maintenanceId")))
                        (is (= "inventory" (get input "etag")))
                        (is (= [["old"] ["new"]] (mapv #(get % "endpoints") (get-in input ["config" "pools"]))))
                        (ok {:valid true :issues [] :maintenanceActive true :candidateVolumes ["old" "new"]
                             :etag @etag :planId "approved"}))
                      :else (throw (AssertionError. path))))]
      (let [result (admin/response-json (submit))]
        (is (true? (get result "ready")))
        (is (nil? (get result "planId")))
        (is (some? (::admin/approved (meta trace)))))
      (reset! etag "drift")
      (is (false? (get (admin/response-json (submit)) "ready")))
      (is (nil? (::admin/approved (meta trace))))
      (reset! window "other")
      (is (thrown? clojure.lang.ExceptionInfo (submit))))))

(deftest site-registration-rejects-conflicting-bindings
  (let [issued (atom [])
        site {:endpoint "http://site:9000" :admin-endpoint "http://site:9001"
              :deployment-id (str (random-uuid)) :name "west"}]
    (with-redefs [admin/admin-request!
                  (fn [{:keys [method path]}]
                    (swap! issued conj [method path])
                    (ok {:deploymentId (:deployment-id site) :adminEndpoint "http://other:9001"
                         :dataEndpoint (:endpoint site) :revision 1}))]
      (is (thrown? clojure.lang.ExceptionInfo (admin/site-replication-add! (assoc opts :sites [site]))))
      (is (= ["GET" "GET"] (mapv first @issued)))
      (is (thrown? clojure.lang.ExceptionInfo
                   (admin/site-replication-add! (assoc opts :sites [site site]))))
      (is (= 4 (count @issued))))))
