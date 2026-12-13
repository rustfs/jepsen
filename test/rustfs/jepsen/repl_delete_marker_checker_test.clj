(ns rustfs.jepsen.repl-delete-marker-checker-test
  "Positive (PASS), adversarial negative (FAIL), and anti-vacuous (:unknown)
  unit tests for `:repl-delete-marker-chaos` targeting `rustfs/backlog#3478`
  and `rustfs/backlog#3485`."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.repl-delete-marker :as rdm]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(def ^:private clean-history-ops
  [{:process 0 :type :invoke :f :rdm-put :value {:key "rdm/k-0" :body "v1" :generation 1}}
   {:process 0 :type :ok     :f :rdm-put :value {:key "rdm/k-0" :version-id "vid-1" :sha256 "sha-1" :generation 1}}
   {:process 1 :type :invoke :f :rdm-put :value {:key "rdm/k-1" :body "live-1" :generation 2}}
   {:process 1 :type :ok     :f :rdm-put :value {:key "rdm/k-1" :version-id "vid-2" :sha256 "sha-live" :generation 2}}
   {:process 0 :type :invoke :f :rdm-delete-marker :value {:key "rdm/k-0"}}
   {:process 0 :type :ok     :f :rdm-delete-marker :value {:key "rdm/k-0" :version-id "dm-1" :delete-marker? true}}
   ;; Post-DeleteMarker unversioned read-proxy GET MUST return 404 (:found? false)
   {:process 2 :type :invoke :f :rdm-proxy-get :value {:key "rdm/k-0"}}
   {:process 2 :type :ok     :f :rdm-proxy-get :value {:key "rdm/k-0" :found? false :status 404 :endpoint "http://n1:9000"}}
   ;; Live key reads return 200 with exact SHA-256
   {:process 2 :type :invoke :f :rdm-proxy-get :value {:key "rdm/k-1"}}
   {:process 2 :type :ok     :f :rdm-proxy-get :value {:key "rdm/k-1" :found? true :status 200 :version-id "vid-2" :sha256 "sha-live" :endpoint "http://n2:9000"}}
   ;; Final verification across 2 source endpoints
   {:process 0 :type :ok :f :rdm-final-verify
    :value {:endpoint "http://n1:9000"
            :replication-configured? true
            :in-flight 0
            :top-locks-checked? true
            :leaked-locks []
            :source-current {"rdm/k-0" {:found? false :status 404}
                             "rdm/k-1" {:found? true :status 200 :sha256 "sha-live" :version-id "vid-2"}}
            :target-current {"rdm/k-0" {:found? false :delete-marker? true}
                             "rdm/k-1" {:found? true :delete-marker? false :sha256 "sha-live"}}}}
   {:process 1 :type :ok :f :rdm-final-verify
    :value {:endpoint "http://n2:9000"
            :replication-configured? true
            :in-flight 0
            :top-locks-checked? true
            :leaked-locks []
            :source-current {"rdm/k-0" {:found? false :status 404}
                             "rdm/k-1" {:found? true :status 200 :sha256 "sha-live" :version-id "vid-2"}}
            :target-current {"rdm/k-0" {:found? false :delete-marker? true}
                             "rdm/k-1" {:found? true :delete-marker? false :sha256 "sha-live"}}}}])

(deftest repl-delete-marker-pass-test
  (let [chk (rdm/repl-delete-marker-checker)
        res (checker/check chk nil (mk-history clean-history-ops) {})]
    (is (true? (:valid? res)))
    (is (= 2 (:ok-puts res)))
    (is (= 1 (:ok-delete-markers res)))
    (is (= 1 (:post-delete-marker-read-probes res)))
    (is (= 0 (:read-503-count res)))
    (is (empty? (:errors res)))))

(deftest repl-delete-marker-adversarial-failures-test
  (let [chk (rdm/repl-delete-marker-checker)]

    (testing "FAIL (#3478): read-proxy GET bypasses source DeleteMarker and serves stale target version"
      (let [resurrected (assoc clean-history-ops 7
                               {:process 2 :type :ok :f :rdm-proxy-get
                                :value {:key "rdm/k-0" :found? true :status 200
                                        :version-id "vid-1" :sha256 "sha-1"
                                        :endpoint "http://n1:9000"}})
            res (checker/check chk nil (mk-history resurrected) {})]
        (is (false? (:valid? res)))
        (is (= :stale-version-resurrected-past-delete-marker (-> res :errors first :type)))))

    (testing "FAIL (#3478): even with concurrent newer PUT, serving pre-DeleteMarker version fails"
      (let [concurrent-put [{:process 3 :type :invoke :f :rdm-put :value {:key "rdm/k-0" :body "v2" :generation 3}}
                            {:process 2 :type :invoke :f :rdm-proxy-get :value {:key "rdm/k-0"}}
                            {:process 2 :type :ok :f :rdm-proxy-get
                             :value {:key "rdm/k-0" :found? true :status 200
                                     :version-id "vid-1" :sha256 "sha-1"
                                     :endpoint "http://n1:9000"}}
                            {:process 3 :type :ok :f :rdm-put
                             :value {:key "rdm/k-0" :version-id "vid-3" :sha256 "sha-3" :generation 3}}]
            hist (mk-history (concat (take 6 clean-history-ops) concurrent-put (drop 10 clean-history-ops)))
            res (checker/check chk nil hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :stale-version-resurrected-past-delete-marker (:type %)) (:errors res)))))

    (testing "FAIL (#3478): final source read serves key past DeleteMarker"
      (let [final-bypass (assoc-in clean-history-ops [10 :value :source-current "rdm/k-0"]
                                   {:found? true :status 200 :version-id "vid-1" :sha256 "sha-1"})
            res (checker/check chk nil (mk-history final-bypass) {})]
        (is (false? (:valid? res)))
        (is (some #(= :final-delete-marker-bypassed (:type %)) (:errors res)))))

    (testing "FAIL (#3485): sustained read HTTP 503 lock wedge during replication status write-back"
      (let [wedge-503s [{:process 2 :type :invoke :f :rdm-proxy-get :value {:key "rdm/k-1"}}
                        {:process 2 :type :fail :f :rdm-proxy-get
                         :value {:key "rdm/k-1" :status 503 :code "ServiceUnavailable" :http-503? true}
                         :error [:indeterminate 503 "ServiceUnavailable" "lock timeout"]}
                        {:process 2 :type :invoke :f :rdm-proxy-get :value {:key "rdm/k-1"}}
                        {:process 2 :type :fail :f :rdm-proxy-get
                         :value {:key "rdm/k-1" :status 503 :code "ServiceUnavailable" :http-503? true}
                         :error [:indeterminate 503 "ServiceUnavailable" "lock timeout"]}
                        {:process 2 :type :invoke :f :rdm-proxy-get :value {:key "rdm/k-1"}}
                        {:process 2 :type :fail :f :rdm-proxy-get
                         :value {:key "rdm/k-1" :status 503 :code "ServiceUnavailable" :http-503? true}
                         :error [:indeterminate 503 "ServiceUnavailable" "lock timeout"]}]
            res (checker/check chk nil (mk-history (concat (take 10 clean-history-ops) wedge-503s (drop 10 clean-history-ops))) {})]
        (is (false? (:valid? res)))
        (is (some #(= :sustained-read-503-lock-wedge (:type %)) (:errors res)))))

    (testing "FAIL (#3485): leaked replication lock or wedged in-flight replication MRF"
      (let [leaked (assoc-in clean-history-ops [10 :value :leaked-locks] [{"resource" "jepsen/rdm/k-1" "type" "WRITE"}])
            wedged (assoc-in clean-history-ops [10 :value :in-flight] 4)]
        (is (= :orphan-replication-lock (-> (checker/check chk nil (mk-history leaked) {}) :errors first :type)))
        (is (= :replication-in-flight-wedged (-> (checker/check chk nil (mk-history wedged) {}) :errors first :type)))))

    (testing "FAIL: final target missing live key, target SHA mismatch, or source-vs-target divergence"
      (let [missing-on-target (assoc-in clean-history-ops [10 :value :target-current "rdm/k-1"]
                                        {:found? false :delete-marker? false})
            corrupt-on-target (assoc-in clean-history-ops [10 :value :target-current "rdm/k-1" :sha256]
                                        "corrupt-target-sha")
            no-target-map (update-in clean-history-ops [10 :value] dissoc :target-current)
            res-missing (checker/check chk nil (mk-history missing-on-target) {})
            res-corrupt (checker/check chk nil (mk-history corrupt-on-target) {})
            res-nomap (checker/check chk nil (mk-history no-target-map) {})]
        (is (false? (:valid? res-missing)))
        (is (some #(= :target-live-key-missing (:type %)) (:errors res-missing)))
        (is (some #(= :source-target-convergence-mismatch (:type %)) (:errors res-missing)))
        (is (false? (:valid? res-corrupt)))
        (is (some #(= :target-payload-corrupted (:type %)) (:errors res-corrupt)))
        (is (some #(= :source-target-convergence-mismatch (:type %)) (:errors res-corrupt)))
        (is (false? (:valid? res-nomap)))
        (is (some #(= :missing-target-verification (:type %)) (:errors res-nomap)))))

    (testing "FAIL: mid-run :rdm-target-get detects corrupted or phantom target payload"
      (let [corrupt-tgt-get (conj clean-history-ops
                                  {:process 3 :type :invoke :f :rdm-target-get :value {:key "rdm/k-1"}}
                                  {:process 3 :type :ok :f :rdm-target-get
                                   :value {:key "rdm/k-1" :found? true :sha256 "corrupt-mid-sha"
                                           :endpoint "http://n4:9000"}})
            phantom-tgt-get (conj clean-history-ops
                                  {:process 3 :type :invoke :f :rdm-target-get :value {:key "rdm/ghost"}}
                                  {:process 3 :type :ok :f :rdm-target-get
                                   :value {:key "rdm/ghost" :found? true :sha256 "ghost-sha"
                                           :endpoint "http://n4:9000"}})
            res-c (checker/check chk nil (mk-history corrupt-tgt-get) {})
            res-p (checker/check chk nil (mk-history phantom-tgt-get) {})]
        (is (false? (:valid? res-c)))
        (is (some #(= :target-payload-corrupted (:type %)) (:errors res-c)))
        (is (false? (:valid? res-p)))
        (is (some #(= :target-phantom-object (:type %)) (:errors res-p)))))

    (testing "setup! fails closed when set-remote-replication-target! fails or returns non-2xx"
      (let [c (rdm/->ReplDeleteMarkerClient nil nil nil nil "rdm-bkt" (atom {}))
            test-map {:nodes ["n1" "n2"] :s3-port 9000 :access-key "k" :secret-key "s"}]
        (with-redefs [s3/make-client (constantly :mock-s3)
                      s3/close-client! (constantly nil)
                      s3/ensure-bucket! (constantly :ok)
                      admin/make-http-client (constantly :mock-http)
                      admin/close-http-client! (constantly nil)
                      admin/set-remote-replication-target! (fn [_] {:status 500 :body "boom"})]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo
                                #"Failed to configure remote replication target"
                                (client/setup! c test-map))))
        (with-redefs [s3/make-client (constantly :mock-s3)
                      s3/close-client! (constantly nil)
                      s3/ensure-bucket! (constantly :ok)
                      admin/make-http-client (constantly :mock-http)
                      admin/close-http-client! (constantly nil)
                      admin/set-remote-replication-target! (fn [_] (throw (RuntimeException. "conn refused")))]
          (is (thrown-with-msg? RuntimeException #"conn refused"
                                (client/setup! c test-map))))))

    (testing "Anti-vacuous :unknown when post-DeleteMarker proxy read or replication config is missing"
      (let [no-post-dm (vec (concat (take 6 clean-history-ops) (drop 8 clean-history-ops)))
            unconf (assoc-in clean-history-ops [10 :value] {:unconfigured? true})]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-post-dm) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history unconf) {}))))))))

(deftest repl-delete-marker-workload-construction-test
  (let [t1 (core/rustfs-test {:topology :4x4 :nodes topo/default-jepsen-nodes :host-template "n%d"
                              :pools 1 :workload :repl-delete-marker-chaos :rate 10 :time-limit 15
                              :faults #{:partition :slow-lock-peer}
                              :bucket "rdm-bkt" :s3-port 9000 :access-key "k" :secret-key "s"})
        t2 (core/rustfs-test {:topology :dual-3x2 :nodes topo/default-jepsen-nodes :host-template "n%d"
                              :pools 1 :workload :repl-delete-marker-chaos :rate 10 :time-limit 15
                              :faults #{:site-wan-partition}
                              :bucket "rdm-dual" :s3-port 9000 :access-key "k" :secret-key "s"})]
    (is (= "rustfs-4x4-repl-delete-marker-chaos" (:name t1)))
    (is (= "rustfs-dual-3x2-repl-delete-marker-chaos" (:name t2)))
    (is (= 6 (count (:nodes t2))))))

(deftest expired-retention-checker-requires-expiry-one-rejection-and-recovery
  (let [audit (rdm/expired-retention-checker)
        observe (fn [phase status rejections]
                  {:type :ok :f :rdm-observe-expired-retention
                   :value {:phase phase :status status :rejections rejections}})
        before (assoc-in (observe :before "FAILED" 1) [:value :expiry]
                         {:retain-until-ms 2000 :source-observed-ms 2000 :target-observed-ms 2100})
        after (observe :after "FAILED" 1)
        recovery {:type :ok :f :rdm-verify-retention-recovery
                  :value {:status "COMPLETED"
                          :replica-sha (s3/sha256-hex "ordinary replication after retention rejection")}}
        check (fn [& observations]
                (:valid? (checker/check audit {} (mk-history observations) {})))]
    (is (true? (check before after recovery)))
    (is (false? (check before (observe :after "FAILED" 2) recovery)))
    (is (false? (check before (observe :after "COMPLETED" 1) recovery)))
    (is (false? (check (assoc-in before [:value :rejections] 0) after recovery)))
    (is (false? (check (assoc-in before [:value :expiry :target-observed-ms] 1999) after recovery)))
    (is (false? (check before after (assoc-in recovery [:value :replica-sha] "wrong bytes"))))
    (is (= :unknown (check before after)))
    (is (= :unknown (check before)))))

(deftest expired-retention-workload-is-opt-in
  (is (contains? core/cli-workloads :expired-retention-chaos))
  (is (not (some #{:expired-retention-chaos} (core/suite-workloads :all))))
  (is (= "1" (get-in (rdm/expired-retention-chaos-workload {:bucket "retention-fixture"})
                     [:db-env :RUSTFS_SCANNER_CYCLE]))))

(deftest retention-rejection-matches-the-exact-source-version
  (let [event (fn [bucket object version-id]
                (format "{\"event\":\"replication_object_failed\",\"bucket\":\"%s\",\"object\":\"%s\",\"version_id\":\"%s\",\"error\":\"Retain Until Date must be in the future\"}"
                        bucket object version-id))
        count-rejections #'rdm/count-retention-rejections]
    (is (= 1 (count-rejections [(event "test-bucket" "rdm/expired-retention" "v1")
                               (event "test-bucket-extra" "rdm/expired-retention" "v1")
                               (event "test-bucket" "rdm/expired-retention-other" "v1")
                               (event "test-bucket" "rdm/expired-retention" "v10")
                               "a partial json line {"]
                              "test-bucket" "v1")))
    (is (zero? (count-rejections [] "test-bucket" "v1")))))

(deftest retention-observation-waits-for-delayed-log-publication
  (let [counts (atom [0 0 2])
        await-observation #'rdm/await-observation]
    (is (= 2 (await-observation (+ (System/nanoTime) 5000000000)
                                 pos? #(let [value (first @counts)]
                                         (swap! counts subvec 1)
                                         value))))
    (is (empty? @counts))
    (is (zero? (await-observation (System/nanoTime) pos? (constantly 0))))))

(deftest retention-expiry-uses-both-endpoint-clocks
  (let [target-times (atom ["Thu, 01 Jan 1970 00:00:01 GMT"
                            "Thu, 01 Jan 1970 00:00:02 GMT"])]
    (with-redefs [admin/health-cluster!
                  (fn [{:keys [endpoint]}]
                    {:status 200
                     :headers {"date" [(if (= "source" endpoint)
                                         "Thu, 01 Jan 1970 00:00:02 GMT"
                                         (let [value (first @target-times)]
                                           (swap! target-times subvec 1)
                                           value))]}})]
      (is (= {:retain-until-ms 2000 :source-observed-ms 2000 :target-observed-ms 2000}
             (#'rdm/await-retention-expiry! nil "source" "target" (java.time.Instant/ofEpochSecond 2))))
      (is (empty? @target-times)))))
