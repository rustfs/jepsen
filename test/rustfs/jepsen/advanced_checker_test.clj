(ns rustfs.jepsen.advanced-checker-test
  "Positive (PASS), negative (FAIL), and anti-vacuous (:unknown) unit tests
  for all 11 advanced chaos & upgrade checkers, workload registries, suites,
  and new admin helpers."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as tools-cli]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as ctl]
            [rustfs.jepsen.nemesis :as rnem]
            [jepsen.generator :as gen]
            [jepsen.generator.context :as gctx]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.advanced-checkers :as ac]
            [rustfs.jepsen.advanced-workloads :as aw]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
  (:import [java.io IOException]
           [java.util.concurrent CountDownLatch TimeUnit]
           [software.amazon.awssdk.core.exception SdkClientException]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest advanced-registry-and-suites-test
  (is (= 14 (count aw/advanced-workloads)))
  (is (= 2 (count aw/upgrade-workloads)))
  (is (= #{:rolling-upgrade-rollback
           :rolling-upgrade-cas
           :conditional-cas
           :repl-delete-marker-chaos
           :cross-pool-lock-and-dual-commit
           :ec1-rejoin-and-double-fault
           :donor-shard-provenance
           :quota-v2-sharded-chaos
           :slow-lock-rpc-h2-chaos
           :s3-tables-rename-chaos
           :versioned-site-repl-bulk-purge
           :worm-adversarial-chaos
           :fresh-cluster-mrf-no-legacy-storm
           :bulk-delete-windowed-s3c1307}
         (set (keys aw/advanced-workloads))))
  (doseq [k (keys aw/advanced-workloads)]
    (is (contains? workloads/workloads k))
    (is (contains? core/cli-workloads k)))
  (let [base-opts {:topology :3x1 :nodes topo/default-jepsen-nodes :host-template "n%d"
                   :pools 1 :rate 10 :time-limit 10 :faults #{:partition}
                   :bucket "test-bkt" :s3-port 9000 :access-key "k" :secret-key "s"}]
    (is (= 2 (count (core/all-tests (assoc base-opts :suite :upgrade)))))
    (is (= 14 (count (core/all-tests (assoc base-opts :suite :advanced)))))
    (is (= 5 (count (core/all-tests (assoc base-opts :suite :cert)))))
    (is (some #{:bulk-delete-windowed-s3c1307} (core/suite-workloads :advanced)))
    (is (some #{:unversioned-overwrite-recovery} (core/suite-workloads :storage)))
    (is (= (set (keys workloads/workloads)) (set (map :workload (core/all-tests (assoc base-opts :suite :all))))))
    (is (= #{:encrypted-version-history :encrypted-tier-history :oidc-jwks-rotation}
           (set (map :workload (core/all-tests (assoc base-opts :suite :identity-encryption))))))
    (testing "bulk-delete-windowed-s3c1307 instantiates cleanly on single-pool and multi-pool (--pools 2)"
      (let [t1 (core/rustfs-test (assoc base-opts :workload :bulk-delete-windowed-s3c1307 :topology :4x4 :pools 1))
            t2 (core/rustfs-test (assoc base-opts :workload :bulk-delete-windowed-s3c1307 :topology :3x2 :pools 2))]
        (is (= "rustfs-4x4-bulk-delete-windowed-s3c1307" (:name t1)))
        (is (= 4 (count (:nodes t1))))
        (is (= "rustfs-3x2-bulk-delete-windowed-s3c1307" (:name t2)))
        (is (= 6 (count (:nodes t2))))))))

(deftest extract-held-unverified-legacy-count-test
  (testing "returns nil on non-2xx or unrelated payloads (anti-vacuous)"
    (is (nil? (admin/extract-held-unverified-legacy-count nil)))
    (is (nil? (admin/extract-held-unverified-legacy-count {:status 503 :body "{}"})))
    (is (nil? (admin/extract-held-unverified-legacy-count {:status 200 :body "{\"unrelated\":1}"}))))
  (testing "extracts zero and positive held_unverified_legacy counts across response schemas"
    (is (= 0 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"held_unverified_legacy\":0}"})))
    (is (= 3 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"snapshot\":{\"responsibilities\":[{\"state\":\"held_unverified_legacy\"},{\"state\":\"discharged\"},{\"reason\":\"held_unverified_legacy\"},{\"classification\":\"held_unverified_legacy\"}]}}"})))
    (is (= 2 (admin/extract-held-unverified-legacy-count
              {:status 200 :body "{\"nodes\":[{\"reply\":{\"summary\":{\"held_unverified_legacy\":2}}}]}"}))))
  (testing "reads only exact counts from current cluster responses"
    (let [inventory {"pageComplete" true "nodes" [{"reply" {"snapshot" {"responsibilities"
                                                                         [{"status" "held_unverified_legacy"}
                                                                          {"status" "blocked_delete_generation"}]}}}]}]
      (is (= 1 (admin/extract-held-unverified-legacy-count inventory)))
      (is (nil? (admin/extract-held-unverified-legacy-count (assoc inventory "nextCursor" "more"))))
      (is (nil? (admin/extract-held-unverified-legacy-count (assoc inventory "pageComplete" false))))
      (is (nil? (admin/extract-held-unverified-legacy-count
                 {"nodes" [{"reply" {"summary" {"heldCount" 2}}}]}))))))

;; ---------------------------------------------------------------------------
;; 1. :rolling-upgrade-rollback
;; ---------------------------------------------------------------------------

(deftest rolling-upgrade-rollback-checker-test
  (let [chk (ac/rolling-upgrade-rollback-checker)
        base [{:process 0 :type :invoke :f :upgrade-put :value {:key "upg-k-0" :body "v1"}}
              {:process 0 :type :ok     :f :upgrade-put :value {:key "upg-k-0" :sha256 "sha-1"}}
              {:process :nemesis :type :info :f :upgrade-node :value {:node "n1" :direction :upgrade}}
              {:process 1 :type :invoke :f :upgrade-get :value {:key "upg-k-0"}}
              {:process 1 :type :ok     :f :upgrade-get :value {:key "upg-k-0" :found? true :status 200 :sha256 "sha-1"}}
              {:process 2 :type :ok     :f :cluster-health-probe :value {:endpoint "http://n2:9000" :cluster-status 200 :quorum-holds? true}}
              {:process :nemesis :type :info :f :rollback-node :value {:node "n1" :direction :rollback}}
              {:process 0 :type :ok     :f :upgrade-final-verify
               :value {:endpoint "http://n1:9000" :cluster-health-status 200
                       :objects {"upg-k-0" {:found? true :sha256 "sha-1"}}}}
              {:process 1 :type :ok     :f :upgrade-final-verify
               :value {:endpoint "http://n2:9000" :cluster-health-status 200
                       :objects {"upg-k-0" {:found? true :sha256 "sha-1"}}}}]]
    (testing "PASS on clean upgrade + rollback with 0 GET 503, health 200, and exact SHA-256"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when rollback transition or health probes are missing"
      (let [no-rollback (remove #(= :rollback-node (:f %)) base)
            no-health (remove #(= :cluster-health-probe (:f %)) base)]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-rollback) {}))))
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-health) {}))))))
    (testing "FAIL on mixed-version GET 503, non-200 cluster health, or payload corruption"
      (let [get-503 (conj base {:process 1 :type :fail :f :upgrade-get
                                :value {:key "upg-k-0" :status 503 :http-503? true}
                                :error [:indeterminate 503 "ServiceUnavailable" "503"]})
            bad-health (assoc-in base [5 :value :cluster-status] 503)
            corrupt (assoc-in base [7 :value :objects "upg-k-0" :sha256] "corrupt")]
        (is (= :mixed-version-get-503 (-> (checker/check chk nil (mk-history get-503) {}) :errors first :type)))
        (is (= :cluster-health-not-200-with-quorum (-> (checker/check chk nil (mk-history bad-health) {}) :errors first :type)))
        (is (= :upgrade-payload-corrupted (-> (checker/check chk nil (mk-history corrupt) {}) :errors first :type)))))
    (testing "PASS & FAIL on :upgrade-overwrite-and-tag mixed-version undo safety and :tag-count survival (#9892)"
      (let [ovr-ok {:process 1 :type :ok :f :upgrade-overwrite-and-tag
                    :value {:key "upg-ovr-tag-0"
                            :stale-sha256 "sha-v1"
                            :expected-sha256 "sha-v2"
                            :actual-sha256 "sha-v2"
                            :stale-rollback? false
                            :expected-tag-count 3
                            :get-tag-count 3
                            :head-tag-count 3
                            :expected-tags {"a" "1" "b" "2" "c" "3"}
                            :actual-tags {"a" "1" "b" "2" "c" "3"}}}
            tagged-final {"upg-ovr-tag-0" {:found? true :sha256 "sha-v2" :expected-sha256 "sha-v2"
                                           :expected-tag-count 3 :get-tag-count 3 :head-tag-count 3
                                           :expected-tags {"a" "1" "b" "2" "c" "3"}
                                           :actual-tags {"a" "1" "b" "2" "c" "3"}}}
            with-ovr (-> base
                         (assoc-in [7 :value :tagged-objects] tagged-final)
                         (assoc-in [8 :value :tagged-objects] tagged-final)
                         (conj ovr-ok))
            stale-rollback (conj base (assoc-in ovr-ok [:value :actual-sha256] "sha-v1"))
            get-tag-lost (conj base (assoc-in ovr-ok [:value :get-tag-count] 0))
            head-tag-lost (conj base (assoc-in ovr-ok [:value :head-tag-count] nil))
            post-restart-tag-lost (assoc-in with-ovr [7 :value :tagged-objects "upg-ovr-tag-0" :get-tag-count] 0)]
        (is (true? (:valid? (checker/check chk nil (mk-history with-ovr) {}))))
        (is (= :upgrade-overwrite-undo-stale-rollback
               (-> (checker/check chk nil (mk-history stale-rollback) {}) :errors first :type)))
        (is (= :upgrade-get-tag-count-mismatch
               (-> (checker/check chk nil (mk-history get-tag-lost) {}) :errors first :type)))
        (is (= :upgrade-head-tag-count-mismatch
               (-> (checker/check chk nil (mk-history head-tag-lost) {}) :errors first :type)))
        (is (= :upgrade-get-tag-count-mismatch
               (-> (checker/check chk nil (mk-history post-restart-tag-lost) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 2. :cross-pool-lock-and-dual-commit
;; ---------------------------------------------------------------------------

(deftest cross-pool-lock-and-dual-commit-checker-test
  (let [chk (ac/cross-pool-lock-and-dual-commit-checker)
        nodes (mapv #(str "n" %) (range 1 7))
        test {:topology :3x2 :pools 2 :nodes nodes :s3-port 9900}
        op (fn [f v] {:process 0 :type :ok :f f :value v})
        writes [(op :xpool-put {:key "k" :version-id "v1"})
                (op :xpool-ifmatch-mpu {:key "hot" :version-id "v2"})
                (op :xpool-get {:key "k" :found? true})
                (op :xpool-worm-rebalance-probe {:worm-delete-succeeded? false :reject-status 403})]
        finals (mapv (fn [n]
                       (op :xpool-final-verify
                           {:endpoint (topo/endpoint-url n 9900) :pool-count 2
                            :placed-versions (if (#{"n1" "n2" "n3"} n) [["k" "v1"]] [["hot" "v2"]])
                            :listed-versions [{:key "k" :version-id "v1"} {:key "hot" :version-id "v2"}]
                            :worm-checks [{:key "w" :found? true :sha-ok? true}]})) nodes)
        locks (mapv #(op :xpool-lock-verify {:endpoint (topo/endpoint-url % 9900)
                                             :top-locks-checked? true :leaked-locks []}) nodes)
        run #(checker/check chk test (mk-history (concat writes % locks)) {})
        check #(checker/check chk test (mk-history %) {})]
    (is (true? (:valid? (run finals))))
    (doseq [fs [(pop finals) (assoc finals 5 (first finals)) (assoc-in finals [0 :type] :fail)
                (update-in finals [1 :value] dissoc :listed-versions)
                (update-in finals [0 :value] dissoc :placed-versions)
                (mapv #(assoc-in % [:value :placed-versions] []) finals)
                (mapv #(assoc-in % [:value :pool-count] 1) finals)]]
      (is (= :unknown (:valid? (run fs))) (pr-str fs)))
    (is (= :unknown (:valid? (check (concat writes finals (pop locks))))))
    (is (= :unknown (:valid? (check (concat (assoc-in writes [2 :value :found?] false) finals locks)))))
    (is (= :unknown (:valid? (check (concat finals locks)))))
    (is (= :xpool-worm-unauthorized-delete
           (-> (check (assoc-in writes [3 :value :worm-delete-succeeded?] true)) :errors first :type)))
    (is (= :orphan-cross-pool-locks
           (-> (check (assoc-in locks [0 :value :leaked-locks] [{"type" "READ"}])) :errors first :type)))
    (is (= :xpool-acknowledged-version-lost
           (-> (run (mapv #(assoc-in % [:value :listed-versions] []) finals)) :errors first :type)))
    (is (false? (:valid? (run (assoc-in finals [0 :value :listed-versions] [])))))
    (is (= :duplicate-version-across-pools
           (-> (run (update-in finals [0 :value :listed-versions] conj {:key "k" :version-id "v1"}))
               :errors first :type)))
    (is (= :duplicate-version-across-pools
           (-> (run (update-in finals [5 :value :placed-versions] conj ["k" "v1"])) :errors first :type)))))

(deftest cross-pool-remaining-ttl-is-not-the-original-lease
  (let [row {"resource" "fixture/k" "owner" "n6" "since" "t0" "type" "READ"
             "elapsed_secs" 22 "ttl_secs" 7}
        run (fn [first-row after]
              (let [polls (atom [(when first-row [first-row]) after])
                    sleeps (atom [])
                    get! #(let [rows (first @polls)]
                            (swap! polls next)
                            {:status 200 :body (metrics/->json rows)})]
                [(aw/verify-cross-pool-locks! get! #{"fixture"} #(swap! sleeps conj %)) @sleeps]))]
    (is (= [{:top-locks-checked? true :wait-ms 9250 :leaked-locks []} [9250]] (run row [])))
    (is (empty? (:leaked-locks (first (run (assoc row "ttl_secs" 0) [])))))
    (is (seq (:leaked-locks (first (run row [(assoc row "ttl_secs" 0)])))))
    (is (empty? (:leaked-locks (first (run row [(assoc row "ttl_secs" 0 "owner" "new")])))))
    (is (false? (:top-locks-checked? (first (run row nil)))))
    (is (false? (:top-locks-checked? (first (run (dissoc row "ttl_secs") [])))))))

;; ---------------------------------------------------------------------------
;; 3. :ec1-rejoin-and-double-fault
;; ---------------------------------------------------------------------------

(deftest ec1-rejoin-and-double-fault-checker-test
  (let [chk (ac/ec1-rejoin-and-double-fault-checker)
        base [{:process 0 :type :invoke :f :ec1-put :value {:key "ec1-k-0" :seed 1 :size 8192}}
              {:process 0 :type :ok     :f :ec1-put :value {:key "ec1-k-0" :sha256 "sha-ec1"}}
              {:process 1 :type :ok     :f :ec1-delete-nonexistent :value {:key "ec1-absent-1" :status 204}}
              {:process 2 :type :ok     :f :ec1-health-probe :value {:endpoint "http://n1:9000" :cluster-status 200 :quorum-holds? true}}
              {:process :nemesis :type :info :f :rejoin-stale-node :value {:rejoined-node "n2" :wiped-node "n3" :double-fault? true}}
              {:process 0 :type :ok     :f :ec1-final-verify
               :value {:endpoint "http://n1:9000" :cluster-health-status 200
                       :objects {"ec1-k-0" {:found? true :sha256 "sha-ec1"}}}}]]
    (testing "PASS on clean 3x1 degraded delete, 200 health, stale rejoin, and bit-exact readback"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when rejoin or degraded delete probe is missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :rejoin-stale-node (:f %)) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :ec1-delete-nonexistent (:f %)) base)) {})))))
    (testing "FAIL on 500 degraded delete, non-200 health, or lost key post-rejoin"
      (let [del-500 (assoc base 2 {:process 1 :type :fail :f :ec1-delete-nonexistent
                                   :value {:key "ec1-absent-1" :status 500}
                                   :error [:indeterminate 500 "InternalError" "err"]})
            bad-health (assoc-in base [3 :value :cluster-status] 503)
            lost (assoc-in base [5 :value :objects "ec1-k-0"] {:found? false})]
        (is (= :degraded-delete-nonexistent-500 (-> (checker/check chk nil (mk-history del-500) {}) :errors first :type)))
        (is (= :ec1-cluster-health-not-200 (-> (checker/check chk nil (mk-history bad-health) {}) :errors first :type)))
        (is (= :ec1-acknowledged-key-lost (-> (checker/check chk nil (mk-history lost) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 4. :donor-shard-provenance
;; ---------------------------------------------------------------------------

(deftest donor-shard-provenance-client-physical-disk-check-test
  (let [opts {:nodes ["n1" "n2" "n3"] :bucket "prov-bkt" :s3-port 9000 :topology :3x1}
        wl (aw/donor-shard-provenance-workload opts)
        c (assoc (:client wl) :conn :c :http :h :endpoint "http://n1:9000")
        chk (:checker wl)
        seed-op {:process 0 :type :ok :f :seed-target-donor-pair
                 :value {:target-key "target-0" :target-sha256 "t-obj-sha"
                         :donor-key "donor-0" :donor-sha256 "d-obj-sha" :size 262144}}
        get-op {:process 1 :type :ok :f :provenance-get
                :value {:key "target-0" :status 200 :found? true :sha256 "t-obj-sha"}}
        check (fn [ops] (checker/check chk opts (mk-history ops) {}))
        run (fn [digest summary]
              (with-redefs [rnem/inject-donor-shard-swap!
                            (constantly {:node "n1" :drive-idx 1 :bucket "prov-bkt"
                                         :target-part "/drive/target-0/part.1"
                                         :donor-part "/drive/donor-0/part.1"
                                         :backup-part "/backup/part.1"
                                         :target-shard-sha256 "orig" :donor-shard-sha256 "donor"
                                         :swapped? true})
                            admin/trigger-bucket-heal! (constantly {:status 200 :body (str "{\"summary\":\"" summary "\"}")})
                            s3/get-object! (constantly {:sha256 "t-obj-sha" :bytes (.getBytes "ok")})
                            ctl/on-nodes (fn [_ [node] _] {node (str digest "|orig|donor\n")})]
                (let [heal-op (client/invoke! c opts {:process 0 :type :invoke :f :provenance-deep-heal})]
                  (into [seed-op get-op heal-op]
                        (map #(client/invoke! (assoc c :endpoint (topo/endpoint-url % 9000))
                                              opts {:process 1 :type :invoke :f :provenance-final-get})
                             (:nodes opts))))))]
    (swap! (:state c) assoc-in [:pairs "target-0"] (:value seed-op))
    (let [ok (run "orig" "healed")
          failed (check (run "donor" "verified_healthy"))]
      (is (true? (:valid? (check ok))) (pr-str (check ok)))
      (is (false? (:valid? failed)))
      (is (= #{:swapped-shard-still-contains-donor-bytes :deep-heal-false-verified-healthy-on-swapped-shard}
             (set (map :type (:errors failed)))))
      (doseq [ops [(pop ok) (assoc ok 5 (nth ok 4))
                   (run nil "healed") (run "donor" "running")
                   (assoc-in ok [2 :value :during] {:status 0})
                   (assoc-in ok [2 :value :swap-details :donor-shard-sha256] "orig")
                   (assoc-in ok [2 :value :physical-shard-check :node] "n2")
                   (assoc-in ok [2 :value :heal-status] 503)
                   (assoc-in ok [4 :type] :fail)
                   (update-in ok [4 :value] dissoc :sha256)]]
        (is (= :unknown (:valid? (check ops))) (pr-str (check ops))))
      (doseq [ops [(run "other" "healed") (assoc-in ok [1 :value :sha256] "d-obj-sha")
                   (assoc-in ok [2 :value :during :sha256] "d-obj-sha")
                   (assoc-in ok [3 :value :found?] false)
                   (assoc-in ok [4 :value :sha256] "wrong")]]
        (is (false? (:valid? (check ops))) (pr-str (check ops)))))))

;; ---------------------------------------------------------------------------
;; 5. :quota-v2-sharded-chaos
;; ---------------------------------------------------------------------------

(deftest quota-v2-sharded-chaos-checker-test
  (let [chk (ac/quota-v2-sharded-chaos-checker)
        lim (* 16 1024 1024)
        cluster-test {:bucket "q" :nodes ["n1" "n2" "n3"] :s3-port 9000}
        base [{:process 0 :type :ok :f :qv2-put
               :value {:key "qv2/k1" :write-bytes 131072 :live-bytes-before 0 :live-bytes-after 131072 :limit-bytes lim}}
              {:process 1 :type :ok :f :qv2-trailing-slash-put
               :value {:key "qv2/dir/" :write-bytes 65536 :live-bytes-before 131072 :live-bytes-after 196608 :limit-bytes lim}}
              {:process 2 :type :ok :f :qv2-upload-part
               :value {:key "qv2/mpu" :write-bytes 5242880 :aborted? true :live-bytes-before 196608 :live-bytes-after 196608 :limit-bytes lim}}
              {:process 0 :type :fail :f :qv2-put
               :value {:key "qv2/over-quota-post-heal" :write-bytes (+ lim 65536) :live-bytes-before 196608
                       :limit-bytes lim :over-quota-probe? true :quota-exceeded? true :code "QuotaExceeded"}
               :error [:definite-fail 403 "QuotaExceeded" "Bucket quota exceeded"]}
              {:process 0 :type :ok :f :qv2-final-verify
               :value {:bucket "q" :stats-bucket "q" :config-status 200 :stats-status 200
                       :protocol 2 :config-limit-bytes lim :mode :hard
                       :endpoint "http://n1:9000" :limit-bytes lim :reported-used-bytes 196608 :live-committed-bytes 196608}}
              {:process 1 :type :ok :f :qv2-final-verify
               :value {:bucket "q" :stats-bucket "q" :config-status 200 :stats-status 200
                       :protocol 2 :config-limit-bytes lim :mode :hard
                       :endpoint "http://n2:9000" :limit-bytes lim :reported-used-bytes 196608 :live-committed-bytes 196608}}
              {:process 2 :type :ok :f :qv2-final-verify
               :value {:bucket "q" :stats-bucket "q" :config-status 200 :stats-status 200
                       :protocol 2 :config-limit-bytes lim :mode :hard
                       :endpoint "http://n3:9000" :limit-bytes lim :reported-used-bytes 200704 :live-committed-bytes 196608}}]]
    (testing "PASS when low-water writes succeed, over-quota probe is rejected, and all nodes converge within drift bound"
      (let [res (checker/check chk cluster-test (mk-history base) {})]
        (is (true? (:valid? res)))
        (is (= 3 (:verified-endpoints res)))
        (is (= 4096 (:max-observed-drift-bytes res)))
        (is (= (* 256 1024) (:drift-bound-bytes res)))))
    (testing "A quota service outage is not a low-water quota rejection"
      (let [unavailable {:process 0 :type :info :f :qv2-put
                         :value {:key "qv2/k2" :write-bytes 131072 :live-bytes-before 196608
                                 :limit-bytes lim :quota-exceeded? false}
                         :error [:indeterminate 503 "ServiceUnavailable" "quota service unavailable"]}]
        (is (true? (:valid? (checker/check chk cluster-test (mk-history (conj base unavailable)) {}))))))
    (testing ":unknown when quota unconfigured, over-quota probe never rejected, or fewer than all cluster nodes verified"
      (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history [(assoc-in (last base) [:value :unconfigured?] true)]) {}))))
      (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history (subvec base 0 4)) {}))))
      (doseq [history [(assoc-in base [6 :value :endpoint] "http://unrelated:9000")
                       (assoc-in base [6 :value :endpoint] "http://n1:9000")
                       (assoc-in base [6 :value :reported-used-bytes] -1)
                       (assoc-in base [6 :value :reported-used-bytes] nil)
                       (assoc-in base [6 :value :stats-status] 503)
                       (assoc-in base [6 :value :config-status] 503)
                       (assoc-in base [6 :value :stats-bucket] "another")
                       (assoc-in base [6 :value :config-limit-bytes] 1000)
                       (assoc-in base [6 :value :protocol] 1)
                       (assoc-in base [5 :value :protocol] nil)
                       (assoc-in base [3 :value :quota-exceeded?] false)
                       (assoc-in base [3 :error] [:indeterminate 503 "ServiceUnavailable" "quota service unavailable"])
                       (assoc-in base [3 :type] :info)
                       (assoc-in base [3 :value :key] "qv2/over-quota-during")
                       (conj base (last base))]]
        (is (not= true (:valid? (checker/check chk cluster-test (mk-history history) {})))))
      ;; Missing over-quota probe rejection -> :unknown (anti-vacuous)
      (let [no-over-probe (vec (concat (subvec base 0 3) (subvec base 4)))]
        (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history no-over-probe) {})))))
      ;; Only 1 of 3 nodes verified -> :unknown
      (let [one-node-only (subvec base 0 5)]
        (is (= :unknown (:valid? (checker/check chk cluster-test (mk-history one-node-only) {}))))))
    (testing "FAIL on false QuotaExceeded below 50% limit, admitted over-quota probe, |reported - live| drift exceeded, or cross-node divergence"
      (let [false-qe (conj base {:process 1 :type :fail :f :qv2-put
                                 :value {:key "qv2/k2" :write-bytes 131072 :live-bytes-before 196608
                                         :limit-bytes lim :quota-exceeded? true}
                                 :error [:definite-fail 403 "QuotaExceeded" "quota exceeded"]})
            over-probe-admitted (conj base {:process 1 :type :ok :f :qv2-put
                                            :value {:key "qv2/over-quota-admitted" :write-bytes (+ lim 65536)
                                                    :live-bytes-before 196608 :live-bytes-after (+ 196608 lim 65536)
                                                    :limit-bytes lim :over-quota-probe? true}})
            over-final (assoc-in base [4 :value :reported-used-bytes] (+ lim 4096))
            drift-exceeded (assoc-in base [4 :value :reported-used-bytes] (+ 196608 (* 512 1024)))
            reported-diverge (-> base
                                 (assoc-in [4 :value :reported-used-bytes] 196608)
                                 (assoc-in [5 :value :reported-used-bytes] (+ 196608 (* 512 1024))))
            live-diverge (assoc-in base [5 :value :live-committed-bytes] (+ 196608 131072))]
        (is (= :false-quota-exceeded-below-half-limit (-> (checker/check chk cluster-test (mk-history false-qe) {}) :errors first :type)))
        (is (= :over-quota-write-admitted (-> (checker/check chk cluster-test (mk-history over-probe-admitted) {}) :errors first :type)))
        (is (= :post-heal-usage-exceeds-hard-quota (-> (checker/check chk cluster-test (mk-history over-final) {}) :errors first :type)))
        (is (= :quota-reported-live-drift-exceeded (-> (checker/check chk cluster-test (mk-history drift-exceeded) {}) :errors first :type)))
        (is (some #(= :quota-cross-node-reported-divergence (:type %))
                  (:errors (checker/check chk cluster-test (mk-history reported-diverge) {}))))
        (is (= :quota-cross-node-live-divergence (-> (checker/check chk cluster-test (mk-history live-diverge) {}) :errors first :type)))
        ;; Tight explicit drift bound catches small 4 KiB drift on node 3
        (is (= :quota-reported-live-drift-exceeded
               (-> (checker/check chk cluster-test (mk-history base) {:max-quota-drift-bytes 1024}) :errors first :type)))))))

(deftest quota-v2-workload-emits-over-quota-probes-and-verifies-all-nodes-test
  (let [opts {:bucket "qv2-bkt" :quota-limit-bytes 65536 :nodes ["n1" "n2" "n3"] :s3-port 9000}
        wl (aw/quota-v2-sharded-chaos-workload opts)
        c (assoc (:client wl) :conn :c :http :h :endpoint "http://n1:9000")
        test-map (merge opts {:concurrency 3})
        ctx (gctx/context test-map)
        complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000)))
        final-ops (gtest/invocations (gtest/simulate test-map ctx (gen/clients (:final-generator wl)) complete))
        main-ops (gtest/invocations (gtest/simulate test-map ctx (gen/clients (gen/limit 200 (:generator wl))) complete))
        over-ops (filter #(true? (get-in % [:value :over-quota-probe?])) final-ops)
        main-over-ops (filter #(true? (get-in % [:value :over-quota-probe?])) main-ops)
        verify-ops (filter #(= :qv2-final-verify (:f %)) final-ops)]
    (is (= 1 (count over-ops)))
    (is (> (get-in (first over-ops) [:value :size]) 65536))
    (is (pos? (count main-over-ops)))
    (is (every? #(> (get-in % [:value :size]) 65536) main-over-ops))
    (is (= 3 (count verify-ops)))
    (is (= #{0 1 2} (set (map :process verify-ops))))
    (testing "client preserves :over-quota-probe? true on QuotaExceeded rejection"
      (with-redefs [s3/put-object! (fn [& _] (throw (ex-info "quota exceeded" {:class :definite-fail :status 403 :code "QuotaExceeded" :message "Bucket quota exceeded"})))
                    s3/classify-exception ex-data]
        (let [res (client/invoke! c opts (first over-ops))]
          (is (= :fail (:type res)))
          (is (true? (get-in res [:value :over-quota-probe?])))
          (is (true? (get-in res [:value :quota-exceeded?]))))))))

;; ---------------------------------------------------------------------------
;; 6. :slow-lock-rpc-h2-chaos
;; ---------------------------------------------------------------------------

(deftest slow-lock-rpc-h2-chaos-checker-test
  (let [chk (ac/slow-lock-rpc-h2-chaos-checker)
        base [{:process 0 :type :ok :f :h2-small-put :value {:key "h2-small-0" :sha256 "p1"}}
              {:process 1 :type :ok :f :h2-stream-get
               :value {:key "h2-stream-0" :found? true :expected-sha256 "big-sha" :actual-sha256 "big-sha"}}
              {:process 0 :type :ok :f :h2-log-metrics-verify
               :value {:logs-inspected? true
                       :goaway-calm-count 0
                       :internode-body-stalled-count 0
                       :namespace-lock-timeout-count 1
                       :quorum-progress-ok? true}}]]
    (testing "PASS when logs show 0 GOAWAY/stalled storms and quorum progresses"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when logs were not inspected or streaming GETs absent"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [2 :value :logs-inspected?] false)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(first base) (last base)]) {})))))
    (testing "FAIL on ENHANCE_YOUR_CALM storm, internode body stalled, or lock timeout avalanche"
      (let [goaway (assoc-in base [2 :value :goaway-calm-count] 3)
            stalled (assoc-in base [2 :value :internode-body-stalled-count] 2)
            avalanche (assoc-in base [2 :value :namespace-lock-timeout-count] 25)]
        (is (= :http2-enhance-your-calm-goaway-storm (-> (checker/check chk nil (mk-history goaway) {}) :errors first :type)))
        (is (= :internode-body-stalled (-> (checker/check chk nil (mk-history stalled) {}) :errors first :type)))
        (is (= :namespace-lock-timeout-avalanche (-> (checker/check chk nil (mk-history avalanche) {}) :errors first :type)))))))

(deftest cold-restart-h2-recovery-requires-post-restart-put-and-list
  (let [chk (ac/slow-lock-rpc-h2-chaos-checker)
        test {:nodes ["n1" "n2" "n3"] :faults #{:crash-all}}
        crash [{:type :info :process :nemesis :f :crash-all}
               {:type :info :process :nemesis :f :crash-all
                :value {"n1" :killed "n2" :killed "n3" :killed}}
               {:type :info :process :nemesis :f :restart-all}]
        restart {:type :info :process :nemesis :f :restart-all
                 :value {"n1" :started "n2" :started "n3" :started}
                 :node-readiness (zipmap (:nodes test) (repeat {:ready-ms 25 :list :ok}))}
        put [{:type :invoke :process 0 :f :h2-small-put}
             {:type :ok :process 0 :f :h2-small-put}]
        list-ops [{:type :invoke :process 1 :f :h2-list}
                  {:type :ok :process 1 :f :h2-list
                   :value {:expected #{"h2-stream-0"} :observed #{"h2-stream-0"}}}]
        finish [{:type :invoke :process 2 :f :h2-stream-get}
                {:type :ok :process 2 :f :h2-stream-get
                 :value {:found? true :expected-sha256 "sha" :actual-sha256 "sha"}}
                {:type :invoke :process 2 :f :h2-log-metrics-verify}
                {:type :ok :process 2 :f :h2-log-metrics-verify
                 :value {:logs-inspected? true :goaway-calm-count 0 :quorum-progress-ok? true}}]
        check (fn [& phases] (checker/check chk test (mk-history (apply concat phases)) {}))]
    (testing "all-node restart plus post-restart PUT and exact LIST"
      (is (true? (:valid? (check crash [restart] put list-ops finish)))))
    (testing "one missing node is inconclusive and first-LIST 503 or readiness timeout fails"
      (is (= :unknown (:valid? (check crash [(update restart :node-readiness dissoc "n3")]
                                      put list-ops finish))))
      (doseq [sample [{:list :failed :ready-ms 42 :error {:status 503}}
                      {:ready-status 503 :timed-out? true}]]
        (let [result (check crash [(assoc-in restart [:node-readiness "n3"] sample)] put list-ops finish)]
          (is (false? (:valid? result)))
          (is (= (assoc sample :type :cold-restart-node-readiness-failed :node "n3" :index 3)
                 (first (:errors result)))))))
    (testing "mixed faults still require progress without a dedicated restart readiness check"
      (let [history (mk-history (concat crash [(dissoc restart :node-readiness)] put list-ops finish))
            result (checker/check chk (update test :faults conj :slow-lock-peer) history {})]
        (is (true? (:valid? result)))
        (is (nil? (:cold-restart-node-readiness? result)))))
    (testing "pre-restart traffic and requests that span the next crash cannot witness recovery"
      (is (= :unknown (:valid? (check put list-ops crash [restart] finish))))
      (is (= :unknown (:valid? (check crash [(first put) restart (second put)] list-ops finish))))
      (is (= :unknown (:valid? (check crash [restart] put [(first list-ops)
                                                         (first crash)
                                                         (second list-ops)] finish)))))
    (testing "partial restart is inconclusive and an incorrect successful LIST fails"
      (is (= :unknown (:valid? (check crash [(update restart :value dissoc "n3")] put list-ops finish))))
      (is (= :incorrect-stream-object-listing
             (-> (check crash [restart] put (assoc-in list-ops [1 :value :observed] #{}) finish)
                 :errors first :type))))))

;; ---------------------------------------------------------------------------
;; 7. :s3-tables-rename-chaos
;; ---------------------------------------------------------------------------

(deftest s3-tables-rename-chaos-checker-test
  (let [chk (ac/s3-tables-rename-chaos-checker)
        base [{:process 0 :type :ok :f :table-rename :value {:src-ns "ns_a" :dst-ns "ns_b" :status 204}}
              {:process 1 :type :ok :f :table-snapshot-commit :value {:base-token "t0" :snapshot-id "s1"}}
              {:process 0 :type :ok :f :table-rename-final-verify
               :value {:endpoint "http://n1:9000"
                       :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                       :active-rename-id-stuck? false
                       :post-heal-rename-503? false
                       :table-lost? false
                       :table-duplicated? false
                       :rename-attempts-observed? true}}
              {:process 1 :type :ok :f :table-rename-final-verify
               :value {:endpoint "http://n2:9000"
                       :catalog-tables {:ns-a [] :ns-b ["tbl_chaos"]}
                       :active-rename-id-stuck? false
                       :post-heal-rename-503? false
                       :table-lost? false
                       :table-duplicated? false
                       :rename-attempts-observed? true}}]]
    (testing "PASS when warehouse recovers cleanly with matching cross-node catalog metadata"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when S3 Tables is unconfigured or no rename attempts observed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :table-rename-final-verify
                                                                    :value {:unconfigured? true}}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc-in (nth base 2) [:value :rename-attempts-observed?] false)]) {})))))
    (testing "FAIL on permanent 503 active_rename_id wedge, cross-node divergence, or table lost"
      (let [wedged (assoc-in base [2 :value :active-rename-id-stuck?] true)
            diverged (assoc-in base [3 :value :catalog-tables] {:ns-a ["tbl_chaos"] :ns-b []})
            lost (assoc-in base [2 :value :table-lost?] true)]
        (is (= :permanent-503-active-rename-id-wedge (-> (checker/check chk nil (mk-history wedged) {}) :errors first :type)))
        (is (= :cross-node-table-catalog-divergence (-> (checker/check chk nil (mk-history diverged) {}) :errors first :type)))
        (is (= :table-lost-during-rename (-> (checker/check chk nil (mk-history lost) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 8. :versioned-site-repl-bulk-purge
;; ---------------------------------------------------------------------------

(deftest versioned-site-repl-bulk-purge-checker-test
  (let [chk (ac/versioned-site-repl-bulk-purge-checker)
        base [{:process 0 :type :ok :f :site-bulk-delete-objects
               :value {:requested 1000 :with-version-id? true :deleted-count 1000
                       :error-count 0 :service-unavailable-errors []}}
              {:process 0 :type :ok :f :site-bulk-purge-verify
               :value {:site-a-versions {:versions [] :delete-markers [{:key "k1" :version-id "dm1"}]}
                       :site-b-versions {:versions [] :delete-markers [{:key "k1" :version-id "dm1"}]}
                       :peak-site-b-bytes 10485760
                       :post-purge-site-b-bytes 1048576}}]]
    (testing "PASS with 0 ServiceUnavailable batch errors, identical Site A/B versions, and reclaimed Site B space"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when dual-site unconfigured or no bulk delete batch executed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :site-bulk-purge-verify :value {:unconfigured? true}}]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(second base)]) {})))))
    (testing "FAIL on ServiceUnavailable batch failure, ListObjectVersions divergence, or unreclaimed Site B usage"
      (let [su-err (assoc-in base [0 :value :service-unavailable-errors] [{:key "k1" :code "ServiceUnavailable"}])
            diverge (assoc-in base [1 :value :site-b-versions :versions] [{:key "k-orphan" :version-id "v9"}])
            no-reclaim (assoc-in base [1 :value :post-purge-site-b-bytes] 10485760)]
        (is (= :bulk-delete-service-unavailable (-> (checker/check chk nil (mk-history su-err) {}) :errors first :type)))
        (is (= :site-list-object-versions-divergence (-> (checker/check chk nil (mk-history diverge) {}) :errors first :type)))
        (is (= :site-b-disk-usage-not-reclaimed (-> (checker/check chk nil (mk-history no-reclaim) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 9. :worm-adversarial-chaos
;; ---------------------------------------------------------------------------

(deftest worm-adversarial-chaos-checker-test
  (let [chk (ac/worm-adversarial-chaos-checker)
        base [{:process 0 :type :ok :f :worm-forged-repl-put :value {:key "c1" :status 403 :breach? false}}
              {:process 0 :type :ok :f :worm-forged-repl-delete :value {:key "c1" :status 403 :breach? false}}
              {:process 1 :type :ok :f :worm-self-copy :value {:key "g1" :breach? false}}
              {:process 1 :type :ok :f :worm-retention-downgrade :value {:key "c1" :breach? false}}
              {:process 0 :type :ok :f :worm-adversarial-verify
               :value {:endpoint "http://n1:9000"
                       :checks [{:key "c1" :found? true :sha-ok? true
                                 :expected-mode :compliance :actual-mode :compliance
                                 :expected-retain-until-ms 900000 :actual-retain-until-ms 900000
                                 :expected-legal-hold? false :actual-legal-hold? false}
                                {:key "lh1" :found? true :sha-ok? true
                                 :expected-mode nil :actual-mode nil
                                 :expected-legal-hold? true :actual-legal-hold? true}]}}]]
    (testing "PASS when all adversarial probes fail closed and protected objects remain intact"
      (is (true? (:valid? (checker/check chk nil (mk-history base) {})))))
    (testing ":unknown when fewer than 2 probe categories ran or final verify has empty checks"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(first base) (last base)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [4 :value :checks] [])) {})))))
    (testing "FAIL on forged replication delete breach, retention downgrade breach, or legal-hold stripping"
      (let [forged-breach (assoc-in base [1 :value :breach?] true)
            downgrade-breach (assoc-in base [3 :value :breach?] true)
            lh-cleared (assoc-in base [4 :value :checks 1 :actual-legal-hold?] false)]
        (is (= :worm-forged-repl-delete-breach (-> (checker/check chk nil (mk-history forged-breach) {}) :errors first :type)))
        (is (= :worm-retention-downgrade-breach (-> (checker/check chk nil (mk-history downgrade-breach) {}) :errors first :type)))
        (is (= :worm-legal-hold-cleared (-> (checker/check chk nil (mk-history lh-cleared) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 10. :fresh-cluster-mrf-no-legacy-storm
;; ---------------------------------------------------------------------------

(deftest fresh-mrf-held-inventory-requires-complete-stable-pages
  (let [item {"bucket" "mrf-fixture" "object" "deleted" "versionId" nil
              "responsibilityId" "intent" "status" "held_unverified_legacy"
              "bucketIncarnationId" "bucket-generation"
              "sourceBucketIncarnationId" "bucket-generation"
              "poolIndex" 0 "setIndex" 0}
        page (fn [cursor topology state items]
               {"pageComplete" true "topologyFingerprint" topology "nextCursor" cursor
                "nodes" [{"state" state "nodeId" "owner"
                          "reply" {"snapshot" {"responsibilities" items}}}]})
        first-page (page "next" "fleet-a" "ok" [])
        last-page (page nil "fleet-a" "ok" [item])
        observe (fn [pages]
                  (with-redefs [admin/mrf-responsibilities!
                                (fn [opts] {:status 200 :body (get pages (:cursor opts))})
                                admin/response-json :body]
                    (#'aw/held-mrf-snapshot {} "mrf-fixture")))]
    (is (= {:topology "fleet-a" :records #{{:node "owner" :id "intent"
                                            :topology "fleet-a" :key "deleted"}}}
           (observe {nil first-page "next" last-page})))
    (is (nil? (observe {nil first-page "next" (assoc last-page "topologyFingerprint" "fleet-b")})))
    (is (nil? (observe {nil first-page "next" first-page})))
    (is (nil? (observe {nil (page nil "fleet-a" "unavailable" [])})))
    (is (= #{} (:records (observe {nil (page nil "fleet-a" "ok"
                                              [(assoc item "sourceBucketIncarnationId" nil)])}))))))

(deftest fresh-mrf-owner-must-confirm-exact-responsibility
  (let [witness {:node "owner" :id "original" :topology "fleet"}
        row {"contractVersion" 1 "responsibility" nil}
        response (fn [owner observation]
                   {"pageComplete" true "topologyFingerprint" "fleet"
                    "nodes" [{"state" "ok" "nodeId" owner "reply" {"observation" observation}}]})
        observe (fn [doc]
                  (with-redefs [admin/mrf-responsibility!
                                (fn [opts]
                                  (is (= {:node "owner" :id "original"} opts))
                                  {:status 200 :body doc})
                                admin/response-json :body]
                    (#'aw/held-mrf-witness-status {} witness)))]
    (is (= :absent (observe (response "owner" row))))
    (is (= :retained (observe (response "owner" (assoc row "responsibility" {"responsibilityId" "original"})))))
    (is (nil? (observe (response "other-node" row))))
    (is (nil? (observe (response "owner" (dissoc row "responsibility")))))
    (is (nil? (observe (response "owner" (assoc row "responsibility" {"responsibilityId" "other-id"})))))
    (is (nil? (observe (assoc (response "owner" row) "topologyFingerprint" "other-fleet"))))))

(deftest fresh-mrf-final-delete-selects-a-live-key-and-its-witnesses
  (let [witness {:node "owner" :id "first" :topology "fleet" :key "live-key"}
        peer-witness (assoc witness :node "peer" :id "second")
        stale (assoc witness :key "already-deleted" :id "third")]
    (with-redefs [aw/held-mrf-snapshot (constantly {:records #{witness peer-witness stale}})]
      (is (= {:key "live-key" :mrf-witnesses #{witness peer-witness}}
             (#'aw/wait-for-held-delete-candidate {} "mrf-fixture" #{"plain-key" "live-key"}))))))

(deftest fresh-mrf-accepts-current-admin-wire-schema
  (let [witness {:node "owner" :id "original" :topology "fleet" :key "deleted"}
        respond (fn [reply]
                  (constantly
                   {:status 200
                    :body (str "{\"pageComplete\":true,\"topologyFingerprint\":\"fleet\",\"nodes\":["
                               "{\"state\":\"ok\",\"nodeId\":\"owner\",\"reply\":" reply "}]}")}))]
    (with-redefs [admin/mrf-responsibilities!
                  (respond (str "{\"snapshot\":{\"responsibilities\":["
                                "{\"status\":\"held_unverified_legacy\",\"bucket\":\"mrf-fixture\","
                                "\"object\":\"deleted\",\"responsibilityId\":\"original\","
                                "\"bucketIncarnationId\":\"current\",\"sourceBucketIncarnationId\":\"current\","
                                "\"poolIndex\":0,\"setIndex\":0}]}}"))
                  admin/mrf-status!
                  (respond "{\"summary\":{\"checkpointReadable\":true,\"activeResponsibilityCount\":0}}")
                  admin/mrf-responsibility!
                  (respond "{\"observation\":{\"contractVersion\":1,\"responsibility\":null}}")]
      (is (= #{witness} (:records (#'aw/held-mrf-snapshot {} "mrf-fixture"))))
      (is (true? (#'aw/mrf-replay-idle? {} 1 "fleet")))
      (is (= :absent (#'aw/held-mrf-witness-status {} witness))))))

(deftest fresh-cluster-mrf-no-legacy-storm-checker-test
  (let [chk (ac/fresh-cluster-mrf-no-legacy-storm-checker)
        deleted {:node "owner" :id "original" :key "deleted"}
        older-lease (assoc deleted :id "another-responsibility")
        good [{:process 0 :type :ok :f :fresh-mrf-delete :value {:mrf-witnesses #{deleted}}}
              {:process 0 :type :ok :f :fresh-mrf-verify
               :value {:admin-unavailable? false
                       :held-unverified-legacy 4
                       :mrf-observation-complete? true
                       :verified-deleted-keys #{"deleted"}
                       :retained-witnesses #{older-lease}
                       :scanner-cycles-completed? true
                       :bkp-quorum-stalled? false
                       :retry-bucket-storm? false}}]]
    (testing "PASS when the witnessed responsibility clears and unrelated held records remain"
      (is (true? (:valid? (checker/check chk nil (mk-history good) {})))))
    (testing ":unknown when admin unavailable or required fields missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [(last good)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in good [1 :value :mrf-observation-complete?] false)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in good [1 :value :verified-deleted-keys] #{})) {})))))
    (testing "FAIL when the exact responsibility is stuck, a key resurfaces, or the scanner stalls"
      (let [retained (assoc-in good [1 :value :retained-witnesses] #{deleted})
            resurrected (assoc-in good [1 :value :resurrected-keys] #{"deleted"})
            stalled (assoc-in good [1 :value :scanner-cycles-completed?] false)
            retry-storm (assoc-in good [1 :value :retry-bucket-storm?] true)]
        (is (= :deleted-mrf-responsibility-still-held
               (-> (checker/check chk nil (mk-history retained) {}) :errors first :type)))
        (is (= :deleted-mrf-key-still-readable
               (-> (checker/check chk nil (mk-history resurrected) {}) :errors first :type)))
        (is (= :scanner-stalled-by-unreadable-usage-bkp
               (-> (checker/check chk nil (mk-history stalled) {}) :errors first :type)))
        (is (= :usage-bkp-retry-bucket-storm
               (-> (checker/check chk nil (mk-history retry-storm) {}) :errors first :type)))))))

;; ---------------------------------------------------------------------------
;; 11. :bulk-delete-windowed-s3c1307 (#9707, #9893, #9892-B4)
;; ---------------------------------------------------------------------------

(deftest bulk-delete-windowed-s3c1307-checker-test
  (let [chk (ac/bulk-delete-windowed-s3c1307-checker)
        mk-slots (fn [k mid]
                   (vec (repeat 16 {:key k :delete-marker? true :delete-marker-version-id mid})))
        base [{:process 0 :type :ok :f :s3c1307-batch-delete
               :value {:bucket "b-en" :batch-size 32 :mode :enabled :latency-ms 1250.4
                       :hot-key "b32-en-hot/k-000" :hot-key-slot-count 16
                       :hot-key-slots (mk-slots "b32-en-hot/k-000" "dm-en-32")
                       :errors [] :overlap-put-503-count 0}}
              {:process 0 :type :ok :f :s3c1307-batch-delete
               :value {:bucket "b-en" :batch-size 128 :mode :enabled :latency-ms 3920.1
                       :hot-key "b128-en-hot/k-000" :hot-key-slot-count 16
                       :hot-key-slots (mk-slots "b128-en-hot/k-000" "dm-en-128")
                       :errors [] :overlap-put-503-count 0}}
              {:process 1 :type :ok :f :s3c1307-batch-delete
               :value {:bucket "b-susp" :batch-size 32 :mode :suspended :latency-ms 980.0
                       :hot-key "b32-susp-hot/k-000" :hot-key-slot-count 16
                       :hot-key-slots (mk-slots "b32-susp-hot/k-000" "null")
                       :errors [] :overlap-put-503-count 0
                       :suspended-older-null-replaced? true
                       :suspended-overlap-null-slot-ok? true
                       :dir-null-pair-ok? true}}
              {:process 1 :type :ok :f :s3c1307-batch-delete
               :value {:bucket "b-susp" :batch-size 128 :mode :suspended :latency-ms 4410.5
                       :hot-key "b128-susp-hot/k-000" :hot-key-slot-count 16
                       :hot-key-slots (mk-slots "b128-susp-hot/k-000" "null")
                       :errors [] :overlap-put-503-count 0
                       :suspended-older-null-replaced? true
                       :suspended-overlap-null-slot-ok? true
                       :dir-null-pair-ok? true}}
              {:process 2 :type :ok :f :s3c1307-multipool-batch
               :value {:pools 2 :latency-ms 1500.0 :unversioned-ok? true :explicit-version-ok? true :errors []}}
              {:process 2 :type :ok :f :s3c1307-overlap-put
               :value {:bucket "b-en" :key "b128-en-hot/k-000" :version-id "v-overlap-1"}}
              {:process 2 :type :ok :f :s3c1307-conditional-pair
               :value {:order :valid-first :key "cond-1" :latency-ms 210.0
                       :deleted [{:key "cond-1"}]
                       :errors [{:key "cond-1" :code "PreconditionFailed"}]
                       :valid-deleted? true :stale-precondition-failed? true}}
              {:process 2 :type :ok :f :s3c1307-conditional-pair
               :value {:order :stale-first :key "cond-2" :latency-ms 220.0
                       :deleted [{:key "cond-2"}]
                       :errors [{:key "cond-2" :code "PreconditionFailed"}]
                       :valid-deleted? true :stale-precondition-failed? true}}
              {:process 3 :type :ok :f :s3c1307-degraded-worm-delete
               :value {:key "s3c-worm-locked-0" :degraded? true :rq 2 :wq 3 :online-drives 2
                       :worm-deleted? false :worm-error-code "AccessDenied"
                       :deleted [] :errors [{:key "s3c-worm-locked-0" :code "AccessDenied"}]}}
              {:process 0 :type :ok :f :s3c1307-final-verify
               :value {:endpoint "http://n1:9000"
                       :top-locks-checked? true
                       :leaked-locks []
                       :worm-checks [{:key "s3c-worm-locked-0" :found? true :sha-ok? true}]
                       :inventories {"b-en" {:versions [{:key "b128-en-hot/k-000" :version-id "v-overlap-1" :latest? true}]
                                             :delete-markers [{:key "b32-en-hot/k-000" :version-id "dm-en-32" :latest? true}
                                                              {:key "b128-en-hot/k-000" :version-id "dm-en-128" :latest? false}]}
                                     "b-susp" {:versions []
                                               :delete-markers [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}
                                                                {:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]}
                                     "b-worm" {:versions [{:key "s3c-worm-locked-0" :version-id "wv1" :latest? true}]
                                               :delete-markers []}}}}
              {:process 1 :type :ok :f :s3c1307-final-verify
               :value {:endpoint "http://n2:9000"
                       :top-locks-checked? true
                       :leaked-locks []
                       :worm-checks [{:key "s3c-worm-locked-0" :found? true :sha-ok? true}]
                       :inventories {"b-en" {:versions [{:key "b128-en-hot/k-000" :version-id "v-overlap-1" :latest? true}]
                                             :delete-markers [{:key "b32-en-hot/k-000" :version-id "dm-en-32" :latest? true}
                                                              {:key "b128-en-hot/k-000" :version-id "dm-en-128" :latest? false}]}
                                     "b-susp" {:versions []
                                               :delete-markers [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}
                                                                {:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]}
                                     "b-worm" {:versions [{:key "s3c-worm-locked-0" :version-id "wv1" :latest? true}]
                                               :delete-markers []}}}}]]
    (testing "PASS when all S3C-1307, conditional, degraded WORM, inventory, and lock invariants hold"
      (let [res (checker/check chk nil (mk-history base) {})]
        (is (true? (:valid? res)))
        (is (= [32 128] (:batch-sizes-verified res)))
        (is (= [:enabled :suspended] (:versioning-modes-verified res)))
        (is (= [:stale-first :valid-first] (:conditional-orders-verified res)))))

    (testing ":unknown when required matrix coverage or /top/locks check is missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= 128 (get-in % [:value :batch-size])) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :suspended (get-in % [:value :mode])) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :stale-first (get-in % [:value :order])) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= :s3c1307-degraded-worm-delete (:f %)) base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [9 :value :top-locks-checked?] false)) {})))))

    (testing "FAIL on deadline >= 10s, overlapping PUT 503, hot-key marker divergence, and missing marker on node"
      (let [slow (assoc-in base [1 :value :latency-ms] 10050.0)
            put-503-emb (assoc-in base [1 :value :overlap-put-503-count] 1)
            put-503-op (conj base {:process 2 :type :fail :f :s3c1307-overlap-put
                                   :value {:key "k" :status 503 :http-503? true}
                                   :error [:indeterminate 503 "ServiceUnavailable" "busy"]})
            slot-count-bad (assoc-in base [0 :value :hot-key-slots] (subvec (mk-slots "b32-en-hot/k-000" "dm-en-32") 0 15))
            marker-diverge (assoc-in base [0 :value :hot-key-slots 7 :delete-marker-version-id] "dm-phantom")
            marker-missing (assoc-in base [10 :value :inventories "b-en" :delete-markers]
                                     [{:key "b32-en-hot/k-000" :version-id "dm-en-32" :latest? true}])]
        (is (= :s3c1307-delete-deadline-exceeded (-> (checker/check chk nil (mk-history slow) {}) :errors first :type)))
        (is (= :s3c1307-overlapping-put-503 (-> (checker/check chk nil (mk-history put-503-emb) {}) :errors first :type)))
        (is (= :s3c1307-overlapping-put-503 (-> (checker/check chk nil (mk-history put-503-op) {}) :errors first :type)))
        (is (= :s3c1307-hot-key-slot-count-mismatch (-> (checker/check chk nil (mk-history slot-count-bad) {}) :errors first :type)))
        (is (= :s3c1307-hot-key-marker-divergence (-> (checker/check chk nil (mk-history marker-diverge) {}) :errors first :type)))
        (is (some #(= :s3c1307-hot-key-marker-missing-on-node (:type %))
                  (:errors (checker/check chk nil (mk-history marker-missing) {}))))))

    (testing "FAIL on Suspended null regressions, conditional pair collapse, degraded WORM masking, divergence, and leaked locks"
      (let [older-null-bad (assoc-in base [2 :value :suspended-older-null-replaced?] false)
            null-slot-bad (assoc-in base [2 :value :suspended-overlap-null-slot-ok?] false)
            dir-null-bad (assoc-in base [2 :value :dir-null-pair-ok?] false)
            cond-collapsed (assoc-in base [7 :value] {:order :stale-first :key "cond-2" :latency-ms 100.0
                                                      :deleted [{:key "cond-2"} {:key "cond-2"}] :errors []
                                                      :valid-deleted? true :stale-precondition-failed? false})
            worm-503 (assoc-in base [8 :value :worm-error-code] "ServiceUnavailable")
            worm-quorum (assoc-in base [8 :value :worm-error-code] "ErasureWriteQuorum")
            worm-deleted (assoc-in base [8 :value :worm-deleted?] true)
            inv-diverge (assoc-in base [10 :value :inventories "b-worm" :versions] [])
            leaked-locks (assoc-in base [9 :value :leaked-locks] [{"resource" "b-en/k" "type" "WRITE"}])]
        (is (= :s3c1307-suspended-older-null-not-replaced (-> (checker/check chk nil (mk-history older-null-bad) {}) :errors first :type)))
        (is (= :s3c1307-suspended-null-data-slot-corrupted (-> (checker/check chk nil (mk-history null-slot-bad) {}) :errors first :type)))
        (is (= :s3c1307-dir-null-pair-failed (-> (checker/check chk nil (mk-history dir-null-bad) {}) :errors first :type)))
        (is (= :s3c1307-conditional-row-precondition-violated (-> (checker/check chk nil (mk-history cond-collapsed) {}) :errors first :type)))
        (is (= :s3c1307-degraded-worm-error-masked (-> (checker/check chk nil (mk-history worm-503) {}) :errors first :type)))
        (is (= :s3c1307-degraded-worm-error-masked (-> (checker/check chk nil (mk-history worm-quorum) {}) :errors first :type)))
        (is (= :s3c1307-worm-deleted-in-batch (-> (checker/check chk nil (mk-history worm-deleted) {}) :errors first :type)))
        (is (= :s3c1307-cross-node-inventory-divergence (-> (checker/check chk nil (mk-history inv-diverge) {}) :errors first :type)))
        (is (= :s3c1307-leaked-locks-after-bulk-delete (-> (checker/check chk nil (mk-history leaked-locks) {}) :errors first :type)))))

    (testing "Suspended hot key overwritten by :s3c1307-overlap-put after or concurrent with delete does not false-positive"
      (let [;; Replace b32-susp-hot/k-000 delete marker with null object data after a subsequent overlap PUT
            susp-after-put
            (-> base
                (assoc-in [5 :value] {:bucket "b-susp" :key "b32-susp-hot/k-000" :version-id "null"})
                (assoc-in [9 :value :inventories "b-susp"]
                          {:versions [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}]
                           :delete-markers [{:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]})
                (assoc-in [10 :value :inventories "b-susp"]
                          {:versions [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}]
                           :delete-markers [{:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]}))
            ;; Concurrent overlap: invoke batch-delete (idx 0), invoke+ok overlap-put (idx 1-2), ok batch-delete (idx 3)
            concurrent-susp
            (let [b32-susp (nth base 2)
                  rest-ops (concat (subvec base 0 2) (subvec base 3 5) (subvec base 6 9)
                                   [(assoc-in (nth base 9) [:value :inventories "b-susp"]
                                              {:versions [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}]
                                               :delete-markers [{:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]})
                                    (assoc-in (nth base 10) [:value :inventories "b-susp"]
                                              {:versions [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}]
                                               :delete-markers [{:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]})])]
              (vec (concat [{:process 1 :type :invoke :f :s3c1307-batch-delete :value {:batch-size 32 :mode :suspended}}
                            {:process 2 :type :invoke :f :s3c1307-overlap-put}
                            {:process 2 :type :ok :f :s3c1307-overlap-put
                             :value {:bucket "b-susp" :key "b32-susp-hot/k-000" :version-id "null"}}
                            b32-susp]
                           rest-ops)))
            ;; Overlap PUT strictly BEFORE batch-delete -> marker MUST still exist
            put-before-batch
            (let [b32-susp (nth base 2)
                  rest-ops (concat (subvec base 0 2) (subvec base 3 5) (subvec base 6 9)
                                   [(assoc-in (nth base 9) [:value :inventories "b-susp"]
                                              {:versions [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}]
                                               :delete-markers [{:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]})
                                    (assoc-in (nth base 10) [:value :inventories "b-susp"]
                                              {:versions [{:key "b32-susp-hot/k-000" :version-id "null" :latest? true}]
                                               :delete-markers [{:key "b128-susp-hot/k-000" :version-id "null" :latest? true}]})])]
              (vec (concat [{:process 2 :type :invoke :f :s3c1307-overlap-put}
                            {:process 2 :type :ok :f :s3c1307-overlap-put
                             :value {:bucket "b-susp" :key "b32-susp-hot/k-000" :version-id "null"}}
                            {:process 1 :type :invoke :f :s3c1307-batch-delete :value {:batch-size 32 :mode :suspended}}
                            b32-susp]
                           rest-ops)))
            ;; Both delete marker AND null object vanished -> MUST still fail
            both-vanished
            (-> susp-after-put
                (assoc-in [9 :value :inventories "b-susp" :versions] [])
                (assoc-in [10 :value :inventories "b-susp" :versions] []))
            ;; Enabled bucket hot key with subsequent overlap PUT still MUST keep its UUID delete marker
            enabled-missing
            (-> base
                (assoc-in [9 :value :inventories "b-en" :delete-markers]
                          [{:key "b32-en-hot/k-000" :version-id "dm-en-32" :latest? true}])
                (assoc-in [10 :value :inventories "b-en" :delete-markers]
                          [{:key "b32-en-hot/k-000" :version-id "dm-en-32" :latest? true}]))]
        (is (true? (:valid? (checker/check chk nil (mk-history susp-after-put) {}))))
        (is (true? (:valid? (checker/check chk nil (mk-history concurrent-susp) {}))))
        (is (some #(= :s3c1307-hot-key-marker-missing-on-node (:type %))
                  (:errors (checker/check chk nil (mk-history put-before-batch) {}))))
        (is (some #(= :s3c1307-hot-key-marker-missing-on-node (:type %))
                  (:errors (checker/check chk nil (mk-history both-vanished) {}))))
        (is (some #(= :s3c1307-hot-key-marker-missing-on-node (:type %))
                  (:errors (checker/check chk nil (mk-history enabled-missing) {}))))))))

(deftest bulk-delete-windowed-s3c1307-client-shape-test
  (testing "BulkDeleteWindowedS3C1307Client mixes lowercase/Uppercase/UTF-8/dir keys, 16x hot rows, dir/+null pair, non-tautological older-null seeding, and 10s deadline"
    (let [wl (aw/bulk-delete-windowed-s3c1307-workload {:bucket "bkt"})
          c (assoc (:client wl) :conn :mock-conn :http :mock-http :endpoint "http://n1:9000")
          captured (atom nil)
          bucket-mode (atom :suspended)
          ver-seq (atom 0)
          older-null-k "b32-suspended-1-older-null/k-0"
          older-null-history (atom [])
          ver-transitions (atom [])]
      (with-redefs [s3/make-client (constantly :mock-c)
                    s3/close-client! (constantly nil)
                    s3/set-bucket-versioning! (fn [_ _ status]
                                                (reset! bucket-mode status)
                                                (swap! ver-transitions conj status)
                                                :ok)
                    s3/put-object! (fn [_ _ k _ & _]
                                     (let [vid (if (= :enabled @bucket-mode)
                                                 (str "uuid-v-" (swap! ver-seq inc))
                                                 "null")]
                                       (when (= k older-null-k)
                                         (swap! older-null-history conj {:kind :version :version-id vid :mode @bucket-mode}))
                                       {:etag "e1" :version-id vid :sha256 (s3/sha256-hex k)}))
                    s3/delete-object! (fn [_ _ k & _]
                                        (let [vid (if (= :enabled @bucket-mode)
                                                    (str "uuid-dm-" (swap! ver-seq inc))
                                                    "null")]
                                          (when (= k older-null-k)
                                            (swap! older-null-history conj {:kind :dm :version-id vid :mode @bucket-mode}))
                                          {:version-id vid :delete-marker? true}))
                    s3/get-object! (fn [_ _ k & _] {:sha256 (s3/sha256-hex k) :etag "e1" :bytes (.getBytes "ok")})
                    s3/list-versions! (fn [_ _ & {:keys [prefix]}]
                                        (if (= prefix older-null-k)
                                          {:versions [{:key older-null-k :version-id "uuid-v-1" :latest? false}]
                                           :delete-markers [{:key older-null-k :version-id "null" :latest? true}]}
                                          {:versions []
                                           :delete-markers [{:key prefix :version-id "null" :latest? true}]}))
                    s3/delete-objects! (fn [_ _ objects & {:keys [timeout-ms]}]
                                         (is (= :suspended @bucket-mode))
                                         (reset! captured {:objects objects :timeout-ms timeout-ms})
                                         {:deleted (mapv (fn [{:keys [key version-id]}]
                                                           {:key key :version-id version-id
                                                            :delete-marker? true
                                                            :delete-marker-version-id "null"})
                                                         objects)
                                          :errors []})]
        (let [op (client/invoke! c {:nodes ["n1"] :s3-port 9000 :pools 2}
                                 {:type :invoke :f :s3c1307-batch-delete
                                  :value {:batch-size 32 :mode :suspended :seq-id 1}})
              objs (:objects @captured)
              ks (map :key objs)]
          (is (= :ok (:type op)))
          (is (= 10000 (:timeout-ms @captured)))
          (is (= [:enabled :suspended] @ver-transitions))
          (is (= [{:kind :version :version-id "null" :mode :suspended}
                  {:kind :dm :version-id "null" :mode :suspended}
                  {:kind :version :version-id "uuid-v-1" :mode :enabled}]
                 @older-null-history))
          (is (= "uuid-v-1" (get-in op [:value :older-null-newer-vid])))
          (is (true? (get-in op [:value :suspended-older-null-replaced?])))
          (is (= 16 (count (filter #(= "b32-suspended-1-hot/k-000" %) ks))))
          (is (some #(str/includes? % "-lower/k-") ks))
          (is (some #(str/includes? % "-Upper/K-") ks))
          (is (some #(str/includes? % "-café/k-") ks))
          (is (some #(str/ends-with? % "/") ks))
          (is (some #(and (= "b32-suspended-1-dir-null/" (:key %)) (nil? (:version-id %))) objs))
          (is (some #(and (= "b32-suspended-1-dir-null/" (:key %)) (= "null" (:version-id %))) objs))))))

  (testing "CLI parses -w bulk-delete-windowed-s3c1307 and -w unversioned-overwrite-recovery cleanly"
    (let [p1 (tools-cli/parse-opts ["-w" "bulk-delete-windowed-s3c1307" "--pools" "2" "--topology" "3x2"] core/cli-opts)
          p2 (tools-cli/parse-opts ["-w" "unversioned-overwrite-recovery" "--topology" "4x1"] core/cli-opts)
          bad (tools-cli/parse-opts ["-w" "nonexistent-workload"] core/cli-opts)]
      (is (empty? (:errors p1)))
      (is (= :bulk-delete-windowed-s3c1307 (get-in p1 [:options :workload])))
      (is (= 2 (get-in p1 [:options :pools])))
      (is (empty? (:errors p2)))
      (is (= :unversioned-overwrite-recovery (get-in p2 [:options :workload])))
      (is (seq (:errors bad)))
      (is (str/includes? (first (:errors bad)) "bulk-delete-windowed-s3c1307"))
      (is (str/includes? (first (:errors bad)) "unversioned-overwrite-recovery"))))

  (testing "BulkDeleteWindowedS3C1307Client sends duplicate [valid If-Match, stale If-Match] in both orders"
    (let [wl (aw/bulk-delete-windowed-s3c1307-workload {:bucket "bkt"})
          c (assoc (:client wl) :conn :mock-conn :http :mock-http :endpoint "http://n1:9000")
          sent-rows (atom [])]
      (with-redefs [s3/put-object! (fn [_ _ _ body & _] {:etag "valid-etag-1" :sha256 (s3/sha256-hex body)})
                    s3/head-object! (fn [_ _ _ & _] {:etag "valid-etag-1" :content-length 24 :last-modified 1700000000000})
                    s3/delete-objects! (fn [_ _ objs & {:keys [timeout-ms]}]
                                         (swap! sent-rows conj {:objs objs :timeout-ms timeout-ms})
                                         {:deleted [{:key (:key (first objs))}]
                                          :errors [{:key (:key (first objs)) :code "PreconditionFailed"}]})]
        (let [op1 (client/invoke! c {:nodes ["n1"] :s3-port 9000}
                                  {:type :invoke :f :s3c1307-conditional-pair :value {:order :valid-first :seq-id 1}})
              op2 (client/invoke! c {:nodes ["n1"] :s3-port 9000}
                                  {:type :invoke :f :s3c1307-conditional-pair :value {:order :stale-first :seq-id 2}})]
          (is (= :ok (:type op1)))
          (is (= :ok (:type op2)))
          (is (true? (get-in op1 [:value :valid-deleted?])))
          (is (true? (get-in op1 [:value :stale-precondition-failed?])))
          (is (= "\"valid-etag-1\"" (get-in @sent-rows [0 :objs 0 :if-match])))
          (is (= "\"00000000000000000000000000000000\"" (get-in @sent-rows [0 :objs 1 :if-match])))
          (is (= "\"00000000000000000000000000000000\"" (get-in @sent-rows [1 :objs 0 :if-match])))
          (is (= "\"valid-etag-1\"" (get-in @sent-rows [1 :objs 1 :if-match])))
          (is (= 24 (get-in @sent-rows [1 :objs 1 :if-match-size])))
          (is (= 1700000000000 (get-in @sent-rows [1 :objs 1 :if-match-last-modified-time])))))))

  (testing "RollingUpgradeClient :upgrade-overwrite-and-tag populates GET/HEAD :tag-count and final tagged-objects"
    (let [wl (aw/rolling-upgrade-rollback-workload {:bucket "upg-bkt"})
          c (assoc (:client wl) :conn :mock-conn :http :mock-http :endpoint "http://n1:9000")
          store (atom {})]
      (with-redefs [s3/put-object! (fn [_ _ k body & _]
                                     (let [sha (s3/sha256-hex body)]
                                       (swap! store assoc-in [k :sha256] sha)
                                       {:sha256 sha :etag "e2"}))
                    s3/put-object-tagging! (fn [_ _ k tags & _]
                                             (swap! store assoc-in [k :tags] tags)
                                             :ok)
                    s3/get-object! (fn [_ _ k & _]
                                     (let [{:keys [sha256 tags]} (get @store k)]
                                       {:sha256 sha256 :etag "e2" :bytes (.getBytes "v2") :tag-count (count tags)}))
                    s3/head-object! (fn [_ _ k & _]
                                      {:etag "e2" :tag-count (count (get-in @store [k :tags]))})
                    s3/get-object-tagging! (fn [_ _ k & _] (get-in @store [k :tags]))
                    admin/health-cluster! (constantly {:status 200 :body ""})]
        (let [probe (client/invoke! c {:s3-port 9000}
                                    {:type :invoke :f :upgrade-overwrite-and-tag
                                     :value {:key "upg-ovr-tag-0" :body-v1 "v1" :body-v2 "v2"
                                             :tags {"upgrade-gen" "1" "audit" "pr9892"}}})
              final (client/invoke! c {:s3-port 9000} {:type :invoke :f :upgrade-final-verify})]
          (is (= :ok (:type probe)))
          (is (false? (get-in probe [:value :stale-rollback?])))
          (is (= 2 (get-in probe [:value :get-tag-count])))
          (is (= 2 (get-in probe [:value :head-tag-count])))
          (is (= 2 (get-in final [:value :tagged-objects "upg-ovr-tag-0" :get-tag-count])))
          (is (= 2 (get-in final [:value :tagged-objects "upg-ovr-tag-0" :head-tag-count]))))))))

(deftest poll-leaked-locks-and-s3c1307-harness-fixes-test
  (testing "admin/poll-leaked-locks! clears transient elapsed_secs < 2 locks and catches genuinely leaked locks"
    (let [calls (atom 0)]
      (with-redefs [admin/get-top-locks!
                    (fn [_]
                      (let [n (swap! calls inc)]
                        (if (= n 1)
                          {:status 200
                           :body "{\"locks\":[{\"resource\":\"b-en/k-0\",\"type\":\"WRITE\",\"elapsed_secs\":0,\"ttl_secs\":29,\"version\":\"rustfs:delete-transaction:1:0\"}]}"}
                          {:status 200 :body "{\"locks\":[]}"})))]
        (let [res (admin/poll-leaked-locks! {:http :mock :endpoint "http://n1:9000"
                                             :access-key "a" :secret-key "s"
                                             :bucket-prefixes ["b-en"]
                                             :max-attempts 5 :poll-ms 1 :filter-lock-types? true})]
          (is (true? (:checked? res)))
          (is (empty? (:leaked res)))
          (is (= 2 @calls)))))

    (let [calls (atom 0)]
      (with-redefs [admin/get-top-locks!
                    (fn [_]
                      (let [n (swap! calls inc)]
                        {:status 200
                         :body (format "{\"locks\":[{\"resource\":\"b-en/leaked\",\"type\":\"WRITE\",\"elapsed_secs\":%d}]}"
                                       (dec n))}))]
        (let [res (admin/poll-leaked-locks! {:http :mock :endpoint "http://n1:9000"
                                             :access-key "a" :secret-key "s"
                                             :bucket-prefixes ["b-en"]
                                             :max-attempts 6 :poll-ms 1 :filter-lock-types? true})]
          (is (true? (:checked? res)))
          (is (= 1 (count (:leaked res))))
          (is (= 2 @calls)))))

    (testing "rotating 0s background scanner/heal locks with distinct identities return [] (not leaked)"
      (let [calls (atom 0)]
        (with-redefs [admin/get-top-locks!
                      (fn [_]
                        (let [n (swap! calls inc)]
                          {:status 200
                           :body (format "{\"locks\":[{\"resource\":\"b-en/b128-enabled-%d\",\"type\":\"READ\",\"version\":null,\"owner\":\"n1:9000\",\"since\":\"2026-12-05T17:12:1%d.100Z\",\"elapsed_secs\":0,\"ttl_secs\":29}]}"
                                         (+ 120 n) n)}))]
          (let [res (admin/poll-leaked-locks! {:http :mock :endpoint "http://n1:9000"
                                               :access-key "a" :secret-key "s"
                                               :bucket-prefixes ["b-en"]
                                               :max-attempts 6 :poll-ms 1 :filter-lock-types? true})]
            (is (true? (:checked? res)))
            (is (empty? (:leaked res)))
            (is (= 3 @calls))))))

    (testing "same resource re-acquired transiently with a fresh since timestamp is not flagged as leaked"
      (let [calls (atom 0)]
        (with-redefs [admin/get-top-locks!
                      (fn [_]
                        (let [n (swap! calls inc)]
                          {:status 200
                           :body (format "{\"locks\":[{\"resource\":\"b-en/hot-key\",\"type\":\"WRITE\",\"version\":\"rustfs:delete-transaction:0:0\",\"owner\":\"n1:9000\",\"since\":\"2026-12-05T17:12:1%d.050Z\",\"elapsed_secs\":0,\"ttl_secs\":29}]}"
                                         n)}))]
          (let [res (admin/poll-leaked-locks! {:http :mock :endpoint "http://n1:9000"
                                               :access-key "a" :secret-key "s"
                                               :bucket-prefixes ["b-en"]
                                               :max-attempts 6 :poll-ms 1 :filter-lock-types? true})]
            (is (true? (:checked? res)))
            (is (empty? (:leaked res)))
            (is (= 3 @calls))))))

    (testing "identical (resource, type, version, owner, since) persisting across 2 polls is flagged even at elapsed_secs 1"
      (let [calls (atom 0)]
        (with-redefs [admin/get-top-locks!
                      (fn [_]
                        (let [n (swap! calls inc)]
                          {:status 200
                           :body (format "{\"locks\":[{\"resource\":\"b-en/stuck\",\"type\":\"WRITE\",\"version\":\"rustfs:delete-transaction:0:0\",\"owner\":\"n2:9000\",\"since\":\"2026-12-05T17:12:10.000Z\",\"elapsed_secs\":%d,\"ttl_secs\":29}]}"
                                         (dec n))}))]
          (let [res (admin/poll-leaked-locks! {:http :mock :endpoint "http://n1:9000"
                                               :access-key "a" :secret-key "s"
                                               :bucket-prefixes ["b-en"]
                                               :max-attempts 6 :poll-ms 1 :filter-lock-types? true})]
            (is (true? (:checked? res)))
            (is (= 1 (count (:leaked res))))
            (is (= "b-en/stuck" (get (first (:leaked res)) "resource")))
            (is (= 2 @calls))))))

    (testing "aged lock (elapsed_secs >= 2) on final poll is flagged as leaked even if since changed"
      (let [calls (atom 0)]
        (with-redefs [admin/get-top-locks!
                      (fn [_]
                        (let [n (swap! calls inc)]
                          {:status 200
                           :body (format "{\"locks\":[{\"resource\":\"b-en/aged-%d\",\"type\":\"WRITE\",\"owner\":\"n1:9000\",\"since\":\"2026-12-05T17:12:0%d.000Z\",\"elapsed_secs\":3,\"ttl_secs\":26}]}"
                                         n n)}))]
          (let [res (admin/poll-leaked-locks! {:http :mock :endpoint "http://n1:9000"
                                               :access-key "a" :secret-key "s"
                                               :bucket-prefixes ["b-en"]
                                               :max-attempts 3 :poll-ms 1 :filter-lock-types? true})]
            (is (true? (:checked? res)))
            (is (= 1 (count (:leaked res))))
            (is (= 3 @calls))))))

    (let [calls (atom 0)]
      (with-redefs [admin/get-top-locks!
                    (fn [_]
                      (if (= 1 (swap! calls inc))
                        (throw (IOException. "Connection reset"))
                        {:status 200 :body "{\"locks\":[]}"}))]
        (let [res (admin/poll-leaked-locks! {:http :mock :endpoint "http://n1:9000"
                                             :access-key "a" :secret-key "s"
                                             :bucket-prefixes ["b-en"]
                                             :max-attempts 5 :poll-ms 1})]
          (is (true? (:checked? res)))
          (is (empty? (:leaked res)))
          (is (= 2 @calls))))))

  (testing ":s3c1307-final-verify retries transient keep-alive SdkClientException after restart"
    (let [wl (aw/bulk-delete-windowed-s3c1307-workload {:bucket "bkt"})
          c (assoc (:client wl) :conn :mock-conn :http :mock-http :endpoint "http://n1:9000")
          list-calls (atom 0)]
      (with-redefs [s3/list-versions!
                    (fn [_ _ & _]
                      (if (<= (swap! list-calls inc) 2)
                        (throw (.build (doto (SdkClientException/builder)
                                         (.message "Unable to execute HTTP request: n1:9000 failed to respond"))))
                        {:versions [] :delete-markers []}))
                    admin/get-top-locks! (constantly {:status 200 :body "{\"locks\":[]}"})]
        (let [op (client/invoke! c {:nodes ["n1"] :s3-port 9000}
                                 {:type :invoke :f :s3c1307-final-verify})]
          (is (= :ok (:type op)))
          (is (true? (get-in op [:value :top-locks-checked?])))
          (is (>= @list-calls 5))))))

  (testing ":s3c1307-degraded-worm-delete runs isolated in :final-generator before :s3c1307-restart-barrier"
    (let [opts {:workload :bulk-delete-windowed-s3c1307 :topology :3x2 :host-template "n%d" :pools 1
                :nodes ["n1" "n2" "n3"] :concurrency 3 :rate 100 :time-limit 1 :faults #{} :bucket "bkt"
                :s3-port 9000 :access-key "k" :secret-key "s"}
          test (core/rustfs-test opts)
          complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 10000000)))
          events (gtest/simulate test (gen/context test) (:generator test) complete)
          invokes (vec (gtest/invocations events))
          worm-idx (first (keep-indexed (fn [i op] (when (= :s3c1307-degraded-worm-delete (:f op)) i)) invokes))
          restart-idx (first (keep-indexed (fn [i op] (when (= :s3c1307-restart-barrier (:f op)) i)) invokes))
          final-idx (first (keep-indexed (fn [i op] (when (= :s3c1307-final-verify (:f op)) i)) invokes))
          worm-events (filter #(= :s3c1307-degraded-worm-delete (:f %)) events)
          worm-start (:time (first (filter #(= :invoke (:type %)) worm-events)))
          worm-end (:time (first (filter #(= :ok (:type %)) worm-events)))
          overlapping-ops (filter (fn [op]
                                    (and (not= :s3c1307-degraded-worm-delete (:f op))
                                         (= :invoke (:type op))
                                         (>= (:time op) worm-start)
                                         (< (:time op) worm-end)))
                                  events)]
      (is (= 1 (count (filter #(= :s3c1307-degraded-worm-delete (:f %)) invokes))))
      (is (number? worm-idx))
      (is (number? restart-idx))
      (is (number? final-idx))
      (is (< worm-idx restart-idx final-idx))
      (is (empty? overlapping-ops)))))

(deftest s3c1307-suspended-older-null-non-tautological-test
  (let [older-null-k "b32-suspended-9-older-null/k-0"
        run-with-lv (fn [lv-resp & {:keys [enabled-vid] :or {enabled-vid "uuid-v-1"}}]
                      (let [wl (aw/bulk-delete-windowed-s3c1307-workload {:bucket "bkt"})
                            c (assoc (:client wl) :conn :mock-conn :http :mock-http :endpoint "http://n1:9000")
                            mode-a (atom :suspended)]
                        (with-redefs [s3/make-client (constantly :mock-c)
                                      s3/close-client! (constantly nil)
                                      s3/set-bucket-versioning! (fn [_ _ status] (reset! mode-a status) :ok)
                                      s3/put-object! (fn [_ _ k _ & _]
                                                       {:etag "e1"
                                                        :version-id (if (= :enabled @mode-a) enabled-vid "null")
                                                        :sha256 (s3/sha256-hex k)})
                                      s3/delete-object! (fn [_ _ _ & _] {:version-id "null" :delete-marker? true})
                                      s3/get-object! (fn [_ _ k & _] {:sha256 (s3/sha256-hex k) :etag "e1" :bytes (.getBytes "ok")})
                                      s3/list-versions! (fn [_ _ & _] lv-resp)
                                      s3/delete-objects! (fn [_ _ objects & _]
                                                           {:deleted (mapv #(assoc % :delete-marker? true :delete-marker-version-id "null") objects)
                                                            :errors []})]
                          (client/invoke! c {:nodes ["n1"] :s3-port 9000 :pools 1}
                                          {:type :invoke :f :s3c1307-batch-delete
                                           :value {:batch-size 32 :mode :suspended :seq-id 9}}))))]
    (testing "older-null-ok? fails closed when UUID version remains latest, duplicate DMs remain, UUID version vanished, or seeding failed to create UUID"
      ;; 1. Newer UUID version stayed latest? true (delete did not demote it)
      (is (false? (get-in (run-with-lv {:versions [{:key older-null-k :version-id "uuid-v-1" :latest? true}]
                                        :delete-markers [{:key older-null-k :version-id "null" :latest? false}]})
                          [:value :suspended-older-null-replaced?])))
      ;; 2. Duplicate null delete marker left behind
      (is (false? (get-in (run-with-lv {:versions [{:key older-null-k :version-id "uuid-v-1" :latest? false}]
                                        :delete-markers [{:key older-null-k :version-id "null" :latest? false}
                                                         {:key older-null-k :version-id "null" :latest? true}]})
                          [:value :suspended-older-null-replaced?])))
      ;; 3. Newer UUID version accidentally purged instead of retained as non-latest
      (is (false? (get-in (run-with-lv {:versions []
                                        :delete-markers [{:key older-null-k :version-id "null" :latest? true}]})
                          [:value :suspended-older-null-replaced?])))
      ;; 4. Versioning toggle failed to produce a UUID version (stuck in "null")
      (is (false? (get-in (run-with-lv {:versions [{:key older-null-k :version-id "null" :latest? false}]
                                        :delete-markers [{:key older-null-k :version-id "null" :latest? true}]}
                                       :enabled-vid "null")
                          [:value :suspended-older-null-replaced?])))))

  (testing "ReentrantReadWriteLock prevents :s3c1307-overlap-put on susp-bkt from ever observing :enabled versioning"
    (let [wl (aw/bulk-delete-windowed-s3c1307-workload {:bucket "bkt"})
          base-client (:client wl)
          susp-bkt "bkt-s3c-susp"
          _ (swap! (:state base-client) assoc
                   :en-bucket "bkt-s3c-en"
                   :susp-bucket susp-bkt
                   :hot-targets #{[susp-bkt "b32-suspended-1-hot/k-000"]}
                   :tail-targets #{})
          c1 (assoc base-client :conn :c1 :http :h1 :endpoint "http://n1:9000")
          c2 (assoc base-client :conn :c2 :http :h2 :endpoint "http://n1:9000")
          susp-mode (atom :suspended)
          overlap-saw-enabled? (atom false)]
      (with-redefs [s3/make-client (constantly :mock-c)
                    s3/close-client! (constantly nil)
                    s3/set-bucket-versioning! (fn [_ b status]
                                                (when (= b susp-bkt)
                                                  (when (= :enabled status)
                                                    (Thread/sleep 15))
                                                  (reset! susp-mode status))
                                                :ok)
                    s3/put-object! (fn [conn b k _ & _]
                                     (when (and (= conn :c2) (= b susp-bkt) (= :enabled @susp-mode))
                                       (reset! overlap-saw-enabled? true))
                                     {:etag "e1"
                                      :version-id (if (= :enabled @susp-mode) "uuid-seed" "null")
                                      :sha256 (s3/sha256-hex k)})
                    s3/delete-object! (fn [_ _ _ & _] {:version-id "null" :delete-marker? true})
                    s3/get-object! (fn [_ _ k & _] {:sha256 (s3/sha256-hex k) :etag "e1" :bytes (.getBytes "ok")})
                    s3/list-versions! (fn [_ _ & {:keys [prefix]}]
                                        {:versions [{:key prefix :version-id "uuid-seed" :latest? false}]
                                         :delete-markers [{:key prefix :version-id "null" :latest? true}]})
                    s3/delete-objects! (fn [_ _ objects & _]
                                         {:deleted (mapv #(assoc % :delete-marker? true :delete-marker-version-id "null") objects)
                                          :errors []})]
        (let [f1 (future
                   (dotimes [i 4]
                     (client/invoke! c1 {:nodes ["n1"] :s3-port 9000 :pools 1}
                                     {:type :invoke :f :s3c1307-batch-delete
                                      :value {:batch-size 32 :mode :suspended :seq-id (+ 20 i)}})))
              f2 (future
                   (dotimes [_ 20]
                     (client/invoke! c2 {:nodes ["n1"] :s3-port 9000 :pools 1}
                                     {:type :invoke :f :s3c1307-overlap-put})))]
          @f1
          @f2
          (is (false? @overlap-saw-enabled?)))))))

(deftest rolling-upgrade-per-key-lock-serialization-test
  (testing "RollingUpgradeClient serializes put -> put-tagging -> get/head/get-tagging -> state per key"
    (let [wl (aw/rolling-upgrade-rollback-workload {:bucket "upg-bkt"})
          base-client (:client wl)
          c1 (assoc base-client :conn :c1 :http :h1 :endpoint "http://n1:9000")
          c2 (assoc base-client :conn :c2 :http :h2 :endpoint "http://n2:9000")
          store (atom {})]
      (with-redefs [s3/put-object! (fn [_ _ k body & _]
                                     (Thread/sleep 2)
                                     (let [sha (s3/sha256-hex body)]
                                       (swap! store assoc-in [k :sha256] sha)
                                       {:sha256 sha :etag "e"}))
                    s3/put-object-tagging! (fn [_ _ k tags & _]
                                             (Thread/sleep 2)
                                             (swap! store assoc-in [k :tags] tags)
                                             :ok)
                    s3/get-object! (fn [_ _ k & _]
                                     (Thread/sleep 2)
                                     (let [{:keys [sha256 tags]} (get @store k)]
                                       {:sha256 sha256 :etag "e" :bytes (.getBytes "ok") :tag-count (count tags)}))
                    s3/head-object! (fn [_ _ k & _]
                                      {:etag "e" :tag-count (count (get-in @store [k :tags]))})
                    s3/get-object-tagging! (fn [_ _ k & _] (get-in @store [k :tags]))
                    admin/health-cluster! (constantly {:status 200 :body ""})]
        (let [run-worker (fn [client worker-id]
                           (future
                             (mapv (fn [i]
                                     (let [tags (if (zero? (mod i 2))
                                                  {"w" (str worker-id) "i" (str i)}
                                                  {"w" (str worker-id) "i" (str i) "extra" "3"})]
                                       (client/invoke! client {:s3-port 9000}
                                                       {:type :invoke :f :upgrade-overwrite-and-tag
                                                        :value {:key "upg-ovr-tag-0"
                                                                :body-v1 (str "v1-" worker-id "-" i)
                                                                :body-v2 (str "v2-" worker-id "-" i)
                                                                :tags tags}})))
                                   (range 10))))
              r1 @(run-worker c1 1)
              r2 @(run-worker c2 2)
              all-ops (concat r1 r2)
              final (client/invoke! c1 {:s3-port 9000} {:type :invoke :f :upgrade-final-verify})]
          (is (= 20 (count all-ops)))
          (doseq [op all-ops]
            (let [v (:value op)]
              (is (= :ok (:type op)))
              (is (false? (:stale-rollback? v)))
              (is (= (:expected-sha256 v) (:actual-sha256 v)))
              (is (= (:expected-tag-count v) (:get-tag-count v)))
              (is (= (:expected-tag-count v) (:head-tag-count v)))
              (is (= (:expected-tags v) (:actual-tags v)))))
          (is (= (get-in @store ["upg-ovr-tag-0" :sha256])
                 (get-in final [:value :tagged-objects "upg-ovr-tag-0" :sha256])))
          (is (= (get-in @store ["upg-ovr-tag-0" :tags])
                 (get-in final [:value :tagged-objects "upg-ovr-tag-0" :actual-tags])))))))

  (testing "RollingUpgradeClient per-key lock does not serialize distinct keys"
    (let [wl (aw/rolling-upgrade-rollback-workload {:bucket "upg-bkt"})
          base-client (:client wl)
          c1 (assoc base-client :conn :c1 :http :h1 :endpoint "http://n1:9000")
          c2 (assoc base-client :conn :c2 :http :h2 :endpoint "http://n2:9000")
          both-entered (CountDownLatch. 2)
          entered-concurrently? (atom false)
          store (atom {})]
      (with-redefs [s3/put-object! (fn [_ _ k body & _]
                                     (.countDown both-entered)
                                     (when (.await both-entered 500 TimeUnit/MILLISECONDS)
                                       (reset! entered-concurrently? true))
                                     (let [sha (s3/sha256-hex body)]
                                       (swap! store assoc-in [k :sha256] sha)
                                       {:sha256 sha :etag "e"}))
                    s3/put-object-tagging! (fn [_ _ k tags & _] (swap! store assoc-in [k :tags] tags) :ok)
                    s3/get-object! (fn [_ _ k & _]
                                     (let [{:keys [sha256 tags]} (get @store k)]
                                       {:sha256 sha256 :etag "e" :bytes (.getBytes "ok") :tag-count (count tags)}))
                    s3/head-object! (fn [_ _ k & _] {:etag "e" :tag-count (count (get-in @store [k :tags]))})
                    s3/get-object-tagging! (fn [_ _ k & _] (get-in @store [k :tags]))]
        (let [f1 (future (client/invoke! c1 {:s3-port 9000}
                                         {:type :invoke :f :upgrade-overwrite-and-tag
                                          :value {:key "upg-ovr-tag-0" :body-v1 "a1" :body-v2 "a2" :tags {"k" "0"}}}))
              f2 (future (client/invoke! c2 {:s3-port 9000}
                                         {:type :invoke :f :upgrade-overwrite-and-tag
                                          :value {:key "upg-ovr-tag-1" :body-v1 "b1" :body-v2 "b2" :tags {"k" "1"}}}))]
          (is (= :ok (:type @f1)))
          (is (= :ok (:type @f2)))
          (is (true? @entered-concurrently?)))))))

;; ---------------------------------------------------------------------------
;; 12. :delete-legacy-ambiguous-mrf (#9669)
;; ---------------------------------------------------------------------------

(deftest delete-legacy-ambiguous-mrf-checker-test
  (let [chk (ac/delete-legacy-ambiguous-mrf-checker)
        resp-entry {:status "blocked_delete_legacy_ambiguous"
                    :bucket "bkt-9669"
                    :object "legacy-key"
                    :version-id "null"
                    :incarnation "inc-001"
                    :pool-index 0
                    :set-index 0}
        repair-op {:bucket "bkt-9669"
                   :object "legacy-key"
                   :version-id "null"
                   :result "failed"}
        sched-evt {:state "blocked_delete_legacy_ambiguous"
                   :bucket "bkt-9669"
                   :object "legacy-key"
                   :version-id "null"}
        good [{:process 0 :type :ok :f :legacy-ambiguous-mrf-observe
               :value {:bucket "bkt-9669"
                       :object "legacy-key"
                       :version-id "null"
                       :admin-unavailable? false
                       :backup-preserved? true
                       :tx-a-receipts-preserved? true
                       :responsibilities [resp-entry]
                       :failed-tasks 1
                       :heal-repair-ops [repair-op]
                       :scheduler-events [sched-evt]}}
              {:process 0 :type :fail :f :legacy-ambiguous-accept-risk
               :value {:bucket "bkt-9669" :object "legacy-key" :accepted? false}}
              {:process 0 :type :ok :f :legacy-ambiguous-recheck
               :value {:bucket "bkt-9669"
                       :object "legacy-key"
                       :residue-resolved? true
                       :recheck-ok? true
                       :responsibility-cleared? true
                       :responsibilities-after []}}]]

    (testing "PASS on valid blocked_delete_legacy_ambiguous history with bounded tasks, keyed repair, rejected risk, and recheck convergence"
      (let [res (checker/check chk nil (mk-history good) {})]
        (is (true? (:valid? res)))
        (is (empty? (:errors res)))))

    (testing "FAIL-SAFE :unknown when observations, risk acceptance probe, or recheck convergence are missing"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history []) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (subvec good 0 1)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (subvec good 0 2)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in good [0 :value :admin-unavailable?] true)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (update-in good [0 :value] dissoc :failed-tasks)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in good [0 :value :responsibilities] {:bad :map})) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in good [0 :value :heal-repair-ops] {:bad :map})) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in good [0 :value :scheduler-events] {:bad :map})) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in good [2 :value :residue-resolved?] false)) {})))))

    (testing "FAIL on :info/:fail observe ops, missing :version-id, or version-id mismatch on repair/scheduler events"
      (let [observe-fail (assoc-in good [0 :type] :fail)
            observe-info (assoc-in good [0 :type] :info)
            missing-obs-vid (update-in good [0 :value] dissoc :version-id)
            repair-vid-mismatch (assoc-in good [0 :value :heal-repair-ops 0 :version-id] "v-other")
            sched-vid-mismatch (assoc-in good [0 :value :scheduler-events 0 :version-id] "v-other")
            sched-vid-missing (update-in good [0 :value :scheduler-events 0] dissoc :version-id)]
        (is (= :legacy-ambiguous-mrf-observe-failed
               (-> (checker/check chk nil (mk-history observe-fail) {}) :errors first :type)))
        (is (= :legacy-ambiguous-mrf-observe-failed
               (-> (checker/check chk nil (mk-history observe-info) {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil (mk-history missing-obs-vid) {}))))
        (is (= :missing-keyed-heal-storage-repair-op
               (-> (checker/check chk nil (mk-history repair-vid-mismatch) {}) :errors first :type)))
        (is (= :scheduler-event-version-mismatch
               (-> (checker/check chk nil (mk-history sched-vid-mismatch) {}) :errors first :type)))
        (is (= :scheduler-event-missing-identity
               (-> (checker/check chk nil (mk-history sched-vid-missing) {}) :errors first :type)))))

    (testing "FAIL on :legacy-ambiguous-accept-risk timeouts (:info), :ok, missing (false? :accepted?), or target mismatch"
      (let [risk-info (assoc good 1 {:process 0 :type :info :f :legacy-ambiguous-accept-risk
                                     :value {:bucket "bkt-9669" :object "legacy-key"}
                                     :error [:indeterminate :timeout]})
            risk-ok-false (assoc good 1 {:process 0 :type :ok :f :legacy-ambiguous-accept-risk
                                         :value {:bucket "bkt-9669" :object "legacy-key" :accepted? false}})
            risk-fail-omitted (assoc good 1 {:process 0 :type :fail :f :legacy-ambiguous-accept-risk
                                             :value {:bucket "bkt-9669" :object "legacy-key"}})
            risk-fail-nil (assoc good 1 {:process 0 :type :fail :f :legacy-ambiguous-accept-risk
                                         :value {:bucket "bkt-9669" :object "legacy-key" :accepted? nil}})
            risk-wrong-target (assoc good 1 {:process 0 :type :fail :f :legacy-ambiguous-accept-risk
                                             :value {:bucket "other-bkt" :object "other-key" :accepted? false}})
            risk-wrong-vid (assoc good 1 {:process 0 :type :fail :f :legacy-ambiguous-accept-risk
                                          :value {:bucket "bkt-9669" :object "legacy-key" :version-id "v-wrong" :accepted? false}})]
        (is (= :accept-risk-indeterminate-or-timeout
               (-> (checker/check chk nil (mk-history risk-info) {}) :errors first :type)))
        (is (= :blocked-delete-legacy-ambiguous-risk-accepted
               (-> (checker/check chk nil (mk-history risk-ok-false) {}) :errors first :type)))
        (is (= :accept-risk-missing-explicit-rejection
               (-> (checker/check chk nil (mk-history risk-fail-omitted) {}) :errors first :type)))
        (is (= :accept-risk-missing-explicit-rejection
               (-> (checker/check chk nil (mk-history risk-fail-nil) {}) :errors first :type)))
        (is (= :accept-risk-target-mismatch
               (-> (checker/check chk nil (mk-history risk-wrong-target) {}) :errors first :type)))
        (is (= :accept-risk-target-mismatch
               (-> (checker/check chk nil (mk-history risk-wrong-vid) {}) :errors first :type)))))

    (testing "FAIL on :legacy-ambiguous-recheck :fail/:info, omitted :recheck-ok?/:responsibilities-after, or target mismatch"
      (let [recheck-fail (assoc-in good [2 :type] :fail)
            recheck-info (assoc-in good [2 :type] :info)
            recheck-nil-ok (update-in good [2 :value] dissoc :recheck-ok?)
            recheck-nil-resps (update-in good [2 :value] dissoc :responsibilities-after)
            recheck-nonseq-resps (assoc-in good [2 :value :responsibilities-after] {:bad :map})
            recheck-wrong-target (assoc-in good [2 :value :object] "unrelated-key")
            recheck-unrelated-kept (assoc-in good [2 :value :responsibilities-after]
                                             [(assoc resp-entry :bucket "other-bkt" :object "other-key")])]
        (is (= :legacy-ambiguous-recheck-failed
               (-> (checker/check chk nil (mk-history recheck-fail) {}) :errors first :type)))
        (is (= :legacy-ambiguous-recheck-failed
               (-> (checker/check chk nil (mk-history recheck-info) {}) :errors first :type)))
        (is (= :legacy-ambiguous-recheck-failed
               (-> (checker/check chk nil (mk-history recheck-nil-ok) {}) :errors first :type)))
        (is (= :recheck-missing-responsibilities-after
               (-> (checker/check chk nil (mk-history recheck-nil-resps) {}) :errors first :type)))
        (is (= :recheck-missing-responsibilities-after
               (-> (checker/check chk nil (mk-history recheck-nonseq-resps) {}) :errors first :type)))
        (is (= :recheck-target-mismatch
               (-> (checker/check chk nil (mk-history recheck-wrong-target) {}) :errors first :type)))
        (is (true? (:valid? (checker/check chk nil (mk-history recheck-unrelated-kept) {}))))))

    (testing "FAIL on unparked active MRF loop (failed_tasks > 1), missing/unkeyed/duplicate repair op, premature backup deletion, and accepted risk"
      (let [unparked-loop (-> good
                              (assoc-in [0 :value :responsibilities 0 :status] "active")
                              (assoc-in [0 :value :failed-tasks] 4))
            missing-repair (assoc-in good [0 :value :heal-repair-ops] [])
            unkeyed-repair (assoc-in good [0 :value :heal-repair-ops] [{:result "failed"}])
            dup-repair (assoc-in good [0 :value :heal-repair-ops] [repair-op repair-op])
            premature-bkp-del (assoc-in good [0 :value :backup-preserved?] false)
            lost-txa-receipts (assoc-in good [0 :value :tx-a-receipts-preserved?] false)
            accepted-risk (assoc good 1 {:process 0 :type :ok :f :legacy-ambiguous-accept-risk
                                         :value {:bucket "bkt-9669" :object "legacy-key" :accepted? true}})
            missing-identity (update-in good [0 :value :responsibilities 0] dissoc :incarnation)
            dup-sched (assoc-in good [0 :value :scheduler-events] [sched-evt sched-evt])
            not-cleared (assoc-in good [2 :value] {:bucket "bkt-9669"
                                                   :object "legacy-key"
                                                   :residue-resolved? true
                                                   :recheck-ok? true
                                                   :responsibility-cleared? false
                                                   :responsibilities-after [resp-entry]})]
        (let [loop-errs (set (map :type (:errors (checker/check chk nil (mk-history unparked-loop) {}))))]
          (is (contains? loop-errs :mrf-responsibility-not-parked))
          (is (contains? loop-errs :mrf-unbounded-task-readmission)))
        (is (= :missing-keyed-heal-storage-repair-op
               (-> (checker/check chk nil (mk-history missing-repair) {}) :errors first :type)))
        (is (some #(= :unkeyed-heal-storage-repair-op (:type %))
                  (:errors (checker/check chk nil (mk-history unkeyed-repair) {}))))
        (is (= :duplicate-heal-storage-repair-op
               (-> (checker/check chk nil (mk-history dup-repair) {}) :errors first :type)))
        (is (= :legacy-ambiguous-backup-deleted-prematurely
               (-> (checker/check chk nil (mk-history premature-bkp-del) {}) :errors first :type)))
        (is (= :tx-a-delete-receipts-lost
               (-> (checker/check chk nil (mk-history lost-txa-receipts) {}) :errors first :type)))
        (is (= :blocked-delete-legacy-ambiguous-risk-accepted
               (-> (checker/check chk nil (mk-history accepted-risk) {}) :errors first :type)))
        (is (= :mrf-responsibility-missing-identity
               (-> (checker/check chk nil (mk-history missing-identity) {}) :errors first :type)))
        (is (= :duplicate-scheduler-blocked-state-event
               (-> (checker/check chk nil (mk-history dup-sched) {}) :errors first :type)))
        (is (= :mrf-responsibility-not-cleared-after-recheck
               (-> (checker/check chk nil (mk-history not-cleared) {}) :errors first :type)))))))

(deftest quota-v2-wire-evidence-per-endpoint
  (let [opts {:nodes ["n1" "n2"] :bucket "q" :s3-port 9100 :quota-wait-ms 0 :quota-limit-bytes 1024}
        c (:client (aw/quota-v2-sharded-chaos-workload opts))
        reqs (atom [])
        samples (atom [])
        invoke (fn [node]
                 (:value (client/invoke! (assoc c :endpoint (str "http://" node ":9100"))
                                         opts {:type :invoke :f :qv2-final-verify})))
        response (fn [{:keys [method path] :as req}]
                   (swap! reqs conj req)
                   (cond
                     (= "PUT" method) {:status 200}
                     (= "/rustfs/admin/v3/quota/q" path)
                     {:status 200 :body "{\"bucket\":\"q\",\"quota\":1024,\"quota_type\":\"HARD\",\"reservation_protocol\":2}"}
                     (= "/rustfs/admin/v3/quota-stats/q" path)
                     (let [doc (first @samples)]
                       (swap! samples rest) doc)))
        no-usage {:status 200 :body "{\"bucket\":\"q\",\"quota_limit\":1024,\"current_usage\":null,\"size\":0}"}
        measured {:status 200 :body "{\"bucket\":\"q\",\"quota_limit\":1024,\"current_usage\":0}"}]
    (with-redefs [s3/make-client (constantly :c) s3/close-client! (constantly nil)
                  admin/make-http-client (constantly :h) admin/close-http-client! (constantly nil)
                  s3/ensure-bucket! (constantly nil) s3/list-objects! (constantly [])
                  admin/admin-request! response]
      (client/setup! c opts)
      (is (== 2 (get (admin/parse-json-body (first @reqs)) "reservation_protocol")))
      (reset! samples [no-usage {:status 503} measured])
      (let [missing (invoke "n1") failed (invoke "n2") zero (invoke "n2")]
        (is (nil? (:reported-used-bytes missing)))
        (is (= :quota-unmeasured (:reason missing)))
        (is (= 503 (:stats-status failed)))
        (is (= :quota-stats-unavailable (:reason failed)))
        (is (admin/quota-evidence? "q" 2 1024 zero))
        (is (= 0 (:reported-used-bytes zero)))
        (is (= ["http://n2:9100" "http://n2:9100"] (mapv :endpoint (take-last 2 @reqs)))))
      (reset! samples [no-usage measured])
      (let [v (admin/await-quota-evidence! {:endpoint "http://n1:9100" :bucket "q" :protocol 2
                                          :limit-bytes 1024 :quota-wait-ms 2000 :live-bytes 0})]
        (is (= 0 (:reported-used-bytes v)))
        (is (empty? @samples))))))
