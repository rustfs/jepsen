(ns rustfs.jepsen.rolling-upgrade-cas-checker-test
  "Positive (PASS), adversarial negative (FAIL), and anti-vacuous (:unknown)
  unit tests for `:rolling-upgrade-cas` (mixed-version rolling upgrade +
  continuous CAS linearizability + `#3489` scanner usage-state guard)."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator.context :as gctx]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.conditional-cas :as ccas]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.rolling-upgrade-cas :as rucas]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(defn- build-clean-upgrade-history
  []
  (let [table "ru-table-0"
        p-key (ccas/pointer-key table)
        final-lineage ["ru-s0" "ru-s1" "ru-s2" "ru-s3"]
        final-snaps {"ru-s0" {:found? true :sha256 "ssha-0"}
                     "ru-s1" {:found? true :sha256 "ssha-1"}
                     "ru-s2" {:found? true :sha256 "ssha-2"}
                     "ru-s3" {:found? true :sha256 "ssha-3"}}
        table-obs {table {:found? true :seq 3 :snapshot-id "ru-s3" :etag "etag-3"
                          :pointer-sha256 "psha-3" :sha256 "psha-3"
                          :lineage final-lineage :snapshots final-snaps}}
        ver-checks [{:key "ru-ver-0" :version-id "ver-1" :found? true
                     :expected-sha256 "vsha-1" :actual-sha256 "vsha-1"}]]
    [;; Genesis CAS commit + versioned seed
     {:process 0 :type :invoke :f :ru-cas-genesis :value {:table table}}
     {:process 0 :type :ok :f :ru-cas-genesis
      :value {:table table :key p-key :seq 0 :parent-seq nil :parent-etag nil
              :snapshot-id "ru-s0" :etag "etag-0" :pointer-sha256 "psha-0" :sha256 "psha-0"
              :snapshot-sha256 "ssha-0" :lineage ["ru-s0"] :conditional-mode :if-none-match}}
     {:process 1 :type :invoke :f :ru-versioned-put :value {:key "ru-ver-0" :body "ver-body-1"}}
     {:process 1 :type :ok :f :ru-versioned-put :value {:key "ru-ver-0" :version-id "ver-1" :sha256 "vsha-1"}}
     ;; Mixed-version rolling upgrade step 1 (n1 -> new, n2 still old)
     {:process :nemesis :type :info :f :upgrade-node
      :value {:node "n1" :direction :upgrade :binary-sha256 "new-bin-sha"
              :versions {"n1" :new "n2" :old}}}
     ;; Continuous CAS & versioned reads during mixed-version window
     {:process 0 :type :invoke :f :ru-cas-commit :value {:table table}}
     {:process 0 :type :ok :f :ru-cas-commit
      :value {:table table :key p-key :seq 1 :parent-seq 0 :parent-etag "etag-0"
              :snapshot-id "ru-s1" :etag "etag-1" :pointer-sha256 "psha-1" :sha256 "psha-1"
              :snapshot-sha256 "ssha-1" :lineage ["ru-s0" "ru-s1"] :conditional-mode :if-match}}
     {:process 1 :type :invoke :f :ru-versioned-get :value {:key "ru-ver-0"}}
     {:process 1 :type :ok :f :ru-versioned-get
      :value {:key "ru-ver-0" :version-id "ver-1" :found? true :sha256 "vsha-1" :actual-sha256 "vsha-1"}}
     {:process 0 :type :invoke :f :ru-cas-commit :value {:table table}}
     {:process 0 :type :ok :f :ru-cas-commit
      :value {:table table :key p-key :seq 2 :parent-seq 1 :parent-etag "etag-1"
              :snapshot-id "ru-s2" :etag "etag-2" :pointer-sha256 "psha-2" :sha256 "psha-2"
              :snapshot-sha256 "ssha-2" :lineage ["ru-s0" "ru-s1" "ru-s2"] :conditional-mode :if-match}}
     ;; Mixed-version rolling upgrade step 2 (n2 -> new; all nodes converged)
     {:process :nemesis :type :info :f :upgrade-node
      :value {:node "n2" :direction :upgrade :binary-sha256 "new-bin-sha"
              :versions {"n1" :new "n2" :new}}}
     {:process 0 :type :invoke :f :ru-cas-commit :value {:table table}}
     {:process 0 :type :ok :f :ru-cas-commit
      :value {:table table :key p-key :seq 3 :parent-seq 2 :parent-etag "etag-2"
              :snapshot-id "ru-s3" :etag "etag-3" :pointer-sha256 "psha-3" :sha256 "psha-3"
              :snapshot-sha256 "ssha-3" :lineage final-lineage :conditional-mode :if-match}}
     ;; Post-upgrade final verify across all nodes
     {:process 0 :type :ok :f :ru-final-verify
      :value {:endpoint "http://n1:9000" :node "n1"
              :binary-sha256 "new-bin-sha" :server-version "1.0.8" :version-label :new
              :scanner-status-http 200 :usage-http 200
              :usage-state :certified :bucket-usage-states {"jepsen" :certified}
              :tables table-obs :versioned-checks ver-checks}}
     {:process 1 :type :ok :f :ru-final-verify
      :value {:endpoint "http://n2:9000" :node "n2"
              :binary-sha256 "new-bin-sha" :server-version "1.0.8" :version-label :new
              :scanner-status-http 200 :usage-http 200
              :usage-state :certified :bucket-usage-states {"jepsen" :certified}
              :tables table-obs :versioned-checks ver-checks}}]))

(deftest extract-usage-health-test
  (testing "detects deadlocked Unknown usage state (#3489)"
    (let [res (rucas/extract-usage-health
               {:status 200 :body "{\"enabled\":true}"}
               {:status 200 :body "{\"buckets_usage\":{\"jepsen\":{\"usage_value_state\":\"Unknown\"}}}"}
               ["jepsen"])]
      (is (= :unknown (:usage-state res)))
      (is (= {"jepsen" :unknown} (:bucket-usage-states res)))))

  (testing "extracts certified usage state cleanly"
    (let [res (rucas/extract-usage-health
               {:status 200 :body "{\"enabled\":true}"}
               {:status 200 :body "{\"buckets_usage\":{\"jepsen\":{\"usage_value_state\":\"certified\"}}}"}
               ["jepsen"])]
      (is (= :certified (:usage-state res)))))

  (testing "top-level usage_not_durable or error is NEVER masked by a certified bucket"
    (let [not-dur (rucas/extract-usage-health
                   {:status 200 :body "{\"enabled\":true}"}
                   {:status 200 :body "{\"usage_value_state\":\"usage_not_durable\",\"buckets_usage\":{\"jepsen\":{\"usage_value_state\":\"certified\"}}}"}
                   ["jepsen"])
          top-err (rucas/extract-usage-health
                   {:status 200 :body "{\"enabled\":true,\"usage_state\":\"error\"}"}
                   {:status 200 :body "{\"buckets_usage\":{\"jepsen\":{\"usage_value_state\":\"certified\"}}}"}
                   ["jepsen"])]
      (is (= :usage-not-durable (:usage-state not-dur)))
      (is (= :usage-not-durable (:top-usage-state not-dur)))
      (is (= :error (:usage-state top-err)))
      (is (= :error (:top-usage-state top-err))))))

(deftest rolling-upgrade-cas-pass-test
  (let [chk (rucas/rolling-upgrade-cas-checker)
        res (checker/check chk nil (mk-history (build-clean-upgrade-history)) {})]
    (is (true? (:valid? res)))
    (is (= 2 (:upgrade-transitions res)))
    (is (= 3 (:cas-transitions res)))
    (is (= 0 (:http-500-count res)))
    (is (true? (:valid-usage-observed? res)))
    (is (empty? (:errors res)))))

(deftest rolling-upgrade-cas-adversarial-failures-test
  (let [chk (rucas/rolling-upgrade-cas-checker)
        clean (build-clean-upgrade-history)]

    (testing "FAIL on mixed-version HTTP 500 InternalError RPC spike"
      (let [with-500 (conj clean {:process 2 :type :info :f :ru-cas-commit
                                  :http-500? true :status 500 :code "InternalError"
                                  :error [:indeterminate 500 "InternalError" "mixed-version RPC mismatch"]})
            res (checker/check chk nil (mk-history with-500) {})]
        (is (false? (:valid? res)))
        (is (some #(= :mixed-version-rpc-500-internal-error (:type %)) (:errors res)))))

    (testing "FAIL on dual CAS winner during mixed-version window"
      (let [fork-op [{:process 3 :type :invoke :f :ru-cas-commit :value {:table "ru-table-0"}}
                     {:process 3 :type :ok :f :ru-cas-commit
                      :value {:table "ru-table-0" :key (ccas/pointer-key "ru-table-0")
                              :seq 2 :parent-seq 1 :parent-etag "etag-1"
                              :snapshot-id "ru-s2-fork" :etag "etag-2-fork"
                              :pointer-sha256 "psha-2f" :snapshot-sha256 "ssha-2f"
                              :lineage ["ru-s0" "ru-s1" "ru-s2-fork"] :conditional-mode :if-match}}]
            res (checker/check chk nil (mk-history (concat (take 11 clean) fork-op (drop 11 clean))) {})]
        (is (false? (:valid? res)))
        (is (some #(= :dual-cas-winner-same-etag (:type %)) (:errors res)))))

    (testing "FAIL when nodes fail to converge to target version or return nil version/SHA-256"
      (let [divergent-sha (assoc-in clean [15 :value :binary-sha256] "old-bin-sha")
            still-old (assoc-in clean [15 :value :version-label] :old)
            mixed-nem (assoc-in clean [11 :value :versions] {"n1" :new "n2" :old})
            nil-both (-> clean
                         (assoc-in [14 :value :binary-sha256] nil)
                         (assoc-in [14 :value :server-version] nil))
            nil-sha-only (assoc-in clean [14 :value :binary-sha256] nil)
            partial-upgrade (checker/check chk {:nodes ["n1" "n2" "n3"]} (mk-history clean) {})]
        (is (= :nodes-did-not-converge-to-target-version
               (-> (checker/check chk nil (mk-history divergent-sha) {}) :errors first :type)))
        (is (= :nodes-did-not-converge-to-target-version
               (-> (checker/check chk nil (mk-history still-old) {}) :errors first :type)))
        (is (= :nodes-did-not-converge-to-target-version
               (-> (checker/check chk nil (mk-history mixed-nem) {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil (mk-history nil-both) {}))))
        (is (= :nodes-did-not-converge-to-target-version
               (-> (checker/check chk nil (mk-history nil-both) {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil (mk-history nil-sha-only) {}))))
        (is (= :missing-binary-sha256
               (-> (checker/check chk nil (mk-history nil-sha-only) {}) :errors first :reason)))
        (is (false? (:valid? partial-upgrade)))
        (is (some #(= :incomplete-cluster-upgrade (:reason %)) (:errors partial-upgrade)))))

    (testing "FAIL (#3489): post-upgrade scanner/usage deadlocked in Unknown or top-level usage-not-durable"
      (let [deadlocked-top (assoc-in clean [14 :value :usage-state] "Unknown")
            deadlocked-bkt (assoc-in clean [15 :value :bucket-usage-states "jepsen"] "Unknown")
            top-not-durable (assoc-in clean [14 :value :top-usage-state] :usage-not-durable)
            bad-http (assoc-in clean [14 :value :scanner-status-http] 503)]
        (is (= :scanner-usage-state-deadlocked-unknown
               (-> (checker/check chk nil (mk-history deadlocked-top) {}) :errors first :type)))
        (is (= :scanner-usage-state-deadlocked-unknown
               (-> (checker/check chk nil (mk-history deadlocked-bkt) {}) :errors first :type)))
        (is (= :scanner-usage-state-invalid
               (-> (checker/check chk nil (mk-history top-not-durable) {}) :errors first :type)))
        (is (= :post-upgrade-scanner-health-failed
               (-> (checker/check chk nil (mk-history bad-http) {}) :errors first :type)))))

    (testing "RollingUpgradeCasClient handles {:seq nil} pointer body without NPE"
      (let [c (rucas/->RollingUpgradeCasClient :mock-conn :mock-http "n1" "http://n1:9000" "cas" "ver" (atom {}) (atom 0))
            res (with-redefs [s3/get-object! (fn [_ _ _]
                                               {:body "{:table \"ru-table-0\" :seq nil}" :etag "e0" :sha256 "s0"})]
                  (client/invoke! c nil {:type :invoke :f :ru-cas-commit :value {:table "ru-table-0"}}))]
        (is (= :ok (:type res)))
        (is (= :invalid-or-nil-seq (get-in res [:value :reason])))
        (is (contains? (:value res) :corrupt-body))))

    (testing "Anti-vacuous guards: missing upgrade transitions -> :unknown; insufficient CAS -> false"
      (let [no-upgrade (vec (remove #(= :upgrade-node (:f %)) clean))
            few-cas (checker/check (rucas/rolling-upgrade-cas-checker {:min-transitions 10})
                                   nil (mk-history clean) {})]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history no-upgrade) {}))))
        (is (false? (:valid? few-cas)))
        (is (some #(= :insufficient-cas-transitions (:type %)) (:errors few-cas)))))))

(deftest rolling-upgrade-cas-workload-construction-test
  (let [t (core/rustfs-test {:topology :4x4 :nodes topo/default-jepsen-nodes :host-template "n%d"
                             :pools 1 :workload :rolling-upgrade-cas :rate 10 :time-limit 20
                             :faults #{:rolling-upgrade :partition}
                             :upgrade-from-binary "/tmp/rustfs-old"
                             :local-binary "/tmp/rustfs-new"
                             :bucket "ru-cas" :s3-port 9000 :access-key "k" :secret-key "s"})]
    (is (= "rustfs-4x4-rolling-upgrade-cas" (:name t)))
    (is (= 4 (count (:nodes t))))
    (is (some? (:generator t)))
    (is (some? (:checker t))))

  (testing "phased generator deterministically upgrades ALL node-count nodes before :ru-final-verify even with short time-limit + extra faults"
    (doseq [tl [5 1]]
      (let [t (core/rustfs-test {:topology :4x4 :nodes topo/default-jepsen-nodes :host-template "n%d"
                                 :pools 1 :workload :rolling-upgrade-cas :rate 4 :time-limit tl
                                 :nemesis-interval 30 :concurrency 4
                                 :faults #{:rolling-upgrade :partition}
                                 :upgrade-from-binary "/tmp/rustfs-old"
                                 :local-binary "/tmp/rustfs-new"
                                 :bucket "ru-cas" :s3-port 9000 :access-key "k" :secret-key "s"})
            ctx (gctx/context t)
            ops (gtest/perfect* t ctx (:generator t))
            rollback-ops (filter #(and (= :nemesis (:process %)) (= :info (:type %)) (= :rollback-node (:f %))) ops)
            upgrade-ops (filter #(and (= :nemesis (:process %)) (= :info (:type %)) (= :upgrade-node (:f %))) ops)
            verify-ops (filter #(and (= :invoke (:type %)) (= :ru-final-verify (:f %))) ops)
            last-upgrade-idx (last (keep-indexed (fn [i op] (when (and (= :nemesis (:process op)) (= :info (:type op)) (= :upgrade-node (:f op))) i)) ops))
            first-verify-idx (first (keep-indexed (fn [i op] (when (and (= :invoke (:type op)) (= :ru-final-verify (:f op))) i)) ops))]
        (is (= 4 (count rollback-ops)))
        (is (= 4 (count upgrade-ops)))
        (is (= 4 (count verify-ops)))
        (is (= #{0 1 2 3} (set (map :process verify-ops))))
        (is (some? last-upgrade-idx))
        (is (some? first-verify-idx))
        (is (< last-upgrade-idx first-verify-idx))))))
