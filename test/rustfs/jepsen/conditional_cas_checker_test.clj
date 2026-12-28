(ns rustfs.jepsen.conditional-cas-checker-test
  "Positive (PASS) and adversarial negative (FAIL) unit tests for the
  Data-Lake / Apache Iceberg `:conditional-cas` workload and checker."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [rustfs.jepsen.conditional-cas :as ccas]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(defn- build-clean-chain
  "Build a valid genesis + `n` CAS transition history on `table` with mid-run
  reads and 2-node post-heal verification."
  [table n]
  (let [gen-op-inv {:process 0 :type :invoke :f :cas-genesis :value {:table table}}
        gen-race-inv {:process 1 :type :invoke :f :cas-genesis :value {:table table}}
        gen-op-ok {:process 0 :type :ok :f :cas-genesis
                   :value {:table table :key (ccas/pointer-key table)
                           :seq 0 :parent-seq nil :parent-etag nil
                           :snapshot-id (str "s-" table "-0")
                           :etag "etag-0"
                           :pointer-sha256 "psha-0" :sha256 "psha-0"
                           :snapshot-sha256 "ssha-0"
                           :lineage [(str "s-" table "-0")]
                           :conditional-mode :if-none-match}}
        gen-race-fail {:process 1 :type :fail :f :cas-genesis
                       :error [:precondition 412 "PreconditionFailed" "exists"]}
        step-ops (mapcat (fn [k]
                           (let [prev-etag (str "etag-" (dec k))
                                 cur-etag (str "etag-" k)
                                 lineage (mapv #(str "s-" table "-" %) (range (inc k)))
                                 sid (str "s-" table "-" k)]
                             [{:process (mod k 3) :type :invoke :f :cas-commit :value {:table table}}
                              {:process (mod k 3) :type :ok :f :cas-commit
                               :value {:table table :key (ccas/pointer-key table)
                                       :seq k :parent-seq (dec k) :parent-etag prev-etag
                                       :snapshot-id sid :etag cur-etag
                                       :pointer-sha256 (str "psha-" k) :sha256 (str "psha-" k)
                                       :snapshot-sha256 (str "ssha-" k)
                                       :lineage lineage
                                       :conditional-mode :if-match}}]))
                         (range 1 (inc n)))
        final-lineage (mapv #(str "s-" table "-" %) (range (inc n)))
        final-snaps (into {} (for [k (range (inc n))]
                               [(str "s-" table "-" k) {:found? true :sha256 (str "ssha-" k)}]))
        mid-read [{:process 2 :type :invoke :f :cas-read :value {:table table}}
                  {:process 2 :type :ok :f :cas-read
                   :value {:table table :key (ccas/pointer-key table) :found? true
                           :seq n :snapshot-id (str "s-" table "-" n)
                           :etag (str "etag-" n)
                           :pointer-sha256 (str "psha-" n) :sha256 (str "psha-" n)
                           :snapshot-sha256 (str "ssha-" n) :snapshot-found? true
                           :lineage final-lineage}}]
        table-obs {table {:found? true :seq n :snapshot-id (str "s-" table "-" n)
                          :etag (str "etag-" n) :pointer-sha256 (str "psha-" n)
                          :sha256 (str "psha-" n) :lineage final-lineage
                          :snapshots final-snaps}}
        verifies [{:process 0 :type :invoke :f :cas-final-verify}
                  {:process 0 :type :ok :f :cas-final-verify :value {:endpoint "http://n1:9000" :tables table-obs}}
                  {:process 1 :type :invoke :f :cas-final-verify}
                  {:process 1 :type :ok :f :cas-final-verify :value {:endpoint "http://n2:9000" :tables table-obs}}]]
    (vec (concat [gen-op-inv gen-race-inv gen-op-ok gen-race-fail]
                 step-ops
                 mid-read
                 verifies))))

(deftest conditional-cas-pass-test
  (let [chk (ccas/conditional-cas-checker)
        hist (mk-history (build-clean-chain "table-0" 6))
        res (checker/check chk nil hist {})]
    (is (true? (:valid? res)))
    (is (= 1 (:genesis-commits res)))
    (is (= 6 (:cas-transitions res)))
    (is (= 2 (:verified-endpoints res)))
    (is (empty? (:errors res)))))

(deftest conditional-cas-adversarial-failures-test
  (let [chk (ccas/conditional-cas-checker {:min-transitions 5})
        clean (build-clean-chain "table-0" 5)]

    (testing "FAIL on dual If-None-Match: * genesis winners"
      (let [dual-gen (assoc clean 3
                            {:process 1 :type :ok :f :cas-genesis
                             :value {:table "table-0" :key (ccas/pointer-key "table-0")
                                     :seq 0 :parent-seq nil :parent-etag nil
                                     :snapshot-id "s-table-0-0-fork" :etag "etag-0-fork"
                                     :pointer-sha256 "psha-0b" :snapshot-sha256 "ssha-0b"
                                     :lineage ["s-table-0-0-fork"]
                                     :conditional-mode :if-none-match}})
            res (checker/check chk nil (mk-history dual-gen) {})]
        (is (false? (:valid? res)))
        (is (some #(= :dual-genesis-winner (:type %)) (:errors res)))))

    (testing "FAIL on forked dual CAS winners against the same parent ETag"
      (let [fork-win [{:process 4 :type :invoke :f :cas-commit :value {:table "table-0"}}
                      {:process 4 :type :ok :f :cas-commit
                       :value {:table "table-0" :key (ccas/pointer-key "table-0")
                               :seq 2 :parent-seq 1 :parent-etag "etag-1"
                               :snapshot-id "s-table-0-2-fork" :etag "etag-2-fork"
                               :pointer-sha256 "psha-2f" :snapshot-sha256 "ssha-2f"
                               :lineage ["s-table-0-0" "s-table-0-1" "s-table-0-2-fork"]
                               :conditional-mode :if-match}}]
            res (checker/check chk nil (mk-history (concat (take 8 clean) fork-win (drop 8 clean))) {})]
        (is (false? (:valid? res)))
        (is (some #(= :dual-cas-winner-same-etag (:type %)) (:errors res)))
        (is (some #(= :dual-cas-winner-same-seq (:type %)) (:errors res)))))

    (testing "FAIL on lost CAS update (acknowledged commit missing from final state)"
      (let [lost-final (mapv (fn [op]
                               (if (= :cas-final-verify (:f op))
                                 (-> op
                                     (assoc-in [:value :tables "table-0" :seq] 4)
                                     (assoc-in [:value :tables "table-0" :snapshot-id] "s-table-0-4")
                                     (assoc-in [:value :tables "table-0" :lineage]
                                               ["s-table-0-0" "s-table-0-1" "s-table-0-2" "s-table-0-3" "s-table-0-4"]))
                                 op))
                             clean)
            res (checker/check chk nil (mk-history lost-final) {})]
        (is (false? (:valid? res)))
        (is (some #(= :lost-cas-commit (:type %)) (:errors res)))))

    (testing "FAIL on commit sequence gap"
      (let [gapped (mapv (fn [op]
                           (if (and (= :ok (:type op)) (= :cas-final-verify (:f op)))
                             (assoc-in op [:value :tables "table-0" :lineage]
                                       ["s-table-0-0" "s-table-0-1" "s-table-0-3" "s-table-0-4" "s-table-0-5"])
                             op))
                         clean)
            res (checker/check chk nil (mk-history gapped) {})]
        (is (false? (:valid? res)))
        (is (some #(= :commit-sequence-gap (:type %)) (:errors res)))))

    (testing "FAIL on stale mid-run read regression"
      (let [stale-read (mapv (fn [op]
                               (if (and (= :ok (:type op)) (= :cas-read (:f op)))
                                 (assoc-in op [:value :seq] 2)
                                 op))
                             clean)
            res (checker/check chk nil (mk-history stale-read) {})]
        (is (false? (:valid? res)))
        (is (some #(= :stale-read-regression (:type %)) (:errors res)))))

    (testing "FAIL on snapshot payload SHA-256 corruption on surviving endpoint"
      (let [corrupt-snap (mapv (fn [op]
                                 (if (and (= :ok (:type op)) (= :cas-final-verify (:f op))
                                          (= "http://n2:9000" (get-in op [:value :endpoint])))
                                   (assoc-in op [:value :tables "table-0" :snapshots "s-table-0-3" :sha256] "bad-sha")
                                   op))
                               clean)
            res (checker/check chk nil (mk-history corrupt-snap) {})]
        (is (false? (:valid? res)))
        (is (some #(= :snapshot-lost-or-corrupted (:type %)) (:errors res)))))

    (testing "FAIL on cross-node final divergence"
      (let [div (mapv (fn [op]
                        (if (and (= :ok (:type op)) (= :cas-final-verify (:f op))
                                 (= "http://n2:9000" (get-in op [:value :endpoint])))
                          (assoc-in op [:value :tables "table-0" :etag] "divergent-etag")
                          op))
                      clean)
            res (checker/check chk nil (mk-history div) {})]
        (is (false? (:valid? res)))
        (is (some #(= :cross-node-cas-divergence (:type %)) (:errors res)))))

    (testing "FAIL on HTTP 501 NotImplemented conditional rejection"
      (let [not-impl (conj clean {:process 2 :type :fail :f :cas-commit
                                  :error [:definite-fail 501 "NotImplemented" "unsupported"]})
            res (checker/check chk nil (mk-history not-impl) {})]
        (is (false? (:valid? res)))
        (is (some #(= :unsupported-conditional-write (:type %)) (:errors res)))))

    (testing "Anti-vacuous guard FAILS when fewer than N CAS transitions occurred"
      (let [too-few (mk-history (build-clean-chain "table-0" 2))
            res (checker/check chk nil too-few {})]
        (is (false? (:valid? res)))
        (is (= :insufficient-cas-transitions (-> res :errors first :type)))))

    (testing "FAIL when an :info commit is witnessed by a completed :cas-read and subsequently lost"
      (let [base (build-clean-chain "table-0" 5)
            ;; Insert an :info seq-6 commit right before final verify, witnessed by a :cas-read,
            ;; followed by a stale :cas-read back at seq-5 AND final verify still at seq-5!
            prefix (vec (take (- (count base) 4) base))
            verifies (vec (drop (- (count base) 4) base))
            info-and-reads [{:process 3 :type :invoke :f :cas-commit :value {:table "table-0"}}
                            {:process 3 :type :info :f :cas-commit
                             :value {:table "table-0" :key (ccas/pointer-key "table-0")
                                     :seq 6 :parent-seq 5 :parent-etag "etag-5"
                                     :snapshot-id "s-table-0-6-info" :etag "etag-6-info"
                                     :pointer-sha256 "psha-6" :sha256 "psha-6"
                                     :snapshot-sha256 "ssha-6"
                                     :lineage ["s-table-0-0" "s-table-0-1" "s-table-0-2"
                                               "s-table-0-3" "s-table-0-4" "s-table-0-5"
                                               "s-table-0-6-info"]
                                     :conditional-mode :if-match}}
                            ;; Completed read observes the :info commit!
                            {:process 2 :type :invoke :f :cas-read :value {:table "table-0"}}
                            {:process 2 :type :ok :f :cas-read
                             :value {:table "table-0" :key (ccas/pointer-key "table-0") :found? true
                                     :seq 6 :snapshot-id "s-table-0-6-info" :etag "etag-6-info"
                                     :pointer-sha256 "psha-6" :sha256 "psha-6"
                                     :snapshot-sha256 "ssha-6" :snapshot-found? true}}
                            ;; Later read regresses back to seq 5!
                            {:process 1 :type :invoke :f :cas-read :value {:table "table-0"}}
                            {:process 1 :type :ok :f :cas-read
                             :value {:table "table-0" :key (ccas/pointer-key "table-0") :found? true
                                     :seq 5 :snapshot-id "s-table-0-5" :etag "etag-5"
                                     :pointer-sha256 "psha-5" :sha256 "psha-5"
                                     :snapshot-sha256 "ssha-5" :snapshot-found? true}}]
            res (checker/check chk nil (mk-history (concat prefix info-and-reads verifies)) {})]
        (is (false? (:valid? res)))
        (is (= 1 (:promoted-info-commits res)))
        (is (some #(= :stale-read-regression (:type %)) (:errors res)))
        (is (some #(= :lost-cas-commit (:type %)) (:errors res)))))

    (testing "FAIL on dual If-None-Match: * genesis winners when one is :ok and another witnessed one is :info"
      (let [base (build-clean-chain "table-0" 5)
            info-gen-winner (assoc base 3
                                   {:process 1 :type :info :f :cas-genesis
                                    :value {:table "table-0" :key (ccas/pointer-key "table-0")
                                            :seq 0 :parent-seq nil :parent-etag nil
                                            :snapshot-id "s-table-0-0-info-fork" :etag "etag-0-info-fork"
                                            :pointer-sha256 "psha-0-info" :sha256 "psha-0-info"
                                            :snapshot-sha256 "ssha-0-info"
                                            :lineage ["s-table-0-0-info-fork"]
                                            :conditional-mode :if-none-match}})
            ;; A read observes the :info genesis commit, proving BOTH genesis PUTs succeeded!
            with-witness (vec (concat (take 4 info-gen-winner)
                                      [{:process 4 :type :invoke :f :cas-read :value {:table "table-0"}}
                                       {:process 4 :type :ok :f :cas-read
                                        :value {:table "table-0" :key (ccas/pointer-key "table-0") :found? true
                                                :seq 0 :snapshot-id "s-table-0-0-info-fork" :etag "etag-0-info-fork"
                                                :pointer-sha256 "psha-0-info" :sha256 "psha-0-info"
                                                :snapshot-sha256 "ssha-0-info" :snapshot-found? true}}]
                                      (drop 4 info-gen-winner)))
            res (checker/check chk nil (mk-history with-witness) {})]
        (is (false? (:valid? res)))
        (is (some #(= :dual-genesis-winner (:type %)) (:errors res)))))

    (testing "ConditionalCasClient handles {:seq nil} pointer body without NPE and emits corrupt sentinel"
      (let [c (ccas/->ConditionalCasClient :mock-conn "http://n1:9000" "bkt" (atom {:tables #{"table-0"}}) (atom 0))
            res (with-redefs [s3/get-object! (fn [_ _ _]
                                               {:body "{:table \"table-0\" :seq nil :snapshot-id \"s0\"}"
                                                :etag "e0" :sha256 "sha0"})]
                  (client/invoke! c nil {:type :invoke :f :cas-commit :value {:table "table-0"}}))]
        (is (= :ok (:type res)))
        (is (= :invalid-or-nil-seq (get-in res [:value :reason])))
        (is (contains? (:value res) :corrupt-body))
        (let [chk-res (checker/check chk nil (mk-history [{:process 0 :type :invoke :f :cas-commit}
                                                          (assoc res :process 0)]) {})]
          (is (false? (:valid? chk-res)))
          (is (some #(= :corrupt-http-200-payload (:type %)) (:errors chk-res))))))))

(deftest conditional-cas-workload-construction-test
  (let [t (core/rustfs-test {:topology :4x4 :nodes topo/default-jepsen-nodes :host-template "n%d"
                             :pools 1 :workload :conditional-cas :rate 10 :time-limit 15
                             :faults #{:partition :asymmetric-partition :pause :kill}
                             :bucket "iceberg-cas" :s3-port 9000 :access-key "k" :secret-key "s"})]
    (is (= "rustfs-4x4-conditional-cas" (:name t)))
    (is (= 4 (count (:nodes t))))
    (is (some? (:client t)))
    (is (some? (:checker t)))))
