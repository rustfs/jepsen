(ns rustfs.jepsen.storage-checker-test
  "Positive, negative, and anti-vacuous unit tests for all 7 storage-engine
  chaos workloads and checkers."
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.storage-workloads :as stw]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads]))

(defn- mk-history [ops]
  (h/history (map-indexed (fn [i op] (merge {:index i :time (* i 1000000)} op)) ops)))

(deftest storage-workloads-registry-test
  (is (= #{:crash-recovery :bitrot-heal :batch-delete :dlock-cache-coherence
           :bucket-lifecycle :hdd-slow-disk :unversioned-overwrite-recovery}
         (set (keys stw/storage-workloads))))
  (doseq [k (keys stw/storage-workloads)]
    (is (contains? workloads/workloads k))
    (is (contains? core/cli-workloads k)))
  (let [base-opts {:nodes topo/default-jepsen-nodes :host-template "n%d"
                   :pools 1 :rate 10 :time-limit 10 :faults #{:partition}
                   :bucket "ovr-bkt" :s3-port 9000 :access-key "k" :secret-key "s"}]
    (is (some #{:unversioned-overwrite-recovery} (core/suite-workloads :storage)))
    (doseq [topo-kw [:4x1 :2x2 :1x4]]
      (let [t (core/rustfs-test (assoc base-opts :workload :unversioned-overwrite-recovery :topology topo-kw))]
        (is (= (str "rustfs-" (name topo-kw) "-unversioned-overwrite-recovery") (:name t)))))))

(deftest crash-recovery-checker-test
  (let [chk (rcheck/crash-recovery-checker)
        put-ok [{:process 0 :type :invoke :f :durable-put :value {:key "crash-k-1" :seed 1 :size 4096}}
                {:process 0 :type :ok     :f :durable-put :value {:key "crash-k-1" :sha256 "sha1"}}]
        verify-n1 {:process 0 :type :ok :f :crash-final-verify
                   :value {:endpoint "http://n1:9000"
                           :listed-keys ["crash-k-1"]
                           :duplicate-in-list? false
                           :objects {"crash-k-1" {:found? true :sha256 "sha1"}}}}
        verify-n2 (assoc-in verify-n1 [:value :endpoint] "http://n2:9000")
        crash {:process :nemesis :type :info :f :crash-all :value {"n1" :killed "n2" :killed}}
        start {:process :nemesis :type :info :f :restart-all :value {"n1" :started "n2" :started}}
        run (fn [ops] (checker/check chk {:nodes ["n1" "n2"]} (mk-history ops) {}))]
    (testing "accepts full cross-node survival after power-loss crashes"
      (is (true? (:valid? (run (concat put-ok [crash start verify-n1 verify-n2])))))
      (doseq [tail [[verify-n1 verify-n2] [crash start verify-n1] [crash start verify-n1 verify-n1]
                    [crash verify-n1 start verify-n2]
                    [(assoc crash :f :kill) start verify-n1 verify-n2]
                    [(update crash :value dissoc "n2") start verify-n1 verify-n2]
                    [crash (assoc start :error :failed) verify-n1 verify-n2]
                    [crash start verify-n1 (update-in verify-n2 [:value :objects] dissoc "crash-k-1")]]]
        (is (= :unknown (:valid? (run (concat put-ok tail)))) (pr-str tail)))
      (is (= :unknown (:valid? (run (concat [crash start] put-ok [verify-n1 verify-n2]))))))
    (testing "returns :unknown on empty or unverified histories"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history put-ok) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [verify-n1]) {})))))
    (testing "rejects lost acknowledged write, corruption, and cross-node divergence"
      (let [lost (assoc-in verify-n1 [:value :objects "crash-k-1"] {:found? false})
            corrupt (assoc-in verify-n1 [:value :objects "crash-k-1"] {:found? true :sha256 "bad"})]
        (is (= :acknowledged-write-lost-after-crash
               (-> (checker/check chk nil (mk-history (concat put-ok [lost])) {}) :errors first :type)))
        (is (= :payload-corrupted-after-crash
               (-> (checker/check chk nil (mk-history (concat put-ok [corrupt])) {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil (mk-history (concat put-ok [verify-n1 (assoc-in verify-n2 [:value :objects "crash-k-1"] {:found? false})])) {}))))))))

(deftest delete-log-crash-recovery-checker-test
  (let [absent "crash-delete-log-absent"
        replaced "crash-delete-log-replaced"
        chk (rcheck/crash-recovery-checker {:absent absent :replaced replaced})
        test {:nodes ["n1" "n2"] :s3-port 9000}
        mutations (mapcat (fn [[f value]]
                            [{:process 0 :type :invoke :f f :value value}
                             {:process 0 :type :ok :f f :value value}])
                          [[:durable-put {:key absent :sha256 "deleted"}]
                           [:durable-put {:key replaced :sha256 "old"}]
                           [:durable-delete {:key replaced}]
                           [:durable-put {:key replaced :sha256 "replacement"}]
                           [:durable-delete {:key absent}]])
        crash {:process :nemesis :type :info :f :crash-all :value {"n1" :killed "n2" :killed}}
        restart {:process :nemesis :type :info :f :restart-all :value {"n1" :started "n2" :started}}
        verify (fn [process endpoint listed objects]
                 [{:process process :type :invoke :f :crash-final-verify}
                  {:process process :type :ok :f :crash-final-verify
                   :value {:endpoint endpoint :listed-keys listed :objects objects}}])
        objects {absent {:found? false} replaced {:found? true :sha256 "replacement"}}
        first-read (verify 0 "http://n1:9000" [replaced] objects)
        second-read (verify 1 "http://n2:9000" [replaced] objects)
        check (fn [ops] (checker/check chk test (mk-history ops) {}))]
    (testing "requires acknowledged witnesses and a completed crash and restart before every endpoint's reads"
      (let [result (check (concat mutations [crash restart] first-read second-read))]
        (is (true? (:valid? result)))
        (is (true? (get-in result [:crash-recovery-evidence :covered?]))))
      (is (= :unknown (:valid? (check (concat mutations [(dissoc crash :value) restart] first-read second-read)))))
      (is (= :unknown (:valid? (check (concat [crash] mutations [restart] first-read second-read)))))
      (is (= :unknown (:valid? (check (concat mutations [crash] first-read [restart] second-read)))))
      (is (= :unknown (:valid? (check (concat mutations [crash restart] first-read)))))
      (is (= :unknown (:valid? (check (concat mutations [crash (dissoc restart :value)] first-read second-read)))))
      (is (= :unknown (:valid? (check (concat (butlast mutations) [crash restart] first-read second-read))))))
    (testing "rejects a deleted key found by either GET or LIST, and an overwritten payload"
      (doseq [[error listed observations]
              [[:deleted-key-resurrected-after-crash [replaced] (assoc objects absent {:found? true :sha256 "deleted"})]
               [:deleted-key-listed-after-crash [absent replaced] objects]
               [:payload-corrupted-after-crash [replaced] (assoc-in objects [replaced :sha256] "old")]]]
        (let [bad-read (verify 1 "http://n2:9000" listed observations)
              result (check (concat mutations [crash restart] first-read bad-read))]
          (is (false? (:valid? result)))
          (is (some #{error} (map :type (:errors result)))))))))

(deftest versioned-delete-log-crash-recovery-checker-test
  (let [absent "crash-delete-log-absent"
        replaced "crash-delete-log-replaced"
        versioned-keys ["crash-versioned-a" "crash-versioned-b"]
        chk (rcheck/crash-recovery-checker {:absent absent :replaced replaced :versioned-keys versioned-keys})
        test {:nodes ["n1" "n2"]}
        pair (fn [process f value]
               [{:process process :type :invoke :f f :value value}
                {:process process :type :ok :f f :value value}])
        seeds (mapcat (fn [[f value]] (pair 0 f value))
                      [[:durable-put {:key absent :sha256 "deleted"}]
                       [:durable-put {:key replaced :sha256 "old"}]
                       [:durable-delete {:key replaced}]
                       [:durable-put {:key replaced :sha256 "replacement"}]
                       [:durable-delete {:key absent}]])
        versions (for [key versioned-keys role [:retained :target]]
                   {:key key :role role :version-id (str key "-" (name role))
                    :sha256 (str key "-sha-" (name role))})
        versions-by-role (group-by :role versions)
        version-puts (mapcat #(pair 0 :durable-version-put %) versions)
        targets (mapv #(select-keys % [:key :version-id]) (:target versions-by-role))
        batch (pair 0 :durable-version-batch-delete {:targets targets :deleted targets :errors []})
        crash {:process :nemesis :type :info :f :crash-all :value {"n1" :killed "n2" :killed}}
        restart {:process :nemesis :type :info :f :restart-all :value {"n1" :started "n2" :started}}
        retained (:retained versions-by-role)
        versioned {:objects (into {} (for [{:keys [key version-id sha256]} retained
                                           :let [found {:found? true :version-id version-id :sha256 sha256}]]
                                       [key {:target {:found? false} :retained found :latest found}]))
                   :listing {:versions (mapv #(assoc (select-keys % [:key :version-id]) :latest? true) retained)
                             :delete-markers []}}
        read-pair (fn [p endpoint observations]
                    (pair p :crash-final-verify
                          {:endpoint endpoint :listed-keys [replaced]
                           :objects {absent {:found? false} replaced {:found? true :sha256 "replacement"}}
                           :versioned observations}))
        n1 (read-pair 0 "http://n1:9000" versioned)
        n2 (read-pair 1 "http://n2:9000" versioned)
        check (fn [& phases] (checker/check chk test (mk-history (apply concat seeds version-puts phases)) {}))]
    (testing "requires exact batch acknowledgements and reads from all nodes after the restart"
      (is (true? (:valid? (check batch [crash restart] n1 n2))))
      (is (= :unknown (:valid? (check batch [crash restart] n1))))
      (is (= :unknown (:valid? (check [crash] batch [restart] n1 n2))))
      (let [partial (assoc-in batch [1 :value :deleted] [(first targets)])
            result (check partial [crash restart] n1 n2)]
        (is (false? (:valid? result)))
        (is (= :unexpected-version-batch-acknowledgement (-> result :errors first :type)))))
    (testing "rejects resurrected versions, lost older bytes and stale or duplicate version listings on one peer"
      (let [key (first versioned-keys)
            invalid [{:data (assoc-in versioned [:objects key :target :found?] true)
                      :error :unexpected-version-after-crash}
                     {:data (assoc-in versioned [:objects key :retained :sha256] "corrupt")
                      :error :unexpected-version-after-crash}
                     {:data (update-in versioned [:listing :versions] conj (first targets))
                      :error :unexpected-versions-listed-after-crash}
                     {:data (assoc-in versioned [:objects key :latest :version-id] (:version-id (first targets)))
                      :error :unexpected-version-after-crash}]]
        (doseq [{:keys [data error]} invalid]
          (let [result (check batch [crash restart] n1 (read-pair 1 "http://n2:9000" data))]
            (is (false? (:valid? result)))
            (is (some #{error} (map :type (:errors result))))))))))

(deftest delete-log-crash-recovery-generator-test
  (let [opts {:workload :crash-recovery :topology :4x1 :host-template "n%d" :pools 1
              :nodes ["n1" "n2" "n3" "n4"] :concurrency 4 :rate 10 :time-limit 10
              :faults #{:crash-all} :bucket "crash-bkt"
              :rustfs-env {:RUSTFS_DELETE_LOG_ENABLE "true"}}
        test (core/rustfs-test opts)
        complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 10000000)))
        events (gtest/simulate test (gen/context test) (:generator test) complete)
        invokes (filter #(or (= :invoke (:type %))
                             (and (= :info (:type %)) (= :nemesis (:process %))))
                        events)]
    (is (= [:durable-put :durable-put :durable-delete :durable-put :durable-delete
            :durable-version-put :durable-version-put :durable-version-put :durable-version-put
            :durable-version-batch-delete :crash-all :restart-all :wait-cluster-ready
            :crash-final-verify :crash-final-verify :crash-final-verify :crash-final-verify]
           (mapv :f invokes)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"requires --faults crash-all"
                          (core/rustfs-test (assoc opts :faults #{}))))))

(deftest bitrot-heal-checker-test
  (let [chk (rcheck/bitrot-heal-checker)
        put {:process 0 :type :ok :f :ec-put :value {:key "ec-0" :sha256 "full-sha" :size 300000}}
        range-ok {:process 1 :type :ok :f :ec-range-get
                  :value {:key "ec-0" :start 100 :end 8291 :found? true
                          :expected-sha256 "slice-sha" :actual-sha256 "slice-sha"}}
        final-ok {:process 0 :type :ok :f :bitrot-final-verify
                  :value {:corruption-injected? true :heal-succeeded? true
                          :physical-shards-healed? true :payload-mismatches 0 :range-mismatches 0}}]
    (testing "accepts injected corruption + deep heal + physical repair + exact full & range reads"
      (is (true? (:valid? (checker/check chk nil (mk-history [put range-ok final-ok]) {})))))
    (testing "returns :unknown when corruption was never injected or heal did not succeed"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [put (assoc-in final-ok [:value :corruption-injected?] false)]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [put (assoc-in final-ok [:value :heal-succeeded?] false)]) {})))))
    (testing "rejects range-read bitrot corruption and unhealed physical on-disk shards"
      (let [bad-range (assoc-in range-ok [:value :actual-sha256] "wrong-slice")
            unhealed (assoc-in final-ok [:value :physical-shards-healed?] false)]
        (is (= :range-read-bitrot-corruption
               (-> (checker/check chk nil (mk-history [put bad-range final-ok]) {}) :errors first :type)))
        (is (= :on-disk-shards-not-physically-healed
               (-> (checker/check chk nil (mk-history [put range-ok unhealed]) {}) :errors first :type)))))
    (testing "accepts concurrent overlapping :ok and :info PUTs without false mismatch, while rejecting corrupt and stale reads"
      (let [overlapping-ok
            [{:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 1 :size 300000}}
             {:process 1 :type :invoke :f :ec-put :value {:key "ec-0" :seed 2 :size 300000}}
             {:process 2 :type :invoke :f :ec-get :value {:key "ec-0"}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-1" :size 300000 :version-id "v1"}}
             {:process 1 :type :info   :f :ec-put :value {:key "ec-0" :sha256 "sha-2" :size 300000}}
             {:process 2 :type :ok     :f :ec-get :value {:key "ec-0" :found? true :actual-sha256 "sha-2"}}
             {:process 3 :type :invoke :f :ec-get :value {:key "ec-0"}}
             {:process 3 :type :ok     :f :ec-get :value {:key "ec-0" :found? true :actual-sha256 "sha-1"}}
             final-ok]
            corrupt-digest
            (assoc-in overlapping-ok [5 :value :actual-sha256] "corrupt-unwritten-sha")
            stale-sequential
            [{:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 1 :size 300000}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-1" :size 300000}}
             {:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 2 :size 300000}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-2" :size 300000}}
             {:process 1 :type :invoke :f :ec-get :value {:key "ec-0"}}
             {:process 1 :type :ok     :f :ec-get :value {:key "ec-0" :found? true :actual-sha256 "sha-1"}}
             final-ok]
            post-quiescence-diverge
            [{:process 0 :type :invoke :f :ec-put :value {:key "ec-0" :seed 1 :size 300000}}
             {:process 0 :type :ok     :f :ec-put :value {:key "ec-0" :sha256 "sha-1" :size 300000}}
             (assoc-in final-ok [:value :objects] {"ec-0" {:found? true :sha256 "sha-1"}})
             (-> final-ok
                 (assoc-in [:value :endpoint] "http://n2:9000")
                 (assoc-in [:value :objects] {"ec-0" {:found? true :sha256 "sha-old"}}))]]
        (is (true? (:valid? (checker/check chk nil (mk-history overlapping-ok) {}))))
        (is (= :full-read-bitrot-corruption
               (-> (checker/check chk nil (mk-history corrupt-digest) {}) :errors first :type)))
        (is (= :full-read-bitrot-corruption
               (-> (checker/check chk nil (mk-history stale-sequential) {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk nil (mk-history post-quiescence-diverge) {}))))))))

(deftest batch-delete-checker-test
  (let [chk (rcheck/batch-delete-checker)
        base [{:process 0 :type :invoke :f :batch-put :value {:key "batch-plain-1"}}
              {:process 0 :type :ok     :f :batch-put :value {:key "batch-plain-1" :sha256 "p1"}}
              {:process 0 :type :invoke :f :batch-put :value {:key "batch-plain-2"}}
              {:process 0 :type :ok     :f :batch-put :value {:key "batch-plain-2" :sha256 "p2"}}
              {:process 0 :type :ok     :f :batch-put-worm :value {:key "batch-worm-0" :sha256 "w0" :version-id "v1"}}
              {:process 1 :type :invoke :f :batch-delete}
              {:process 1 :type :ok     :f :batch-delete
               :value {:requested-keys ["batch-plain-1" "batch-worm-0"]
                       :deleted [{:key "batch-plain-1"}]
                       :errors [{:key "batch-worm-0" :code "AccessDenied"}]}}]
        verify-ok {:process 0 :type :ok :f :batch-final-verify
                   :value {:endpoint "http://n1:9000"
                           :listed-keys ["batch-plain-2" "batch-worm-0"]
                           :worm-checks {"batch-worm-0" {:found? true :sha256 "w0"}}}}]
    (testing "accepts clean mixed batch delete with WORM preserved"
      (is (true? (:valid? (checker/check chk nil (mk-history (conj base verify-ok)) {})))))
    (testing "rejects WORM deleted in batch, resurrected deleted key, and lost live key"
      (let [worm-breach (assoc-in base [6 :value :deleted] [{:key "batch-plain-1"} {:key "batch-worm-0"}])
            resurrected (assoc-in verify-ok [:value :listed-keys] ["batch-plain-1" "batch-plain-2" "batch-worm-0"])
            worm-lost (assoc-in verify-ok [:value :worm-checks "batch-worm-0"] {:found? false})]
        (is (= :worm-object-deleted-in-batch
               (-> (checker/check chk nil (mk-history (conj worm-breach verify-ok)) {}) :errors first :type)))
        (is (= :batch-deleted-key-resurrected
               (-> (checker/check chk nil (mk-history (conj base resurrected)) {}) :errors first :type)))
        (is (= :batch-worm-object-lost-or-corrupt
               (-> (checker/check chk nil (mk-history (conj base worm-lost)) {}) :errors first :type)))))))

(deftest dlock-cache-coherence-checker-test
  (let [chk (rcheck/dlock-cache-coherence-checker)
        put [{:process 0 :type :invoke :f :coherence-put :value {:key "coh-0" :body "v1"}}
             {:process 0 :type :ok     :f :coherence-put :value {:key "coh-0" :sha256 "sha1"}}]
        read-ok {:process 1 :type :ok :f :coherence-read
                 :value {:key "coh-0" :found? true :head-etag "e1" :get-etag "e1"
                         :head-len 2 :get-len 2 :sha256 "sha1" :range-ok? true}}
        final-ok {:process 0 :type :ok :f :coherence-final-verify
                  :value {:endpoint "http://n1:9000"
                          :objects {"coh-0" {:found? true :sha256 "sha1"}}
                          :leaked-locks []}}]
    (testing "accepts coherent Head/Get/Range and zero leaked locks"
      (is (true? (:valid? (checker/check chk nil (mk-history (concat put [read-ok final-ok])) {})))))
    (testing "allows cross-request Head/Get ETag transition only when a concurrent mutation overlaps the read"
      (let [concurrent-history
            (mk-history
             (concat put
                     [{:process 1 :type :invoke :f :coherence-read :value {:key "coh-0"}}
                      {:process 2 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "v2"}}
                      {:process 2 :type :ok     :f :coherence-put  :value {:key "coh-0" :sha256 "sha2"}}
                      {:process 1 :type :ok     :f :coherence-read
                       :value {:key "coh-0" :found? true :head-etag "e1" :get-etag "e2" :range-etag "e2"
                               :head-len 2 :get-len 2 :sha256 "sha2" :range-ok? true}}
                      (assoc-in final-ok [:value :objects "coh-0" :sha256] "sha2")]))
            corrupt-same-etag-range
            (assoc-in concurrent-history [5 :value :range-ok?] false)]
        (is (true? (:valid? (checker/check chk nil concurrent-history {}))))
        (is (= :range-get-content-mismatch
               (-> (checker/check chk nil corrupt-same-etag-range {}) :errors first :type)))))
    (testing "accepts indeterminate (:info) PutObject and CopyObject that finish after SIGCONT resume"
      (let [resumed-history
            (mk-history
             [{:process 0 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "v1"}}
              {:process 0 :type :ok     :f :coherence-put  :value {:key "coh-0" :sha256 "sha1"}}
              ;; Worker 1 times out on paused node while writing sha-paused, before Worker 2 commits sha2
              {:process 1 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "vpaused"}}
              {:process 1 :type :info   :f :coherence-put  :value {:key "coh-0" :sha256 "sha-paused"}}
              ;; Worker 3 times out on CopyObject from coh-0 -> coh-copy-0
              {:process 3 :type :invoke :f :coherence-copy :value {:src-key "coh-0" :dst-key "coh-copy-0"}}
              {:process 3 :type :info   :f :coherence-copy :value {:src-key "coh-0" :dst-key "coh-copy-0"}}
              {:process 2 :type :invoke :f :coherence-put  :value {:key "coh-0" :body "v2"}}
              {:process 2 :type :ok     :f :coherence-put  :value {:key "coh-0" :sha256 "sha2"}}
              ;; After SIGCONT, Worker 1 and Worker 3 complete on the resumed server
              {:process 0 :type :ok     :f :coherence-final-verify
               :value {:endpoint "http://n1:9000"
                       :objects {"coh-0" {:found? true :sha256 "sha-paused"}
                                 "coh-copy-0" {:found? true :sha256 "sha2"}}
                       :leaked-locks []}}])]
        (is (true? (:valid? (checker/check chk nil resumed-history {}))))))
    (testing "rejects acknowledged CopyObject from a deleted source with no legal digest"
      (let [bad-copy-history
            (mk-history
             [{:process 0 :type :invoke :f :coherence-put    :value {:key "coh-0" :body "v1"}}
              {:process 0 :type :ok     :f :coherence-put    :value {:key "coh-0" :sha256 "sha1"}}
              {:process 0 :type :invoke :f :coherence-delete :value {:key "coh-0"}}
              {:process 0 :type :ok     :f :coherence-delete :value {:key "coh-0"}}
              {:process 1 :type :invoke :f :coherence-copy   :value {:src-key "coh-0" :dst-key "coh-copy-0"}}
              {:process 1 :type :ok     :f :coherence-copy   :value {:key "coh-copy-0" :src-key "coh-0"}}
              {:process 0 :type :ok     :f :coherence-final-verify
               :value {:endpoint "http://n1:9000"
                       :objects {"coh-0" {:found? false}
                                 "coh-copy-0" {:found? true :sha256 "bogus-sha"}}
                       :leaked-locks []}}])]
        (is (= :copy-from-deleted-or-missing-source
               (-> (checker/check chk nil bad-copy-history {}) :errors first :type)))))
    (testing "rejects Head/Get ETag mismatch, stale cached overwrite, and orphaned distributed locks"
      (is (= :head-get-etag-mismatch
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in read-ok [:value :head-etag] "stale") final-ok])) {})
                 :errors first :type)))
      (is (= :stale-cached-overwrite-value
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in final-ok [:value :objects "coh-0" :sha256] "old")])) {})
                 :errors first :type)))
      (is (= :orphaned-distributed-locks-after-heal
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in final-ok [:value :leaked-locks] [{"resource" "jepsen/coh-0"}])])) {})
                 :errors first :type))))))

(deftest bucket-lifecycle-checker-test
  (let [chk (rcheck/bucket-lifecycle-checker)
        ops [{:process 0 :type :invoke :f :create-bucket :value {:bucket "b-0"}}
             {:process 0 :type :ok     :f :create-bucket :value {:bucket "b-0"}}
             {:process 0 :type :invoke :f :create-bucket :value {:bucket "b-1"}}
             {:process 0 :type :ok     :f :create-bucket :value {:bucket "b-1"}}
             {:process 0 :type :invoke :f :delete-bucket :value {:bucket "b-1"}}
             {:process 0 :type :ok     :f :delete-bucket :value {:bucket "b-1"}}
             {:process 1 :type :ok     :f :recreate-bucket :value {:bucket "b-rec"}}]
        verify-ok {:process 0 :type :ok :f :bucket-final-verify
                   :value {:endpoint "http://n1:9000"
                           :buckets ["b-0" "b-rec"]
                           :stale-objects-in-recreated {"b-rec" []}}}]
    (testing "accepts clean bucket lifecycle and clean recreate"
      (is (true? (:valid? (checker/check chk nil (mk-history (conj ops verify-ok)) {})))))
    (testing "rejects non-empty bucket deletion, resurrected bucket (#9647), and stale object ghosting"
      (let [non-empty (conj ops {:process 1 :type :ok :f :delete-non-empty-bucket :value {:bucket "b-guard"}} verify-ok)
            resurrected (conj ops (assoc-in verify-ok [:value :buckets] ["b-0" "b-1" "b-rec"]))
            ghost (conj ops (assoc-in verify-ok [:value :stale-objects-in-recreated "b-rec"] ["pre-delete-ghost"]))]
        (is (= :non-empty-bucket-deleted (-> (checker/check chk nil (mk-history non-empty) {}) :errors first :type)))
        (is (= :deleted-bucket-resurrected (-> (checker/check chk nil (mk-history resurrected) {}) :errors first :type)))
        (is (= :old-objects-resurrected-after-bucket-recreate (-> (checker/check chk nil (mk-history ghost) {}) :errors first :type)))))))

(deftest hdd-slow-disk-checker-test
  (let [chk (rcheck/hdd-slow-disk-checker)
        put [{:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 1 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s1" :latency-ms 42.5}}]
        read-ok {:process 1 :type :ok :f :hdd-get
                 :value {:key "hdd-k-0" :found? true :actual-sha256 "s1" :valid-shas #{"s1"} :latency-ms 18.0}}
        final-ok {:process 0 :type :ok :f :hdd-final-verify
                  :value {:endpoint "http://n1:9000"
                          :objects {"hdd-k-0" {:found? true :sha256 "s1"}}
                          :scanner-concurrency-limit 4}}
        start {:process :nemesis :type :info :f :slow-disk
               :value {:node "n1" :dir "/var/lib/rustfs/data1" :mode "cgroup-v2" :maj-min "7:0"}}
        end {:process :nemesis :type :info :f :restore-slow-disk
             :value [["n1" "/var/lib/rustfs/data1"]]}
        during (concat put [(assoc read-ok :type :invoke) read-ok])
        run #(checker/check chk {:nodes ["n1"] :topology :1x4} (mk-history %) {})]
    (testing "accepts zero-loss HDD slow-disk run with recovered scanner concurrency"
      (doseq [ops [(concat during [final-ok]) (concat [start end] during [final-ok])
                   (concat [start] during [final-ok end]) (concat [start] during [final-ok])
                   (concat [(assoc-in start [:value :maj-min] nil)] during [end final-ok])
                   (concat [start] during [(assoc end :value []) final-ok])
                   (concat [start] during [end (assoc-in final-ok [:value :objects] {})])]]
        (is (= :unknown (:valid? (run ops))) (pr-str ops)))
      (is (true? (:valid? (run (concat [start] during [end start end final-ok])))))
      (is (= :unknown (:valid? (run (concat [start] during [end start final-ok])))))
      (is (= :unknown (:valid? (run (concat [start] during [start end final-ok])))))
      (is (= :unknown (:valid? (run (concat [start] during [end start final-ok end])))))
      (let [res (run (concat [start] during [end final-ok]))]
        (is (true? (:valid? res)))
        (is (= 42.5 (get-in res [:put-latency-ms :p50])))))
    (testing "returns :unknown if reads or puts or final verifies are absent"
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (concat put [final-ok])) {})))))
    (testing "rejects lost write, mid-run corrupt read, pinned scanner concurrency, and node divergence"
      (is (= :hdd-slow-disk-lost-acknowledged-write
             (-> (checker/check chk nil (mk-history (concat put [read-ok (assoc-in final-ok [:value :objects "hdd-k-0"] {:found? false})])) {})
                 :errors first :type)))
      (is (= :hdd-mid-run-corrupt-read
             (-> (checker/check chk nil (mk-history (concat put [(assoc-in read-ok [:value :actual-sha256] "bad") final-ok])) {})
                 :errors first :type)))
      (is (= :scanner-concurrency-stuck-at-one-after-slow-disk
             (-> (checker/check chk nil (mk-history (concat put [read-ok (assoc-in final-ok [:value :scanner-concurrency-limit] 1)])) {})
                 :errors first :type))))
    (testing "accepts overlapping in-flight :ok/:info PUTs observed by concurrent GETs, while rejecting corrupt and stale reads"
      (let [concurrent-ok
            [{:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 1 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s1" :latency-ms 20.0}}
             {:process 2 :type :invoke :f :hdd-get :value {:key "hdd-k-0"}}
             {:process 1 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 2 :size 32768}}
             {:process 1 :type :info   :f :hdd-put :value {:key "hdd-k-0" :sha256 "s2"}}
             ;; Even if client snapshotted stale :valid-shas #{"s1"} pre-read, history shows s2 overlapped!
             {:process 2 :type :ok     :f :hdd-get :value {:key "hdd-k-0" :found? true :actual-sha256 "s2" :valid-shas #{"s1"} :latency-ms 30.0}}
             (assoc-in final-ok [:value :objects "hdd-k-0"] {:found? true :sha256 "s2"})]
            corrupt-concurrent
            (assoc-in concurrent-ok [5 :value :actual-sha256] "unwritten-corrupt")
            stale-after-overwrite
            [{:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 1 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s1" :latency-ms 10.0}}
             {:process 0 :type :invoke :f :hdd-put :value {:key "hdd-k-0" :seed 2 :size 32768}}
             {:process 0 :type :ok     :f :hdd-put :value {:key "hdd-k-0" :sha256 "s2" :latency-ms 10.0}}
             {:process 2 :type :invoke :f :hdd-get :value {:key "hdd-k-0"}}
             {:process 2 :type :ok     :f :hdd-get :value {:key "hdd-k-0" :found? true :actual-sha256 "s1" :valid-shas #{"s1" "s2"} :latency-ms 15.0}}
             (assoc-in final-ok [:value :objects "hdd-k-0"] {:found? true :sha256 "s2"})]]
        (is (true? (:valid? (run (concat [start] (butlast concurrent-ok) [end (last concurrent-ok)])))))
        (is (= :hdd-mid-run-corrupt-read
               (-> (checker/check chk nil (mk-history corrupt-concurrent) {}) :errors first :type)))
        (is (= :hdd-mid-run-corrupt-read
               (-> (checker/check chk nil (mk-history stale-after-overwrite) {}) :errors first :type)))))))

(deftest unversioned-overwrite-recovery-checker-test
  (let [chk (rcheck/unversioned-overwrite-recovery-checker)
        base [{:process 0 :type :ok :f :witnessed-overwrite-heal-probe
               :value {:key "ovr-witnessed-0" :v1-sha256 "sha-v1" :actual-sha256 "sha-v1"
                       :found? true :heal-succeeded? true
                       :residue-checked? true :residual-backup-files [] :residual-receipt-files []}}
              {:process 0 :type :ok :f :unwitnessed-clock-skew-probe
               :value {:key "ovr-clockskew-0" :v1-sha256 "sha-v1" :v2-sha256 "sha-v2"
                       :found? false :failed-closed? true :status 503 :returned-sha256 nil :rolled-back-to-v1? false}}
              {:process 0 :type :ok :f :consecutive-failed-overwrite-probe
               :value {:key "ovr-consec-v4v3-0" :rq 2 :wq 3
                       :v2-sha256 "sha-v2" :v3-sha256 "sha-v3" :v4-sha256 "sha-v4"
                       :committed-shas ["sha-v2" "sha-v4"]
                       :found? false :failed-closed? true :status 503 :returned-sha256 nil :resurrected-v3? false}}
              {:process 1 :type :ok :f :delayed-undo-race-probe
               :value {:key "ovr-race-undo-0" :older-sha256 "sha-v1" :newer-sha256 "sha-new"
                       :actual-sha256 "sha-new" :clobbered-to-older? false
                       :expected-tag-count 2 :get-tag-count 2 :head-tag-count 2
                       :expected-tags {"race" "post-undo" "owner" "jepsen"}
                       :actual-tags {"race" "post-undo" "owner" "jepsen"}}}
              {:process 1 :type :ok :f :ec2-split-slowtail-probe
               :value {:key "ovr-ec2-slowtail-0" :topology :2x2 :drives 4 :parity 2 :rq 2 :wq 3 :ec2-2plus2? true
                       :required-offline 2 :target-slots [["n1" "/data1"] ["n1" "/data2"]]
                       :faulted-slots [["n1" "/data1"] ["n1" "/data2"]]
                       :restored-slots [["n1" "/data2"] ["n1" "/data1"]]
                       :sub-w-attempt {:outcome :http-rejected :status 503}
                       :sub-w-write-acknowledged? false :converged? true :expected-sha256 "sha-ec2"
                       :endpoint-shas {"http://n1:9000" "sha-ec2" "http://n2:9000" "sha-ec2"}}}
              {:process 0 :type :ok :f :overwrite-restart-barrier :value {:restarted? true :nodes ["n1" "n2"]}}
              {:process 0 :type :ok :f :versioned-tag-restart-verify
               :value {:endpoint "http://n1:9000"
                       :versions [{:key "ver-tagged-0" :version-id "v1" :found? true
                                   :expected-sha256 "s1" :actual-sha256 "s1"
                                   :expected-tag-count 2 :get-tag-count 2 :head-tag-count 2
                                   :expected-tags {"a" "1" "b" "2"} :actual-tags {"a" "1" "b" "2"}}
                                  {:key "ver-tagged-0" :version-id "v2" :found? true
                                   :expected-sha256 "s2" :actual-sha256 "s2"
                                   :expected-tag-count 3 :get-tag-count 3 :head-tag-count 3
                                   :expected-tags {"a" "1" "b" "2" "c" "3"} :actual-tags {"a" "1" "b" "2" "c" "3"}}]}}
              {:process 1 :type :ok :f :versioned-tag-restart-verify
               :value {:endpoint "http://n2:9000"
                       :versions [{:key "ver-tagged-0" :version-id "v1" :found? true
                                   :expected-sha256 "s1" :actual-sha256 "s1"
                                   :expected-tag-count 2 :get-tag-count 2 :head-tag-count 2
                                   :expected-tags {"a" "1" "b" "2"} :actual-tags {"a" "1" "b" "2"}}
                                  {:key "ver-tagged-0" :version-id "v2" :found? true
                                   :expected-sha256 "s2" :actual-sha256 "s2"
                                   :expected-tag-count 3 :get-tag-count 3 :head-tag-count 3
                                   :expected-tags {"a" "1" "b" "2" "c" "3"} :actual-tags {"a" "1" "b" "2" "c" "3"}}]}}
              {:process 0 :type :ok :f :overwrite-final-verify
               :value {:endpoint "http://n1:9000" :residue-checked? true
                       :residual-backup-files [] :residual-receipt-files []
                       :objects {"ovr-witnessed-0" {:found? true :sha256 "sha-v1"}
                                 "ovr-race-undo-0" {:found? true :sha256 "sha-new"}
                                 "ovr-ec2-slowtail-0" {:found? true :sha256 "sha-ec2"}}}}
              {:process 1 :type :ok :f :overwrite-final-verify
               :value {:endpoint "http://n2:9000" :residue-checked? true
                       :residual-backup-files [] :residual-receipt-files []
                       :objects {"ovr-witnessed-0" {:found? true :sha256 "sha-v1"}
                                 "ovr-race-undo-0" {:found? true :sha256 "sha-new"}
                                 "ovr-ec2-slowtail-0" {:found? true :sha256 "sha-ec2"}}}}]
        topology {:topology :2x2 :nodes ["n1" "n2"] :s3-port 9000}
        seed {:process 0 :type :ok :f :versioned-tag-seed
              :value {:seeded-versions 2
                      :pre-restart-tag-counts [{:version-id "v1" :get-tag-count 2 :head-tag-count 2}
                                               {:version-id "v2" :get-tag-count 3 :head-tag-count 3}]}}
        check (fn [ops] (checker/check chk topology (mk-history (cons seed ops)) {}))
        [restart tags-n1 tags-n2 objects-n1 objects-n2] (subvec base 5)]
    (testing "the restart can establish the expected nodes for offline rechecking"
      (is (true? (:valid? (checker/check chk nil (mk-history (cons seed base)) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (cons seed (update-in base [5 :value] dissoc :nodes))) {})))))
    (testing "missing setup, fault evidence or incomplete restarts cannot pass"
      (doseq [ops [base (cons (assoc seed :type :fail) base)
                   (cons (assoc-in seed [:value :pre-restart-tag-counts 0 :get-tag-count] 1) base)
                   (cons (assoc-in seed [:value :seeded-versions] 3) base)]]
        (is (= :unknown (:valid? (checker/check chk topology (mk-history ops) {})))))
      (doseq [ops [(update-in base [1 :value] dissoc :status)
                   (assoc-in base [2 :value :status] 404)
                   (assoc-in base [5 :value :nodes] ["n1"])
                   (assoc base 4 restart 5 (nth base 4))
                   (update-in base [4 :value] dissoc :expected-sha256)
                   (update-in base [4 :value :faulted-slots] pop)
                   (update-in base [4 :value :restored-slots] pop)
                   (assoc-in base [4 :value :sub-w-attempt :outcome] :indeterminate)
                   (update-in base [4 :value :endpoint-shas] dissoc "http://n2:9000")
                   (into [(assoc-in (first base) [:value :residue-checked?] false)] base)]]
        (is (= :unknown (:valid? (check ops))))))
    (testing "ordinary overwrites under load must survive on every endpoint"
      (let [put {:process 0 :type :ok :f :overwrite-put :value {:key "put" :sha256 "new"}}
            returned (fn [sha]
                       (map #(if (= :overwrite-final-verify (:f %))
                               (assoc-in % [:value :objects "put"] {:found? true :sha256 sha}) %) base))]
        (is (true? (:valid? (check (cons put (returned "new"))))))
        (is (= :unknown (:valid? (check (cons put base)))))
        (is (= :acknowledged-overwrite-lost
               (-> (check (cons put (returned "old"))) :errors first :type)))))
    (testing "both post-restart phases require independent evidence from each configured endpoint"
      (let [result (check base)]
        (is (true? (:valid? result)))
        (is (= 2 (:verified-endpoints result) (:tag-restart-verifies result)))
        (is (= #{} (:missing-final-endpoints result) (:missing-tag-endpoints result))))
      (doseq [[index count-key missing-key] [[7 :tag-restart-verifies :missing-tag-endpoints]
                                            [9 :verified-endpoints :missing-final-endpoints]]
              :let [op (nth base index)]
              [scenario replacement]
              [[:missing nil]
               [:no-response (assoc op :process 3 :type :invoke :value nil)]
               [:failed (assoc op :type :fail :error [:timeout] :value nil)]
               [:indeterminate (assoc op :type :info :error [:timeout])]
               [:duplicate (assoc-in op [:value :endpoint] "http://n1:9000")]
               [:unexpected (assoc-in op [:value :endpoint] "http://n3:9000")]
               [:wrong-port (assoc-in op [:value :endpoint] "http://n2:9001")]
               [:unattributed (update op :value dissoc :endpoint)]]]
        (testing (str (:f op) " " scenario)
          (let [result (check (keep identity (assoc base index replacement)))]
            (is (= :unknown (:valid? result)))
            (is (= 1 (count-key result)))
            (is (= #{"http://n2:9000"} (missing-key result))))))
      (testing "a later duplicate cannot erase a failed final operation"
        (doseq [op [tags-n1 objects-n2] t [:info :fail]]
          (is (= :unknown (:valid? (check (conj base (assoc op :type t :value nil) op)))))))
      (let [result (check (conj base tags-n1 objects-n2))]
        (is (true? (:valid? result)))
        (is (= 2 (:verified-endpoints result) (:tag-restart-verifies result)))))
    (testing "endpoint identity uses the configured node names and S3 port"
      (let [opts (assoc topology :nodes [:n1 'n2] :s3-port 9100)
            ops (-> base
                    (assoc-in [4 :value :endpoint-shas] {"http://n1:9100" "sha-ec2" "http://n2:9100" "sha-ec2"})
                    (assoc-in [5 :value :nodes] (:nodes opts))
                    (assoc-in [6 :value :endpoint] "http://n1:9100")
                    (assoc-in [7 :value :endpoint] "http://n2:9100")
                    (assoc-in [8 :value :endpoint] "http://n1:9100")
                    (assoc-in [9 :value :endpoint] "http://n2:9100"))]
        (is (true? (:valid? (checker/check chk opts (mk-history (cons seed ops)) {}))))))
    (testing "an incomplete observation is not evidence of either survival or loss"
      (doseq [ops [(update-in base [0 :value] dissoc :v1-sha256)
                   (update-in base [3 :value] dissoc :newer-sha256)
                   (assoc-in base [7 :value :versions] [])
                   (update-in base [7 :value :versions] pop)
                   (assoc-in base [7 :value :versions 1] (get-in tags-n2 [:value :versions 0]))
                   (assoc-in base [7 :value :versions 0 :actual-sha256] "")
                   (update-in base [7 :value :versions 0] dissoc :actual-tags)
                   (update-in base [9 :value] dissoc :objects)
                   (assoc-in base [9 :value :objects] {})
                   (update-in base [9 :value :objects] dissoc "ovr-race-undo-0")
                   (assoc-in base [9 :value :objects "ovr-race-undo-0" :sha256] "")
                   (update-in base [9 :value :objects "ovr-witnessed-0"] dissoc :found?)
                   (assoc-in base [9 :value :residue-checked?] false)]]
        (let [result (check ops)]
          (is (= :unknown (:valid? result)))
          (is (empty? (:errors result))))))
    (testing "observed data loss still fails when another endpoint did not respond"
      (doseq [[index error path value]
              [[8 :post-restart-overwrite-lost [:objects "ovr-race-undo-0"] {:found? false}]
               [8 :post-restart-overwrite-lost [:objects "ovr-race-undo-0" :sha256] "sha-v1"]
               [8 :healed-overwrite-lost-after-restart [:objects "ovr-witnessed-0" :sha256] "sha-v2"]
               [8 :post-restart-ec2-overwrite-lost [:objects "ovr-ec2-slowtail-0"] {:found? false}]
               [6 :post-restart-get-tag-count-mismatch [:versions 0 :get-tag-count] 0]
               [6 :post-restart-tagged-object-lost [:versions 1 :found?] false]]]
        (let [result (check (-> base
                                (assoc-in (into [index :value] path) value)
                                (assoc-in [(inc index) :type] :fail)))]
          (is (false? (:valid? result)))
          (is (some #(and (= error (:type %)) (= "http://n1:9000" (:endpoint %)))
                    (:errors result))))))
    (testing "agreement on pre-overwrite EC:2 bytes after restart still violates the final PUT"
      (let [stale #(assoc-in % [:value :objects "ovr-ec2-slowtail-0" :sha256] "sha-before-final-put")
            result (check (into (subvec base 0 8) (map stale [objects-n1 objects-n2])))]
        (is (false? (:valid? result)))
        (is (= #{"http://n1:9000" "http://n2:9000"}
               (set (keep #(when (= :post-restart-ec2-overwrite-lost (:type %)) (:endpoint %))
                          (:errors result)))))))
    (testing "a verification started during restart cannot prove post-restart recovery"
      (let [invoke #(assoc % :type :invoke :value nil)
            before (conj (subvec base 0 5) (invoke restart))
            after [tags-n1 tags-n2 objects-n1 objects-n2]]
        (is (true? (:valid? (check (concat before [restart] (mapcat #(vector (invoke %) %) after))))))
        (doseq [early [tags-n2 objects-n2]]
          (is (= :unknown (:valid? (check (concat before [(invoke early) restart early]
                                                 (remove #{early} after)))))))))
    (testing "unanimous stale or missing data after restart violates the acknowledged overwrite"
      (doseq [actual [{:found? true :sha256 "sha-v1"} {:found? false} nil]]
        (let [history (mapv #(if (= :overwrite-final-verify (:f %))
                               (assoc-in % [:value :objects "ovr-race-undo-0"] actual)
                               %) base)
              result (checker/check chk nil (mk-history history) {})]
          (is (false? (:valid? result)))
          (is (= ["http://n1:9000" "http://n2:9000"]
                 (mapv :endpoint (filter #(= :post-restart-overwrite-lost (:type %)) (:errors result))))))))
    (testing ":unknown when any required probe or residue check is missing"
      (doseq [f [:witnessed-overwrite-heal-probe :unwitnessed-clock-skew-probe
                 :consecutive-failed-overwrite-probe :delayed-undo-race-probe
                 :ec2-split-slowtail-probe :versioned-tag-restart-verify :overwrite-final-verify]]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history (remove #(= f (:f %)) base)) {}))) f))
      (is (= :unknown (:valid? (checker/check chk nil (mk-history (assoc-in base [0 :value :residue-checked?] false)) {})))))
    (testing "require a successful restart between healing and verification"
      (doseq [history [(remove #(= :overwrite-restart-barrier (:f %)) base)
                       (assoc-in base [5 :value :restarted?] false)
                       (assoc-in base [5 :type] :fail)
                       (conj (vec (keep-indexed #(when (not= 5 %1) %2) base)) (nth base 5))]]
        (is (= :unknown (:valid? (checker/check chk nil (mk-history history) {}))))))
    (testing "all final readers can agree on a resurrected or missing generation"
      (doseq [actual [{:found? true :sha256 "sha-v2"} {:found? false} nil]]
        (let [history (mapv #(if (= :overwrite-final-verify (:f %))
                               (assoc-in % [:value :objects "ovr-witnessed-0"] actual)
                               %) base)
              result (checker/check chk nil (mk-history history) {})]
          (is (false? (:valid? result)))
          (is (= [:healed-overwrite-lost-after-restart :healed-overwrite-lost-after-restart]
                 (mapv :type (:errors result)))))))
    (testing "FAIL on unwitnessed V1 rollback, uncommitted V3 resurrection, backup/receipt residue, delayed undo clobber, tag-count loss, and EC:2 slowtail divergence"
      (let [v1-rollback (assoc-in base [1 :value]
                                  {:key "ovr-clockskew-0" :v1-sha256 "sha-v1" :v2-sha256 "sha-v2"
                                   :found? true :failed-closed? false :returned-sha256 "sha-v1" :rolled-back-to-v1? true})
            v3-resurrect (assoc-in base [2 :value]
                                   {:key "ovr-consec-v4v3-0" :v3-sha256 "sha-v3" :committed-shas ["sha-v2" "sha-v4"]
                                    :found? true :failed-closed? false :returned-sha256 "sha-v3" :resurrected-v3? true})
            bkp-residue (assoc-in base [0 :value :residual-backup-files] ["n1:/var/lib/rustfs/data1/b/k/d/xl.meta.bkp"])
            rcpt-residue (assoc-in base [0 :value :residual-receipt-files] ["n1:/var/lib/rustfs/data1/b/k/d/xl.meta.overwrite-aborted"])
            undo-clobber (assoc-in base [3 :value :actual-sha256] "sha-v1")
            undo-strip-tags (assoc-in base [3 :value :head-tag-count] 0)
            get-tag-bad (assoc-in base [6 :value :versions 1 :get-tag-count] 0)
            head-tag-bad (assoc-in base [6 :value :versions 0 :head-tag-count] nil)
            ec2-subw (assoc-in base [4 :value :sub-w-write-acknowledged?] true)
            ec2-diverge (assoc-in base [4 :value :endpoint-shas "http://n2:9000"] "sha-stale")
            final-diverge (assoc-in base [9 :value :objects "ovr-ec2-slowtail-0" :sha256] "sha-diverged")]
        (is (= :unwitnessed-clock-skew-v1-rollback (-> (checker/check chk nil (mk-history v1-rollback) {}) :errors first :type)))
        (is (= :consecutive-overwrite-uncommitted-v3-resurrected (-> (checker/check chk nil (mk-history v3-resurrect) {}) :errors first :type)))
        (is (= :overwrite-backup-residue-after-heal (-> (checker/check chk nil (mk-history bkp-residue) {}) :errors first :type)))
        (is (= :overwrite-abort-receipt-residue-after-heal (-> (checker/check chk nil (mk-history rcpt-residue) {}) :errors first :type)))
        (is (= :delayed-undo-clobbered-newer-put (-> (checker/check chk nil (mk-history undo-clobber) {}) :errors first :type)))
        (is (= :delayed-undo-stripped-newer-tags (-> (checker/check chk nil (mk-history undo-strip-tags) {}) :errors first :type)))
        (is (= :post-restart-get-tag-count-mismatch (-> (checker/check chk nil (mk-history get-tag-bad) {}) :errors first :type)))
        (is (= :post-restart-head-tag-count-mismatch (-> (checker/check chk nil (mk-history head-tag-bad) {}) :errors first :type)))
        (is (= :ec2-sub-w-write-acknowledged (-> (checker/check chk nil (mk-history ec2-subw) {}) :errors first :type)))
        (is (= :ec2-slowtail-convergence-failed (-> (checker/check chk nil (mk-history ec2-diverge) {}) :errors first :type)))
        (is (= :overwrite-cross-node-divergence (-> (checker/check chk nil (mk-history final-diverge) {}) :errors first :type)))))))

(deftest unversioned-overwrite-recovery-tag-count-client-test
  (testing "UnversionedOverwriteRecoveryClient seeds versioned tagged objects and verifies GET/HEAD :tag-count across restart"
    (let [wl (stw/unversioned-overwrite-recovery-workload {:bucket "ovr-bkt"})
          c (assoc (:client wl) :conn :mock-conn :http :mock-http :node "n1" :endpoint "http://n1:9000")
          seq-v (atom 0)
          versions (atom {})]
      (with-redefs [s3/put-object! (fn [_ _ k body & _]
                                     (let [vid (str "vid-" (swap! seq-v inc))
                                           sha (s3/sha256-hex body)]
                                       (swap! versions assoc [k vid] {:sha256 sha :tags {}})
                                       {:version-id vid :sha256 sha :etag vid}))
                    s3/put-object-tagging! (fn [_ _ k tags & {:keys [version-id]}]
                                             (swap! versions assoc-in [[k version-id] :tags] tags)
                                             :ok)
                    s3/get-object! (fn [_ _ k & {:keys [version-id]}]
                                     (let [{:keys [sha256 tags]} (get @versions [k version-id])]
                                       {:sha256 sha256 :version-id version-id :tag-count (count tags)}))
                    s3/head-object! (fn [_ _ k & {:keys [version-id]}]
                                      {:version-id version-id
                                       :tag-count (count (get-in @versions [[k version-id] :tags]))})
                    s3/get-object-tagging! (fn [_ _ k & {:keys [version-id]}]
                                             (get-in @versions [[k version-id] :tags]))]
        (let [seed-op (client/invoke! c {:topology :4x1 :nodes ["n1" "n2" "n3" "n4"] :s3-port 9000}
                                      {:type :invoke :f :versioned-tag-seed})
              verify-op (client/invoke! c {:topology :4x1 :nodes ["n1" "n2" "n3" "n4"] :s3-port 9000}
                                        {:type :invoke :f :versioned-tag-restart-verify})]
          (is (= :ok (:type seed-op)))
          (is (= 2 (get-in seed-op [:value :seeded-versions])))
          (is (= :ok (:type verify-op)))
          (is (= [[2 2] [3 3]]
                 (mapv (juxt :get-tag-count :head-tag-count) (get-in verify-op [:value :versions])))))))))

(deftest unversioned-overwrite-recovery-isolation-and-geometry-test
  (testing "overwrite-split-geometry stages k_new = R = W - 1 on 1x4 (2/4), 2x2 (2/4), 3x2 (3/6), 4x2 (4/8), and 2x4 (4/8)"
    (let [g1x4 (stw/overwrite-split-geometry {:topology :1x4})
          g2x2 (stw/overwrite-split-geometry {:topology :2x2})
          g3x2 (stw/overwrite-split-geometry {:topology :3x2})
          g4x2 (stw/overwrite-split-geometry {:topology :4x2})
          g2x4 (stw/overwrite-split-geometry {:topology :2x4})
          g4x4 (stw/overwrite-split-geometry {:topology :4x4})]
      (is (= 2 (:sub-w-count g1x4)))
      (is (= (:rq g1x4) (:sub-w-count g1x4)))
      (is (= (dec (:wq g1x4)) (:sub-w-count g1x4)))
      (is (true? (:ec2-2plus2? g1x4)))
      (is (= 2 (:sub-w-count g2x2)))
      (is (= (:rq g2x2) (:sub-w-count g2x2)))
      (is (= (dec (:wq g2x2)) (:sub-w-count g2x2)))
      (is (true? (:ec2-2plus2? g2x2)))
      (is (= 3 (:sub-w-count g3x2)))
      (is (= (:rq g3x2) (:sub-w-count g3x2)))
      (is (= (dec (:wq g3x2)) (:sub-w-count g3x2)))
      (is (= 4 (:sub-w-count g4x2)))
      (is (= (:rq g4x2) (:sub-w-count g4x2)))
      (is (= (dec (:wq g4x2)) (:sub-w-count g4x2)))
      (is (= 4 (:sub-w-count g2x4)))
      (is (= 5 (:sub-w-count g4x4)))))

  (testing "serialized-wait-bucket-heal! retries HTTP 409 HealAlreadyRunning and succeeds"
    (let [calls (atom 0)
          lock (Object.)]
      (with-redefs [admin/wait-bucket-heal!
                    (fn [_]
                      (if (< (swap! calls inc) 3)
                        {:status 409 :body "HealAlreadyRunning"}
                        {:status 200 :body "{\"summary\":\"finished\"}"}))]
        (let [resp (stw/serialized-wait-bucket-heal! lock {:bucket "b"} 1)]
          (is (= 200 (:status resp)))
          (is (= 3 @calls))))))

  (testing "UnversionedOverwriteRecoveryClient allocates unique keys per probe and invokes object-scoped non-recursive heal"
    (let [wl (stw/unversioned-overwrite-recovery-workload {:bucket "ovr-bkt"})
          cl (assoc (:client wl) :conn :mock-conn :http :mock-http :node "n1" :endpoint "http://n1:9000")
          put-keys (atom [])
          heal-calls (atom [])]
      (with-redefs [s3/put-object! (fn [_ _ k body & _]
                                     (swap! put-keys conj k)
                                     {:sha256 (s3/sha256-hex body) :etag "e"})
                    s3/get-object! (fn [_ _ k & _]
                                     (let [id (Long/parseLong (re-find #"\d+$" k))
                                           p1 (s3/deterministic-payload-bytes (+ 101 (* 10 id))
                                                                              (topo/non-inline-object-bytes :3x2 false))]
                                       {:sha256 (s3/sha256-hex p1) :etag "e" :bytes p1}))
                    c/on-nodes (fn [_ _ _] {"n1" "" "n2" "" "n3" ""})
                    admin/wait-bucket-heal! (fn [opts]
                                              (swap! heal-calls conj (select-keys opts [:bucket :prefix :recursive?]))
                                              {:status 200 :body "{\"summary\":\"finished\"}"})]
        (let [test-map {:topology :3x2 :nodes ["n1" "n2" "n3"] :s3-port 9000}
              op1 (client/invoke! cl test-map {:type :invoke :f :witnessed-overwrite-heal-probe :value {:probe-id 1}})
              op2 (client/invoke! cl test-map {:type :invoke :f :witnessed-overwrite-heal-probe :value {:probe-id 2}})]
          (is (= :ok (:type op1)))
          (is (= :ok (:type op2)))
          (is (= "ovr-witnessed-1" (get-in op1 [:value :key])))
          (is (= "ovr-witnessed-2" (get-in op2 [:value :key])))
          (is (= #{"ovr-witnessed-1" "ovr-witnessed-2"} (set @put-keys)))
          (is (= #{"ovr-witnessed-1" "ovr-witnessed-2"} (:witnessed-keys @(:state cl))))
          (is (= [{:bucket "ovr-bkt" :prefix "ovr-witnessed-1" :recursive? false}
                  {:bucket "ovr-bkt" :prefix "ovr-witnessed-2" :recursive? false}]
                 @heal-calls))))))

  (testing "wait-overwrite-residue-cleared! polls until async rollback residue clears and triggers reheal once if needed"
    (let [scans (atom 0)
          reheals (atom 0)
          slots [{:node "n1" :drive-idx 1 :dir "/var/lib/rustfs/data1"}]]
      (with-redefs [c/on-nodes
                    (fn [_ _ _]
                      (if (<= (swap! scans inc) 2)
                        {"n1" "BKP|/var/lib/rustfs/data1/b/k/uuid/xl.meta.bkp\nRCPT|/var/lib/rustfs/data1/b/k/uuid/xl.meta.overwrite-aborted\n"}
                        {"n1" ""}))]
        (let [res (stw/wait-overwrite-residue-cleared!
                   {:nodes ["n1"]} slots "b" "k"
                   {:max-wait-ms 2000 :poll-ms 1 :reheal-fn #(swap! reheals inc)})]
          (is (true? (:residue-checked? res)))
          (is (empty? (:residual-backup-files res)))
          (is (empty? (:residual-receipt-files res)))
          (is (= 3 @scans))
          (is (= 1 @reheals))))))

  (testing "unversioned-overwrite-recovery isolates :ec2-split-slowtail-probe before restart and assigns unique probe-ids"
    (let [opts {:workload :unversioned-overwrite-recovery :topology :3x2 :host-template "n%d" :pools 1
                :nodes ["n1" "n2" "n3"] :concurrency 3 :rate 100 :time-limit 1 :faults #{} :bucket "ovr-bkt"
                :s3-port 9000 :access-key "k" :secret-key "s"}
          test (core/rustfs-test opts)
          complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 10000000)))
          events (gtest/simulate test (gen/context test) (:generator test) complete)
          invokes (vec (gtest/invocations events))
          ec2-idx (first (keep-indexed (fn [i op] (when (= :ec2-split-slowtail-probe (:f op)) i)) invokes))
          restart-idx (first (keep-indexed (fn [i op] (when (= :overwrite-restart-barrier (:f op)) i)) invokes))
          probe-ids (keep #(get-in % [:value :probe-id]) invokes)
          ec2-events (filter #(= :ec2-split-slowtail-probe (:f %)) events)
          ec2-start (:time (first (filter #(= :invoke (:type %)) ec2-events)))
          ec2-end (:time (first (filter #(= :ok (:type %)) ec2-events)))
          overlapping (filter (fn [op]
                                (and (not= :ec2-split-slowtail-probe (:f op))
                                     (= :invoke (:type op))
                                     (>= (:time op) ec2-start)
                                     (< (:time op) ec2-end)))
                              events)]
      (testing "multi-pool and multi-set fixtures must not stage the wrong drives"
        (doseq [extra [{:topology :8x8} {:pools 2} {:topology :1x1}]]
          (is (thrown? IllegalArgumentException
                       (stw/unversioned-overwrite-recovery-workload (merge opts extra))))))
      (testing "a worker is required for each node before scheduling final verification"
        (is (thrown? IllegalArgumentException
                     (stw/unversioned-overwrite-recovery-workload (assoc opts :concurrency 2)))))
      (testing "mandatory probes run serially even when each outlasts the timed workload"
        (let [warmup [:versioned-tag-seed :witnessed-overwrite-heal-probe
                      :unwitnessed-clock-skew-probe :consecutive-failed-overwrite-probe
                      :delayed-undo-race-probe]
              slow-test (core/rustfs-test opts)
              slow-ops (gtest/simulate slow-test (gen/context slow-test) (:generator slow-test)
                                       (fn [_ op] (-> op (assoc :type :ok) (update :time + 2000000000))))
              expected (for [f warmup t [:invoke :ok]] [f t])
              load-ops (->> slow-ops
                            gtest/invocations
                            (take-while #(not= :ec2-split-slowtail-probe (:f %)))
                            (drop (count warmup)))]
          (is (= expected (map (juxt :f :type) (take (count expected) slow-ops))))
          (is (seq load-ops))
          (is (every? (conj (set (rest warmup)) :overwrite-put) (map :f load-ops)))))
      (is (= 1 (count (filter #(= :ec2-split-slowtail-probe (:f %)) invokes))))
      (is (number? ec2-idx))
      (is (number? restart-idx))
      (is (< ec2-idx restart-idx))
      (is (empty? overlapping))
      (testing "every node runs both verification phases only after the restart completes"
        (let [after-restart (drop-while #(not (and (= :overwrite-restart-barrier (:f %))
                                                   (= :ok (:type %)))) events)]
          (doseq [f [:versioned-tag-restart-verify :overwrite-final-verify]]
            (let [reads (filter #(= f (:f %)) invokes)]
              (is (= reads (filter #(= f (:f %)) (gtest/invocations after-restart))))
              ;; Three workers, one per node, and no process replacements in this simulation.
              (is (= [0 1 2] (sort (map :process reads))))))))
      (is (= (count probe-ids) (count (set probe-ids)))))))

(deftest crash-recovery-keeps-inline-and-striped-witnesses
  (let [test {:nodes ["n1" "n2"] :topology :2x2 :workload :crash-recovery}
        checker (rcheck/crash-recovery-checker)
        writes (mapv (fn [k] {:process 0 :type :ok :f :durable-put :value {:key k :sha256 "abc"}})
                     ["crash-witness-inline" "crash-witness-striped"])
        crash {:process :nemesis :type :info :f :crash-all :value {"n1" :killed "n2" :killed}}
        restart {:process :nemesis :type :info :f :restart-all :value {"n1" :started "n2" :started}}
        ks (mapv #(get-in % [:value :key]) writes)
        finals (mapv (fn [n] {:process 0 :type :ok :f :crash-final-verify
                             :value {:endpoint (str "http://" n ":9000")
                                     :listed-keys ks :objects (zipmap ks (repeat {:found? true :sha256 "abc"}))}})
                     (:nodes test))
        run #(checker/check checker test (mk-history (concat % [crash restart] finals)) {})]
    (is (true? (:valid? (run writes))))
    (is (= :unknown (:valid? (run (pop writes)))))))
