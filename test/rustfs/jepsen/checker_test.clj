(ns rustfs.jepsen.checker-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [knossos.linear :as linear]
            [knossos.search :as search]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads])
  (:import [java.util Arrays]
           [software.amazon.awssdk.services.s3.model NoSuchKeyException]))

(defn- mk-history
  [ops]
  (h/history
   (map-indexed (fn [idx op]
                  (merge {:index idx :time (* idx 1000000)} op))
                ops)))

(deftest stale-if-match-marker-probe
  (let [base (workloads/->VersionedClient :client "test" (atom {}))
        request {:f :verify-if-match-marker}
        chk (rcheck/if-match-marker-checker)
        test {:nodes ["n1" "n2"]}
        no-such-key (-> (NoSuchKeyException/builder) (.statusCode 404) (.build))
        check (fn [& ops] (:valid? (checker/check chk test (mk-history ops) {})))]
    (with-redefs [s3/delete-object! (constantly {:delete-marker? true :version-id "marker"})
                  s3/put-object! (fn [_ _ _ _ & {:keys [if-match]}]
                                   (if if-match
                                     (do
                                       (is (= "\"old-etag\"" if-match))
                                       (throw no-such-key))
                                     {:etag "old-etag" :version-id "v1" :sha256 "old-hash"}))
                  s3/list-versions! (constantly {:versions [{:version-id "v1" :latest? false}]
                                                 :delete-markers [{:version-id "marker" :latest? true}]})
                  s3/get-object! (fn [_ _ _ & {:keys [version-id]}]
                                   (is (= "v1" version-id))
                                   {:sha256 "old-hash"})]
      (let [seed (assoc (client/invoke! base test {:f :seed-if-match-marker}) :process 0)
            probe (fn [node process]
                    (assoc (client/invoke! (assoc base :node node) test request) :process process))
            n1 (probe "n1" 1)
            n2 (probe "n2" 2)]
        (is (= :ok (:type seed)))
        (is (= :ok (:type n1)))
        (is (= :ok (:type n2)))
        (is (true? (check seed n1 n2)))
        (is (= :unknown (check seed n1)))
        (with-redefs [s3/put-object! (constantly {:version-id "accepted"})]
          (let [unexpected-success (probe "n2" 2)]
            (is (= 200 (get-in unexpected-success [:error :reply :status])))
            (is (false? (check seed n1 unexpected-success)))))
        (with-redefs [s3/list-versions! (constantly {:versions [{:version-id "v1" :latest? false}]
                                                   :delete-markers [{:version-id "different" :latest? true}]})]
          (is (false? (check seed n1 (probe "n2" 2)))))
        (with-redefs [s3/get-object! (constantly {:sha256 "corrupt"})]
          (is (false? (check seed n1 (probe "n2" 2)))))))))

(deftest large-range-versions-probe
  (let [base (workloads/->VersionedClient :client "test" (atom {}))
        chk (rcheck/large-range-versions-checker)
        test {:nodes ["n1" "n2"] :faults #{:kill}}
        versions (atom {})
        calls (atom [])
        corrupt (atom {})
        check (fn [ops] (:valid? (checker/check chk test (mk-history ops) {})))
        read-range (fn [_ _ _ start end & {:keys [version-id]}]
                     (swap! calls conj version-id)
                     (is (= [1048575 5242878] [start end]))
                     (let [payload (get @versions version-id)
                           slice (Arrays/copyOfRange ^bytes payload (int start) (int (inc end)))]
                       (merge {:version-id version-id :status 206 :length (alength slice) :content-length 4194304
                               :content-range "bytes 1048575-5242878/6291456" :sha256 (s3/sha256-hex slice)}
                              @corrupt)))]
    (with-redefs [s3/put-object! (fn [_ _ _ payload]
                                   (let [version-id (str "v" (inc (count @versions)))]
                                     (swap! versions assoc version-id payload)
                                     {:version-id version-id}))
                  s3/get-object-range! read-range]
      (let [seed (assoc (client/invoke! base test {:f :seed-large-range-versions}) :process 0)
            ready {:process :nemesis :f :wait-cluster-ready :type :info :value :all-nodes-ready}
            probe (fn [node process]
                    (assoc (client/invoke! (assoc base :node node) test {:f :verify-large-range-versions})
                           :process process))
            n1 (probe "n1" 1)
            n2 (probe "n2" 2)
            invocation (assoc n2 :type :invoke)]
        (is (= :ok (:type seed)))
        (is (= ["v1" "v2" "v1" "v2" "v1" "v2" "v1" "v2"] @calls))
        (is (not= (get-in seed [:value 0 :sha256]) (get-in seed [:value 1 :sha256])))
        (is (true? (check [seed ready n1 n2])))
        (is (= :unknown (check [seed n1 n2])))
        (is (= :unknown (check [seed ready n1])))
        (is (= :unknown (check [seed invocation ready n1 n2])))
        (doseq [unexpected [{:status 200} {:content-range "bytes 0-4194303/6291456"}
                            {:content-length 6291456} {:length 4194303} {:sha256 "wrong"}
                            {:version-id "different-version"}]]
          (reset! corrupt unexpected)
          (let [failure (probe "n2" 2)]
            (is (= :fail (:type failure)))
            (is (false? (check [seed ready n1 failure])))))))))

(deftest nemesis-exception-makes-the-fault-campaign-inconclusive
  (let [chk (rcheck/nemesis-exceptions-checker)
        fault {:process :nemesis :type :info :f :fail-drive}
        error {:cause "cannot change drive mode"}
        failed-heal (assoc fault :f :restore-drive :exception error :error (:cause error))]
    (is (true? (:valid? (checker/check chk nil (mk-history []) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [fault]) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [(assoc fault :process 0 :exception error)]) {}))))
    (let [result (checker/check chk nil (mk-history [fault failed-heal]) {})]
      (is (= :unknown (:valid? result)))
      (is (= 1 (:error-count result)))
      (is (= [{:index 1 :f :restore-drive :error "cannot change drive mode"}]
             (:errors result)))
      (is (false? (checker/merge-valid [false (:valid? result)]))))))

(deftest register-cold-key-first-reads
  (let [create {:process 0 :type :ok :f :cas :register-key "cold" :cold-probe :create :value [nil -4]}
        replace (assoc create :cold-probe :replace :value [-4 -5] :sha256 "overwritten")
        sample {:process 1 :type :ok :f :read :node "n1" :register-key "cold"
                :cold-probe :sample :value -5 :sha256 "overwritten"}
        barrier {:process :nemesis :type :info :f :wait-cluster-ready :value :all-nodes-ready}
        n1 (assoc sample :cold-probe :final)
        n2 (assoc n1 :node "n2" :process 2)
        slowdown (assoc n1 :type :fail :value nil :error [:unavailable 503 "SlowDown" "try again"])
        raw-check (fn [faults ops]
                    (checker/check (rcheck/register-cold-key-checker)
                                   {:nodes ["n1" "n2"] :faults faults} (mk-history ops) {}))
        pair (fn [op]
               [(if (= :nemesis (:process op))
                  (assoc op :value nil)
                  (assoc op :type :invoke))
                op])
        check (fn [faults ops] (raw-check faults (mapcat pair ops)))
        good [create replace sample barrier n1 n2]]
    (is (true? (:valid? (check #{:kill} good))))
    (is (true? (:valid? (check #{} [create replace sample n1 n2]))))
    (testing "a later good result cannot mask the first post-recovery 503 on that node"
      (let [result (check #{:kill} [create replace sample barrier slowdown n1 n2])]
        (is (false? (:valid? result)))
        (is (= (:error slowdown) (get-in result [:first-final-reads "n1" :error])))))
    (testing "stale, missing and byte-different successful GETs are evidence of incorrect data"
      (doseq [bad [(assoc n2 :value -4) (assoc n2 :value nil :sha256 nil)
                   (assoc n2 :sha256 "different-bytes")]]
        (is (false? (:valid? (check #{:kill} [create replace sample barrier n1 bad])))))
      (is (false? (:valid? (check #{:kill} [create replace (assoc sample :value -4) barrier n1 n2])))))
    (testing "fault-period read failures remain visible, availability after recovery is required"
      (let [failed (assoc slowdown :cold-probe :sample)
            result (check #{:kill} [create replace failed sample barrier n1 n2])]
        (is (true? (:valid? result)))
        (is (= 1 (get-in result [:sample-outcomes [:unavailable 503 "SlowDown"]])))
        (is (false? (:valid? (check #{} [create replace failed sample n1 n2]))))))
    (testing "a GET started before the successful barrier is ineligible even if it finishes later"
      (let [ops (concat (mapcat pair [create replace sample])
                        [(assoc n1 :type :invoke)] (pair barrier) [n1] (pair n2))]
        (is (= :unknown (:valid? (raw-check #{:kill} ops))))))
    (testing "missing write acknowledgments, load samples, recovery barrier and nodes cannot pass"
      (doseq [hist [(subvec good 1) [create (assoc replace :type :info) sample barrier n1 n2]
                    [create replace barrier n1 n2] [create replace sample n1 n2]
                    [create replace sample (assoc barrier :type :fail) n1 n2]
                    [create replace sample (assoc barrier :exception :timeout) n1 n2]
                    (map #(assoc % :sha256 "") good)
                    [create replace sample n1 n2 barrier] [create replace sample barrier n1 n1]
                    [create replace sample barrier n1 (assoc n2 :register-key "hot")]
                    [create replace sample barrier n1 (dissoc n2 :sha256)]]]
        (is (= :unknown (:valid? (check #{:kill} hist))))))))

(deftest register-cold-key-generator-coverage
  (let [test {:nodes ["n1" "n2"] :concurrency 2 :bucket "b" :key-count 128}
        workload (workloads/register-workload test)
        run (fn [g] (gtest/invocations
                     (gtest/simulate test gtest/default-context (gen/clients g)
                                     (fn [_ op] (-> op (assoc :type :ok) (update :time inc))))))
        warmup (run (:warmup-generator workload))
        load-ops (run (gen/limit 41 (:generator workload)))
        finals (run (:final-generator workload))
        witness (:register-key (last warmup))]
    (is (= [:create :replace] (keep :cold-probe warmup)))
    (is (= [0 20 40] (keep-indexed (fn [i op] (when (= :sample (:cold-probe op)) i)) load-ops)))
    (is (every? #(= :read (:f %)) (filter #(= witness (:register-key %)) load-ops)))
    (is (= 2 (count (set (map :process finals)))))
    (is (every? #(and (= :read (:f %)) (= :final (:cold-probe %)) (= witness (:register-key %))) finals))))

(deftest register-cold-key-final-reads-terminate-with-limited-workers
  (doseq [workers [2 3 6]]
    (let [test {:nodes ["n1" "n2" "n3"] :concurrency workers :bucket "b"}
          final (gen/clients (:final-generator (workloads/register-workload test)))
          calls (gtest/perfect test (gtest/n+nemesis-context workers) final)]
      (is (= (min workers 3) (count calls)))
      (is (= (set (range (min workers 3))) (set (map #(mod (:process %) 3) calls))))
      (is (every? #(= :final (:cold-probe %)) calls)))))

(deftest register-first-reads-after-high-concurrency-load
  ;; Match the 4x4 / 128-worker setup in rustfs/rustfs#9857.
  (let [nodes ["n1" "n2" "n3" "n4"]
        test (core/rustfs-test {:topology :4x4 :pools 1 :nodes nodes :bucket "test"
                                :workload :register :concurrency 128 :key-count 128
                                :rate 128 :time-limit 2 :faults #{:kill} :nemesis-interval 1})
        complete (fn [ctx op]
                   (let [thread (gen/process->thread ctx (:process op))]
                     (cond-> (update op :time + 10000000)
                       (integer? thread) (assoc :type :ok :node (nodes (mod thread 4)))
                       (= :replace (:cold-probe op)) (assoc :sha256 "replacement")
                       (= :read (:f op)) (assoc :value -5 :sha256 "replacement")
                       (= :wait-cluster-ready (:f op)) (assoc :value :all-nodes-ready))))
        ops (gtest/simulate test (gen/context test) (:generator test) complete)
        check #(checker/check (rcheck/register-cold-key-checker) test (mk-history %) {})
        final-n2? #(and (= :final (:cold-probe %)) (= :ok (:type %)) (= "n2" (:node %)))
        failed (map #(if (final-n2? %) (assoc % :type :fail :error [:unavailable 503]) %) ops)]
    (is (true? (:valid? (check ops))))
    (is (= (set nodes) (set (keys (:first-final-reads (check ops))))))
    (is (false? (:valid? (check failed))))
    (is (= :unknown (:valid? (check (remove final-n2? ops)))))))

(deftest register-cold-key-client-records-node-and-byte-digest
  (let [calls (atom [])
        checker-client (:client (workloads/register-workload {:bucket "b"}))
        op {:process 0 :type :invoke :register-key "cold"}
        old-body (atom "-4")]
    (with-redefs [s3/make-client (fn [_] :node-client)
                  s3/get-object! (fn [_ _ key]
                                   (swap! calls conj [:get key])
                                   {:etag "old-etag" :body @old-body
                                    :sha256 (s3/sha256-hex (.getBytes ^String @old-body "UTF-8"))})
                  s3/put-object! (fn [_ _ key body & headers]
                                   (swap! calls conj [:put key headers])
                                   (reset! old-body body)
                                   {:sha256 (s3/sha256-hex (.getBytes ^String body "UTF-8"))})]
      (let [c (client/open! checker-client {:s3-port 9000} "n2")
            ack (client/invoke! c {} (assoc op :f :cas :cold-probe :replace :value [-4 -5]))
            readback (client/invoke! c {} (assoc op :f :read :cold-probe :final))]
        (is (= [[:get "cold"] [:put "cold" [:if-match "\"old-etag\""]] [:get "cold"]] @calls))
        (is (= [:ok -5 "n2"] ((juxt :type :value :node) readback)))
        (is (= (s3/sha256-hex (.getBytes "-5" "UTF-8")) (:sha256 ack) (:sha256 readback)))))))

(deftest knossos-s3-register-linearizability-test
  (let [chk (rcheck/linearizable-register-checker)]
    (testing "accepts a valid linearizable PUT -> GET -> CAS -> DELETE history"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 1}
                   {:process 0 :type :invoke :f :cas   :value [1 2]}
                   {:process 0 :type :ok     :f :cas   :value [1 2]}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 2}
                   {:process 0 :type :invoke :f :delete :value nil}
                   {:process 0 :type :ok     :f :delete :value nil}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value nil}])]
        (is (true? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects a stale read after an acknowledged overwrite"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 0 :type :invoke :f :write :value 2}
                   {:process 0 :type :ok     :f :write :value 2}
                   {:process 1 :type :invoke :f :read  :value nil}
                   {:process 1 :type :ok     :f :read  :value 1}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects concurrent double-success CAS from same expected value"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :write :value 1}
                   {:process 0 :type :ok     :f :write :value 1}
                   {:process 1 :type :invoke :f :cas   :value [1 2]}
                   {:process 2 :type :invoke :f :cas   :value [1 3]}
                   {:process 1 :type :ok     :f :cas   :value [1 2]}
                   {:process 2 :type :ok     :f :cas   :value [1 3]}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest register-evidence-and-bounded-per-key-analysis
  (let [chk (rcheck/register-conditional-coverage-checker)
        create {:process 0 :type :ok :f :cas :register-probe :create :value [nil -1]}
        conflict {:process 1 :type :fail :f :cas :register-probe :conflict :value [nil -2]
                  :error [:precondition 412 "PreconditionFailed"]}
        replace {:process 2 :type :ok :f :cas :register-probe :replace :value [-1 -3]}]
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [create replace]) {}))))
    (is (true? (:valid? (checker/check chk nil (mk-history [create conflict replace]) {}))))
    (is (false? (:valid? (checker/check chk nil (mk-history [create (assoc conflict :type :ok) replace]) {}))))
    (is (= :unknown (:valid? (checker/check (rcheck/operation-stats-checker) nil (mk-history [conflict]) {})))))
  (let [history (mk-history [{:process 0 :type :invoke :f :write :register-key "a" :value 1}
                            {:process 0 :type :ok :f :write :register-key "a" :value 1}
                            {:process 0 :type :invoke :f :read :register-key "b"}
                            {:process 0 :type :ok :f :read :register-key "b" :value nil}])
        chk (rcheck/linearizable-register-checker)
        aborts (atom [])
        searched (atom [])]
    (is (true? (:valid? (checker/check chk nil history {}))))
    (with-redefs [linear/start-analysis (fn [_ his] (set (map :register-key his)))
                  search/run (fn [keys opts]
                               (swap! searched conj [keys (:time-limit opts)])
                               {:valid? :unknown :cause :timeout})
                  search/abort! (fn [keys _] (swap! aborts conj keys))
                  search/results (fn [& _] nil)]
      (is (= :unknown (:valid? (checker/check chk nil history {}))))
      (is (= #{[#{"a"} 5000] [#{"b"} 5000]} (set @searched)))
      (is (= #{#{"a"} #{"b"}} (set @aborts))))))

(deftest elle-list-append-checker-test
  (let [chk (rcheck/elle-append-checker)]
    (testing "accepts a valid strictly serializable append history"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :txn :value [[:append 0 1]]}
                   {:process 0 :type :ok     :f :txn :value [[:append 0 1]]}
                   {:process 1 :type :invoke :f :txn :value [[:append 0 2]]}
                   {:process 1 :type :ok     :f :txn :value [[:append 0 2]]}
                   {:process 2 :type :invoke :f :txn :value [[:r 0 nil]]}
                   {:process 2 :type :ok     :f :txn :value [[:r 0 [1 2]]]}])]
        (is (true? (:valid? (checker/check chk nil hist {}))))))

    (testing "rejects an aborted read (G1a) anomaly"
      (let [hist (mk-history
                  [{:process 0 :type :invoke :f :txn :value [[:append 0 1]]}
                   {:process 0 :type :fail   :f :txn :value [[:append 0 1]]}
                   {:process 1 :type :invoke :f :txn :value [[:r 0 nil]]}
                   {:process 1 :type :ok     :f :txn :value [[:r 0 [1]]]}])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest versioned-multipart-and-list-checkers-test
  (testing "versioned checker accepts durable versions and rejects lost version"
    (let [chk (rcheck/versioned-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                 {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                 {:process 0 :type :ok :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1"}]}}])
          bad (mk-history
               [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? false}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "versioned checker rejects reused version ids and a current object left behind a delete marker"
    (let [chk (rcheck/versioned-checker)
          dup (mk-history
               [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                {:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "bbb"}}
                {:process 0 :type :ok :f :final-list-versions
                 :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])
          marker (mk-history
                  [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                   {:process 0 :type :ok :f :delete-marker :value {:key "ver-0" :version-id "dm1" :delete-marker? true}}
                   {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                   {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? true :sha256 "aaa"}}
                   {:process 0 :type :ok :f :final-list-versions
                    :value {:versions [{:key "ver-0" :version-id "v1"}]
                            :delete-markers [{:key "ver-0" :version-id "dm1"}]}}])
          hidden (mk-history
                  [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                   {:process 0 :type :ok :f :delete-marker :value {:key "ver-0" :version-id "dm1" :delete-marker? true}}
                   {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? false}}
                   {:process 0 :type :ok :f :final-list-versions
                    :value {:versions [{:key "ver-0" :version-id "v1"}]
                            :delete-markers [{:key "ver-0" :version-id "dm1"}]}}])]
      (is (false? (:valid? (checker/check chk nil dup {}))))
      (is (false? (:valid? (checker/check chk nil marker {}))))
      (is (true? (:valid? (checker/check chk nil hidden {}))))))

  (testing "an indeterminate delete marker may hide the current object without failing the run"
    (let [chk (rcheck/versioned-checker)
          hist (mk-history
                [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                 {:process 1 :type :info :f :delete-marker :value {:key "ver-0"}}
                 {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? false}}
                 {:process 0 :type :ok :f :final-list-versions
                  :value {:versions [{:key "ver-0" :version-id "v1"}] :delete-markers []}}])]
      (is (true? (:valid? (checker/check chk nil hist {}))))))

  (testing "multipart checker accepts full assembly and rejects partial/corrupt bytes"
    (let [chk (rcheck/multipart-checker)
          good (mk-history
                [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                 {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                 {:process 1 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "fullhash"}}])
          bad (mk-history
               [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "partial-garbage"}}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil bad {}))))))

  (testing "multipart checker rejects a definitely failed complete that becomes visible, and a final read of an older assembly"
    (let [chk (rcheck/multipart-checker)
          failed (mk-history
                  [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                   {:process 0 :type :fail   :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"} :error [:definite-fail 400 "EntityTooSmall" "too small"]}
                   {:process 1 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "fullhash"}}])
          stale (mk-history
                 [{:process 0 :type :ok :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                  {:process 0 :type :ok :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                  {:process 1 :type :ok :f :final-get          :value {:key "mp-0" :found? true :sha256 "old"}}])]
      (is (false? (:valid? (checker/check chk nil failed {}))))
      (is (false? (:valid? (checker/check chk nil stale {}))))))

  (testing "list-consistency checker detects missing committed keys and phantom keys"
    (let [chk (rcheck/list-consistency-checker)
          good (mk-history
                [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                 {:process 0 :type :ok :f :put :value {:key "list-k-2" :sha256 "h2"}}
                 {:process 0 :type :ok :f :delete :value {:key "list-k-2"}}
                 {:process 1 :type :ok :f :final-list :value [{:key "list-k-1"}]}])
          missing (mk-history
                   [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                    {:process 1 :type :ok :f :final-list :value []}])
          phantom (mk-history
                   [{:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
                    {:process 1 :type :ok :f :final-list :value [{:key "list-k-1"} {:key "ghost"}]}])]
      (is (true? (:valid? (checker/check chk nil good {}))))
      (is (false? (:valid? (checker/check chk nil missing {}))))
      (is (false? (:valid? (checker/check chk nil phantom {}))))))

  (testing "list-consistency checker rejects a definitely failed put that is listed"
    (let [chk (rcheck/list-consistency-checker)
          failed-visible (mk-history
                          [{:process 0 :type :invoke :f :put :value {:key "list-k-9" :sha256 "h"}}
                           {:process 0 :type :fail   :f :put :value {:key "list-k-9" :sha256 "h"}
                            :error [:definite-fail 400 "InvalidArgument" "no"]}
                           {:process 1 :type :ok :f :final-list :value [{:key "list-k-9"}]}])]
      (is (false? (:valid? (checker/check chk nil failed-visible {}))))))

  (testing "conditional-write checker rejects NotImplemented instead of a vacuous pass"
    (let [chk (rcheck/conditional-write-checker :cas)
          unsupported (mk-history
                       [{:process 0 :type :invoke :f :cas :value [nil 1]}
                        {:process 0 :type :fail :f :cas :value [nil 1]
                         :error [:definite-fail 501 "NotImplemented" "conditional writes"]}])
          conflict (mk-history
                    [{:process 0 :type :invoke :f :cas :value [1 2]}
                     {:process 0 :type :fail :f :cas :value [1 2]
                      :error [:precondition 412 "PreconditionFailed" "mismatch"]}])]
      (is (false? (:valid? (checker/check chk nil unsupported {}))))
      (is (true? (:valid? (checker/check chk nil conflict {})))))))

(deftest versioned-final-list-allows-indeterminate-hard-deletes
  (let [key "versioned-key"
        version {:key key :version-id "v1" :sha256 "payload"}
        marker {:key key :version-id "m1" :delete-marker? true}
        acknowledged [{:process 0 :type :ok :f :put-version :value version}
                      {:process 0 :type :ok :f :delete-marker :value marker}]
        attempts [{:process 1 :type :invoke :f :delete-version :value version}
                  {:process 1 :type :info :f :delete-version}
                  {:process 2 :type :invoke :f :delete-version :value marker}
                  {:process 2 :type :info :f :delete-version}]
        listing {:process 3 :type :ok :f :final-list-versions
                 :value {:versions [] :delete-markers []}}
        check #(checker/check (rcheck/versioned-checker) nil (mk-history %) {})
        missing-types #{:version-missing-from-final-listing :delete-marker-missing-from-final-listing}]
    (testing "A timed-out delete can have committed, including for a delete marker"
      (is (true? (:valid? (check (concat acknowledged attempts [listing])))))
      (is (true? (:valid? (check (concat acknowledged attempts
                                        [(assoc listing :value {:versions [version] :delete-markers [marker]})]))))))
    (testing "A definite failure or a later invocation does not excuse missing entries"
      (let [failed (map #(if (= :info (:type %)) (assoc % :type :fail) %) attempts)]
        (is (= missing-types (set (map :type (:errors (check (concat acknowledged failed [listing]))))))))
      (is (= missing-types (set (map :type (:errors (check (concat acknowledged [listing] attempts))))))))
    (testing "A timed-out delete of another version does not excuse missing entries"
      (let [different (assoc-in attempts [0 :value :version-id] "other-version")]
        (is (= #{:version-missing-from-final-listing}
               (set (map :type (:errors (check (concat acknowledged different [listing])))))))))))

(deftest versioned-checker-orders-hard-deletes-against-version-reads
  (let [chk (rcheck/versioned-checker)
        version {:key "ver-0" :version-id "v1"}
        write {:process 0 :type :ok :f :put-version :value (assoc version :sha256 "sha")}
        read-start {:process 1 :type :invoke :f :get-version :value version}
        absent (assoc read-start :type :ok :value (assoc version :found? false))
        found (assoc absent :value (assoc version :found? true :sha256 "sha"))
        delete-start {:process 2 :type :invoke :f :delete-version :value version}
        delete-ack (assoc delete-start :type :ok)
        listed {:process 3 :type :ok :f :final-list-versions :value {:versions [] :delete-markers []}}
        check-events (fn [events] (checker/check chk nil (mk-history (into [write] (conj events listed))) {}))]
    (testing "a later hard delete cannot excuse a completed read that missed the version"
      (let [result (check-events [read-start absent delete-start delete-ack])]
        (is (false? (:valid? result)))
        (is (= :lost-acknowledged-version (get-in result [:errors 0 :type])))))
    (testing "an overlapping hard delete may take effect before its acknowledgment"
      (is (true? (:valid? (check-events [read-start delete-start absent delete-ack]))))
      (is (true? (:valid? (check-events [delete-start read-start delete-ack found])))))
    (testing "a read invoked after the delete acknowledgment must not find the version"
      (is (true? (:valid? (check-events [delete-start delete-ack read-start absent]))))
      (is (= :resurrected-deleted-version
             (get-in (check-events [delete-start delete-ack read-start found]) [:errors 0 :type]))))))

(deftest multipart-http10-etag-checker-requires-every-peer
  (let [chk (rcheck/multipart-http10-etag-checker [:n1 :n2])
        n1 {:type :ok :f :verify-http1-etag :value {:node :n1 :peer :n2}}
        n2 {:type :ok :f :verify-http1-etag :value {:node :n2 :peer :n1}}]
    (is (:valid? (checker/check chk nil [n1 n2] {})))
    (is (= #{:n2} (:missing-nodes (checker/check chk nil [n1] {}))))
    (is (= #{:n2} (:missing-nodes (checker/check chk nil [n1 (assoc-in n2 [:value :peer] :n2)] {}))))
    (is (false? (:valid? (checker/check chk nil [n1 n2 (assoc n2 :type :fail)] {}))))))

(deftest multipart-checker-attaches-assemblies-to-their-key-and-invocation
  (let [chk (rcheck/multipart-checker)
        complete {:process 0 :f :complete-multipart
                  :value {:key "mp-0" :expected-sha256 "full"}}
        read {:process 1 :type :ok :f :get-object
              :value {:key "mp-0" :found? true :sha256 "full"}}]
    (testing "a full assembly for a different key is still corruption"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :ok)
                              (assoc-in read [:value :key] "mp-1")])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))
    (testing "an assembly invoked after the read cannot explain it"
      (let [hist (mk-history [read (assoc complete :type :invoke) (assoc complete :type :ok)])]
        (is (false? (:valid? (checker/check chk nil hist {}))))))))

(deftest multipart-checker-requires-post-heal-evidence-for-every-acknowledged-key
  (let [chk (rcheck/multipart-checker)
        complete {:process 0 :f :complete-multipart
                  :value {:key "mp-0" :expected-sha256 "full"}}
        final-get {:process 1 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "full"}}]
    (testing "a successful final GET of another key is insufficient"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :ok)
                              (assoc final-get :value {:key "mp-1" :found? false})])
            result (checker/check chk nil hist {})]
        (is (= :unknown (:valid? result)))
        (is (= ["mp-0"] (:missing-final-gets result)))))
    (testing "the test is inconclusive when no complete succeeded"
      (let [hist (mk-history [(assoc complete :type :invoke)
                              (assoc complete :type :fail)
                              (assoc final-get :value {:key "mp-0" :found? false})])]
        (is (= :unknown (:valid? (checker/check chk nil hist {}))))))))

(deftest multipart-checker-allows-both-orders-of-overlapping-completes
  (let [chk (rcheck/multipart-checker)
        first-upload {:process 0 :f :complete-multipart
                      :value {:key "mp-0" :expected-sha256 "one"}}
        second-upload {:process 1 :f :complete-multipart
                       :value {:key "mp-0" :expected-sha256 "two"}}
        final-get {:process 2 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "two"}}
        hist (mk-history [(assoc first-upload :type :invoke)
                          (assoc second-upload :type :invoke)
                          (assoc second-upload :type :ok)
                          (assoc first-upload :type :ok)
                          final-get])]
    (is (true? (:valid? (checker/check chk nil hist {}))))
    (is (true? (:valid? (checker/check chk nil
                                      (mk-history (conj (vec (butlast hist))
                                                        (assoc-in final-get [:value :sha256] "one")))
                                      {}))))))

(deftest multipart-checker-rejects-only-missing-reads-that-start-after-acknowledgment
  (let [chk (rcheck/multipart-checker)
        upload {:process 0 :f :complete-multipart
                :value {:key "mp-0" :expected-sha256 "full"}}
        read {:process 1 :f :get-object :value {:key "mp-0" :found? false}}
        final-get {:process 1 :type :ok :f :final-get
                   :value {:key "mp-0" :found? true :sha256 "full"}}
        events [(assoc upload :type :invoke) (assoc upload :type :ok)
                (assoc read :type :invoke) (assoc read :type :ok) final-get]
        lost (mk-history events)
        overlapping (mk-history (mapv events [0 2 1 3 4]))]
    (is (= :lost-completed-multipart
           (-> (checker/check chk nil lost {}) :errors first :type)))
    (is (true? (:valid? (checker/check chk nil overlapping {}))))))

(deftest list-checker-requires-final-evidence-and-unique-listed-keys
  (let [chk (rcheck/list-consistency-checker)
        put {:process 0 :type :ok :f :put :value {:key "list-k-1" :sha256 "h1"}}
        list-op {:process 1 :f :final-list}]
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [put (assoc list-op :type :fail)]) {}))))
    (is (= :unknown (:valid? (checker/check chk nil (mk-history [(assoc list-op :type :ok :value [])]) {}))))
    (let [hist (mk-history [put (assoc list-op :type :ok :value [{:key "list-k-1"} {:key "list-k-1"}])])
          result (checker/check chk nil hist {})]
      (is (false? (:valid? result)))
      (is (= [{:type :duplicate-listed-key :key "list-k-1" :count 2}] (:errors result))))))

(deftest list-checker-requires-final-evidence-from-every-configured-node
  (let [chk (rcheck/list-consistency-checker)
        test {:nodes [:node-a "node-b"]}
        put {:process 0 :type :ok :f :put :value {:key "list-k-1"}}
        list-a {:process 1 :type :ok :f :final-list :node "node-a"
                :value [{:key "list-k-1"}]}
        list-b (assoc list-a :process 2 :node "node-b")
        check-history (fn [lists] (checker/check chk test (mk-history (into [put] lists)) {}))]
    (doseq [lists [[list-a]
                   [list-a (assoc list-a :process 2)]
                   [list-a (assoc list-b :node "unconfigured")]
                   [list-a (dissoc list-b :node)]
                   [list-a (assoc list-b :type :fail)]]]
      (let [result (check-history lists)]
        (is (= :unknown (:valid? result)) (pr-str lists))
        (is (= #{"node-b"} (:missing-final-list-nodes result)))))
    (is (true? (:valid? (check-history [list-a list-b]))))
    (is (false? (:valid? (check-history [(assoc list-a :value [])]))))))

(deftest list-client-tags-final-list-with-its-connection-node
  (let [base (:client (workloads/list-workload {:bucket "bucket"}))
        test {:s3-port 9100}
        invoke {:type :invoke :f :final-list :process 0}
        listed [{:key "list-d1/k-1"}]]
    (with-redefs [s3/make-client :endpoint
                  s3/list-objects! (fn [conn bucket & opts]
                                     (is (= "http://node-b:9100" conn))
                                     (is (= "bucket" bucket))
                                     (is (= [:prefix "list-"] opts))
                                     listed)]
      (let [result (client/invoke! (client/open! base test :node-b) test invoke)]
        (is (= :ok (:type result)))
        (is (= "node-b" (:node result)))
        (is (= listed (:value result)))))))

(deftest audit-p0-silent-corruption-and-anti-vacuous-regression-tests
  (testing "[P0-1] HTTP 200 corrupt/empty payload on RegisterClient & AppendClient is NEVER swallowed as :fail or nil"
    (let [reg-client (:client (workloads/register-workload {:bucket "b"}))
          app-client (:client (workloads/append-workload {:bucket "b"}))]
      (doseq [bad-body ["" "{broken-edn" "nil"]]
        (with-redefs [s3/get-object! (constantly {:body bad-body :etag "e1" :sha256 "badhash"})]
          (let [reg-op (client/invoke! reg-client {} {:process 0 :type :invoke :f :read :register-key "k"})
                app-op (client/invoke! app-client {} {:process 0 :type :invoke :f :txn :value [[:r 0 nil]]})]
            (is (= :ok (:type reg-op)))
            (is (rcheck/corrupt-payload? (:value reg-op)))
            (is (false? (:valid? (checker/check (rcheck/linearizable-register-checker) nil
                                                (mk-history [{:process 0 :type :invoke :f :read :register-key "k"} reg-op]) {}))))
            (is (= :ok (:type app-op)))
            (is (false? (:valid? (checker/check (rcheck/elle-append-checker) nil
                                                (mk-history [{:process 0 :type :invoke :f :txn :value [[:r 0 nil]]} app-op]) {}))))
            (is (false? (:valid? (checker/check (rcheck/append-coverage-checker) nil
                                                (mk-history [app-op]) {})))))))))

  (testing "[P0-2] append-coverage-checker rejects read-only vacuous histories as :unknown"
    (let [chk (rcheck/append-coverage-checker)
          read-only (mk-history [{:process 0 :type :ok :f :txn :value [[:r 0 nil]]}
                                 {:process 1 :type :fail :f :txn :value [[:append 0 1]]}])
          both (mk-history [{:process 0 :type :ok :f :txn :value [[:append 0 1]]}
                            {:process 1 :type :ok :f :txn :value [[:r 0 [1]]]}])]
      (is (= :unknown (:valid? (checker/check chk nil read-only {}))))
      (is (true? (:valid? (checker/check chk nil both {}))))))

  (testing "[P0-3] versioned-checker catches vacuous runs, :info put corruption, resurrected deleted versions, duplicate entries, invalid isLatest, and cross-node divergence"
    (let [chk (rcheck/versioned-checker)]
      (is (= :unknown (:valid? (checker/check chk nil (mk-history [{:process 0 :type :ok :f :final-list-versions :value {:versions [] :delete-markers []}}]) {}))))
      ;; :info put with known :body still catches payload corruption!
      (let [info-corrupt (mk-history
                          [{:process 0 :type :invoke :f :put-version :value {:key "ver-0" :body "expected-body"}}
                           {:process 0 :type :info :f :put-version :value {:key "ver-0"}}
                           {:process 1 :type :ok :f :final-get-current :value {:key "ver-0" :found? true :sha256 "tampered-sha"}}
                           {:process 1 :type :ok :f :final-list-versions :value {:versions [] :delete-markers []}}])]
        (is (false? (:valid? (checker/check chk nil info-corrupt {})))))
      ;; Resurrected deleted version caught on :get-version AND :final-list-versions!
      (let [resurrected (mk-history
                         [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                          {:process 0 :type :ok :f :delete-version :value {:key "ver-0" :version-id "v1"}}
                          {:process 1 :type :invoke :f :get-version}
                          {:process 1 :type :ok :f :get-version :value {:key "ver-0" :version-id "v1" :found? true :sha256 "aaa"}}
                          {:process 1 :type :ok :f :final-list-versions :value {:versions [{:key "ver-0" :version-id "v1" :latest? true}] :delete-markers []}}])
            res (checker/check chk nil resurrected {})]
        (is (false? (:valid? res)))
        (is (some #(= :resurrected-deleted-version (:type %)) (:errors res)))
        (is (some #(= :deleted-version-in-final-listing (:type %)) (:errors res))))
      ;; Double isLatest=true caught!
      (let [two-latest (mk-history
                        [{:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v1" :sha256 "aaa"}}
                         {:process 0 :type :ok :f :put-version :value {:key "ver-0" :version-id "v2" :sha256 "bbb"}}
                         {:process 1 :type :ok :f :final-list-versions
                          :value {:versions [{:key "ver-0" :version-id "v1" :latest? true}
                                             {:key "ver-0" :version-id "v2" :latest? true}]
                                  :delete-markers []}}])
            res (checker/check chk nil two-latest {})]
        (is (false? (:valid? res)))
        (is (some #(= :invalid-is-latest-count (:type %)) (:errors res))))))

  (testing "[P0-4] multipart-checker catches mid-run stale reads, visible aborted uploads, and cross-node divergence"
    (let [chk (rcheck/multipart-checker)
          mid-stale (mk-history
                     [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                      {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "old"}}
                      {:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                      {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "new"}}
                      {:process 1 :type :invoke :f :get-object :value {:key "mp-0"}}
                      {:process 1 :type :ok     :f :get-object :value {:key "mp-0" :found? true :sha256 "old"}}
                      {:process 1 :type :ok     :f :final-get  :value {:key "mp-0" :found? true :sha256 "new"}}])
          aborted-vis (mk-history
                       [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                        {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                        {:process 1 :type :invoke :f :abort-multipart    :value {:key "mp-0" :expected-sha256 "aborted-sha"}}
                        {:process 1 :type :ok     :f :abort-multipart    :value {:key "mp-0" :expected-sha256 "aborted-sha"}}
                        {:process 2 :type :ok     :f :get-object         :value {:key "mp-0" :found? true :sha256 "aborted-sha"}}
                        {:process 2 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "good"}}])
          diverged (mk-history
                    [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                     {:process 0 :type :ok     :f :complete-multipart :value {:key "mp-0" :expected-sha256 "good"}}
                     {:process 1 :type :ok     :f :final-get          :value {:key "mp-0" :found? true :sha256 "good"}}
                     {:process 2 :type :ok     :f :final-get          :value {:key "mp-0" :found? false}}])]
      (is (= :stale-multipart-read (-> (checker/check chk nil mid-stale {}) :errors first :type)))
      (is (= :aborted-multipart-visible (-> (checker/check chk nil aborted-vis {}) :errors first :type)))
      (is (false? (:valid? (checker/check chk nil diverged {}))))))

  (testing "[P0-5] list-consistency-checker handles concurrent fail+inflight puts and detects cross-node divergence"
    (let [chk (rcheck/list-consistency-checker)
          ;; Process 0 fails PUT while Process 1's PUT on same key is still in-flight (dangling)
          concurrent-inflight
          (mk-history
           [{:process 0 :type :invoke :f :put :value {:key "k1"}}
            {:process 1 :type :invoke :f :put :value {:key "k1"}}
            {:process 0 :type :fail   :f :put :value {:key "k1"} :error [:definite-fail 400]}
            {:process 2 :type :ok     :f :final-list :value [{:key "k1"}]}])
          diverged
          (mk-history
           [{:process 0 :type :ok :f :put :value {:key "k1" :sha256 "h1"}}
            {:process 1 :type :ok :f :final-list :value [{:key "k1"}]}
            {:process 2 :type :ok :f :final-list :value []}])]
      (is (true? (:valid? (checker/check chk nil concurrent-inflight {}))))
      (is (false? (:valid? (checker/check chk nil diverged {})))))))

(deftest degraded-single-node-put-admission-test
  (let [chk (rcheck/degraded-put-admission-checker "n4" "n1")
        check (fn [events]
                (:valid? (checker/check chk {:nodes ["n1" "n2" "n3" "n4"]} events {})))
        outage {:type :info :f :kill :value {"n4" :killed}}
        started {:type :info :f :start :value {"n4" :started}}
        ready {:type :info :f :wait-cluster-ready :value :all-nodes-ready}
        drained {:type :ok :f :await-mrf-drain :value {:active [0 0 0 0]}}
        put {:type :ok :f :write :admission-phase :outage}
        read {:type :ok :f :read :admission-phase :rejoined :value 2}
        reduced (assoc read :admission-phase :reduced-quorum)
        cut {:type :info :f :kill :value {"n1" :killed}}
        restore {:type :info :f :start :value {"n1" :started}}
        before-cut (into [outage (assoc put :coordinator "n1") (assoc put :coordinator "n2")
                          started ready drained]
                         (map #(assoc read :coordinator %) ["n1" "n2" "n3" "n4"]))
        after-cut (mapv #(assoc reduced :coordinator %) ["n2" "n3" "n4"])
        raw-history (into (conj before-cut cut) (conj after-cut restore))
        canaries (mapv (fn [node] {:type :ok :f :read :admission-phase :outage-canary
                                   :coordinator node :value :intact}) ["n1" "n2" "n3"])
        with-canaries (fn [events]
                        (vec (concat (take 1 events) canaries (drop 1 events))))
        history (with-canaries raw-history)]
    (is (true? (check history)))
    (is (= :unknown (check raw-history)) "the outage needs a GET witness from every survivor")
    (is (false? (check (assoc-in history [1 :value] nil))) "the pre-existing key must be readable at quorum")
    (is (false? (check (assoc-in history [1 :type] :fail))) "a survivor read error fails the run")
    (is (= :unknown (check before-cut)) "reads with twelve original shards do not prove rejoin")
    (is (= :unknown (check (subvec history 1))))
    (is (= :unknown (check (assoc-in history [6 :value "n4"] :inactive-pool-node))))
    (is (= :unknown (check (assoc-in history [5 :coordinator] "n4"))))
    (is (false? (check (assoc-in history [16 :type] :fail))) "returned node must read with one survivor stopped")
    (is (false? (check (assoc-in history [16 :value] 1))))
    (is (false? (check (with-canaries (into (conj before-cut cut restore) after-cut)))) "reads after restore do not count")
    (is (false? (check (vec (concat [outage (assoc put :type :info :coordinator "n2"
                                                     :error [:unavailable 503 "SlowDown"])]
                                  (subvec history 1))))))))

(deftest degraded-put-workload-is-explicitly-registered
  (let [opts {:workload :degraded-put-register :topology :4x4 :pools 1 :concurrency 4
              :nodes ["n1" "n2" "n3" "n4"] :faults #{:kill}
              :bucket "test-bucket" :rate 5 :time-limit 10 :request-timeout-ms 15000}]
    (is (some? (:generator (core/rustfs-test opts))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/rustfs-test (assoc opts :topology :4x2))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/rustfs-test (assoc opts :concurrency 3))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/rustfs-test (assoc opts :request-timeout-ms 5000))))))

(deftest multipart-checker-degraded-empty-list-parts-regression-10678
  (let [chk (rcheck/multipart-checker)
        strict-chk (rcheck/multipart-checker {:require-degraded-empty-list-parts? true})
        kill-one {:process :nemesis :type :info :f :kill :value :one}
        killed-n4 {:process :nemesis :type :info :f :kill :value {"n4" :killed}}
        start-all {:process :nemesis :type :info :f :start :value :all}
        started-n4 {:process :nemesis :type :info :f :start :value {"n4" :started}}
        ok-complete [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                     {:process 0 :type :ok :f :complete-multipart :coordinator "n1"
                      :value {:key "mp-0" :expected-sha256 "fullhash"
                              :empty-parts-count 0 :first-part-list-count 1}}]
        ok-abort [{:process 1 :type :invoke :f :abort-multipart :value {:key "mp-0" :expected-sha256 "aborted"}}
                  {:process 1 :type :ok :f :abort-multipart :coordinator "n2"
                   :value {:key "mp-0" :expected-sha256 "aborted" :aborted? true
                           :empty-parts-count 0 :first-part-list-count 1}}]
        final-get {:process 2 :type :ok :f :final-get :value {:key "mp-0" :found? true :sha256 "fullhash"}}
        fail-503-empty (fn [f]
                         [{:process 0 :type :invoke :f f :value {:key "mp-0" :expected-sha256 "fullhash"}}
                          {:process 0 :type :fail :f f :coordinator "n1" :stage :empty-list-parts
                           :value {:key "mp-0" :expected-sha256 "fullhash"}
                           :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "unavailable"]}])]
    (testing "accepts 200 empty ListParts -> UploadPart -> 1-part ListParts -> complete/abort under single-node outage"
      (let [hist (mk-history (concat [kill-one killed-n4] ok-complete ok-abort [start-all started-n4 final-get]))
            res (checker/check strict-chk nil hist {})]
        (is (true? (:valid? res)))
        (is (= 2 (:empty-list-parts-ok res)))
        (is (= 2 (:degraded-empty-list-parts-ok res)))
        (is (= 2 (:first-part-list-parts-ok res)))))

    (testing "rejects 503 ServiceUnavailable on empty ListParts under single-node kill or drive fault"
      (doseq [f [:complete-multipart :abort-multipart]]
        (let [hist (mk-history (concat [kill-one killed-n4]
                                       (fail-503-empty f)
                                       [start-all started-n4]
                                       ok-complete
                                       [final-get]))
              res (checker/check chk nil hist {})]
          (is (false? (:valid? res)))
          (is (= :degraded-empty-list-parts-503 (-> res :errors first :type)))))
      (let [drive-hist (mk-history (concat [{:process :nemesis :type :info :f :fail-drive :value {:node "n4" :dir "/data1"}}]
                                           (fail-503-empty :complete-multipart)
                                           [{:process :nemesis :type :info :f :restore-drive :value [["n4" "/data1"]]}]
                                           ok-complete
                                           [final-get]))
            res (checker/check chk nil drive-hist {})]
        (is (false? (:valid? res)))
        (is (= :degraded-empty-list-parts-503 (-> res :errors first :type)))))

    (testing "rejects unexpected non-empty initial parts and failed post-first-part ListParts"
      (let [nonempty (mk-history (concat [kill-one killed-n4
                                          {:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                                          {:process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :empty-list-parts
                                           :value {:key "mp-0"}
                                           :error [:multipart-before-complete :indeterminate nil "ExceptionInfo" "non-empty"]}
                                          start-all started-n4]
                                         ok-complete
                                         [final-get]))
            first-part-fail (mk-history (concat [kill-one killed-n4
                                                 {:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                                                 {:process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :first-part-list-parts
                                                  :value {:key "mp-0"}
                                                  :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "busy"]}
                                                 start-all started-n4]
                                                ok-complete
                                                [final-get]))]
        (is (= :unexpected-nonempty-list-parts (-> (checker/check chk nil nonempty {}) :errors first :type)))
        (is (= :first-part-list-parts-failed (-> (checker/check chk nil first-part-fail {}) :errors first :type)))))

    (testing "allows ConnectException on the killed node and 503 during quorum-breaking faults"
      (let [down-conn-err [{:process 3 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                           {:process 3 :type :fail :f :complete-multipart :coordinator "n4" :stage :empty-list-parts
                            :value {:key "mp-0"}
                            :error [:multipart-before-complete :definite-fail nil "SdkClientException" "Connection refused"]}]
            part-hist (mk-history (concat [{:process :nemesis :type :info :f :start-partition :value :random-halves}
                                           {:process :nemesis :type :info :f :start-partition :value [:halves]}]
                                          (fail-503-empty :complete-multipart)
                                          [{:process :nemesis :type :info :f :stop-partition :value nil}
                                           {:process :nemesis :type :info :f :stop-partition :value :network-healed}]
                                          ok-complete
                                          [final-get]))
            two-killed (mk-history (concat [{:process :nemesis :type :info :f :kill :value {"n3" :killed "n4" :killed}}]
                                           (fail-503-empty :complete-multipart)
                                           [{:process :nemesis :type :info :f :start :value {"n3" :started "n4" :started}}]
                                           ok-complete
                                           [final-get]))
            conn-hist (mk-history (concat [kill-one killed-n4] down-conn-err ok-complete [start-all started-n4 final-get]))]
        (is (true? (:valid? (checker/check chk nil part-hist {}))))
        (is (true? (:valid? (checker/check chk nil two-killed {}))))
        (is (true? (:valid? (checker/check strict-chk nil conn-hist {}))))))

    (testing "single-node kill multipart workload requires a degraded empty ListParts observation"
      (let [healthy-only (mk-history (concat ok-complete [final-get]))
            workload (workloads/multipart-workload {:nodes ["n1" "n2" "n3" "n4"] :faults #{:kill} :bucket "b"})]
        (is (= :unknown (:valid? (checker/check (:checker workload) nil healthy-only {}))))))

    (testing "in-flight single-target kill/drive faults do not swallow pre-outage 503 regressions"
      (doseq [[invoke-op complete-op]
              [[{:process :nemesis :type :info :f :kill :value :one} killed-n4]
               [{:process :nemesis :type :invoke :f :kill :value :one} killed-n4]
               [{:process :nemesis :type :info :f :fail-drive}
                {:process :nemesis :type :info :f :fail-drive :value {:node "n4" :dir "/var/lib/rustfs/data1"}}]
               [{:process :nemesis :type :info :f :readonly-drive}
                {:process :nemesis :type :info :f :readonly-drive :value {:node "n4" :dir "/var/lib/rustfs/data1"}}]]]
        (let [paired-hist (mk-history (concat [invoke-op] (fail-503-empty :complete-multipart) [complete-op] ok-complete [final-get]))
              unpaired-hist (mk-history (concat [invoke-op] (fail-503-empty :complete-multipart) ok-complete [final-get]))]
          (is (false? (:valid? (checker/check chk {:topology :4x4} paired-hist {}))))
          (is (= :empty-list-parts-503 (-> (checker/check chk {:topology :4x4} paired-hist {}) :errors first :type)))
          (is (false? (:valid? (checker/check chk {:topology :4x4} unpaired-hist {}))))
          (is (= :empty-list-parts-503 (-> (checker/check chk {:topology :4x4} unpaired-hist {}) :errors first :type)))))

      (let [majority-hist (mk-history (concat [{:process :nemesis :type :info :f :kill :value :majority}]
                                              (fail-503-empty :complete-multipart)
                                              [{:process :nemesis :type :info :f :kill :value {"n3" :killed "n4" :killed}}
                                               start-all started-n4]
                                              ok-complete
                                              [final-get]))]
        (is (true? (:valid? (checker/check chk {:topology :4x4} majority-hist {}))))))

    (testing "degraded-empty-list-parts-ok counts only ops whose empty-list-parts stage overlapped an active outage"
      (let [mk-timed-op (fn [start-ns end-ns]
                          {:process 0 :type :ok :f :complete-multipart :coordinator "n1"
                           :value {:key "mp-0" :expected-sha256 "fullhash"
                                   :empty-parts-count 0 :first-part-list-count 1
                                   :empty-list-parts-start-nanos start-ns
                                   :empty-list-parts-end-nanos end-ns}})
            inv-op {:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
            ;; i=0 (t=0): invoke; i=1 (t=1ms): killed-n4; i=2 (t=2ms): started-n4; i=3 (t=3ms): ok
            after-restore (mk-history [inv-op killed-n4 started-n4 (mk-timed-op 2200000 2800000) final-get])
            before-kill (mk-history [inv-op killed-n4 started-n4 (mk-timed-op 200000 800000) final-get])
            ;; Spans start-n4 boundary at t=2ms (starts at 1.5ms during outage, ends at 2.5ms after start)
            spans-restore (mk-history [inv-op killed-n4 started-n4 (mk-timed-op 1500000 2500000) final-get])
            during-outage (mk-history [inv-op killed-n4 started-n4 (mk-timed-op 1200000 1800000) final-get])]
        (is (= 0 (:degraded-empty-list-parts-ok (checker/check strict-chk nil after-restore {}))))
        (is (= :unknown (:valid? (checker/check strict-chk nil after-restore {}))))
        (is (= 0 (:degraded-empty-list-parts-ok (checker/check strict-chk nil before-kill {}))))
        (is (= :unknown (:valid? (checker/check strict-chk nil before-kill {}))))
        (is (= 0 (:degraded-empty-list-parts-ok (checker/check strict-chk nil spans-restore {}))))
        (is (= 1 (:degraded-empty-list-parts-ok (checker/check strict-chk nil during-outage {}))))
        (is (true? (:valid? (checker/check strict-chk nil during-outage {}))))))

    (testing "multipart-checker enforces topology-aware node and drive quorum tolerances"
      (let [drive-1 {:process :nemesis :type :info :f :fail-drive :value {:node "n1" :dir "/var/lib/rustfs/data1"}}
            drive-2 {:process :nemesis :type :info :f :fail-drive :value {:node "n1" :dir "/var/lib/rustfs/data2"}}
            drive-3 {:process :nemesis :type :info :f :fail-drive :value {:node "n2" :dir "/var/lib/rustfs/data1"}}
            drive-4 {:process :nemesis :type :info :f :fail-drive :value {:node "n2" :dir "/var/lib/rustfs/data2"}}
            restore-drives {:process :nemesis :type :info :f :restore-drive :value :all}
            fail-503-on (fn [coord]
                          [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                           {:process 0 :type :fail :f :complete-multipart :coordinator coord :stage :empty-list-parts
                            :value {:key "mp-0"}
                            :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "unavailable"]}])]
        ;; :2x2 and :2x4 permit 503 on single-node kill, :1x2 permits 503 on 1 drive fault, :1x4 permits 503 on 2 drive faults
        (doseq [[topo faults] [[:2x2 [killed-n4]]
                               [:2x4 [killed-n4]]
                               [:1x2 [drive-1]]
                               [:1x4 [drive-1 drive-2]]
                               [:4x1 [drive-1 drive-3]]
                               [:4x1 [killed-n4 drive-1]]
                               [:4x4 [killed-n4 drive-1]]
                               [:2x4 [drive-1 drive-2 drive-3 drive-4]]]]
          (let [hist (mk-history (concat faults (fail-503-on "n1") [start-all started-n4 restore-drives] ok-complete [final-get]))]
            (is (true? (:valid? (checker/check chk {:topology topo} hist {})))
                (str "expected 503 permitted for topology " topo))))

        ;; Within write quorum tolerance, 503 must still fail
        (doseq [[topo faults] [[:1x4 [drive-1]]
                               [:2x2 [drive-1]]
                               [:2x4 [drive-1 drive-2 drive-3]]
                               [:4x1 [killed-n4]]
                               [:4x1 [drive-1]]
                               [:4x4 [killed-n4 {:process :nemesis :type :info :f :fail-drive :value {:node "n4" :dir "/var/lib/rustfs/data1"}}]]]]
          (let [hist (mk-history (concat faults (fail-503-on "n1") [start-all started-n4 restore-drives] ok-complete [final-get]))
                res (checker/check chk {:topology topo} hist {})]
            (is (false? (:valid? res)) (str "expected 503 rejected for topology " topo))
            (is (= :degraded-empty-list-parts-503 (-> res :errors first :type)))))))

    (testing "coordinator-targeted shutdown/kill and post-start boot readiness 503s are tolerated, while post-ready/expired 503s fail"
      (let [fail-503-n4 [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                         {:process 0 :type :fail :f :complete-multipart :coordinator "n4" :stage :empty-list-parts
                          :value {:key "mp-0"}
                          :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "shutting down or booting"]}]
            ok-on-n4 [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                      {:process 0 :type :ok :f :complete-multipart :coordinator "n4"
                       :value {:key "mp-0" :expected-sha256 "fullhash"
                               :empty-parts-count 0 :first-part-list-count 1}}]
            start-all-nodes {:process :nemesis :type :info :f :start :value {"n1" :started "n2" :started "n3" :started "n4" :started}}
            shutdown-503 (mk-history (concat [kill-one] fail-503-n4 [killed-n4 started-n4] ok-complete [final-get]))
            booting-503 (mk-history (concat [kill-one killed-n4 start-all start-all-nodes] fail-503-n4 ok-complete [final-get]))
            healthy-n1-after-start-all (mk-history (concat [kill-one killed-n4 start-all start-all-nodes]
                                                           (fail-503-empty :complete-multipart)
                                                           ok-complete [final-get]))
            after-ok-on-n4 (mk-history (concat [kill-one killed-n4 start-all start-all-nodes]
                                               ok-on-n4
                                               fail-503-n4
                                               [final-get]))
            expired-boot (h/history
                          [{:index 0 :time 0 :process :nemesis :type :info :f :kill :value {"n4" :killed}}
                           {:index 1 :time 1000000 :process :nemesis :type :info :f :start :value {"n4" :started}}
                           {:index 2 :time 20000000000 :process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                           {:index 3 :time 20001000000 :process 0 :type :fail :f :complete-multipart :coordinator "n4"
                            :stage :empty-list-parts :value {:key "mp-0"}
                            :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "late 503"]}
                           {:index 4 :time 20002000000 :process 1 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                           {:index 5 :time 20003000000 :process 1 :type :ok :f :complete-multipart :coordinator "n1"
                            :value {:key "mp-0" :expected-sha256 "fullhash" :empty-parts-count 0 :first-part-list-count 1}}
                           {:index 6 :time 20004000000 :process 2 :type :ok :f :final-get :value {:key "mp-0" :found? true :sha256 "fullhash"}}])]
        (is (true? (:valid? (checker/check chk {:topology :4x4} shutdown-503 {}))))
        (is (true? (:valid? (checker/check chk {:topology :4x4} booting-503 {}))))
        (is (false? (:valid? (checker/check chk {:topology :4x4} healthy-n1-after-start-all {}))))
        (is (= :empty-list-parts-503 (-> (checker/check chk {:topology :4x4} healthy-n1-after-start-all {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk {:topology :4x4} after-ok-on-n4 {}))))
        (is (= :empty-list-parts-503 (-> (checker/check chk {:topology :4x4} after-ok-on-n4 {}) :errors first :type)))
        (is (false? (:valid? (checker/check chk {:topology :4x4} expired-boot {}))))))

    (testing "403 RequestTimeTooSkewed is permitted only while :clock or :clock-jump nemesis is active"
      (let [skew-403 [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                      {:process 0 :type :fail :f :complete-multipart :coordinator "n4" :stage :empty-list-parts
                       :value {:key "mp-0"}
                       :error [:multipart-before-complete :definite-fail 403 "RequestTimeTooSkewed" "The difference between the request time and the current time is too large."]}]
            access-denied-403 [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                               {:process 0 :type :fail :f :complete-multipart :coordinator "n4" :stage :empty-list-parts
                                :value {:key "mp-0"}
                                :error [:multipart-before-complete :definite-fail 403 "AccessDenied" "Access Denied"]}]
            bump-on {:process :nemesis :type :info :f :bump-clock :value {"n4" 1200000} :clock-offsets {"n4" 1200.0}}
            reset-clk {:process :nemesis :type :info :f :reset-clock :value ["n4"] :clock-offsets {"n4" 0.0}}
            jump-on {:process :nemesis :type :info :f :jump-clock :value {:node "n4" :days 45}}
            jump-off {:process :nemesis :type :info :f :restore-clock-jump :value ["n4"]}]
        (is (true? (:valid? (checker/check chk {:topology :4x4}
                                           (mk-history (concat [bump-on] skew-403 [reset-clk] ok-complete [final-get])) {}))))
        (is (true? (:valid? (checker/check chk {:topology :4x4}
                                           (mk-history (concat [jump-on] skew-403 [jump-off] ok-complete [final-get])) {}))))
        (is (false? (:valid? (checker/check chk {:topology :4x4}
                                            (mk-history (concat [bump-on reset-clk] skew-403 ok-complete [final-get])) {}))))
        (is (false? (:valid? (checker/check chk {:topology :4x4}
                                            (mk-history (concat [bump-on] access-denied-403 [reset-clk] ok-complete [final-get])) {}))))
        (is (false? (:valid? (checker/check chk {:topology :4x4}
                                            (mk-history (concat [bump-on] (fail-503-empty :complete-multipart) [reset-clk] ok-complete [final-get])) {}))))))

    (testing "single-node :pause/:pausing permits timeouts and 503s while still catching assertions, non-timeout errors, and post-resume 503s"
      (let [pause-one {:process :nemesis :type :info :f :pause :value :one}
            paused-n4 {:process :nemesis :type :info :f :pause :value {"n4" :paused}}
            resume-all {:process :nemesis :type :info :f :resume :value :all}
            resumed-n4 {:process :nemesis :type :info :f :resume :value {"n4" :resumed}}
            timeout-err [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                         {:process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :empty-list-parts
                          :value {:key "mp-0"}
                          :error [:multipart-before-complete :indeterminate nil "SdkClientException" "Unable to execute HTTP request: Read timed out"]}]
            first-part-timeout [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                                {:process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :first-part-list-parts
                                 :value {:key "mp-0"}
                                 :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "timeout"]}]
            assertion-err [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                           {:process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :empty-list-parts
                            :value {:key "mp-0"}
                            :error [:multipart-before-complete :indeterminate nil "ExceptionInfo" "non-empty"]}]
            no-such-upload-err [{:process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                                {:process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :empty-list-parts
                                 :value {:key "mp-0"}
                                 :error [:multipart-before-complete :not-found 404 "NoSuchUpload" "missing"]}]
            paused-ok (mk-history (concat [pause-one paused-n4] ok-complete [resume-all resumed-n4 final-get]))]
        ;; Active :pause permits 503 and client socket/API timeouts on both ListParts stages
        (is (true? (:valid? (checker/check chk {:topology :4x4}
                                           (mk-history (concat [pause-one paused-n4] (fail-503-empty :complete-multipart) [resume-all resumed-n4] ok-complete [final-get])) {}))))
        (is (true? (:valid? (checker/check chk {:topology :4x4}
                                           (mk-history (concat [pause-one paused-n4] timeout-err [resume-all resumed-n4] ok-complete [final-get])) {}))))
        (is (true? (:valid? (checker/check chk {:topology :4x4}
                                           (mk-history (concat [pause-one paused-n4] first-part-timeout [resume-all resumed-n4] ok-complete [final-get])) {}))))
        ;; In-flight :pausing (paired or unpaired) also permits 503 and timeouts
        (is (true? (:valid? (checker/check chk {:topology :4x4}
                                           (mk-history (concat [pause-one] (fail-503-empty :complete-multipart) [paused-n4 resume-all resumed-n4] ok-complete [final-get])) {}))))
        (is (true? (:valid? (checker/check chk {:topology :4x4}
                                           (mk-history (concat [pause-one] timeout-err [resume-all resumed-n4] ok-complete [final-get])) {}))))
        ;; Client assertions, non-timeout/non-503 errors, and post-resume 503s still fail
        (is (false? (:valid? (checker/check chk {:topology :4x4}
                                            (mk-history (concat [pause-one paused-n4] assertion-err [resume-all resumed-n4] ok-complete [final-get])) {}))))
        (is (false? (:valid? (checker/check chk {:topology :4x4}
                                            (mk-history (concat [pause-one paused-n4] no-such-upload-err [resume-all resumed-n4] ok-complete [final-get])) {}))))
        (is (false? (:valid? (checker/check chk {:topology :4x4}
                                            (mk-history (concat [pause-one paused-n4 resume-all resumed-n4] (fail-503-empty :complete-multipart) ok-complete [final-get])) {}))))
        ;; :pause alone does not count as a strict :kill/:drive degraded empty ListParts observation
        (is (= 0 (:degraded-empty-list-parts-ok (checker/check strict-chk {:topology :4x4} paused-ok {}))))
        (is (= :unknown (:valid? (checker/check strict-chk {:topology :4x4} paused-ok {}))))))

    (testing "timeline-window-for-nanos handles nil next :time, non-monotonic Stagger timestamps, and equal-timestamp bounds"
      ;; 1. Entry at (inc end-pos) has :time nil (must not throw NullPointerException)
      (let [nil-next-hist [{:index 0 :time 0 :process 0 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                           {:index 1 :time 1000000 :process :nemesis :type :info :f :kill :value {"n4" :killed}}
                           {:index 2 :time 2000000 :process :nemesis :type :info :f :start :value {"n4" :started}}
                           {:index 3 :time 3000000 :process 0 :type :ok :f :complete-multipart :coordinator "n1"
                            :value {:key "mp-0" :expected-sha256 "fullhash"
                                    :empty-parts-count 0 :first-part-list-count 1
                                    :empty-list-parts-start-nanos 1200000 :empty-list-parts-end-nanos 1800000}}
                           {:index 4 :time nil :process 2 :type :ok :f :final-get :value {:key "mp-0" :found? true :sha256 "fullhash"}}]
            res (checker/check strict-chk {:topology :4x4} nil-next-hist {})]
        (is (true? (:valid? res)))
        (is (= 1 (:degraded-empty-list-parts-ok res))))

      ;; 2. Non-monotonic Stagger timestamps (t_{i+1} < t_i) must not drop the fault snapshot
      (let [non-mono-hist (h/history
                           [{:index 0 :time 0 :process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                            {:index 1 :time 2000000 :process :nemesis :type :info :f :start-partition :value :random-halves}
                            {:index 2 :time 1500000 :process :nemesis :type :info :f :stop-partition :value :network-healed}
                            {:index 3 :time 3000000 :process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :empty-list-parts
                             :value {:key "mp-0" :empty-list-parts-start-nanos 1800000 :empty-list-parts-end-nanos 2200000}
                             :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "partitioned"]}
                            {:index 4 :time 4000000 :process 1 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                            {:index 5 :time 5000000 :process 1 :type :ok :f :complete-multipart :coordinator "n1"
                             :value {:key "mp-0" :expected-sha256 "fullhash" :empty-parts-count 0 :first-part-list-count 1}}
                            {:index 6 :time 6000000 :process 2 :type :ok :f :final-get :value {:key "mp-0" :found? true :sha256 "fullhash"}}])
            reverse-non-mono (h/history
                              [{:index 0 :time 0 :process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                               {:index 1 :time 2000000 :process 3 :type :ok :f :get-object :value {:key "mp-other" :found? false}}
                               {:index 2 :time 1500000 :process :nemesis :type :info :f :start-partition :value :random-halves}
                               {:index 3 :time 3000000 :process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :empty-list-parts
                                :value {:key "mp-0" :empty-list-parts-start-nanos 1600000 :empty-list-parts-end-nanos 1900000}
                                :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "partitioned"]}
                               {:index 4 :time 3500000 :process :nemesis :type :info :f :stop-partition :value :network-healed}
                               {:index 5 :time 4000000 :process 1 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                               {:index 6 :time 5000000 :process 1 :type :ok :f :complete-multipart :coordinator "n1"
                                :value {:key "mp-0" :expected-sha256 "fullhash" :empty-parts-count 0 :first-part-list-count 1}}
                               {:index 7 :time 6000000 :process 2 :type :ok :f :final-get :value {:key "mp-0" :found? true :sha256 "fullhash"}}])]
        (is (true? (:valid? (checker/check chk {:topology :4x4} non-mono-hist {}))))
        (is (true? (:valid? (checker/check chk {:topology :4x4} reverse-non-mono {})))))

      ;; 3. Equal-timestamp bounds (t_i == t_next == lo == hi) must retain fault snapshots
      (let [equal-ts-hist (h/history
                           [{:index 0 :time 1000000 :process 0 :type :invoke :f :complete-multipart :value {:key "mp-0"}}
                            {:index 1 :time 1000000 :process :nemesis :type :info :f :start-partition :value :random-halves}
                            {:index 2 :time 1000000 :process :nemesis :type :info :f :stop-partition :value :network-healed}
                            {:index 3 :time 1000000 :process 0 :type :fail :f :complete-multipart :coordinator "n1" :stage :empty-list-parts
                             :value {:key "mp-0" :empty-list-parts-start-nanos 1000000 :empty-list-parts-end-nanos 1000000}
                             :error [:multipart-before-complete :indeterminate 503 "ServiceUnavailable" "partitioned"]}
                            {:index 4 :time 2000000 :process 1 :type :invoke :f :complete-multipart :value {:key "mp-0" :expected-sha256 "fullhash"}}
                            {:index 5 :time 3000000 :process 1 :type :ok :f :complete-multipart :coordinator "n1"
                             :value {:key "mp-0" :expected-sha256 "fullhash" :empty-parts-count 0 :first-part-list-count 1}}
                            {:index 6 :time 4000000 :process 2 :type :ok :f :final-get :value {:key "mp-0" :found? true :sha256 "fullhash"}}])]
        (is (true? (:valid? (checker/check chk {:topology :4x4} equal-ts-hist {}))))))

    (testing ":minority and :minority-third kill bounds match Jepsen db-nodes on actual cluster node count"
      (let [kill-minority {:process :nemesis :type :info :f :kill :value :minority}
            kill-third {:process :nemesis :type :info :f :kill :value :minority-third}
            unpaired-minority (mk-history (concat [kill-minority] (fail-503-empty :complete-multipart) ok-complete [final-get]))
            unpaired-third (mk-history (concat [kill-third] (fail-503-empty :complete-multipart) ok-complete [final-get]))]
        ;; :minority kills (quot N 2): 2 on 4x4 (>1), 3 on dual-3x2 (>1), 4 on 2-pool 4x4 (>1) -> quorum-loss 503 allowed
        (doseq [test-map [{:topology :4x4}
                          {:topology :4x4 :nodes ["n1" "n2" "n3" "n4"]}
                          {:topology :dual-3x2}
                          {:topology :dual-3x2 :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]}
                          {:topology :4x4 :pools 2}
                          {:topology :4x4 :nodes ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8"]}]]
          (is (true? (:valid? (checker/check chk test-map unpaired-minority {})))
              (str "expected :minority quorum-loss 503 permitted for " test-map)))
        ;; :minority-third kills (quot (dec N) 3): 2 on 2-pool 4x4 (N=8, >1) -> quorum-loss 503 allowed
        (is (true? (:valid? (checker/check chk {:topology :4x4 :pools 2} unpaired-third {}))))
        (is (true? (:valid? (checker/check chk {:topology :4x4 :nodes ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8"]} unpaired-third {}))))
        ;; :minority on 3x2 (quot 3 2 = 1 <= 1) and :minority-third on 4x4 (quot 3 3 = 1 <= 1) stay single-node -> 503 rejected
        (is (false? (:valid? (checker/check chk {:topology :3x2} unpaired-minority {}))))
        (is (false? (:valid? (checker/check chk {:topology :4x4} unpaired-third {}))))))))

(deftest multipart-list-parts-confirmed-degradation
  (let [chk (rcheck/multipart-checker {:require-degraded-empty-list-parts? true})
        test {:topology :4x1 :nodes ["n1" "n2" "n3" "n4"]}
        kill {:process :nemesis :type :info :f :kill :value :one}
        killed (assoc kill :value {"n4" :killed})
        start (assoc kill :f :start :value :all)
        started (assoc start :value {"n1" :started "n2" :started "n3" :started "n4" :started})
        inv {:process 0 :type :invoke :f :complete-multipart :value {:key "k" :expected-sha256 "x"}}
        ok (-> inv (assoc :type :ok :coordinator "n1")
               (update :value merge {:empty-parts-count 0 :first-part-list-count 1}))
        final {:process 1 :type :ok :f :final-get :value {:key "k" :found? true :sha256 "x"}}
        check (fn [ops] (checker/check chk test (mk-history (concat ops [final])) {}))]
    (testing "only post-confirmation and pre-restart activity counts for #10678"
      (let [outage (check [kill killed inv ok start started])]
        (is (true? (:valid? outage)))
        (is (= 1 (:degraded-empty-list-parts-ok outage))))
      (doseq [ops [[(assoc kill :value ["n4"]) inv ok]
                   [kill (assoc killed :error :failed) inv ok]
                   [kill (assoc killed :value {"foreign" :killed}) inv ok]
                   [kill killed inv (dissoc ok :coordinator)]
                   [kill killed inv (update ok :value dissoc :first-part-list-count)]
                   [kill killed start inv ok started]
                   [kill killed start inv started
                    (update ok :value merge {:empty-list-parts-start-nanos 3250000
                                             :empty-list-parts-end-nanos 3750000})]
                   [(assoc kill :f :fail-drive :value {:node "n4" :dir "/data1"})
                    (assoc kill :f :restore-drive :value nil) inv ok]]]
        (let [r (check ops)]
          (is (= :unknown (:valid? r)) ops)
          (is (zero? (:degraded-empty-list-parts-ok r)) ops))))
    (testing "an XML decoder failure on n1 is no timeout when n4 is paused"
      (let [bad (assoc inv :type :fail :coordinator "n1" :stage :empty-list-parts
                       :error [:multipart-before-complete :indeterminate nil "SdkClientException"
                               "Unable to unmarshall response"])
            result (check [(assoc kill :f :pause :value {"n4" :paused}) inv bad
                           (assoc kill :f :resume :value {"n4" :resumed}) inv ok])]
        (is (false? (:valid? result)))
        (is (= :empty-list-parts-failed (-> result :errors first :type)))))))
