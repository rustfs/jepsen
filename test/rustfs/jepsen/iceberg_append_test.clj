(ns rustfs.jepsen.iceberg-append-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.generator.test :as gt]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.iceberg-noop :as ino]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads]))

(def opts {:nodes ["n1" "n2" "n3" "n4"] :topology :4x1 :faults #{:kill} :concurrency 4})
(def bucket "catalog-00000000-0000-0000-0000-999999999999")
(def root (str "s3://" bucket "/tables/22222222-2222-2222-2222-222222222222"))
(def files (#'ino/append-files bucket root))
(def base {:root root :uuid "abc" :generation 1 :location "v1" :token "t1" :snapshots []})

(defn history [winner loser]
  (let [first-snap {:id winner :parent nil :seq 1 :operation "append"
                    :list (str root "/metadata/snap-" winner ".avro")}
        second-snap {:id loser :parent winner :seq 2 :operation "append"
                     :list (str root "/metadata/snap-" loser "-retry.avro")}
        middle (assoc base :generation 2 :token "t2" :location "v2" :current winner :main winner
                      :branch "branch" :snapshots [first-snap])
        final (assoc middle :generation 3 :token "t3" :location "v3" :current loser :main loser
                     :snapshots (vec (sort-by :id [first-snap second-snap])))
        hashes (update-vals (dissoc files (str "metadata/snap-" loser ".avro")
                                    (str "metadata/snap-" winner "-retry.avro")) s3/sha256-hex)]
    (into [{:type :ok :f :append-seed :node "n1" :value {:bucket bucket :head base}}
           {:type :info :f :kill :process :nemesis :value {"n4" :killed}}
           {:type :ok :f :append-race :node "n1" :candidate winner
            :value {:status 200 :location "v2" :base-token "t1" :start 0 :end 5}}
           {:type :fail :f :append-race :node "n2" :candidate loser
            :value {:status 409 :error-type "CommitFailedException" :base-token "t1" :start 1 :end 6}}
           {:type :ok :f :append-retry :node "n3" :value {:winner middle :retried loser :head final :location "v3"}}
           {:type :info :f :start :process :nemesis :value {"n4" :started}}
           {:type :info :f :wait-cluster-ready :process :nemesis :value :all-nodes-ready}]
          (for [node (:nodes opts)]
            {:type :ok :f :append-final :node node :value {:head final :hashes hashes}}))))

(defn verdict [h] (:valid? (checker/check (ino/append-checker) opts h {})))

(deftest both-orders-preserve-live-rows
  (is (= 8 (count files)))
  (doseq [[winner loser] [[101 201] [201 101]]]
    (let [h (history winner loser)
          first-body (#'ino/append-body base winner nil)
          retry-body (#'ino/append-body base loser winner)
          retry-list (str "metadata/snap-" loser "-retry.avro")
          avro (String. ^bytes (files retry-list) "ISO-8859-1")]
      (is (= {"type" "assert-ref-snapshot-id" "ref" "main" "snapshot-id" nil}
             (get-in first-body ["requirements" 1])))
      (is (= winner (get-in retry-body ["requirements" 1 "snapshot-id"])
             (get-in retry-body ["updates" 0 "snapshot" "parent-snapshot-id"])))
      (is (= 2 (get-in retry-body ["updates" 0 "snapshot" "sequence-number"])))
      (is (= loser (get-in retry-body ["updates" 1 "snapshot-id"])))
      (is (= (str root "/" retry-list) (get-in retry-body ["updates" 0 "snapshot" "manifest-list"])))
      (doseq [m ["metadata/append.avro" "metadata/second.avro"]]
        (is (.contains avro (str root "/" m))))
      (is (true? (verdict h)))
      (is (true? (verdict (assoc h 2 (h 3) 3 (h 2))))))))

(deftest reject-lost-updates-and-incomplete-evidence
  (let [h (history 101 201)]
    (doseq [bad [(assoc h 3 (assoc (h 2) :candidate 201 :node "n2"))
                 (assoc-in h [3 :value :error-type] "DifferentConflict")
                 (assoc-in h [2 :value :base-token] "other")
                 (assoc-in h [4 :value :winner :location] "unacknowledged")
                 (assoc-in h [4 :value :head :generation] 4)
                 (assoc-in h [4 :value :retried] 101)
                 ;; Even unanimous observations cannot certify a detached snapshot.
                 (reduce #(assoc-in %1 [%2 :value :head :snapshots 1 :parent] nil)
                         h [4 7 8 9 10])
                 (assoc-in h [7 :value :head :current] 101)
                 (assoc-in h [8 :value :hashes "metadata/append.avro"] "corrupted")
                 (update-in h [10 :value :hashes] dissoc "data/dt=2024-01-02/part-2.parquet")]]
      (is (false? (verdict bad))))
    (doseq [incomplete [(pop h) (assoc-in h [3 :value :start] 5) (assoc-in h [5 :type] :ok)
                        (assoc-in h [1 :value] {"n3" :killed}) (assoc-in h [9 :node] "n4")]]
      (is (= :unknown (verdict incomplete))))))

(deftest retry-only-a-confirmed-loser
  (let [h (history 101 201)
        {:keys [winner head] :as expected} (:value (h 4))
        state {:head base :attempts {101 (:value (h 2)) 201 (:value (h 3))}}
        posted (atom nil)
        req {:prefix bucket :service "s3tables"}]
    (with-redefs [ino/head! (fn [_] (if @posted head winner))
                  admin/admin-request! (fn [request]
                                         (reset! posted request)
                                         {:status 200 :body "{\"metadata-location\":\"v3\"}"})]
      (doseq [invalid [(assoc-in state [:attempts 201 :status] 200)
                       (assoc-in state [:attempts 201 :error-type] "TableAlreadyExistsException")
                       (assoc-in state [:attempts 101 :location] "wrong")]]
        (is (thrown? clojure.lang.ExceptionInfo (#'ino/rebase! req invalid)))
        (is (nil? @posted)))
      (is (= expected (#'ino/rebase! req state)))
      (is (= "POST" (:method @posted)))
      (is (= (str "/iceberg/v1/" bucket "/namespaces/ns_a/tables/txn") (:path @posted)))
      (let [body (admin/parse-json-body @posted)]
        (is (= "abc" (get-in body ["requirements" 0 "uuid"])))
        (is (== 101 (get-in body ["requirements" 1 "snapshot-id"])))
        (is (== 201 (get-in body ["updates" 0 "snapshot" "snapshot-id"])))))))

(deftest race-schedule
  (is (contains? workloads/explicitly-configured-workloads :s3-tables-append))
  (doseq [invalid [(assoc opts :concurrency 1) (assoc opts :faults #{:pause})
                   (assoc opts :nodes ["n1" "n2" "n3"])]]
    (is (thrown? Exception (ino/append-workload invalid))))
  (let [gen ((:phased-generator-fn (ino/append-workload opts)) opts nil nil)
        schedule (take-nth 2 (gt/perfect* opts (gt/n+nemesis-context 4) gen))]
    (is (= (mapv :f (history 101 201)) (mapv :f schedule)))
    (is (= #{101 201} (set (keep :candidate schedule))))))
