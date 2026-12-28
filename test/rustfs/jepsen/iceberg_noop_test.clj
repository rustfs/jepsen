(ns rustfs.jepsen.iceberg-noop-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.generator.test :as gt]
            [rustfs.jepsen.iceberg-noop :as ino]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads]))

(def bucket "catalog-ffff0000-0000-0000-0000-000000000000")
(def opts {:nodes ["n1" "n2" "n3" "n4"] :topology :4x1 :faults #{:kill}})
(def table-root (str "s3://" bucket "/tables/77777777-7777-7777-7777-777777777777"))
(def files (#'ino/fixture bucket table-root))
(def hashes (update-vals files s3/sha256-hex))
(defn snapshot [id]
  {:id id :seq (- id 100) :operation (if (= id 101) "append" "overwrite")
   :parent (when (= id 102) 101)
   :list (str table-root "/metadata/snap-" id ".avro")})
(defn head [n ids]
  {:root table-root :uuid "uuid" :generation n :token (str "token-" n) :location (str "meta-" n)
   :current (last ids) :main (last ids) :branch "branch" :snapshots (mapv snapshot ids)})
(def initial (head 2 [101]))
(def committed (head 3 [101 102]))
(def expired (head 4 [102]))
(defn done [n f v] {:node n :f f :type :ok :value v})
(defn nem [f v] {:process :nemesis :type :info :f f :value v})
(def history
  (vec (concat [(done "n1" :noop-seed {:bucket bucket :head initial})
                (nem :kill {"n4" :killed})
                (done "n2" :noop-overwrite committed)
                (nem :start {"n4" :started})
                (nem :wait-cluster-ready :all-nodes-ready)]
               (for [n (:nodes opts)] (done n :noop-recovered {:head committed :hashes hashes}))
               [(done "n3" :noop-expire expired)]
               (for [n (:nodes opts)]
                 (done n :noop-final {:head expired :hashes (dissoc hashes "metadata/snap-101.avro")})))))

(deftest real-iceberg-v2-data
  (is (= 4 (count files)))
  (is (= "tables/77777777-7777-7777-7777-777777777777/metadata/append.avro"
         (#'ino/key-for bucket table-root "metadata/append.avro")))
  (is (thrown? Exception (#'ino/fixture bucket "s3://other/tables/bad")))
  (is (contains? workloads/explicitly-configured-workloads :s3-tables-merge))
  (doseq [[k raw] files]
    (let [s (String. ^bytes raw "ISO-8859-1")]
      (if (.endsWith k ".avro")
        (do (is (.startsWith s "Obj\u0001"))
            (is (.contains s table-root))
            (is (not (.contains s "catalog-00000000-"))))
        (do (is (.startsWith s "PAR1")) (is (.endsWith s "PAR1"))))))
  (let [body (#'ino/commit table-root "uuid" :overwrite)
        snap (get-in body ["updates" 0 "snapshot"])]
    (is (= 101 (get-in body ["requirements" 1 "snapshot-id"])))
    (is (= 101 (get snap "parent-snapshot-id")))
    (is (= "overwrite" (get-in snap ["summary" "operation"])))
    (is (= "0" (get-in snap ["summary" "changed-partition-count"])))
    (is (= "1" (get-in snap ["summary" "total-records"]))))
  (let [gen ((:phased-generator-fn (ino/workload opts)) opts nil nil)
        schedule (take-nth 2 (gt/perfect* opts (gt/n+nemesis-context 4) gen))]
    (is (= (mapv :f history) (mapv :f schedule)))))

(deftest no-op-retains-parent-manifest-after-expiry
  (let [check #(:valid? (checker/check (ino/noop-checker) opts % {}))]
    (is (true? (check history)))
    (doseq [h [(pop history) (assoc-in history [1 :value] {"n3" :killed})
               (assoc-in history [6 :node] "n1")]]
      (is (= :unknown (check h))))
    (doseq [h [(assoc-in history [2 :type] :fail)
               (assoc-in history [5 :type] :fail)
               (assoc-in history [9 :value :snapshots] [(:snapshots initial)])
               (assoc-in history [9 :value :branch] "tag")
               (assoc-in history [10 :value :head] committed)
               (assoc-in history [13 :value :hashes "metadata/append.avro"] "corrupt")
               (update-in history [10 :value :hashes] dissoc "data/dt=2024-01-01/part-1.parquet")]]
      (is (false? (check h))))))
