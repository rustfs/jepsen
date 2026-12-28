(ns rustfs.jepsen.mixed-replication-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as cli]
            [jepsen.checker :as checker]
            [jepsen.generator.test :as gt]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.mixed-replication :as mixed]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads]))

(def nodes ["a1" "a2" "a3" "b1" "b2" "b3"])
(def opts {:nodes nodes :topology :dual-3x2 :faults #{:kill} :pools 1
           :workload :mixed-version-replication :upgrade-from-binary "legacy" :local-binary "new"
           :source-sha256 "legacy-sha" :candidate-sha256 "candidate-sha"})
(def binaries
  (merge (zipmap (take 3 nodes) (repeat {:process {:pid 123 :start-ticks "1234"} :version "rustfs 1.0.3" :sha256 "legacy-sha"}))
         (zipmap (drop 3 nodes) (repeat {:process {:pid 123 :start-ticks "1234"} :version "rustfs 1.0.7" :sha256 "candidate-sha"}))))
(defn version [k id] {:key k :version-id id :sha256 (str "sha" id)})
(def seed {:old (version "wal/archive" "old") :new (version "wal/archive" "new")
           :on (version "wal/marker" "m") :off (version "keep/marker" "n")
           :soft (version "soft/archive" "s") :soft-marker "sm"
           :original (version "mirror/archive" "null")
           :mirror (assoc (version "mirror/archive" "uuid") :sha256 "shanull")})
(def deletion {:outage [{"b3" :down} {"b3" :down}] :removed "old" :removed-mirror "null" :removed-soft ["s" "sm"] :on-marker "on" :off-marker "off"
               :wal-control (version "wal/later" "wc") :keep-control (version "keep/later" "kc")
               :soft-control (version "soft/later" "sc")
               :mirror-control (version "mirror/later" "mc")})
(defn inventory
  ([deleted] (inventory seed deleted))
  ([objects deleted]
   (into {} (for [n nodes
                  :let [source? (.startsWith n "a")
                        row (#'mixed/expected objects deleted source?)]]
              [n (cond-> row source? (assoc :ordinary (dissoc row :versions :markers)))]))))
(defn done [f v] {:process 0 :f f :type :ok :value v})
(defn nem [f v] {:process :nemesis :f f :type :info :value v})
(def complete
  [(done :mixed-prepare {:binaries binaries :seed seed :rows (inventory nil)
                          :baseline (inventory (dissoc seed :soft-marker) nil)})
   (nem :kill {"b3" :killed})
   (done :mixed-delete deletion)
   (nem :start {"b3" :started})
   (nem :wait-cluster-ready :all-nodes-ready)
   (done :mixed-converged (inventory deletion))
   (done :mixed-final {:binaries (assoc-in binaries ["b3" :process :pid] 456) :rows (inventory deletion)})])

(deftest source-binary-and-target-binary-are-independent
  (is (contains? workloads/explicitly-configured-workloads :mixed-version-replication))
  (is (some? (:phased-generator-fn (mixed/workload opts))))
  (doseq [n (take 3 nodes)]
    (is (= ["legacy" "legacy-sha"] ((juxt :local-binary :candidate-sha256) (db/release-for-node opts n)))))
  (doseq [n (drop 3 nodes)] (is (= opts (db/release-for-node opts n))))
  (is (thrown? Exception (mixed/workload (assoc opts :source-sha256 "candidate-sha"))))
  (is (thrown? Exception (mixed/workload (assoc opts :faults #{}))))
  (let [xml (#'mixed/config-xml "arn:rustfs:replication::test:target")]
    (is (= 3 (count (re-seq #"<DeleteReplication><Status>Enabled" xml))))
    (is (= 1 (count (re-seq #"<DeleteMarkerReplication><Status>Disabled" xml))))
    (is (= 3 (count (re-seq #"<DeleteMarkerReplication><Status>Enabled" xml))))
    (is (= 1 (count (re-seq #"<ExistingObjectReplication><Status>Disabled" xml))))
    (is (= 1 (count (re-seq #"<DeleteReplication><Status>Disabled" xml))))))

(deftest cross-version-evidence
  (let [check #(:valid? (checker/check (mixed/replication-checker) opts % {}))]
    (is (true? (check complete)))
    (is (= {["wal/marker" "on" true] 1 ["soft/archive" "sm" true] 1}
           (get-in complete [6 :value :rows "b2" :markers])))
    (is (= ["n" "shan"] (get-in complete [6 :value :rows "b2" :current "keep/marker"])))
    (is (= ["s" "shas"] (get-in complete [6 :value :rows "b2" :soft])))
    (is (= :absent (get-in complete [6 :value :rows "a2" :soft])))
    (is (= :absent (get-in complete [6 :value :rows "b2" :current "soft/archive"])))
    (is (= ["uuid" "shanull"] (get-in complete [6 :value :rows "b3" :mirror])))
    (is (= :absent (get-in complete [6 :value :rows "a3" :original])))
    (testing "no proof of version skew, active outage or complete verification"
      (doseq [h [(pop complete)
                 (assoc-in complete [0 :value :binaries "a1" :version] "rustfs 1.0.30")
                 (assoc-in complete [6 :value :binaries "b2" :sha256] "legacy-sha")
                 (assoc-in complete [6 :value :binaries] binaries)
                 (assoc-in complete [2 :value :outage] [{"b3" :down}])
                 (assoc-in complete [2 :value :removed] "new")
                 (assoc-in complete [2 :value :removed-mirror] "uuid")
                 (assoc-in complete [0 :value :seed :mirror :version-id] "null")
                 (assoc-in complete [0 :value :seed :mirror :sha256] "different")
                 (assoc-in complete [2 :value :removed-soft] ["s"])
                 (update-in complete [0 :value :baseline] dissoc "b2")
                 (assoc-in complete [1 :value] {"a1" :killed})
                 (update-in complete [6 :value :rows] dissoc "b1")
                 (update-in complete [0 :value :rows] dissoc "b3")]]
        (is (= :unknown (check h)))))
    (testing "hanging old-version DELETE, disabled marker leak, later resurrection and failed final"
      (doseq [h [(assoc-in complete [5 :value "b2" :older] ["old" "shaold"])
                 (assoc-in complete [6 :value :rows "b3" :soft] :absent)
                 (assoc-in complete [6 :value :rows "b3" :mirror] :absent)
                 (assoc-in complete [6 :value :rows "a3" :original] ["null" "shanull"])
                 (assoc-in complete [6 :value :rows "a3" :soft] ["s" "shas"])
                 (update-in complete [6 :value :rows "b1" :markers] dissoc ["soft/archive" "sm" true])
                 (update-in complete [0 :value :rows "b1" :markers] dissoc ["soft/archive" "sm" true])
                 (assoc-in complete [6 :value :rows "b1" :versions ["wal/archive" "old" false]] 1)
                 (assoc-in complete [6 :value :rows "b1" :markers ["keep/marker" "off" true]] 1)
                 (assoc-in complete [6 :value :rows "b2" :markers] {})
                 (assoc-in complete [6 :value :rows "a1" :markers] {})
                 (assoc-in complete [6 :value :rows "b3" :current "wal/marker"] ["m" "sham"])
                 (assoc-in complete [0 :value :rows "b1" :older] :absent)
                 (assoc-in complete [6 :type] :fail)]]
        (is (false? (check h)))))))

(deftest kill-and-restart-bracket-source-delete
  (let [gen ((:phased-generator-fn (mixed/workload opts)) opts nil nil)
        scheduled (vec (take-nth 2 (gt/perfect* opts (gt/n+nemesis-context 6) gen)))]
    (is (= (mapv :f complete) (mapv :f scheduled)))
    (is (= [["b3"] ["b3"]] (mapv :value (filter #(#{:kill :start} (:f %)) scheduled))))
    (is (= [:kill :start :wait-cluster-ready] (mapv :f (filter #(= :nemesis (:process %)) scheduled))))))

(deftest source-and-target-version-lookups
  (let [requests (atom [])]
    (with-redefs-fn {#'mixed/connect (fn [_ node] node)
                     #'s3/close-client! (constantly nil)
                     #'s3/list-versions! (constantly {:versions [] :delete-markers []})
                     #'mixed/read! (fn [node _ k id local?] (swap! requests conj [node k id local?]) :absent)}
      (fn []
        (doseq [node nodes] (#'mixed/inventory! opts node "bucket" seed))
        (let [seen (set @requests)]
          (doseq [node nodes]
            (doseq [[k id] [["mirror/archive" "null"] ["mirror/archive" nil] ["wal/archive" "old"]
                            ["keep/marker" nil] ["soft/archive" "s"] ["soft/archive" nil]]]
              (is (contains? seen [node k id true]))
              (is (= (.startsWith node "a") (contains? seen [node k id false]))))
            (is (= (.startsWith node "b") (contains? seen [node "mirror/archive" "uuid" true])))))))))

(deftest distinguish-source-readback-from-target-marker-loss
  (let [history (-> complete
                    (assoc-in [6 :value :rows "a3" :current "mirror/archive"] ["uuid" "shanull"])
                    (update-in [6 :value :rows "b2" :markers] dissoc ["soft/archive" "sm" true]))
        result (checker/check (mixed/replication-checker) opts history {})
        errors (into {} (map (juxt :node identity) (:errors result)))]
    (is (false? (:valid? result)))
    (is (= #{"a3" "b2"} (set (keys errors))))
    (is (= :source (get-in errors ["a3" :site])))
    (is (= [:current] (keys (get-in errors ["a3" :differences]))))
    (is (= :absent (get-in errors ["a3" :differences :current :expected "mirror/archive"])))
    (is (= :target (get-in errors ["b2" :site])))
    (is (= [:markers] (keys (get-in errors ["b2" :differences]))))))

(defn check [test history]
  (checker/check (mixed/replication-checker) test history {}))

(def same-opts
  (-> opts (dissoc :upgrade-from-binary)
      (assoc :replication-same-binary true :source-sha256 "candidate-sha")))

(def same-run
  (reduce (fn [h [i n]]
            (update-in h [i :value :binaries n] assoc :version "rustfs main" :sha256 "candidate-sha"))
          complete (for [i [0 6] n nodes] [i n])))

(deftest candidate-control-is-explicit-and-pinned
  (let [{:keys [options errors]} (cli/parse-opts ["--replication-same-binary"] core/cli-opts)
        built (core/rustfs-test (-> same-opts
                                    (dissoc :source-sha256)
                                    (assoc :replication-same-binary (:replication-same-binary options)
                                           :rate 1 :time-limit 60)))]
    (is (nil? errors))
    (is (= "candidate-sha" (:source-sha256 built) (:candidate-sha256 built)))
    (is (nil? (:upgrade-from-binary built))))
  (is (some? (:phased-generator-fn (mixed/workload same-opts))))
  (doseq [n nodes] (is (= same-opts (db/release-for-node same-opts n))))
  (doseq [misconfigured [(assoc same-opts :upgrade-from-binary "legacy")
                         (assoc same-opts :source-sha256 "legacy-sha")
                         (dissoc same-opts :candidate-sha256)
                         (dissoc same-opts :replication-same-binary)
                         (dissoc opts :upgrade-from-binary)]]
    (is (thrown? Exception (mixed/workload misconfigured))))
  (is (true? (:valid? (check same-opts same-run))))
  (is (= :candidate-to-candidate (:comparison (check same-opts same-run))))
  (is (= :legacy-to-candidate (:comparison (check opts complete))))
  (is (= :unknown (:valid? (check same-opts complete))))
  (is (= :unknown (:valid? (check opts same-run))))
  (doseq [index [0 6] node nodes]
    (is (= :unknown (:valid? (check same-opts (assoc-in same-run [index :value :binaries node :sha256] "other")))))))

(deftest proxy-evidence-requires-matching-local-absence-and-all-targets
  (let [h (-> complete
              (assoc-in [5 :value "a1" :ordinary :current "mirror/archive"] ["uuid" "shanull"])
              (assoc-in [6 :value :rows "a2" :ordinary :soft] ["s" "shas"]))
        result (check opts h)]
    (is (true? (:valid? result)))
    (is (= #{[:recovered "a1" "mirror/archive" nil] [:final "a2" "soft/archive" "s"]}
           (set (map (juxt :phase :node :key :version-id) (:proxy-readbacks result)))))
    (doseq [bad [(assoc-in h [6 :value :rows "a2" :ordinary :soft] ["s" "wrong"])
                 (assoc-in h [6 :value :rows "a2" :ordinary :soft] ["other" "shas"])
                 (assoc-in h [6 :value :rows "a2" :ordinary :current "soft/archive"] ["s" "shas"])
                 (assoc-in h [6 :value :rows "a1" :ordinary :current "wal/archive"] :absent)
                 (assoc-in h [6 :value :rows "b3" :soft] :absent)
                 (update-in h [6 :value :rows "b2" :versions] dissoc ["soft/archive" "s" false])]]
      (let [r (check opts bad)]
        (is (false? (:valid? r)))
        (is (some #(= :readback-mismatch (:type %)) (:errors r)))))
    (let [missing (update-in h [6 :value :rows "a2" :ordinary] dissoc :soft)]
      (is (= :unknown (:valid? (check opts missing))))
      (is (false? (:valid? (check opts (assoc-in missing [6 :value :rows "b1" :markers] {}))))))))

(deftest source-delete-marker-authority
  (let [bypass #(assoc-in % [6 :value :rows "a1" :ordinary :current "keep/marker"] ["n" "shan"])
        legacy (check opts (bypass complete))
        control (check same-opts (bypass same-run))]
    (is (true? (:valid? legacy)))
    (is (true? (:marker? (first (:proxy-readbacks legacy)))))
    (is (false? (:valid? control)))
    (is (= [:source-marker-bypassed] (mapv :type (:errors control))))))

(deftest target-marker-loss-remains-a-failure-with-matching-proxy-reads
  ;; Shape of the 1.0.3 -> 1.1.0 trial. Independently mirrored UUID still
  ;; exists, and the version retained under soft/ has become current again.
  (let [rows (reduce (fn [rows n]
                       (if (.startsWith n "a")
                         (-> rows
                             (assoc-in [n :ordinary :current "keep/marker"] ["n" "shan"])
                             (assoc-in [n :ordinary :current "mirror/archive"] ["uuid" "shanull"])
                             (assoc-in [n :ordinary :current "soft/archive"] ["s" "shas"])
                             (assoc-in [n :ordinary :soft] ["s" "shas"]))
                         (-> rows
                             (update-in [n :markers] dissoc ["soft/archive" "sm" true])
                             (update-in [n :versions] dissoc ["soft/archive" "s" false])
                             (assoc-in [n :versions ["soft/archive" "s" true]] 1)
                             (assoc-in [n :current "soft/archive"] ["s" "shas"]))))
                     (inventory deletion) nodes)
        h (-> complete (assoc-in [5 :value] rows) (assoc-in [6 :value :rows] rows))
        result (check opts h)]
    (is (false? (:valid? result)))
    (is (= 24 (count (:proxy-readbacks result))))
    (is (= (set (for [n ["b1" "b2" "b3"] phase [:recovered :final]] [phase n :target]))
           (set (map (juxt :phase :node :site) (:errors result)))))
    (is (every? #(= #{:markers :current :versions} (set (keys (:differences %)))) (:errors result)))))
