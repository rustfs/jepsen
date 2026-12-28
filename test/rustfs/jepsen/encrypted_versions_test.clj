(ns rustfs.jepsen.encrypted-versions-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.encrypted-versions :as enc]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.util Arrays]))

(def opts {:nodes ["n1" "n2"] :kms-key-id "test-key" :transition-storage-class "COLD"})
(defn put-pair [slot]
  (let [v {:key "k" :slot slot} response (assoc v :node "n1" :encryption "aws:kms" :kms-key-id "test-key"
                                                 :version-id (name slot))]
    [{:type :invoke :f :kms-put :value v} {:type :ok :f :kms-put :value response}]))
(defn transition-pair [attempt]
  (let [v {:key "k" :attempt attempt}]
    [{:type :invoke :f :kms-transition :value v}
     {:type :ok :f :kms-transition :value (assoc v :node "n2" :status 200 :tier "COLD")}]))
(defn read-pair [f node slot part]
  (let [v {:key "k" :slot slot :part part}
        old? (= slot :old)
        size (if old? 131073 131097)
        body (s3/deterministic-payload-bytes (if old? 71 82) size)
        range? (= part :range)
        slice (if range? (Arrays/copyOfRange ^bytes body (int 65529) (int 65550)) body)
        obs (merge v {:node node :version-id (if old? "old" "new")
                      :requested-version (when-not (= :current slot) (name slot))
                      :status (if range? 206 200) :length (alength ^bytes slice)
                      :sha256 (s3/sha256-hex slice) :encryption "aws:kms" :kms-key-id "test-key"
                      :storage-class (if old? "COLD" "STANDARD")}
                   (when range? {:content-range (str "bytes 65529-65549/" size)}))]
    [{:type :invoke :f f :value v} {:type :ok :f f :value obs}]))
(def prefix (concat (put-pair :old) (transition-pair :initial)
                    (read-pair :kms-cold-observation "n1" :old :full)
                    (put-pair :new) (transition-pair :retry)
                    (read-pair :kms-load-get "n2" :old :full)))
(def finals (mapcat identity
                    (for [n ["n1" "n2"] [slot part] [[:old :full] [:old :range] [:new :full] [:new :range] [:current :full]]]
                      (read-pair :kms-final-get n slot part))))
(defn verdict
  ([cold? ops] (verdict cold? ops opts))
  ([cold? ops test]
   (:valid? (checker/check (enc/version-checker cold?) test
                           (h/history (map-indexed (fn [i o] (merge {:process 0} o {:index i :time i})) ops)) {}))))
(defn change-first-final [g]
  (let [[call result & more] finals] (concat prefix [call (g result)] more)))
(deftest confirmed-encrypted-versions-require-their-own-bytes-and-key
  (is (true? (verdict false (concat prefix finals))))
  (is (true? (verdict true (concat prefix finals))))
  (is (= :unknown (verdict true [])))
  (is (= :unknown (verdict false (concat prefix (drop 2 finals)))))
  (is (= :unknown (verdict false (remove #(= :kms-load-get (:f %)) (concat prefix finals)))))
  (doseq [[field value] [[:version-id "new"] [:requested-version "new"] [:sha256 "corrupted"]
                         [:kms-key-id "another-key"] [:encryption nil] [:length 1]]]
    (is (false? (verdict false (change-first-final #(assoc-in % [:value field] value)))) field))
  (is (false? (verdict false (map #(if (and (= :kms-final-get (:f %)) (= :ok (:type %)) (= :range (get-in % [:value :part])))
                                     (assoc-in % [:value :content-range] "bytes 0-20/131073") %) (concat prefix finals)))))
  (testing "a successful retry cannot replace the failed final attempt"
    (let [[call result] (read-pair :kms-final-get "n1" :old :full)
          err (-> result (assoc :type :fail :error [:indeterminate 503 "SlowDown"]) (assoc-in [:value :status] 503))]
      (is (false? (verdict false (concat prefix [call err] finals))))))
  (testing "an old version acknowledged before the read cannot become 404 during load"
    (let [[call result] (read-pair :kms-load-get "n1" :old :range)]
      (is (false? (verdict true (concat prefix [call (-> result (assoc :type :fail) (assoc-in [:value :status] 404))] finals))))))
  (testing "indeterminate writes supply no acknowledged version evidence"
    (let [history (map #(if (and (= :kms-put (:f %)) (= :new (get-in % [:value :slot])) (= :ok (:type %)))
                          (assoc % :type :info) %) (concat prefix finals))]
      (is (= :unknown (verdict false history))))))
(deftest tier-requires-observed-movement-and-an-ordered-retry
  (doseq [without [#(= :kms-cold-observation (:f %))
                   #(and (= :kms-transition (:f %)) (= :retry (get-in % [:value :attempt])))]]
    (is (= :unknown (verdict true (remove without (concat prefix finals))))))
  (is (= :unknown (verdict true (concat (put-pair :old) (transition-pair :initial) (transition-pair :retry)
                                        (read-pair :kms-cold-observation "n1" :old :full) (put-pair :new)
                                        (read-pair :kms-load-get "n2" :old :full) finals))))
  (is (= :unknown (verdict true (map #(if (= :kms-cold-observation (:f %))
                                       (assoc-in % [:value :storage-class] "STANDARD") %) (concat prefix finals))))))

(deftest fault-campaign-requires-a-successful-barrier-after-load-before-final-reads
  (let [fault-test (assoc opts :faults #{:kill})
        barrier {:f :wait-cluster-ready :type :info :process :nemesis :value :all-nodes-ready}]
    (is (true? (verdict true (concat prefix [barrier] finals) fault-test)))
    (is (= :unknown (verdict true (concat prefix finals) fault-test)))
    (is (= :unknown (verdict true (concat [barrier] prefix finals) fault-test)))
    (is (= :unknown (verdict true (concat prefix finals [barrier]) fault-test)))
    (is (= :unknown (verdict true (concat prefix [(assoc barrier :exception {:cause "timed out"})] finals) fault-test)))))

(deftest sse-s3-versions-require-confirmed-missing-default-and-never-name-a-kms-key
  (let [test (assoc opts :workload :sse-s3-without-kms-default :kms-key-id nil)
        probe (fn [node] [{:type :invoke :f :kms-default-probe :value {:key "k"}}
                          {:type :ok :f :kms-default-probe :value {:key "k" :node node}}])
        probes (mapcat probe (:nodes test))
        versions (map (fn [op]
                        (if (and (= :ok (:type op)) (get-in op [:value :encryption]))
                          (update op :value assoc :kms-key-id nil :encryption "AES256")
                          op))
                      (concat (put-pair :old) (put-pair :new) (read-pair :kms-load-get "n2" :old :full) finals))
        history (concat probes versions)]
    (is (true? (verdict false history test)))
    (is (= :unknown (verdict false (concat (probe "n1") versions) test)))
    (is (false? (verdict false (map #(if (and (= :kms-default-probe (:f %)) (= :ok (:type %)))
                                       (assoc % :type :fail :error :unexpected-kms-write) %) history) test)))
    (is (false? (verdict false (map #(if (and (= :kms-put (:f %)) (= :ok (:type %)))
                                       (assoc % :type :fail :error [:not-found 404 "KMS.NotFoundException"]) %) history) test)))
    (is (false? (verdict false (map #(if (and (= :kms-final-get (:f %)) (= :ok (:type %)))
                                       (assoc-in % [:value :kms-key-id] "unexpected") %) history) test)))))
