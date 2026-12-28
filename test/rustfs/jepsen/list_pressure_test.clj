(ns rustfs.jepsen.list-pressure-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.list-pressure :as lp]
            [rustfs.jepsen.s3 :as s3])
  (:import [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- simulate [workers faults defect]
  (let [single? (= 1 workers)
        nodes (if single? ["n1"] ["n1" "n2" "n3" "n4"])
        test (core/rustfs-test {:topology (if single? :1x1 :4x1) :pools 1 :nodes nodes
                                :bucket "b" :s3-port 9100 :workload :list-pressure :list-object-count 12
                                :list-object-bytes (if single? 66657 1)
                                :concurrency workers :rate 4 :time-limit 3 :faults faults :nemesis-interval 1})
        objects (atom (sorted-map))
        short-requests (atom 0)
        healed (atom false)
        list-page (fn [conn _ & {:keys [prefix max-keys continuation-token]}]
                    (let [small? (= 10 max-keys)
                          affected? (and @healed (= "http://n2:9100" conn))
                          offset (if continuation-token (parse-long continuation-token) 0)
                          limit (if small? 10 4)
                          ks (vec (filter #(str/starts-with? % prefix) (keys @objects)))
                          end (min (count ks) (+ offset limit))
                          page (subvec ks offset end)]
                      (when small?
                        (is (str/ends-with? prefix "ebay-37514/"))
                        (swap! short-requests inc))
                      (when (and affected? small? (= defect :503))
                        (throw (-> (S3Exception/builder) (.statusCode 503) (.build))))
                      {:keys (if (and affected? continuation-token (= defect :duplicate))
                               (assoc page 0 (first ks)) page)
                       :truncated? (< end (count ks))
                       :next-continuation-token (when (< end (count ks))
                                                  (if (and affected? (= defect :loop)) "4" (str end)))}))]
    (with-redefs [s3/make-client (fn [opts] (is (>= (:timeout-ms opts) 45000)) (:endpoint opts))
                  s3/ensure-bucket! (constantly nil)
                  s3/put-object! (fn [_ _ k body]
                                   (when (= defect :seed) (throw (ex-info "failed PUT" {})))
                                   (swap! objects assoc k body))
                  s3/list-objects-v2! list-page
                  s3/head-object! (fn [_ _ k] {:content-length (count (@objects k))})
                  s3/get-object! (fn [_ _ k]
                                   {:sha256 (some-> (@objects k) s3/sha256-hex)})]
      (let [clients (mapv #(client/open! (:client test) test %) nodes)
            complete (fn [ctx op]
                       (let [t (gen/process->thread ctx (:process op))]
                         (when (= :wait-cluster-ready (:f op)) (reset! healed true))
                         (update (if (integer? t)
                                   (client/invoke! (clients (mod t (count nodes))) test op)
                                   (assoc op :value (case (:f op)
                                                      :kill {"n4" :killed} :start {"n4" :started}
                                                      :wait-cluster-ready :all-nodes-ready)))
                                 :time + 10000000)))
            ops (gt/simulate test (gen/context test) (:generator test) complete)]
        (when-not (= :seed defect) (is (= 12 (count @objects))))
        (is (pos? @short-requests))
        [test ops]))))

(defn- audit [test ops]
  (checker/check (lp/pressure-checker) test (h/history (map-indexed #(assoc %2 :index %1) ops)) {}))

(deftest one-reader-prefix-and-paginated-list
  (doseq [[workers faults] [[1 #{}] [4 #{}] [2 #{:kill}] [4 #{:kill}] [7 #{:kill}]]]
    (let [[test ops] (simulate workers faults nil)
          result (audit test ops)
          probes (filter #(= :list-pressure (:f %)) ops)]
      (is (= (if (= 2 workers) :unknown true) (:valid? result)) result)
      (is (false? (:issue-object-count? result)))
      (is (= (map :type probes) (take (count probes) (cycle [:invoke :ok]))))
      (doseq [phase [:baseline :final]]
        (is (= (min workers 4) (count (filter #(= phase (:phase %)) (gt/invocations ops)))))))))

(deftest pressure-negative-controls
  (testing "a single recovered node rejecting max-keys=10 or corrupting a later page fails"
    (doseq [defect [:503 :duplicate :loop]]
      (let [result (apply audit (simulate 4 #{:kill} defect))]
        (is (false? (:valid? result)) result)
        (is (= "n2" (-> result :errors first :node)))
        (is (= (if (= :503 defect) :list-objects-503 :list-seeded-keys-mismatch)
               (-> result :errors first :error))))))
  (is (= :unknown (:valid? (apply audit (simulate 4 #{:kill} :seed)))))
  (let [[test ops] (simulate 4 #{:kill} nil)]
    (is (= :unknown (:valid? (audit test (remove #(= :wait-cluster-ready (:f %)) ops)))))
    (is (= :unknown (:valid? (audit (assoc test :list-object-count 622669) ops))))
    (is (= :unknown (:valid? (audit (assoc test :list-object-bytes 66657) ops))))
    (doseq [phase [:baseline :final]]
      (let [mutate (fn [f] (audit test (map #(if (and (= phase (:phase %)) (= "n2" (:node %))
                                                        (= :ok (:type %))) (f %) %) ops)))]
        (is (= :unknown (:valid? (mutate #(assoc % :node "n3")))))
        (is (= :unknown (:valid? (mutate #(update % :value dissoc :full)))))
        (is (false? (:valid? (mutate #(assoc-in % [:value :small :status] 503)))))
        (is (false? (:valid? (mutate #(assoc-in % [:value :controls :get-sha256] "stale")))))))))
