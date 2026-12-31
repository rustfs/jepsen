(ns rustfs.jepsen.scanner-prefix-usage-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-prefix-usage :as usage]))

(def opts {:workload :scanner-prefix-usage :topology :4x4 :pools 1
           :nodes ["n1" "n2" "n3" "n4"] :faults #{} :s3-port 9000
           :concurrency 4 :rate 8 :time-limit 1 :scanner-usage-wait-sec 0})

(defn- simulate [defect]
  (let [test (core/rustfs-test opts)
        objects (atom {})
        respond (fn [{:keys [endpoint path]}]
                  (is (= "http://n1:9000" endpoint))
                  (let [[_ bucket limit prefix] (re-matches #"/rustfs/admin/v5/buckets/([^/]+)/usage\?maxEntries=([12])&prefix=(hot|cold)&view=DETAIL" path)
                        sizes (for [[k n] @objects :when (.startsWith k prefix)] n)
                        changed? (contains? @objects "hot/b")
                        row {:prefix prefix :objects (str (count sizes))
                             :sizeBytes (str (reduce + sizes))}]
                    {:status (if (and changed? (= defect :timeout)) 503 200)
                     :body (json/write-str
                            {:detail {:bucket bucket :setsReporting 1
                                      :prefix (if (= defect :scope) "other" prefix)}
                             :entries (cond
                                        (and (= defect :limit) (= limit "1")) [row row]
                                        (and changed? (= defect :stale) (= prefix "hot"))
                                        [(assoc row :objects "1" :sizeBytes "7")]
                                        :else [row])})}))]
    (with-redefs [s3/make-client :endpoint
                  s3/put-object! (fn [conn _ key body]
                                   (is (= "http://n1:9000" conn))
                                   (swap! objects assoc key (alength body))
                                   {})
                  admin/make-http-client identity
                  admin/admin-request! respond]
      (let [c (client/open! (:client test) test "n4")]
        (gt/simulate test (gen/context test) (:generator test)
                     (fn [_ op] (update (client/invoke! c test op) :time + 1000000)))))))

(defn- audit [ops]
  (:valid? (checker/check (usage/usage-checker) opts
                          (h/history (map-indexed #(assoc %2 :index %1) ops)) {})))

(deftest prefix-bursts-and-checkpoints
  (let [ops (simulate nil)]
    (is (true? (audit ops)))
    (let [during (fn [totals]
                   (map #(if (and (= :ok (:type %)) (= :after (:phase %)) (= "hot" (:prefix %)))
                           (assoc-in % [:value :totals] totals) %) ops))]
      (is (true? (audit (during nil))))
      (is (true? (audit (during ["1" "7"]))))
      (is (false? (audit (during ["1" "31"])))))
    (let [serialized (mapcat (fn [batch]
                               (if (= :after (:phase (first batch)))
                                 (mapcat second (group-by :process batch))
                                 batch))
                             (partition-by :phase ops))]
      (is (= :unknown (audit serialized))))
    (is (= :unknown (audit (remove #(= :after (:phase %)) ops))))
    (is (= :unknown (audit (remove #(= :verify (:phase %)) ops)))))
  (doseq [defect [:scope :limit :stale]]
    (is (false? (audit (simulate defect))) defect))
  (is (= :unknown (audit (simulate :timeout)))))

(deftest require-meaningful-overlap
  (is (thrown? clojure.lang.ExceptionInfo (usage/generators (assoc opts :concurrency 1))))
  (is (thrown? clojure.lang.ExceptionInfo (usage/generators (assoc opts :pools 2)))))

(deftest quiet-retry-stops-on-cross-prefix-results
  (let [op {:phase :verify :prefix "hot" :limit 1}
        rows (atom [nil ["1" "7"] ["2" "18"]])
        request (fn [_]
                  (let [[n size] (first @rows)]
                    (swap! rows next)
                    {:status 200
                     :body (json/write-str
                            {:detail {:bucket "bucket" :setsReporting (if n 1 0) :prefix "hot"}
                             :entries (if n [{:prefix "hot" :objects n :sizeBytes size}] [])})}))
        observe #(get-in (usage/observe! request "bucket" {:scanner-usage-wait-sec 5} op) [:value :totals])]
    (is (= ["2" "18"] (observe)))
    (reset! rows [["1" "31"] ["2" "18"]])
    (is (= ["1" "31"] (observe)))))
