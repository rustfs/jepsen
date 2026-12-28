(ns rustfs.jepsen.suspended-versioning-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.suspended-versioning :as sv])
  (:import [software.amazon.awssdk.services.s3.model NoSuchKeyException]))

(defn- simulate [workers faults]
  (let [nodes ["n1" "n2" "n3" "n4"]
        test (core/rustfs-test {:topology :4x1 :pools 1 :nodes nodes :bucket "b" :s3-port 9100
                                :workload :suspended-versioning :concurrency workers
                                :rate 4 :time-limit 3 :faults faults :nemesis-interval 1})
        calls (atom [])
        deletes (atom 0)
        missing (-> (NoSuchKeyException/builder) (.statusCode 404) (.build))]
    (with-redefs [s3/make-client :endpoint
                  s3/ensure-bucket! (constantly nil)
                  s3/set-bucket-versioning! (fn [_ _ mode] (swap! calls conj mode))
                  s3/put-object! (fn [_ _ _ body] (swap! calls conj body) {:version-id (str "id-" body)})
                  s3/delete-object! (fn [& _] (swap! calls conj :delete) (swap! deletes inc)
                                      {:version-id "null" :delete-marker? true})
                  s3/list-versions! (fn [_ _ & {:keys [prefix]}]
                                      (let [deleted? (= 2 @deletes)]
                                        {:versions [{:key prefix :version-id "id-v2" :latest? (not deleted?)}
                                                    {:key prefix :version-id "id-v1" :latest? false}]
                                         :delete-markers [{:key prefix :version-id "null" :latest? deleted?}]}))
                  s3/get-object! (fn [_ _ _ & {:keys [version-id]}]
                                   (if version-id
                                     {:status 200 :version-id version-id
                                      :sha256 (s3/sha256-hex (.getBytes (subs version-id 3) "UTF-8"))}
                                     (throw missing)))]
      (let [clients (mapv #(client/open! (:client test) test %) nodes)
            complete (fn [ctx op]
                       (let [t (gen/process->thread ctx (:process op))]
                         (update (if (integer? t)
                                   (client/invoke! (clients (mod t 4)) test op)
                                   (assoc op :value (case (:f op)
                                                      :kill {"n4" :killed} :start {"n4" :started}
                                                      :wait-cluster-ready :all-nodes-ready)))
                                 :time + 10000000)))
            ops (gt/simulate test (gen/context test) (:generator test) complete)]
        (is (= [:enabled "v1" :suspended :delete :enabled "v2" :suspended :delete] @calls))
        [test ops]))))

(defn- audit [test ops]
  (checker/check (sv/suspended-checker) test (h/history (map-indexed #(assoc %2 :index %1) ops)) {}))

(deftest suspended-delete-on-every-node
  (doseq [workers [2 4 7] faults [#{} #{:kill}]]
    (let [[test ops] (simulate workers faults)
          result (audit test ops)]
      (is (= (if (< workers 4) :unknown true) (:valid? result)) result)
      (doseq [phase [:baseline :final]]
        (is (= (min workers 4) (count (filter #(= phase (:phase %)) (gt/invocations ops)))))))))

(deftest suspended-delete-negative-controls
  (let [[test ops] (simulate 4 #{:kill})
        mutate (fn [phase f]
                 (audit test (map #(if (and (= phase (:phase %)) (= "n2" (:node %)) (= :ok (:type %)))
                                     (f %) %) ops)))]
    (testing "#9713 returned the newer non-null v2 after DELETE"
      (doseq [phase [:baseline :final]]
        (is (false? (:valid? (mutate phase #(assoc-in % [:value :current] {:status 200 :version-id "id-v2"})))))
        (is (false? (:valid? (mutate phase #(assoc-in % [:value :markers 0 :latest?] false)))))
        (is (false? (:valid? (mutate phase #(assoc-in % [:value :markers 0 :version-id] "other")))))
        (is (false? (:valid? (mutate phase #(assoc-in % [:value :historical "id-v2" :sha256] "changed")))))
        (is (= :unknown (:valid? (mutate phase #(assoc % :type :fail)))))
        (is (= :unknown (:valid? (mutate phase #(assoc % :node "n1")))))
        (is (= :unknown (:valid? (mutate phase #(assoc-in % [:value :current] {:status 404 :code "NoSuchBucket"})))))))
    (is (= :unknown (:valid? (audit test (remove #(= :wait-cluster-ready (:f %)) ops)))))
    (is (= :unknown (:valid? (audit test (remove #(= :suspended-versioning (:f %)) ops)))))
    (is (= :unknown (:valid? (audit test (map #(if (= :suspended-versioning (:f %))
                                                (assoc-in % [:value :v2] "null") %) ops)))))))
