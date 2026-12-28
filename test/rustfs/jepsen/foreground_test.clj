(ns rustfs.jepsen.foreground-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.foreground :as fg]
            [rustfs.jepsen.s3 :as s3]))

(defn- simulate [put?]
  (let [nodes (if put? ["n1" "n2" "n3"] ["n1" "n2" "n3" "n4"])
        test (core/rustfs-test {:topology (if put? :3x1 :4x1) :nodes nodes
                                :workload (if put? :ec1-small-put :concurrent-list-ready)
                                :pools 1 :bucket "b" :s3-port 9100 :time-limit 30 :rate 1 :faults #{}
                                :key-count 13 :concurrency (if put? 6 12)})
        prefix (get-in test [:client :prefix])
        data (atom (sorted-map))
        now (atom 0)]
    (with-redefs [s3/make-client :endpoint admin/make-http-client identity
                  fg/now #(swap! now + 1000000)
                  s3/ensure-bucket! (constantly nil)
                  admin/get-storage-info!
                  (constantly {:status 200
                               :body "{\"backend\":{\"standardSCParity\":1,\"onlineDisks\":3,\"offlineDisks\":0,\"unknownDisks\":0}}"})
                  admin/admin-request! (fn [opts] (is (= "/health/ready" (:path opts))) {:status 200})
                  s3/put-object! (fn [_ _ key body]
                                   (is (= 4096 (alength ^bytes body)))
                                   (let [sha (s3/sha256-hex body)]
                                     (swap! data assoc key sha) {:sha256 sha :etag "tag"}))
                  s3/get-object! (fn [_ _ key] {:sha256 (@data key)})
                  s3/list-objects-v1! (fn [_ _ & opts]
                                        (is (= {:prefix prefix :delimiter "/" :max-keys 1000} (apply hash-map opts)))
                                        {:keys (vec (keys @data)) :truncated? false :common-prefixes []})]
      (let [clients (mapv #(client/open! (:client test) test %) nodes)
            complete (fn [ctx op]
                       (let [thread (gen/process->thread ctx (:process op))]
                         (reset! now (:time op))
                         (update (client/invoke! (clients (mod thread (count nodes))) test op)
                                 :time + 5000000)))
            ops (gt/simulate test (gen/context test) (:generator test) complete)
            audit (fn [xs] (checker/check (fg/foreground-checker put? prefix) test
                                          (h/history (map-indexed #(assoc %2 :index %1) xs)) {}))]
        (is (= 13 (count @data)))
        [ops audit]))))

(defn- mutate [ops audit f change]
  (:valid? (audit (map #(if (and (= f (:f %)) (= :ok (:type %)) (= "n2" (:node %)))
                           (change %) %) ops))))

(deftest healthy-foreground-controls
  (doseq [put? [true false]]
    (let [[ops audit] (simulate put?)
          result (audit ops)
          target (if put? :small-put :prefix-list)
          failed #(assoc % :type :fail :error {:status 503 :code (if put? "ServiceUnavailable" "SlowDownRead")})]
      (is (true? (:valid? result)) result)
      (is (= (if put? 13 32) (:requests result)))
      (is (false? (mutate ops audit target failed)))
      (is (= :unknown (mutate ops audit target #(assoc % :node "n1"))))
      (is (= :unknown (mutate ops audit target #(dissoc % :end))))
      (is (= :unknown (:valid? (audit (remove #(and (= target (:f %))
                                                     (= 0 (:round %)) (= 0 (mod (:slot %) 3))) ops)))))
      (is (= :unknown (:valid? (audit (butlast ops)))))
      (is (= :unknown (:valid? (audit (map-indexed #(assoc %2 :begin (* 10 %1) :end (inc (* 10 %1))) ops)))))
      (is (false? (mutate ops audit :foreground-final #(assoc-in % [:value :page :keys] []))))
      (if put?
        (do
          (is (false? (mutate ops audit target #(assoc-in % [:value :size] 8))))
          (is (false? (mutate ops audit :foreground-final #(assoc-in % [:value :reads "alien"] "x"))))
          (is (= :unknown (mutate ops audit :baseline #(assoc-in % [:value :geometry "standardSCParity"] 2)))))
        (do
          (is (= #{"n1" "n2" "n3" "n4"} (:ready-during-list result)))
          (is (false? (mutate ops audit target #(assoc-in % [:value :truncated?] true))))
          (is (false? (mutate ops audit :ready #(assoc-in % [:value :ready] 503))))
          (is (false? (mutate ops audit :ready #(assoc % :type :fail :error {:code "HttpTimeoutException"}))))
          (is (= :unknown (mutate ops audit :ready #(assoc % :begin 1 :end 2)))))))))

(deftest bounded-no-fault-fixture
  (let [opts {:topology :3x1 :pools 1 :nodes ["n1" "n2" "n3"] :concurrency 3 :key-count 12}]
    (doseq [bad [{:key-count 0} {:key-count 129} {:concurrency 17} {:faults #{:kill}}
                 {:pools 2} {:rustfs-env {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}}]]
      (is (thrown? IllegalArgumentException (fg/workload true (merge opts bad)))))
    (is (thrown? IllegalArgumentException
                 (fg/workload false (assoc opts :topology :4x1 :nodes ["a" "b" "c" "d"] :concurrency 4))))))
