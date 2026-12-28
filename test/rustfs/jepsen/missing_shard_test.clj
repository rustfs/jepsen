(ns rustfs.jepsen.missing-shard-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.missing-shard :as shard]
            [rustfs.jepsen.s3 :as s3])
  (:import [software.amazon.awssdk.services.s3.model NoSuchKeyException]))

(defn- simulate [topology workers defect]
  (let [ec0? (= :1x1 topology)
        nodes (if ec0? ["n1"] ["n1" "n2" "n3"])
        test (core/rustfs-test {:topology topology :pools 1 :nodes nodes :bucket "not-this-bucket"
                                :workload (if ec0? :ec0-fail-closed :ec1-heal)
                                :rate 1 :time-limit 2 :faults #{} :concurrency workers})
        {:keys [plan data]} (:client test)
        wanted (#'shard/expected data)
        displaced (atom false)
        actions (atom [])
        file-sha (apply str (repeat 64 "a"))
        shard-path (str (:dir plan) "/" (random-uuid) "/part.1")
        missing (-> (NoSuchKeyException/builder) (.statusCode 404) (.build))
        remote (fn [_ fixture action _]
                 (is (= plan fixture))
                 (swap! actions conj action)
                 (case action
                   :identify {:path shard-path :sha file-sha}
                   :displace (do (reset! displaced true) {:absent? true :backup-sha file-sha})
                   :inspect (if @displaced {:present? false} {:present? true :sha file-sha})
                   :restore (do (reset! displaced false) {:restored-sha file-sha})))
        status (str "{\"backend\":{\"onlineDisks\":" (case topology :1x1 1 :3x1 3 :3x2 6)
                    ",\"offlineDisks\":0,\"unknownDisks\":0,\"standardSCParity\":"
                    (cond (= defect :wrong-parity) 2 ec0? 0 :else 1) "}}")]
    (with-redefs [s3/make-client :endpoint admin/make-http-client identity
                  s3/head-bucket! (fn [_ bucket] (is (not= "not-this-bucket" bucket)) (= defect :existing))
                  s3/ensure-bucket! (constantly nil)
                  admin/get-storage-info! (constantly {:status 200 :body status})
                  s3/put-object! (fn [_ bucket key _]
                                   (is (= bucket (:bucket plan)))
                                   (if (= key "control") (:control wanted) (:full wanted)))
                  s3/get-object! (fn [_ bucket key & {:keys [range]}]
                                   (is (= bucket (:bucket plan)))
                                   (cond (= key "control") (assoc (:control wanted) :content-range nil)
                                         (and @displaced ec0?) (throw missing)
                                         range (:range wanted)
                                         :else (assoc (:full wanted) :content-range nil)))
                  shard/remote-shard! remote
                  admin/wait-bucket-heal! (fn [opts]
                                            (is (= (:bucket plan) (:bucket opts)))
                                            (is (= 2 (:scan-mode opts)))
                                            (when (= defect :heal-threw) (throw (ex-info "failure" {})))
                                            (reset! displaced false)
                                            {:status 200})]
      (let [clients (mapv #(client/open! (:client test) test %) nodes)
            complete (fn [ctx op]
                       (let [t (gen/process->thread ctx (:process op))]
                         (update (client/invoke! (clients (mod t (count nodes))) test op) :time + 1000)))
            ops (gt/simulate test (gen/context test) (:generator test) complete)]
        (is (false? @displaced))
        [ops (fn [history]
               (checker/check (shard/shard-checker plan wanted) test
                              (h/history (map-indexed #(assoc %2 :index %1) history)) {}))
         @actions]))))

(deftest safe-target-selection
  (let [root "/fixture/bucket/object"
        path (str root "/" (random-uuid) "/part.1")]
    (is (= path (#'shard/unique-part root path)))
    (doseq [target ["" "/different/part.1" (str root "/../part.1") (str root "/xl.meta")
                    (str root "/part.2") (str path "\n" path)]]
      (is (thrown? Exception (#'shard/unique-part root target)))))
  (doseq [test [{:faults #{:kill}} {:topology :4x1} {:pools 2}
                {:rustfs-env {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}}]]
    (is (thrown? IllegalArgumentException
                 (shard/workload 1 (merge {:nodes ["n1" "n2" "n3"] :pools 1 :topology :3x1} test)))))
  (doseq [[workers defect] [[2 nil] [3 :wrong-parity] [3 :existing]]]
    (let [[ops audit actions] (simulate :3x1 workers defect)]
      (is (empty? actions))
      (is (not (true? (:valid? (audit ops))))))))

(deftest missing-shard-lifecycle
  (doseq [[topology workers] [[:1x1 1] [:3x1 3] [:3x2 5]]]
    (let [[ops audit actions] (simulate topology workers nil)
          result (audit ops)
          trial (fn [change]
                  (:valid? (audit (map #(if (and (= :ok (:type %)) (= :shard-trial (:f %)))
                                          (update % :value change) %) ops))))]
      (is (true? (:valid? result)) result)
      (is (= :restore (last actions)))
      (is (= :unknown (trial #(dissoc % :backup-sha))))
      (is (= :unknown (trial #(assoc % :path "/elsewhere/part.1"))))
      (is (= :unknown (trial #(dissoc % :restored-sha))))
      (is (= :unknown (:valid? (audit (remove #(and (= :shard-final (:f %)) (= "n1" (:node %))) ops)))))
      (is (false? (trial #(assoc-in % [:reads :control :status] 503))))
      (if (= :1x1 topology)
        (do (is (false? (trial #(assoc-in % [:reads :full :status] 200))))
            (is (false? (trial #(assoc-in % [:reads :range :status] 206))))
            (is (= :unknown (trial #(assoc-in % [:reads :range] {:status nil :code "SdkClientException"})))))
        (do (is (false? (trial #(assoc-in % [:reads :full :sha256] "corrupt"))))
            (is (false? (trial #(assoc-in % [:reads :range :sha256] "corrupt"))))
            (is (false? (trial #(assoc % :heal-status 503))))
            (is (false? (trial #(assoc % :after-heal {:present? false}))))
            (is (false? (trial #(assoc-in % [:after-heal :sha] "wrong"))))
            (is (= :unknown (trial #(dissoc % :after-heal))))))))
  (testing "even a failed admin call runs rollback"
    (let [[ops audit actions] (simulate :3x2 3 :heal-threw)]
      (is (= :restore (last actions)))
      (is (false? (:valid? (audit ops)))))))
