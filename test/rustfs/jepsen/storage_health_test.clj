(ns rustfs.jepsen.storage-health-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.storage-health :as health])
  (:import [software.amazon.awssdk.services.s3.model NoSuchKeyException]))

(defn- simulate [memory? workers]
  (let [test (core/rustfs-test {:topology :4x1 :pools 1 :nodes ["n1" "n2" "n3" "n4"] :bucket "b"
                                :workload (if memory? :multipart-memory-bound :idle-drive-health)
                                :rate 20 :time-limit 2 :faults #{} :concurrency workers
                                :multipart-part-bytes 1024})
        data (atom {})
        put! (fn [key body]
               (let [sha (s3/sha256-hex (if (bytes? body) body (.getBytes ^String body "UTF-8")))]
                 (swap! data assoc key {:sha256 sha})
                 (@data key)))
        missing (-> (NoSuchKeyException/builder) (.statusCode 404) (.build))
        digest (some-> test :client :body s3/sha256-hex)]
    (with-redefs [s3/make-client :endpoint admin/make-http-client identity
                  s3/ensure-bucket! (constantly nil)
                  s3/put-object! (fn [_ _ key body] (put! key body))
                  s3/get-object! (fn [_ _ key] (or (@data key) (throw missing)))
                  s3/create-multipart! (constantly "id")
                  s3/upload-part! (fn [_ _ key _ _ body] (put! key body) {:etag "etag" :part-number 1})
                  s3/complete-multipart! (constantly {:etag "done"})
                  s3/delete-object! (fn [_ _ key] (swap! data dissoc key))
                  s3/abort-multipart! (constantly :aborted)
                  s3/list-multipart-uploads! (constantly [])
                  admin/get-storage-info!
                  (constantly {:status 200
                               :body "{\"backend\":{\"onlineDisks\":4,\"offlineDisks\":0,\"unknownDisks\":0}}"})
                  health/node-rss! (fn [_ _] {:pid 123 :start 987 :rss-kib 200000})
                  health/quiet! (fn [seconds] {:elapsed-ms (* 1000 seconds)})]
      (let [clients (mapv #(client/open! (:client test) test %) (:nodes test))
            complete (fn [ctx op]
                       (let [t (gen/process->thread ctx (:process op))]
                         (update (client/invoke! (clients (mod t 4)) test op)
                                 :time + (if (= :quiet-window (:f op)) 20000000000 500000000))))
            ops (gt/simulate test (gen/context test) (:generator test) complete)]
        [ops (fn [history]
               (checker/check (health/health-checker memory? 1024 digest 20) test
                              (h/history (map-indexed #(assoc %2 :index %1) history)) {}))]))))

(defn- mutate [ops audit f transform]
  (:valid? (audit (map #(if (and (= :ok (:type %)) (= f (:f %))
                                  (or (= :quiet-window f) (= "n2" (:node %))))
                           (transform %) %) ops))))

(deftest phased-storage-health
  (doseq [memory? [true false]]
    (is (thrown? IllegalArgumentException (health/workload memory? {:faults #{:kill}})))
    (doseq [workers [2 4 5]]
      (let [[ops audit] (simulate memory? workers)
            result (audit ops)]
        (is (= (if (= workers 2) :unknown true) (:valid? result)) result)
        (is (= :unknown (mutate ops audit :quiet-window #(assoc-in % [:value :elapsed-ms] 5000))))
        (is (= :unknown (mutate ops audit :quiet-window #(update % :time - 1))))
        (is (= :unknown (:valid? (audit (remove #(= :quiet-window (:f %)) ops)))))))))

(deftest idle-health-controls
  (let [[ops audit] (simulate false 4)
        change #(mutate ops audit :idle-after %)]
    (is (false? (change #(assoc-in % [:value :disk :offline] 1))))
    (is (false? (change #(assoc-in % [:value :disk :online] 0))))
    (is (false? (change #(assoc-in % [:value :disk :status] 500))))
    (is (false? (change #(assoc-in % [:value :sha256] "stale"))))
    (is (false? (mutate ops audit :idle-verify #(assoc-in % [:value :sha256] "stale"))))
    (is (= :unknown (change #(assoc-in % [:value :disk :unknown] 1))))
    (is (= :unknown (change #(assoc-in % [:value :disk :unconfirmed] 1))))
    (is (= :unknown (change #(update-in % [:value :disk] dissoc :offline))))
    (is (= :unknown (change #(assoc % :node "n1"))))))

(deftest memory-reclamation-controls
  (let [[ops audit] (simulate true 5)
        change #(mutate ops audit :rss-reclaim %)]
    (is (= 5 (count (set (map :process (filter #(= :multipart-cycle (:f %)) ops))))))
    (is (true? (change #(assoc-in % [:value :sample :rss-kib] 331072))))
    (is (false? (change #(assoc-in % [:value :sample :rss-kib] 331073))))
    (is (false? (change #(assoc-in % [:value :sample :start] 999))))
    (is (= :unknown (change #(assoc-in % [:value :sample :rss-kib] nil))))
    (is (= :unknown (change #(assoc % :node "n1"))))
    (is (= :unknown (:valid? (audit (remove #(= :multipart-cycle (:f %)) ops)))))
    (doseq [bad [#(assoc % :type :fail) #(assoc-in % [:value :sha256] "bad")
                 #(assoc-in % [:value :deleted?] false) #(assoc-in % [:value :uploads] 1)]]
      (is (false? (mutate ops audit :rss-during bad))))))
