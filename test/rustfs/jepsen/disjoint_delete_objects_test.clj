(ns rustfs.jepsen.disjoint-delete-objects-test
  "rustfs/rustfs#10775: concurrent retention cleanup on one logical drive.
  Set JEPSEN_DISJOINT_DELETE_ENDPOINT to a single-drive test deployment and
  supply AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY for the live scenario."
  (:require [clojure.test :refer [deftest is]]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.util UUID]
           [java.util.concurrent CyclicBarrier TimeUnit]))

;; Match the S3C-1307 budget for batches of 32 and 128 keys.
(def ^:private deadline-ms 10000)

(defn- complete-batch? [targets {:keys [deleted errors]} elapsed-ms]
  (and (< elapsed-ms deadline-ms)
       (empty? errors)
       (= (frequencies (map :key targets)) (frequencies (map :key deleted)))))

(deftest disjoint-delete-response-test
  (let [rows [{:key "a"} {:key "b"}]
        ok {:deleted (reverse rows) :errors []}]
    (is (complete-batch? rows ok 10))
    (is (not (complete-batch? rows ok deadline-ms)))
    (is (not (complete-batch? rows (assoc ok :errors [{:key "a" :code "OperationTimedOut"}]) 10)))
    (is (not (complete-batch? rows (assoc ok :deleted (repeat 2 {:key "a"})) 10)))))

(defn- delete-rounds! [client bucket batches ^CyclicBarrier gate]
  (doseq [targets batches]
    (.await gate 15 TimeUnit/SECONDS)
    (let [start (System/nanoTime)
          result (s3/delete-objects! client bucket targets :timeout-ms deadline-ms)
          elapsed-ms (/ (- (System/nanoTime) start) 1e6)]
      (is (complete-batch? targets result elapsed-ms)
          (pr-str {:bucket bucket :elapsed-ms elapsed-ms :errors (:errors result)})))))

(defn- batches [size]
  (mapv (fn [round]
          (mapv #(hash-map :key (str round "/" %)) (range size)))
        (range 3)))

(defn- run-cleanup! [left right]
  (let [gate (CyclicBarrier. 2)
        workers (mapv (fn [[client bucket groups]]
                        (future (delete-rounds! client bucket groups gate)))
                      [left right])]
    ;; Join both workers before checking listings or removing either bucket.
    (doseq [worker workers]
      (is (nil? @worker)))))

(deftest synchronized-delete-rounds-test
  (let [seen (atom {})
        overlap (CyclicBarrier. 2)]
    (with-redefs [s3/delete-objects!
                  (fn [client bucket rows & {:keys [timeout-ms]}]
                    (.await overlap 5 TimeUnit/SECONDS)
                    (swap! seen update [client bucket timeout-ms] (fnil conj []) (count rows))
                    {:deleted rows :errors []})]
      (run-cleanup! [:a "a" (batches 128)] [:b "b" (batches 32)])
      (is (= {[:a "a" deadline-ms] [128 128 128]
              [:b "b" deadline-ms] [32 32 32]} @seen)))))

(deftest disjoint-delete-objects-live-test
  (when-let [endpoint (not-empty (System/getenv "JEPSEN_DISJOINT_DELETE_ENDPOINT"))]
    (let [opts {:endpoint endpoint
                :access-key (System/getenv "AWS_ACCESS_KEY_ID")
                :secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")
                :timeout-ms deadline-ms}
          prefix (str "jepsen-10775-" (UUID/randomUUID))]
      (with-open [a (s3/make-client opts)
                  b (s3/make-client opts)]
        (let [left [a (str prefix "-a") (batches 128)]
              right [b (str prefix "-b") (batches 32)]
              created (atom [])]
          (try
            (doseq [[client bucket groups] [left right]]
              (s3/ensure-bucket! client bucket)
              (swap! created conj [client bucket])
              (doseq [group groups {:keys [key]} group]
                (s3/put-object! client bucket key "seed")))
            (run-cleanup! left right)
            (doseq [[client bucket] @created]
              (is (empty? (s3/list-objects! client bucket)) bucket))
            (finally
              (doseq [[client bucket] @created]
                (is (:delete-bucket-ok? (s3/purge-and-delete-bucket! client bucket)) bucket)))))))))
