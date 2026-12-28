(ns rustfs.jepsen.checkpoint-retry
  "Evidence for the local scanner's RetryBucket disposition (RustFS #9934)."
  (:require [clojure.string :as str]
            [jepsen.control :as c]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]))

;; A normal walk admits a checkpoint after 1024 objects AND at least 5s,
;; or after 60s. Leave room for a further child boundary after that threshold.
(def minimum-seed 1536)

(defn- cause [error]
  (let [error (str/lower-case (str error))]
    (cond
      (str/includes? error "precondition failed") :cas-conflict
      (str/includes? error "scanner checkpoint commit did not confirm a primary revision") :unconfirmed-revision)))

(defn events [bucket lines]
  (into []
        (keep (fn [line]
                (let [doc (admin/parse-json-body line)
                      event (merge doc (get doc "fields"))
                      state (get event "state")
                      kind (case [(get event "event") state]
                             ["scanner_cache_persist_state" "periodic_checkpoint_save_failed"] :checkpoint-failed
                             ["scanner_disk_bucket_state" "checkpoint_retry_requeued"] :requeued
                             ["scanner_disk_bucket_state" "checkpoint_retry_exhausted"] :exhausted
                             ["scanner_disk_bucket_state" "scan_failed"] :hard-failure
                             ["scanner_disk_bucket_state" "scan_completed"] :completed
                             nil)]
                  (when (and kind (= bucket (get event "bucket")))
                    (cond-> {:kind kind :time (get event "timestamp")}
                      (get event "error") (assoc :cause (cause (get event "error")))
                      (= :requeued kind)
                      (assoc :position (mapv #(some-> (get event %) long) ["pool" "set" "cycle"])
                             :attempt (some-> (get event "attempt") long)
                             :limit (some-> (get event "max_attempts") long)))))))
        (str/split-lines lines)))

;; Include an explicit AWK action. Jepsen 0.3.16 leaves a bare pipe
;; unquoted when the argument contains neither spaces nor braces.
(def ^:private log-filter
  "/periodic_checkpoint_save_failed|checkpoint_retry_requeued|checkpoint_retry_exhausted|scan_failed|scan_completed/ {print}")

(defn read-events! [test nodes bucket]
  (c/on-nodes test nodes
    (fn [_ _]
      (c/su
        (c/exec :test :-s db/log-file)
        (events bucket
                (c/exec :awk log-filter db/log-file))))))

(defn- delta [before after]
  ;; A rotated, missing or truncated log cannot bracket the fault.
  (when (and (vector? before) (vector? after)
             (<= (count before) (count after))
             (= before (subvec after 0 (count before))))
    (subvec after (count before))))

(defn analyze [before during final]
  (let [inside (delta before during)
        all (delta before final)
        continuous? (and inside all (some? (delta during final)))
        queue (filter #(= :requeued (:kind %)) inside)
        hard (filter #(#{:hard-failure :exhausted} (:kind %)) all)
        completed? (fn [i] (some #(= :completed (:kind %)) (drop (inc i) all)))
        paired? (fn [i e]
                  ;; Only the local worker emits checkpoint_retry_requeued.
                  ;; Remote retries and ordinary save errors have different dispositions.
                  (let [prior (get inside (dec i))]
                    (and (= :requeued (:kind e))
                         (= :checkpoint-failed (:kind prior))
                         (some? (:cause e)) (= (:cause e) (:cause prior))
                         (= 3 (count (:position e))) (every? nat-int? (:position e))
                         (pos-int? (:attempt e)) (= 3 (:limit e))
                         (<= (:attempt e) (:limit e)) (completed? i))))
        exercised? (and continuous? (seq queue)
                        (= (count queue) (count (filter true? (map-indexed paired? inside)))))
        failed? (some (fn [[a b]] (and (= :checkpoint-failed (:kind a)) (:cause a)
                                      (#{:hard-failure :exhausted} (:kind b))
                                      (= (:cause a) (:cause b))))
                      (partition 2 1 all))]
    {:continuous? (boolean continuous?) :requeued (count queue) :completed-retry? (boolean exercised?)
     :failed-retry? (boolean (and continuous? failed?)) :hard-failures (count hard)}))
