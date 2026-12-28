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

(defn- parse-event [bucket line]
  (let [doc (admin/parse-json-body line)
        event (merge doc (get doc "fields"))
        number (fn [k] (some-> (get event k) long))
        kind (case [(get event "event") (get event "state")]
               ["scanner_cache_persist_state" "periodic_checkpoint_save_failed"] :checkpoint-failed
               ["scanner_disk_bucket_state" "checkpoint_retry_requeued"] :requeued
               ["scanner_disk_bucket_state" "checkpoint_retry_exhausted"] :exhausted
               ["scanner_disk_bucket_state" "scan_failed"] :hard-failure
               ["scanner_disk_bucket_state" "bucket_checkpoint_plan"] :plan
               ["scanner_disk_bucket_state" "scan_completed"] :completed
               ["scanner_disk_bucket_state" "set_scan_completed"] :set-completed
               nil)]
    ;; The set receipt has no bucket name. It must match the requeue's
    ;; pool, set and cycle before it can contribute to the verdict.
    (when (and kind (or (= :set-completed kind) (= bucket (get event "bucket"))))
      (cond-> {:kind kind :time (get event "timestamp")}
        (get event "error") (assoc :cause (cause (get event "error")))
        (#{:set-completed :requeued} kind) (assoc :position (mapv number ["pool" "set" "cycle"]))
        (= :plan kind) (assoc :cycle (number "cycle") :epoch (number "leader_epoch"))
        (= :requeued kind) (assoc :attempt (number "attempt") :limit (number "max_attempts"))
        (= :set-completed kind) (assoc :coverage? (get event "coverage_complete")
                                       :completed (number "completed_buckets")
                                       :total (number "total_buckets"))))))

(defn events [bucket lines]
  (into [] (keep #(parse-event bucket %)) (str/split-lines lines)))

;; Include an explicit AWK action. Jepsen 0.3.16 leaves a bare pipe
;; unquoted when the argument contains neither spaces nor braces.
(def ^:private log-filter
  "/periodic_checkpoint_save_failed|checkpoint_retry_requeued|checkpoint_retry_exhausted|scan_failed|bucket_checkpoint_plan|scan_completed/ {print}")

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

(defn- eligible? [event]
  (and (= :checkpoint-failed (:kind event))
       (#{:cas-conflict :unconfirmed-revision} (:cause event))))

(defn- retry-receipt? [events i]
  ;; A scan_completed line carries no cycle. Require a new plan for the
  ;; bucket and a full set receipt before accepting that line as evidence.
  (let [{:keys [position attempt limit cause]} (get events i)
        failed (get events (dec i))
        prior (last (filter #(= :requeued (:kind %)) (take i events)))
        [turn boundary] (split-with #(not= :set-completed (:kind %)) (drop (inc i) events))
        end (first boundary)
        plans (filter #(= :plan (:kind %)) turn)
        retries (filter #(= :requeued (:kind %)) turn)]
    (and (eligible? failed) (= cause (:cause failed))
         (= 3 (count position)) (every? nat-int? position)
         (pos-int? attempt) (= 3 limit) (<= attempt limit)
         (= attempt (if (= position (:position prior)) (inc (:attempt prior)) 1))
         (= :plan (:kind (first turn)))
         (= (count plans) (inc (count retries)))
         (every? #(and (= (last position) (:cycle %)) (nat-int? (:epoch %))) plans)
         (= 1 (count (set (map :epoch plans))))
         (every? #(= position (:position %)) retries)
         (= 1 (count (filter #(= :completed (:kind %)) turn)))
         (= :completed (:kind (last turn)))
         (= position (:position end)) (true? (:coverage? end))
         (pos-int? (:total end)) (= (:total end) (:completed end)))))

(defn analyze [before during final]
  (let [inside (delta before during)
        all (delta before final)
        continuous? (and inside all (some? (delta during final)))
        ;; Keep hard failures already seen during contention if the final
        ;; log is then truncated. Never join two broken log fragments.
        snapshots (if continuous? [all] [inside all])
        indexes (fn [events pred] (keep-indexed (fn [i event] (when (pred event) i)) events))
        queue #(= :requeued (:kind %))
        queued (indexes inside queue)
        hard-count (fn [events] (count (filter #(#{:hard-failure :exhausted} (:kind %)) events)))
        hard (apply max (map hard-count snapshots))
        ;; Pair in both directions. One successful retry cannot excuse a
        ;; second eligible save failure with no corresponding disposition.
        paired? (and (= (indexes inside eligible?) (map dec queued))
                     (= (indexes all eligible?) (map dec (indexes all queue)))
                     (every? #(retry-receipt? all %) (indexes all queue)))
        exercised? (and continuous? (seq queued) paired? (zero? hard))
        failed? (some (fn [[a b]] (and (eligible? a)
                                       (= :hard-failure (:kind b))
                                       (= (:cause a) (:cause b))))
                      (mapcat #(partition 2 1 %) snapshots))]
    {:continuous? (boolean continuous?) :requeued (count queued)
     :unmatched-retry? (boolean (and continuous? (not paired?)))
     :completed-retry? (boolean exercised?) :failed-retry? (boolean failed?)
     :hard-failures hard}))
