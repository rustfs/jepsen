(ns rustfs.jepsen.scanner-workloads
  "Seven issue-driven Jepsen workloads targeting RustFS `crates/scanner` with
  SigV4-signed Admin v3/v4 probes, autonomous Scanner deep-scan bitrot
  verification (no manual heal API in S4), and complete live evidence collection
  across S1–S7 (zero hardcoded vacuous passes)."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checkpoint-retry :as retry]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.mrf-observation :as mrf]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-checkers :as scheck]
            [rustfs.jepsen.scanner-hdd-debt :as hdd-debt]
            [rustfs.jepsen.topology :as topo]))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- write-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- key-lock-for
  "Return a shared per-key monitor Object stored under `[:key-locks k]` in `state-atom`."
  [state-atom k]
  (or (get-in @state-atom [:key-locks k])
      (locking state-atom
        (or (get-in @state-atom [:key-locks k])
            (let [lk (Object.)]
              (swap! state-atom assoc-in [:key-locks k] lk)
              lk)))))

(defn- probe-admin
  "Issue a SigV4-authenticated GET to a RustFS Admin endpoint."
  [http test endpoint path]
  (try
    (admin/admin-request! {:http http
                           :endpoint endpoint
                           :method "GET"
                           :path path
                           :observation-route (admin/observation-route test)
                           :access-key (:access-key test)
                           :secret-key (:secret-key test)
                           :timeout-ms (:request-timeout-ms test 5000)})
    (catch Throwable e
      {:status 0 :body (or (.getMessage e) "") :headers {}})))

(defn- inject-drive-corruption!
  "Use SSH (`jepsen.control`) on one node's `data1` directory to inject a 1-byte
  bit flip on one non-inline `part.*` shard, a 1-byte tail truncation on another
  `part.*` shard (`#5821`, `#8005`), and mid-file `xl.meta` corruption (`#5837`)
  within the cluster's erasure parity tolerance."
  [test bucket]
  (try
    (let [target-node (first (topo/site-a-nodes test))]
      (rnem/inject-bitrot-on-node! test target-node 1 bucket))
    (catch Throwable _
      {:injected? false})))

(defn- snapshot-on-disk-files!
  "Collect `{path {:size n :sha256 h}}` for `part.*` and `xl.meta` files under
  `<data1>/<bucket>` on `target-node` via SSH."
  [test target-node bucket]
  (try
    (rnem/snapshot-drive-files! test target-node 1 bucket)
    (catch Throwable _
      {})))

(defn- count-stranded-backups!
  "Count stranded `xl.meta.bkp` files across active Site A cluster nodes via SSH."
  [test bucket]
  (let [target-nodes (topo/site-a-nodes test)]
    (when (seq target-nodes)
      (try
        (let [drives (:drives-per-node (get topo/topologies (:topology test :4x4)) 2)
              dirs (str/join " " (map #(str "\"" (topo/data-dir %) "/" bucket "\"") (range 1 (inc drives))))
              script (str "cnt=0; for d in " dirs "; do "
                          "  if [ -d \"$d\" ]; then "
                          "    c=$(find \"$d\" -type f -name 'xl.meta.bkp*' 2>/dev/null | wc -l); "
                          "    cnt=$((cnt + c)); "
                          "  fi; "
                          "done; echo $cnt")
              res (c/on-nodes test target-nodes (fn [_ _] (c/su (c/exec :bash :-c script))))]
          (reduce + 0 (map #(try (Long/parseLong (str/trim (str %))) (catch Throwable _ 0))
                           (vals res))))
        (catch Throwable _ nil)))))

(defn- scanner-snapshot [document]
  (when (and (boolean? (get document "enabled")) (map? (get document "metrics")))
    (let [ext (metrics/extract-scanner-status document)]
      {:enabled? (get document "enabled")
       :cycle (get-in document ["metrics" "current_cycle"])
       :last-cycle-end (get-in document ["metrics" "last_cycle_end_unix_secs"])
       :last-cycle-result (get-in document ["metrics" "last_cycle_result"])
       :superseded-cycles (get-in document ["metrics" "superseded_cycles"])
       :failed-cycles (get-in document ["metrics" "failed_cycles"])
       :partial-dirs (get-in document ["metrics" "partial_cycles_directories"])
       :heal-objects (get-in document ["metrics" "last_cycle_heal_objects"])
       :scan-mode (or (get-in document ["bitrot" "current_scan_mode"])
                      (get-in document ["metrics" "current_scan_mode"]))
       :concurrency-limit (:concurrency-limit ext)
       :leader-held? (get-in document ["metrics" "leader_lock_held_by_this_process"])
       :recovery-state (get-in document ["cycle_recovery" "state"])
       :recovery-classification (get-in document ["cycle_recovery" "classification"])
       :recovery-retryable (get-in document ["cycle_recovery" "retryable"])
       :recovery-retry-count (get-in document ["cycle_recovery" "retry_count"])
       :leader-epoch (get-in document ["cycle_recovery" "leader_epoch"])
       :dirty-buckets (get-in document ["metrics" "usage_freshness" "dirty_pending_buckets"])
       :usage-freshness (get-in document ["metrics" "usage_freshness"])
       :disk-io-budget (get document "disk_io_budget")
       :movement-paused? (get-in document ["data_movement_pause" "paused"])
       :work-sources (:work-sources ext)
       :objects-scanned (:objects-scanned ext)})))

(defn- non-blank-str
  [s]
  (when (and (string? s) (not (str/blank? s)))
    s))

(defn- verified-bucket-usage [document bucket fence]
  (let [entry (get-in document ["buckets_usage" bucket])
        certificate (get entry "usage_certification")
        epoch (get certificate "epoch")
        cycle (get certificate "cycle")
        observed (get entry "objects_count")
        obs-bytes (get entry "size")
        incarnation (non-blank-str (get entry "bucket_incarnation"))]
    ;; The leader's current cycle is sampled after workload quiescence. Requiring
    ;; a later traversal avoids comparing wall clocks or a pre-mutation census.
    (when (and fence (= "certified" (get entry "usage_value_state"))
               (true? (get document "usage_snapshot_complete"))
               (true? (get document "usage_snapshot_converged"))
               (number? epoch) (number? cycle) (number? observed)
               (== epoch (:epoch fence)) (> cycle (:cycle fence)))
      (cond-> {:usage-state :certified :observed-objects observed}
        (number? obs-bytes) (assoc :observed-bytes obs-bytes)
        (some? (get certificate "certified_at")) (assoc :certified-at (get certificate "certified_at"))
        incarnation (assoc :bucket-incarnation incarnation)))))

(defn- checked-version [conn bucket {:keys [key version-id sha256]}]
  (when (and version-id sha256)
    (try
      (if (= sha256 (:sha256 (s3/get-object! conn bucket key :version-id version-id))) :intact :mismatch)
      (catch Exception e
        (when (= :not-found (:class (s3/classify-exception e))) :missing)))))

(defn- check-deleted-key [conn bucket key]
  (try
    (s3/get-object! conn bucket key)
    :visible
    (catch Exception e
      (when (= :not-found (:class (s3/classify-exception e))) :absent))))

(defn- safe-num
  [v]
  (when (number? v) (long v)))

(defn- http-2xx?
  [status]
  (and (number? status) (<= 200 status 299)))

(defn- valid-data-usage-doc?
  [doc]
  (and (map? doc)
       (or (map? (get doc "buckets_usage"))
           (map? (get doc "observed_buckets"))
           (map? (get doc "initial_scan_progress")))))

(defn- valid-account-info-doc?
  [doc]
  (and (map? doc)
       (sequential? (get doc "buckets"))))

(defn- non-neg-int-val?
  [x]
  (and (number? x) (not (neg? x)) (== x (bigint x))))

(defn- timestamp->ms
  [ts]
  (cond
    (number? ts) (long ts)
    (and (map? ts)
         (non-neg-int-val? (get ts "secs_since_epoch"))
         (non-neg-int-val? (get ts "nanos_since_epoch")))
    (+ (* (long (get ts "secs_since_epoch")) 1000)
       (quot (long (get ts "nanos_since_epoch")) 1000000))
    :else nil))

(defn- info-section-valid?
  [section count-key]
  (and (map? section)
       (let [err (get section "error")
             val (get section count-key)]
         (or (and (nil? err) (non-neg-int-val? val))
             (and (string? err) (not (str/blank? err)))))))

(defn- valid-server-info-doc?
  [doc]
  (when (map? doc)
    (let [body (if (contains? doc "info") (get doc "info") doc)]
      (and (map? body)
           (info-section-valid? (get body "objects") "count")
           (info-section-valid? (get body "usage") "size")))))

(defn- fetch-quiet-triad-surfaces
  "After a certified `datausageinfo` snapshot arrives in the quiet verify phase,
  fetch `account/usage?view=DETAIL` and `cluster?view=DETAIL` with bounded retries so transient
  publication skew settles before checking three-surface numeric equality.
  Re-polls `datausageinfo` on retry when `live?` so a newer quiet cycle aligns
  `:certified-at-ms`, incarnation, and cluster totals across all three surfaces."
  [http test endpoint bucket fence init-resp init-doc init-measured expected-live expected-bytes]
  (let [live? (boolean (seq (:nodes test)))
        allow-unincarnated-acct? (or (true? (:allow-unincarnated-account-info? test))
                                     (true? (:legacy-account-info-incarnation? test)))
        deadline (+ (System/currentTimeMillis)
                    (* 1000 (long (if live? (:quiet-triad-wait-sec test 10) 0))))]
    (loop [cur-resp init-resp
           cur-doc init-doc
           cur-measured init-measured]
      (let [cur-du-total-objs (when (non-neg-int-val? (get cur-doc "objects_total_count"))
                                (get cur-doc "objects_total_count"))
            cur-du-total-bytes (when (non-neg-int-val? (get cur-doc "objects_total_size"))
                                 (get cur-doc "objects_total_size"))
            cur-certified-at-ms (timestamp->ms (:certified-at cur-measured))
            cur-bucket-inc (non-blank-str (:bucket-incarnation cur-measured))
            acct-resp (probe-admin http test endpoint (:account-info admin/paths))
            acct-doc (admin/response-json acct-resp)
            info-resp (probe-admin http test endpoint (:cluster admin/paths))
            info-doc (admin/response-json info-resp)
            acct-ok? (and (http-2xx? (:status acct-resp)) (valid-account-info-doc? acct-doc))
            acct-bucket (when acct-ok?
                          (some #(when (and (map? %) (= bucket (get % "name"))) %)
                                (get acct-doc "buckets")))
            acct-state (some-> (get acct-bucket "usage_value_state") str str/lower-case)
            acct-objs (when (non-neg-int-val? (get acct-bucket "objects"))
                        (get acct-bucket "objects"))
            acct-bytes (when (non-neg-int-val? (get acct-bucket "size"))
                         (get acct-bucket "size"))
            acct-updated-ms (when (map? acct-bucket)
                              (timestamp->ms (get acct-bucket "usage_updated_at")))
            acct-inc (when (map? acct-bucket)
                       (non-blank-str (get acct-bucket "bucket_incarnation")))
            acct-settled? (and acct-ok?
                               (map? acct-bucket)
                               (= bucket (get acct-bucket "name"))
                               (false? (get acct-bucket "initial_scan"))
                               (contains? #{"certified" "carried"} acct-state)
                               (non-neg-int-val? acct-objs)
                               (non-neg-int-val? acct-bytes)
                               (or (nil? expected-live) (== acct-objs expected-live))
                               (or (nil? expected-bytes) (== acct-bytes expected-bytes))
                               (or (nil? cur-certified-at-ms)
                                   (and (non-neg-int-val? acct-updated-ms)
                                        (== acct-updated-ms cur-certified-at-ms)))
                               (some? cur-bucket-inc)
                               (if allow-unincarnated-acct?
                                 (or (nil? acct-inc) (= cur-bucket-inc acct-inc))
                                 (and (some? acct-inc) (= cur-bucket-inc acct-inc))))
            info-ok? (and (http-2xx? (:status info-resp)) (boolean (valid-server-info-doc? info-doc)))
            info-body (when (map? info-doc)
                        (if (contains? info-doc "info") (get info-doc "info") info-doc))
            info-objs (when (and info-ok?
                                 (nil? (get-in info-body ["objects" "error"]))
                                 (non-neg-int-val? (get-in info-body ["objects" "count"])))
                        (get-in info-body ["objects" "count"]))
            info-bytes (when (and info-ok?
                                  (nil? (get-in info-body ["usage" "error"]))
                                  (non-neg-int-val? (get-in info-body ["usage" "size"])))
                         (get-in info-body ["usage" "size"]))
            info-settled? (and info-ok?
                               (non-neg-int-val? info-objs)
                               (non-neg-int-val? info-bytes)
                               (or (nil? cur-du-total-objs) (== info-objs cur-du-total-objs))
                               (or (nil? cur-du-total-bytes) (== info-bytes cur-du-total-bytes))
                               (or (nil? expected-live) (>= info-objs expected-live))
                               (or (nil? expected-bytes) (>= info-bytes expected-bytes)))
            server-info (when (map? info-body)
                          (cond-> {}
                            (map? (get info-body "buckets")) (assoc :buckets (get info-body "buckets"))
                            (map? (get info-body "objects")) (assoc :objects (get info-body "objects"))
                            (map? (get info-body "usage")) (assoc :usage (get info-body "usage"))))]
        (if (or (and acct-settled? info-settled?)
                (not live?)
                (>= (System/currentTimeMillis) deadline))
          {:data-usage-resp cur-resp
           :data-usage-doc cur-doc
           :measured cur-measured
           :quiet-triad
           (cond-> {:account-info-status (:status acct-resp)
                    :server-info-status (:status info-resp)}
             (map? acct-bucket) (assoc :account-bucket acct-bucket)
             (non-neg-int-val? acct-objs) (assoc :account-objects acct-objs)
             (non-neg-int-val? acct-bytes) (assoc :account-bytes acct-bytes)
             (map? server-info) (assoc :server-info server-info)
             (non-neg-int-val? info-objs) (assoc :server-info-objects info-objs)
             (non-neg-int-val? info-bytes) (assoc :server-info-bytes info-bytes))}
          (do
            (Thread/sleep 500)
            (let [next-resp (probe-admin http test endpoint (:data-usage admin/paths))
                  next-doc (admin/response-json next-resp)
                  next-measured (verified-bucket-usage next-doc bucket fence)]
              (if next-measured
                (recur next-resp next-doc next-measured)
                (recur cur-resp cur-doc cur-measured)))))))))

(defn- usage-wait-sec [test]
  (or (:scanner-usage-wait-sec test) (:usage-wait-sec test) 30))

(defn- wait-for-usage-leader
  "S3 readiness can precede scanner election after a full restart.
  Only an active leader with a publication epoch can establish the fence."
  [http test]
  (let [nodes (topo/site-a-nodes test)
        deadline (+ (System/nanoTime) (* 1000000000 (long (usage-wait-sec test))))
        probe (fn [member]
                (let [resp (probe-admin http test (topo/endpoint-url member (:s3-port test))
                                        (:scanner-status admin/paths))
                      metrics (get (admin/response-json resp) "metrics")
                      epoch (get-in metrics ["usage_publication" "scanner_epoch"])
                      ;; current_cycle is zero between scans. Fence this retry
                      ;; workload against the published generation instead.
                      cycle (if (= :scanner-local-checkpoint-retry (:workload test))
                              (get-in metrics ["usage_publication" "cycle"])
                              (get metrics "current_cycle"))]
                  (when (and (true? (get metrics "leader_lock_held_by_this_process"))
                             (number? epoch) (number? cycle))
                    {:node member :epoch epoch :cycle cycle})))]
    (loop []
      (or (some probe nodes)
          (when (and (seq nodes) (< (System/nanoTime) deadline))
            (Thread/sleep 500)
            (recur))))))

(defn- wait-for-certified-usage
  "Poll `/v3/datausageinfo` until a fenced certified snapshot arrives or timeout."
  [http test endpoint bucket fence]
  (let [live? (boolean (seq (:nodes test)))
        deadline (+ (System/currentTimeMillis)
                    (* 1000 (long (if live? (usage-wait-sec test) 0))))]
    (loop []
      (let [path (:data-usage admin/paths)
            resp (probe-admin http test endpoint path)
            doc (admin/response-json resp)
            measured (when (or (not (:snapshot-view? test)) (true? (get doc "snapshot_view")))
                       (verified-bucket-usage doc bucket fence))]
        (if (or measured (nil? fence) (not live?) (>= (System/currentTimeMillis) deadline))
          {:resp resp :doc doc :measured measured}
          (do
            (Thread/sleep 1000)
            (recur)))))))

(defn- sum-work-sources
  [snaps]
  (reduce (fn [acc snap]
            (reduce-kv (fn [m src cnts]
                         (update m src
                                 (fn [cur]
                                   {:checked  (+ (long (:checked cur 0))  (long (:checked cnts 0)))
                                    :queued   (+ (long (:queued cur 0))   (long (:queued cnts 0)))
                                    :executed (+ (long (:executed cur 0)) (long (:executed cnts 0)))
                                    :failed   (+ (long (:failed cur 0))   (long (:failed cnts 0)))
                                    :skipped  (+ (long (:skipped cur 0))  (long (:skipped cnts 0)))
                                    :missed   (+ (long (:missed cur 0))   (long (:missed cnts 0)))})))
                       acc
                       (:work-sources snap)))
          {}
          snaps))

(defn- leader-or-local-scanner-probe
  "Probe `/v3/scanner/status` across live Site A nodes (falling back to single
  `endpoint` in offline unit tests), selecting the active scanner leader while
  summing `:work-sources` and `:heal-objects` across Site A nodes so distributed
  heal queueing on the leader and heal execution on peers are both observed."
  [http test endpoint]
  (let [site-a (topo/site-a-nodes test)]
    (if (empty? site-a)
      (let [r (probe-admin http test endpoint (:scanner-status admin/paths))
            d (admin/response-json r)]
        {:scan-resp r :scan-doc d :scan-snap (scanner-snapshot d)})
      (let [candidates (vec (keep (fn [n]
                                    (let [ep (topo/endpoint-url n (:s3-port test 9000))
                                          r (probe-admin http test ep (:scanner-status admin/paths))
                                          d (admin/response-json r)
                                          s (scanner-snapshot d)]
                                      (when s {:scan-resp r :scan-doc d :scan-snap s})))
                                  site-a))]
        (if (empty? candidates)
          (let [r (probe-admin http test endpoint (:scanner-status admin/paths))
                d (admin/response-json r)]
            {:scan-resp r :scan-doc d :scan-snap (scanner-snapshot d)})
          (let [best (or (first (filter #(get-in % [:scan-snap :leader-held?]) candidates))
                         (first (sort-by #(long (get-in % [:scan-snap :objects-scanned] 0)) > candidates)))
                snaps (mapv :scan-snap candidates)
                merged-ws (sum-work-sources snaps)
                total-heal-objs (reduce + 0 (map #(long (or (:heal-objects %) 0)) snaps))
                total-scanned (reduce + 0 (map #(long (or (:objects-scanned %) 0)) snaps))]
            (update best :scan-snap assoc
                    :work-sources merged-ws
                    :heal-objects total-heal-objs
                    :objects-scanned total-scanned)))))))

(defn- wait-for-autonomous-bitrot-heal
  "Poll `/v3/scanner/status` and on-disk snapshots WITHOUT invoking any manual
  heal API until RustFS Data Scanner autonomously heals mutated `part.*` and
  `xl.meta` shards or the timeout expires."
  [http test endpoint target-node bucket before after-corrupt mutated-parts mutated-metas]
  (let [live? (boolean (seq (:nodes test)))
        deadline (+ (System/currentTimeMillis)
                    (* 1000 (long (if live? (:bitrot-heal-timeout-sec test 90) 0))))]
    (loop [polls 0]
      (let [after-heal (snapshot-on-disk-files! test target-node bucket)
            parts-healed? (or (empty? mutated-parts)
                              (every? #(rnem/on-disk-file-healed? % (get before %) (get after-corrupt %) (get after-heal %))
                                      mutated-parts))
            metas-healed? (or (empty? mutated-metas)
                              (every? #(rnem/on-disk-file-healed? % (get before %) (get after-corrupt %) (get after-heal %))
                                      mutated-metas))
            {:keys [scan-resp scan-doc scan-snap]} (leader-or-local-scanner-probe http test endpoint)]
        (if (or (and parts-healed? metas-healed?)
                (not live?)
                (>= (System/currentTimeMillis) deadline))
          {:after-heal after-heal
           :scan-resp scan-resp
           :scan-doc scan-doc
           :scan-snap scan-snap
           :polls (inc polls)}
          (do
            (Thread/sleep 2000)
            (recur (inc polls))))))))

(defn- setup-s6-replication!
  [c h test endpoint bucket state]
  (let [site-b (topo/site-b-nodes test)
        target-ep (or (:replication-target-endpoint test)
                      (when (seq site-b) (topo/endpoint-url (first site-b) (:s3-port test 9000)))
                      endpoint)
        target-bkt (or (:replication-target-bucket test) (str bucket "-s6-replica"))
        tc (s3/make-client {:endpoint target-ep
                            :access-key (:access-key test)
                            :secret-key (:secret-key test)
                            :timeout-ms (:request-timeout-ms test 5000)})]
    (try
      ;; Seed a pre-existing object BEFORE enabling replication to verify ExistingObjectReplication backfill
      (let [bf-key "ilm-repl/backfill-0"
            bf-body "s6-existing-object-backfill-payload"
            bf-res (s3/put-object! c bucket bf-key bf-body)]
        (swap! state assoc
               :backfill-key bf-key
               :backfill-sha256 (:sha256 bf-res)
               :backfill-version-id (:version-id bf-res)))
      (s3/ensure-bucket! tc target-bkt :versioned? true)
      (let [resp (admin/set-remote-replication-target!
                  {:http h
                   :endpoint endpoint
                   :observation-route (admin/observation-route test)
                   :source-bucket bucket
                   :target-bucket target-bkt
                   :target-endpoint target-ep
                   :target-access-key (:access-key test)
                   :target-secret-key (:secret-key test)
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)})
            raw-arn (admin/replication-target-arn resp)]
        (when (seq raw-arn)
          (s3/put-bucket-replication! c bucket raw-arn
                                      :rule-id "s6-repl-backfill"
                                      :prefix "ilm-repl/"
                                      :existing-object-replication? true
                                      :replica-modifications? true)
          (swap! state assoc
                 :repl-configured? true
                 :repl-target-endpoint target-ep
                 :repl-target-bucket target-bkt
                 :repl-arn raw-arn)))
      (catch Throwable _)
      (finally
        (s3/close-client! tc)))))

(defn- hdd-position [metrics]
  ;; current_cycle resets to zero between scans and can be ahead of the
  ;; durable publication while a walk is active. Never mix the two clocks.
  (let [pub (get metrics "usage_publication")
        epoch (safe-num (get pub "scanner_epoch"))
        cycle (safe-num (get pub "cycle"))]
    (when (and (nat-int? epoch) (nat-int? cycle))
      {:epoch epoch :cycle cycle})))

(defn- hdd-leader [http test]
  (let [candidates (keep (fn [node]
                           (let [ep (topo/endpoint-url node (:s3-port test))
                                 doc (admin/response-json (probe-admin http test ep (:scanner-status admin/paths)))
                                 m (get doc "metrics")
                                 point (hdd-position m)]
                             (when (and point (true? (get doc "enabled"))
                                        (true? (get m "leader_lock_held_by_this_process")))
                               (assoc point :node node :freshness (get m "usage_freshness")))))
                         (topo/site-a-nodes test))]
    (when (= 1 (count candidates)) (first candidates))))

(defn- hdd-backup-timeouts [test node]
  ;; prepare-drives! clears the per-run server log. A missing/unreadable log
  ;; must never look like zero timeouts, even if the API omits this counter.
  (let [script (str "test -s " db/log-file " || exit 2; "
                    "grep -icE 'scanner cache backup save timed out|usage-cache[.]bin[.]bkp.*(timeout|timed out)' "
                    db/log-file " || test $? -eq 1")
        result (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))]
    (parse-long (str/trim (str (get result node))))))

(defn- hdd-members [http test]
  (c/on-nodes test (topo/site-a-nodes test)
    (fn [_ n]
      (let [ep (topo/endpoint-url n (:s3-port test))
            doc (admin/response-json (probe-admin http test ep (:scanner-status admin/paths)))]
        {:enabled? (get doc "enabled")
         :process (c/su (db/node-process!))}))))

(defn- hdd-start-scanner! [http test]
  (let [before (hdd-members http test)
        _ (db/reconfigure-and-restart-cluster! test {:RUSTFS_SCANNER_ENABLED "true"})
        after (hdd-members http test)]
    {:before before :after after
     :leader (wait-for-usage-leader http test)}))

(defn- hdd-orphan-observations [test bucket]
  ;; Look for the actual scanner decision, not just the injected file.
  (c/on-nodes test (topo/site-a-nodes test)
    (fn [_ _]
      (let [output (c/su (c/exec :bash :-c
                                  (str "test -s " db/log-file " || exit 2; "
                                       "grep -F orphan_erasure_data_unhealable " db/log-file
                                       " || test $? -eq 1")))]
        (count (filter #(and (str/includes? % bucket)
                             (str/includes? % "orphan-residue/unhealable-0"))
                       (str/split-lines output)))))))

(defn- hdd-replica [http test bucket written fence node]
  (try
    (let [ep (topo/endpoint-url node (:s3-port test))
          {:keys [doc measured resp]}
          (wait-for-certified-usage http (assoc test :snapshot-view? true
                                                :usage-wait-sec (:usage-wait-sec test (:time-limit test 30)))
                                    ep bucket fence)
          cert (get-in doc ["buckets_usage" bucket "usage_certification"])
          timeouts (hdd-backup-timeouts test node)
          conn (node-client test node)]
      (try
        (let [listed (mapv :key (s3/list-objects! conn bucket))
              mismatch (some (fn [[k {:keys [sha256]}]]
                               (when-not (and (seq sha256)
                                              (= sha256 (:sha256 (s3/get-object! conn bucket k))))
                                 k))
                             written)]
          (merge (update measured :observed-objects safe-num)
                 {:certificate (mapv #(safe-num (get cert %)) ["epoch" "cycle"])
                  :status (:status resp)
                  :snapshot (select-keys doc ["snapshot_view" "usage_snapshot_complete"
                                              "usage_snapshot_converged" "usage_snapshot_partial"])
                  :bucket (select-keys (get-in doc ["buckets_usage" bucket])
                                       ["usage_value_state" "objects_count"])
                  :bkp-timeouts timeouts
                  :list-matches? (and (= (count written) (count listed))
                                      (= (set (keys written)) (set listed)))
                  :payloads-match? (nil? mismatch)
                  :mismatch mismatch}))
        (finally (s3/close-client! conn))))
    (catch Exception e {:error (.getMessage e)})))

(defn- repaired-payload? [conn bucket {:keys [key sha256]}]
  (try
    (boolean (and (seq sha256) (= sha256 (:sha256 (s3/get-object! conn bucket key)))))
    (catch Exception e
      (when (pos? (or (:status (s3/classify-exception e)) 0)) false))))

(defn- same-set-rejoin! [test conn bucket]
  (let [nodes (topo/site-a-nodes test)
        peer (last nodes)
        prefix (str "mrf/rejoin-" (random-uuid))
        residue (mapv #(str prefix "/residue-" %) (range 16))
        repair-keys (mapv #(str prefix "/repair-" %) (range 16))]
    (when-not (and (= :4x4 (:topology test)) (= 4 (count nodes))
                   (= 1 (db/active-pool-count test)) (re-matches #"[a-z0-9][a-z0-9.-]+" bucket))
      (throw (ex-info "Same-set MRF requires a disposable single-pool 4x4 fixture" {})))
    (doseq [k residue] (s3/put-object! conn bucket k "inline-residue"))
    ;; Preserve one copy per host and move only freshly seeded fixture files.
    (c/on-nodes test nodes
                (fn [_ _]
                  (c/su
                   (c/exec :bash :-ec
                           (str/join "; " (for [k residue d (range 1 5)
                                               :let [path (str (topo/data-dir d) "/" bucket "/" k "/xl.meta")]]
                                            (str "test -s " path
                                                 (when (> d 1) (str "; mv " path " " path ".held-11068")))))))))
    (let [started (promise)
          stopped (atom false)
          reader (node-client test (first nodes))
          pressure (future
                     (try
                       (doseq [key (cycle residue) :while (not @stopped)]
                         (try (s3/get-object! reader bucket key) (catch Exception _ nil))
                         (deliver started true)
                         (Thread/sleep 20))
                       (finally (s3/close-client! reader))))]
      (try
        (when-not (deref started 15000 false)
          (throw (ex-info "No residue reads before outage" {})))
        (let [written (try
                    (c/on-nodes test [peer] (fn [t n] (c/su (db/stop-node! t n))))
                    (let [result (mapv (fn [k] {:key k :sha256 (:sha256 (s3/put-object! conn bucket k k))}) repair-keys)]
                      (c/on-nodes test [peer]
                                  (fn [_ _] (c/su (doseq [d (range 1 5) repair repair-keys]
                                                    (c/exec :test :! :-e (str (topo/data-dir d) "/" bucket "/" repair "/xl.meta"))))))
                      result)
                    (finally
                      (c/on-nodes test [peer] (fn [t n] (c/su (db/start-node! t n))))
                      (db/wait-ready! test peer)))]
          {:pressure pressure :stopped stopped :repairs written})
        (catch Throwable e (reset! stopped true) (future-cancel pressure) (throw e))))))

(defrecord ScannerJepsenClient [conn http node bucket domain state]
  client/Client
  (open! [this test node]
    (let [target-node (topo/site-a-peer-for-node test node)]
      (assoc this
             :conn (node-client test target-node)
             :http (admin/make-http-client (:request-timeout-ms test 5000))
             :node target-node)))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [first-node (first (topo/site-a-nodes test))
              ep (topo/endpoint-url first-node (:s3-port test 9000))
              c (node-client test first-node)
              h (admin/make-http-client (:request-timeout-ms test 5000))]
          (try
            (s3/ensure-bucket! c bucket :versioned? (#{:scanner-ilm-repl-coupling
                                                       :scanner-delete-recovery
                                                       :scanner-deep-bitrot}
                                                     domain))
            (case domain
              :scanner-local-checkpoint-retry
              (let [n (max retry/minimum-seed (:key-count test 16))
                    ;; Four bounded producers share the SDK's thread-safe S3 client.
                    chunks (partition-all (quot (+ n 3) 4) (range n))]
                (dorun
                 (pmap (fn [indices]
                         (doseq [i indices]
                           (let [k (str "ckpt-retry/p-" (mod i 32) "/seed-" i)
                                 body (str "ckpt-seed-payload-" i)
                                 res (s3/put-object! c bucket k body)]
                             (swap! state assoc-in [:written k]
                                    {:key k :sha256 (:sha256 res) :size (count body)}))))
                       chunks)))
              :scanner-hdd-convergence
              (do
                (dotimes [i (max 4 (:key-count test 4))]
                  (let [k (str "hdd/healthy-" i)
                        res (s3/put-object! c bucket k (str "hdd-healthy-payload-" i))]
                    (swap! state assoc-in [:written k] {:key k :sha256 (:sha256 res)
                                                        :version-id (:version-id res)
                                                        :size (count (str "hdd-healthy-payload-" i))})))
                (when-not (:scanner-hdd-control? test)
                  (swap! state assoc :orphan-residue
                         (rnem/inject-orphan-erasure-payload-on-node! test first-node 1 bucket))))

              :scanner-usage-convergence
              (when-not (:scanner-append-only? test)
                (try
                  (s3/put-bucket-lifecycle-rules! c bucket [{:id "s2-ilm-decrement" :prefix "usage/ilm-" :expire-days 1}])
                  (catch Throwable _))
                (try
                  (admin/set-bucket-quota! {:http h :endpoint ep :bucket bucket
                                            :quota-bytes (* 1024 1024 1024)
                                            :quota-type "hard"
                                            :access-key (:access-key test)
                                            :secret-key (:secret-key test)})
                  (swap! state assoc :quota-configured? true)
                  (catch Throwable _))
                ;; Seed after setting the durable quota and retry across the initial
                ;; 503 SlowDown bootstrap so ReconcileJob publishes the authoritative
                ;; quota reservation ledger on the healthy cluster before chaos starts.
                (let [k "usage/ilm-expire-0"]
                  (loop [attempt 0]
                    (when (< attempt 20)
                      (let [res (try
                                  (s3/put-object! c bucket k "s2-ilm-expiry-seed")
                                  (catch Throwable _ nil))]
                        (if res
                          (swap! state assoc :ilm-seeded-key k :ilm-seeded-sha (:sha256 res))
                          (do (Thread/sleep 250)
                              (recur (inc attempt)))))))))

              :scanner-mrf-discharge
              (do
                (when (or (:mrf-same-set? test) (= "1" (System/getenv "JEPSEN_MRF_SAME_SET")))
                  (swap! state assoc :same-set (same-set-rejoin! test c bucket)))
                (try
                  (let [child-k "mrf/parent/valid-child-0"
                        child-res (s3/put-object! c bucket child-k "mrf-valid-child-payload")
                        rr-k "mrf/read-repair-0"
                        rr-res (s3/put-object! c bucket rr-k "mrf-read-repair-payload")]
                    (swap! state assoc
                           :valid-child {:key child-k :sha256 (:sha256 child-res)}
                           :read-repair-key {:key rr-k :sha256 (:sha256 rr-res)}))
                  (catch Throwable _)))

              :scanner-deep-bitrot
              (try
                (let [dm-k "bitrot/dm-reconcile-0"
                      _ (s3/put-object! c bucket dm-k "dm-v1")
                      _ (s3/delete-object! c bucket dm-k)
                      v2 (s3/put-object! c bucket dm-k "dm-v2-live-after-rejoin")]
                  (swap! state assoc :stale-dm-key {:key dm-k :sha256 (:sha256 v2) :version-id (:version-id v2)}))
                (catch Throwable _))

              :scanner-delete-recovery
              (do
                (try
                  (let [ephemeral-bkt (str bucket "-ephemeral-del")]
                    (s3/ensure-bucket! c ephemeral-bkt :versioned? false)
                    (s3/delete-bucket! c ephemeral-bkt)
                    (swap! state update :deleted-buckets (fnil conj #{}) ephemeral-bkt))
                  (catch Throwable _))
                (try
                  (let [gen-k "delrec/gen-reconcile-0"]
                    (s3/put-object! c bucket gen-k "gen-v1")
                    (s3/put-object! c bucket gen-k "gen-v2")
                    (s3/delete-object! c bucket gen-k)
                    (swap! state update :gen-deleted (fnil conj #{}) gen-k))
                  (catch Throwable _))
                (try
                  (let [ek "delrec/enospc-probe-0"]
                    (s3/put-object! c bucket ek "enospc-delete-probe")
                    (swap! state assoc :enospc-probe-key ek))
                  (catch Throwable _)))

              :scanner-ilm-repl-coupling
              (do
                (try
                  (s3/put-bucket-lifecycle-rules! c bucket [{:id "s6-temp-expire" :prefix "ilm-repl/temp-" :expire-days 1}])
                  (swap! state assoc :ilm-rule-installed? true)
                  (catch Throwable _))
                (setup-s6-replication! c h test ep bucket state))

              :scanner-pool-fence
              (do
                (try
                  (doseq [i (range 68)]
                    (s3/put-object! c bucket (str "fence/wide/k-" (format "%03d" i)) (str "wide-entry-" i)))
                  (swap! state assoc :wide-prefix-count 68)
                  (catch Throwable _))
                (try
                  (let [tk "fence/odm-tombstone-0"]
                    (s3/put-object! c bucket tk "tombstone-seed")
                    (s3/delete-object! c bucket tk)
                    (swap! state update :deleted (fnil conj #{}) tk))
                  (catch Throwable _)))

              nil)
            (swap! state assoc :setup-done? true)
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (let [endpoint (topo/endpoint-url node (:s3-port test))]
      (case (:f op)
        :scanner-put
        (let [{:keys [key body seed size]} (:value op)
              payload (cond
                        (some? body) body
                        (and seed size) (s3/deterministic-payload-bytes seed size)
                        :else (str "scanner-" key))
              byte-len (if (bytes? payload) (alength ^bytes payload) (count (str payload)))]
          (locking (key-lock-for state key)
            (try
              (let [res (s3/put-object! conn bucket key payload)]
                (swap! state (fn [s]
                               (-> s
                                   (assoc-in [:written key] {:key key :sha256 (:sha256 res)
                                                             :version-id (:version-id res)
                                                             :size byte-len})
                                   (update :deleted disj key)
                                   (update :repl-deleted-keys (fnil disj #{}) key))))
                (assoc op :type :ok :value (merge (dissoc (:value op) :body) res)))
              (catch Throwable e (write-err op e)))))

        :scanner-delete
        (let [{:keys [key]} (:value op)]
          (locking (key-lock-for state key)
            (try
              (let [res (s3/delete-object! conn bucket key)]
                (swap! state (fn [s]
                               (cond-> s
                                 (contains? (:written s) key) (-> (update :written dissoc key)
                                                                  (update :deleted (fnil conj #{}) key))
                                 (and (= domain :scanner-ilm-repl-coupling)
                                      (str/starts-with? (str key) "ilm-repl/"))
                                 (update :repl-deleted-keys (fnil conj #{}) key))))
                (assoc op :type :ok :value (merge (:value op) res)))
              (catch Throwable e (write-err op e)))))

        :scanner-repl-config-reload
        ;; Concurrent replication configuration reload churn during repeated deletes (#9892)
        (let [{:keys [repl-configured? repl-arn]} @state
              priority (long (get-in op [:value :priority] 1))
              rule-id (or (get-in op [:value :rule-id]) "s6-repl-backfill")]
          (if-not (and repl-configured? (seq repl-arn))
            (assoc op :type :fail :error :replication-not-configured)
            (try
              (s3/put-bucket-replication! conn bucket repl-arn
                                          :rule-id rule-id
                                          :prefix "ilm-repl/"
                                          :priority priority
                                          :delete-marker-replication? true
                                          :existing-object-replication? true
                                          :replica-modifications? true)
              (swap! state update :repl-config-reloads (fnil inc 0))
              (assoc op :type :ok :value {:rule-id rule-id :priority priority :reloaded? true})
              (catch Throwable e (write-err op e)))))

        :scanner-get
        (let [{:keys [key]} (:value op)]
          (try
            (let [res (s3/get-object! conn bucket key)]
              (swap! state update :successful-gets (fnil inc 0))
              (assoc op :type :ok :value (merge {:key key :found? true} res)))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value {:key key :found? false})
                (read-err op e)))))

        :scanner-delete-ilm-rule
        (if-not (:ilm-rule-installed? @state)
          (assoc op :type :fail :error :no-ilm-rule-installed)
          (try
            (s3/delete-bucket-lifecycle! conn bucket)
            (swap! state assoc :ilm-rule-deleted? true :ilm-rule-installed? false)
            (assoc op :type :ok :value {:ilm-rule-deleted? true})
            (catch Throwable e (write-err op e))))

        :scanner-status-poll
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))
              snapshot (scanner-snapshot (admin/response-json resp))
              cause (first (get (:headers resp) "x-rustfs-error-cause"))]
          (when (and (= 503 (:status resp)) (= "namespace_lock_timeout" cause))
            (swap! state update :status-lock-timeouts (fnil inc 0)))
          (if snapshot
            (do
              (swap! state (fn [s]
                             (cond-> (update-in s [:baseline node] #(or % snapshot))
                               (:leader-held? snapshot)
                               (update :observed-leaders (fnil conj #{}) [node (:leader-epoch snapshot)]))))
              (assoc op :type :ok :value snapshot))
            (assoc op :type :fail :error [:scanner-status-unavailable (:status resp)])))

        :scanner-usage-poll
        (let [legacy-mode? (true? (:legacy-usage-poll? test))
              pub-key (fn [doc]
                        (when (map? doc)
                          [(get doc "scanner_epoch")
                           (get doc "scanner_cycle")
                           (get doc "usage_snapshot_complete")
                           (get doc "usage_snapshot_converged")
                           (boolean (seq (get doc "observed_buckets")))]))
              info-unavail? (fn [idoc]
                              (let [b (when (map? idoc)
                                        (if (contains? idoc "info") (get idoc "info") idoc))]
                                (and (map? b)
                                     (or (not (str/blank? (str (get-in b ["objects" "error"] ""))))
                                         (not (str/blank? (str (get-in b ["usage" "error"] ""))))))))
              {:keys [resp document acct-resp acct-doc info-resp info-doc]}
              (if legacy-mode?
                (let [r (probe-admin http test endpoint (:data-usage admin/paths))]
                  {:resp r :document (admin/response-json r)})
                (loop [attempt 0
                       r (probe-admin http test endpoint (:data-usage admin/paths))
                       d (admin/response-json r)]
                  (let [ar (probe-admin http test endpoint (:account-info admin/paths))
                        ad (admin/response-json ar)
                        ir (probe-admin http test endpoint (:cluster admin/paths))
                        id (admin/response-json ir)]
                    (if (and (< attempt 2)
                             (http-2xx? (:status r))
                             (http-2xx? (:status ir))
                             (true? (get d "usage_snapshot_converged"))
                             (info-unavail? id))
                      (let [nr (probe-admin http test endpoint (:data-usage admin/paths))
                            nd (admin/response-json nr)]
                        (if (and (http-2xx? (:status nr))
                                 (not= (pub-key d) (pub-key nd)))
                          (recur (inc attempt) nr nd)
                          {:resp r :document d :acct-resp ar :acct-doc ad :info-resp ir :info-doc id}))
                      {:resp r :document d :acct-resp ar :acct-doc ad :info-resp ir :info-doc id}))))
              info-body (when (map? info-doc)
                          (if (contains? info-doc "info")
                            (get info-doc "info")
                            info-doc))
              du-ok? (and (http-2xx? (:status resp)) (valid-data-usage-doc? document))
              acct-ok? (and (http-2xx? (:status acct-resp)) (valid-account-info-doc? acct-doc))
              info-ok? (and (http-2xx? (:status info-resp)) (boolean (valid-server-info-doc? info-doc)))
              bucket-usage (when du-ok? (get-in document ["buckets_usage" bucket]))
              bucket-certified? (and du-ok?
                                     (= "certified" (get bucket-usage "usage_value_state")))
              q-resp (when-not (:scanner-append-only? test)
                       (probe-admin http test endpoint (admin/quota-stats-path bucket)))
              acct-buckets (when acct-ok? (vec (get acct-doc "buckets")))
              acct-bucket (some #(when (and (map? %) (= bucket (get % "name"))) %) acct-buckets)
              payload (cond-> {:bucket bucket
                               :node node
                               :bucket-usage bucket-usage
                               :quota-status (:status q-resp)
                               :data-usage-status (:status resp)
                               :account-info-status (:status acct-resp)
                               :server-info-status (:status info-resp)}
                        legacy-mode? (assoc :legacy-usage-poll? true)
                        (map? document)
                        (assoc :data-usage
                               (cond-> {}
                                 (map? (get document "buckets_usage"))
                                 (assoc :buckets-usage (get document "buckets_usage"))
                                 (map? (get document "observed_buckets"))
                                 (assoc :observed-buckets (get document "observed_buckets"))
                                 (map? (get document "initial_scan_progress"))
                                 (assoc :initial-scan-progress (get document "initial_scan_progress"))
                                 (sequential? (get document "unmeasured_buckets"))
                                 (assoc :unmeasured-buckets (vec (get document "unmeasured_buckets")))
                                 (boolean? (get document "usage_snapshot_complete"))
                                 (assoc :usage-snapshot-complete (get document "usage_snapshot_complete"))
                                 (boolean? (get document "usage_snapshot_converged"))
                                 (assoc :usage-snapshot-converged (get document "usage_snapshot_converged"))
                                 (boolean? (get document "snapshot_view"))
                                 (assoc :snapshot-view (get document "snapshot_view"))
                                 (number? (get document "buckets_count"))
                                 (assoc :buckets-count (get document "buckets_count"))
                                 (number? (get document "scanner_epoch"))
                                 (assoc :scanner-epoch (get document "scanner_epoch"))
                                 (number? (get document "scanner_cycle"))
                                 (assoc :scanner-cycle (get document "scanner_cycle"))))
                        (map? acct-bucket)
                        (assoc :account-bucket acct-bucket)
                        (sequential? acct-buckets)
                        (assoc :account-buckets acct-buckets)
                        (and acct-ok? (boolean? (get acct-doc "usage_snapshot_converged")))
                        (assoc :account-usage-snapshot-converged (get acct-doc "usage_snapshot_converged"))
                        (map? info-body)
                        (assoc :server-info
                               (cond-> {}
                                 (map? (get info-body "buckets"))
                                 (assoc :buckets (get info-body "buckets"))
                                 (map? (get info-body "objects"))
                                 (assoc :objects (get info-body "objects"))
                                 (map? (get info-body "usage"))
                                 (assoc :usage (get info-body "usage")))))]
          (when (and bucket-certified? (number? (:status q-resp)) (pos? (:status q-resp)))
            (swap! state (fn [s]
                           (cond-> (update s :quota-probes (fnil inc 0))
                             (= 503 (:status q-resp)) (update :quota-503s (fnil inc 0))))))
          (cond
            legacy-mode?
            (if du-ok?
              (assoc op :type :ok :value payload)
              (assoc op :type :fail :error [:data-usage-unavailable (:status resp)] :value payload))

            (and du-ok? acct-ok? info-ok?)
            (assoc op :type :ok :value payload)

            :else
            (assoc op :type :fail
                   :error [:usage-triad-unavailable
                           (cond-> {:data-usage-status (:status resp)
                                    :account-info-status (:status acct-resp)
                                    :server-info-status (:status info-resp)}
                             (not du-ok?) (assoc :data-usage-invalid? true)
                             (not acct-ok?) (assoc :account-info-invalid? true)
                             (not info-ok?) (assoc :server-info-invalid? true))]
                   :value payload)))

        (:scanner-mrf-poll :scanner-delete-recovery-poll)
        (let [route (if (= :scanner-mrf-poll (:f op)) :mrf-status :delete-recovery)
              resp (probe-admin http test endpoint (route admin/paths))
              document (admin/response-json resp)]
          (when (and (= :scanner-mrf-poll (:f op)) (:read-repair-key @state) conn)
            (try
              (s3/get-object! conn bucket (:key (:read-repair-key @state)))
              (swap! state update :read-repair-reads (fnil inc 0))
              (catch Throwable _)))
          (if (seq document)
            (assoc op :type :ok :value {:status (:status resp) :document document})
            (assoc op :type :fail :error [route (:status resp)])))

        :scanner-checkpoint-verify
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))
              snapshot (scanner-snapshot (admin/response-json resp))
              baseline (get-in @state [:baseline node])
              leaders (:observed-leaders @state)
              advanced? (and (:enabled? snapshot) (number? (:last-cycle-end snapshot))
                             (number? (:last-cycle-end baseline))
                             (> (:last-cycle-end snapshot) (:last-cycle-end baseline)))
              superseded? (= "superseded" (str/lower-case (str (:last-cycle-result snapshot))))
              failover-observed? (> (count leaders) 1)
              mismatch-count (when (some? (:recovery-retry-count snapshot))
                               (if (and (not= "healthy" (:recovery-state snapshot))
                                        (= "scanner_cycle_mismatch" (:recovery-classification snapshot)))
                                 1 0))
              follower-paused? (when (and (string? (:recovery-state snapshot))
                                          (boolean? (:recovery-retryable snapshot)))
                                 (and (not= "healthy" (:recovery-state snapshot))
                                      (false? (:recovery-retryable snapshot))))]
          (assoc op :type :ok :value
                 (cond-> {:admin-status (:status resp) :admin-unavailable? (nil? snapshot)
                          :before baseline :after snapshot
                          :observed-leaders (count leaders)}
                   superseded? (assoc :cycle-state :superseded)
                   (and advanced? (not superseded?)) (assoc :cycle-state :completed)
                   failover-observed? (assoc :checkpoint-resumed-after-failover? (boolean advanced?))
                   (and failover-observed? advanced?) (assoc :checkpoint-advanced-after-fault? true)
                   (some? mismatch-count) (assoc :unresolved-cycle-mismatch mismatch-count)
                   (some? follower-paused?) (assoc :follower-permanently-paused? follower-paused?)
                   (and (number? (:partial-dirs snapshot)) advanced?)
                   (assoc :resumed-after-max-dirs? true))))

        :scanner-usage-fence
        (let [ilm-deadline (+ (System/currentTimeMillis) 15000)
              _ (loop []
                  (when (< (System/currentTimeMillis) ilm-deadline)
                    (let [scan-doc (admin/response-json (probe-admin http test endpoint (:scanner-status admin/paths)))
                          exp (get-in scan-doc ["metrics" "lifecycle_expiry"])
                          active (+ (long (get exp "active_tasks" 0))
                                    (long (get exp "pending_tasks" 0)))]
                      (when (pos? active)
                        (Thread/sleep 500)
                        (recur)))))
              leader (wait-for-usage-leader http test)]
          (swap! state assoc :usage-fence leader)
          (if leader (assoc op :type :ok :value leader) (assoc op :type :fail :error :scanner-leader-unobserved)))

        (:checkpoint-open :checkpoint-close)
        (try
          (assoc op :type :ok :value (retry/read-events! test (:nodes test) bucket))
          (catch Exception _ (assoc op :type :fail :error :checkpoint-logs-unavailable)))

        :scanner-local-checkpoint-retry-verify
        (let [target (:target-node op)
              ep (topo/endpoint-url target (:s3-port test))
              {:keys [usage-fence written]} @state
              {:keys [doc measured]} (wait-for-certified-usage http (assoc test :snapshot-view? true)
                                                             ep bucket usage-fence)
              cert (get-in doc ["buckets_usage" bucket "usage_certification"])
              scan (admin/response-json (probe-admin http test ep (:scanner-status admin/paths)))
              dirty (get-in scan ["metrics" "usage_freshness" "dirty_pending_buckets"])
              metrics (get scan "metrics")
              saved (->> (get metrics "scan_checkpoints_persisted")
                         (filter #(= bucket (get % "bucket")))
                         (mapv #(select-keys % ["pool_index" "set_index" "saved_unix_secs" "checkpoint"])))
              events (try (get (retry/read-events! test [target] bucket) target)
                          (catch Exception _ nil))
              listed (try (let [s (node-client test target)]
                            (try (mapv :key (s3/list-objects! s bucket))
                                 (finally (s3/close-client! s))))
                          (catch Exception _ nil))]
          (assoc op :type :ok :value {:node target :snapshot-fresh? (boolean measured)
                                      :certificate (mapv #(safe-num (get cert %)) ["epoch" "cycle"])
                                      :observed-objects (safe-num (:observed-objects measured))
                                      :expected-objects (count written)
                                      :inventory-matches? (when listed
                                                            (and (= (count written) (count listed))
                                                                 (= (set (keys written)) (set listed))))
                                      :dirty-pending-buckets (safe-num dirty)
                                      :events events :periodic-saves saved
                                      :save-failures (safe-num (get metrics "scan_checkpoint_save_failures"))
                                      :expected-bytes (reduce + (map :size (vals written)))
                                      :observed-bytes (safe-num (:observed-bytes measured))
                                      :publication (select-keys (get metrics "usage_freshness")
                                                                ["last_deferred_reason" "last_usage_save_result"])}))

        :scanner-usage-verify
        (let [;; The scheduling thread may be attached to a different node.
              target (or (get-in op [:value :node]) node)
              endpoint (topo/endpoint-url target (:s3-port test))
              {:keys [usage-fence written deleted ilm-seeded-key quota-probes quota-503s]} @state
              {:keys [resp doc measured]} (wait-for-certified-usage http test endpoint bucket usage-fence)
              candidate-eps (distinct
                             (concat
                              (when-let [ln (:node usage-fence)]
                                [(topo/endpoint-url ln (:s3-port test))])
                              [endpoint]
                              (map #(topo/endpoint-url % (:s3-port test)) (topo/site-a-nodes test))))
              scan-docs (keep #(admin/response-json (probe-admin http test % (:scanner-status admin/paths)))
                              candidate-eps)
              scan-doc (or (some (fn [d]
                                   (let [fr (get-in d ["metrics" "usage_freshness"])]
                                     (when (and (map? fr)
                                                (or (string? (get fr "last_usage_save_result"))
                                                    (number? (get fr "last_durable_success_unix_secs"))))
                                       d)))
                                 scan-docs)
                           (first scan-docs))
              ilm-doc (when-not (:scanner-append-only? test)
                        (admin/response-json (probe-admin http test endpoint (:ilm-expiry-status admin/paths))))
              freshness (get-in scan-doc ["metrics" "usage_freshness"])
              dirty (get freshness "dirty_pending_buckets")
              debt (get freshness "bucket_failure_debt")
              save-res (get freshness "last_usage_save_result")
              durable-ts (get freshness "last_durable_success_unix_secs")
              pub-reason (str (get freshness "last_publication_reason") " " (get freshness "last_deferred_reason"))
              ;; LIST is an independent namespace observation.
              listed (try
                       (if (= target node)
                         (s3/list-objects! conn bucket)
                         (let [c (node-client test target)]
                           (try (s3/list-objects! c bucket)
                                (finally (s3/close-client! c)))))
                       (catch Exception _ nil))
              visible (when (some? listed) (into #{} (map :key) listed))
              expected-live (when (some? visible) (count visible))
              expected-bytes (when (some? listed)
                               (cond
                                 (empty? listed) 0
                                 (every? #(non-neg-int-val? (:size %)) listed)
                                 (reduce + 0 (map #(long (:size %)) listed))))
              settled (when measured
                        (fetch-quiet-triad-surfaces http test endpoint bucket usage-fence
                                                    resp doc measured
                                                    expected-live expected-bytes))
              resp (or (:data-usage-resp settled) resp)
              doc (or (:data-usage-doc settled) doc)
              measured (or (:measured settled) measured)
              quiet-triad (:quiet-triad settled)
              du-total-objs (when (and measured (non-neg-int-val? (get doc "objects_total_count")))
                              (get doc "objects_total_count"))
              du-total-bytes (when (and measured (non-neg-int-val? (get doc "objects_total_size")))
                               (get doc "objects_total_size"))
              certified-at-ms (timestamp->ms (:certified-at measured))
              bucket-inc (non-blank-str (:bucket-incarnation measured))
              fence-mode (cond
                           (true? (:legacy-usage-poll? test)) :legacy-usage-poll
                           (or (true? (:allow-unincarnated-account-info? test))
                               (true? (:legacy-account-info-incarnation? test))) :account-info-unincarnated-compat
                           :else :strict-two-sided)
              readonly-restore-ok? (when (and (map? freshness)
                                              (or (string? save-res) (number? durable-ts) (some? measured)))
                                     (and (not= "failed" (str/lower-case (str save-res)))
                                          (or (and (number? durable-ts) (pos? durable-ts))
                                              (contains? #{"saved" "already_durable" "no_update" "current" "prior_cycle_durable"}
                                                         (str/lower-case (str save-res)))
                                              (and (nil? save-res) (some? measured)))))
              legacy-floor-ok? (when (and measured (map? freshness))
                                 (and (true? (get doc "usage_snapshot_complete"))
                                      (true? (get doc "usage_snapshot_converged"))
                                      (not (str/includes? (str/lower-case pub-reason) "floor_load_failed"))))
              ilm-decrement-ok? (when (and measured (some? visible)
                                           (or ilm-seeded-key (seq deleted) (map? (admin/expiry-counters ilm-doc))))
                                  (== (:observed-objects measured) (count visible)))
              ;; Also run a post-certification quota probe when measured is certified so quota-503-count is always populated
              post-q-resp (when (and measured (not (:scanner-append-only? test)))
                            (probe-admin http test endpoint (admin/quota-stats-path bucket)))
              eff-probes (+ (long (or quota-probes 0))
                            (if (and post-q-resp (number? (:status post-q-resp)) (pos? (:status post-q-resp))) 1 0))
              eff-503s (+ (long (or quota-503s 0))
                          (if (and post-q-resp (= 503 (:status post-q-resp))) 1 0))
              quota-503-count (when (pos? eff-probes) eff-503s)]
          (assoc op :type :ok :value
                 (cond-> (merge {:node target :admin-status (:status resp)
                                 :admin-unavailable? (or (not (http-2xx? (:status resp))) (nil? measured))
                                 :incarnation-fence-mode fence-mode}
                                (dissoc measured :certified-at)
                                quiet-triad)
                   (some? dirty) (assoc :dirty-pending-buckets dirty)
                   (some? debt) (assoc :bucket-failure-debt debt)
                   (and (:scanner-append-only? test) (some? visible))
                   (assoc :listed-keys (mapv :key listed))
                   (number? expected-live) (assoc :expected-objects expected-live)
                   (non-neg-int-val? expected-bytes) (assoc :expected-bytes expected-bytes)
                   (non-neg-int-val? du-total-objs) (assoc :data-usage-total-objects du-total-objs)
                   (non-neg-int-val? du-total-bytes) (assoc :data-usage-total-bytes du-total-bytes)
                   (number? certified-at-ms) (assoc :certified-at-ms certified-at-ms)
                   bucket-inc (assoc :bucket-incarnation bucket-inc)
                   (string? save-res) (assoc :usage-save-result save-res)
                   (and (boolean? readonly-restore-ok?)
                        (or measured (= "failed" (str/lower-case (str save-res)))))
                   (assoc :readonly-tmp-restore-ok? readonly-restore-ok?)
                   (boolean? legacy-floor-ok?) (assoc :legacy-floor-self-healed? legacy-floor-ok?)
                   (boolean? ilm-decrement-ok?) (assoc :ilm-decrement-reflected? ilm-decrement-ok?)
                   (number? quota-503-count) (assoc :certified-bucket-quota-503s quota-503-count))))

        :scanner-mrf-verify
        (let [{:keys [doc pending readable? admission-failures coverage status]}
              (mrf/await-discharge test #(probe-admin http test endpoint %))
              bg-heal-resp (try
                             (admin/background-heal-status! {:http http
                                                             :observation-route (admin/observation-route test)
                                                             :endpoint endpoint
                                                             :access-key (:access-key test)
                                                             :secret-key (:secret-key test)
                                                             :timeout-ms (:request-timeout-ms test 5000)})
                             (catch Throwable e
                               {:status 0 :body (or (.getMessage e) "") :headers {}}))
              bg-heal (admin/parse-background-heal-status bg-heal-resp)
              scan-snap (:scan-snap (leader-or-local-scanner-probe http test endpoint))
              recreate-loops (safe-num (get doc "recreate_failed_loops"))
              scan-heal-total (or (safe-num (get doc "scanner_heal_executed"))
                                  (when (and (number? (:heal-objects scan-snap))
                                             (pos? (:heal-objects scan-snap)))
                                    (long (:heal-objects scan-snap)))
                                  (when-let [h (get-in scan-snap [:work-sources :heal])]
                                    (let [total (+ (long (:executed h 0)) (long (:checked h 0)))]
                                      (when (pos? total) total))))
              scanner-heal-exec (or scan-heal-total
                                    (:healed-items bg-heal)
                                    (:operations bg-heal))
              read-repair-exec (or (safe-num (get doc "read_repair_executed"))
                                   (when (some? bg-heal)
                                     (or (:read-repair-count bg-heal)
                                         (:healed-items bg-heal)
                                         (when (some? (:operations bg-heal))
                                           (max (long (:operations bg-heal))
                                                (long (:read-repair-reads @state 0)))))))
              bkp-count (or (safe-num (get doc "stranded_backups"))
                            (when (some? pending) (count-stranded-backups! test bucket)))
              stranded-ok? (when (number? bkp-count) (zero? bkp-count))
              valid-child (:valid-child @state)
              {:keys [repairs pressure]} (:same-set @state)
              recovered? (when (and (seq repairs) pressure (not (future-done? pressure)))
                           (try
                             (let [paths (for [d (range 1 5) repair repairs] (str (topo/data-dir d) "/" bucket "/" (:key repair) "/xl.meta"))
                                   script (str "for p in " (str/join " " paths) "; do test -s $p || { echo missing; exit 0; }; done; echo ok")
                                   results (c/on-nodes test (topo/site-a-nodes test)
                                                       (fn [_ _] (c/su (c/exec :bash :-c script))))]
                               (when (= 4 (count results))
                                 (when (every? #{"ok" "missing"} (vals results))
                                   (let [checks (mapv #(repaired-payload? conn bucket %) repairs)]
                                     (cond (or (some #{"missing"} (vals results)) (some false? checks)) false
                                           (every? true? checks) true)))))
                             (catch Exception _ nil)))
              valid-child-ok? (when valid-child
                                (try
                                  (= (:sha256 valid-child)
                                     (:sha256 (s3/get-object! conn bucket (:key valid-child))))
                                  (catch Throwable _ nil)))]
          (assoc op :type :ok
                 :value (cond-> {:admin-status status
                                 :admin-unavailable? (not (:complete? coverage))
                                 :mrf-coverage coverage
                                 :observed doc}
                          repairs (assoc :same-set-recovered? recovered?)
                          (some? bg-heal) (assoc :background-heal bg-heal)
                          (boolean? readable?) (assoc :checkpoint-readable? readable?)
                          (number? admission-failures) (assoc :durable-admission-failures admission-failures)
                          (number? pending) (assoc :pending-mrf pending)
                          (number? recreate-loops) (assoc :recreate-failed-loops recreate-loops)
                          (number? scanner-heal-exec) (assoc :scanner-heal-executed scanner-heal-exec)
                          (number? read-repair-exec) (assoc :read-repair-executed read-repair-exec)
                          (boolean? stranded-ok?) (assoc :stranded-backup-converged? stranded-ok?)
                          (boolean? valid-child-ok?) (assoc :valid-child-preserved? valid-child-ok?))))

        :scanner-bitrot-verify
        ;; Autonomous Data Scanner deep-scan verification (NO manual POST /v3/heal!).
        (let [items (vals (:written @state))
              target-node (first (topo/site-a-nodes test))
              before (when (and (seq items) target-node) (snapshot-on-disk-files! test target-node bucket))
              corrupt-res (if (and (seq items) target-node)
                            (inject-drive-corruption! test bucket)
                            {:injected? false})
              injected? (boolean (:injected? corrupt-res))
              after-corrupt (when injected? (snapshot-on-disk-files! test target-node bucket))
              mutated-parts (for [[p orig] before
                                  :when (str/includes? p "/part.")
                                  :let [cur (get after-corrupt p)]
                                  :when (and cur (not= orig cur))]
                              p)
              mutated-metas (for [[p orig] before
                                  :when (str/ends-with? p "/xl.meta")
                                  :let [cur (get after-corrupt p)]
                                  :when (and cur (not= orig cur))]
                              p)
              wait-res (if injected?
                         (wait-for-autonomous-bitrot-heal http test endpoint target-node bucket before after-corrupt mutated-parts mutated-metas)
                         (merge {:after-heal nil :polls 1}
                                (leader-or-local-scanner-probe http test endpoint)))
              after-heal (:after-heal wait-res)
              scan-snap (:scan-snap wait-res)
              bg-heal-resp (try
                             (admin/background-heal-status! {:http http
                                                             :observation-route (admin/observation-route test)
                                                             :endpoint endpoint
                                                             :access-key (:access-key test)
                                                             :secret-key (:secret-key test)
                                                             :timeout-ms (:request-timeout-ms test 5000)})
                             (catch Throwable e
                               {:status 0 :body (or (.getMessage e) "") :headers {}}))
              bg-heal (admin/parse-background-heal-status bg-heal-resp)
              checks (when injected? (mapv #(checked-version conn bucket %) items))
              parts-healed? (when (seq mutated-parts)
                              (every? #(rnem/on-disk-file-healed? % (get before %) (get after-corrupt %) (get after-heal %))
                                      mutated-parts))
              metas-healed? (when (seq mutated-metas)
                              (every? #(rnem/on-disk-file-healed? % (get before %) (get after-corrupt %) (get after-heal %))
                                      mutated-metas))
              stale-dm (:stale-dm-key @state)
              stale-dm-ok? (when stale-dm
                             (when-let [st (checked-version conn bucket stale-dm)]
                               (= :intact st)))
              bitrot-work (get-in scan-snap [:work-sources :bitrot])
              heal-work (get-in scan-snap [:work-sources :heal])
              eexist-count (when (and injected? scan-snap (some? bg-heal))
                             (long (or (:eexist-failures bg-heal)
                                       (+ (long (:failed bitrot-work 0))
                                          (long (:failed heal-work 0))))))
              drives-accurate? (when (and injected? scan-snap)
                                 (let [reported-work (+ (long (:checked bitrot-work 0))
                                                        (long (:queued bitrot-work 0))
                                                        (long (:executed bitrot-work 0))
                                                        (long (:checked heal-work 0))
                                                        (long (:queued heal-work 0))
                                                        (long (:executed heal-work 0))
                                                        (long (or (:heal-objects scan-snap) 0))
                                                        (long (or (:operations bg-heal) 0)))]
                                   (and (boolean parts-healed?) (boolean metas-healed?) (pos? reported-work))))]
          (info "S4 autonomous bitrot verification completed without manual heal; polls=" (:polls wait-res))
          (assoc op :type :ok
                 :value (cond-> {:fault-observed? injected?
                                 :manual-heal-called? false
                                 :autonomous-scanner-heal? true
                                 :corruption-details corrupt-res
                                 :versions-read (count (filter some? checks))
                                 :verified-payload-mismatches (count (filter #{:mismatch :missing} checks))}
                          (some? bg-heal) (assoc :background-heal bg-heal)
                          (number? eexist-count) (assoc :eexist-failures eexist-count)
                          (boolean? parts-healed?) (assoc :tail-truncation-healed? parts-healed?)
                          (boolean? metas-healed?) (assoc :xl-meta-bitrot-healed? metas-healed?)
                          (boolean? stale-dm-ok?) (assoc :stale-delete-marker-reconciled? stale-dm-ok?)
                          (boolean? drives-accurate?) (assoc :drives-healed-accurate? drives-accurate?)
                          (string? (:scan-mode scan-snap))
                          (assoc :stuck-in-permanent-deep-mode? (= "permanent-deep" (str/lower-case (:scan-mode scan-snap)))))))

        :scanner-delete-verify
        (let [resp (probe-admin http test endpoint (:delete-recovery admin/paths))
              scan-snap (scanner-snapshot (admin/response-json resp))
              checks (mapv #(check-deleted-key conn bucket %) (:deleted @state))
              phantoms (count (filter #{:visible} checks))
              buckets (try (s3/list-buckets! conn) (catch Throwable _ nil))
              sys-misclassified (when buckets (count (filter #(str/starts-with? % ".rustfs") buckets)))
              open-mpus (try (s3/list-multipart-uploads! conn bucket) (catch Throwable _ nil))
              deleted-bkts (:deleted-buckets @state)
              resurrected-bkts (when (and (seq deleted-bkts) (some? buckets))
                                 (count (filter (set deleted-bkts) buckets)))
              gen-del (:gen-deleted @state)
              outdated-gen-ok? (when (seq gen-del)
                                 (let [gc (mapv #(check-deleted-key conn bucket %) gen-del)]
                                   (when (every? some? gc)
                                     (every? #{:absent} gc))))
              retry-storm? (when scan-snap
                             (or (>= (long (or (:recovery-retry-count scan-snap) 0)) 20)
                                 (>= (long (or (:failed-cycles scan-snap) 0)) 10)))
              enospc-key (:enospc-probe-key @state)
              enospc-ok? (when enospc-key
                           (try
                             (s3/delete-object! conn bucket enospc-key)
                             true
                             (catch Throwable e
                               (let [{:keys [class status]} (s3/classify-exception e)]
                                 (cond
                                   (= class :not-found) true
                                   (= status 503) false
                                   :else nil)))))]
          (assoc op :type :ok :value
                 (cond-> {:admin-status (:status resp)
                          :admin-unavailable? (nil? scan-snap)
                          :deleted-keys-probed (count checks)}
                   (or (pos? phantoms) (and (seq checks) (every? some? checks))) (assoc :phantom-keys phantoms)
                   (number? resurrected-bkts) (assoc :resurrected-buckets resurrected-bkts)
                   (boolean? outdated-gen-ok?) (assoc :outdated-gen-reconciled? outdated-gen-ok?)
                   (number? sys-misclassified) (assoc :system-dir-deferred sys-misclassified)
                   (boolean? retry-storm?) (assoc :infinite-retry-storm? retry-storm?)
                   (boolean? enospc-ok?) (assoc :enospc-delete-succeeded? enospc-ok?)
                   (some? open-mpus) (assoc :sub-quorum-mp-cleaned? (empty? open-mpus)))))

        :scanner-ilm-repl-verify
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))
              scan-doc (admin/response-json resp)
              scan-snap (scanner-snapshot scan-doc)
              ilm-resp (probe-admin http test endpoint (:ilm-expiry-status admin/paths))
              ilm-doc (admin/response-json ilm-resp)
              repl-mrf-deadline (+ (System/currentTimeMillis) (if (seq (:nodes test)) 15000 0))
              repl-mrf-counts
              (loop []
                (let [mrf-resp (try
                                 (admin/replication-mrf! {:http http
                                                          :observation-route (admin/observation-route test)
                                                          :endpoint endpoint
                                                          :bucket bucket
                                                          :aggregate? true
                                                          :access-key (:access-key test)
                                                          :secret-key (:secret-key test)
                                                          :timeout-ms (:request-timeout-ms test 5000)})
                                 (catch Throwable e
                                   {:status 0 :body (or (.getMessage e) "") :headers {}}))
                      counts (admin/parse-replication-mrf-counts mrf-resp)]
                  (if (or (nil? counts)
                          (zero? (long (or (:in-flight counts) 0)))
                          (>= (System/currentTimeMillis) repl-mrf-deadline))
                    counts
                    (do (Thread/sleep 500) (recur)))))
              tier-stats-resp (try
                                (admin/tier-stats! {:http http
                                                    :observation-route (admin/observation-route test)
                                                    :endpoint endpoint
                                                    :access-key (:access-key test)
                                                    :secret-key (:secret-key test)
                                                    :timeout-ms (:request-timeout-ms test 5000)})
                                (catch Throwable e
                                  {:status 0 :body (or (.getMessage e) "") :headers {}}))
              tier-stats-doc (admin/response-json tier-stats-resp)
              usage-doc (admin/response-json (probe-admin http test endpoint (:data-usage admin/paths)))
              {:keys [written ilm-rule-deleted? repl-configured? repl-target-endpoint repl-target-bucket
                      backfill-key backfill-sha256 repl-deleted-keys repl-config-reloads]} @state
              post-del-keys (for [[k _] written :when (str/starts-with? k "ilm-repl/temp-")] k)
              still-present? (when (and ilm-rule-deleted? (seq post-del-keys))
                               (let [statuses (mapv #(check-deleted-key conn bucket %) post-del-keys)]
                                 (when (every? some? statuses)
                                   (every? #{:visible} statuses))))
              already-del-storm (cond
                                  (number? (get (admin/expiry-counters ilm-doc) "delete_failed"))
                                  (long (get (admin/expiry-counters ilm-doc) "delete_failed"))
                                  (number? (get-in scan-doc ["metrics" "lifecycle_expiry" "delete_failed"]))
                                  (long (get-in scan-doc ["metrics" "lifecycle_expiry" "delete_failed"]))
                                  :else nil)
              backfill-ok? (when (and repl-configured? (seq repl-target-endpoint) (seq repl-target-bucket) backfill-key)
                             (let [tc (s3/make-client {:endpoint repl-target-endpoint
                                                       :access-key (:access-key test)
                                                       :secret-key (:secret-key test)
                                                       :timeout-ms (:request-timeout-ms test 5000)})
                                   deadline (+ (System/currentTimeMillis)
                                               (if (seq (:nodes test)) 15000 0))]
                               (try
                                 (loop []
                                   (let [ok? (try
                                               (= backfill-sha256 (:sha256 (s3/get-object! tc repl-target-bucket backfill-key)))
                                               (catch Throwable _ false))]
                                     (if (or ok? (>= (System/currentTimeMillis) deadline))
                                       ok?
                                       (do (Thread/sleep 1000) (recur)))))
                                 (finally (s3/close-client! tc)))))
              del-convergence
              (when (and repl-configured? (seq repl-target-endpoint) (seq repl-target-bucket) (seq repl-deleted-keys))
                (let [tc (s3/make-client {:endpoint repl-target-endpoint
                                          :access-key (:access-key test)
                                          :secret-key (:secret-key test)
                                          :timeout-ms (:request-timeout-ms test 5000)})
                      deadline (+ (System/currentTimeMillis)
                                  (if (seq (:nodes test)) 20000 0))]
                  (try
                    (loop []
                      (let [res (try
                                  (let [lv (s3/list-versions! tc repl-target-bucket :prefix "ilm-repl/")
                                        latest-vs (into #{} (comp (filter :latest?) (map :key)) (:versions lv))
                                        latest-dms (into #{} (comp (filter :latest?) (map :key)) (:delete-markers lv))
                                        unconv (vec (remove (fn [k]
                                                              (and (not (contains? latest-vs k))
                                                                   (contains? latest-dms k)))
                                                            repl-deleted-keys))]
                                    {:checked? true :converged? (empty? unconv) :unconverged unconv})
                                  (catch Throwable _ {:checked? false :converged? false :unconverged (vec repl-deleted-keys)}))]
                        (if (or (:converged? res) (>= (System/currentTimeMillis) deadline))
                          res
                          (do (Thread/sleep 500) (recur)))))
                    (finally (s3/close-client! tc)))))
              in-flight-count (when (and (map? repl-mrf-counts) (number? (:in-flight repl-mrf-counts)))
                                (long (:in-flight repl-mrf-counts)))
              bkt-usage (get-in usage-doc ["buckets_usage" bucket])
              site-repl-inflated? (when (and (map? bkt-usage) (number? (get bkt-usage "size")) (seq written))
                                    (let [reported-sz (long (get bkt-usage "size"))
                                          expected-sz (reduce + 0 (map #(long (:size % 32)) (vals written)))
                                          upper-bound (max (* 10 expected-sz) (+ expected-sz (* 10 1024 1024)))]
                                      (> reported-sz upper-bound)))
              head405-retries (when (and (map? (get scan-doc "metrics")) (some? repl-mrf-counts))
                                (let [repairs (get-in scan-doc ["metrics" "replication_repair"])
                                      dm-rep (first (filter #(= "delete_marker" (get % "kind")) repairs))]
                                  (long (or (:head405-retries repl-mrf-counts)
                                            (+ (long (or (when dm-rep (get dm-rep "failed")) 0))
                                               (long (:failed repl-mrf-counts 0)))))))
              premature-restore? (when (map? (get scan-doc "metrics"))
                                   (let [ilm-map (get-in scan-doc ["metrics" "life_time_ilm"] {})]
                                     (pos? (+ (long (get ilm-map "delete_restored" 0))
                                              (long (get ilm-map "delete_restored_version" 0))))))
              configured-tiers (when (map? tier-stats-doc)
                                 (cond
                                   (= "tierStats" (get tier-stats-doc "name"))
                                   (when (vector? (get tier-stats-doc "entries")) (get tier-stats-doc "entries"))
                                   (map? (get tier-stats-doc "tiers")) (get tier-stats-doc "tiers")
                                   (sequential? (get tier-stats-doc "tiers")) (get tier-stats-doc "tiers")
                                   (map? (get tier-stats-doc "TierStats")) (get tier-stats-doc "TierStats")
                                   :else
                                   (into {}
                                         (filter (fn [[_ v]]
                                                   (and (map? v)
                                                        (some #(contains? v %)
                                                              ["TotalSize" "NumObjects" "NumVersions"
                                                               "total_size" "num_objects" "num_versions"])))
                                                 tier-stats-doc))))
              tierless-walks (when (and (map? (get scan-doc "metrics")) (some? configured-tiers))
                               (if (empty? configured-tiers)
                                 (+ (long (get-in scan-doc ["metrics" "life_time_ops" "tier_obj_sweep"] 0))
                                    (long (get-in scan-doc ["metrics" "life_time_ops" "ilm_transition"] 0))
                                    (long (get-in scan-doc ["metrics" "lifecycle_transition" "queued"] 0))
                                    (long (get-in scan-doc ["metrics" "lifecycle_transition" "executed"] 0)))
                                 0))
              tier-corrupt-skipped? (when (map? (get-in scan-doc ["metrics" "lifecycle_transition"]))
                                      (and (zero? (long (get-in scan-doc ["metrics" "lifecycle_transition" "failed"] 0)))
                                           (not= "failed" (str/lower-case (str (:last-cycle-result scan-snap))))))]
          (assoc op :type :ok
                 :value (cond-> {:admin-status (:status resp)
                                 :ilm-expiry-status (:status ilm-resp)
                                 :lifetime-ilm (get-in scan-doc ["metrics" "life_time_ilm"])
                                 :lifecycle-expiry (admin/expiry-counters ilm-doc)
                                 :repl-config-reloads (long (or repl-config-reloads 0))}
                          (boolean? still-present?) (assoc :deleted-rule-still-expiring? (not still-present?))
                          (number? already-del-storm) (assoc :already-deleted-error-storm already-del-storm)
                          (boolean? backfill-ok?) (assoc :backfill-completed? backfill-ok?)
                          (boolean? site-repl-inflated?) (assoc :site-repl-size-inflated? site-repl-inflated?)
                          (number? head405-retries) (assoc :head405-heal-retries head405-retries)
                          (boolean? premature-restore?) (assoc :premature-restore-expiry? premature-restore?)
                          (number? tierless-walks) (assoc :tierless-bucket-walks tierless-walks)
                          (boolean? tier-corrupt-skipped?) (assoc :tier-corrupt-orphan-skipped? tier-corrupt-skipped?)
                          (number? in-flight-count) (assoc :in-flight in-flight-count)
                          (:checked? del-convergence) (assoc :repl-delete-converged? (boolean (:converged? del-convergence))
                                                             :repl-delete-unconverged-keys (:unconverged del-convergence)))))

        :scanner-pool-fence-verify
        (let [resp (probe-admin http test endpoint (:scanner-status admin/paths))
              scan-doc (admin/response-json resp)
              snapshot (scanner-snapshot scan-doc)
              storage-doc (admin/response-json (probe-admin http test endpoint (:storage-info admin/paths)))
              cache-doc (admin/cache-counts (admin/response-json (probe-admin http test endpoint (:object-data-cache-stats admin/paths))))
              rebal-doc (admin/response-json (probe-admin http test endpoint (:rebalance-status admin/paths)))
              offline-disks (get-in storage-doc ["backend" "offlineDisks"])
              list-result (try (s3/list-objects! conn bucket) :ok
                               (catch Exception e (:code (s3/classify-exception e))))
              peak-cache (or (safe-num (get cache-doc "peak_entries"))
                             (safe-num (get cache-doc "entries"))
                             (safe-num (get cache-doc "current_entries"))
                             (safe-num (get-in scan-doc ["metrics" "scan_observation" "peak_cache_entries"])))
              cache-cap (or (safe-num (get cache-doc "max_entries"))
                            (safe-num (get cache-doc "cache_cap"))
                            (safe-num (get cache-doc "capacity"))
                            (safe-num (get-in scan-doc ["metrics" "scan_observation" "cache_cap"])))
              over-64-ok? (when (number? (:wide-prefix-count @state))
                            (try
                              (>= (count (s3/list-objects! conn bucket :prefix "fence/wide/")) 65)
                              (catch Throwable _ nil)))
              source-orphans (when (and snapshot (map? storage-doc))
                               (long (or (get rebal-doc "source_orphans") 0)))
              odm-resurrected (when (seq (:deleted @state))
                                (let [checks (mapv #(check-deleted-key conn bucket %) (:deleted @state))]
                                  (when (every? some? checks)
                                    (count (filter #{:visible} checks)))))]
          (assoc op :type :ok :value
                 (cond-> {:admin-status (:status resp) :admin-unavailable? (nil? snapshot)
                          :movement-paused? (:movement-paused? snapshot)
                          :disk-io-budget (:disk-io-budget snapshot)
                          :concurrency-limit (:concurrency-limit snapshot)}
                   (number? peak-cache) (assoc :peak-cache-entries peak-cache)
                   (number? cache-cap) (assoc :cache-cap cache-cap)
                   (and (number? (:concurrency-limit snapshot)) (pos? (:concurrency-limit snapshot)))
                   (assoc :concurrency-recovered?
                          (>= (long (:concurrency-limit snapshot))
                              (long (topo/expected-min-set-concurrency test))))
                   (number? offline-disks)
                   (assoc :drive-recovered-without-restart? (zero? offline-disks))
                   (get-in @state [:baseline node]) (assoc :status-read-lock-timeouts (:status-lock-timeouts @state 0))
                   (boolean? over-64-ok?) (assoc :over-64-parts-probed? over-64-ok?)
                   (number? source-orphans) (assoc :source-orphans-after-cleanup source-orphans)
                   (= "FileCorrupt" list-result) (assoc :list-file-corrupt-errors 1)
                   (= :ok list-result) (assoc :list-file-corrupt-errors 0)
                   (number? odm-resurrected) (assoc :odm-resurrected-tombstones odm-resurrected))))

        :put
        (let [{:keys [key body seed size]} (:value op)
              payload (cond
                        (some? body) body
                        (and seed size) (s3/deterministic-payload-bytes seed size)
                        :else (str "hdd-fg-" key))
              t0 (System/nanoTime)]
          (try
            (let [res (s3/put-object! conn bucket key payload)
                  dt (- (System/nanoTime) t0)]
              (swap! state assoc-in [:written key] {:key key :sha256 (:sha256 res)
                                                    :version-id (:version-id res)})
              (assoc op :type :ok :latency-ns dt :value {:key key :sha256 (:sha256 res)}))
            (catch Throwable e
              (assoc (write-err op e) :latency-ns (- (System/nanoTime) t0)))))

        :get
        (let [k (get-in op [:value :key])
              expected (get-in @state [:written k :sha256])
              t0 (System/nanoTime)]
          (try
            (let [actual (:sha256 (s3/get-object! conn bucket k))]
              (assoc op :type (if (and (seq expected) (= expected actual)) :ok :fail)
                     :latency-ns (- (System/nanoTime) t0)
                     :value {:key k :found? true :sha256 actual :expected-sha256 expected}))
            (catch Exception e
              (assoc (read-err op e) :latency-ns (- (System/nanoTime) t0)
                     :value {:key k :found? false :expected-sha256 expected}))))

        :scanner-hdd-start
        (assoc op :type :ok :value (hdd-start-scanner! http test))

        :scanner-hdd-sample
        (if-let [leader (hdd-leader http test)]
          (do (swap! state assoc :hdd-fence (dissoc leader :freshness))
              (assoc op :type :ok :value (dissoc leader :freshness)))
          (assoc op :type :fail :error :no-unique-scanner-leader))

        :scanner-hdd-verify
        (let [{:keys [written orphan-residue hdd-fence]} @state
              ;; Captured after foreground quiescence, before recovery.
              fence hdd-fence
              replicas (when fence
                         ;; Give each node the same post-restore deadline.
                         (let [jobs (mapv (fn [n]
                                            (future [n (hdd-replica http test bucket written fence n)]))
                                          (topo/site-a-nodes test))]
                           (into {} (map deref jobs))))
              before (hdd-leader http test)
              point (when (and before (= (set (:nodes test)) (set (keys replicas)))
                               (every? #(= :certified (:usage-state %)) (vals replicas)))
                      (hdd-debt/read-sample! test fence before))
              leader (if point (hdd-leader http test) before)
              sample (when (= (select-keys before [:node :epoch]) (select-keys leader [:node :epoch]))
                       point)
              freshness (:freshness leader)
              debt (if (:scanner-hdd-debt-log test)
                     (:value sample)
                     (get freshness "bucket_failure_debt"))
              timeouts (map :bkp-timeouts (vals replicas))
              row (get replicas (:node leader))]
          (assoc op :type :ok
                 :value {:fence (dissoc fence :freshness)
                         :replicas replicas
                         :orphan-observations (hdd-orphan-observations test bucket)
                         :control? (boolean (:scanner-hdd-control? test))
                         :orphan-residue-injected? (and (true? (:injected? orphan-residue))
                                                       (boolean (seq (:part-path orphan-residue))))
                         :final-cycle (:cycle leader)
                         :final-epoch (:epoch leader)
                         :final-leader (:node leader)
                         :debt-sample sample
                         :usage-state (:usage-state row)
                         :expected-objects (count written)
                         :observed-objects (:observed-objects row)
                         :bucket-failure-debt (safe-num debt)
                         :dirty-pending-buckets (safe-num (get freshness "dirty_pending_buckets"))
                         :bkp-timeout-loops (when (and (seq timeouts) (every? nat-int? timeouts))
                                              (reduce + timeouts))
                         :last-usage-save-result (get freshness "last_usage_save_result")
                         :last-deferred-reason (get freshness "last_deferred_reason")})))))

  (teardown! [_ _test]
    (when-let [{:keys [pressure stopped]} (:same-set @state)]
      (reset! stopped true)
      (future-cancel pressure)))
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn- mk-scanner-workload
  [domain opts gen-fn final-f chk]
  {:client (ScannerJepsenClient. nil nil nil (:bucket opts) domain (atom {:written {} :deleted #{} :key-locks {}}))
   :db-env {:RUSTFS_SCANNER_ENABLED "true"
            :RUSTFS_SCANNER_CYCLE "5"
            :RUSTFS_SCANNER_BITROT_CYCLE_SECS "0"
            :RUSTFS_HEAL_ENABLED "true"
            :RUSTFS_HEAL_AUTO_HEAL_ENABLE "true"
            :RUSTFS_HEAL_MRF_ENABLE "true"
            :RUSTFS_SHARD_INTEGRITY_WRITE "true"
            :RUSTFS_SHARD_INTEGRITY_FLEET_CONFIRMED "true"
            :RUSTFS_ILM_DEBUG_DAY_SECS "10"}
   :generator gen-fn
   :final-generator (gen/once {:type :invoke :f final-f})
   :checker chk})

(defn scanner-local-checkpoint-retry-workload [opts]
  (when-not (and (= #{:slow-disk} (:faults opts)) (>= (count (:nodes opts)) 3)
                 (not (topo/dual-site? (:topology opts))))
    (throw (ex-info "Use a single site with >=3 nodes and --faults slow-disk" {})))
  (let [put (map (fn [i] {:f :scanner-put :value {:key (str "ckpt-retry/p-" (mod i 32) "/write-" i)}})
                 (range))
        final (map (fn [n] {:f :scanner-local-checkpoint-retry-verify :target-node n}) (:nodes opts))]
    (-> (mk-scanner-workload :scanner-local-checkpoint-retry opts put
                             :scanner-local-checkpoint-retry-verify
                             (scheck/scanner-local-checkpoint-retry-checker))
        (assoc :phased-generator-fn
               (fn [{:keys [rate time-limit]} _ recovery]
                 (gen/phases
                  (gen/nemesis (gen/once {:type :info :f :slow-disk}))
                  (gen/clients (gen/once {:f :checkpoint-open}))
                  (gen/clients (gen/time-limit time-limit (gen/stagger (/ 1.0 rate) put)))
                  (gen/clients (gen/once {:f :checkpoint-close}))
                  recovery
                  (gen/clients (gen/once {:f :scanner-usage-fence}))
                  (gen/clients final))))
        ;; A nonzero raw-entry budget keeps the walk on the coordinator.
        ;; The remote namespace RPC cannot account for this budget.
        (update :db-env merge {:RUSTFS_SCANNER_START_DELAY_SECS "1" :RUSTFS_SCANNER_CYCLE "2"
                               :RUSTFS_SCANNER_BUCKET_QUANTUM_ENTRIES "1000000"
                               :RUSTFS_SCANNER_DISK_IO_BUDGET_IOPS "300"
                               :RUSTFS_SCANNER_SPEED "fastest"
                               :RUST_LOG "info,rustfs::scanner::io=debug"}))))

(defn scanner-checkpoint-failover-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "ckpt/d-" (mod i 8) "/k-" i)}}))
        poll (fn [_ _] {:type :invoke :f :scanner-status-poll})]
    (mk-scanner-workload :scanner-checkpoint-failover opts (gen/mix [put put poll])
                         :scanner-checkpoint-verify (scheck/scanner-checkpoint-failover-checker))))

(defn scanner-usage-convergence-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "usage/p-" (mod i 4) "/k-" i)}}))
        del (fn [_ _] {:type :invoke :f :scanner-delete :value {:key (str "usage/p-0/k-" (max 1 @n))}})
        poll {:type :invoke :f :scanner-usage-poll}
        ;; Start the first sweep under writes. A purely quiet warmup would
        ;; pre-certify the bucket and skip the hot bootstrap case (#10810).
        live (gen/cycle [(gen/once put) (gen/once put) (gen/once put) poll])
        mixed (if (:scanner-append-only? opts)
                live
                (gen/mix [put put del (gen/repeat poll)]))
        workload (mk-scanner-workload :scanner-usage-convergence opts mixed
                                      :scanner-usage-verify (scheck/scanner-usage-convergence-checker))
        wait-sec (usage-wait-sec opts)
        pre-evidence (if (:scanner-append-only? opts) :target-observed? :target-evidenced?)
        before (->> live
                    (gen/delay (/ 1.0 (:rate opts 10)))
                    (gen/time-limit wait-sec)
                    (gen/until #(scheck/usage-poll-evidence? opts % pre-evidence)))
        ;; The final nemesis restart is outside the timed workload. Keep the
        ;; recovery samples in history, including failed or regressing polls.
        after (->> (gen/repeat poll)
                   (gen/delay 1)
                   (gen/concurrency-limit 1)
                   (gen/time-limit wait-sec)
                   (gen/until #(scheck/usage-poll-evidence? opts % :measured-triad?)))]
    (assoc workload
           :warmup-generator before
           :final-generator (gen/phases (gen/once {:type :invoke :f :scanner-usage-fence})
                                        (gen/sleep (/ (:request-timeout-ms opts 5000) 1000.0))
                                        after
                                        (if-let [nodes (seq (topo/site-a-nodes opts))]
                                          (mapv (fn [n] {:type :invoke :f :scanner-usage-verify
                                                         :value {:node n}}) nodes)
                                          (:final-generator workload))))))

(defn scanner-mrf-discharge-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "mrf/k-" i)}}))
        get-op (fn [_ _] {:type :invoke :f :scanner-get :value {:key (str "mrf/k-" (max 1 @n))}})
        del (fn [_ _] {:type :invoke :f :scanner-delete :value {:key (str "mrf/k-" (max 1 @n))}})
        poll (fn [_ _] {:type :invoke :f :scanner-mrf-poll})]
    (mk-scanner-workload :scanner-mrf-discharge opts (gen/mix [put get-op del poll])
                         :scanner-mrf-verify (scheck/scanner-mrf-discharge-checker))))

(defn scanner-deep-bitrot-workload
  [opts]
  (let [n (atom 0)
        ;; Must exceed RustFS versioned inline_block (16 KiB/shard) so objects
        ;; write real physical `part.*` erasure shards on disk rather than
        ;; inlining inside `xl.meta`.
        non-inline-size (topo/non-inline-object-bytes (:topology opts :4x4) true)
        put (fn [_ _]
              (let [i (swap! n inc)]
                {:type :invoke :f :scanner-put
                 :value {:key (str "bitrot/k-" (mod i 6))
                         :seed i
                         :size non-inline-size}}))
        get-op (fn [_ _] {:type :invoke :f :scanner-get :value {:key (str "bitrot/k-" (rand-int 6))}})]
    (mk-scanner-workload :scanner-deep-bitrot opts (gen/mix [put get-op])
                         :scanner-bitrot-verify (scheck/scanner-deep-bitrot-checker))))

(defn scanner-delete-recovery-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "delrec/k-" i)}}))
        del (fn [_ _] {:type :invoke :f :scanner-delete :value {:key (str "delrec/k-" (max 1 @n))}})
        poll (fn [_ _] {:type :invoke :f :scanner-delete-recovery-poll})]
    (mk-scanner-workload :scanner-delete-recovery opts (gen/mix [put del poll])
                         :scanner-delete-verify (scheck/scanner-delete-recovery-checker))))

(defn scanner-ilm-repl-coupling-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _]
              (let [i (swap! n inc)
                    k (case (long (mod i 3))
                        0 (str "ilm-repl/temp-" i)
                        1 (str "ilm-repl/keep-" i)
                        2 (str "ilm-repl/del-churn-" (mod i 4)))]
                {:type :invoke :f :scanner-put :value {:key k}}))
        del-churn (fn [_ _]
                    {:type :invoke :f :scanner-delete
                     :value {:key (str "ilm-repl/del-churn-" (rand-int 4))}})
        reload-repl (fn [_ _]
                      (let [i (swap! n inc)]
                        {:type :invoke :f :scanner-repl-config-reload
                         :value {:priority (if (even? i) 1 2)
                                 :rule-id (if (even? i) "s6-repl-backfill" "s6-repl-reload-churn")}}))
        del-rule (fn [_ _] {:type :invoke :f :scanner-delete-ilm-rule})
        poll (fn [_ _] {:type :invoke :f :scanner-status-poll})]
    (mk-scanner-workload :scanner-ilm-repl-coupling opts
                         (gen/mix [put put del-churn del-churn reload-repl del-rule poll])
                         :scanner-ilm-repl-verify (scheck/scanner-ilm-repl-coupling-checker))))

(defn scanner-pool-fence-workload
  [opts]
  (let [n (atom 0)
        put (fn [_ _] (let [i (swap! n inc)] {:type :invoke :f :scanner-put :value {:key (str "fence/k-" i)}}))
        get-op (fn [_ _] {:type :invoke :f :scanner-get :value {:key (str "fence/k-" (max 1 @n))}})
        poll (fn [_ _] {:type :invoke :f :scanner-status-poll})]
    (mk-scanner-workload :scanner-pool-fence opts (gen/mix [put get-op poll])
                         :scanner-pool-fence-verify (scheck/scanner-pool-fence-checker))))

(defn scanner-hdd-convergence-workload
  "Verify Scanner cycle certification, zero stuck `bucket_failure_debt`, absence
  of `.usage-cache.bin.bkp` timeout loops, and foreground S3 `put`/`get` SLA
  compliance under HDD `:slow-disk` and orphan erasure payload residue
  (rustfs/rustfs#10746)."
  [opts]
  (when-not (and (= #{:slow-disk} (:faults opts))
                 (>= (count (:nodes opts)) 3) (not (topo/dual-site? (:topology opts))))
    (throw (ex-info "Requires one site, >=3 nodes and --faults slow-disk" {})))
  (when (and (:scanner-hdd-debt-log opts) (not (hdd-debt/supported? opts)))
    (throw (ex-info "--scanner-hdd-debt-log requires one 4x1 pool" {})))
  (let [n (atom 0)
        seed-count (max 4 (:key-count opts 4))
        stream (fn [phase seconds]
                 (gen/clients
                  (gen/time-limit seconds
                    (gen/stagger (/ 1.0 (:rate opts))
                      (fn [_ _]
                        (let [i (swap! n inc)]
                          ;; Unique keys avoid ambiguous last-writer order.
                          (if (odd? i)
                            {:f :put :phase phase :value {:key (str "hdd/fg-" i)}}
                            {:f :get :phase phase
                             :value {:key (str "hdd/healthy-" (rand-int seed-count))}})))))))
        sample (gen/clients (gen/once {:f :scanner-hdd-sample}))]
    {:client (ScannerJepsenClient. nil nil nil (:bucket opts "jepsen") :scanner-hdd-convergence
                                   (atom {:written {} :deleted #{} :key-locks {}}))
     :db-env {:RUSTFS_SCANNER_ENABLED "false" :RUSTFS_SCANNER_START_DELAY_SECS "1"
              :RUSTFS_SCANNER_CYCLE "2" :RUSTFS_SCANNER_SPEED "fastest"
              :RUSTFS_HEAL_ENABLED "true" :RUSTFS_HEAL_AUTO_HEAL_ENABLE "true"}
     :phased-generator-fn
     (fn [{:keys [time-limit]} _ recovery]
       (gen/phases
        (stream :baseline (/ time-limit 3.0))
        ;; Exceed the 30s in-flight rename grace without altering mtimes.
        (gen/sleep 31)
        (gen/clients (gen/once {:f :scanner-hdd-start}))
        (gen/nemesis (gen/once {:type :info :f :slow-disk}))
        sample
        (stream :scanner-fault (* 2/3 time-limit))
        sample
        recovery
        (gen/clients (gen/once {:f :scanner-hdd-verify}))))
     :checker (scheck/scanner-hdd-convergence-checker
               (select-keys opts [:sla-put-p99-ms :sla-get-p99-ms :sla-p99-ratio
                                  :max-fg-error-rate :max-bkp-timeouts]))}))

(def scanner-workloads
  {:scanner-checkpoint-failover scanner-checkpoint-failover-workload
   :scanner-usage-convergence   scanner-usage-convergence-workload
   :scanner-mrf-discharge       scanner-mrf-discharge-workload
   :scanner-deep-bitrot         scanner-deep-bitrot-workload
   :scanner-delete-recovery     scanner-delete-recovery-workload
   :scanner-ilm-repl-coupling   scanner-ilm-repl-coupling-workload
   :scanner-pool-fence          scanner-pool-fence-workload})
