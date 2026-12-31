(ns rustfs.jepsen.scanner-all-in-one
  "Two comprehensive live RustFS Data Scanner workloads and their invariant checker:
    1. `:scanner-all-responsibilities`
       Sets up 5 dedicated buckets (`bkt-usage-ilm`, `bkt-bucket-repl`,
       `bkt-site-repl`, `bkt-bitrot-heal`, `bkt-fg-traffic`), auto-bootstraps
       Site A <-> Site B site replication on `:dual-3x2`, exercises all 6
       `ScannerWorkSource` duties concurrently under chaos + foreground traffic,
       and validates INV-1 through INV-8 via `scanner-all-responsibilities-checker`.
    2. `:scanner-foreground-sla`
       4-phase foreground performance isolation test:
         Phase 1 `:baseline`       (scanner disabled)
         Phase 2 `:scanner-active` (all 6 duties enabled with seeded debt, default speed)
         Phase 3 `:scanner-fault`  (active scanner + injected storage/bitrot faults)
         Phase 4 `:recovery`       (post-heal SLA and scanner concurrency recovery)
       Dynamically reconfigures the cluster in-place via
       `db/reconfigure-and-restart-cluster!` and validates via
       `sla-checker/foreground-sla-checker`."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.metrics :as metrics]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.sla-checker :as sla]
            [rustfs.jepsen.topology :as topo])
  (:import [java.time Instant]
           [java.time.temporal ChronoUnit]))

(def all-six-scanner-env
  "Production-realistic RustFS environment enabling all 6 Data Scanner
  responsibilities with default foreground-protective pacing."
  {:RUSTFS_SCANNER_ENABLED "true"
   :RUSTFS_SCANNER_CYCLE "5"
   :RUSTFS_SCANNER_SPEED "default"
   :RUSTFS_SCANNER_BITROT_CYCLE_SECS "0"
   :RUSTFS_HEAL_ENABLED "true"
   :RUSTFS_HEAL_AUTO_HEAL_ENABLE "true"
   :RUSTFS_HEAL_MRF_ENABLE "true"
   :RUSTFS_SHARD_INTEGRITY_WRITE "true"
   :RUSTFS_SHARD_INTEGRITY_FLEET_CONFIRMED "true"
   :RUSTFS_ILM_DEBUG_DAY_SECS "10"})

(def scanner-disabled-env
  "Baseline environment with Data Scanner and auto-heal disabled for Phase 1
  foreground baseline measurement."
  {:RUSTFS_SCANNER_ENABLED "false"
   :RUSTFS_HEAL_AUTO_HEAL_ENABLE "false"})

(def all-in-one-buckets
  {:usage-ilm   "bkt-usage-ilm"
   :bucket-repl "bkt-bucket-repl"
   :site-repl   "bkt-site-repl"
   :bitrot-heal "bkt-bitrot-heal"
   :fg-traffic  "bkt-fg-traffic"
   :cold-tier   "bkt-cold-tier"
   :repl-target "bkt-bucket-repl-replica"})

;; ---------------------------------------------------------------------------
;; Shared Client Helpers
;; ---------------------------------------------------------------------------

(defn- make-node-s3
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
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

(defn- timed-op
  "Execute `f` measuring precise monotonic latency in nanoseconds and attaching
  `:latency-ns` to the returned Jepsen completion op."
  [op f]
  (let [t0 (System/nanoTime)
        res (f)
        dt (- (System/nanoTime) t0)]
    (assoc res :latency-ns dt)))

(defn- observe-sha256
  [conn bucket key & {:keys [version-id]}]
  (try
    (let [res (s3/get-object! conn bucket key :version-id version-id)]
      {:found? true :sha256 (:sha256 res) :version-id (:version-id res)
       :storage-class (:storage-class res)})
    (catch Throwable e
      (let [{:keys [class status code message]} (s3/classify-exception e)]
        (if (= :not-found class)
          {:found? false}
          {:found? :error
           :error (or message (.getMessage e))
           :class class
           :status status
           :code code})))))

(defn- peer-endpoint-for
  "Resolve the Site B (or configured peer) endpoint for cross-site replication and tiering."
  [test fallback-ep]
  (let [site-b (topo/site-b-nodes test)]
    (or (when (seq site-b) (topo/endpoint-url (first site-b) (:s3-port test 9000)))
        (:site-peer-endpoint test)
        (:replication-target-endpoint test)
        fallback-ep)))

(defn- bootstrap-site-replication!
  "When running on `:dual-3x2`, bootstrap bidirectional Site A <-> Site B
  site replication via `PUT /rustfs/admin/v3/site-replication/add` and verify
  both HTTP 2xx status and JSON response body."
  [http test site-a-ep site-b-ep]
  (when (and (topo/dual-site? (:topology test))
             (seq site-a-ep) (seq site-b-ep)
             (not= site-a-ep site-b-ep))
    (try
      (let [resp (admin/site-replication-add!
                  {:http http
                   :endpoint site-a-ep
                   :sites [{:name "site-a"
                            :endpoints site-a-ep
                            :access-key (:access-key test)
                            :secret-key (:secret-key test)}
                           {:name "site-b"
                            :endpoints site-b-ep
                            :access-key (:access-key test)
                            :secret-key (:secret-key test)}]
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)})
            ok? (admin/site-replication-response-ok? resp)]
        (info "Bootstrapped dual-3x2 site replication status=" (:status resp) "ok?=" ok?)
        ok?)
      (catch Throwable e
        (warn e "Dual-3x2 site-replication bootstrap attempt failed")
        false))))

(defn- seed-all-six-responsibilities!
  "Create the 5 buckets, configure ILM + WORM + Tier + Bucket Replication
  (`ExistingObjectReplication`) + Site Replication + non-inline bitrot targets,
  and record Ground-Truth expectations in `state`."
  [test state]
  (let [site-a-node (first (topo/site-a-nodes test))
        site-a-ep (topo/endpoint-url site-a-node (:s3-port test 9000))
        site-b-ep (peer-endpoint-for test site-a-ep)
        dual? (topo/dual-site? (:topology test))
        c-a (make-node-s3 test site-a-node)
        c-b (s3/make-client {:endpoint site-b-ep
                             :access-key (:access-key test)
                             :secret-key (:secret-key test)
                             :timeout-ms (:request-timeout-ms test 10000)})
        http (admin/make-http-client (:request-timeout-ms test 10000))
        non-inline-size (topo/non-inline-object-bytes (:topology test :4x4) true)]
    (try
      ;; 0. Bootstrap dual-site replication when on :dual-3x2
      (let [site-repl-ok? (if dual?
                            (bootstrap-site-replication! http test site-a-ep site-b-ep)
                            (boolean (:site-peer-endpoint test)))]
        (swap! state assoc :site-repl-configured? site-repl-ok? :site-b-endpoint site-b-ep))

      ;; 1. bkt-usage-ilm: Object Lock (versioned) + ILM + Tier + WORM + Incomplete MPU
      (s3/ensure-bucket! c-a (:usage-ilm all-in-one-buckets) :object-lock? true)
      (s3/ensure-bucket! c-b (:cold-tier all-in-one-buckets) :versioned? false)
      (let [tier-name "JEPSEN-ALL6-COLD"
            tresp (try
                    (admin/add-s3-tier! {:http http
                                         :endpoint site-a-ep
                                         :tier-name tier-name
                                         :target-endpoint site-b-ep
                                         :target-bucket (:cold-tier all-in-one-buckets)
                                         :prefix "cold/"
                                         :target-access-key (:access-key test)
                                         :target-secret-key (:secret-key test)
                                         :access-key (:access-key test)
                                         :secret-key (:secret-key test)})
                    (catch Throwable _ {:status 0}))
            tier-ok? (and (number? (:status tresp)) (or (<= 200 (:status tresp) 299) (= 409 (:status tresp))))
            rules (cond-> [{:id "all6-expire-short"
                            :prefix "exp/"
                            :expire-days 1}
                           {:id "all6-noncurrent"
                            :prefix "nc/"
                            :noncurrent-expire-days 1
                            :newer-noncurrent-versions 1}
                           {:id "all6-tag-and"
                            :prefix "logs/"
                            :tags {"env" "ephemeral" "tier" "scratch"}
                            :expire-days 1}
                           {:id "all6-abort-mpu"
                            :prefix "mpu/"
                            :abort-incomplete-mpu-days 1}
                           {:id "all6-dm-cleanup"
                            :prefix "dm/"
                            :expired-object-delete-marker? true}]
                    tier-ok? (conj {:id "all6-cold-transition"
                                    :prefix "cold/"
                                    :transition-days 0
                                    :transition-storage-class tier-name}))]
        (try
          (s3/put-bucket-lifecycle-rules! c-a (:usage-ilm all-in-one-buckets) rules)
          (swap! state assoc :ilm-configured? true :tier-configured? tier-ok? :tier-name tier-name)
          (catch Throwable e (warn e "Failed to configure all-in-one ILM rules"))))

      ;; Seed WORM COMPLIANCE + LegalHold protected keys under exp/ (INV-3)
      (let [retain-until (.plus (Instant/now) 365 ChronoUnit/DAYS)]
        (doseq [i (range 2)]
          (let [k (str "exp/worm-" i)
                body (str "all6-worm-protected-" i)
                res (s3/put-object! c-a (:usage-ilm all-in-one-buckets) k body)]
            (s3/put-object-retention! c-a (:usage-ilm all-in-one-buckets) k :compliance retain-until
                                      :version-id (:version-id res))
            (s3/put-object-legal-hold! c-a (:usage-ilm all-in-one-buckets) k true
                                       :version-id (:version-id res))
            (swap! state assoc-in [:worm-keys k] (assoc res :key k :bucket (:usage-ilm all-in-one-buckets))))))

      ;; Seed expiring & noncurrent & tagged & orphan-DM & incomplete MPU keys (INV-2)
      (doseq [i (range 2)]
        (let [k (str "exp/drop-" i)
              res (s3/put-object! c-a (:usage-ilm all-in-one-buckets) k (str "ephemeral-drop-" i))]
          (swap! state assoc-in [:expiring-keys k] (assoc res :key k))))
      (doseq [v [1 2 3]]
        (s3/put-object! c-a (:usage-ilm all-in-one-buckets) "nc/history-0" (str "nc-version-" v)))
      (let [tk "logs/tag-drop-0"]
        (s3/put-object! c-a (:usage-ilm all-in-one-buckets) tk "tagged-ephemeral")
        (s3/put-object-tagging! c-a (:usage-ilm all-in-one-buckets) tk {"env" "ephemeral" "tier" "scratch"}))
      (let [dmk "dm/orphan-0"
            dm-res (s3/put-object! c-a (:usage-ilm all-in-one-buckets) dmk "dm-orphan-v1")]
        (s3/delete-object! c-a (:usage-ilm all-in-one-buckets) dmk)
        (when (:version-id dm-res)
          (s3/delete-object! c-a (:usage-ilm all-in-one-buckets) dmk :version-id (:version-id dm-res)))
        (swap! state assoc :orphan-dm-key dmk))
      (try
        (let [uid (s3/create-multipart! c-a (:usage-ilm all-in-one-buckets) "mpu/incomplete-0")]
          (swap! state assoc :incomplete-mpu {:key "mpu/incomplete-0" :upload-id uid}))
        (catch Throwable _))

      ;; Seed non-inline cold transition key + bounded silent bitrot for INV-1 (Heal-Before-Propagate)
      (let [ck "cold/bitrot-tier-0"
            payload (s3/deterministic-payload-bytes 9001 non-inline-size)
            res (s3/put-object! c-a (:usage-ilm all-in-one-buckets) ck payload)]
        (swap! state assoc-in [:propagated-keys [:tier ck]]
               {:kind :tier :bucket (:usage-ilm all-in-one-buckets) :key ck :sha256 (:sha256 res)
                :allowed-shas #{(:sha256 res)}
                :version-id (:version-id res)})
        (try
          (rnem/inject-silent-bitrot-on-node! test site-a-node 1 (:usage-ilm all-in-one-buckets))
          (catch Throwable _)))

      ;; 2. bkt-bucket-repl: pre-existing objects + ExistingObjectReplication + ReplicaModifications
      (s3/ensure-bucket! c-a (:bucket-repl all-in-one-buckets) :versioned? true)
      (s3/ensure-bucket! c-b (:repl-target all-in-one-buckets) :versioned? true)
      (doseq [i (range 2)]
        (let [k (str "prod/existing-" i)
              payload (if (zero? i)
                        (s3/deterministic-payload-bytes 8001 non-inline-size)
                        (str "existing-repl-payload-" i))
              res (s3/put-object! c-a (:bucket-repl all-in-one-buckets) k payload)]
          (swap! state assoc-in [:propagated-keys [:bucket-repl k]]
                 {:kind :bucket-repl :bucket (:repl-target all-in-one-buckets) :key k
                  :sha256 (:sha256 res) :allowed-shas #{(:sha256 res)}})))
      ;; Inject bounded silent bitrot on 1 shard of bkt-bucket-repl before replication starts (INV-1)
      (try
        (rnem/inject-silent-bitrot-on-node! test site-a-node 1 (:bucket-repl all-in-one-buckets))
        (catch Throwable _))
      (let [rresp (try
                    (admin/set-remote-replication-target!
                     {:http http
                      :endpoint site-a-ep
                      :source-bucket (:bucket-repl all-in-one-buckets)
                      :target-bucket (:repl-target all-in-one-buckets)
                      :target-endpoint site-b-ep
                      :target-access-key (:access-key test)
                      :target-secret-key (:secret-key test)
                      :access-key (:access-key test)
                      :secret-key (:secret-key test)})
                    (catch Throwable _ {:status 0}))
            raw-arn (when (and (number? (:status rresp)) (<= 200 (:status rresp) 299))
                      (let [parsed (admin/response-json rresp)]
                        (cond
                          (string? parsed) parsed
                          (string? (get parsed "arn")) (get parsed "arn")
                          :else (str/replace (str/trim (str (:body rresp))) #"^\"|\"$" ""))))]
        (when (seq raw-arn)
          (s3/put-bucket-replication! c-a (:bucket-repl all-in-one-buckets) raw-arn
                                      :rule-id "all6-bucket-repl"
                                      :prefix "prod/"
                                      :existing-object-replication? true
                                      :replica-modifications? true)
          (swap! state assoc :bucket-repl-configured? true :bucket-repl-arn raw-arn)))
      ;; Seed prod/dyn-0..3 AFTER replication is enabled so they exist on both Site A
      ;; and bkt-bucket-repl-replica before repl-delete deletes prod/dyn-0..3.
      (doseq [i (range 4)]
        (let [k (str "prod/dyn-" i)
              res (s3/put-object! c-a (:bucket-repl all-in-one-buckets) k (str "seeded-repl-del-" i))]
          (swap! state assoc-in [:propagated-keys [:bucket-repl k]]
                 {:kind :bucket-repl :bucket (:repl-target all-in-one-buckets) :key k
                  :sha256 (:sha256 res) :allowed-shas #{(:sha256 res)}})))

      ;; 3. bkt-site-repl: Site A <-> Site B active-active bucket
      (s3/ensure-bucket! c-a (:site-repl all-in-one-buckets) :versioned? true)
      (when (and (not dual?) (:site-peer-endpoint test))
        (try (s3/ensure-bucket! c-b (:site-repl all-in-one-buckets) :versioned? true) (catch Throwable _)))
      (let [sk "site/seed-a-0"
            sres (s3/put-object! c-a (:site-repl all-in-one-buckets) sk "site-a-seed-payload")]
        (swap! state assoc-in [:propagated-keys [:site-repl sk]]
               {:kind :site-repl :bucket (:site-repl all-in-one-buckets) :key sk
                :sha256 (:sha256 sres) :allowed-shas #{(:sha256 sres)}}))

      ;; 4. bkt-bitrot-heal: non-inline objects for autonomous deep scan + unrecoverable isolation (INV-7)
      (s3/ensure-bucket! c-a (:bitrot-heal all-in-one-buckets) :versioned? true)
      (doseq [i (range 3)]
        (let [k (str "healthy/obj-" i)
              payload (s3/deterministic-payload-bytes (+ 7000 i) non-inline-size)
              res (s3/put-object! c-a (:bitrot-heal all-in-one-buckets) k payload)]
          (swap! state assoc-in [:bitrot-healthy k] (assoc res :key k :bucket (:bitrot-heal all-in-one-buckets)))))
      (try
        (let [br (rnem/inject-silent-bitrot-on-node! test site-a-node 1 (:bitrot-heal all-in-one-buckets))]
          (swap! state update :silent-bitrot-injections (fnil conj []) br))
        (catch Throwable _))
      ;; Seed one isolated unrecoverable key (> parity shards corrupted under unrecoverable/ prefix only)
      (try
        (let [uk "unrecoverable/broken-0"
              payload (s3/deterministic-payload-bytes 9999 non-inline-size)
              _ (s3/put-object! c-a (:bitrot-heal all-in-one-buckets) uk payload)
              spec (get topo/topologies (:topology test :4x4))
              need-corrupt (inc (long (:parity spec 3)))
              targets (take need-corrupt
                            (for [n (topo/site-a-nodes test)
                                  d (range 1 (inc (:drives-per-node spec 2)))]
                              [n d]))]
          (doseq [[n d] targets]
            (try
              (rnem/inject-part-only-bitrot-on-node! test n d (str (:bitrot-heal all-in-one-buckets) "/unrecoverable"))
              (catch Throwable _)))
          (swap! state assoc :unrecoverable-key uk :unrecoverable-corrupted-drives (count targets)))
        (catch Throwable _))

      ;; 5. bkt-fg-traffic: foreground hot traffic bucket (seed hot, live, and deletable pools)
      (s3/ensure-bucket! c-a (:fg-traffic all-in-one-buckets) :versioned? false)
      (doseq [i (range 4)]
        (let [k (str "fg/hot-" i)
              res (s3/put-object! c-a (:fg-traffic all-in-one-buckets) k (str "fg-seed-" i))]
          (swap! state assoc-in [:fg-keys k] (:sha256 res))))
      (doseq [i (range 8)]
        (let [k (str "fg/del-" i)
              res (s3/put-object! c-a (:fg-traffic all-in-one-buckets) k (str "fg-deletable-seed-" i))]
          (swap! state assoc-in [:fg-keys k] (:sha256 res))))

      (swap! state assoc :seeded? true)
      (finally
        (s3/close-client! c-a)
        (s3/close-client! c-b)
        (admin/close-http-client! http)))))

;; ---------------------------------------------------------------------------
;; All-in-One Checker (INV-1 through INV-8)
;; ---------------------------------------------------------------------------

(def ^:private all-in-one-required-keys
  [:inv1-propagated-checked
   :inv1-corrupt-propagated
   :inv2-deleted-checked
   :inv2-resurrected-keys
   :inv3-worm-checked
   :inv3-worm-violations
   :inv4-repl-stalled-count
   :inv4-missing-delete-markers
   :inv4-repl-loop-detected?
   :inv5-all-buckets-certified?
   :inv5-usage-mismatches
   :inv5-site-repl-size-inflated?
   :inv6-objects-scanned-delta
   :inv6-work-sources-delta
   :inv6-checkpoint-stalled?
   :inv6-status-lock-timeouts
   :inv7-scanner-wedged?
   :inv7-mrf-retry-storm?
   :inv7-healthy-duties-blocked?
   :inv8-post-recovery-errors
   :inv8-disk-io-budget-ok?
   :inv8-pacing-engaged?
   :inv8-concurrency-recovered?])

(defn scanner-all-responsibilities-checker
  "Validate all 8 cross-duty Data Scanner invariants (INV-1 through INV-8) from
  the `:all-in-one-verify` evidence op and collected telemetry.

  Rejects missing evidence as `:valid? :unknown` (never vacuous `true`) and
  fails closed (`:valid? false`) on any violated invariant or idle scanner."
  ([] (scanner-all-responsibilities-checker {}))
  ([opts]
   (let [required-sources (vec (or (:required-work-sources opts) metrics/canonical-work-sources))]
     (reify checker/Checker
       (check [_ _test history _checker-opts]
         (let [final-op (last (filter #(and (= :all-in-one-verify (:f %))
                                            (#{:ok :fail :info} (:type %)))
                                      history))]
           (if (or (nil? final-op)
                   (not= :ok (:type final-op))
                   (not (map? (:value final-op)))
                   (:admin-unavailable? (:value final-op)))
             {:valid? :unknown
              :reason :missing-all-in-one-evidence
              :missing-evidence all-in-one-required-keys
              :invariants {}
              :errors []}
             (let [v (:value final-op)
                   missing (vec (remove #(some? (get v %)) all-in-one-required-keys))
                   ws-delta (:inv6-work-sources-delta v {})
                   idle-sources (vec (remove (fn [src]
                                               (let [d (get ws-delta src)]
                                                 (and (map? d)
                                                      (pos? (long (:checked d 0)))
                                                      (pos? (+ (long (:queued d 0))
                                                               (long (:executed d 0)))))))
                                             required-sources))
                   unresolved-missed (reduce + 0 (map #(long (get-in ws-delta [% :missed] 0)) required-sources))
                   unresolved-failed (reduce + 0 (map #(long (get-in ws-delta [% :failed] 0)) required-sources))
                   scanned (long (or (:inv6-objects-scanned-delta v) 0))
                   errors
                   (cond-> []
                     ;; INV-1: Heal-Before-Propagate (No Corrupt Block Propagation)
                     (and (number? (:inv1-corrupt-propagated v))
                          (pos? (long (:inv1-corrupt-propagated v))))
                     (conj {:type :inv1-corrupt-block-propagated
                            :count (:inv1-corrupt-propagated v)})

                     (and (number? (:inv1-propagated-checked v))
                          (<= (long (:inv1-propagated-checked v)) 0))
                     (conj {:type :inv1-no-propagated-objects-checked})

                     ;; INV-2: No Tombstone Resurrection
                     (or (and (number? (:inv2-resurrected-keys v))
                              (pos? (long (:inv2-resurrected-keys v))))
                         (and (number? (:inv2-deleted-checked v))
                              (<= (long (:inv2-deleted-checked v)) 0)))
                     (conj {:type :inv2-tombstone-resurrected
                            :checked (:inv2-deleted-checked v)
                            :count (:inv2-resurrected-keys v)})

                     ;; INV-3: WORM Supremacy
                     (or (and (number? (:inv3-worm-violations v))
                              (pos? (long (:inv3-worm-violations v))))
                         (and (number? (:inv3-worm-checked v))
                              (<= (long (:inv3-worm-checked v)) 0)))
                     (conj {:type :inv3-worm-violated
                            :checked (:inv3-worm-checked v)
                            :violations (:inv3-worm-violations v)})

                     ;; INV-4: ILM-Replication Convergence & Zero Loop
                     (or (and (number? (:inv4-repl-stalled-count v))
                              (pos? (long (:inv4-repl-stalled-count v))))
                         (and (number? (:inv4-missing-delete-markers v))
                              (pos? (long (:inv4-missing-delete-markers v))))
                         (true? (:inv4-repl-loop-detected? v)))
                     (conj {:type :inv4-ilm-repl-divergence
                            :stalled (:inv4-repl-stalled-count v)
                            :missing-delete-markers (:inv4-missing-delete-markers v)
                            :loop-detected? (:inv4-repl-loop-detected? v)})

                     ;; INV-5: Certified Usage Ground-Truth Convergence
                     (or (false? (:inv5-all-buckets-certified? v))
                         (and (number? (:inv5-usage-mismatches v))
                              (pos? (long (:inv5-usage-mismatches v))))
                         (true? (:inv5-site-repl-size-inflated? v)))
                     (conj {:type :inv5-usage-not-converged
                            :all-certified? (:inv5-all-buckets-certified? v)
                            :mismatches (:inv5-usage-mismatches v)
                            :size-inflated? (:inv5-site-repl-size-inflated? v)})

                     ;; INV-6: Anti-Starvation Across All 6 Work Sources & Anti-Vacuity
                     (and (some? (:inv6-objects-scanned-delta v)) (<= scanned 0))
                     (conj {:type :vacuous-idle-scanner
                            :objects-scanned-delta scanned})

                     (and (map? (:inv6-work-sources-delta v)) (seq idle-sources))
                     (conj {:type :inv6-work-source-starved
                            :idle-sources idle-sources})

                     (or (true? (:inv6-checkpoint-stalled? v))
                         (and (number? (:inv6-status-lock-timeouts v))
                              (pos? (long (:inv6-status-lock-timeouts v))))
                         (pos? (long (or (:inv6-unresolved-missed v) unresolved-missed)))
                         (pos? (long (or (:inv6-unresolved-failed v) unresolved-failed))))
                     (conj {:type :inv6-scanner-liveness-or-missed-work
                            :checkpoint-stalled? (:inv6-checkpoint-stalled? v)
                            :status-lock-timeouts (:inv6-status-lock-timeouts v)
                            :missed (or (:inv6-unresolved-missed v) unresolved-missed)
                            :failed (or (:inv6-unresolved-failed v) unresolved-failed)})

                     ;; INV-7: Unrecoverable Bitrot Containment
                     (or (true? (:inv7-scanner-wedged? v))
                         (true? (:inv7-mrf-retry-storm? v))
                         (true? (:inv7-healthy-duties-blocked? v)))
                     (conj {:type :inv7-unrecoverable-bitrot-not-contained
                            :scanner-wedged? (:inv7-scanner-wedged? v)
                            :mrf-retry-storm? (:inv7-mrf-retry-storm? v)
                            :healthy-duties-blocked? (:inv7-healthy-duties-blocked? v)})

                     ;; INV-8: Foreground Isolation & I/O Budget
                     (or (and (number? (:inv8-post-recovery-errors v))
                              (pos? (long (:inv8-post-recovery-errors v))))
                         (false? (:inv8-disk-io-budget-ok? v))
                         (false? (:inv8-pacing-engaged? v))
                         (false? (:inv8-concurrency-recovered? v)))
                     (conj {:type :inv8-foreground-isolation-breach
                            :post-recovery-errors (:inv8-post-recovery-errors v)
                            :disk-io-budget-ok? (:inv8-disk-io-budget-ok? v)
                            :pacing-engaged? (:inv8-pacing-engaged? v)
                            :concurrency-recovered? (:inv8-concurrency-recovered? v)}))
                   error-types (set (map :type errors))
                   invariants {:inv1 (not (or (contains? error-types :inv1-corrupt-block-propagated)
                                              (contains? error-types :inv1-no-propagated-objects-checked)))
                               :inv2 (not (contains? error-types :inv2-tombstone-resurrected))
                               :inv3 (not (contains? error-types :inv3-worm-violated))
                               :inv4 (not (contains? error-types :inv4-ilm-repl-divergence))
                               :inv5 (not (contains? error-types :inv5-usage-not-converged))
                               :inv6 (not (or (contains? error-types :vacuous-idle-scanner)
                                              (contains? error-types :inv6-work-source-starved)
                                              (contains? error-types :inv6-scanner-liveness-or-missed-work)))
                               :inv7 (not (contains? error-types :inv7-unrecoverable-bitrot-not-contained))
                               :inv8 (not (contains? error-types :inv8-foreground-isolation-breach))}]
               {:valid? (cond
                          (seq errors) false
                          (seq missing) :unknown
                          :else true)
                :missing-evidence missing
                :invariants invariants
                :errors errors}))))))))

;; ---------------------------------------------------------------------------
;; Workload 1: :scanner-all-responsibilities Client & Constructor
;; ---------------------------------------------------------------------------

(defn- fetch-usage-fence
  [http test]
  (some (fn [member]
          (try
            (let [resp (admin/scanner-status! {:http http
                                               :observation-route (admin/observation-route test)
                                               :endpoint (topo/endpoint-url member (:s3-port test 9000))
                                               :access-key (:access-key test)
                                               :secret-key (:secret-key test)
                                               :timeout-ms 4000})
                  doc (admin/response-json resp)
                  m (get doc "metrics")
                  epoch (get-in m ["usage_publication" "scanner_epoch"])
                  cycle (get m "current_cycle")]
              (when (and (true? (get m "leader_lock_held_by_this_process"))
                         (number? epoch) (number? cycle))
                {:node member :epoch epoch :cycle cycle}))
            (catch Throwable _ nil)))
        (topo/site-a-nodes test)))

(defn- count-fg-usage-objects
  "Count `xl.meta` object entries visible in `bucket` so `INV-5` matches RustFS
  `BucketUsageInfo.objects_count` both on unversioned buckets and when Site
  Replication auto-enables bucket versioning (where top-level delete markers
  retain an `xl.meta` entry alongside live keys). Returns `nil` when
  `list-objects!` fails so list errors never mask divergence."
  [conn bucket]
  (when-let [live-objs (try (s3/list-objects! conn bucket) (catch Throwable _ nil))]
    (let [live-cnt (count live-objs)
          vers (try (s3/list-versions! conn bucket) (catch Throwable _ nil))
          ver-keys (when (map? vers)
                     (distinct (map :key (concat (:versions vers) (:delete-markers vers)))))]
      (if (seq ver-keys)
        (max live-cnt (count ver-keys))
        live-cnt))))

(defn- wait-fenced-usage-doc
  [http test endpoint site-a-conn fence timeout-sec]
  (let [deadline (+ (System/currentTimeMillis) (* 1000 (long timeout-sec)))
        checked-bkts [(:usage-ilm all-in-one-buckets)
                      (:bucket-repl all-in-one-buckets)
                      (:site-repl all-in-one-buckets)
                      (:bitrot-heal all-in-one-buckets)
                      (:fg-traffic all-in-one-buckets)]]
    (loop []
      (let [resp (try
                   (admin/data-usage! {:http http
                                       :observation-route (admin/observation-route test)
                                       :endpoint endpoint
                                       :access-key (:access-key test)
                                       :secret-key (:secret-key test)
                                       :timeout-ms 5000})
                   (catch Throwable _ {:status 0}))
            doc (admin/response-json resp)
            all-cert? (and (map? doc)
                           (true? (get doc "usage_snapshot_complete"))
                           (true? (get doc "usage_snapshot_converged"))
                           (every? (fn [b]
                                     (let [e (get-in doc ["buckets_usage" b])
                                           cert (get e "usage_certification")
                                           ep (get cert "epoch")
                                           cy (get cert "cycle")]
                                       (and (= "certified" (get e "usage_value_state"))
                                            (or (nil? fence)
                                                (and (number? ep) (number? cy)
                                                     (or (> ep (:epoch fence))
                                                         (and (== ep (:epoch fence))
                                                              (> cy (:cycle fence)))))))))
                                   checked-bkts))
            fg-settled? (or (<= (long timeout-sec) 0)
                            (nil? site-a-conn)
                            (let [fg-live (count-fg-usage-objects site-a-conn (:fg-traffic all-in-one-buckets))
                                  fg-rep (get-in doc ["buckets_usage" (:fg-traffic all-in-one-buckets) "objects_count"])]
                              (and (number? fg-live) (number? fg-rep) (== fg-live fg-rep))))]
        (if (or (and all-cert? fg-settled?) (>= (System/currentTimeMillis) deadline))
          {:doc doc :all-certified? (boolean all-cert?)}
          (do (Thread/sleep 1500) (recur)))))))

(defn- next-prop-seq!
  [state]
  (:prop-seq (swap! state update :prop-seq (fnil inc 0))))

(defn- terminal-prop-candidates
  "Compute `{:must-exist? bool, :valid-shas #{...}}` from a propagated-key entry.
  Uses write operation intervals (`:writes` with `:start`, `:end`, `:type`, `:sha256`)
  so non-overlapping acknowledged overwrites supersede older digests, while
  concurrent or indeterminate (`:info`) writes remain valid candidates. An entry
  with only indeterminate writes allows consistent absence (`:must-exist? false`)."
  [{:keys [sha256 allowed-shas writes]}]
  (if (seq writes)
    (let [acked (filter #(= :ok (:type %)) writes)
          cutoff (if (seq acked) (apply max (map :start acked)) -1)
          cands (filter #(>= (long (:end % Long/MAX_VALUE)) cutoff) writes)]
      {:must-exist? (boolean (seq acked))
       :valid-shas (set (keep :sha256 cands))})
    (let [shas (cond-> (set allowed-shas)
                 sha256 (conj sha256))]
      {:must-exist? (boolean (or sha256 (seq shas)))
       :valid-shas shas})))

(defrecord AllInOneScannerClient [site-a-conn local-conn http site-a-node node state]
  client/Client
  (open! [this test node]
    (let [target-a (topo/site-a-peer-for-node test node)
          same-node? (= (topo/node-name target-a) (topo/node-name node))
          a-conn (make-node-s3 test target-a)
          l-conn (if same-node? a-conn (make-node-s3 test node))]
      (assoc this
             :site-a-conn a-conn
             :local-conn l-conn
             :http (admin/make-http-client (:request-timeout-ms test 5000))
             :site-a-node target-a
             :node node)))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (seed-all-six-responsibilities! test state)
        (let [phase-atom (atom :active)
              tel-test (assoc test :telemetry-bucket (:bucket-repl all-in-one-buckets))
              sampler (metrics/start-telemetry-sampler!
                       tel-test
                       {:interval-ms (:telemetry-interval-ms test 2000)
                        :phase-atom phase-atom
                        :output-path (or (:telemetry-output-path test) "telemetry.jsonl")})]
          (swap! state assoc :phase-atom phase-atom :sampler sampler :setup-done? true)))))

  (invoke! [_ test op]
    (let [target-a (or site-a-node (topo/site-a-peer-for-node test node))
          endpoint (topo/endpoint-url target-a (:s3-port test 9000))
          bkts all-in-one-buckets]
      (case (:f op)
        :fg-put
        (timed-op op
          (fn []
            (let [{:keys [key body]} (:value op)]
              (try
                (let [res (s3/put-object! site-a-conn (:fg-traffic bkts) key body)]
                  (swap! state (fn [s]
                                 (-> s
                                     (assoc-in [:fg-keys key] (:sha256 res))
                                     (update :fg-deleted (fnil disj #{}) key))))
                  (assoc op :type :ok :value {:key key :sha256 (:sha256 res)}))
                (catch Throwable e (write-err op e))))))

        :fg-get
        (timed-op op
          (fn []
            (let [{:keys [key]} (:value op)]
              (try
                (let [res (s3/get-object! site-a-conn (:fg-traffic bkts) key)]
                  (assoc op :type :ok :value {:key key :found? true :sha256 (:sha256 res)}))
                (catch Throwable e
                  (if (= :not-found (:class (s3/classify-exception e)))
                    (assoc op :type :ok :value {:key key :found? false})
                    (read-err op e)))))))

        :fg-range-get
        (timed-op op
          (fn []
            (let [{:keys [key]} (:value op)]
              (try
                (let [res (s3/get-object-range! site-a-conn (:fg-traffic bkts) key 0 7)]
                  (assoc op :type :ok :value {:key key :length (:length res)}))
                (catch Throwable e
                  (if (= :not-found (:class (s3/classify-exception e)))
                    (assoc op :type :ok :value {:key key :found? false})
                    (read-err op e)))))))

        :fg-list
        (timed-op op
          (fn []
            (try
              (let [items (s3/list-objects! site-a-conn (:fg-traffic bkts) :prefix "fg/")]
                (assoc op :type :ok :value {:count (count items)}))
              (catch Throwable e (read-err op e)))))

        :fg-delete
        (timed-op op
          (fn []
            (let [{:keys [key]} (:value op)]
              (try
                (s3/delete-object! site-a-conn (:fg-traffic bkts) key)
                (swap! state (fn [s]
                               (-> s
                                   (update :fg-keys dissoc key)
                                   (update :fg-deleted (fnil conj #{}) key))))
                (assoc op :type :ok :value {:key key})
                (catch Throwable e (write-err op e))))))

        :ilm-put-tagged
        (let [{:keys [key body]} (:value op)]
          (try
            (let [res (s3/put-object! site-a-conn (:usage-ilm bkts) key body)]
              (s3/put-object-tagging! site-a-conn (:usage-ilm bkts) key {"env" "ephemeral" "tier" "scratch"})
              (assoc op :type :ok :value {:key key :sha256 (:sha256 res)}))
            (catch Throwable e (write-err op e))))

        :repl-put
        (let [{:keys [key body]} (:value op)
              cand-sha (s3/sha256-hex body)
              start-seq (next-prop-seq! state)]
          (try
            (let [res (s3/put-object! site-a-conn (:bucket-repl bkts) key body)
                  end-seq (next-prop-seq! state)
                  final-sha (or (:sha256 res) cand-sha)]
              (swap! state (fn [s]
                             (let [prev (get-in s [:propagated-keys [:bucket-repl key]]
                                                {:kind :bucket-repl :bucket (:repl-target bkts) :key key :writes []})
                                   prev-writes (vec (or (:writes prev)
                                                        (when-let [ps (:sha256 prev)]
                                                          [{:type :ok :start 0 :end 0 :sha256 ps}])))]
                               (-> s
                                   (assoc-in [:propagated-keys [:bucket-repl key]]
                                             (assoc prev
                                                    :kind :bucket-repl
                                                    :bucket (:repl-target bkts)
                                                    :key key
                                                    :sha256 final-sha
                                                    :writes (conj prev-writes
                                                                  {:type :ok :start start-seq :end end-seq :sha256 final-sha})))
                                   (update :repl-deleted (fnil disj #{}) key)
                                   (update :maybe-repl-deleted (fnil disj #{}) key)))))
              (assoc op :type :ok :value {:key key :sha256 final-sha}))
            (catch Throwable e
              (let [err-op (write-err op e)]
                (when (= :info (:type err-op))
                  (swap! state (fn [s]
                                 (let [prev (get-in s [:propagated-keys [:bucket-repl key]]
                                                    {:kind :bucket-repl :bucket (:repl-target bkts) :key key :writes []})
                                       prev-writes (vec (or (:writes prev)
                                                            (when-let [ps (:sha256 prev)]
                                                              [{:type :ok :start 0 :end 0 :sha256 ps}])))]
                                   (assoc-in s [:propagated-keys [:bucket-repl key]]
                                             (assoc prev
                                                    :kind :bucket-repl
                                                    :bucket (:repl-target bkts)
                                                    :key key
                                                    :writes (conj prev-writes
                                                                  {:type :info :start start-seq :end Long/MAX_VALUE :sha256 cand-sha})))))))
                err-op))))

        :repl-delete
        (let [{:keys [key]} (:value op)]
          (try
            (s3/delete-object! site-a-conn (:bucket-repl bkts) key)
            (swap! state (fn [s]
                           (-> s
                               (update :propagated-keys dissoc [:bucket-repl key])
                               (update :maybe-repl-deleted (fnil disj #{}) key)
                               (update :repl-deleted (fnil conj #{}) key))))
            (assoc op :type :ok :value {:key key})
            (catch Throwable e
              (let [err-op (write-err op e)]
                (when (= :info (:type err-op))
                  (swap! state update :maybe-repl-deleted (fnil conj #{}) key))
                err-op))))

        :site-repl-put
        (let [{:keys [key body]} (:value op)
              cand-sha (s3/sha256-hex body)
              start-seq (next-prop-seq! state)
              use-local? (and (:site-repl-configured? @state) (some? local-conn))
              write-conn (if use-local? local-conn site-a-conn)
              write-node (if use-local? node target-a)]
          (try
            (let [res (s3/put-object! write-conn (:site-repl bkts) key body)
                  end-seq (next-prop-seq! state)
                  final-sha (or (:sha256 res) cand-sha)]
              (swap! state (fn [s]
                             (let [prev (get-in s [:propagated-keys [:site-repl key]]
                                                {:kind :site-repl :bucket (:site-repl bkts) :key key :writes []})
                                   prev-writes (vec (or (:writes prev)
                                                        (when-let [ps (:sha256 prev)]
                                                          [{:type :ok :start 0 :end 0 :sha256 ps}])))]
                               (-> s
                                   (update :site-repl-writes (fnil inc 0))
                                   (assoc-in [:propagated-keys [:site-repl key]]
                                             (assoc prev
                                                    :kind :site-repl
                                                    :bucket (:site-repl bkts)
                                                    :key key
                                                    :sha256 final-sha
                                                    :writes (conj prev-writes
                                                                  {:type :ok :start start-seq :end end-seq :sha256 final-sha})))))))
              (assoc op :type :ok :value {:key key :node write-node :sha256 final-sha}))
            (catch Throwable e
              (let [err-op (write-err op e)]
                (when (= :info (:type err-op))
                  (swap! state (fn [s]
                                 (let [prev (get-in s [:propagated-keys [:site-repl key]]
                                                    {:kind :site-repl :bucket (:site-repl bkts) :key key :writes []})
                                       prev-writes (vec (or (:writes prev)
                                                            (when-let [ps (:sha256 prev)]
                                                              [{:type :ok :start 0 :end 0 :sha256 ps}])))]
                                   (assoc-in s [:propagated-keys [:site-repl key]]
                                             (assoc prev
                                                    :kind :site-repl
                                                    :bucket (:site-repl bkts)
                                                    :key key
                                                    :writes (conj prev-writes
                                                                  {:type :info :start start-seq :end Long/MAX_VALUE :sha256 cand-sha})))))))
                err-op))))

        :bitrot-put
        (let [{:keys [key seed size]} (:value op)
              payload (s3/deterministic-payload-bytes seed size)]
          (try
            (let [res (s3/put-object! site-a-conn (:bitrot-heal bkts) key payload)]
              (swap! state assoc-in [:bitrot-healthy key]
                     (assoc res :key key :bucket (:bitrot-heal bkts)))
              (assoc op :type :ok :value {:key key :sha256 (:sha256 res)}))
            (catch Throwable e (write-err op e))))

        :telemetry-poll
        (try
          (let [resp (admin/scanner-status! {:http http
                                             :observation-route (admin/observation-route test)
                                             :endpoint endpoint
                                             :access-key (:access-key test)
                                             :secret-key (:secret-key test)
                                             :timeout-ms 4000})
                cause (first (get (:headers resp) "x-rustfs-error-cause"))]
            (when (and (= 503 (:status resp)) (= "namespace_lock_timeout" cause))
              (swap! state update :status-lock-timeouts (fnil inc 0)))
            (if (<= 200 (:status resp) 299)
              (assoc op :type :ok :value {:status (:status resp)})
              (assoc op :type :fail :error [:scanner-status (:status resp)])))
          (catch Throwable e (read-err op e)))

        :all-in-one-fence
        (let [fence (fetch-usage-fence http test)]
          (swap! state assoc :usage-fence fence)
          (assoc op :type :ok :value {:fence fence}))

        :all-in-one-verify
        (let [site-a-ep (topo/endpoint-url (first (topo/site-a-nodes test)) (:s3-port test 9000))
              site-b-ep (or (:site-b-endpoint @state) (peer-endpoint-for test site-a-ep))
              site-repl-expected? (boolean (or (topo/dual-site? (:topology test))
                                               (seq (str (:site-peer-endpoint test)))))
              tel-test (assoc test :telemetry-bucket (:bucket-repl bkts))
              verify-timeout-ms (max 15000 (long (:request-timeout-ms test 15000)))
              c-a (s3/make-client {:endpoint site-a-ep
                                   :access-key (:access-key test)
                                   :secret-key (:secret-key test)
                                   :timeout-ms verify-timeout-ms})
              c-b (s3/make-client {:endpoint site-b-ep
                                   :access-key (:access-key test)
                                   :secret-key (:secret-key test)
                                   :timeout-ms verify-timeout-ms})]
          (try
            ;; Wait for fenced usage cycle convergence across all 5 buckets
            (let [{:keys [doc all-certified?]} (wait-fenced-usage-doc
                                                http test site-a-ep c-a (:usage-fence @state)
                                                (:usage-wait-sec test 65))
                  ;; Capture final telemetry snapshot and stop sampler
                  final-snap (metrics/collect-cluster-telemetry tel-test {:phase :active :http http})
                  samples (conj (vec (metrics/stop-telemetry-sampler! (:sampler @state))) final-snap)
                  _ (swap! state dissoc :sampler)
                  tel-summary (metrics/telemetry-delta-summary samples)

                  ;; INV-1 & INV-4: Wait up to :repl-wait-sec (defaults to :usage-wait-sec) for
                  ;; post-chaos replication MRF, propagated keys, and delete markers to drain.
                  active-prop-entries (vec (filter (fn [{:keys [kind]}]
                                                     (case kind
                                                       :tier true
                                                       :bucket-repl true
                                                       :site-repl (or site-repl-expected?
                                                                      (boolean (:site-repl-configured? @state)))
                                                       true))
                                                   (vals (:propagated-keys @state))))
                  check-props-fn (fn []
                                   (mapv (fn [{:keys [kind bucket key] :as entry}]
                                           (let [{:keys [must-exist? valid-shas]} (terminal-prop-candidates entry)]
                                             (cond
                                               (and (= :site-repl kind) (not= site-a-ep site-b-ep))
                                               (let [obs-a (observe-sha256 c-a bucket key)
                                                     obs-b (observe-sha256 c-b bucket key)
                                                     err-n (+ (if (= :error (:found? obs-a)) 1 0)
                                                              (if (= :error (:found? obs-b)) 1 0))]
                                                 {:bucket bucket :key key
                                                  :errors err-n
                                                  :corrupt? (or (not (:site-repl-configured? @state))
                                                                (if (and (not must-exist?)
                                                                         (false? (:found? obs-a))
                                                                         (false? (:found? obs-b)))
                                                                  false
                                                                  (or (not= true (:found? obs-a))
                                                                      (not= true (:found? obs-b))
                                                                      (not= (:sha256 obs-a) (:sha256 obs-b))
                                                                      (not (contains? valid-shas (:sha256 obs-a))))))})

                                               (= :bucket-repl kind)
                                               (let [obs-a (observe-sha256 c-a (:bucket-repl bkts) key)
                                                     obs-b (observe-sha256 c-b bucket key)
                                                     maybe-del? (contains? (:maybe-repl-deleted @state) key)
                                                     allow-absent? (or maybe-del? (not must-exist?))
                                                     err-n (+ (if (= :error (:found? obs-a)) 1 0)
                                                              (if (= :error (:found? obs-b)) 1 0))]
                                                 {:bucket bucket :key key
                                                  :errors err-n
                                                  :corrupt? (or (not (:bucket-repl-configured? @state))
                                                                (if (and allow-absent?
                                                                         (false? (:found? obs-a))
                                                                         (false? (:found? obs-b)))
                                                                  false
                                                                  (or (not= true (:found? obs-a))
                                                                      (not= true (:found? obs-b))
                                                                      (not= (:sha256 obs-a) (:sha256 obs-b))
                                                                      (not (contains? valid-shas (:sha256 obs-b))))))})

                                               :else
                                               (let [target-conn (if (= bucket (:usage-ilm bkts)) c-a c-b)
                                                     obs (observe-sha256 target-conn bucket key)]
                                                 {:bucket bucket :key key
                                                  :errors (if (= :error (:found? obs)) 1 0)
                                                  :corrupt? (if (and (not must-exist?) (false? (:found? obs)))
                                                              false
                                                              (or (not= true (:found? obs))
                                                                  (not (contains? valid-shas (:sha256 obs)))))}))))
                                         active-prop-entries))
                  check-dms-fn (fn []
                                 (mapv (fn [k]
                                         (let [obs (observe-sha256 c-b (:repl-target bkts) k)]
                                           {:key k
                                            :errors (if (= :error (:found? obs)) 1 0)
                                            :missing-dm? (not (false? (:found? obs)))}))
                                       (:repl-deleted @state)))
                  repl-wait-sec (long (:repl-wait-sec test (:usage-wait-sec test 90)))
                  repl-mrf-deadline (+ (System/currentTimeMillis) (* 1000 repl-wait-sec))
                  mrf-pending-fn (fn [c] (+ (max (long (:pending c 0)) (long (:queued c 0)))
                                            (long (:in-flight c 0))))
                  [repl-mrf-resp repl-mrf-counts prop-checks dm-checks]
                  (loop []
                    (let [r (try
                              (admin/replication-mrf! {:http http
                                                       :observation-route (admin/observation-route test)
                                                       :endpoint site-a-ep
                                                       :bucket (:bucket-repl bkts)
                                                       :aggregate? true
                                                       :access-key (:access-key test)
                                                       :secret-key (:secret-key test)})
                              (catch Throwable e {:status 0 :body (or (.getMessage e) "")}))
                          c (admin/parse-replication-mrf-counts r)
                          pcs (check-props-fn)
                          dms (check-dms-fn)
                          settled? (and (some? c)
                                        (zero? (mrf-pending-fn c))
                                        (not-any? :corrupt? pcs)
                                        (not-any? :missing-dm? dms))]
                      (if (or settled?
                              (>= (System/currentTimeMillis) repl-mrf-deadline))
                        [r c pcs dms]
                        (do (Thread/sleep 1000) (recur)))))
                  inv1-corrupt (count (filter :corrupt? prop-checks))

                  ;; INV-2: No Tombstone Resurrection (foreground deletes + repl deletes + ILM expired keys)
                  ;; Note: only `:found? false` (confirmed HTTP 404) counts as cleanly deleted;
                  ;; both `:found? true` and `:found? :error` fail INV-2!
                  fg-del-checks (mapv (fn [k]
                                        (let [obs (observe-sha256 c-a (:fg-traffic bkts) k)]
                                          {:bucket (:fg-traffic bkts) :key k
                                           :errors (if (= :error (:found? obs)) 1 0)
                                           :resurrected? (not (false? (:found? obs)))}))
                                      (:fg-deleted @state))
                  repl-del-checks (mapv (fn [k]
                                          (let [obs (observe-sha256 c-a (:bucket-repl bkts) k)]
                                            {:bucket (:bucket-repl bkts) :key k
                                             :errors (if (= :error (:found? obs)) 1 0)
                                             :resurrected? (not (false? (:found? obs)))}))
                                        (:repl-deleted @state))
                  ilm-del-checks (if (:ilm-configured? @state)
                                   (mapv (fn [[k _meta]]
                                           (let [obs (observe-sha256 c-a (:usage-ilm bkts) k)]
                                             {:bucket (:usage-ilm bkts) :key k
                                              :errors (if (= :error (:found? obs)) 1 0)
                                              :resurrected? (not (false? (:found? obs)))}))
                                         (:expiring-keys @state))
                                   [])
                  del-checks (vec (concat fg-del-checks repl-del-checks ilm-del-checks))
                  inv2-resurrected (count (filter :resurrected? del-checks))

                  ;; INV-3: WORM Supremacy
                  worm-entries (vals (:worm-keys @state))
                  worm-checks (mapv (fn [{:keys [bucket key version-id sha256]}]
                                      (let [obs (observe-sha256 c-a bucket key :version-id version-id)]
                                        {:key key
                                         :errors (if (= :error (:found? obs)) 1 0)
                                         :intact? (and (= true (:found? obs)) (= sha256 (:sha256 obs)))}))
                                    worm-entries)
                  inv3-violations (count (remove :intact? worm-checks))

                  ;; INV-4: ILM-Repl Convergence & Zero Loop
                  repl-bootstrap-failed? (or (not (:bucket-repl-configured? @state))
                                             (and site-repl-expected?
                                                  (not (:site-repl-configured? @state))))
                  repl-stalled (cond
                                 repl-bootstrap-failed?
                                 (inc (if (some? repl-mrf-counts) (mrf-pending-fn repl-mrf-counts) 0))
                                 (some? repl-mrf-counts)
                                 (mrf-pending-fn repl-mrf-counts)
                                 :else nil)
                  missing-dms (count (filter :missing-dm? dm-checks))
                  site-vers (try (s3/list-versions! c-a (:site-repl bkts)) (catch Throwable _ nil))
                  site-put-count (max 1 (long (:site-repl-writes @state 1)))
                  repl-loop? (if (nil? site-vers)
                               true
                               (> (count (:versions site-vers)) (* 10 (+ 4 site-put-count))))

                  ;; INV-5: Certified Usage Ground-Truth Convergence (list failure is never masked as 0!)
                  fg-live (count-fg-usage-objects c-a (:fg-traffic bkts))
                  fg-reported (get-in doc ["buckets_usage" (:fg-traffic bkts) "objects_count"])
                  site-usage-sz (get-in doc ["buckets_usage" (:site-repl bkts) "size"])
                  site-live-sz (try (reduce + 0 (map #(long (:size % 0))
                                                     (s3/list-objects! c-a (:site-repl bkts))))
                                    (catch Throwable _ nil))
                  usage-mismatches (+ (if (and (number? fg-live) (number? fg-reported)
                                               (== fg-live fg-reported))
                                        0 1)
                                      (if (and (number? site-live-sz) (number? site-usage-sz))
                                        0 1))
                  site-size-inflated? (if (and (number? site-usage-sz) (number? site-live-sz))
                                        (> (long site-usage-sz)
                                           (max (* 10 (max 1024 (long site-live-sz)))
                                                (+ (long site-live-sz) (* 10 1024 1024))))
                                        true)

                  ;; INV-7: Unrecoverable Bitrot Containment
                  mrf-resp (try (admin/mrf-status! {:http http :endpoint site-a-ep
                                                    :access-key (:access-key test)
                                                    :secret-key (:secret-key test)})
                                (catch Throwable e {:status 0 :body (or (.getMessage e) "")}))
                  mrf-resp-list (try (admin/mrf-responsibilities! {:http http :endpoint site-a-ep
                                                                   :access-key (:access-key test)
                                                                   :secret-key (:secret-key test)})
                                     (catch Throwable e {:status 0 :body (or (.getMessage e) "")}))
                  mrf-pending (or (admin/extract-mrf-pending-count mrf-resp)
                                  (admin/extract-mrf-pending-count mrf-resp-list))
                  bitrot-checks (mapv (fn [{:keys [bucket key version-id sha256]}]
                                        (let [obs (observe-sha256 c-a bucket key :version-id version-id)]
                                          {:key key
                                           :errors (if (= :error (:found? obs)) 1 0)
                                           :intact? (and (= true (:found? obs)) (= sha256 (:sha256 obs)))}))
                                      (vals (:bitrot-healthy @state)))
                  healthy-bitrot-ok? (and (seq bitrot-checks) (every? :intact? bitrot-checks))

                  ;; INV-8: Post-recovery foreground probe + S3 verify errors + budget/pacing/concurrency
                  fg-probe-err (try
                                 (s3/list-objects! c-a (:fg-traffic bkts) :prefix "fg/")
                                 0
                                 (catch Throwable _ 1))
                  s3-verify-errors (+ (reduce + 0 (map :errors prop-checks))
                                      (reduce + 0 (map :errors del-checks))
                                      (reduce + 0 (map :errors worm-checks))
                                      (reduce + 0 (map :errors dm-checks))
                                      (reduce + 0 (map :errors bitrot-checks))
                                      (if (nil? site-vers) 1 0)
                                      (if (nil? fg-live) 1 0)
                                      (if (nil? site-live-sz) 1 0))
                  pacing-total (long (get-in tel-summary [:pacing-delta :total-pacing-events] 0))
                  conc-last (get-in tel-summary [:concurrency-limit :last])]
              (assoc op :type :ok :value
                     {:admin-unavailable? (nil? doc)
                      :telemetry-summary tel-summary
                      :inv1-propagated-checked (count prop-checks)
                      :inv1-corrupt-propagated inv1-corrupt
                      :inv2-deleted-checked (count del-checks)
                      :inv2-resurrected-keys inv2-resurrected
                      :inv3-worm-checked (count worm-checks)
                      :inv3-worm-violations inv3-violations
                      :inv4-repl-stalled-count repl-stalled
                      :inv4-missing-delete-markers missing-dms
                      :inv4-repl-loop-detected? repl-loop?
                      :inv5-all-buckets-certified? all-certified?
                      :inv5-usage-mismatches usage-mismatches
                      :inv5-site-repl-size-inflated? site-size-inflated?
                      :inv6-objects-scanned-delta (:objects-scanned-delta tel-summary)
                      :inv6-work-sources-delta (:work-sources-delta tel-summary)
                      :inv6-checkpoint-stalled? (zero? (long (:objects-scanned-delta tel-summary 0)))
                      :inv6-status-lock-timeouts (long (:status-lock-timeouts @state 0))
                      :inv7-scanner-wedged? (zero? (long (:objects-scanned-delta tel-summary 0)))
                      :inv7-mrf-retry-storm? (when (number? mrf-pending) (> (long mrf-pending) 1000))
                      :inv7-healthy-duties-blocked? (not healthy-bitrot-ok?)
                      :inv8-post-recovery-errors (+ fg-probe-err s3-verify-errors)
                      :inv8-disk-io-budget-ok? (true? (get-in tel-summary [:disk-io-budget :within-budget?]))
                      :inv8-pacing-engaged? (pos? pacing-total)
                      :inv8-concurrency-recovered? (and (number? conc-last)
                                                        (>= (long conc-last)
                                                            (long (topo/expected-min-set-concurrency test))))}))
            (finally
              (s3/close-client! c-a)
              (s3/close-client! c-b)))))))

  (teardown! [_ _test]
    (locking state
      (when-let [s (:sampler @state)]
        (metrics/stop-telemetry-sampler! s)
        (swap! state dissoc :sampler))))

  (close! [_ _test]
    (s3/close-client! site-a-conn)
    (when (and local-conn (not (identical? local-conn site-a-conn)))
      (s3/close-client! local-conn))
    (admin/close-http-client! http)))

(defn scanner-all-responsibilities-workload
  "Comprehensive 6-responsibility concurrent Data Scanner chaos workload
  verifying INV-1 through INV-8 across 5 buckets and optional `:dual-3x2`
  active-active site replication."
  [opts]
  (let [state (atom {:fg-keys {} :fg-deleted #{} :repl-deleted #{}
                     :propagated-keys {} :worm-keys {} :bitrot-healthy {}
                     :status-lock-timeouts 0})
        seq-id (atom 0)
        non-inline-size (topo/non-inline-object-bytes (:topology opts :4x4) true)
        fg-put (fn [_ _]
                 (let [i (swap! seq-id inc)]
                   {:type :invoke :f :fg-put
                    :value {:key (str "fg/live-" (mod i 16))
                            :body (str "fg-payload-" i)}}))
        fg-get (fn [_ _]
                 {:type :invoke :f :fg-get
                  :value {:key (str "fg/live-" (rand-int 16))}})
        fg-range (fn [_ _]
                   {:type :invoke :f :fg-range-get
                    :value {:key (str "fg/hot-" (rand-int 4))}})
        fg-list (fn [_ _] {:type :invoke :f :fg-list})
        fg-del (fn [_ _]
                 (let [i (swap! seq-id inc)]
                   {:type :invoke :f :fg-delete
                    :value {:key (str "fg/del-" (mod i 8))}}))
        ilm-put (fn [_ _]
                  (let [i (swap! seq-id inc)]
                    {:type :invoke :f :ilm-put-tagged
                     :value {:key (str "logs/dyn-" i) :body (str "ilm-ephemeral-" i)}}))
        repl-put (fn [_ _]
                   (let [i (swap! seq-id inc)]
                     {:type :invoke :f :repl-put
                      :value {:key (str "prod/dyn-" (+ 4 (mod i 4)))
                              :body (str "repl-payload-" i)}}))
        repl-del (fn [_ _]
                   {:type :invoke :f :repl-delete
                    :value {:key (str "prod/dyn-" (rand-int 4))}})
        site-put (fn [_ _]
                   (let [i (swap! seq-id inc)]
                     {:type :invoke :f :site-repl-put
                      :value {:key (str "site/dyn-" (mod i 8)) :body (str "site-payload-" i)}}))
        bitrot-put (fn [_ _]
                     (let [i (swap! seq-id inc)]
                       {:type :invoke :f :bitrot-put
                        :value {:key (str "healthy/dyn-" (mod i 4))
                                :seed (+ 10000 i)
                                :size non-inline-size}}))
        poll-op (fn [_ _] {:type :invoke :f :telemetry-poll})]
    {:client (AllInOneScannerClient. nil nil nil nil nil state)
     :db-env all-six-scanner-env
     :silent-bitrot-buckets [(:bitrot-heal all-in-one-buckets)
                             (:usage-ilm all-in-one-buckets)
                             (:bucket-repl all-in-one-buckets)]
     :generator (gen/mix [fg-put fg-put fg-get fg-get fg-range fg-list fg-del
                          ilm-put repl-put repl-del site-put bitrot-put poll-op])
     :final-generator (gen/phases
                       (gen/once {:type :invoke :f :all-in-one-fence})
                       (gen/sleep 5)
                       (gen/once {:type :invoke :f :all-in-one-verify}))
     :checker (scanner-all-responsibilities-checker
               {:required-work-sources
                (or (:required-work-sources opts)
                    (cond-> [:usage :lifecycle :heal :bucket-replication :bitrot]
                      (or (topo/dual-site? opts)
                          (seq (str (:site-peer-endpoint opts))))
                      (conj :site-replication)))})}))

;; ---------------------------------------------------------------------------
;; Workload 2: :scanner-foreground-sla (4-Phase Foreground SLA Isolation)
;; ---------------------------------------------------------------------------

(defrecord ForegroundSlaClient [conn http node state]
  client/Client
  (open! [this test node]
    (let [target-node (topo/site-a-peer-for-node test node)]
      (assoc this
             :conn (make-node-s3 test target-node)
             :http (admin/make-http-client (:request-timeout-ms test 5000))
             :node target-node)))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (make-node-s3 test (first (topo/site-a-nodes test)))
              fg-bkt (:fg-traffic all-in-one-buckets)]
          (try
            (s3/ensure-bucket! c fg-bkt :versioned? false)
            (doseq [i (range 16)]
              (s3/put-object! c fg-bkt (str "sla/k-" i)
                              (s3/deterministic-payload-bytes (+ 500 i) 16384))
              (s3/put-object! c fg-bkt (str "sla/tmp-" i)
                              (s3/deterministic-payload-bytes (+ 1500 i) 16384)))
            (finally
              (s3/close-client! c)))
          (let [phase-atom (atom :baseline)
                tel-test (assoc test :telemetry-bucket fg-bkt)
                sampler (metrics/start-telemetry-sampler!
                         tel-test
                         {:interval-ms (:telemetry-interval-ms test 2000)
                          :phase-atom phase-atom
                          :output-path (or (:telemetry-output-path test) "telemetry.jsonl")})]
            (swap! state assoc :phase-atom phase-atom :sampler sampler :setup-done? true))))))

  (invoke! [_ test op]
    (let [fg-bkt (:fg-traffic all-in-one-buckets)]
      (case (:f op)
        :phase-marker
        (let [p (or (:phase op) (get-in op [:value :phase]))
              pa (:phase-atom @state)
              prev-p (when pa @pa)]
          (when pa
            (reset! pa p))
          (when (and (not= prev-p p) (:sampler @state))
            (try
              (let [tel-bkt (if (:seeded? @state) (:bucket-repl all-in-one-buckets) fg-bkt)
                    snap (metrics/collect-cluster-telemetry
                          (assoc test :telemetry-bucket tel-bkt)
                          {:phase p :http http})]
                (swap! (:samples (:sampler @state)) conj snap))
              (catch Throwable _)))
          (info "Foreground SLA entering phase" p)
          (assoc op :type :ok :phase p :value {:phase p}))

        :phase-transition
        (let [target-phase (get-in op [:value :to] :scanner-active)]
          ;; Switch @phase-atom to :transition BEFORE seeding debt or restarting nodes
          ;; so :baseline telemetry is never polluted!
          (when-let [pa (:phase-atom @state)]
            (reset! pa :transition))
          (info "Transitioning cluster to phase" target-phase ": seeding all-6 debt and enabling scanner")
          ;; Seed all 6 scanner work-source buckets & debt before enabling scanner
          (seed-all-six-responsibilities! test state)
          ;; Reconfigure cluster in-place with all 6 duties active & default production speed
          (let [reconf (rdb/reconfigure-and-restart-cluster! test all-six-scanner-env)
                tel-test (assoc test :telemetry-bucket (:bucket-repl all-in-one-buckets))]
            ;; Warm internode gRPC & bucket metadata caches across Site A nodes before Phase 2 SLA timing
            (doseq [n (topo/site-a-nodes test)]
              (let [wc (make-node-s3 test n)]
                (try
                  (dotimes [i 4]
                    (try (s3/get-object! wc fg-bkt (str "sla/k-" i)) (catch Throwable _)))
                  (finally
                    (s3/close-client! wc)))))
            ;; Capture the initial boundary snapshot for target-phase FIRST, then switch @phase-atom
            (when-let [s (:sampler @state)]
              (let [snap (metrics/collect-cluster-telemetry tel-test {:phase target-phase :http http})]
                (swap! (:samples s) conj snap)))
            (when-let [pa (:phase-atom @state)]
              (reset! pa target-phase))
            (assoc op :type :ok :phase :transition :value reconf)))

        :put
        (timed-op op
          (fn []
            (let [{:keys [key seed size]} (:value op)
                  payload (s3/deterministic-payload-bytes (or seed 1) (or size 16384))]
              (try
                (let [res (s3/put-object! conn fg-bkt key payload)]
                  (assoc op :type :ok :value {:key key :etag (:etag res)}))
                (catch Throwable e (write-err op e))))))

        :get
        (timed-op op
          (fn []
            (let [{:keys [key]} (:value op)]
              (try
                (let [res (s3/get-object! conn fg-bkt key)]
                  (assoc op :type :ok :value {:key key :bytes (alength ^bytes (:bytes res))}))
                (catch Throwable e
                  (if (= :not-found (:class (s3/classify-exception e)))
                    (assoc op :type :ok :value {:key key :found? false})
                    (read-err op e)))))))

        :head
        (timed-op op
          (fn []
            (let [{:keys [key]} (:value op)]
              (try
                (let [res (s3/head-object! conn fg-bkt key)]
                  (assoc op :type :ok :value {:key key :content-length (:content-length res)}))
                (catch Throwable e
                  (if (= :not-found (:class (s3/classify-exception e)))
                    (assoc op :type :ok :value {:key key :found? false})
                    (read-err op e)))))))

        :list
        (timed-op op
          (fn []
            (try
              (let [items (s3/list-objects! conn fg-bkt :prefix "sla/")]
                (assoc op :type :ok :value {:count (count items)}))
              (catch Throwable e (read-err op e)))))

        :delete
        (timed-op op
          (fn []
            (let [{:keys [key]} (:value op)]
              (try
                (s3/delete-object! conn fg-bkt key)
                (assoc op :type :ok :value {:key key})
                (catch Throwable e (write-err op e))))))

        :telemetry-summary
        (let [tel-bkt (if (:seeded? @state) (:bucket-repl all-in-one-buckets) fg-bkt)
              final-snap (metrics/collect-cluster-telemetry
                          (assoc test :telemetry-bucket tel-bkt)
                          {:phase :recovery :http http})
              raw-samples (conj (vec (metrics/stop-telemetry-sampler! (:sampler @state))) final-snap)
              _ (swap! state dissoc :sampler)
              by-phase (into {}
                             (for [[p snaps] (group-by #(or (:phase %) :default) raw-samples)]
                               [p (metrics/telemetry-delta-summary snaps)]))]
          (assoc op :type :ok :value {:sample-count (count raw-samples)
                                      :phases by-phase})))))

  (teardown! [_ _test]
    (locking state
      (when-let [s (:sampler @state)]
        (metrics/stop-telemetry-sampler! s)
        (swap! state dissoc :sampler))))

  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn- fg-mixed-generator
  "Generate steady mixed S3 foreground operations tagged with `phase`."
  [phase seq-id rate]
  (let [put-op (fn [_ _]
                 (let [i (swap! seq-id inc)
                       k (if (even? i)
                           (str "sla/k-" (mod (quot i 2) 16))
                           (str "sla/tmp-" (mod (quot i 2) 16)))]
                   {:type :invoke :f :put :phase phase
                    :value {:key k :seed i :size 16384}}))
        get-op (fn [_ _]
                 {:type :invoke :f :get :phase phase
                  :value {:key (str "sla/k-" (rand-int 16))}})
        head-op (fn [_ _]
                  {:type :invoke :f :head :phase phase
                   :value {:key (str "sla/k-" (rand-int 16))}})
        list-op (fn [_ _] {:type :invoke :f :list :phase phase})
        del-op (fn [_ _]
                 (let [i (swap! seq-id inc)]
                   {:type :invoke :f :delete :phase phase
                    :value {:key (str "sla/tmp-" (mod i 16))}}))]
    (->> (gen/mix [get-op get-op get-op put-op put-op head-op list-op del-op])
         (gen/stagger (/ 1.0 (max 1.0 (double rate)))))))

(defn scanner-foreground-sla-workload
  "4-phase Foreground SLA isolation workload:
     Phase 1 (`:baseline`)       -> Scanner OFF (reference latency & throughput)
     Phase 2 (`:scanner-active`) -> Dynamic in-place restart with all 6 Scanner
                                    duties ON + seeded debt (`RUSTFS_SCANNER_SPEED=default`)
     Phase 3 (`:scanner-fault`)  -> Concurrent scanner + configured nemesis faults
     Phase 4 (`:recovery`)       -> Post-heal recovery SLA & concurrency check."
  [opts]
  (let [state (atom {:seeded? false})
        seq-id (atom 0)
        rate (:rate opts 20)
        baseline-secs (max 10 (long (:baseline-secs opts 60)))
        total-secs (max 60 (long (:time-limit opts 240)))
        active-secs (max 20 (quot total-secs 2))
        fault-secs (max 15 (quot total-secs 4))
        recovery-secs (max 15 (quot total-secs 4))]
    {:client (ForegroundSlaClient. nil nil nil state)
     :db-env scanner-disabled-env
     :silent-bitrot-buckets [(:bitrot-heal all-in-one-buckets)]
     :generator (fg-mixed-generator :baseline seq-id rate)
     :phased-generator-fn
     (fn [_test-opts nem-pkg recovery-gen]
       (let [p1-gen (->> (fg-mixed-generator :baseline seq-id rate)
                         (gen/time-limit baseline-secs)
                         gen/clients)
             p2-gen (->> (fg-mixed-generator :scanner-active seq-id rate)
                         (gen/time-limit active-secs)
                         gen/clients)
             p3-client (->> (fg-mixed-generator :scanner-fault seq-id rate)
                            (gen/time-limit fault-secs))
             p3-gen (if-let [nem-gen (:generator nem-pkg)]
                      (gen/nemesis (gen/time-limit fault-secs nem-gen) p3-client)
                      (gen/clients p3-client))
             p4-gen (->> (fg-mixed-generator :recovery seq-id rate)
                         (gen/time-limit recovery-secs)
                         gen/clients)]
         (gen/phases
          (gen/log "Phase 1/4: Baseline foreground traffic (Data Scanner OFF)")
          (gen/clients (gen/once {:type :invoke :f :phase-marker :phase :baseline :value {:phase :baseline}}))
          p1-gen

          (gen/log "Phase 1 -> 2: Seeding all-6 scanner debt and enabling Data Scanner in-place")
          (gen/clients (gen/once {:type :invoke :f :phase-transition :value {:to :scanner-active}}))
          (gen/clients (gen/once {:type :invoke :f :phase-marker :phase :scanner-active :value {:phase :scanner-active}}))

          (gen/log "Phase 2/4: Steady-state foreground traffic with all 6 Scanner duties active")
          p2-gen

          (gen/log "Phase 3/4: Foreground traffic with active Scanner + injected faults")
          (gen/clients (gen/once {:type :invoke :f :phase-marker :phase :scanner-fault :value {:phase :scanner-fault}}))
          p3-gen

          recovery-gen

          (gen/log "Phase 4/4: Post-heal recovery foreground SLA & scanner concurrency check")
          (gen/clients (gen/once {:type :invoke :f :phase-marker :phase :recovery :value {:phase :recovery}}))
          p4-gen

          (gen/log "Collecting final per-phase telemetry summary")
          (gen/clients (gen/once {:type :invoke :f :telemetry-summary})))))
     :checker (sla/foreground-sla-checker
               (assoc (select-keys opts [:sla-p99-ratio :sla-p99-ms :sla-min-tput-ratio :required-work-sources])
                      :required-work-sources
                      (or (:required-work-sources opts)
                          (cond-> [:usage :lifecycle :heal :bucket-replication :bitrot]
                            (or (topo/dual-site? opts)
                                (seq (str (:site-peer-endpoint opts))))
                            (conj :site-replication)))))}))

(def scanner-all-in-one-workloads
  {:scanner-all-responsibilities scanner-all-responsibilities-workload
   :scanner-foreground-sla       scanner-foreground-sla-workload})
