(ns rustfs.jepsen.advanced-checkers
  "Dedicated Jepsen checkers for the 11 advanced chaos & upgrade workloads:
    1. rolling-upgrade-rollback-checker      (#6747, #5922, #8003, #9815, #9892)
    2. cross-pool-lock-and-dual-commit-checker (#9081)
    3. ec1-rejoin-and-double-fault-checker   (#9480, #8953, #9474, #9815)
    4. donor-shard-provenance-checker
    5. quota-v2-sharded-chaos-checker        (#9807)
    6. slow-lock-rpc-h2-chaos-checker        (#7962, #9811, #8843)
    7. s3-tables-rename-chaos-checker        (#9421, #8993)
    8. versioned-site-repl-bulk-purge-checker (#9068, #9670)
    9. worm-adversarial-chaos-checker
   10. fresh-cluster-mrf-no-legacy-storm-checker (#9810, #9790)
   11. bulk-delete-windowed-s3c1307-checker  (#9707, #9893, #9892-B4)
   12. delete-legacy-ambiguous-mrf-checker   (#9669)

  Every checker fails closed (`:valid? false`) on any observed invariant
  violation and returns `:valid? :unknown` (never a vacuous `true`) whenever
  required transitions, probes, or post-heal verifications were not observed."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.table-recovery :as tables]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.topology :as topo]))

(defn- ok-ops [history f]
  (filter #(and (= :ok (:type %)) (= f (:f %))) history))

(defn- completed-ops [history f]
  (filter #(and (#{:ok :fail :info} (:type %)) (= f (:f %))) history))

(defn- error-status-code [op]
  (let [err (:error op)]
    (when (sequential? err)
      (second err))))

(defn- error-code-str [op]
  (let [err (:error op)]
    (when (sequential? err)
      (nth err 2 nil))))

(defn- http-503? [op]
  (let [v (:value op)
        status (or (when (map? v) (:status v)) (error-status-code op))
        code (or (when (map? v) (:code v)) (error-code-str op))]
    (boolean
     (or (and (map? v) (true? (:http-503? v)))
         (= 503 status)
         (contains? #{"ServiceUnavailable" "SlowDown"} code)))))

(defn- http-500? [op]
  (let [v (:value op)
        status (or (when (map? v) (:status v)) (error-status-code op))
        code (or (when (map? v) (:code v)) (error-code-str op))]
    (boolean
     (or (= 500 status)
         (= "InternalError" code)))))

;; ---------------------------------------------------------------------------
;; 1. Rolling Upgrade & Rollback Checker (#6747, #5922, #8003, #9815)
;; ---------------------------------------------------------------------------

(defn rolling-upgrade-rollback-checker
  "Verifies mixed-version rolling upgrade (`old -> new`) and rolling rollback
  (`new -> old`):
    1. Both upgrade (`:upgrade-node`) and rollback (`:rollback-node`) transitions
       must be observed (otherwise `:valid? :unknown`).
    2. Zero HTTP 503 GET responses on surviving nodes across all mixed-version windows.
    3. `/minio/health/cluster` returns HTTP 200 whenever quorum holds.
    4. 100% bit-exact SHA-256 preservation of all live acknowledged objects across
       mid-run reads and post-heal verification on every node."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [upgrade-ops (filter #(and (= :nemesis (:process %))
                                      (= :upgrade-node (:f %))
                                      (= :info (:type %))
                                      (map? (:value %))
                                      (not (:skipped? (:value %))))
                                history)
            rollback-ops (filter #(and (= :nemesis (:process %))
                                       (= :rollback-node (:f %))
                                       (= :info (:type %))
                                       (map? (:value %))
                                       (not (:skipped? (:value %))))
                                 history)
            by-key (rcheck/mutation-intervals history #{:upgrade-put :upgrade-delete})
            ok-puts (ok-ops history :upgrade-put)
            get-503-errors
            (for [op (completed-ops history :upgrade-get)
                  :when (http-503? op)]
              {:type :mixed-version-get-503
               :index (:index op)
               :key (get-in op [:value :key])
               :error (:error op)})
            mid-read-errors
            (for [op (rcheck/paired-ok-ops history #{:upgrade-get})
                  :let [{:keys [key found? sha256]} (:value op)
                        key-intervals (get by-key key)
                        put-intervals (filterv #(= :upgrade-put (:f %)) key-intervals)
                        has-del? (some #(= :upgrade-delete (:f %)) key-intervals)]
                  :when (seq key-intervals)
                  :let [{:keys [valid-shas must-exist? unknown-write?]}
                        (rcheck/visible-write-shas put-intervals (:start op) (:index op))
                        err (cond
                              (and (not found?) must-exist? (not has-del?))
                              {:type :upgrade-acknowledged-key-lost :key key :index (:index op)}

                              (and found? (not unknown-write?) (seq valid-shas)
                                   (not (contains? valid-shas sha256)))
                              {:type :upgrade-payload-corrupted
                               :key key :index (:index op) :expected valid-shas :actual sha256})]
                  :when err]
              err)
            health-probes (ok-ops history :cluster-health-probe)
            health-errors
            (for [op health-probes
                  :let [{:keys [endpoint cluster-status quorum-holds?]} (:value op)]
                  :when (and (not (false? quorum-holds?))
                             (not= 200 cluster-status))]
              {:type :cluster-health-not-200-with-quorum
               :endpoint endpoint :status cluster-status :index (:index op)})
            ovr-tag-completed (completed-ops history :upgrade-overwrite-and-tag)
            ovr-tag-ok (ok-ops history :upgrade-overwrite-and-tag)
            ovr-tag-errors
            (concat
             (for [op ovr-tag-completed
                   :when (http-503? op)]
               {:type :mixed-version-overwrite-tag-503
                :index (:index op)
                :key (get-in op [:value :key])
                :error (:error op)})
             (for [op ovr-tag-ok
                   :let [{:keys [key expected-sha256 actual-sha256 stale-sha256 stale-rollback?
                                 expected-tag-count get-tag-count head-tag-count
                                 expected-tags actual-tags]} (:value op)]
                   err (cond-> []
                         (or (true? stale-rollback?)
                             (and stale-sha256 actual-sha256
                                  (not= stale-sha256 expected-sha256)
                                  (= actual-sha256 stale-sha256)))
                         (conj {:type :upgrade-overwrite-undo-stale-rollback
                                :index (:index op) :key key
                                :expected expected-sha256 :stale stale-sha256 :actual actual-sha256})

                         (and expected-sha256 actual-sha256 (not= expected-sha256 actual-sha256)
                              (not= actual-sha256 stale-sha256))
                         (conj {:type :upgrade-overwrite-payload-mismatch
                                :index (:index op) :key key
                                :expected expected-sha256 :actual actual-sha256})

                         (and (number? expected-tag-count) (not= expected-tag-count get-tag-count))
                         (conj {:type :upgrade-get-tag-count-mismatch
                                :index (:index op) :key key
                                :expected expected-tag-count :actual get-tag-count})

                         (and (number? expected-tag-count) (not= expected-tag-count head-tag-count))
                         (conj {:type :upgrade-head-tag-count-mismatch
                                :index (:index op) :key key
                                :expected expected-tag-count :actual head-tag-count})

                         (and (map? expected-tags) (map? actual-tags) (not= expected-tags actual-tags))
                         (conj {:type :upgrade-tags-mismatch
                                :index (:index op) :key key
                                :expected expected-tags :actual actual-tags}))]
               err))
            verifies (ok-ops history :upgrade-final-verify)
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects tagged-objects cluster-health-status]} (:value op)]
                   err (concat
                        (when (and (some? cluster-health-status) (not= 200 cluster-health-status))
                          [{:type :cluster-health-not-200-with-quorum
                            :endpoint endpoint :status cluster-health-status}])
                        (for [[k tobj] (or tagged-objects {})
                              :let [{:keys [found? sha256 expected-sha256
                                            expected-tag-count get-tag-count head-tag-count
                                            expected-tags actual-tags]} tobj]
                              e (cond-> []
                                  (not found?)
                                  (conj {:type :upgrade-tagged-object-lost :endpoint endpoint :key k})

                                  (and found? expected-sha256 (not= expected-sha256 sha256))
                                  (conj {:type :upgrade-overwrite-payload-mismatch
                                         :endpoint endpoint :key k :expected expected-sha256 :actual sha256})

                                  (and found? (number? expected-tag-count) (not= expected-tag-count get-tag-count))
                                  (conj {:type :upgrade-get-tag-count-mismatch
                                         :endpoint endpoint :key k :expected expected-tag-count :actual get-tag-count})

                                  (and found? (number? expected-tag-count) (not= expected-tag-count head-tag-count))
                                  (conj {:type :upgrade-head-tag-count-mismatch
                                         :endpoint endpoint :key k :expected expected-tag-count :actual head-tag-count})

                                  (and found? (map? expected-tags) (map? actual-tags) (not= expected-tags actual-tags))
                                  (conj {:type :upgrade-tags-mismatch
                                         :endpoint endpoint :key k :expected expected-tags :actual actual-tags}))]
                          e)
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (rcheck/terminal-candidates intervals)
                                    put-cands (filter #(= :upgrade-put (:f %)) candidates)
                                    valid-shas (set (keep rcheck/candidate-sha256 put-cands))
                                    can-be-absent? (or (empty? acked)
                                                       (some #(= :upgrade-delete (:f %)) candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :let [e (cond
                                        (and (not found?) (not can-be-absent?))
                                        {:type :upgrade-acknowledged-key-lost :endpoint endpoint :key k}

                                        (and found? (empty? put-cands) (seq acked))
                                        {:type :upgrade-deleted-key-resurrected :endpoint endpoint :key k}

                                        (and found? (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                        {:type :upgrade-payload-corrupted
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)
                     tagged-obs (keep #(get-in % [:value :tagged-objects]) verifies)]
                 (concat
                  (when-not (apply = obs)
                    [{:type :upgrade-cross-node-divergence
                      :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}])
                  (when (and (> (count tagged-obs) 1) (not (apply = tagged-obs)))
                    [{:type :upgrade-tagged-cross-node-divergence
                      :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}])))))
            upgrade-observed? (or (seq upgrade-ops)
                                  (some #(true? (get-in % [:value :upgrade-observed?])) verifies))
            rollback-observed? (or (seq rollback-ops)
                                   (some #(true? (get-in % [:value :rollback-observed?])) verifies))
            errors (vec (concat get-503-errors mid-read-errors health-errors ovr-tag-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (not upgrade-observed?)
                       (not rollback-observed?)
                       (empty? ok-puts)
                       (empty? health-probes)
                       (empty? verifies)) :unknown
                   :else true)
         :upgrade-transitions (count upgrade-ops)
         :rollback-transitions (count rollback-ops)
         :ok-puts (count ok-puts)
         :overwrite-tag-probes (count ovr-tag-ok)
         :health-probes (count health-probes)
         :verified-endpoints (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 2. Cross-Pool Lock Hygiene & Dual-Commit Checker (#9081)
;; ---------------------------------------------------------------------------

(defn- version-pair? [[key id]]
  (and (string? key) (not (str/blank? key)) (string? id) (not (str/blank? id))))

(defn cross-pool-lock-and-dual-commit-checker
  "Check each recovered coordinator's paginated LIST against acknowledged
  PUT and conditional MPU versions. Pair disk evidence with configured pools."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [nodes (:nodes test)
            pools (:pools test)
            width (get-in topo/topologies [(:topology test) :nodes])
            endpoints (mapv #(topo/endpoint-url % (:s3-port test 9000)) nodes)
            pool-of (when width (zipmap endpoints (map #(quot % width) (range))))
            writes (concat (ok-ops history :xpool-put) (ok-ops history :xpool-ifmatch-mpu))
            acked (map (comp (juxt :key :version-id) :value) writes)
            required (set (filter version-pair? acked))
            reads (filter #(true? (get-in % [:value :found?])) (ok-ops history :xpool-get))
            worm (map :value (ok-ops history :xpool-worm-rebalance-probe))
            finals (map :value (ok-ops history :xpool-final-verify))
            locks (map :value (ok-ops history :xpool-lock-verify))
            covered? (fn [rows] (and (seq endpoints) (= (frequencies endpoints)
                                                         (frequencies (map :endpoint rows)))))
            multi? (and width (number? pools) (>= pools 2) (= (* width pools) (count nodes))
                        (covered? finals) (every? #(= pools (:pool-count %)) finals))
            locks? (and (covered? locks) (every? #(and (true? (:top-locks-checked? %))
                                                      (sequential? (:leaked-locks %))) locks))
            lists (for [{:keys [endpoint listed-versions]} finals :when (sequential? listed-versions)]
                    [endpoint (mapv (juxt :key :version-id) listed-versions)])
            placements (reduce (fn [acc {:keys [endpoint placed-versions]}]
                                 (if-let [pool (get pool-of endpoint)]
                                   (reduce #(update %1 %2 (fnil conj #{}) pool) acc placed-versions)
                                   acc)) {} finals)
            placement? (and multi? (every? #(sequential? (:placed-versions %)) finals)
                            (seq required) (every? #(contains? placements %) required))
            errors (vec
                    (concat
                     (for [w worm :when (:worm-delete-succeeded? w)]
                       {:type :xpool-worm-unauthorized-delete :key (:key w)})
                     (for [{:keys [endpoint leaked-locks]} locks :when (seq leaked-locks)]
                       {:type :orphan-cross-pool-locks :endpoint endpoint :locks leaked-locks})
                     (for [[ep pairs] lists [pair n] (frequencies pairs) :when (> n 1)]
                       {:type :duplicate-version-across-pools :endpoint ep :version pair})
                     (for [[pair seen] placements :when (> (count seen) 1)]
                       {:type :duplicate-version-across-pools :pools seen :version pair})
                     (for [[ep pairs] lists :let [lost (remove (set pairs) required)]
                           :when (and (every? version-pair? pairs) (seq lost))]
                       {:type :xpool-acknowledged-version-lost :endpoint ep :examples (vec (take 5 lost))})
                     (for [{:keys [endpoint worm-checks]} finals w worm-checks
                           :when (or (false? (:found? w)) (false? (:sha-ok? w)))]
                       {:type :xpool-worm-object-lost-or-corrupt :endpoint endpoint :key (:key w)})
                     (when (> (count (set (map (comp set second) (filter #(every? version-pair? (second %)) lists)))) 1)
                       [{:type :xpool-cross-node-divergence}])))]
        {:valid? (cond
                   (seq errors) false
                   (and placement? locks? (seq reads) (every? version-pair? acked)
                        (= (count lists) (count endpoints)) (every? #(every? version-pair? (second %)) lists)
                        (some #(and (false? (:worm-delete-succeeded? %)) (#{403 409} (:reject-status %))) worm)
                        (every? #(some (fn [w] (and (:found? w) (:sha-ok? w))) (:worm-checks %)) finals)) true
                   :else :unknown)
         :multi-pool-verified? (boolean multi?) :pool-placement-verified? (boolean placement?)
         :cross-pool-writes (count writes) :cross-pool-reads (count reads)
         :verified-endpoints (count (distinct (map :endpoint finals)))
         :top-locks-checked? (boolean locks?) :errors errors}))))

;; ---------------------------------------------------------------------------
;; 3. EC:1 (3x1) Degraded Delete, Health & Stale-Rejoin Double-Fault Checker
;;    (#9480, #8953, #9474, #9815)
;; ---------------------------------------------------------------------------

(defn ec1-rejoin-and-double-fault-checker
  "Verifies `3x1` EC:1 resilience across single-node degradation, stale `pool.bin`
  rejoin, and second-drive replacement recovery:
    1. Non-existent `DELETE` while degraded never returns HTTP 500 (`#9474`).
    2. `/minio/health/cluster` returns HTTP 200 during 1-node loss (`#9815`).
    3. Stale-disk rejoin transition was observed (`:rejoin-stale-node` or `:rejoin-observed?`).
    4. All acknowledged keys read back bit-exact SHA-256 across all nodes post-heal."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [by-key (rcheck/mutation-intervals history #{:ec1-put})
            ok-puts (ok-ops history :ec1-put)
            del-ops (completed-ops history :ec1-delete-nonexistent)
            del-500-errors
            (for [op del-ops
                  :when (http-500? op)]
              {:type :degraded-delete-nonexistent-500
               :index (:index op)
               :key (get-in op [:value :key])
               :status (or (get-in op [:value :status]) (error-status-code op))
               :error (:error op)})
            health-probes (ok-ops history :ec1-health-probe)
            health-errors
            (for [op health-probes
                  :let [{:keys [endpoint cluster-status quorum-holds?]} (:value op)]
                  :when (and (not (false? quorum-holds?)) (not= 200 cluster-status))]
              {:type :ec1-cluster-health-not-200
               :endpoint endpoint :status cluster-status :index (:index op)})
            rejoin-ops (filter #(and (= :nemesis (:process %))
                                     (= :rejoin-stale-node (:f %))
                                     (= :info (:type %))
                                     (some? (get-in % [:value :rejoined-node])))
                               history)
            verifies (ok-ops history :ec1-final-verify)
            rejoin-observed? (or (seq rejoin-ops)
                                 (some #(true? (get-in % [:value :rejoin-observed?])) verifies))
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint objects cluster-health-status]} (:value op)]
                   err (concat
                        (when (and (some? cluster-health-status) (not= 200 cluster-health-status))
                          [{:type :ec1-cluster-health-not-200
                            :endpoint endpoint :status cluster-health-status}])
                        (for [[k intervals] by-key
                              :let [{:keys [acked candidates]} (rcheck/terminal-candidates intervals)
                                    valid-shas (set (keep rcheck/candidate-sha256 candidates))
                                    obs (get objects k)
                                    found? (boolean (:found? obs))]
                              :when (seq acked)
                              :let [e (cond
                                        (not found?)
                                        {:type :ec1-acknowledged-key-lost :endpoint endpoint :key k}

                                        (and (seq valid-shas) (not (contains? valid-shas (:sha256 obs))))
                                        {:type :ec1-payload-corrupted
                                         :endpoint endpoint :key k :expected valid-shas :actual (:sha256 obs)})]
                              :when e]
                          e))]
               err)
             (when (> (count verifies) 1)
               (let [obs (mapv #(get-in % [:value :objects]) verifies)]
                 (when-not (apply = obs)
                   [{:type :ec1-cross-node-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))
            errors (vec (concat del-500-errors health-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? ok-puts)
                       (empty? del-ops)
                       (empty? health-probes)
                       (not rejoin-observed?)
                       (empty? verifies)) :unknown
                   :else true)
         :ok-puts (count ok-puts)
         :degraded-delete-probes (count del-ops)
         :health-probes (count health-probes)
         :rejoin-observed? (boolean rejoin-observed?)
         :verified-endpoints (count verifies)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 4. Equal-Length Donor Shard Provenance Checker
;; ---------------------------------------------------------------------------

(defn donor-shard-provenance-checker
  "Require an actual substitution, a read of that target before deep heal,
  independent disk evidence and a successful final read from every endpoint."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [pairs (into {} (map (fn [{:keys [value]}] [(:target-key value) value]))
                        (ok-ops history :seed-target-donor-pair))
            gets (ok-ops history :provenance-get)
            heal (last (ok-ops history :provenance-deep-heal))
            {:keys [key swap-details during heal-complete? heal-status heal-summary
                    physical-shard-check]} (:value heal)
            {:keys [target-key donor-key target-sha256]} (get pairs key)
            {:keys [target-part donor-part node target-shard-sha256 donor-shard-sha256]} swap-details
            current (:current-shard-sha256 physical-shard-check)
            swapped? (and (true? (:swapped? swap-details)) target-key donor-key
                          (some #{node} (:nodes test))
                          (str/includes? (str target-part) (str "/" target-key "/"))
                          (str/includes? (str donor-part) (str "/" donor-key "/"))
                          (not (str/blank? target-shard-sha256)) (not (str/blank? donor-shard-sha256))
                          (not= target-shard-sha256 donor-shard-sha256))
            checked? (and swapped? (true? (:physical-shard-checked? physical-shard-check))
                          (= node (:node physical-shard-check)) (= target-part (:target-part physical-shard-check))
                          (= target-shard-sha256 (:original-target-shard-sha256 physical-shard-check))
                          (= donor-shard-sha256 (:donor-shard-sha256 physical-shard-check))
                          (not (str/blank? current)))
            complete? (and (true? heal-complete?) (number? heal-status) (<= 200 heal-status 299))
            after (when heal (next (drop-while #(not= heal %) history)))
            finals (map :value (ok-ops after :provenance-final-get))
            endpoints (map #(topo/endpoint-url % (:s3-port test 9000)) (:nodes test))
            errors (vec
                    (concat
                     (for [{:keys [key sha256]} (concat (map :value gets) [(assoc during :key key)] finals)
                           :let [pair (pairs key)]
                           :when (and pair sha256 (not= (:target-sha256 pair) sha256))]
                       {:type (if (= (:donor-sha256 pair) sha256)
                                :donor-shard-bytes-served-as-200 :provenance-get-corrupt-200)
                        :key key :actual sha256})
                     (when (and complete? checked? (not= current target-shard-sha256))
                       (cond-> [{:type (if (= current donor-shard-sha256)
                                         :swapped-shard-still-contains-donor-bytes
                                         :swapped-shard-not-physically-repaired)
                                 :details physical-shard-check}]
                         (= "verified_healthy" heal-summary)
                         (conj {:type :deep-heal-false-verified-healthy-on-swapped-shard})))
                     (for [f finals :when (and (= key (:key f)) (false? (:found? f)))]
                       {:type :provenance-target-missing :endpoint (:endpoint f) :key key})))]
        {:valid? (cond
                   (seq errors) false
                   (and checked? complete? (seq gets) (seq endpoints) (seq target-sha256)
                        (or (and (= 200 (:status during)) (= target-sha256 (:sha256 during)))
                            (#{404 409 500 503} (:status during)))
                        (= (frequencies endpoints) (frequencies (map :endpoint finals)))
                        (every? #(and (= key (:key %)) (true? (:found? %))
                                      (= target-sha256 (:sha256 %))) finals)) true
                   :else :unknown)
         :seeded-pairs (count pairs) :swap-observed? (boolean swapped?)
         :physical-shard-verified? (boolean (and checked? (= current target-shard-sha256)))
         :verified-endpoints (count (distinct (map :endpoint finals)))
         :provenance-gets (count gets) :errors errors}))))

;; ---------------------------------------------------------------------------
;; 5. Quota v2 Sharded Reclamation & Enforcement Chaos Checker (#9807)
;; ---------------------------------------------------------------------------

(defn- quota-exceeded-op? [op]
  ;; "quota service unavailable" is not a definite admission decision.
  (and (= :fail (:type op))
       (#{400 403 413} (error-status-code op))
       (true? (get-in op [:value :quota-exceeded?]))))

(defn quota-drift-bound-bytes
  "Explicit maximum allowed `|reported - live|` drift (and cross-node spread)
  in bytes for `quota-v2-sharded-chaos-checker`: configurable via
  `:max-quota-drift-bytes`, defaulting to `min(256 KiB, max(4 KiB, 5% of limit))`."
  [limit-bytes opts]
  (if-let [explicit (:max-quota-drift-bytes opts)]
    (long explicit)
    (let [lim (long (or limit-bytes 0))]
      (if (pos? lim)
        (min (* 256 1024) (max 4096 (quot lim 20)))
        (* 256 1024)))))

(defn quota-v2-sharded-chaos-checker
  "Verifies sharded v2 hard bucket quota under high-concurrency PUT, `UploadPart`,
  trailing-slash keys, over-quota probes, deletes, and faults (`#9807`):
    1. Zero false `QuotaExceeded` rejections when live committed bytes + write size
       are strictly below 50% of the configured quota limit.
    2. Explicit `:over-quota-probe? true` writes exceeding hard quota MUST be
       rejected (zero over-quota writes admitted above the hard limit).
    3. Post-heal verification across ALL nodes asserts reported and live bytes
       stay within the hard limit, `|reported - live|` drift stays within an
       explicit bound, and all nodes converge."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [write-fs #{:qv2-put :qv2-upload-part :qv2-trailing-slash-put}
            write-ops (filter #(and (#{:ok :fail :info} (:type %))
                                    (contains? write-fs (:f %)))
                              history)
            ok-writes (filter #(= :ok (:type %)) write-ops)
            over-quota-probes (filter #(true? (get-in % [:value :over-quota-probe?])) write-ops)
            over-quota-rejections (filter #(and (quota-exceeded-op? %)
                                                (number? (get-in % [:value :limit-bytes]))
                                                (> (get-in % [:value :write-bytes] 0)
                                                   (get-in % [:value :limit-bytes]))
                                                (= "qv2/over-quota-post-heal" (get-in % [:value :key])))
                                          over-quota-probes)
            false-quota-errors
            (for [op write-ops
                  :let [{:keys [key over-quota-probe? limit-bytes live-bytes-before write-bytes]} (:value op)]
                  :when (and (not (true? over-quota-probe?))
                             (quota-exceeded-op? op)
                             (number? limit-bytes) (pos? limit-bytes)
                             (number? live-bytes-before)
                             (< (+ live-bytes-before (long (or write-bytes 0)))
                                (* 0.5 limit-bytes)))]
              {:type :false-quota-exceeded-below-half-limit
               :f (:f op) :key key :index (:index op)
               :live-bytes live-bytes-before :write-bytes (or write-bytes 0) :limit-bytes limit-bytes})
            over-quota-write-errors
            (for [op ok-writes
                  :let [{:keys [key over-quota-probe? limit-bytes live-bytes-after]} (:value op)]
                  :when (or (true? over-quota-probe?)
                            (and (number? limit-bytes) (pos? limit-bytes)
                                 (number? live-bytes-after)
                                 (> live-bytes-after limit-bytes)))]
              {:type :over-quota-write-admitted
               :f (:f op) :key key :index (:index op)
               :live-bytes-after live-bytes-after :limit-bytes limit-bytes})
            verifies (ok-ops history :qv2-final-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)
            effective-limit (some #(let [l (get-in % [:value :limit-bytes])]
                                     (when (and (number? l) (pos? l)) (long l)))
                                  live-verifies)
            drift-bound (quota-drift-bound-bytes effective-limit (merge (when (map? test) test) opts))
            drifts (vec (keep (fn [op]
                                (let [{:keys [reported-used-bytes live-committed-bytes]} (:value op)]
                                  (when (and (number? reported-used-bytes) (number? live-committed-bytes))
                                    (Math/abs (- (long reported-used-bytes) (long live-committed-bytes))))))
                              live-verifies))
            max-observed-drift (when (seq drifts) (apply max drifts))
            verify-errors
            (concat
             (for [op live-verifies
                   :let [{:keys [endpoint limit-bytes reported-used-bytes live-committed-bytes
                                 over-quota-admitted-count false-quota-exceeded-count]} (:value op)
                         op-bound (quota-drift-bound-bytes (or limit-bytes effective-limit)
                                                           (merge (when (map? test) test) opts))
                         drift (when (and (number? reported-used-bytes) (number? live-committed-bytes))
                                 (Math/abs (- (long reported-used-bytes) (long live-committed-bytes))))]
                   err (cond-> []
                         (and (number? limit-bytes) (pos? limit-bytes)
                              (or (and (number? reported-used-bytes) (> reported-used-bytes limit-bytes))
                                  (and (number? live-committed-bytes) (> live-committed-bytes limit-bytes))))
                         (conj {:type :post-heal-usage-exceeds-hard-quota
                                :endpoint endpoint :reported reported-used-bytes
                                :live live-committed-bytes :limit limit-bytes})

                         (and (some? drift) (> drift op-bound))
                         (conj {:type :quota-reported-live-drift-exceeded
                                :endpoint endpoint :reported reported-used-bytes
                                :live live-committed-bytes :drift-bytes drift :max-drift-bytes op-bound})

                         (pos? (long (or over-quota-admitted-count 0)))
                         (conj {:type :over-quota-write-admitted
                                :endpoint endpoint :count over-quota-admitted-count})

                         (pos? (long (or false-quota-exceeded-count 0)))
                         (conj {:type :false-quota-exceeded-below-half-limit
                                :endpoint endpoint :count false-quota-exceeded-count}))]
               err)
             (when (> (count live-verifies) 1)
               (let [eps (mapv #(get-in % [:value :endpoint]) live-verifies)
                     live-vals (vec (keep #(let [v (get-in % [:value :live-committed-bytes])]
                                             (when (number? v) (long v)))
                                          live-verifies))
                     rep-vals (vec (keep #(let [v (get-in % [:value :reported-used-bytes])]
                                            (when (number? v) (long v)))
                                         live-verifies))
                     rep-spread (when (> (count rep-vals) 1)
                                  (- (apply max rep-vals) (apply min rep-vals)))]
                 (cond-> []
                   (and (> (count live-vals) 1) (not (apply = live-vals)))
                   (conj {:type :quota-cross-node-live-divergence
                          :endpoints eps :live-bytes live-vals})

                   (and (some? rep-spread) (> rep-spread drift-bound))
                   (conj {:type :quota-cross-node-reported-divergence
                          :endpoints eps :reported-bytes rep-vals
                          :spread-bytes rep-spread :max-drift-bytes drift-bound})))))
            has-limit? (boolean (some? effective-limit))
            has-reported? (and (seq live-verifies)
                               (every? #(and (number? (get-in % [:value :reported-used-bytes]))
                                             (number? (get-in % [:value :live-committed-bytes])))
                                       live-verifies))
            expected-eps (map #(topo/endpoint-url % (:s3-port test 9000)) (:nodes test))
            expected-limit (:quota-limit-bytes test (* 16 1024 1024))
            verified-eps (for [{:keys [value]} live-verifies
                               :when (and (admin/quota-evidence? (:bucket test) 2 expected-limit value)
                                          (integer? (:live-committed-bytes value))
                                          (<= 0 (:live-committed-bytes value)))]
                           (:endpoint value))
            all-nodes-verified? (and (seq expected-eps)
                                     (= (frequencies expected-eps) (frequencies verified-eps))
                                     (= (count expected-eps) (count (completed-ops history :qv2-final-verify)))
                                     (every? #(= effective-limit (get-in % [:value :limit-bytes])) live-verifies)
                                     (every? #(every? (fn [k] (let [n (get-in % [:value k])]
                                                                (and (integer? n) (<= 0 n))))
                                                      [:reported-used-bytes :live-committed-bytes]) live-verifies))
            errors (vec (concat false-quota-errors over-quota-write-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? ok-writes)
                       (empty? over-quota-rejections)
                       (empty? live-verifies)
                       (not has-limit?)
                       (not has-reported?)
                       (not all-nodes-verified?)) :unknown
                   :else true)
         :ok-writes (count ok-writes)
         :over-quota-probes (count over-quota-probes)
         :over-quota-rejections (count over-quota-rejections)
         :verified-snapshots (count live-verifies)
         :verified-endpoints (count verified-eps)
         :missing-endpoints (set (remove (set verified-eps) expected-eps))
         :max-observed-drift-bytes max-observed-drift
         :drift-bound-bytes drift-bound
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 6. Slow Lock RPC & HTTP/2 Streaming Chaos Checker (#7962, #9811, #8843)
;; ---------------------------------------------------------------------------

(defn- cold-restart-observations
  [history nodes puts listings]
  (let [nodes (set nodes)
        transitions (filter #(and (= :nemesis (:process %))
                                  (or (= :crash-all (:f %))
                                      (and (= :info (:type %))
                                           (= :restart-all (:f %))
                                           (map? (:value %)))))
                            history)
        all-nodes? (fn [op status]
                     (let [result (:value op)]
                       (and (seq nodes)
                            (= :info (:type op))
                            (map? result)
                            (= nodes (set (keys result)))
                            (every? #{status} (vals result)))))]
    (for [[killed restarted next-transition] (partition 3 1 (concat transitions [nil]))
          :when (and (= :crash-all (:f killed)) (all-nodes? killed :killed)
                     (= :restart-all (:f restarted)) (all-nodes? restarted :started))
          :let [in-window? (fn [op]
                             (when-let [invoke (h/invocation history op)]
                               (< (:index restarted)
                                  (:index invoke)
                                  (:index op)
                                  (:index next-transition Long/MAX_VALUE))))]]
      {:index (:index restarted)
       :node-readiness (:node-readiness restarted)
       :progress? (and (some in-window? puts) (some in-window? listings))})))

(defn slow-lock-rpc-h2-chaos-checker
  "Verifies cluster resilience under `:slow-lock-peer` (exceeding 3s lock RPC
  deadline) combined with small PUTs and 16 MiB streaming GETs:
    1. Zero `ENHANCE_YOUR_CALM` HTTP/2 GOAWAY storms.
    2. Zero `internode body stalled` streaming read failures.
    3. No `namespace_lock_timeout` avalanche (bounded <= 5 timeouts).
    4. Zero corrupted 16 MiB streaming GET payloads.
    5. Quorum forward progress maintained for both small PUTs and streaming GETs.
    6. With crash-all, small PUTs and exact seeded listings during recovery.
       With crash-all alone, one signed LIST after readiness on every node."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [max-lock-timeouts (long (or (:max-lock-timeouts opts) 5))
            small-puts (ok-ops history :h2-small-put)
            stream-gets (ok-ops history :h2-stream-get)
            listings (ok-ops history :h2-list)
            faults (set (:faults test))
            cold-restart? (contains? faults :crash-all)
            readiness-required? (= #{:crash-all} faults)
            restarts (when cold-restart?
                       (cold-restart-observations history (:nodes test) small-puts listings))
            restart-progress? (when cold-restart? (boolean (some :progress? restarts)))
            node-readiness? (when readiness-required?
                              (and (seq restarts)
                                   (every? (fn [{:keys [node-readiness]}]
                                             (and (= (set (:nodes test)) (set (keys node-readiness)))
                                                  (every? #(= :ok (:list %)) (vals node-readiness))))
                                           restarts)))
            readiness-errors (for [{:keys [index node-readiness]} restarts
                                   [node sample] node-readiness
                                   :when (or (:timed-out? sample) (= :failed (:list sample)))]
                               (assoc sample :type :cold-restart-node-readiness-failed
                                      :node node :index index))
            verifies (ok-ops history :h2-log-metrics-verify)
            logs-inspected? (boolean (some #(true? (get-in % [:value :logs-inspected?])) verifies))
            stream-errors
            (for [op stream-gets
                  :let [{:keys [key found? expected-sha256 actual-sha256]} (:value op)]
                  :when (and expected-sha256 (or (not found?) (not= expected-sha256 actual-sha256)))]
              {:type :streaming-get-payload-corrupted
               :key key :expected expected-sha256 :actual actual-sha256 :index (:index op)})
            list-errors
            (for [op listings
                  :let [{:keys [expected observed]} (:value op)]
                  :when (or (empty? expected) (not= expected observed))]
              {:type :incorrect-stream-object-listing
               :expected expected :observed observed :index (:index op)})
            verify-errors
            (for [op verifies
                  :let [{:keys [goaway-calm-count internode-body-stalled-count
                                namespace-lock-timeout-count namespace-lock-avalanche?
                                quorum-progress-ok?]} (:value op)]
                  err (cond-> []
                        (pos? (long (or goaway-calm-count 0)))
                        (conj {:type :http2-enhance-your-calm-goaway-storm
                               :count goaway-calm-count})

                        (pos? (long (or internode-body-stalled-count 0)))
                        (conj {:type :internode-body-stalled
                               :count internode-body-stalled-count})

                        (or (true? namespace-lock-avalanche?)
                            (> (long (or namespace-lock-timeout-count 0)) max-lock-timeouts))
                        (conj {:type :namespace-lock-timeout-avalanche
                               :count namespace-lock-timeout-count :max-allowed max-lock-timeouts})

                        (false? quorum-progress-ok?)
                        (conj {:type :quorum-progress-stalled-under-slow-lock-peer}))]
              err)
            errors (vec (concat stream-errors list-errors readiness-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? small-puts)
                       (empty? stream-gets)
                       (empty? verifies)
                       (and cold-restart? (not restart-progress?))
                       (and readiness-required? (not node-readiness?))
                       (not logs-inspected?)) :unknown
                   :else true)
         :ok-small-puts (count small-puts)
         :ok-stream-gets (count stream-gets)
         :ok-listings (count listings)
         :cold-restart-progress? restart-progress?
         :cold-restart-node-readiness? (when readiness-required? (boolean node-readiness?))
         :cold-restarts (vec restarts)
         :logs-inspected? logs-inspected?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 7. S3 Tables Cross-Namespace Rename Crash-Recovery Checker (#9421, #8993)
;; ---------------------------------------------------------------------------

(def s3-tables-rename-chaos-checker tables/recovery-checker)

;; ---------------------------------------------------------------------------
;; 8. Versioned Site-Replication Bulk Purge Checker (#9068, #9670)
;; ---------------------------------------------------------------------------

(defn versioned-site-repl-bulk-purge-checker
  "Verifies versioned `dual-3x2` bulk `DeleteObjects` (up to 1,000 keys, with and
  without `VersionId`) and force-delete under WAN partitions/clog:
    1. Zero `ServiceUnavailable` batch delete failures.
    2. Identical `ListObjectVersions` (versions and delete markers) on Site A & Site B.
    3. Site B disk usage reclaims space after bulk hard-delete purge."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [batches (completed-ops history :site-bulk-delete-objects)
            batch-503-errors
            (for [op batches
                  :let [su-errs (get-in op [:value :service-unavailable-errors])]
                  :when (or (http-503? op) (seq su-errs))]
              {:type :bulk-delete-service-unavailable
               :index (:index op)
               :count (max 1 (count su-errs))
               :details (vec (take 8 su-errs))})
            verifies (ok-ops history :site-bulk-purge-verify)
            unconfigured? (boolean (some #(true? (get-in % [:value :unconfigured?])) verifies))
            live-verifies (remove #(get-in % [:value :unconfigured?]) verifies)
            final-snap (last live-verifies)
            fv (:value final-snap)
            norm-versions (fn [m]
                            (when (map? m)
                              {:versions (set (map (juxt :key :version-id) (or (:versions m) [])))
                               :delete-markers (set (map (juxt :key :version-id) (or (:delete-markers m) [])))}))
            site-a-set (norm-versions (:site-a-versions fv))
            site-b-set (norm-versions (:site-b-versions fv))
            verify-errors
            (when fv
              (cond-> []
                (and site-a-set site-b-set (not= site-a-set site-b-set))
                (conj {:type :site-list-object-versions-divergence
                       :site-a-count (+ (count (:versions site-a-set)) (count (:delete-markers site-a-set)))
                       :site-b-count (+ (count (:versions site-b-set)) (count (:delete-markers site-b-set)))})

                (and (number? (:peak-site-b-bytes fv))
                     (pos? (:peak-site-b-bytes fv))
                     (number? (:post-purge-site-b-bytes fv))
                     (>= (:post-purge-site-b-bytes fv) (:peak-site-b-bytes fv)))
                (conj {:type :site-b-disk-usage-not-reclaimed
                       :peak-bytes (:peak-site-b-bytes fv)
                       :post-purge-bytes (:post-purge-site-b-bytes fv)})))
            errors (vec (concat batch-503-errors verify-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or unconfigured?
                       (empty? batches)
                       (nil? final-snap)
                       (nil? site-a-set)
                       (nil? site-b-set)) :unknown
                   :else true)
         :bulk-delete-batches (count batches)
         :site-a-entries (when site-a-set (+ (count (:versions site-a-set)) (count (:delete-markers site-a-set))))
         :site-b-entries (when site-b-set (+ (count (:versions site-b-set)) (count (:delete-markers site-b-set))))
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 9. WORM / Object Lock Adversarial Contract Checker
;; ---------------------------------------------------------------------------

(def ^:private worm-adversarial-fs
  #{:worm-forged-repl-put
    :worm-forged-repl-delete
    :worm-mpu-overwrite
    :worm-self-copy
    :worm-batch-delete-null
    :worm-retention-downgrade})

(defn worm-adversarial-chaos-checker
  "Verifies S3 Object Lock / WORM immutability under adversarial contract probes
  and cluster chaos faults:
    1. Zero unauthorized mutations, deletes, or retention downgrades succeed
       (forged replication headers, multipart overwrite, self-CopyObject,
       batch delete of null/locked versions, PutObjectRetention downgrade).
    2. All protected COMPLIANCE, GOVERNANCE, and LegalHold objects remain intact
       with bit-exact SHA-256 and unaltered retention/hold metadata post-heal."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [probe-ops (filter #(and (#{:ok :fail :info} (:type %))
                                    (contains? worm-adversarial-fs (:f %)))
                              history)
            probe-categories (set (map :f probe-ops))
            breach-errors
            (for [op probe-ops
                  :when (and (= :ok (:type op))
                             (true? (get-in op [:value :breach?])))]
              {:type (keyword (str (name (:f op)) "-breach"))
               :key (get-in op [:value :key])
               :status (get-in op [:value :status])
               :index (:index op)})
            verifies (ok-ops history :worm-adversarial-verify)
            all-checks (mapcat #(or (get-in % [:value :checks]) []) verifies)
            integrity-errors
            (for [c all-checks
                  :let [{:keys [key found? sha-ok? expected-mode actual-mode
                                expected-retain-until-ms actual-retain-until-ms
                                expected-legal-hold? actual-legal-hold?]} c
                        err (cond
                              (not found?)
                              {:type :worm-protected-object-lost :key key}

                              (false? sha-ok?)
                              {:type :worm-protected-payload-corrupted :key key}

                              (and expected-mode (not= expected-mode actual-mode))
                              {:type :worm-retention-mode-altered
                               :key key :expected expected-mode :actual actual-mode}

                              (and expected-retain-until-ms actual-retain-until-ms
                                   (< actual-retain-until-ms (- expected-retain-until-ms 2000)))
                              {:type :worm-retention-date-shortened
                               :key key :expected expected-retain-until-ms :actual actual-retain-until-ms}

                              (and expected-legal-hold? (false? actual-legal-hold?))
                              {:type :worm-legal-hold-cleared :key key})]
                  :when err]
              err)
            errors (vec (concat breach-errors integrity-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (< (count probe-categories) 2)
                       (empty? all-checks)) :unknown
                   :else true)
         :probe-categories (count probe-categories)
         :verified-protected-objects (count all-checks)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 10. Fresh-Cluster MRF & Usage Backup Checkpoint Resilience Checker (#9810, #9790)
;; ---------------------------------------------------------------------------

(defn fresh-cluster-mrf-no-legacy-storm-checker
  "Verifies that a freshly initialized cluster experiencing transient write
  stalls (`:slow-disk` + `:packet`) and `.usage-cache.bin.bkp` corruption:
    1. Retires exact, previously witnessed held responsibilities for
       acknowledged deletes verified absent through every peer (`#9810`).
    2. Completes scanner cycles cleanly despite unreadable `.usage-cache.bin.bkp`
       without stalling in `RetryBucket` loops (`#9790`)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [verifies (ok-ops history :fresh-mrf-verify)
            final-op (last verifies)
            v (:value final-op)
            admin-unavail? (or (nil? v) (true? (:admin-unavailable? v)))
            held (:held-unverified-legacy v)
            witnesses (into #{} (mapcat #(get-in % [:value :mrf-witnesses]))
                            (ok-ops history :fresh-mrf-delete))
            verified-keys (set (:verified-deleted-keys v))
            resurrected (set (filter (set (:resurrected-keys v)) (map :key witnesses)))
            mrf-complete? (and (true? (:mrf-observation-complete? v)) (seq witnesses)
                               (every? #(contains? verified-keys (:key %)) witnesses))
            retained (set (filter witnesses (:retained-witnesses v)))
            cycles-ok? (:scanner-cycles-completed? v)
            bkp-stalled? (:bkp-quorum-stalled? v)
            retry-storm? (:retry-bucket-storm? v)
            errors
            (cond-> []
              (seq resurrected)
              (conj {:type :deleted-mrf-key-still-readable :keys resurrected})

              (and mrf-complete? (seq retained))
              (conj {:type :deleted-mrf-responsibility-still-held :records retained})

              (or (false? cycles-ok?) (true? bkp-stalled?))
              (conj {:type :scanner-stalled-by-unreadable-usage-bkp
                     :scanner-cycles-completed? cycles-ok?
                     :bkp-quorum-stalled? bkp-stalled?})

              (true? retry-storm?)
              (conj {:type :usage-bkp-retry-bucket-storm}))]
        {:valid? (cond
                   (seq errors) false
                   (or admin-unavail?
                       (not mrf-complete?)
                       (not (boolean? cycles-ok?))) :unknown
                   :else true)
         :held-unverified-legacy held
         :witnessed-deleted-responsibilities (count witnesses)
         :scanner-cycles-completed? cycles-ok?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 11. Windowed Bulk Delete S3C-1307 & Precondition Preservation Checker
;;     (#9707, #9893, #9892-B4)
;; ---------------------------------------------------------------------------

(def ^:private s3c1307-deadline-ms 10000.0)

(defn- normalize-inventory-map
  "Normalize `{bucket {:versions [...] :delete-markers [...]}}` to comparable sets."
  [inventories]
  (into {}
        (for [[b {:keys [versions delete-markers]}] (or inventories {})]
          [b {:versions (set (map #(select-keys % [:key :version-id :latest?]) (or versions [])))
              :delete-markers (set (map #(select-keys % [:key :version-id :latest?]) (or delete-markers [])))}])))

(defn- timeout-or-deadline-error?
  [op]
  (let [v (:value op)
        lat (when (map? v) (:latency-ms v))
        err (:error op)
        msg (str (when (sequential? err) (last err)) " " (when (map? v) (:error v)))]
    (or (and (number? lat) (>= (double lat) s3c1307-deadline-ms))
        (and (#{:fail :info} (:type op))
             (or (true? (:timed-out? v))
                 (re-find #"(?i)timeout|timed out|deadline|SocketTimeout|ApiCallTimeout" msg))))))

(defn- op-intervals-by-f
  "Pair `:invoke` operations with their completion (`:ok`/`:fail`/`:info`) by
  `:process` for operations whose `:f` is in `fs`. Returns completion ops
  annotated with `:start-index` (invoke index, falling back to completion index
  when synthetic histories omit `:invoke`) and `:end-index`."
  [history fs]
  (let [fs (set fs)]
    (loop [ops (seq history)
           pos 0
           pending {}
           out []]
      (if-not ops
        out
        (let [op (first ops)
              idx (long (or (:index op) pos))
              f (:f op)
              p (:process op)
              t (:type op)]
          (if-not (contains? fs f)
            (recur (next ops) (inc pos) pending out)
            (case t
              :invoke
              (recur (next ops) (inc pos) (assoc pending p idx) out)

              (:ok :fail :info)
              (let [start-idx (get pending p idx)]
                (recur (next ops) (inc pos) (dissoc pending p)
                       (conj out (assoc op :start-index start-idx :end-index idx))))

              (recur (next ops) (inc pos) pending out))))))))

(defn bulk-delete-windowed-s3c1307-checker
  "Verifies PRs `#9707`, `#9893`, and `#9892-B4` windowed `DeleteObjects` invariants:
    1. Every 32-key and 128-key `S3C-1307` `DeleteObjects` completes in `< 10,000 ms`
       (under `maxAttempts=1` 10s read deadline).
    2. Zero HTTP 503 responses on overlapping concurrent PUTs (hot & tail keys).
    3. All 16 repeated hot-key rows share a single committed delete-marker ID that is
       listed on every cluster node after restart (allowing S3 Suspended semantics
       where an overlapping or subsequent `:s3c1307-overlap-put` legitimately
       overwrites the `\"null\"` delete marker with `\"null\"` object data).
    4. `Suspended` versioning cleanly replaces older `null` delete markers, preserves
       overlapping PUT `null` data slots, and handles `dir/` + `dir/?versionId=null`.
    5. Duplicate `[valid If-Match, stale If-Match]` batches (in BOTH orders) return
       per-row `Deleted` for the valid row and `PreconditionFailed` for the stale row.
    6. Degraded WORM batch deletes preserve `:code \"AccessDenied\"` (NEVER
       `ServiceUnavailable`, `ErasureWriteQuorum`, or accidental deletion).
    7. Post-restart `ListObjectVersions` inventories match across all nodes and
       `/rustfs/admin/v3/top/locks` reports 0 leaked locks."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [batch-completed (completed-ops history :s3c1307-batch-delete)
            batch-ok (ok-ops history :s3c1307-batch-delete)
            batch-ok-intervals (filter #(= :ok (:type %))
                                       (op-intervals-by-f history #{:s3c1307-batch-delete}))
            multipool-completed (completed-ops history :s3c1307-multipool-batch)
            overlap-puts (completed-ops history :s3c1307-overlap-put)
            overlap-put-intervals (filter #(#{:ok :info} (:type %))
                                          (op-intervals-by-f history #{:s3c1307-overlap-put}))
            cond-ops (completed-ops history :s3c1307-conditional-pair)
            cond-ok (ok-ops history :s3c1307-conditional-pair)
            worm-ops (completed-ops history :s3c1307-degraded-worm-delete)
            verifies (ok-ops history :s3c1307-final-verify)
            ;; Track latest completed overlap PUT end-index and latest batch-delete
            ;; start-index per [bucket key] so S3 Suspended semantics (where a PUT
            ;; after or concurrent with a delete overwrites the `"null"` delete marker
            ;; with `"null"` object data) do not trigger false positives.
            latest-overlap-put-end
            (reduce (fn [acc op]
                      (let [{:keys [bucket key]} (:value op)
                            end-idx (:end-index op)]
                        (if (and bucket key (number? end-idx))
                          (update acc [bucket key] (fn [prev] (if prev (max prev end-idx) end-idx)))
                          acc)))
                    {}
                    overlap-put-intervals)
            latest-batch-start
            (reduce (fn [acc op]
                      (let [{:keys [bucket hot-key]} (:value op)
                            start-idx (:start-index op)]
                        (if (and bucket hot-key (number? start-idx))
                          (update acc [bucket hot-key] (fn [prev] (if prev (max prev start-idx) start-idx)))
                          acc)))
                    {}
                    batch-ok-intervals)
            ;; Track expected hot-key markers committed by successful batches
            expected-hot-markers
            (vec
             (vals
              (reduce
               (fn [acc op]
                 (let [{:keys [bucket mode hot-key hot-key-slots deleted]} (:value op)
                       slots (or hot-key-slots
                                 (filter #(= hot-key (:key %)) (or deleted [])))
                       mids (distinct (map #(or (:delete-marker-version-id %)
                                                (when (= :suspended mode) "null"))
                                           slots))]
                   (if (and bucket hot-key (= 1 (count mids)) (not (str/blank? (str (first mids)))))
                     (let [mid (first mids)
                           entry {:bucket bucket :mode mode :key hot-key :marker-id mid
                                  :start-index (:start-index op) :index (:index op)}]
                       (update acc [bucket mode hot-key mid]
                               (fn [prev]
                                 (if (and prev (> (long (:start-index prev 0))
                                                  (long (:start-index entry 0))))
                                   prev
                                   entry))))
                     acc)))
               {}
               batch-ok-intervals)))

            batch-errors
            (for [op batch-completed
                  :let [{:keys [batch-size mode latency-ms overlap-put-503-count
                                hot-key hot-key-slot-count hot-key-slots deleted errors
                                suspended-older-null-replaced? suspended-overlap-null-slot-ok?
                                dir-null-pair-ok?] :as v} (:value op)
                        ok? (= :ok (:type op))
                        slots (or hot-key-slots
                                  (when hot-key (filter #(= hot-key (:key %)) (or deleted []))))
                        expected-slot-cnt (long (or hot-key-slot-count 16))
                        slot-mids (when (seq slots)
                                    (distinct (map #(or (:delete-marker-version-id %)
                                                        (when (= :suspended mode) "null"))
                                                   slots)))]
                  err (cond-> []
                        (timeout-or-deadline-error? op)
                        (conj {:type :s3c1307-delete-deadline-exceeded
                               :index (:index op) :batch-size batch-size :mode mode
                               :latency-ms latency-ms :error (:error op)})

                        (and (not ok?) (not (timeout-or-deadline-error? op)))
                        (conj {:type :s3c1307-batch-delete-failed
                               :index (:index op) :batch-size batch-size :mode mode
                               :error (:error op)})

                        (and (number? overlap-put-503-count) (pos? overlap-put-503-count))
                        (conj {:type :s3c1307-overlapping-put-503
                               :index (:index op) :batch-size batch-size :mode mode
                               :count overlap-put-503-count})

                        (and ok? hot-key (not= expected-slot-cnt (count slots)))
                        (conj {:type :s3c1307-hot-key-slot-count-mismatch
                               :index (:index op) :hot-key hot-key
                               :expected expected-slot-cnt :actual (count slots)})

                        (and ok? hot-key (seq slots)
                             (or (not= 1 (count slot-mids))
                                 (str/blank? (str (first slot-mids)))))
                        (conj {:type :s3c1307-hot-key-marker-divergence
                               :index (:index op) :hot-key hot-key :mode mode
                               :marker-ids (vec slot-mids)})

                        (and ok? (seq errors))
                        (conj {:type :s3c1307-batch-unexpected-errors
                               :index (:index op) :batch-size batch-size :mode mode
                               :errors (vec (take 8 errors))})

                        (and ok? (= :suspended mode) (false? suspended-older-null-replaced?))
                        (conj {:type :s3c1307-suspended-older-null-not-replaced
                               :index (:index op) :batch-size batch-size})

                        (and ok? (= :suspended mode) (false? suspended-overlap-null-slot-ok?))
                        (conj {:type :s3c1307-suspended-null-data-slot-corrupted
                               :index (:index op) :batch-size batch-size})

                        (and ok? (false? dir-null-pair-ok?))
                        (conj {:type :s3c1307-dir-null-pair-failed
                               :index (:index op) :mode mode}))]
              err)

            multipool-errors
            (for [op multipool-completed
                  :let [{:keys [latency-ms errors explicit-version-ok? unversioned-ok?]} (:value op)]
                  err (cond-> []
                        (timeout-or-deadline-error? op)
                        (conj {:type :s3c1307-delete-deadline-exceeded
                               :index (:index op) :op :multipool :latency-ms latency-ms :error (:error op)})

                        (or (not= :ok (:type op))
                            (seq errors)
                            (false? explicit-version-ok?)
                            (false? unversioned-ok?))
                        (conj {:type :s3c1307-multipool-batch-failed
                               :index (:index op) :errors (vec (take 8 (or errors [])))
                               :explicit-version-ok? explicit-version-ok?
                               :unversioned-ok? unversioned-ok?
                               :error (:error op)}))]
              err)

            overlap-put-errors
            (for [op overlap-puts
                  :when (http-503? op)]
              {:type :s3c1307-overlapping-put-503
               :index (:index op)
               :key (get-in op [:value :key])
               :error (:error op)})

            cond-errors
            (for [op cond-ops
                  :let [{:keys [order key deleted errors latency-ms
                                valid-deleted? stale-precondition-failed?]} (:value op)
                        ok? (= :ok (:type op))
                        del-cnt (count (or deleted []))
                        precond-err? (or (true? stale-precondition-failed?)
                                         (some #(= "PreconditionFailed" (:code %)) (or errors [])))
                        val-del? (if (boolean? valid-deleted?) valid-deleted? (= 1 del-cnt))]
                  err (cond-> []
                        (timeout-or-deadline-error? op)
                        (conj {:type :s3c1307-delete-deadline-exceeded
                               :index (:index op) :op :conditional-pair :order order :latency-ms latency-ms})

                        (or (not ok?)
                            (not val-del?)
                            (not precond-err?)
                            (not= 1 del-cnt)
                            (not= 1 (count (or errors []))))
                        (conj {:type :s3c1307-conditional-row-precondition-violated
                               :index (:index op) :order order :key key
                               :deleted deleted :errors errors :error (:error op)}))]
              err)

            worm-errors
            (for [op worm-ops
                  :let [{:keys [key worm-deleted? worm-error-code deleted errors]} (:value op)
                        ok? (= :ok (:type op))
                        top-code (error-code-str op)
                        actual-deleted? (or (true? worm-deleted?)
                                            (boolean (some #(= key (:key %)) (or deleted []))))
                        actual-code (or worm-error-code
                                        (:code (first (filter #(= key (:key %)) (or errors []))))
                                        top-code)]
                  err (cond-> []
                        actual-deleted?
                        (conj {:type :s3c1307-worm-deleted-in-batch
                               :index (:index op) :key key})

                        (or (not ok?)
                            (http-503? op)
                            (http-500? op)
                            (contains? #{"ServiceUnavailable" "ErasureWriteQuorum"} actual-code)
                            (not= "AccessDenied" actual-code))
                        (conj {:type :s3c1307-degraded-worm-error-masked
                               :index (:index op) :key key
                               :expected-code "AccessDenied"
                               :actual-code actual-code
                               :error (:error op)}))]
              err)

            locks-checked? (boolean (and (seq verifies)
                                         (every? #(true? (get-in % [:value :top-locks-checked?])) verifies)))
            final-errors
            (concat
             (for [op verifies
                   :let [{:keys [endpoint inventories leaked-locks worm-checks]} (:value op)
                         norm-inv (normalize-inventory-map inventories)]
                   err (concat
                        (when (seq leaked-locks)
                          [{:type :s3c1307-leaked-locks-after-bulk-delete
                            :endpoint endpoint :count (count leaked-locks)
                            :locks (vec (take 8 leaked-locks))}])
                        (for [{:keys [bucket mode key marker-id start-index]} expected-hot-markers
                              :let [dms (get-in norm-inv [bucket :delete-markers] #{})
                                    vs (get-in norm-inv [bucket :versions] #{})
                                    found-marker? (some #(and (= key (:key %))
                                                              (= marker-id (:version-id %)))
                                                        dms)
                                    batch-start (get latest-batch-start [bucket key] start-index)
                                    put-end (get latest-overlap-put-end [bucket key])
                                    suspended-overwritten-by-put?
                                    (and (= :suspended mode)
                                         (number? put-end)
                                         (number? batch-start)
                                         (>= (long put-end) (long batch-start)))
                                    found-null-version?
                                    (boolean
                                     (some #(and (= key (:key %))
                                                 (or (= "null" (:version-id %))
                                                     (str/blank? (str (:version-id %)))))
                                           vs))]
                              :when (and (contains? norm-inv bucket)
                                         (not found-marker?)
                                         (not (and suspended-overwritten-by-put?
                                                   found-null-version?)))]
                          {:type :s3c1307-hot-key-marker-missing-on-node
                           :endpoint endpoint :bucket bucket :key key :expected-marker-id marker-id})
                        (for [wc (or worm-checks [])
                              :when (or (not (:found? wc)) (false? (:sha-ok? wc)))]
                          {:type :s3c1307-worm-object-lost-or-corrupt
                           :endpoint endpoint :key (:key wc) :details wc}))]
               err)
             (when (> (count verifies) 1)
               (let [invs (mapv #(normalize-inventory-map (get-in % [:value :inventories])) verifies)]
                 (when-not (apply = invs)
                   [{:type :s3c1307-cross-node-inventory-divergence
                     :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))

            batch-sizes-seen (set (keep #(get-in % [:value :batch-size]) batch-ok))
            modes-seen (set (keep #(get-in % [:value :mode]) batch-ok))
            cond-orders-seen (set (keep #(get-in % [:value :order]) cond-ok))
            errors (vec (concat batch-errors multipool-errors overlap-put-errors
                                cond-errors worm-errors final-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or (not (contains? batch-sizes-seen 32))
                       (not (contains? batch-sizes-seen 128))
                       (not (contains? modes-seen :enabled))
                       (not (contains? modes-seen :suspended))
                       (not (contains? cond-orders-seen :valid-first))
                       (not (contains? cond-orders-seen :stale-first))
                       (empty? worm-ops)
                       (empty? verifies)
                       (not locks-checked?)) :unknown
                   :else true)
         :batch-sizes-verified (vec (sort batch-sizes-seen))
         :versioning-modes-verified (vec (sort modes-seen))
         :conditional-orders-verified (vec (sort cond-orders-seen))
         :worm-probes (count worm-ops)
         :verified-endpoints (count verifies)
         :top-locks-checked? locks-checked?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 12. Delete Legacy Ambiguous MRF Blocking & Recheck Convergence Checker (#9669)
;; ---------------------------------------------------------------------------

(defn- non-blank-str?
  [v]
  (and (some? v) (not (str/blank? (str v)))))

(defn- field-val
  [m & ks]
  (some (fn [k]
          (when (and (map? m) (contains? m k))
            (get m k)))
        ks))

(defn- responsibility-identity-complete?
  [r]
  (let [bucket (field-val r :bucket "bucket")
        object (field-val r :object "object")
        incarnation (field-val r :incarnation :bucket-incarnation-id "bucketIncarnationId" "incarnation")
        pool-idx (field-val r :pool-index "poolIndex" "pool_index")
        set-idx (field-val r :set-index "setIndex" "set_index")]
    (and (non-blank-str? bucket)
         (non-blank-str? object)
         (non-blank-str? incarnation)
         (some? pool-idx)
         (some? set-idx))))

(defn- matching-observed-target?
  [observed-targets b o vid]
  (some (fn [t]
          (and (= b (:bucket t))
               (= o (:object t))
               (or (nil? vid) (= vid (:version-id t)))))
        observed-targets))

(defn- remaining-responsibility-for-target?
  [r b o vid]
  (and (= b (field-val r :bucket "bucket"))
       (= o (field-val r :object "object"))
       (let [r-vid (field-val r :version-id :version_id "versionId" "version_id")]
         (or (nil? vid) (nil? r-vid) (= vid r-vid)))))

(defn delete-legacy-ambiguous-mrf-checker
  "Verifies `#9669` invariants when a finished delete transaction (`TxA`
  `CommitFinished`, 0/N `xl.meta`) coexists with a separate unjournaled legacy
  backup (`TxB` `LegacyAmbiguous`, `xl.meta.bkp` on 1/N drives):
    1. Both the ambiguous `xl.meta.bkp` backup and `TxA` receipts are preserved.
    2. Durable MRF partial-write responsibilities park in
       `status=\"blocked_delete_legacy_ambiguous\"`, appear in the MRF
       responsibility listing with full identity (bucket, object, incarnation,
       pool, set), reject risk acceptance, and stop re-dispatching repeated
       failing tasks (`failed_tasks <= 1`).
    3. Incarnation-fenced & MRF object heal emit keyed `heal_storage_repair_op`
       (`result=\"failed\"`) and scheduler emits
       `state=\"blocked_delete_legacy_ambiguous\"` with bucket/object/version_id,
       deduplicating repeats.
    4. After operator residue resolution and `recheck`, the parked
       responsibility converges and clears."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [observe-ops (completed-ops history :legacy-ambiguous-mrf-observe)
            observes (filter #(= :ok (:type %)) observe-ops)
            risk-attempts (completed-ops history :legacy-ambiguous-accept-risk)
            rechecks (completed-ops history :legacy-ambiguous-recheck)
            admin-unavail? (boolean (some #(true? (get-in % [:value :admin-unavailable?])) observes))
            observed-targets
            (vec
             (distinct
              (for [op observes
                    :let [v (:value op)
                          b (when (map? v) (field-val v :bucket "bucket"))
                          o (when (map? v) (field-val v :object "object"))
                          vid (when (map? v) (field-val v :version-id :version_id "versionId" "version_id"))]
                    :when (and (non-blank-str? b) (non-blank-str? o))]
                {:bucket b :object o :version-id vid})))

            observe-status-errors
            (for [op observe-ops
                  :when (not= :ok (:type op))]
              {:type :legacy-ambiguous-mrf-observe-failed
               :op-type (:type op)
               :index (:index op)
               :error (:error op)})

            obs-errors
            (for [op observes
                  :let [{:keys [bucket object backup-preserved?
                                tx-a-receipts-preserved? responsibilities
                                heal-repair-ops scheduler-events] :as v} (:value op)
                        version-id (when (map? v) (field-val v :version-id :version_id "versionId" "version_id"))
                        failed-tasks (field-val v :failed-tasks :failed_tasks)
                        resps (when (sequential? responsibilities) responsibilities)
                        repairs (when (sequential? heal-repair-ops) heal-repair-ops)
                        scheds (when (sequential? scheduler-events) scheduler-events)
                        matching-resps (when resps
                                         (filter (fn [r]
                                                   (and (= bucket (field-val r :bucket "bucket"))
                                                        (= object (field-val r :object "object"))))
                                                 resps))
                        unkeyed-repairs (when repairs
                                          (filter (fn [r]
                                                    (or (not (non-blank-str? (field-val r :bucket "bucket")))
                                                        (not (non-blank-str? (field-val r :object "object")))
                                                        (not (non-blank-str? (field-val r :version-id :version_id "versionId" "version_id")))))
                                                  repairs))
                        matching-repairs (when repairs
                                           (filter (fn [r]
                                                     (and (= bucket (field-val r :bucket "bucket"))
                                                          (= object (field-val r :object "object"))
                                                          (non-blank-str? version-id)
                                                          (= version-id (field-val r :version-id :version_id "versionId" "version_id"))
                                                          (= "failed" (field-val r :result "result"))))
                                                   repairs))
                        matching-sched (when scheds
                                         (filter (fn [e]
                                                   (and (= bucket (field-val e :bucket "bucket"))
                                                        (= object (field-val e :object "object"))
                                                        (= "blocked_delete_legacy_ambiguous"
                                                           (field-val e :state :status "state" "status"))))
                                                 scheds))]
                  err (concat
                       (when (false? backup-preserved?)
                         [{:type :legacy-ambiguous-backup-deleted-prematurely
                           :bucket bucket :object object :index (:index op)}])

                       (when (false? tx-a-receipts-preserved?)
                         [{:type :tx-a-delete-receipts-lost
                           :bucket bucket :object object :index (:index op)}])

                       (when (and resps (empty? matching-resps))
                         [{:type :blocked-delete-legacy-ambiguous-responsibility-missing
                           :bucket bucket :object object :index (:index op)}])

                       (for [r matching-resps
                             :let [st (field-val r :status :state "status" "state")]
                             :when (not= "blocked_delete_legacy_ambiguous" st)]
                         {:type :mrf-responsibility-not-parked
                          :bucket bucket :object object :status st :index (:index op)})

                       (for [r matching-resps
                             :when (not (responsibility-identity-complete? r))]
                         {:type :mrf-responsibility-missing-identity
                          :bucket bucket :object object :responsibility r :index (:index op)})

                       (when (and (number? failed-tasks) (> (long failed-tasks) 1))
                         [{:type :mrf-unbounded-task-readmission
                           :bucket bucket :object object
                           :failed-tasks failed-tasks :max-allowed 1 :index (:index op)}])

                       (for [r unkeyed-repairs]
                         {:type :unkeyed-heal-storage-repair-op
                          :repair r :index (:index op)})

                       (when (and repairs (empty? matching-repairs))
                         [{:type :missing-keyed-heal-storage-repair-op
                           :bucket bucket :object object :version-id version-id :index (:index op)}])

                       (when (> (count matching-repairs) 1)
                         [{:type :duplicate-heal-storage-repair-op
                           :bucket bucket :object object :version-id version-id
                           :count (count matching-repairs) :index (:index op)}])

                       (when (and scheds (empty? matching-sched))
                         [{:type :missing-scheduler-blocked-state-event
                           :bucket bucket :object object :index (:index op)}])

                       (when (> (count matching-sched) 1)
                         [{:type :duplicate-scheduler-blocked-state-event
                           :bucket bucket :object object
                           :count (count matching-sched) :index (:index op)}])

                       (for [e matching-sched
                             :let [eb (field-val e :bucket "bucket")
                                   eo (field-val e :object "object")
                                   vid (field-val e :version-id :version_id "versionId" "version_id")]
                             err-item (cond-> []
                                        (or (not (non-blank-str? eb))
                                            (not (non-blank-str? eo))
                                            (not (non-blank-str? vid)))
                                        (conj {:type :scheduler-event-missing-identity
                                               :event e :index (:index op)})

                                        (and (non-blank-str? vid)
                                             (not= version-id vid))
                                        (conj {:type :scheduler-event-version-mismatch
                                               :expected version-id :actual vid
                                               :event e :index (:index op)}))
                             :when err-item]
                         err-item))]
                  err)

            risk-errors
            (for [op risk-attempts
                  :let [v (:value op)
                        t (:type op)
                        b (when (map? v) (field-val v :bucket "bucket"))
                        o (when (map? v) (field-val v :object "object"))
                        vid (when (map? v) (field-val v :version-id :version_id "versionId" "version_id"))
                        accepted? (when (map? v) (:accepted? v))]
                  err (cond-> []
                        (= :info t)
                        (conj {:type :accept-risk-indeterminate-or-timeout
                               :op-type t :bucket b :object o
                               :index (:index op) :error (:error op)})

                        (= :ok t)
                        (conj {:type :blocked-delete-legacy-ambiguous-risk-accepted
                               :op-type t :accepted? accepted?
                               :bucket b :object o :index (:index op)})

                        (and (= :fail t) (not (and (map? v) (false? accepted?))))
                        (conj {:type :accept-risk-missing-explicit-rejection
                               :accepted? accepted? :bucket b :object o
                               :index (:index op) :error (:error op)})

                        (or (not (non-blank-str? b)) (not (non-blank-str? o)))
                        (conj {:type :accept-risk-missing-target-identity
                               :bucket b :object o :index (:index op)})

                        (and (non-blank-str? b)
                             (non-blank-str? o)
                             (seq observed-targets)
                             (not (matching-observed-target? observed-targets b o vid)))
                        (conj {:type :accept-risk-target-mismatch
                               :bucket b :object o :version-id vid
                               :expected-targets observed-targets :index (:index op)}))]
                  err)

            recheck-errors
            (for [op rechecks
                  :let [v (:value op)
                        t (:type op)
                        b (when (map? v) (field-val v :bucket "bucket"))
                        o (when (map? v) (field-val v :object "object"))
                        vid (when (map? v) (field-val v :version-id :version_id "versionId" "version_id"))
                        residue-resolved? (when (map? v) (:residue-resolved? v))
                        recheck-ok? (when (map? v) (:recheck-ok? v))
                        responsibility-cleared? (when (map? v) (:responsibility-cleared? v))
                        resps-after (when (map? v) (:responsibilities-after v))
                        remaining-matching (when (and (sequential? resps-after)
                                                      (non-blank-str? b)
                                                      (non-blank-str? o))
                                             (filter #(remaining-responsibility-for-target? % b o vid)
                                                     resps-after))]
                  err (cond-> []
                        (or (not= :ok t) (not (true? recheck-ok?)))
                        (conj {:type :legacy-ambiguous-recheck-failed
                               :op-type t :recheck-ok? recheck-ok?
                               :index (:index op) :error (:error op)})

                        (or (not (non-blank-str? b)) (not (non-blank-str? o)))
                        (conj {:type :recheck-missing-target-identity
                               :bucket b :object o :index (:index op)})

                        (and (non-blank-str? b)
                             (non-blank-str? o)
                             (seq observed-targets)
                             (not (matching-observed-target? observed-targets b o vid)))
                        (conj {:type :recheck-target-mismatch
                               :bucket b :object o :version-id vid
                               :expected-targets observed-targets :index (:index op)})

                        (not (sequential? resps-after))
                        (conj {:type :recheck-missing-responsibilities-after
                               :responsibilities-after resps-after :index (:index op)})

                        (and (true? residue-resolved?)
                             (or (false? responsibility-cleared?)
                                 (seq remaining-matching)))
                        (conj {:type :mrf-responsibility-not-cleared-after-recheck
                               :bucket b :object o
                               :remaining (vec remaining-matching) :index (:index op)}))]
              err)

            complete-obs? (boolean
                           (and (seq observes)
                                (every? (fn [op]
                                          (let [v (:value op)]
                                            (and (map? v)
                                                 (non-blank-str? (:bucket v))
                                                 (non-blank-str? (:object v))
                                                 (non-blank-str? (field-val v :version-id :version_id "versionId" "version_id"))
                                                 (boolean? (:backup-preserved? v))
                                                 (boolean? (:tx-a-receipts-preserved? v))
                                                 (sequential? (:responsibilities v))
                                                 (number? (field-val v :failed-tasks :failed_tasks))
                                                 (sequential? (:heal-repair-ops v))
                                                 (sequential? (:scheduler-events v)))))
                                        observes)))
            explicit-risk-refusal? (boolean
                                    (some #(and (= :fail (:type %))
                                                (map? (:value %))
                                                (false? (:accepted? (:value %))))
                                          risk-attempts))
            complete-recheck? (boolean
                               (and (seq rechecks)
                                    (some #(let [v (:value %)]
                                             (and (= :ok (:type %))
                                                  (map? v)
                                                  (true? (:residue-resolved? v))
                                                  (true? (:recheck-ok? v))
                                                  (true? (:responsibility-cleared? v))
                                                  (sequential? (:responsibilities-after v))))
                                          rechecks)))
            errors (vec (concat observe-status-errors obs-errors risk-errors recheck-errors))]
        {:valid? (cond
                   (seq errors) false
                   (or admin-unavail?
                       (not complete-obs?)
                       (not explicit-risk-refusal?)
                       (not complete-recheck?)) :unknown
                   :else true)
         :observe-ops (count observe-ops)
         :risk-acceptance-attempts (count risk-attempts)
         :recheck-ops (count rechecks)
         :errors errors}))))

(defn analyze-storage-info-healing
  "Count unhealthy drives in direct and enveloped StorageInfo responses.
  OfflineDisks can be a per-node map or a single aggregate."
  [doc]
  (let [disks (or (get-in doc ["info" "disks"]) (get doc "disks"))
        backend (or (get doc "backend") (get-in doc ["info" "backend"]))
        offline (or (get backend "offlineDisks") (get backend "OfflineDisks")
                    (get backend "offline_disks"))
        counts (if (map? offline) (vals offline) [offline])
        state #(str/lower-case (str (get % "state")))
        healing? #(or (true? (get % "healing")) (= "healing" (state %)))
        failed? #(or (true? (get % "unrecoverable"))
                     (str/includes? (str/lower-case (str (get % "runtimeState") (state %)
                                                         (get % "error") (get % "heal_info")))
                                    "unrecoverable"))]
    (when (and (sequential? disks) (seq disks))
      {:disks-count (count disks)
       :healing-count (count (filter healing? disks))
       :unrecoverable-count (count (filter failed? disks))
       :all-online? (every? #(contains? #{"ok" "online"} (state %)) disks)
       :offline-disks (when (and (seq counts) (every? #(and (number? %) (not (neg? %))) counts))
                        (long (reduce + counts)))})))

(defn replacement-heal-delete-checker []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [nodes (set (:nodes test))
            finished (filterv #(not= :invoke (:type %)) history)
            [swap-op del-op proof-op & finals] finished
            target (last (:nodes test))
            {:keys [hashes replaced? node]} (:value swap-op)
            removed (set (get-in del-op [:value :removed]))
            live (apply dissoc hashes removed)
            {:keys [slot proof]} (:value proof-op)
            missing (cond-> []
                      (not (and (= :4x1 (:topology test)) (= 4 (count nodes))
                                (= [:rhd-trigger-replacement :rhd-delete :rhd-proof]
                                   (mapv :f [swap-op del-op proof-op]))
                                (true? replaced?) (= target node)))
                      (conj :replacement)
                      (not (and (seq removed) (seq live) (every? #(seq (get hashes %)) (keys hashes))
                                (every? (set (keys hashes)) removed)
                                (seq (get-in del-op [:value :overlap]))
                                (every? removed (get-in del-op [:value :overlap]))))
                      (conj :concurrent-deletes)
                      (not (and target (= slot (str (str/lower-case (topo/endpoint-url target (:s3-port test 9000)))
                                                     (topo/data-dir 1)))
                                (= [slot] (get proof "targetSlots"))
                                (true? (get-in proof-op [:value :cluster-definitive?]))
                                (= "completed" (get proof "state"))
                                (seq (get proof "taskId")) (pos? (or (get proof "verifiedAt") 0))))
                      (conj :completed-replacement)
                      (not (and (= (count nodes) (count finals))
                                (every? #(= :rhd-final-verify (:f %)) finals)
                                (= nodes (set (map #(get-in % [:value :node]) finals)))))
                      (conj :all-endpoints))
            errors (concat
                    (for [op finished :when (not= :ok (:type op))]
                      {:type :failed-operation :f (:f op) :node (:node op)})
                    (for [op finals
                          :let [{:keys [node survivors absent storage]} (:value op)]
                          error (cond-> []
                                  (not= storage {:disks-count 4 :all-online? true :offline-disks 0
                                                 :healing-count 0 :unrecoverable-count 0})
                                  (conj :unhealthy-drive)
                                  (not= live survivors) (conj :survivor-mismatch)
                                  (not= removed absent) (conj :deleted-key-mismatch))]
                      {:type error :node node}))]
        {:valid? (cond (seq errors) false (seq missing) :unknown :else true)
         :missing-evidence missing :errors (vec errors)}))))
