(ns rustfs.jepsen.enterprise-checkers
  "Dedicated Jepsen consistency, durability, security, and safety checkers for
  all 19 enterprise RustFS domains.

  Every checker fails closed on invariant violations and returns `:valid? :unknown`
  (never a vacuous `true`) when zero verification operations succeeded or when
  the required external fixture / cluster feature was unconfigured."
  (:require [clojure.set :as set]
            [jepsen.checker :as checker]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.topology :as topo]))

(defn- ok-ops [history f]
  (filter #(and (= :ok (:type %)) (= f (:f %))) history))

(defn- unconfigured-ops? [ops]
  (boolean (some #(true? (get-in % [:value :unconfigured?])) ops)))

(defn- paired-successes [history f]
  (second
   (reduce (fn [[open reads :as acc] op]
             (if (= f (:f op))
               (let [process (:process op)]
                 (case (:type op)
                   :invoke [(assoc open process (:index op)) reads]
                   :ok [(dissoc open process) (conj reads (assoc op :start (get open process (:index op))))]
                   [(dissoc open process) reads]))
               acc))
           [{} []] history)))

;; ---------------------------------------------------------------------------
;; 1. Site Replication Checker
;; ---------------------------------------------------------------------------

(defn site-replication-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [writes (ok-ops history :site-write)
            expected (into {} (map (fn [op] [(get-in op [:value :entity-key]) (get-in op [:value :sha256])])) writes)
            snaps (ok-ops history :site-snapshot)]
        (cond
          (or (empty? snaps) (empty? expected) (unconfigured-ops? snaps))
          {:valid? :unknown :reason :site-replication-unconfigured-or-no-snapshots}

          :else
          (let [by-site (reduce (fn [acc {:keys [value]}]
                                  (if-let [sites (:sites value)]
                                    (merge acc sites)
                                    (assoc acc (:site value) (:entities value))))
                                {}
                                snaps)
                site-maps (vals by-site)
                mismatches (vec (for [[site entities] by-site, [key sha256] expected
                                      :let [actual (get entities key)]
                                      :when (or (nil? actual) (and sha256 (not= sha256 actual)))]
                                  {:site site :key key :expected sha256 :actual actual}))
                loops (filter #(get-in % [:value :loop-detected?]) (ok-ops history :site-sync))
                errors (cond-> []
                         (and (< 1 (count site-maps)) (not (apply = site-maps)))
                         (conj {:type :site-divergence :sites (keys by-site)})
                         (and (< 1 (count site-maps)) (seq mismatches))
                         (conj {:type :replicated-entity-mismatch :details mismatches})
                         (seq loops) (conj {:type :replication-loop-detected :count (count loops)}))]
            {:valid? (cond (seq errors) false (< 1 (count by-site)) true :else :unknown)
             :sites-checked (count by-site)
             :tracked-entities (count expected)
             :errors errors}))))))

;; ---------------------------------------------------------------------------
;; 2. Bucket Replication Checker
;; ---------------------------------------------------------------------------

(defn bucket-replication-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [src-latest (reduce (fn [acc op]
                                 (let [{:keys [key generation sha256 matches-rule? delete-marker?]} (:value op)
                                       dm? (or (boolean delete-marker?) (= :source-delete-marker (:f op)))]
                                   (assoc acc key {:generation generation
                                                   :sha256 sha256
                                                   :matches-rule? matches-rule?
                                                   :delete-marker? dm?})))
                               {}
                               (filter #(and (= :ok (:type %))
                                             (#{:source-put :source-delete-marker} (:f %)))
                                       history))
            final-target (last (ok-ops history :target-snapshot))
            reload-ops (ok-ops history :reload-replication-config)
            in-flight (when final-target
                        (let [direct (:in-flight final-target)
                              nested (when (map? (:value final-target))
                                       (get (:value final-target) :in-flight))]
                          (if (number? direct) direct nested)))]
        (cond
          (or (empty? src-latest)
              (not-any? :matches-rule? (vals src-latest))
              (nil? final-target)
              (unconfigured-ops? [final-target]))
          {:valid? :unknown :reason :bucket-replication-unconfigured-or-no-snapshot}

          (and (seq reload-ops) (not (number? in-flight)))
          {:valid? :unknown :reason :replication-in-flight-unobserved
           :config-reloads (count reload-ops)}

          :else
          (let [target-map (or (:value final-target) {})
                in-flight-errors (when (and (number? in-flight) (pos? in-flight))
                                   [{:type :replication-in-flight-nonzero :in-flight in-flight}])
                key-errors
                (for [[k {:keys [generation sha256 matches-rule? delete-marker?]}] src-latest
                      :let [t (get target-map k)]
                      :let [err (cond
                                  (and matches-rule? (nil? t))
                                  {:type :missing-replica :key k :expected-gen generation}

                                  (and (not matches-rule?) (some? t))
                                  {:type :unfiltered-replica :key k}

                                  (and matches-rule? (number? (:generation t)) (number? generation)
                                       (< (:generation t) generation))
                                  {:type :stale-target-generation :key k :expected generation :actual (:generation t)}

                                  (and matches-rule? (not delete-marker?) (not= (:sha256 t) sha256))
                                  {:type :replica-sha256-mismatch :key k :expected sha256 :actual (:sha256 t)}

                                  (and matches-rule? delete-marker? (not (:delete-marker? t)))
                                  {:type :missing-delete-marker :key k}

                                  (and matches-rule? (not= :replica (:status t)))
                                  {:type :missing-replica-status :key k :status (:status t)})]
                      :when err]
                  err)
                errors (vec (concat in-flight-errors key-errors))]
            {:valid? (empty? errors)
             :source-keys (count src-latest)
             :config-reloads (count reload-ops)
             :in-flight in-flight
             :errors errors}))))))

;; ---------------------------------------------------------------------------
;; 3. WORM / Object Lock Checker
;; ---------------------------------------------------------------------------

(defn worm-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [worm-ops (filter #(and (= :ok (:type %))
                                   (#{:worm-put-and-lock :delete-locked :update-retention :worm-final-verify} (:f %)))
                             history)
            errors
            (vec
             (concat
              (for [op worm-ops
                    :let [{:keys [key mode retain-until-ms now-ms legal-hold? bypass?
                                  old-retain-until-ms new-retain-until-ms
                                  old-mode new-mode]} (:value op)
                          active? (and retain-until-ms now-ms (< now-ms retain-until-ms))]
                    :let [err (cond
                                (and (= :delete-locked (:f op)) legal-hold?)
                                {:type :legal-hold-breach :key key}

                                (and (= :delete-locked (:f op)) (= :compliance mode) active?)
                                {:type :compliance-early-delete :key key :now now-ms :until retain-until-ms}

                                (and (= :delete-locked (:f op)) (= :governance mode) active? (not bypass?))
                                {:type :governance-delete-without-bypass :key key}

                                (and (= :update-retention (:f op)) (= :compliance mode)
                                     old-retain-until-ms new-retain-until-ms
                                     (< new-retain-until-ms old-retain-until-ms))
                                {:type :compliance-retention-shortened :key key}

                                (and (= :update-retention (:f op)) (= :compliance old-mode)
                                     (= :governance new-mode))
                                {:type :compliance-downgraded-to-governance :key key})]
                    :when err]
                err)
              (for [op (filter #(= :worm-final-verify (:f %)) worm-ops)
                    check (get-in op [:value :checks])
                    :let [{:keys [key found? sha-ok? expected-mode actual-mode
                                  expected-legal-hold? actual-legal-hold?
                                  expected-retain-until-ms actual-retain-until-ms]} check
                          err (cond
                                (not found?)
                                {:type :worm-locked-object-lost :key key}

                                (false? sha-ok?)
                                {:type :worm-locked-payload-corrupted :key key}

                                (and expected-mode (not= expected-mode actual-mode))
                                {:type :worm-retention-mode-stripped-or-mutated
                                 :key key :expected expected-mode :actual actual-mode}

                                (and expected-retain-until-ms actual-retain-until-ms
                                     (< actual-retain-until-ms (- expected-retain-until-ms 2000)))
                                {:type :worm-retention-date-shortened
                                 :key key :expected expected-retain-until-ms :actual actual-retain-until-ms}

                                (and expected-legal-hold? (false? actual-legal-hold?))
                                {:type :worm-legal-hold-stripped :key key})]
                    :when err]
                err)))]
        {:valid? (cond
                   (seq errors) false
                   (not (or (some #(= :delete-locked (:f %)) worm-ops)
                            (some #(seq (get-in % [:value :checks]))
                                  (filter #(= :worm-final-verify (:f %)) worm-ops)))) :unknown
                   :else true)
         :checked-worm-ops (count worm-ops)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 4. Lifecycle Transition Checker
;; ---------------------------------------------------------------------------

(defn lifecycle-transition-checker
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [acked-puts (reduce (fn [acc op]
                                 (let [{:keys [key generation sha256]} (:value op)]
                                   (assoc acc key {:generation generation :sha256 sha256 :index (:index op)})))
                               {}
                               (ok-ops history :put))
            observations (filter (fn [op]
                                   (let [put (get acked-puts (get-in op [:value :key]))]
                                     (and put (< (:index put) (:start op)))))
                                 (paired-successes history :verify-object))
            target (or (:transition-storage-class test)
                       (some #(get-in % [:value :expected-storage-class]) observations))
            transitioned? (and (seq target) (some #(= target (get-in % [:value :storage-class])) observations))
            errors
            (vec
             (for [op observations
                   :let [{:keys [key generation sha256 storage-class found?]} (:value op)
                         exp (get acked-puts key)]
                   :when exp
                   :let [err (cond
                               (not found?)
                               {:type :transition-lost-object :key key}

                               (and (number? generation) (number? (:generation exp))
                                    (< generation (:generation exp)))
                               {:type :stale-transition-clobbered-overwrite
                                :key key :expected-gen (:generation exp) :actual-gen generation
                                :storage-class storage-class}

                               (not= sha256 (:sha256 exp))
                               {:type :transition-sha256-mismatch :key key})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (not transitioned?) :unknown
                   :else true)
         :checked-reads (count observations)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 5. Lifecycle Expiration Checker
;; ---------------------------------------------------------------------------

(defn lifecycle-expiration-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :lifecycle-check)
            items (mapcat (fn [op]
                            (let [v (:value op)]
                              (cond
                                (:unconfigured? v) []
                                (sequential? (:checks v)) (:checks v)
                                :else [v])))
                          checks)
            expired-observed?
            (boolean
             (some (fn [{:keys [age-days max-age-days expiry-days worm-locked? exists?]}]
                     (let [eff-max (or max-age-days age-days)]
                       (and (not worm-locked?)
                            (number? eff-max) (number? expiry-days)
                            (>= eff-max expiry-days)
                            (false? exists?))))
                   items))
            errors
            (vec
             (for [{:keys [key age-days max-age-days expiry-days worm-locked? exists?]} items
                   :let [eff-max (or max-age-days age-days)
                         err (cond
                               (and worm-locked? (not exists?))
                               {:type :worm-object-expired :key key}

                               (and (number? eff-max) (number? expiry-days)
                                    (< eff-max expiry-days) (not exists?))
                               {:type :premature-expiration :key key :age-days eff-max :expiry-days expiry-days}

                               (and (not worm-locked?) (number? age-days) (number? expiry-days)
                                    (>= age-days expiry-days) exists?)
                               {:type :missed-expiration :key key :age-days age-days :expiry-days expiry-days})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? items) (unconfigured-ops? checks) (not expired-observed?)) :unknown
                   :else true)
         :checked-objects (count items)
         :expired-observed? expired-observed?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 6. Tag-Based Lifecycle Management & Expiration Checker
;; ---------------------------------------------------------------------------

(defn lifecycle-tag-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :tag-lifecycle-check)
            items (mapcat (fn [op]
                            (let [v (:value op)]
                              (cond
                                (:unconfigured? v) []
                                (sequential? (:checks v)) (:checks v)
                                :else [v])))
                          checks)
            expired-observed?
            (boolean
             (some (fn [{:keys [matches-and-filter? past-age? may-expire? exists? retagged-safe?]}]
                     (and matches-and-filter?
                          (or past-age? may-expire?)
                          (not retagged-safe?)
                          (false? exists?)))
                   items))
            errors
            (vec
             (for [{:keys [key matches-and-filter? past-age? may-expire? exists? retagged-safe?]} items
                   :let [can-expire? (boolean (or past-age? may-expire?))
                         err (cond
                               (and (not matches-and-filter?) (not exists?))
                               {:type :non-matching-tag-expired :key key}

                               (and retagged-safe? (not exists?))
                               {:type :toctou-retagged-object-deleted :key key}

                               (and matches-and-filter? (not can-expire?) (not exists?))
                               {:type :premature-tag-expiration :key key}

                               (and matches-and-filter? past-age? (not retagged-safe?) exists?)
                               {:type :matching-tagged-object-not-expired :key key})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? items) (unconfigured-ops? checks) (not expired-observed?)) :unknown
                   :else true)
         :checked-objects (count items)
         :expired-observed? expired-observed?
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 7. Pool Expansion Checker
;; ---------------------------------------------------------------------------

(defn pool-expansion-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [puts (reduce (fn [acc op]
                           (assoc acc (get-in op [:value :key]) (get-in op [:value :sha256])))
                         {}
                         (ok-ops history :put))
            final-snap (last (ok-ops history :expansion-verify))]
        (if (or (nil? final-snap) (unconfigured-ops? [final-snap]))
          {:valid? :unknown :reason :multi-pool-expansion-unconfigured}
          (let [{:keys [listed-keys pools-used read-results]} (:value final-snap)
                errors
                (vec
                 (concat
                  (when (< (count (set pools-used)) 2)
                    [{:type :new-pool-unused :pools pools-used}])
                  (when (not= (count listed-keys) (count (set listed-keys)))
                    [{:type :duplicate-keys-in-cross-pool-list}])
                  (when (not= (set listed-keys) (set (keys puts)))
                    [{:type :cross-pool-list-mismatch
                      :missing (vec (set/difference (set (keys puts)) (set listed-keys)))
                      :extra (vec (set/difference (set listed-keys) (set (keys puts))))}])
                  (for [[k sha] puts
                        :let [got (get read-results k)]
                        :when (not= got sha)]
                    {:type :expansion-read-mismatch :key k :expected sha :actual got})))]
            {:valid? (empty? errors)
             :tracked-keys (count puts)
             :errors errors}))))))

;; ---------------------------------------------------------------------------
;; 8. Pool Decommission Checker
;; ---------------------------------------------------------------------------

(defn pool-decommission-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [puts (reduce (fn [acc op]
                           (assoc acc (get-in op [:value :key]) (get-in op [:value :sha256])))
                         {}
                         (ok-ops history :put))
            bad-placements (filter #(true? (get-in % [:value :landed-on-decommissioning-pool?]))
                                   (ok-ops history :put))
            final-snap (last (ok-ops history :decommission-verify))]
        (cond
          (seq bad-placements)
          {:valid? false
           :errors [{:type :write-admitted-to-decommissioning-pool :count (count bad-placements)}]}

          (or (nil? final-snap) (unconfigured-ops? [final-snap]))
          {:valid? :unknown :reason :pool-decommission-unconfigured}

          :else
          (let [{:keys [source-remaining read-results]} (:value final-snap)
                errors
                (vec
                 (concat
                  (when (pos? (or source-remaining 0))
                    [{:type :source-pool-not-fully-drained :remaining source-remaining}])
                  (for [[k sha] puts
                        :let [got (get read-results k)]
                        :when (not= got sha)]
                    {:type :lost-or-corrupt-after-decommission :key k :expected sha :actual got})))]
            {:valid? (empty? errors)
             :errors errors}))))))

;; ---------------------------------------------------------------------------
;; 9. Pool Rebalance Checker
;; ---------------------------------------------------------------------------

(defn pool-rebalance-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [puts (reduce (fn [acc op]
                           (assoc acc (get-in op [:value :key]) (get-in op [:value :sha256])))
                         {}
                         (ok-ops history :put))
            final-snap (last (ok-ops history :rebalance-verify))]
        (if (or (nil? final-snap) (unconfigured-ops? [final-snap]))
          {:valid? :unknown :reason :pool-rebalance-unconfigured}
          (let [{:keys [before-spread after-spread listed-keys read-results]} (:value final-snap)
                errors
                (vec
                 (concat
                  (when (>= after-spread before-spread)
                    [{:type :rebalance-did-not-reduce-skew :before before-spread :after after-spread}])
                  (when (not= (set listed-keys) (set (keys puts)))
                    [{:type :rebalance-key-set-mismatch}])
                  (for [[k sha] puts
                        :when (not= (get read-results k) sha)]
                    {:type :rebalance-data-mismatch :key k})))]
            {:valid? (empty? errors)
             :errors errors}))))))

;; ---------------------------------------------------------------------------
;; 10. Decommission Data Consistency & Safety Checker
;; ---------------------------------------------------------------------------

(defn decommission-safety-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :decommission-safety-check)
            errors
            (vec
             (for [{:keys [value]} checks
                   :when (not (:unconfigured? value))
                   observation (or (:object-checks value) [value])
                   :let [{:keys [key expected-sha actual-sha deleted? exists?
                                 worm-expected worm-actual]} observation
                         err (cond
                               (and deleted? exists?)
                               {:type :decommission-delete-resurrection :key key}

                               (and (not deleted?) (not exists?))
                               {:type :decommission-data-loss :key key}

                               (and (not deleted?) (not= expected-sha actual-sha))
                               {:type :decommission-overwrite-clobber-or-corrupt
                                :key key :expected expected-sha :actual actual-sha}

                               (and worm-expected (not= worm-expected worm-actual))
                               {:type :decommission-worm-stripped
                                :key key :expected worm-expected :actual worm-actual})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (not-any? #(true? (get-in % [:value :movement-observed?])) checks) :unknown
                   :else true)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 11. Rebalance Data Consistency & Safety Checker
;; ---------------------------------------------------------------------------

(defn rebalance-safety-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :rebalance-safety-check)
            errors
            (vec
             (for [{:keys [value]} checks
                   :when (not (:unconfigured? value))
                   observation (or (:object-checks value) [value])
                   :let [{:keys [key expected-sha actual-sha deleted? exists?
                                 dest-durable-before-delete?]} observation
                         err (cond
                               (and deleted? exists?)
                               {:type :rebalance-delete-resurrection :key key}

                               (and (not deleted?) (not exists?))
                               {:type :rebalance-data-loss :key key}

                               (and (not deleted?) (not= expected-sha actual-sha))
                               {:type :rebalance-bitrot-or-clobber :key key}

                               (false? dest-durable-before-delete?)
                               {:type :rebalance-source-deleted-before-dest-durable :key key}

                               (true? (:duplicate-in-list? value))
                               {:type :rebalance-duplicate-listing :key key})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (not-any? #(true? (get-in % [:value :movement-observed?])) checks) :unknown
                   :else true)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 12. OIDC / STS AuthN & AuthZ Checker
;; ---------------------------------------------------------------------------

(defn oidc-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :oidc-auth)
            errors
            (vec
             (for [op checks
                   :when (not (get-in op [:value :unconfigured?]))
                   :let [{:keys [token-kind allowed?]} (:value op)
                         err (cond
                               (and (#{:forged :expired :not-yet-valid :wrong-aud :wrong-iss :revoked :retired-kid} token-kind)
                                    allowed?)
                               {:type :oidc-fail-open-security-breach :token-kind token-kind}

                               (and (#{:valid :valid-cached-idp-outage :valid-rotated-kid} token-kind)
                                    (not allowed?))
                               {:type :oidc-false-denial :token-kind token-kind})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? checks) (unconfigured-ops? checks)) :unknown
                   :else true)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 13. Bucket Notification Checker
;; ---------------------------------------------------------------------------

(defn notification-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [expected (set (keep #(when (get-in % [:value :matches-filter?])
                                   (get-in % [:value :event-id]))
                                (ok-ops history :mutate-object)))
            blocked-puts (filter #(true? (get-in % [:value :blocked-by-target-outage?]))
                                 (ok-ops history :mutate-object))
            final-snap (last (ok-ops history :notification-verify))]
        (cond
          (seq blocked-puts)
          {:valid? false :errors [{:type :s3-datapath-blocked-by-notify-outage}]}

          (or (empty? expected) (nil? final-snap) (unconfigured-ops? [final-snap]))
          {:valid? :unknown :reason :notification-target-unconfigured}

          :else
          (let [delivered (set (or (:value final-snap) []))
                missing (set/difference expected delivered)
                extra (set/difference delivered expected)
                errors (cond-> []
                         (seq missing) (conj {:type :missing-notification-events :missing (vec missing)})
                         (seq extra) (conj {:type :unfiltered-notification-events :extra (vec extra)}))]
            {:valid? (empty? errors)
             :expected-events (count expected)
             :errors errors}))))))

;; ---------------------------------------------------------------------------
;; 14. Audit Logging Checker
;; ---------------------------------------------------------------------------

(defn audit-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [expected-reqs (set (map #(get-in % [:value :request-id]) (ok-ops history :audited-op)))
            final-snap (last (ok-ops history :audit-verify))]
        (if (or (nil? final-snap) (unconfigured-ops? [final-snap]))
          {:valid? :unknown :reason :audit-sink-unconfigured}
          (let [{:keys [recorded-ids chain-valid? leaked-secrets]} (:value final-snap)
                missing (set/difference expected-reqs (set recorded-ids))
                errors (cond-> []
                         (seq missing) (conj {:type :missing-audit-records :missing (vec missing)})
                         (not chain-valid?) (conj {:type :broken-audit-hash-chain})
                         (seq leaked-secrets) (conj {:type :audit-secret-leak :leaked leaked-secrets}))]
            {:valid? (empty? errors)
             :audited-ops (count expected-reqs)
             :errors errors}))))))

;; ---------------------------------------------------------------------------
;; 15. Tiering Management Checker
;; ---------------------------------------------------------------------------

(defn tiering-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :tier-check)
            errors
            (vec
             (for [op checks
                   :when (not (get-in op [:value :unconfigured?]))
                   :let [{:keys [tier in-use? removed? stub-readable?]} (:value op)
                         err (cond
                               (and in-use? removed?)
                               {:type :in-use-tier-deleted-dangling-stubs :tier tier}

                               (false? stub-readable?)
                               {:type :stub-unreadable-after-tier-rotation :tier tier})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? checks) (unconfigured-ops? checks)) :unknown
                   :else true)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 16. Tiered Remote Data Restore Checker (`RestoreObject`)
;; ---------------------------------------------------------------------------

(defn tiered-restore-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :restore-check)
            errors
            (vec
             (for [op checks
                   :when (not (get-in op [:value :unconfigured?]))
                   :let [{:keys [key expected-sha actual-sha rolled-back-newer-version?
                                 stub-intact-after-ttl?]} (:value op)
                         err (cond
                               (not= expected-sha actual-sha)
                               {:type :restore-sha256-mismatch :key key}

                               (true? rolled-back-newer-version?)
                               {:type :restore-rolled-back-newer-version :key key}

                               (false? stub-intact-after-ttl?)
                               {:type :cold-stub-corrupted-after-ttl :key key})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? checks) (unconfigured-ops? checks)) :unknown
                   :else true)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 17. S3 Tables Checker (Iceberg `versionToken` CAS Serializability)
;; ---------------------------------------------------------------------------

(defn s3-tables-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [commits (ok-ops history :table-cas-commit)
            by-base (group-by #(get-in % [:value :base-token]) commits)
            double-commits (for [[tok ops] by-base :when (> (count ops) 1)]
                             {:type :s3-tables-double-commit-same-token
                              :base-token tok :winners (count ops)})
            acked-snaps (set (map #(get-in % [:value :snapshot-id]) commits))
            final-snap (last (ok-ops history :table-verify))
            lineage (set (get-in final-snap [:value :snapshot-lineage]))
            missing-snaps (when (and final-snap (not (unconfigured-ops? [final-snap])))
                            (set/difference acked-snaps lineage))
            non-empty-ns-del (filter #(true? (get-in % [:value :deleted-non-empty-namespace?]))
                                     (ok-ops history :delete-namespace))
            errors (vec (concat double-commits
                                (when (seq missing-snaps)
                                  [{:type :lost-iceberg-snapshots :missing (vec missing-snaps)}])
                                (when (seq non-empty-ns-del)
                                  [{:type :non-empty-namespace-deleted}])))]
        {:valid? (cond
                   (seq errors) false
                   (or (and (empty? commits) (nil? final-snap))
                       (unconfigured-ops? [final-snap])) :unknown
                   :else true)
         :committed-snapshots (count acked-snaps)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 18. Capacity Quota Checker (`HARD` & `FIFO`)
;; ---------------------------------------------------------------------------

(defn- quota-evidence [test history]
  (let [release (last (ok-ops history :quota-release))
        burst (last (ok-ops history :quota-concurrency))
        checks (ok-ops history :quota-check)
        {:keys [limit-bytes deleted-bytes first-put second-put empty-after-delete?]} (:value release)
        outcomes (get-in burst [:value :outcomes])
        live-keys (into {} (map (juxt :key :size)) (cons second-put outcomes))
        expected (map #(topo/endpoint-url % (:s3-port test 9000)) (:nodes test))
        configured? (and (number? limit-bytes) (pos? limit-bytes))
        exercised? (and configured? (pos? (or deleted-bytes 0))
                        empty-after-delete? (= :ok (:outcome first-put) (:outcome second-put))
                        (not= (:key first-put) (:key second-put))
                        (every? #(and (number? %) (<= % limit-bytes) (> (* 2 %) limit-bytes))
                                [(:size first-put) (:size second-put)]))
        budget? (and exercised? (= 8 (count outcomes)) (= 9 (count live-keys))
                     (every? #(and (number? %) (pos? %)) (vals live-keys))
                     (< (reduce + (vals live-keys)) limit-bytes))
        concurrent? (and budget? (every? #(and (number? (:start %)) (number? (:end %))
                                                (< (:start %) (:end %))) outcomes)
                         (some (fn [a] (some #(and (not= (:key a) (:key %))
                                                  (< (:start %) (:end a)) (< (:start a) (:end %)))
                                            outcomes)) outcomes))
        burst-ok? (and concurrent? (every? #(= :ok (:outcome %)) outcomes))
        finals (map :value checks)
        verified (filter #(and (admin/quota-evidence? (:bucket test) 1 limit-bytes %)
                               (integer? (:actual-live-bytes %)) (<= 0 (:actual-live-bytes %))
                               (map? (:objects %))
                               (== (:actual-live-bytes %) (reduce + (vals (:objects %))))) finals)
        errors (concat
                (when (and configured? (some #(= :quota-exceeded (:outcome %)) [first-put second-put]))
                  [{:type :quota-delete-did-not-free-bytes}])
                (when (and concurrent? (some #(= :lock-timeout (:outcome %)) outcomes))
                  [{:type :quota-lock-serializes-puts}])
                (when (and budget? (some #(= :quota-exceeded (:outcome %)) outcomes))
                  [{:type :quota-burst-refused-below-limit}])
                (for [{:keys [endpoint objects reported-used-bytes actual-live-bytes]} finals
                      :when (and burst-ok? (map? objects) (not= objects live-keys))]
                  {:type :quota-final-inventory-mismatch :endpoint endpoint})
                (for [{:keys [endpoint reported-used-bytes actual-live-bytes]} finals
                      :when (and (number? reported-used-bytes) (number? actual-live-bytes)
                                 (not (== reported-used-bytes actual-live-bytes)))]
                  {:type :quota-usage-did-not-converge :endpoint endpoint
                   :reported reported-used-bytes :actual actual-live-bytes}))]
    {:errors errors
     :concurrent? (boolean concurrent?)
     :released? (boolean exercised?)
     :verified-endpoints (count (distinct (map :endpoint verified)))
     :missing-endpoints (set (remove (set (map :endpoint verified)) expected))
     :complete? (and burst-ok? (seq expected)
                     (= (:quota-limit-bytes test 4096) limit-bytes)
                     (= (frequencies expected) (frequencies (map :endpoint verified)))
                     (= (count expected) (count (filter #(and (= :quota-check (:f %))
                                                              (#{:ok :fail :info} (:type %))) history)))
                     (< (:index release) (:index burst))
                     (every? #(< (:index burst) (:index %)) checks))}))

(defn quota-checker
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [checks (ok-ops history :quota-check)
            evidence (quota-evidence test history)
            errors
            (vec
             (for [op checks
                   :when (not (get-in op [:value :unconfigured?]))
                   :let [{:keys [bucket mode used-bytes limit-bytes leaked-bytes worm-evicted?
                                 extract-error-code extract-partial-stored?]} (:value op)
                         err (cond
                               (and (number? used-bytes) (number? limit-bytes) (> used-bytes limit-bytes))
                               {:type :quota-limit-exceeded :bucket bucket :mode mode :used used-bytes :limit limit-bytes}

                               (pos? (or leaked-bytes 0))
                               {:type :quota-byte-leak :bucket bucket :leaked leaked-bytes}

                               (true? worm-evicted?)
                               {:type :fifo-evicted-worm-object :bucket bucket}

                               (= "IncompleteBody" extract-error-code)
                               {:type :quota-extract-misclassified-incomplete-body :bucket bucket :code extract-error-code}

                               (true? extract-partial-stored?)
                               {:type :quota-extract-partial-entry-stored :bucket bucket})]
                   :when err]
               err))
            errors (into errors (:errors evidence))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? checks) (unconfigured-ops? checks) (not (:complete? evidence))) :unknown
                   :else true)
         :released? (:released? evidence)
         :concurrent? (:concurrent? evidence)
         :verified-endpoints (:verified-endpoints evidence)
         :missing-endpoints (:missing-endpoints evidence)
         :errors errors}))))

;; ---------------------------------------------------------------------------
;; 19. On-Demand Migration Checker (Lazy Pull-Through + Tombstone Shadowing)
;; ---------------------------------------------------------------------------

(defn on-demand-migration-checker
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [checks (ok-ops history :migration-check)
            errors
            (vec
             (for [op checks
                   :when (not (get-in op [:value :unconfigured?]))
                   :let [{:keys [key state expected-sha actual-sha found?]} (:value op)
                         err (cond
                               (and (= :tombstone state) found?)
                               {:type :migration-tombstone-resurrected :key key}

                               (and (#{:pulled :local-overwrite} state) (not found?))
                               {:type :migration-object-lost :key key}

                               (and (#{:pulled :local-overwrite} state) (not= expected-sha actual-sha))
                               {:type :migration-shadow-clobber-or-corrupt
                                :key key :state state :expected expected-sha :actual actual-sha})]
                   :when err]
               err))]
        {:valid? (cond
                   (seq errors) false
                   (or (empty? checks) (unconfigured-ops? checks)) :unknown
                   :else true)
         :errors errors}))))
