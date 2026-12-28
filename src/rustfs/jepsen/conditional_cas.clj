(ns rustfs.jepsen.conditional-cas
  "Data-Lake / Apache Iceberg atomic commit linearizability workload and checker
  (`:conditional-cas`).

  Models Iceberg-style metadata commit chains over S3:
    1. Concurrent clients race `PutObject` with `If-None-Match: *` to establish
       the genesis commit (`seq 0`) for each table's `version-hint.edn`.
    2. Clients read the current metadata pointer, write an immutable snapshot
       metadata object, and atomically advance the pointer via `PutObject` with
       `If-Match: \"<etag>\"` (`v0 -> v1 -> v2 ...`) under `partition`,
       `asymmetric-partition`, `pause`, and `kill` nemeses.
    3. `conditional-cas-checker` proves:
       - At most ONE winner for `If-None-Match: *` genesis creation per table;
       - Strictly monotonic, gap-free commit sequence (zero lost updates, zero
         forked dual winners on the same parent ETag or sequence number, zero
         stale real-time reads or CAS regressions);
       - Byte-exact SHA-256 integrity of every committed pointer and snapshot
         payload readable from every surviving endpoint post-recovery;
       - Anti-vacuous guard failing closed when fewer than `N` successful CAS
         transitions occurred (default 5)."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- write-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err
  [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn pointer-key
  "S3 key for the Iceberg-style table version-hint pointer."
  [table]
  (str "iceberg/" table "/metadata/version-hint.edn"))

(defn snapshot-key
  "S3 key for an immutable Iceberg-style snapshot metadata blob."
  [table seq-num snap-id]
  (str "iceberg/" table "/metadata/v" seq-num "-" snap-id ".edn"))

(defn- build-snapshot-doc
  [table seq-num parent-seq parent-etag parent-snap-id snap-id lineage]
  {:table table
   :seq seq-num
   :parent-seq parent-seq
   :parent-etag parent-etag
   :parent-snapshot-id parent-snap-id
   :snapshot-id snap-id
   :lineage (vec lineage)
   :payload (str "iceberg-meta-" table "-v" seq-num "-" snap-id)})

(defn- build-pointer-doc
  [table seq-num parent-seq parent-etag parent-snap-id snap-id lineage snap-key snap-sha]
  {:table table
   :seq seq-num
   :parent-seq parent-seq
   :parent-etag parent-etag
   :parent-snapshot-id parent-snap-id
   :snapshot-id snap-id
   :lineage (vec lineage)
   :snapshot-key snap-key
   :snapshot-sha256 snap-sha})

(defn- attempt-genesis-put!
  [conn bucket table snap-id op state]
  (let [p-key (pointer-key table)
        s-key (snapshot-key table 0 snap-id)
        snap-body (pr-str (build-snapshot-doc table 0 nil nil nil snap-id [snap-id]))
        snap-sha (s3/sha256-hex snap-body)
        snap-stage (try
                     (let [r (s3/put-object! conn bucket s-key snap-body)]
                       {:ok? true :sha256 (:sha256 r)})
                     (catch Throwable e
                       {:ok? false :error e}))]
    (if-not (:ok? snap-stage)
      ;; Immutable snapshot write failed before pointer CAS was sent: definite non-commit.
      (let [{:keys [class status code message]} (s3/classify-exception (:error snap-stage))]
        (assoc op :type :fail :error [:cas-pre-commit-write-failed class status code message]))
      (let [ptr-doc (build-pointer-doc table 0 nil nil nil snap-id [snap-id] s-key snap-sha)
            ptr-body (pr-str ptr-doc)
            ptr-sha (s3/sha256-hex ptr-body)
            commit-val {:table table
                        :key p-key
                        :seq 0
                        :parent-seq nil
                        :parent-etag nil
                        :parent-snapshot-id nil
                        :snapshot-id snap-id
                        :snapshot-key s-key
                        :snapshot-sha256 snap-sha
                        :pointer-sha256 ptr-sha
                        :sha256 ptr-sha
                        :lineage [snap-id]
                        :conditional-mode :if-none-match}]
        (try
          (let [{:keys [etag sha256]} (s3/put-object! conn bucket p-key ptr-body :if-none-match "*")
                committed (assoc commit-val :etag etag :pointer-sha256 sha256 :sha256 sha256)]
            (swap! state (fn [s]
                           (-> s
                               (update :tables (fnil conj #{}) table)
                               (assoc-in [:snapshots table snap-id]
                                         {:snapshot-key s-key :snapshot-sha256 snap-sha
                                          :pointer-sha256 sha256 :seq 0}))))
            (assoc op :type :ok :value committed))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (do
                  (swap! state (fn [s]
                                 (-> s
                                     (update :tables (fnil conj #{}) table)
                                     (assoc-in [:snapshots table snap-id]
                                               {:snapshot-key s-key :snapshot-sha256 snap-sha
                                                :pointer-sha256 ptr-sha :seq 0}))))
                  (assoc res :value commit-val))
                res))))))))

(defrecord ConditionalCasClient [conn endpoint bucket state nonce-atom]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ _test op]
    (case (:f op)
      :cas-genesis
      (let [table (get-in op [:value :table] "table-0")
            n (swap! nonce-atom inc)
            snap-id (str "snap-" table "-0-" n)]
        (attempt-genesis-put! conn bucket table snap-id op state))

      :cas-commit
      (let [table (get-in op [:value :table] "table-0")
            p-key (pointer-key table)
            n (swap! nonce-atom inc)
            observed (try
                       (let [{:keys [body etag sha256]} (s3/get-object! conn bucket p-key)
                             parsed (s3/parse-strict-edn body)]
                         (if (and (:ok? parsed) (map? (:value parsed)))
                           {:state :present :doc (:value parsed) :etag etag :pointer-sha256 sha256}
                           {:state :corrupt :corrupt (assoc parsed :table table :key p-key :sha256 sha256)}))
                       (catch Throwable e
                         (let [cl (s3/classify-exception e)]
                           (if (= :not-found (:class cl))
                             {:state :absent}
                             {:state :read-failed :classified cl}))))]
        (case (:state observed)
          :corrupt
          (assoc op :type :ok :value (:corrupt observed))

          :read-failed
          (let [{:keys [class status code message]} (:classified observed)]
            (assoc op :type :fail :error [:cas-read-not-attempted class status code message]))

          :absent
          (let [snap-id (str "snap-" table "-0-" n)]
            (attempt-genesis-put! conn bucket table snap-id op state))

          :present
          (let [cur-doc (:doc observed)
                raw-seq (:seq cur-doc)]
            (if-not (integer? raw-seq)
              (assoc op :type :ok :value {:corrupt-body (pr-str cur-doc)
                                          :reason :invalid-or-nil-seq
                                          :table table
                                          :key p-key
                                          :sha256 (:pointer-sha256 observed)})
              (let [cur-seq (long raw-seq)
                    cur-etag (:etag observed)
                    cur-snap (:snapshot-id cur-doc)
                    cur-lineage (vec (or (:lineage cur-doc) (when cur-snap [cur-snap]) []))
                    next-seq (inc cur-seq)
                    snap-id (str "snap-" table "-" next-seq "-" n)
                    next-lineage (conj cur-lineage snap-id)
                    s-key (snapshot-key table next-seq snap-id)
                    snap-body (pr-str (build-snapshot-doc table next-seq cur-seq cur-etag cur-snap snap-id next-lineage))
                    snap-sha (s3/sha256-hex snap-body)
                    snap-stage (try
                                 (let [r (s3/put-object! conn bucket s-key snap-body)]
                                   {:ok? true :sha256 (:sha256 r)})
                                 (catch Throwable e
                                   {:ok? false :error e}))]
                (if-not (:ok? snap-stage)
                  (let [{:keys [class status code message]} (s3/classify-exception (:error snap-stage))]
                    (assoc op :type :fail :error [:cas-pre-commit-write-failed class status code message]))
                  (let [ptr-doc (build-pointer-doc table next-seq cur-seq cur-etag cur-snap snap-id next-lineage s-key snap-sha)
                        ptr-body (pr-str ptr-doc)
                        ptr-sha (s3/sha256-hex ptr-body)
                        commit-val {:table table
                                    :key p-key
                                    :seq next-seq
                                    :parent-seq cur-seq
                                    :parent-etag cur-etag
                                    :parent-snapshot-id cur-snap
                                    :snapshot-id snap-id
                                    :snapshot-key s-key
                                    :snapshot-sha256 snap-sha
                                    :pointer-sha256 ptr-sha
                                    :sha256 ptr-sha
                                    :lineage next-lineage
                                    :conditional-mode :if-match}]
                    (try
                      (let [{:keys [etag sha256]} (s3/put-object! conn bucket p-key ptr-body
                                                                  :if-match (str "\"" cur-etag "\""))
                            committed (assoc commit-val :etag etag :pointer-sha256 sha256 :sha256 sha256)]
                        (swap! state (fn [s]
                                       (-> s
                                           (update :tables (fnil conj #{}) table)
                                           (assoc-in [:snapshots table snap-id]
                                                     {:snapshot-key s-key :snapshot-sha256 snap-sha
                                                      :pointer-sha256 sha256 :seq next-seq}))))
                        (assoc op :type :ok :value committed))
                      (catch Throwable e
                        (let [res (write-err op e)]
                          (if (= :info (:type res))
                            (do
                              (swap! state (fn [s]
                                             (-> s
                                                 (update :tables (fnil conj #{}) table)
                                                 (assoc-in [:snapshots table snap-id]
                                                           {:snapshot-key s-key :snapshot-sha256 snap-sha
                                                            :pointer-sha256 ptr-sha :seq next-seq}))))
                              (assoc res :value commit-val))
                            res)))))))))))

      :cas-read
      (let [table (get-in op [:value :table] "table-0")
            p-key (pointer-key table)]
        (let [fetched (try
                        {:ok? true :resp (s3/get-object! conn bucket p-key)}
                        (catch Throwable e
                          {:ok? false :error e}))]
          (if-not (:ok? fetched)
            (let [cl (s3/classify-exception (:error fetched))]
              (if (= :not-found (:class cl))
                (assoc op :type :ok :value {:table table :key p-key :found? false})
                (read-err op (:error fetched))))
            (let [{:keys [body etag sha256]} (:resp fetched)
                  parsed (s3/parse-strict-edn body)]
              (if-not (and (:ok? parsed) (map? (:value parsed)))
                (assoc op :type :ok :value (assoc parsed :table table :key p-key :sha256 sha256))
                (let [doc (:value parsed)
                      s-key (:snapshot-key doc)
                      snap-obs (if (seq s-key)
                                 (try
                                   (let [sr (s3/get-object! conn bucket s-key)]
                                     {:snapshot-found? true :snapshot-sha256 (:sha256 sr)})
                                   (catch Throwable e
                                     (if (= :not-found (:class (s3/classify-exception e)))
                                       {:snapshot-found? false}
                                       {:snapshot-read-error (s3/classify-exception e)})))
                                 {:snapshot-found? true :snapshot-sha256 (:snapshot-sha256 doc)})]
                  (if (:snapshot-read-error snap-obs)
                    (let [{:keys [class status code message]} (:snapshot-read-error snap-obs)]
                      (assoc op :type :fail :error [class status code message]))
                    (assoc op :type :ok
                           :value (merge {:table table
                                          :key p-key
                                          :found? true
                                          :seq (:seq doc)
                                          :snapshot-id (:snapshot-id doc)
                                          :etag etag
                                          :pointer-sha256 sha256
                                          :sha256 sha256
                                          :expected-snapshot-sha256 (:snapshot-sha256 doc)
                                          :lineage (:lineage doc)}
                                         snap-obs)))))))))

      :cas-final-verify
      (try
        (let [tables (sort (or (seq (:tables @state)) ["table-0"]))
              table-reports
              (into {}
                    (for [table tables
                          :let [p-key (pointer-key table)
                                ptr-obs (try
                                          (let [{:keys [body etag sha256]} (s3/get-object! conn bucket p-key)
                                                parsed (s3/parse-strict-edn body)]
                                            (if (and (:ok? parsed) (map? (:value parsed)))
                                              {:found? true :doc (:value parsed) :etag etag :pointer-sha256 sha256}
                                              {:found? true :corrupt (assoc parsed :table table :key p-key :sha256 sha256)}))
                                          (catch Throwable e
                                            (if (= :not-found (:class (s3/classify-exception e)))
                                              {:found? false}
                                              (throw e))))]]
                      [table
                       (cond
                         (not (:found? ptr-obs))
                         {:found? false}

                         (:corrupt ptr-obs)
                         (:corrupt ptr-obs)

                         :else
                         (let [doc (:doc ptr-obs)
                               lineage (vec (or (:lineage doc) []))
                               known-snaps (get-in @state [:snapshots table] {})
                               snaps-to-check (distinct (concat lineage (keys known-snaps)))
                               snap-results
                               (into {}
                                     (for [sid snaps-to-check
                                           :let [meta (get known-snaps sid)
                                                 s-key (or (:snapshot-key meta)
                                                           (when (= sid (:snapshot-id doc))
                                                             (:snapshot-key doc)))]
                                           :when (seq s-key)]
                                       [sid (try
                                              (let [sr (s3/get-object! conn bucket s-key)]
                                                {:found? true :sha256 (:sha256 sr)})
                                              (catch Throwable e
                                                (if (= :not-found (:class (s3/classify-exception e)))
                                                  {:found? false}
                                                  (throw e))))]))]
                           {:found? true
                            :seq (:seq doc)
                            :snapshot-id (:snapshot-id doc)
                            :etag (:etag ptr-obs)
                            :pointer-sha256 (:pointer-sha256 ptr-obs)
                            :sha256 (:pointer-sha256 ptr-obs)
                            :lineage lineage
                            :snapshots snap-results}))]))]
          (assoc op :type :ok :value {:endpoint endpoint :tables table-reports}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

;; ---------------------------------------------------------------------------
;; Conditional CAS Linearizability Checker
;; ---------------------------------------------------------------------------

(defn- unsupported-conditional-op?
  [op]
  (and (= :fail (:type op))
       (contains? #{:cas-genesis :cas-commit :ru-cas-genesis :ru-cas-commit} (:f op))
       (let [err (:error op)]
         (and (sequential? err)
              (or (= 501 (second err))
                  (= "NotImplemented" (nth err 2 nil)))))))

(defn- commit-op-table
  [op]
  (or (get-in op [:value :table])
      (get-in op [:value :key])
      "table-0"))

(defn- genesis-commit?
  [op]
  (let [v (:value op)]
    (or (= :cas-genesis (:f op))
        (= :ru-cas-genesis (:f op))
        (= :if-none-match (:conditional-mode v))
        (and (number? (:seq v)) (zero? (long (:seq v)))))))

(defn- cas-transition-commit?
  [op]
  (let [v (:value op)]
    (and (not (genesis-commit? op))
         (or (= :if-match (:conditional-mode v))
             (and (number? (:seq v)) (pos? (long (:seq v))))))))

(defn- paired-info-ops
  "Return `:info` commit ops matching `f-set`, annotated with their `:start`
  invocation index."
  [history f-set]
  (second
   (reduce (fn [[open acc] {:keys [f process type index] :as op}]
             (if-not (contains? f-set f)
               [open acc]
               (case type
                 :invoke [(assoc open process index) acc]
                 :info [(dissoc open process) (conj acc (assoc op :start (get open process index)))]
                 [(dissoc open process) acc])))
           [{} []]
           history)))

(defn- info-commit-witness-end
  "If indeterminate (`:info`) commit `ic` on table `t` was observed by ANY
  completed read, subsequent `:ok` commit (via `:parent-etag` /
  `:parent-snapshot-id` / `:lineage`), or final verification, return the
  earliest witness completion `:index` (proving `ic` linearized at or before
  that index). Returns `nil` when `ic` was never observed."
  [ic paired-reads paired-ok-commits verifies]
  (let [v (:value ic)
        t (commit-op-table ic)
        sid (:snapshot-id v)
        et (:etag v)
        psha (or (:pointer-sha256 v) (:sha256 v))
        matches-obs? (fn [obs]
                       (and (map? obs)
                            (or (and sid (= sid (:snapshot-id obs)))
                                (and sid (sequential? (:lineage obs)) (some #{sid} (:lineage obs)))
                                (and et (= et (:etag obs)))
                                (and psha (= psha (or (:pointer-sha256 obs) (:sha256 obs)))))))
        read-witnesses (for [r paired-reads
                             :let [rv (:value r)]
                             :when (and (= t (or (:table rv) (:key rv) "table-0"))
                                        (:found? rv)
                                        (matches-obs? rv))]
                         (:index r))
        commit-witnesses (for [c paired-ok-commits
                               :let [cv (:value c)]
                               :when (and (= t (commit-op-table c))
                                          (or (and sid (= sid (:parent-snapshot-id cv)))
                                              (and sid (sequential? (:lineage cv)) (some #{sid} (:lineage cv)))
                                              (and et (= et (:parent-etag cv)))))]
                           (:index c))
        verify-witnesses (for [vop verifies
                               :let [obs (get-in vop [:value :tables t])]
                               :when (and (:found? obs) (matches-obs? obs))]
                           (:index vop))
        all-witnesses (concat read-witnesses commit-witnesses verify-witnesses)]
    (when (seq all-witnesses)
      (apply min all-witnesses))))

(defn check-cas-history
  "Core reusable Iceberg/S3 conditional-CAS linearizability verification engine.
  Used by both `conditional-cas-checker` and `rolling-upgrade-cas-checker`.

  Promotes any indeterminate (`:info`) commit whose snapshot-id, ETag, or
  payload digest is subsequently witnessed by ANY completed read, child CAS
  commit, or final verification into the committed lineage so lost observed
  `:info` writes and dual `:ok`+`:info` genesis winners are always caught.

  `opts`:
    - `:genesis-f`       operation keyword for genesis commits (default `:cas-genesis`)
    - `:commit-f`        operation keyword for CAS transitions (default `:cas-commit`)
    - `:read-f`          operation keyword for mid-run reads (default `:cas-read`)
    - `:verify-f`        operation keyword for final per-node verification (default `:cas-final-verify`)
    - `:min-transitions` minimum required successful `If-Match` CAS transitions (default `5`)"
  [test history {:keys [genesis-f commit-f read-f verify-f min-transitions]
                 :or {genesis-f :cas-genesis
                      commit-f :cas-commit
                      read-f :cas-read
                      verify-f :cas-final-verify}}]
  (let [min-req (long (or min-transitions (:min-cas-transitions test) 5))
        commit-fs #{genesis-f commit-f}
        corrupt-ops (vec (for [op history
                               :when (= :ok (:type op))
                               :let [v (:value op)
                                     corrupt-in-tables (when (and (= verify-f (:f op)) (map? (:tables v)))
                                                         (first (filter rcheck/corrupt-payload? (vals (:tables v)))))]
                               :when (or (rcheck/corrupt-payload? v) corrupt-in-tables)]
                           {:type :corrupt-http-200-payload
                            :index (:index op)
                            :f (:f op)
                            :corrupt (or corrupt-in-tables v)}))
        unsupported-ops (vec (for [op history
                                   :when (unsupported-conditional-op? op)]
                               {:type :unsupported-conditional-write
                                :index (:index op)
                                :f (:f op)
                                :error (:error op)}))
        paired-ok-commits (mapv #(assoc % :effective-end (:index %))
                                (remove #(rcheck/corrupt-payload? (:value %))
                                        (rcheck/paired-ok-ops history commit-fs)))
        paired-reads (vec (remove #(rcheck/corrupt-payload? (:value %))
                                  (rcheck/paired-ok-ops history #{read-f})))
        verifies (vec (filter #(and (= :ok (:type %)) (= verify-f (:f %))) history))
        info-commits (vec (filter #(let [v (:value %)]
                                     (and (map? v)
                                          (or (some? (:snapshot-id v))
                                              (some? (:etag v))
                                              (some? (:pointer-sha256 v))
                                              (some? (:sha256 v)))))
                                  (paired-info-ops history commit-fs)))
        ;; Promote any :info commit witnessed by a read, child commit, or final verify
        promoted-info-commits (vec (keep (fn [ic]
                                           (when-let [w-end (info-commit-witness-end ic paired-reads paired-ok-commits verifies)]
                                             (assoc ic :effective-end w-end :promoted-from-info? true)))
                                         info-commits))
        committed-commits (vec (concat paired-ok-commits promoted-info-commits))
        all-possible-commits (concat paired-ok-commits info-commits)
        ;; Index written SHA-256 digests & ETags by [table snapshot-id]
        snap-meta-by-id (reduce (fn [acc op]
                                  (let [v (:value op)
                                        t (commit-op-table op)
                                        sid (:snapshot-id v)]
                                    (if sid
                                      (assoc acc [t sid]
                                             {:seq (:seq v)
                                              :etag (:etag v)
                                              :pointer-sha256 (or (:pointer-sha256 v) (:sha256 v))
                                              :snapshot-sha256 (:snapshot-sha256 v)
                                              :parent-etag (:parent-etag v)
                                              :parent-seq (:parent-seq v)})
                                      acc)))
                                {}
                                all-possible-commits)
        committed-by-table (group-by commit-op-table committed-commits)
        possible-by-table (group-by commit-op-table all-possible-commits)

        ;; 1. At most ONE winner for If-None-Match: * genesis creation per table
        ;;    (including witnessed :info genesis winners!)
        genesis-errors
        (for [[t ops] committed-by-table
              :let [gen-wins (filterv genesis-commit? ops)]
              :when (> (count gen-wins) 1)]
          {:type :dual-genesis-winner
           :table t
           :winners (mapv #(assoc (select-keys (:value %) [:snapshot-id :etag :seq])
                                  :type (:type %))
                          gen-wins)})

        ;; 2. Zero forked dual CAS winners on same parent ETag or same seq, and strict +1 monotonicity
        fork-and-mono-errors
        (mapcat
         (fn [[t ops]]
           (let [by-parent-etag (group-by #(get-in % [:value :parent-etag])
                                          (filter #(some? (get-in % [:value :parent-etag])) ops))
                 dual-etag (for [[pe winners] by-parent-etag
                                 :when (> (count winners) 1)]
                             {:type :dual-cas-winner-same-etag
                              :table t
                              :parent-etag pe
                              :winners (mapv #(select-keys (:value %) [:seq :snapshot-id :etag]) winners)})
                 by-seq (group-by #(get-in % [:value :seq])
                                  (filter #(number? (get-in % [:value :seq])) ops))
                 dual-seq (for [[s winners] by-seq
                                :when (> (count winners) 1)]
                            {:type :dual-cas-winner-same-seq
                             :table t
                             :seq s
                             :winners (mapv #(select-keys (:value %) [:snapshot-id :etag :parent-etag]) winners)})
                 non-mono (for [op ops
                                :let [cseq (get-in op [:value :seq])
                                      parent-seq (get-in op [:value :parent-seq])]
                                :when (and (not (genesis-commit? op))
                                           (or (not (number? cseq))
                                               (not (number? parent-seq))
                                               (not= (long cseq) (inc (long parent-seq)))))]
                            {:type :non-monotonic-commit-seq
                             :table t
                             :index (:index op)
                             :seq cseq
                             :parent-seq parent-seq})
                 ;; Parent-ETag chain consistency against known commits at seq - 1
                 possible-by-seq (group-by #(get-in % [:value :seq]) (get possible-by-table t))
                 etag-breaks (for [op ops
                                   :let [cseq (get-in op [:value :seq])
                                         parent-etag (get-in op [:value :parent-etag])
                                         prev-ops (when (and (number? cseq) (pos? (long cseq)))
                                                    (get possible-by-seq (dec (long cseq))))
                                         prev-etags (set (keep #(get-in % [:value :etag]) prev-ops))]
                                   :when (and (some? parent-etag)
                                              (seq prev-etags)
                                              (not (contains? prev-etags parent-etag)))]
                               {:type :broken-etag-chain
                                :table t
                                :seq cseq
                                :parent-etag parent-etag
                                :expected-parent-etags (vec prev-etags)})
                 ;; Real-time linearizability across committed ops (including promoted :info commits):
                 ;; If commit C1 linearized by :effective-end strictly before C2 started,
                 ;; C2 MUST have strictly larger :seq than C1.
                 rt-violations (for [c1 ops
                                     c2 ops
                                     :let [s1 (get-in c1 [:value :seq])
                                           s2 (get-in c2 [:value :seq])]
                                     :when (and (number? s1) (number? s2)
                                                (< (:effective-end c1) (:start c2))
                                                (<= (long s2) (long s1)))]
                                 {:type :stale-cas-linearizability-violation
                                  :table t
                                  :earlier-seq s1
                                  :earlier-end (:effective-end c1)
                                  :later-seq s2
                                  :later-start (:start c2)})]
             (concat dual-etag dual-seq non-mono etag-breaks rt-violations)))
         committed-by-table)

        ;; 3. Mid-run read freshness and byte-exact SHA-256 verification
        ;;    Checks against ALL committed ops (both :ok AND witnessed :info commits!)
        read-errors
        (mapcat
         (fn [r]
           (let [v (:value r)
                 t (or (:table v) (:key v) "table-0")
                 prior-committed (filter #(< (:effective-end %) (:start r)) (get committed-by-table t))
                 max-prior-seq (when (seq prior-committed)
                                 (let [seqs (keep #(get-in % [:value :seq]) prior-committed)]
                                   (when (seq seqs) (apply max seqs))))
                 found? (:found? v)
                 obs-seq (:seq v)
                 obs-sid (:snapshot-id v)
                 obs-ptr-sha (or (:pointer-sha256 v) (:sha256 v))
                 obs-snap-sha (:snapshot-sha256 v)
                 meta (when obs-sid (get snap-meta-by-id [t obs-sid]))]
             (cond-> []
               (and (some? max-prior-seq) (false? found?))
               (conj {:type :cas-table-disappeared
                      :table t :index (:index r) :min-expected-seq max-prior-seq})

               (and found? (some? max-prior-seq) (number? obs-seq) (< (long obs-seq) (long max-prior-seq)))
               (conj {:type :stale-read-regression
                      :table t :index (:index r) :min-expected-seq max-prior-seq :observed-seq obs-seq})

               (and found? (false? (:snapshot-found? v)))
               (conj {:type :dangling-snapshot-pointer
                      :table t :index (:index r) :snapshot-id obs-sid})

               (and found? meta (:pointer-sha256 meta) obs-ptr-sha
                    (not= (:pointer-sha256 meta) obs-ptr-sha))
               (conj {:type :pointer-payload-corruption
                      :table t :index (:index r) :snapshot-id obs-sid
                      :expected (:pointer-sha256 meta) :actual obs-ptr-sha})

               (and found? meta (:snapshot-sha256 meta) obs-snap-sha
                    (not= (:snapshot-sha256 meta) obs-snap-sha))
               (conj {:type :snapshot-payload-corruption
                      :table t :index (:index r) :snapshot-id obs-sid
                      :expected (:snapshot-sha256 meta) :actual obs-snap-sha}))))
         paired-reads)

        ;; 4. Final multi-endpoint verification: gap-free lineage, zero lost updates
        ;;    (including witnessed :info commits!), byte-exact SHA-256 on every surviving
        ;;    endpoint, and cross-node agreement
        final-errors
        (concat
         (for [vop verifies
               :let [ep (get-in vop [:value :endpoint])
                     tables-map (get-in vop [:value :tables] {})]
               [t committed-ops] committed-by-table
               :let [obs (get tables-map t)
                     committed-seqs (keep #(get-in % [:value :seq]) committed-ops)
                     max-committed-seq (when (seq committed-seqs) (apply max committed-seqs))
                     all-possible-seqs (set (keep #(get-in % [:value :seq]) (get possible-by-table t)))
                     found? (boolean (:found? obs))
                     final-seq (:seq obs)
                     final-sid (:snapshot-id obs)
                     final-ptr-sha (or (:pointer-sha256 obs) (:sha256 obs))
                     final-lineage (:lineage obs)
                     final-snaps (:snapshots obs)
                     final-meta (when final-sid (get snap-meta-by-id [t final-sid]))]
               :when (some? max-committed-seq)
               err (cond-> []
                     (not found?)
                     (conj {:type :cas-table-lost :endpoint ep :table t :max-acked-seq max-committed-seq})

                     (and found? (or (not (number? final-seq)) (< (long final-seq) (long max-committed-seq))))
                     (conj {:type :lost-cas-commit
                            :endpoint ep :table t
                            :expected-min-seq max-committed-seq :actual-seq final-seq})

                     (and found? final-meta (:pointer-sha256 final-meta) final-ptr-sha
                          (not= (:pointer-sha256 final-meta) final-ptr-sha))
                     (conj {:type :pointer-payload-corruption
                            :endpoint ep :table t :snapshot-id final-sid
                            :expected (:pointer-sha256 final-meta) :actual final-ptr-sha})

                     ;; Gap-free sequence check
                     (and found? (number? final-seq) (sequential? final-lineage)
                          (or (not= (count final-lineage) (inc (long final-seq)))
                              (not= (count final-lineage) (count (distinct final-lineage)))))
                     (conj {:type :commit-sequence-gap
                            :endpoint ep :table t :final-seq final-seq
                            :lineage-length (count final-lineage)})

                     ;; Every committed (acked or witnessed :info) commit MUST be present at its exact sequence slot
                     (and found? (sequential? final-lineage))
                     (into (for [cop committed-ops
                                 :let [raw-cseq (get-in cop [:value :seq])
                                       csid (get-in cop [:value :snapshot-id])]
                                 :when (and (number? raw-cseq) csid)
                                 :let [cseq (long raw-cseq)
                                       at-slot (when (and (<= 0 cseq) (< cseq (count final-lineage)))
                                                 (nth final-lineage cseq))]
                                 :when (not= csid at-slot)]
                             {:type :lost-cas-commit
                              :endpoint ep :table t :seq cseq
                              :promoted-from-info? (boolean (:promoted-from-info? cop))
                              :expected-snapshot-id csid :actual-at-slot at-slot}))

                     ;; Even when lineage is not provided, verify 0..final-seq has no missing commits
                     (and found? (number? final-seq) (nil? final-lineage))
                     (into (for [s (range 0 (inc (long final-seq)))
                                 :when (not (contains? all-possible-seqs s))]
                             {:type :commit-sequence-gap
                              :endpoint ep :table t :missing-seq s :final-seq final-seq}))

                     ;; Verify every committed snapshot payload read back from this endpoint
                     (and found? (map? final-snaps))
                     (into (for [cop committed-ops
                                 :let [csid (get-in cop [:value :snapshot-id])
                                       exp-sha (get-in cop [:value :snapshot-sha256])
                                       s-obs (get final-snaps csid)]
                                 :when (and csid exp-sha)
                                 :let [e (cond
                                           (or (nil? s-obs) (not (:found? s-obs)))
                                           {:type :snapshot-lost-or-corrupted
                                            :endpoint ep :table t :snapshot-id csid :reason :not-found}

                                           (not= exp-sha (:sha256 s-obs))
                                           {:type :snapshot-lost-or-corrupted
                                            :endpoint ep :table t :snapshot-id csid
                                            :expected exp-sha :actual (:sha256 s-obs)})]
                                 :when e]
                             e)))]
           err)
         ;; Cross-node agreement across all surviving endpoints
         (when (> (count verifies) 1)
           (let [normalized (mapv (fn [vop]
                                    (into {}
                                          (for [[t obs] (get-in vop [:value :tables] {})]
                                            [t (select-keys obs [:found? :seq :snapshot-id :etag :pointer-sha256 :lineage])])))
                                  verifies)]
             (when-not (apply = normalized)
               [{:type :cross-node-cas-divergence
                 :endpoints (mapv #(get-in % [:value :endpoint]) verifies)}]))))

        ;; 5. Anti-vacuous guard: fail closed if fewer than `min-req` successful CAS transitions occurred
        genesis-count (count (filter genesis-commit? paired-ok-commits))
        cas-transitions (count (filter cas-transition-commit? paired-ok-commits))
        vacuous-errors (when (< cas-transitions min-req)
                         [{:type :insufficient-cas-transitions
                           :observed cas-transitions
                           :min-required min-req
                           :genesis-commits genesis-count}])
        errors (vec (concat corrupt-ops
                            unsupported-ops
                            genesis-errors
                            fork-and-mono-errors
                            read-errors
                            final-errors
                            vacuous-errors))]
    {:valid? (cond
               (seq errors) false
               (empty? verifies) :unknown
               :else true)
     :tables-checked (count committed-by-table)
     :genesis-commits genesis-count
     :cas-transitions cas-transitions
     :promoted-info-commits (count promoted-info-commits)
     :min-required-transitions min-req
     :mid-reads (count paired-reads)
     :verified-endpoints (count verifies)
     :errors errors}))

(defn conditional-cas-checker
  "Jepsen checker for `:conditional-cas` (Data-Lake / Apache Iceberg atomic
  commit linearizability over S3 conditional `If-None-Match` & `If-Match`).

  Optional `checker-opts` supports `:min-transitions` (default `5`)."
  ([] (conditional-cas-checker {}))
  ([checker-opts]
   (reify checker/Checker
     (check [_ test history opts]
       (check-cas-history test history (merge checker-opts opts))))))

(defn conditional-cas-workload
  "Construct the `:conditional-cas` Jepsen workload."
  [opts]
  (let [table-count (max 1 (min 8 (long (:key-count opts 3))))
        tables (mapv #(str "table-" %) (range table-count))
        state (atom {:tables (set tables) :snapshots {}})
        nonce-atom (atom 0)
        ;; Race concurrent If-None-Match: * genesis commits across threads on every table!
        warmup-genesis (for [t tables
                             _ (range 2)]
                         (gen/once {:type :invoke :f :cas-genesis :value {:table t}}))
        commit-gen (fn [_ _] {:type :invoke :f :cas-commit :value {:table (rand-nth tables)}})
        genesis-race-gen (fn [_ _] {:type :invoke :f :cas-genesis :value {:table (rand-nth tables)}})
        read-gen (fn [_ _] {:type :invoke :f :cas-read :value {:table (rand-nth tables)}})]
    {:client (ConditionalCasClient. nil nil (:bucket opts) state nonce-atom)
     :warmup-generator warmup-genesis
     :generator (gen/mix [commit-gen commit-gen commit-gen commit-gen genesis-race-gen read-gen read-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :cas-final-verify}))
     :checker (conditional-cas-checker)}))
