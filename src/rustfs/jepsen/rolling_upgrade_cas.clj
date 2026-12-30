(ns rustfs.jepsen.rolling-upgrade-cas
  "Mixed-version rolling upgrade + continuous conditional-CAS linearizability +
  versioned read/write + `#3489` scanner/usage-state health guard workload and
  checker (`:rolling-upgrade-cas`).

  Orchestrates a 1-by-1 rolling upgrade (`--upgrade-from-binary` ->
  `--local-binary`) while concurrent conditional-CAS (`If-None-Match` /
  `If-Match`) and versioned read/write traffic runs continuously across the
  cluster. `rolling-upgrade-cas-checker` verifies:
    1. Zero linearizability / CAS regressions during mixed-version windows
       (unique genesis, zero forked CAS winners, monotonic gap-free lineage,
       zero lost updates, byte-exact SHA-256 across CAS & versioned objects);
    2. Zero HTTP 500 `InternalError` spikes on mixed-version RPC;
    3. All cluster nodes converge to the target binary/version post-upgrade;
    4. Post-upgrade `/rustfs/admin/v5/scanner?view=DETAIL` and
       `/rustfs/admin/v5/dataUsage?view=DETAIL` report a valid usage state rather than
       deadlocked `Unknown` (guarding `rustfs/backlog#3489`)."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.conditional-cas :as ccas]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- http-500-classified?
  [{:keys [status code]}]
  (boolean (or (= 500 status) (= "InternalError" code))))

(defn- write-err
  [op ^Throwable e]
  (let [{:keys [class status code message] :as cl} (s3/classify-exception e)
        base (if (#{:precondition :definite-fail} class)
               (assoc op :type :fail :error [class status code message])
               (assoc op :type :info :error [class status code message]))]
    (cond-> base
      (http-500-classified? cl) (assoc :http-500? true :status 500 :code (or code "InternalError")))))

(defn- read-err
  [op ^Throwable e]
  (let [{:keys [class status code message] :as cl} (s3/classify-exception e)]
    (cond-> (assoc op :type :fail :error [class status code message])
      (http-500-classified? cl) (assoc :http-500? true :status 500 :code (or code "InternalError")))))

(def ^:private valid-post-upgrade-usage-states
  #{:certified :partial :healthy :active :ok :ready})

(def ^:private invalid-post-upgrade-usage-states
  #{:usage-not-durable :error :failed :deadlocked :stalled})

(defn normalize-usage-state
  "Normalize a scanner/data-usage state value (string or keyword such as
  `\"Unknown\"`, `\"certified\"`, `\"usage_not_durable\"`, `:partial`) into a
  lowercase hyphenated keyword, or `nil` if absent/blank."
  [v]
  (cond
    (keyword? v) (-> (name v) str/trim str/lower-case (str/replace #"_" "-") keyword)
    (string? v) (let [s (str/trim v)]
                  (when-not (str/blank? s)
                    (-> s str/lower-case (str/replace #"_" "-") keyword)))
    :else nil))

(defn extract-usage-health
  "Extract normalized scanner/usage health state from `/v5/scanner?view=DETAIL` and
  `/v5/dataUsage?view=DETAIL` HTTP responses for `buckets`.

  Strict fail-closed precedence:
    1. Any `:unknown` state (top-level or any bucket) wins (`rustfs/backlog#3489`).
    2. Any invalid/degraded top-level state (`:usage-not-durable`, `:error`,
       `:failed`, `:deadlocked`, `:stalled`) wins and is NEVER masked by a
       `:certified` bucket.
    3. Any invalid/degraded bucket state wins over healthy buckets.
    4. Otherwise selects focused bucket state -> top-level state -> any bucket
       state -> `:healthy` (if 2xx snapshot fields are present)."
  [scanner-resp usage-resp buckets]
  (let [s-status (:status scanner-resp 0)
        u-status (:status usage-resp 0)
        s-doc (admin/response-json scanner-resp)
        u-doc (admin/response-json usage-resp)
        buckets-map (when (map? (get u-doc "buckets_usage")) (get u-doc "buckets_usage"))
        bucket-states (into {}
                            (for [[b entry] buckets-map
                                  :when (map? entry)
                                  :let [st (normalize-usage-state
                                            (or (get entry "usage_value_state")
                                                (get entry "usageValueState")
                                                (get entry "usage_state")
                                                (get entry "state")))]
                                  :when st]
                              [b st]))
        top-state (normalize-usage-state
                   (or (get u-doc "usage_value_state")
                       (get u-doc "usageValueState")
                       (get u-doc "usage_state")
                       (get u-doc "usageState")
                       (get-in s-doc ["metrics" "usage_freshness" "state"])
                       (get-in s-doc ["usage_state"])))
        all-states (concat (when top-state [top-state]) (vals bucket-states))
        first-invalid-bucket (first (filter invalid-post-upgrade-usage-states (vals bucket-states)))
        focused-states (keep #(get bucket-states %) buckets)
        effective-state (cond
                          (some #(= :unknown %) all-states)
                          :unknown

                          (contains? invalid-post-upgrade-usage-states top-state)
                          top-state

                          first-invalid-bucket
                          first-invalid-bucket

                          (seq focused-states)
                          (first focused-states)

                          top-state
                          top-state

                          (seq bucket-states)
                          (first (vals bucket-states))

                          (and (<= 200 u-status 299) (map? u-doc)
                               (or (true? (get u-doc "usage_snapshot_complete"))
                                   (true? (get u-doc "usage_snapshot_converged"))
                                   (number? (get u-doc "objects_total_count"))
                                   (number? (get u-doc "objects_total_size"))))
                          :healthy

                          :else nil)]
    {:scanner-status-http s-status
     :scanner-enabled? (when (map? s-doc) (get s-doc "enabled"))
     :usage-http u-status
     :usage-state effective-state
     :top-usage-state top-state
     :bucket-usage-states bucket-states}))

(defn- query-node-version-info
  [test http node endpoint]
  (let [info-resp (try
                    (admin/admin-request! {:http http
                                           :endpoint endpoint
                                           :method "GET"
                                           :path (:cluster admin/paths)
                                           :observation-route (admin/observation-route test)
                                           :access-key (:access-key test)
                                           :secret-key (:secret-key test)
                                           :timeout-ms (:request-timeout-ms test 5000)})
                    (catch Throwable _ {:status 0 :body ""}))
        doc (admin/response-json info-resp)
        info-doc (or (get doc "info") doc)
        server-ver (or (get info-doc "version")
                       (get-in info-doc ["servers" 0 "version"])
                       (get info-doc "releaseTag"))
        bin-sha (when (and node (seq (:nodes test)))
                  (try
                    (let [res (c/on-nodes test [node]
                                          (fn [_ _]
                                            (c/su (str/trim (str (c/exec :sha256sum rdb/binary-path))))))
                          raw (str (get res node ""))]
                      (first (str/split raw #"\s+")))
                    (catch Throwable _ nil)))]
    {:server-version server-ver
     :binary-sha256 (when-not (str/blank? bin-sha) bin-sha)}))

(defrecord RollingUpgradeCasClient [conn http node endpoint cas-bucket ver-bucket state nonce-atom]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :node node
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c cas-bucket :versioned? false)
            (s3/ensure-bucket! c ver-bucket :versioned? true)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :ru-cas-genesis
      (let [table (get-in op [:value :table] "ru-table-0")
            p-key (ccas/pointer-key table)
            n (swap! nonce-atom inc)
            snap-id (str "ru-snap-" table "-0-" n)
            s-key (ccas/snapshot-key table 0 snap-id)
            snap-body (pr-str {:table table :seq 0 :snapshot-id snap-id :lineage [snap-id]})
            snap-sha (s3/sha256-hex snap-body)
            stage (try (s3/put-object! conn cas-bucket s-key snap-body) {:ok? true}
                       (catch Throwable e {:ok? false :error e}))]
        (if-not (:ok? stage)
          (read-err op (:error stage))
          (let [ptr-body (pr-str {:table table :seq 0 :parent-seq nil :parent-etag nil
                                  :snapshot-id snap-id :lineage [snap-id]
                                  :snapshot-key s-key :snapshot-sha256 snap-sha})
                ptr-sha (s3/sha256-hex ptr-body)
                base-val {:table table :key p-key :seq 0 :parent-seq nil :parent-etag nil
                          :snapshot-id snap-id :snapshot-key s-key :snapshot-sha256 snap-sha
                          :pointer-sha256 ptr-sha :sha256 ptr-sha :lineage [snap-id]
                          :conditional-mode :if-none-match}]
            (try
              (let [{:keys [etag sha256]} (s3/put-object! conn cas-bucket p-key ptr-body :if-none-match "*")
                    committed (assoc base-val :etag etag :pointer-sha256 sha256 :sha256 sha256)]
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
                      (assoc res :value base-val))
                    res)))))))

      :ru-cas-commit
      (let [table (get-in op [:value :table] "ru-table-0")
            p-key (ccas/pointer-key table)
            n (swap! nonce-atom inc)
            obs (try
                  (let [{:keys [body etag sha256]} (s3/get-object! conn cas-bucket p-key)
                        parsed (s3/parse-strict-edn body)]
                    (if (and (:ok? parsed) (map? (:value parsed)))
                      {:state :present :doc (:value parsed) :etag etag}
                      {:state :corrupt :corrupt (assoc parsed :table table :key p-key :sha256 sha256)}))
                  (catch Throwable e
                    (let [cl (s3/classify-exception e)]
                      (if (= :not-found (:class cl))
                        {:state :absent}
                        {:state :read-failed :error e}))))]
        (case (:state obs)
          :corrupt
          (assoc op :type :ok :value (:corrupt obs))

          :read-failed
          (read-err op (:error obs))

          :absent
          ;; Race genesis when absent
          (let [snap-id (str "ru-snap-" table "-0-" n)
                s-key (ccas/snapshot-key table 0 snap-id)
                snap-body (pr-str {:table table :seq 0 :snapshot-id snap-id :lineage [snap-id]})
                snap-sha (s3/sha256-hex snap-body)
                stage (try (s3/put-object! conn cas-bucket s-key snap-body) {:ok? true}
                           (catch Throwable e {:ok? false :error e}))]
            (if-not (:ok? stage)
              (read-err op (:error stage))
              (let [ptr-body (pr-str {:table table :seq 0 :parent-seq nil :parent-etag nil
                                      :snapshot-id snap-id :lineage [snap-id]
                                      :snapshot-key s-key :snapshot-sha256 snap-sha})
                    ptr-sha (s3/sha256-hex ptr-body)
                    base-val {:table table :key p-key :seq 0 :parent-seq nil :parent-etag nil
                              :snapshot-id snap-id :snapshot-key s-key :snapshot-sha256 snap-sha
                              :pointer-sha256 ptr-sha :sha256 ptr-sha :lineage [snap-id]
                              :conditional-mode :if-none-match}]
                (try
                  (let [{:keys [etag sha256]} (s3/put-object! conn cas-bucket p-key ptr-body :if-none-match "*")
                        committed (assoc base-val :etag etag :pointer-sha256 sha256 :sha256 sha256)]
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
                        (assoc res :value base-val)
                        res)))))))

          :present
          (let [cur-doc (:doc obs)
                raw-seq (:seq cur-doc)]
            (if-not (integer? raw-seq)
              (assoc op :type :ok :value {:corrupt-body (pr-str cur-doc)
                                          :reason :invalid-or-nil-seq
                                          :table table
                                          :key p-key})
              (let [cur-seq (long raw-seq)
                    cur-etag (:etag obs)
                    cur-lineage (vec (or (:lineage cur-doc) []))
                    next-seq (inc cur-seq)
                    snap-id (str "ru-snap-" table "-" next-seq "-" n)
                    next-lineage (conj cur-lineage snap-id)
                    s-key (ccas/snapshot-key table next-seq snap-id)
                    snap-body (pr-str {:table table :seq next-seq :parent-seq cur-seq
                                       :parent-etag cur-etag :snapshot-id snap-id :lineage next-lineage})
                    snap-sha (s3/sha256-hex snap-body)
                    stage (try (s3/put-object! conn cas-bucket s-key snap-body) {:ok? true}
                               (catch Throwable e {:ok? false :error e}))]
                (if-not (:ok? stage)
                  (read-err op (:error stage))
                  (let [ptr-body (pr-str {:table table :seq next-seq :parent-seq cur-seq :parent-etag cur-etag
                                          :snapshot-id snap-id :lineage next-lineage
                                          :snapshot-key s-key :snapshot-sha256 snap-sha})
                        ptr-sha (s3/sha256-hex ptr-body)
                        base-val {:table table :key p-key :seq next-seq :parent-seq cur-seq :parent-etag cur-etag
                                  :snapshot-id snap-id :snapshot-key s-key :snapshot-sha256 snap-sha
                                  :pointer-sha256 ptr-sha :sha256 ptr-sha :lineage next-lineage
                                  :conditional-mode :if-match}]
                    (try
                      (let [{:keys [etag sha256]} (s3/put-object! conn cas-bucket p-key ptr-body
                                                                  :if-match (str "\"" cur-etag "\""))
                            committed (assoc base-val :etag etag :pointer-sha256 sha256 :sha256 sha256)]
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
                              (assoc res :value base-val))
                            res)))))))))))

      :ru-cas-read
      (let [table (get-in op [:value :table] "ru-table-0")
            p-key (ccas/pointer-key table)]
        (let [fetched (try {:ok? true :resp (s3/get-object! conn cas-bucket p-key)}
                           (catch Throwable e {:ok? false :error e}))]
          (if-not (:ok? fetched)
            (let [cl (s3/classify-exception (:error fetched))]
              (if (= :not-found (:class cl))
                (assoc op :type :ok :value {:table table :key p-key :found? false})
                (read-err op (:error fetched))))
            (let [{:keys [body etag sha256]} (:resp fetched)
                  parsed (s3/parse-strict-edn body)]
              (if-not (and (:ok? parsed) (map? (:value parsed)))
                (assoc op :type :ok :value (assoc parsed :table table :key p-key :sha256 sha256))
                (let [doc (:value parsed)]
                  (assoc op :type :ok
                         :value {:table table :key p-key :found? true :seq (:seq doc)
                                 :snapshot-id (:snapshot-id doc) :etag etag
                                 :pointer-sha256 sha256 :sha256 sha256
                                 :lineage (:lineage doc)})))))))

      :ru-versioned-put
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [version-id sha256 etag]} (s3/put-object! conn ver-bucket key body)]
            (when (and version-id (not (str/blank? version-id)))
              (swap! state update :versioned-writes (fnil conj [])
                     {:key key :version-id version-id :sha256 sha256}))
            (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256 :etag etag}))
          (catch Throwable e
            (write-err op e))))

      :ru-versioned-get
      (if-let [sample (when-let [ws (seq (:versioned-writes @state))] (rand-nth ws))]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn ver-bucket (:key sample)
                                                 :version-id (:version-id sample))]
            (assoc op :type :ok :value (assoc sample :found? true :actual-sha256 sha256)))
          (catch Throwable e
            (let [cl (s3/classify-exception e)]
              (if (= :not-found (:class cl))
                (assoc op :type :ok :value (assoc sample :found? false))
                (read-err op e)))))
        (assoc op :type :fail :error :no-versioned-writes-yet))

      :ru-scanner-usage-probe
      (try
        (let [s-resp (admin/scanner-status! {:http http :endpoint endpoint
                                             :observation-route (admin/observation-route test)
                                             :access-key (:access-key test)
                                             :secret-key (:secret-key test)
                                             :timeout-ms (:request-timeout-ms test 5000)})
              u-resp (admin/data-usage! {:http http :endpoint endpoint
                                         :observation-route (admin/observation-route test)
                                         :access-key (:access-key test)
                                         :secret-key (:secret-key test)
                                         :timeout-ms (:request-timeout-ms test 5000)})
              health (extract-usage-health s-resp u-resp [cas-bucket ver-bucket])]
          (assoc op :type :ok :value (assoc health :endpoint endpoint :node node)))
        (catch Throwable e
          (read-err op e)))

      :ru-final-verify
      (try
        (let [tables (sort (or (seq (:tables @state)) ["ru-table-0"]))
              table-reports
              (into {}
                    (for [table tables
                          :let [p-key (ccas/pointer-key table)
                                ptr-obs (try
                                          (let [{:keys [body etag sha256]} (s3/get-object! conn cas-bucket p-key)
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
                         (not (:found? ptr-obs)) {:found? false}
                         (:corrupt ptr-obs) (:corrupt ptr-obs)
                         :else
                         (let [doc (:doc ptr-obs)
                               lineage (vec (or (:lineage doc) []))
                               known-snaps (get-in @state [:snapshots table] {})
                               snaps-out (into {}
                                               (for [sid (distinct (concat lineage (keys known-snaps)))
                                                     :let [s-key (get-in known-snaps [sid :snapshot-key])]
                                                     :when (seq s-key)]
                                                 [sid (try
                                                        (let [sr (s3/get-object! conn cas-bucket s-key)]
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
                            :snapshots snaps-out}))]))
              ver-checks (vec
                          (for [{:keys [key version-id sha256]} (:versioned-writes @state)]
                            (try
                              (let [r (s3/get-object! conn ver-bucket key :version-id version-id)]
                                {:key key :version-id version-id :found? true
                                 :expected-sha256 sha256 :actual-sha256 (:sha256 r)})
                              (catch Throwable e
                                (if (= :not-found (:class (s3/classify-exception e)))
                                  {:key key :version-id version-id :found? false
                                   :expected-sha256 sha256}
                                  (throw e))))))
              ver-info (query-node-version-info test http node endpoint)
              ;; Poll scanner/datausageinfo briefly so post-upgrade convergence settles
              ;; while catching deadlocked `Unknown` state (#3489).
              deadline (+ (System/currentTimeMillis)
                          (if (seq (:nodes test)) 15000 0))
              health (loop []
                       (let [s-resp (try (admin/scanner-status! {:http http :endpoint endpoint
                                                                 :observation-route (admin/observation-route test)
                                                                 :access-key (:access-key test)
                                                                 :secret-key (:secret-key test)
                                                                 :timeout-ms (:request-timeout-ms test 5000)})
                                         (catch Throwable _ {:status 0 :body ""}))
                             u-resp (try (admin/data-usage! {:http http :endpoint endpoint
                                                             :observation-route (admin/observation-route test)
                                                             :access-key (:access-key test)
                                                             :secret-key (:secret-key test)
                                                             :timeout-ms (:request-timeout-ms test 5000)})
                                         (catch Throwable _ {:status 0 :body ""}))
                             h (extract-usage-health s-resp u-resp [cas-bucket ver-bucket])]
                         (if (or (not= :unknown (:usage-state h))
                                 (>= (System/currentTimeMillis) deadline))
                           h
                           (do (Thread/sleep 1000) (recur)))))]
          (assoc op :type :ok
                 :value (merge {:endpoint endpoint
                                :node node
                                :tables table-reports
                                :versioned-checks ver-checks}
                               ver-info
                               health)))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

;; ---------------------------------------------------------------------------
;; Rolling Upgrade CAS + #3489 Scanner Usage-State Checker
;; ---------------------------------------------------------------------------

(defn- client-http-500?
  [op]
  (let [v (:value op)
        err (:error op)
        status (or (:status op)
                   (when (map? v) (:status v))
                   (when (sequential? err) (second err)))
        code (or (:code op)
                 (when (map? v) (:code v))
                 (when (sequential? err) (nth err 2 nil)))]
    (boolean
     (and (not= :nemesis (:process op))
          (#{:ok :fail :info} (:type op))
          (or (true? (:http-500? op))
              (and (map? v) (true? (:http-500? v)))
              (= 500 status)
              (= "InternalError" code))))))

(defn rolling-upgrade-cas-checker
  "Jepsen checker for `:rolling-upgrade-cas` verifying:
    1. Zero linearizability / conditional-CAS regressions during mixed-version
       windows (delegates CAS invariants to `conditional-cas/check-cas-history`);
    2. Zero versioned object loss or payload corruption;
    3. Zero HTTP 500 `InternalError` spikes on mixed-version RPC (`:max-http-500`,
       default `0`);
    4. All cluster nodes converge to the target binary/version post-upgrade;
    5. Post-upgrade scanner/usage health endpoints report a valid state rather
       than deadlocked `Unknown` (`rustfs/backlog#3489`)."
  ([] (rolling-upgrade-cas-checker {}))
  ([{:keys [min-transitions max-http-500]
     :or {min-transitions 3
          max-http-500 0}}]
   (reify checker/Checker
     (check [_ test history opts]
       (let [min-req (long (or (:min-transitions opts) min-transitions))
             max-500 (long (or (:max-http-500 opts) max-http-500))
             cas-result (ccas/check-cas-history test history
                                                {:genesis-f :ru-cas-genesis
                                                 :commit-f :ru-cas-commit
                                                 :read-f :ru-cas-read
                                                 :verify-f :ru-final-verify
                                                 :min-transitions min-req})
             ;; 1. Versioned read/write integrity
             ok-ver-puts (vec (filter #(and (= :ok (:type %)) (= :ru-versioned-put (:f %))) history))
             ok-ver-gets (vec (filter #(and (= :ok (:type %)) (= :ru-versioned-get (:f %))) history))
             ver-missing-vid (for [op ok-ver-puts
                                   :let [vid (get-in op [:value :version-id])]
                                   :when (or (nil? vid) (str/blank? (str vid)) (= "null" (str vid)))]
                               {:type :missing-version-id
                                :key (get-in op [:value :key]) :index (:index op)})
             ver-mid-errors (for [op ok-ver-gets
                                  :let [{:keys [key version-id found? sha256 actual-sha256]} (:value op)]
                                  :when (or (false? found?)
                                            (and sha256 actual-sha256 (not= sha256 actual-sha256)))]
                              {:type :versioned-object-lost-or-corrupted
                               :key key :version-id version-id :found? found?
                               :expected sha256 :actual actual-sha256 :index (:index op)})

             ;; 2. Zero HTTP 500 InternalError spikes on mixed-version RPC
             http-500-ops (filterv client-http-500? history)
             http-500-errors (when (> (count http-500-ops) max-500)
                               [{:type :mixed-version-rpc-500-internal-error
                                 :count (count http-500-ops)
                                 :max-allowed max-500
                                 :samples (mapv #(select-keys % [:index :f :type :error :status :code])
                                                (take 8 http-500-ops))}])

             ;; 3. Rolling upgrade observation & target-version convergence across all nodes
             upgrade-ops (filterv #(and (= :nemesis (:process %))
                                        (= :upgrade-node (:f %))
                                        (= :info (:type %))
                                        (map? (:value %))
                                        (not (:skipped? (:value %))))
                                  history)
             verifies (vec (filter #(and (= :ok (:type %)) (= :ru-final-verify (:f %))) history))
             upgrade-observed? (or (seq upgrade-ops)
                                   (some #(true? (get-in % [:value :upgrade-observed?])) verifies))
             target-shas-from-nem (set (keep #(get-in % [:value :binary-sha256]) upgrade-ops))
             ver-final-errors
             (for [vop verifies
                   :let [ep (get-in vop [:value :endpoint])]
                   vc (get-in vop [:value :versioned-checks] [])
                   :when (or (false? (:found? vc))
                             (and (:expected-sha256 vc) (:actual-sha256 vc)
                                  (not= (:expected-sha256 vc) (:actual-sha256 vc))))]
               {:type :versioned-object-lost-or-corrupted
                :endpoint ep :key (:key vc) :version-id (:version-id vc)
                :found? (:found? vc) :expected (:expected-sha256 vc) :actual (:actual-sha256 vc)})

             convergence-errors
             (let [old-label-nodes (for [vop verifies
                                         :when (= :old (get-in vop [:value :version-label]))]
                                     {:type :nodes-did-not-converge-to-target-version
                                      :reason :node-still-on-old-version
                                      :endpoint (get-in vop [:value :endpoint])
                                      :node (get-in vop [:value :node])})
                   non-blank-str (fn [x] (when (and (some? x) (not (str/blank? (str x)))) (str x)))
                   ;; Fail closed when query-node-version-info returns nil/blank for BOTH version & binary SHA-256,
                   ;; or returns nil/blank binary SHA-256 when a target SHA-256 is expected.
                   missing-ver-nodes (for [vop verifies
                                           :let [sha (non-blank-str (get-in vop [:value :binary-sha256]))
                                                 sver (non-blank-str (get-in vop [:value :server-version]))
                                                 expected-sha (or (non-blank-str (get-in vop [:value :target-binary-sha256]))
                                                                  (when (= 1 (count target-shas-from-nem))
                                                                    (non-blank-str (first target-shas-from-nem))))]
                                           :when (or (and (nil? sha) (nil? sver))
                                                     (and expected-sha (nil? sha)))]
                                       {:type :nodes-did-not-converge-to-target-version
                                        :reason (if (and expected-sha (nil? sha))
                                                  :missing-binary-sha256
                                                  :missing-node-version-info)
                                        :endpoint (get-in vop [:value :endpoint])
                                        :node (get-in vop [:value :node])
                                        :expected-binary-sha256 expected-sha})
                   reported-shas (vec (keep #(non-blank-str (get-in % [:value :binary-sha256])) verifies))
                   reported-vers (vec (keep #(non-blank-str (get-in % [:value :server-version])) verifies))
                   target-sha-mismatches (for [vop verifies
                                               :let [actual (non-blank-str (get-in vop [:value :binary-sha256]))
                                                     expected (or (non-blank-str (get-in vop [:value :target-binary-sha256]))
                                                                  (when (= 1 (count target-shas-from-nem))
                                                                    (non-blank-str (first target-shas-from-nem))))]
                                               :when (and expected actual (not= expected actual))]
                                           {:type :nodes-did-not-converge-to-target-version
                                            :reason :binary-sha256-mismatch
                                            :endpoint (get-in vop [:value :endpoint])
                                            :expected expected :actual actual})
                   mixed-shas (when (> (count (set reported-shas)) 1)
                                [{:type :nodes-did-not-converge-to-target-version
                                  :reason :divergent-binary-sha256
                                  :observed-sha256s (vec (set reported-shas))}])
                   mixed-vers (when (> (count (set reported-vers)) 1)
                                [{:type :nodes-did-not-converge-to-target-version
                                  :reason :divergent-server-version
                                  :observed-versions (vec (set reported-vers))}])
                   ;; Verify ALL cluster nodes completed upgrade (not just a partial subset).
                   last-nem-versions (get-in (last upgrade-ops) [:value :versions])
                   nem-unconverged (when (and (map? last-nem-versions)
                                              (some #(= :old %) (vals last-nem-versions)))
                                     [{:type :nodes-did-not-converge-to-target-version
                                       :reason :nemesis-versions-still-mixed
                                       :versions last-nem-versions}])
                   expected-cluster-nodes (cond
                                            (seq (:nodes test)) (set (map topo/node-name (:nodes test)))
                                            (seq verifies) (set (keep #(some-> (get-in % [:value :node]) topo/node-name) verifies))
                                            :else #{})
                   upgraded-nodes (into (set (keep #(some-> (get-in % [:value :node]) topo/node-name) upgrade-ops))
                                        (when (map? last-nem-versions)
                                          (keep (fn [[n st]] (when (= :new st) (topo/node-name n))) last-nem-versions)))
                   missing-upgraded (when (and (seq upgrade-ops) (seq expected-cluster-nodes))
                                      (vec (sort (remove upgraded-nodes expected-cluster-nodes))))
                   incomplete-upgrade (when (seq missing-upgraded)
                                        [{:type :nodes-did-not-converge-to-target-version
                                          :reason :incomplete-cluster-upgrade
                                          :missing-upgraded-nodes missing-upgraded
                                          :upgraded-nodes (vec (sort upgraded-nodes))}])
                   verified-node-names (set (keep #(some-> (get-in % [:value :node]) topo/node-name) verifies))
                   missing-verified (when (and (seq (:nodes test)) (seq verified-node-names))
                                      (vec (sort (remove verified-node-names (set (map topo/node-name (:nodes test)))))))
                   incomplete-verify (when (seq missing-verified)
                                       [{:type :nodes-did-not-converge-to-target-version
                                         :reason :missing-final-verify-nodes
                                         :missing-verified-nodes missing-verified}])]
               (concat old-label-nodes
                       missing-ver-nodes
                       target-sha-mismatches
                       mixed-shas
                       mixed-vers
                       nem-unconverged
                       incomplete-upgrade
                       incomplete-verify))

             ;; 4. Post-upgrade scanner/usage health guard (#3489: must NOT deadlock in `Unknown`)
             scanner-usage-errors
             (for [vop verifies
                   :let [{:keys [endpoint scanner-status-http usage-http usage-state top-usage-state bucket-usage-states]} (:value vop)
                         norm-state (normalize-usage-state usage-state)
                         norm-top (normalize-usage-state top-usage-state)
                         norm-bucket-states (into {} (for [[b st] (or bucket-usage-states {})]
                                                       [b (normalize-usage-state st)]))
                         unknown-buckets (vec (for [[b st] norm-bucket-states :when (= :unknown st)] b))
                         invalid-buckets (vec (for [[b st] norm-bucket-states
                                                    :when (contains? invalid-post-upgrade-usage-states st)]
                                                [b st]))]
                   err (cond-> []
                         (and (number? scanner-status-http) (not (<= 200 scanner-status-http 299)))
                         (conj {:type :post-upgrade-scanner-health-failed
                                :endpoint endpoint :http-status scanner-status-http})

                         (and (number? usage-http) (not (<= 200 usage-http 299)))
                         (conj {:type :post-upgrade-usage-health-failed
                                :endpoint endpoint :http-status usage-http})

                         (or (= :unknown norm-state) (= :unknown norm-top) (seq unknown-buckets))
                         (conj {:type :scanner-usage-state-deadlocked-unknown
                                :issue "rustfs/backlog#3489"
                                :endpoint endpoint
                                :usage-state norm-state
                                :top-usage-state norm-top
                                :unknown-buckets unknown-buckets})

                         (or (contains? invalid-post-upgrade-usage-states norm-state)
                             (contains? invalid-post-upgrade-usage-states norm-top)
                             (seq invalid-buckets))
                         (conj {:type :scanner-usage-state-invalid
                                :endpoint endpoint
                                :usage-state norm-state
                                :top-usage-state norm-top
                                :invalid-buckets invalid-buckets}))]
               err)
             valid-usage-observed? (boolean
                                    (some (fn [vop]
                                            (let [st (normalize-usage-state (get-in vop [:value :usage-state]))]
                                              (contains? valid-post-upgrade-usage-states st)))
                                          verifies))
             errors (vec (concat (:errors cas-result)
                                 ver-missing-vid
                                 ver-mid-errors
                                 ver-final-errors
                                 http-500-errors
                                 convergence-errors
                                 scanner-usage-errors))]
         {:valid? (cond
                    (seq errors) false
                    (or (not upgrade-observed?)
                        (empty? ok-ver-puts)
                        (empty? verifies)
                        (not valid-usage-observed?)
                        (= :unknown (:valid? cas-result))) :unknown
                    :else true)
          :upgrade-transitions (count upgrade-ops)
          :cas-transitions (:cas-transitions cas-result)
          :versioned-puts (count ok-ver-puts)
          :http-500-count (count http-500-ops)
          :verified-endpoints (count verifies)
          :valid-usage-observed? valid-usage-observed?
          :errors errors})))))

(defn rolling-upgrade-cas-workload
  "Construct the `:rolling-upgrade-cas` Jepsen workload."
  [opts]
  (let [table-count (max 1 (min 4 (long (:key-count opts 2))))
        tables (mapv #(str "ru-table-" %) (range table-count))
        ver-keys (mapv #(str "ru-ver-" %) (range (max 2 table-count)))
        state (atom {:tables (set tables) :snapshots {} :versioned-writes []})
        nonce-atom (atom 0)
        ver-seq (atom 0)
        cas-bkt (:bucket opts)
        ver-bkt (str (:bucket opts) "-ru-ver")
        cas-commit-gen (fn [_ _] {:type :invoke :f :ru-cas-commit :value {:table (rand-nth tables)}})
        cas-read-gen (fn [_ _] {:type :invoke :f :ru-cas-read :value {:table (rand-nth tables)}})
        ver-put-gen (fn [_ _]
                      (let [i (swap! ver-seq inc)]
                        {:type :invoke :f :ru-versioned-put
                         :value {:key (nth ver-keys (mod i (count ver-keys)))
                                 :body (str "ru-versioned-" i)}}))
        ver-get-gen (fn [_ _] {:type :invoke :f :ru-versioned-get})
        probe-gen (fn [_ _] {:type :invoke :f :ru-scanner-usage-probe})
        client-mix (gen/mix [cas-commit-gen cas-commit-gen cas-commit-gen
                             cas-read-gen ver-put-gen ver-put-gen ver-get-gen probe-gen])]
    {:client (RollingUpgradeCasClient. nil nil nil nil cas-bkt ver-bkt state nonce-atom)
     :phased-generator-fn
     (fn [test nem-pkg recovery-gen]
       (let [node-count (max 1 (count (:nodes test)))
             faults (set (:faults test))
             has-rolling? (contains? faults :rolling-upgrade)
             has-old-bin? (not (str/blank? (:upgrade-from-binary test)))
             interval (max 1 (long (:nemesis-interval test 12)))
             ;; Stage all nodes on --upgrade-from-binary before opening mixed-version window
             pre-stage-old (when (and has-rolling? has-old-bin?)
                             (gen/phases
                              (gen/log "Staging fleet on --upgrade-from-binary prior to rolling upgrade")
                              (gen/nemesis (repeat node-count {:type :info :f :rollback-node}))))
             warmup (gen/clients
                     (concat (mapv #(gen/once {:type :invoke :f :ru-cas-genesis :value {:table %}}) tables)
                             [(gen/once {:type :invoke :f :ru-versioned-put
                                         :value {:key (first ver-keys) :body "ru-warmup-v0"}})]))
             time-limit (max 1 (long (:time-limit test 90)))
             client-traffic (->> client-mix
                                 (gen/stagger (/ 1.0 (:rate test 10)))
                                 (gen/time-limit time-limit))
             ;; During mixed-version window: deterministically upgrade ALL `node-count`
             ;; nodes 1-by-1 without wrapping `upgrade-seq` in `gen/time-limit` and using
             ;; `gen/any` (not `gen/mix`) so extra faults or short time limits NEVER
             ;; truncate upgrades before every node finishes transitioning to target binary.
             upgrade-stagger (max 1 (min interval (quot time-limit (inc node-count))))
             upgrade-seq (when has-rolling?
                           (->> (repeat node-count {:type :info :f :upgrade-node})
                                (gen/stagger upgrade-stagger)))
             extra-faults (disj faults :rolling-upgrade)
             extra-nem-gen (when (seq extra-faults)
                             (:generator (rnem/build-nemesis-package (assoc test :faults extra-faults))))
             during-nem (cond
                          (and upgrade-seq extra-nem-gen)
                          (gen/any upgrade-seq (gen/time-limit time-limit extra-nem-gen))

                          upgrade-seq
                          upgrade-seq

                          (:generator nem-pkg)
                          (gen/time-limit time-limit (:generator nem-pkg))

                          :else nil)
             during (if during-nem
                      (gen/nemesis during-nem client-traffic)
                      (gen/clients client-traffic))]
         (gen/phases
          pre-stage-old
          warmup
          during
          recovery-gen
          (gen/log "Running post-upgrade CAS, version convergence, and #3489 scanner usage verification")
          (gen/clients (gen/each-node (gen/once {:type :invoke :f :ru-final-verify}))))))
     :checker (rolling-upgrade-cas-checker)}))
