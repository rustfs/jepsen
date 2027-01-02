(ns rustfs.jepsen.express-workloads
  "All 6 AWS S3 Express One Zone (Directory Buckets) Jepsen consistency and
  fault-injection workloads (`JEP-01..JEP-06`) and independent checkers:

    - `JEP-01` `:express-append`         -> dual writers racing identical write-offset-bytes,
                                            contiguous byte verification, Elle anomaly detection,
                                            exact `InvalidWriteOffset` error-code validation.
    - `JEP-02` `:express-rename`         -> concurrent A->B / B->A conditional renames &
                                            `ClientToken` replays/mismatches under pause &
                                            asymmetric-partition, dual-key + token-ledger
                                            Knossos linearizability model & single-page LIST.
    - `JEP-03` `:express-session-expiry` -> fixed-stale credentials vs auto-refresh client across
                                            session TTL, policy revocation, clock jump & partition;
                                            zero post-revocation/post-expiry stale successes,
                                            fail-closed partitioned nodes, recovery availability.
    - `JEP-04` `:express-zone`           -> A1->A2 same-AZ expansion + B1 foreign AZ under
                                            asymmetric partition & stale node rejoin; generation
                                            fencing, identical AZ-A reads, AZ-B data rejection.
    - `JEP-05` `:express-rolling`        -> rolling upgrade mixing general-purpose CAS and
                                            directory bucket writes; mixed-version gating,
                                            pre-activation rollback safety, post-activation
                                            downgrade refusal, full durability of acked writes.
    - `JEP-06` `:express-mixed`          -> alternating append, rename, conditional delete, and
                                            recreate across two fixed keys under kill & dropped
                                            responses; stable object-identity tracking preventing
                                            stale-gen mutation and failed-delete state mutation."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [elle.list-append :as elle-list]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [knossos.model :as model]
            [knossos.search :as search]
            [knossos.wgl :as wgl]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.s3-express :as ex]
            [rustfs.jepsen.topology :as topo])
  (:import [java.nio.charset StandardCharsets]
           [java.security SecureRandom]
           [knossos.model Model]))

;; ---------------------------------------------------------------------------
;; Shared Helpers: Directory Bucket Config, Monotonic Timestamps, Error Mapping
;; ---------------------------------------------------------------------------

(defn express-zone-id
  [opts]
  (or (:express-zone-id opts) ex/default-zone-id))

(defn express-foreign-zone-id
  [opts]
  (or (:express-foreign-zone-id opts) ex/default-foreign-zone-id))

(defn express-region
  [opts]
  (or (:express-region opts) ex/default-region))

(defn express-domain
  [opts]
  (or (:express-domain opts) ex/default-domain))

(defn express-account-id
  [opts]
  (or (:express-account-id opts) ex/default-account-id))

(defn express-zone-pools-spec
  "Build the `RUSTFS_ZONES` pool-to-AZ mapping string for multi-pool Express
  workloads (`JEP-04`):
    - 1 pool:   `<zone-a>`
    - 2 pools:  `<zone-a>=0,1` (or `<zone-a>=0;<zone-b>=1` if `:az-pools :b1` explicitly configured)
    - >=3 pools: `<zone-a>=0,1;<zone-b>=2[,...]` (Pool 0 = A1, Pool 1 = A2, Pool 2+ = B1)"
  [opts]
  (let [zone-a (express-zone-id opts)
        zone-b (express-foreign-zone-id opts)
        pools (long (or (:pools opts) 1))]
    (cond
      (>= pools 3)
      (str zone-a "=0,1;" zone-b "=" (str/join "," (range 2 pools)))

      (= pools 2)
      (if (seq (get-in opts [:az-pools :b1]))
        (str zone-a "=0;" zone-b "=1")
        (str zone-a "=0,1"))

      :else zone-a)))

(def default-express-sse-master-key
  "Default 32-byte base64 SSE-S3 master key for disposable Jepsen directory-bucket
  clusters when KMS is not configured (`--rustfs-env RUSTFS_SSE_S3_MASTER_KEY=...`
  still takes top precedence via `db/build-node-env`)."
  "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")

(defn express-db-env
  "Build the RustFS server environment map exported via `:db-env` by every S3
  Express workload so `setup!` aligns `RUSTFS_ZONE_ID`, `RUSTFS_ZONES`,
  `RUSTFS_REGION`, `RUSTFS_ACCOUNT_ID`, `RUSTFS_SERVER_DOMAINS`, and
  `RUSTFS_SSE_S3_MASTER_KEY` with CLI options."
  ([opts] (express-db-env opts {}))
  ([opts {:keys [zones-spec]}]
   (let [zone-id (express-zone-id opts)
         region (express-region opts)
         domain (express-domain opts)
         account-id (express-account-id opts)
         zones (or zones-spec (:express-zones opts) zone-id)]
     {:RUSTFS_ZONE_ID zone-id
      :RUSTFS_ZONES zones
      :RUSTFS_REGION region
      :RUSTFS_ACCOUNT_ID account-id
      :RUSTFS_SERVER_DOMAINS domain
      :RUSTFS_SSE_S3_MASTER_KEY default-express-sse-master-key})))

(defn express-bucket-name
  "Resolve or derive a valid `<base>--<zone-id>--x-s3` directory bucket name."
  ([opts] (express-bucket-name opts (express-zone-id opts)))
  ([opts zone-id]
   (let [raw (:bucket opts "jepsen")]
     (if (ex/parse-directory-bucket raw)
       raw
       (ex/directory-bucket-name raw zone-id)))))

(defn- make-node-express-client
  [test node & {:keys [bucket zone-id access-key secret-key session-provider
                       session-mode initial-session refresh-margin-ms]}]
  (let [z (or zone-id (express-zone-id test))
        b (or bucket (express-bucket-name test z))]
    (ex/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                     :scheme "http"
                     :bucket b
                     :zone-id z
                     :region (express-region test)
                     :domain (express-domain test)
                     :access-key (or access-key (:access-key test))
                     :secret-key (or secret-key (:secret-key test))
                     :timeout-ms (:request-timeout-ms test 5000)
                     :session-mode (or session-mode :read-write)
                     :session-provider (or session-provider :auto-refresh)
                     :initial-session initial-session
                     :refresh-margin-ms refresh-margin-ms
                     :node (topo/node-name node)})))

(defn- make-node-gp-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :region (express-region test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- handle-express-write-err
  [op ^Throwable e & [extra-secrets]]
  (let [{:keys [class status code message]} (ex/classify-error e extra-secrets)
        err-vec [class status code message]]
    (if (#{:precondition :definite-fail :not-found} class)
      (assoc op :type :fail :status status :code code :error err-vec)
      (assoc op :type :info :status status :code code :error err-vec))))

(defn- handle-express-read-err
  [op ^Throwable e & [extra-secrets]]
  (let [{:keys [class status code message]} (ex/classify-error e extra-secrets)]
    (assoc op :type :fail :status status :code code :error [class status code message])))

(defn- ensure-history
  "Normalize any vector/seq of op maps into a Jepsen `IHistory` with monotonic
  `:index` values."
  [history]
  (if (instance? jepsen.history.IHistory history)
    history
    (h/history
     (map-indexed (fn [idx op]
                    (cond-> op
                      (nil? (:index op)) (assoc :index idx)
                      (nil? (:time op)) (assoc :time (* idx 1000000))))
                  history))))

(defn- paired-ops-by-f
  "Pair `:invoke` with `:ok`/`:fail`/`:info` completions per `:process` for ops
  whose `:f` is in `f-set`. Attaches `:start` (invoke index), `:end` (completion
  index, or `Long/MAX_VALUE` for `:info` / dangling invokes), `:invoke-ms`,
  `:invoke-value`, and merged `:value`."
  [history f-set]
  (let [indexed (map-indexed (fn [i op] (assoc op :_idx (or (:index op) i))) history)
        [done open]
        (reduce (fn [[done open] {:keys [f process type _idx value] :as op}]
                  (if-not (contains? f-set f)
                    [done open]
                    (case type
                      :invoke
                      [done (assoc open process (assoc op :start _idx))]

                      (:ok :fail :info)
                      (let [inv (get open process)
                            merged-val (cond
                                         (and (map? (:value inv)) (map? value)) (merge (:value inv) value)
                                         (some? value) value
                                         :else (:value inv))]
                        [(conj done (assoc op
                                           :start (:start inv _idx)
                                           :end (if (= :info type) Long/MAX_VALUE _idx)
                                           :complete-idx _idx
                                           :invoke-ms (or (:invoke-ms op)
                                                          (get-in op [:value :invoke-ms])
                                                          (:invoke-ms inv)
                                                          (get-in inv [:value :invoke-ms]))
                                           :invoke-value (:value inv)
                                           :value merged-val))
                         (dissoc open process)])

                      [done open])))
                [[] {}]
                indexed)
        dangling (for [inv (vals open)]
                   (assoc inv
                          :type :info
                          :start (:start inv (:_idx inv))
                          :end Long/MAX_VALUE
                          :complete-idx Long/MAX_VALUE
                          :invoke-ms (or (:invoke-ms inv) (get-in inv [:value :invoke-ms]))
                          :invoke-value (:value inv)
                          :dangling? true))]
    (vec (concat done dangling))))

(defn- secret-leak-errors
  [history]
  (let [leaks (ex/find-secret-leaks (vec history))]
    (when (seq leaks)
      [{:type :secret-leaked-in-history
        :count (count leaks)
        :samples (vec (take 8 leaks))}])))

(defn- failed-final-probe-errors
  "Fail closed if ANY post-recovery final verification probe failed (`:fail`)
  or remained indeterminate (`:info`), ensuring a dead or unreachable cluster
  can NEVER pass a checker."
  [ops]
  (vec
   (for [op ops
         :when (not= :ok (:type op))]
     {:type :post-recovery-probe-failed
      :f (:f op)
      :op-type (:type op)
      :node (or (:node op) (get-in op [:value :node]))
      :key (get-in op [:value :key])
      :status (:status op)
      :code (:code op)
      :error (:error op)
      :index (:complete-idx op)})))

(defn- normalize-knossos-history
  "Prepare a client history for `knossos.linear/start-analysis`:
    1. Drops paired `(:invoke, :fail)` operations (failed ops never transition
       linearizable state, and stripping them avoids Knossos's strict
       `(= (:value invoke) (:value fail))` assertion when clients enrich failure
       metadata).
    2. Propagates enriched completion metadata from `:info` ops back onto their
       matching `:invoke` op so Knossos models 0-or-1 `:info` transitions with
       complete payload fields and satisfies Knossos's invoke/info invariants."
  [client-history]
  (let [ops (vec client-history)
        ;; First pass: identify invoke indices paired with :fail (to drop) and
        ;; :info completions (to merge value onto invoke).
        {:keys [drop-idxs merged-val-by-idx]}
        (loop [i 0
               open {}
               drop-idxs #{}
               merged-val-by-idx {}]
          (if (< i (count ops))
            (let [{:keys [process type value]} (nth ops i)]
              (case type
                :invoke
                (recur (inc i) (assoc open process i) drop-idxs merged-val-by-idx)

                :fail
                (if-let [inv-i (get open process)]
                  (recur (inc i) (dissoc open process) (conj drop-idxs inv-i i) merged-val-by-idx)
                  (recur (inc i) open (conj drop-idxs i) merged-val-by-idx))

                :info
                (if-let [inv-i (get open process)]
                  (let [inv-v (:value (nth ops inv-i))
                        merged (if (and (map? inv-v) (map? value)) (merge inv-v value) (or value inv-v))]
                    (recur (inc i) (dissoc open process) drop-idxs
                           (assoc merged-val-by-idx inv-i merged i merged)))
                  (recur (inc i) open drop-idxs merged-val-by-idx))

                :ok
                (recur (inc i) (dissoc open process) drop-idxs merged-val-by-idx)

                (recur (inc i) open drop-idxs merged-val-by-idx)))
            {:drop-idxs drop-idxs :merged-val-by-idx merged-val-by-idx}))]
    (->> (keep-indexed
          (fn [i op]
            (when-not (contains? drop-idxs i)
              (if (contains? merged-val-by-idx i)
                (assoc op :value (get merged-val-by-idx i))
                op)))
          ops)
         (map-indexed (fn [idx op] (assoc op :index idx :time (* idx 1000000))))
         vec)))

(defn- analyze-knossos
  "Run bounded Knossos WGL linearizability search on `model` and `client-history`."
  [model-init client-history time-limit-ms]
  (let [normalized (normalize-knossos-history client-history)]
    (if (empty? normalized)
      {:valid? :unknown :analyzer :wgl}
      (let [hist (ensure-history normalized)
            analysis (wgl/start-analysis model-init hist)]
        (try
          (-> (search/run analysis {:time-limit (long time-limit-ms)})
              (assoc :analyzer :wgl)
              (update :final-paths #(vec (take 8 %)))
              (update :configs #(vec (take 8 %))))
          (finally
            (search/abort! analysis :analysis-finished)
            (search/results analysis 1000 nil)))))))

;; ===========================================================================
;; JEP-01: `:express-append` — Concurrent Write-Offset Append Linearizability
;; ===========================================================================

(defn- append-chunk-tag
  [chunk-id offset]
  (subs (s3/sha256-hex (str "jep01:" chunk-id ":" offset)) 0 8))

(defn encode-append-chunk
  "Build a deterministic self-verifying byte frame for `JEP-01` append testing.
  Encodes `[chunk-id, expected-offset, integrity-tag]` so off-by-one offsets,
  torn writes, overlapping splices, or duplicates are detected immediately."
  [chunk-id offset]
  (format "[CH|%08d|%010d|%s]\n"
          (long chunk-id)
          (long offset)
          (append-chunk-tag chunk-id offset)))

(defn parse-append-stream
  "Parse a complete object body into an ordered vector of verified append frames.
  Returns `{:ok? true :chunks [...] :chunk-ids [...] :byte-length n}` or
  `{:ok? false :reason kw ...}` on any corruption, offset mismatch, or tear."
  [^String body]
  (cond
    (not (string? body))
    {:ok? false :reason :non-string-body :corrupt-body (pr-str body)}

    (= "" body)
    {:ok? true :chunks [] :chunk-ids [] :byte-length 0}

    (not (str/ends-with? body "\n"))
    {:ok? false :reason :truncated-append-frame :corrupt-body body}

    :else
    (let [lines (str/split body #"\n" -1)
          ;; Trailing newline produces one final empty element
          records (butlast lines)]
      (loop [remaining records
             cursor 0
             chunks []]
        (if-let [line (first remaining)]
          (let [frame-bytes (+ (alength (.getBytes ^String line StandardCharsets/UTF_8)) 1)]
            (if-let [[_ id-s off-s tag] (re-matches #"^\[CH\|(\d+)\|(\d+)\|([0-9a-f]{8})\]$" line)]
              (let [cid (Long/parseLong id-s)
                    embedded-off (Long/parseLong off-s)
                    expected-tag (append-chunk-tag cid embedded-off)]
                (cond
                  (not= embedded-off cursor)
                  {:ok? false :reason :non-contiguous-chunk-offset
                   :expected-offset cursor :embedded-offset embedded-off
                   :chunk-id cid :corrupt-body line}

                  (not= tag expected-tag)
                  {:ok? false :reason :corrupt-chunk-tag
                   :chunk-id cid :expected-tag expected-tag :actual-tag tag
                   :corrupt-body line}

                  :else
                  (recur (next remaining)
                         (+ cursor frame-bytes)
                         (conj chunks {:chunk-id cid
                                       :offset cursor
                                       :len frame-bytes
                                       :end (+ cursor frame-bytes)}))))
              {:ok? false :reason :malformed-append-frame
               :offset cursor :corrupt-body line}))
          {:ok? true
           :chunks chunks
           :chunk-ids (mapv :chunk-id chunks)
           :byte-length cursor})))))

(def ^:private valid-offset-conflict-codes
  #{"InvalidWriteOffset" "ConditionalRequestConflict" "PreconditionFailed" "TooManyParts"})

(defrecord ExpressAppendClient [conn bucket zone-id node known-offsets]
  client/Client
  (open! [this test n]
    (assoc this
           :conn (make-node-express-client test n :bucket bucket :zone-id zone-id)
           :node (topo/node-name n)))

  (setup! [_ test]
    (let [c (make-node-express-client test (first (:nodes test))
                                      :bucket bucket :zone-id zone-id :session-provider :iam-only)]
      (try
        (ex/ensure-directory-bucket! c bucket :zone-id zone-id)
        (finally (ex/close-client! c)))))

  (invoke! [_ _test op]
    (let [t0 (System/nanoTime)
          op (assoc op :node node :invoke-ns t0)]
      (case (:f op)
        :express-append
        (let [{:keys [key chunk-id write-offset-bytes]} (:value op)
              offset (long (or write-offset-bytes (get @known-offsets key 0)))
              frame (encode-append-chunk chunk-id offset)
              frame-bytes (.getBytes ^String frame StandardCharsets/UTF_8)
              flen (alength frame-bytes)
              expected-size (+ offset flen)
              payload-sha (s3/sha256-hex frame-bytes)
              payload-crc (ex/crc64nvme-base64 frame-bytes)
              base-val (assoc (:value op)
                              :key key
                              :chunk-id chunk-id
                              :write-offset-bytes offset
                              :payload-len flen
                              :expected-new-size expected-size
                              :payload-sha256 payload-sha
                              :payload-crc64nvme payload-crc)]
          (try
            (let [resp (ex/append-object! conn bucket key offset frame-bytes
                                          :checksum-algorithm "CRC64NVME"
                                          :checksum-crc64nvme payload-crc)
                  actual-size (or (:object-size resp) expected-size)]
              (swap! known-offsets update key #(max (long (or % 0)) (long actual-size)))
              (assoc op
                     :type :ok
                     :complete-ns (System/nanoTime)
                     :value (assoc base-val
                                   :status (:status resp)
                                   :raw-etag (:raw-etag resp)
                                   :object-size (:object-size resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        (:express-get :express-final-get)
        (let [key (get-in op [:value :key])]
          (try
            (let [resp (ex/get-object! conn bucket key)
                  parsed (parse-append-stream (:body resp))]
              (if (:ok? parsed)
                (do
                  (swap! known-offsets update key #(max (long (or % 0)) (long (:length resp))))
                  (assoc op
                         :type :ok
                         :complete-ns (System/nanoTime)
                         :value {:key key
                                 :node node
                                 :found? true
                                 :length (:length resp)
                                 :chunks (:chunks parsed)
                                 :chunk-ids (:chunk-ids parsed)
                                 :sha256 (:sha256 resp)
                                 :crc64nvme (:crc64nvme resp)
                                 :raw-etag (:raw-etag resp)}))
                (assoc op
                       :type :ok
                       :complete-ns (System/nanoTime)
                       :value (assoc parsed :key key :node node :sha256 (:sha256 resp)))))
            (catch Throwable e
              (let [cl (ex/classify-error e)]
                (if (= :not-found (:class cl))
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value {:key key :node node :found? false :length 0 :chunks [] :chunk-ids []})
                  (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime)))))))

        (:express-head :express-final-head)
        (let [key (get-in op [:value :key])]
          (try
            (let [resp (ex/head-object! conn bucket key)]
              (when-let [clen (:content-length resp)]
                (swap! known-offsets update key #(max (long (or % 0)) (long clen))))
              (assoc op
                     :type :ok
                     :complete-ns (System/nanoTime)
                     :value {:key key
                             :node node
                             :found? true
                             :content-length (:content-length resp)
                             :raw-etag (:raw-etag resp)}))
            (catch Throwable e
              (let [cl (ex/classify-error e)]
                (if (= :not-found (:class cl))
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value {:key key :node node :found? false :content-length 0})
                  (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))))))))

  (teardown! [_ _test])
  (close! [_ _test] (ex/close-client! conn)))

(defn- project-append-elle-history
  "Project `JEP-01` `:express-append` and `:express-get`/`:express-final-get` ops
  into a strict-serializable `elle.list-append` history, preserving exact
  invocation/completion pairing and skipping 0-byte no-op appends cleanly."
  [history]
  (let [zero-len-processes
        (into #{}
              (keep (fn [op]
                      (when (and (= :express-append (:f op))
                                 (number? (get-in op [:value :payload-len]))
                                 (zero? (long (get-in op [:value :payload-len]))))
                        [(:process op) (get-in op [:value :chunk-id])])))
              history)
        projected
        (keep (fn [{:keys [f process type value] :as op}]
                (cond
                  (and (= :express-append f)
                       (#{:invoke :ok :fail :info} type)
                       (map? value)
                       (some? (:key value))
                       (some? (:chunk-id value))
                       (not (contains? zero-len-processes [process (:chunk-id value)])))
                  (assoc op :f :txn :value [[:append (:key value) (:chunk-id value)]])

                  (and (#{:express-get :express-final-get} f)
                       (#{:invoke :ok :fail} type)
                       (map? value)
                       (some? (:key value))
                       (not (rcheck/corrupt-payload? value)))
                  (let [ids (when (and (= :ok type) (:found? value) (seq (:chunk-ids value)))
                              (vec (:chunk-ids value)))]
                    (assoc op :f :txn :value [[:r (:key value) ids]]))

                  :else nil))
              history)]
    (when (seq projected)
      (ensure-history (map-indexed (fn [idx op] (assoc op :index idx)) projected)))))

(defn express-append-checker
  "Independent checker for `JEP-01` (`:express-append`) verifying:
    1. Zero secret leakage and zero HTTP 200 corrupt/non-contiguous byte streams.
    2. At-most-once non-empty append per `[key, write-offset-bytes]` (including
       witnessed `:info` appends).
    3. Monotonic, contiguous byte offsets from 0 (`off_{i+1} = off_i + len_i`)
       and exact `x-amz-object-size` agreement.
    4. Real-time GET/HEAD freshness (zero lost acked chunks, zero duplicate chunks,
       zero failed-append visibility, cross-node final GET/HEAD convergence).
    5. Elle `list-append` strict-serializable anomaly check (no lost updates or cycles).
    6. Exact `InvalidWriteOffset` / conflict error-code compliance on rejected races
       (rejects `501 NotImplemented` and bogus 400 error codes)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [hist (ensure-history history)
            leak-errs (secret-leak-errors hist)
            appends (paired-ops-by-f hist #{:express-append})
            gets (paired-ops-by-f hist #{:express-get :express-final-get})
            heads (paired-ops-by-f hist #{:express-head :express-final-head})
            ok-gets (filterv #(= :ok (:type %)) gets)
            ok-heads (filterv #(= :ok (:type %)) heads)
            all-final-gets (filterv #(= :express-final-get (:f %)) gets)
            all-final-heads (filterv #(= :express-final-head (:f %)) heads)
            final-gets (filterv #(= :ok (:type %)) all-final-gets)
            final-heads (filterv #(= :ok (:type %)) all-final-heads)
            final-probe-errs (failed-final-probe-errors (concat all-final-gets all-final-heads))
            corrupt-errs (vec (for [g ok-gets
                                    :when (or (rcheck/corrupt-payload? (:value g))
                                              (false? (get-in g [:value :ok?])))]
                                {:type :corrupt-append-payload
                                 :index (:complete-idx g)
                                 :key (get-in g [:value :key])
                                 :reason (get-in g [:value :reason])}))
            valid-gets (remove #(or (rcheck/corrupt-payload? (:value %))
                                    (false? (get-in % [:value :ok?])))
                               ok-gets)
            ;; Track earliest read completion index witnessing each [key chunk-id]
            witness-idx-by-chunk
            (reduce (fn [acc g]
                      (let [k (get-in g [:value :key])
                            idx (:complete-idx g)]
                        (reduce (fn [m cid]
                                  (update m [k cid] #(if % (min % idx) idx)))
                                acc
                                (get-in g [:value :chunk-ids] []))))
                    {}
                    valid-gets)
            ok-appends (filterv #(= :ok (:type %)) appends)
            info-appends (filterv #(= :info (:type %)) appends)
            fail-appends (filterv #(= :fail (:type %)) appends)
            promoted-info (vec (keep (fn [a]
                                       (let [k (get-in a [:value :key])
                                             cid (get-in a [:value :chunk-id])]
                                         (when-let [w-idx (get witness-idx-by-chunk [k cid])]
                                           (assoc a :effective-end w-idx :promoted-from-info? true))))
                                     info-appends))
            committed-appends (vec (concat (mapv #(assoc % :effective-end (:complete-idx %)) ok-appends)
                                           promoted-info))
            all-possible-by-key-cid (into {} (for [a (concat ok-appends info-appends)]
                                               [[(get-in a [:value :key]) (get-in a [:value :chunk-id])] a]))
            failed-only-cids (set/difference
                              (set (map #(vector (get-in % [:value :key]) (get-in % [:value :chunk-id])) fail-appends))
                              (set (keys all-possible-by-key-cid)))

            ;; 1. At-most-once non-empty append per [key, write-offset-bytes]
            nonempty-committed (filterv #(pos? (long (or (get-in % [:value :payload-len]) 1))) committed-appends)
            double-offset-errs
            (for [[[k off] winners] (group-by #(vector (get-in % [:value :key])
                                                       (get-in % [:value :write-offset-bytes]))
                                              nonempty-committed)
                  :when (> (count winners) 1)]
              {:type :double-append-same-offset
               :key k :write-offset-bytes off
               :winners (mapv #(select-keys (:value %) [:chunk-id :payload-len :object-size]) winners)})

            ;; 2. Exact object-size and real-time monotonic offset progression
            size-errs
            (for [a ok-appends
                  :let [{:keys [key chunk-id write-offset-bytes payload-len object-size]} (:value a)
                        expected (when (and (number? write-offset-bytes) (number? payload-len))
                                   (+ (long write-offset-bytes) (long payload-len)))]
                  :when (and (some? object-size) (some? expected) (not= (long object-size) (long expected)))]
              {:type :object-size-mismatch
               :key key :chunk-id chunk-id :expected expected :actual object-size})

            monotonic-errs
            (mapcat
             (fn [[k ops]]
               (let [rt-bad (for [a1 ops
                                  a2 ops
                                  :let [off1 (get-in a1 [:value :write-offset-bytes])
                                        len1 (get-in a1 [:value :payload-len] 0)
                                        off2 (get-in a2 [:value :write-offset-bytes])]
                                  :when (and (number? off1) (number? off2)
                                             (< (:effective-end a1) (:start a2))
                                             (< (long off2) (+ (long off1) (long len1))))]
                              {:type :non-monotonic-offset
                               :key k
                               :earlier-chunk (get-in a1 [:value :chunk-id])
                               :earlier-end-offset (+ (long off1) (long len1))
                               :later-chunk (get-in a2 [:value :chunk-id])
                               :later-offset off2})
                     ;; Check offset chain reachability from 0 across committed + possible appends
                     possible-ends (into #{0}
                                         (keep (fn [a]
                                                 (let [o (get-in a [:value :write-offset-bytes])
                                                       l (get-in a [:value :payload-len])]
                                                   (when (and (number? o) (number? l))
                                                     (+ (long o) (long l)))))
                                               (filter #(= k (get-in % [:value :key]))
                                                       (concat ok-appends info-appends))))
                     gap-bad (for [a ops
                                   :let [o (get-in a [:value :write-offset-bytes])]
                                   :when (and (number? o) (not (contains? possible-ends (long o))))]
                               {:type :non-contiguous-write-offset
                                :key k :chunk-id (get-in a [:value :chunk-id])
                                :write-offset-bytes o :reachable-offsets (vec (sort possible-ends))})]
                 (concat rt-bad gap-bad)))
             (group-by #(get-in % [:value :key]) nonempty-committed))

            ;; 3. Stream contiguity, duplicate chunks, failed-write visibility, real-time GET/HEAD freshness
            committed-by-key (group-by #(get-in % [:value :key]) committed-appends)
            get-errs
            (mapcat
             (fn [g]
               (let [{:keys [key found? length chunks chunk-ids]} (:value g)
                     r-start (:start g)
                     prior (filter #(< (:effective-end %) r-start) (get committed-by-key key))
                     prior-cids (set (keep #(get-in % [:value :chunk-id]) prior))
                     max-prior-size (when (seq prior)
                                      (apply max (map #(long (or (get-in % [:value :expected-new-size])
                                                                 (+ (long (get-in % [:value :write-offset-bytes] 0))
                                                                    (long (get-in % [:value :payload-len] 0)))))
                                                      prior)))
                     obs-cids (vec (or chunk-ids []))
                     dup-cids (for [[cid cnt] (frequencies obs-cids) :when (> cnt 1)]
                                {:type :duplicate-chunk-in-object :key key :chunk-id cid :count cnt :index (:complete-idx g)})
                     failed-vis (for [cid obs-cids :when (contains? failed-only-cids [key cid])]
                                  {:type :failed-append-visible :key key :chunk-id cid :index (:complete-idx g)})
                     unknown-vis (for [cid obs-cids :when (not (contains? all-possible-by-key-cid [key cid]))]
                                   {:type :phantom-chunk-visible :key key :chunk-id cid :index (:complete-idx g)})
                     contig-errs (when (seq chunks)
                                   (let [check (reduce (fn [{:keys [cursor errs]} ch]
                                                         (let [off (:offset ch)
                                                               len (:len ch)
                                                               cid (:chunk-id ch)
                                                               expected-a (get all-possible-by-key-cid [key cid])
                                                               req-off (get-in expected-a [:value :write-offset-bytes])]
                                                           {:cursor (+ cursor (long (or len 0)))
                                                            :errs (cond-> errs
                                                                    (not= (long (or off -1)) cursor)
                                                                    (conj {:type :non-contiguous-bytes :key key :chunk-id cid
                                                                           :expected-offset cursor :actual-offset off})
                                                                    (and (some? req-off) (some? off) (not= (long req-off) (long off)))
                                                                    (conj {:type :chunk-offset-mismatch :key key :chunk-id cid
                                                                           :requested-offset req-off :observed-offset off}))}))
                                                       {:cursor 0 :errs []}
                                                       chunks)]
                                     (cond-> (:errs check)
                                       (and (number? length) (not= (long length) (:cursor check)))
                                       (conj {:type :stream-length-mismatch :key key
                                              :reported-length length :sum-chunk-lengths (:cursor check)}))))
                     missing-acked (for [cid prior-cids :when (not (contains? (set obs-cids) cid))]
                                     {:type :lost-acknowledged-append :key key :chunk-id cid :read-index (:complete-idx g)})
                     stale-len (when (and max-prior-size (or (not found?) (< (long (or length 0)) max-prior-size)))
                                 [{:type :stale-append-read :key key :min-expected-size max-prior-size
                                   :observed-length length :found? found? :read-index (:complete-idx g)}])]
                 (concat dup-cids failed-vis unknown-vis contig-errs missing-acked stale-len)))
             valid-gets)

            head-errs
            (for [hd ok-heads
                  :let [{:keys [key found? content-length]} (:value hd)
                        prior (filter #(< (:effective-end %) (:start hd)) (get committed-by-key key))
                        max-prior-size (when (seq prior)
                                         (apply max (map #(long (or (get-in % [:value :expected-new-size])
                                                                    (+ (long (get-in % [:value :write-offset-bytes] 0))
                                                                       (long (get-in % [:value :payload-len] 0)))))
                                                         prior)))]
                  :when (and max-prior-size (or (not found?) (< (long (or content-length 0)) max-prior-size)))]
              {:type :stale-head-length :key key :min-expected-size max-prior-size
               :observed-content-length content-length :found? found? :index (:complete-idx hd)})

            ;; 4. Cross-node final GET & HEAD convergence
            final-get-div
            (for [[k ops] (group-by #(get-in % [:value :key]) (filter #(not (rcheck/corrupt-payload? (:value %))) final-gets))
                  :let [obs (set (map #(select-keys (:value %) [:found? :length :chunk-ids :sha256]) ops))]
                  :when (> (count obs) 1)]
              {:type :cross-node-append-divergence :key k :observations (vec obs)})

            final-head-mismatch
            (let [get-len-by-key (into {} (for [g final-gets :when (not (rcheck/corrupt-payload? (:value g)))]
                                            [(get-in g [:value :key]) (get-in g [:value :length])]))]
              (for [hd final-heads
                    :let [k (get-in hd [:value :key])
                          gl (get get-len-by-key k)
                          hl (get-in hd [:value :content-length])]
                    :when (and (some? gl) (some? hl) (not= (long gl) (long hl)))]
                {:type :final-head-get-length-mismatch :key k :get-length gl :head-length hl :node (get-in hd [:value :node])}))

            ;; 5. Exact InvalidWriteOffset / conflict error-code verification
            error-code-errs
            (for [a fail-appends
                  :let [err (:error a)
                        status (or (:status a) (when (sequential? err) (second err)))
                        code (or (:code a) (when (sequential? err) (nth err 2 nil)))
                        k (get-in a [:value :key])
                        off (get-in a [:value :write-offset-bytes])
                        ;; Detect offset-race failures: HTTP 4xx server response when another
                        ;; append targeted or advanced past this key/offset, OR explicit 501.
                        same-key-commits (get committed-by-key k)
                        offset-collision? (boolean
                                           (some (fn [c]
                                                   (let [co (get-in c [:value :write-offset-bytes])]
                                                     (and (number? co) (number? off)
                                                          (or (= (long co) (long off))
                                                              (<= (long off) (long co))))))
                                                 same-key-commits))]
                  :when (or (= 501 status)
                            (= "NotImplemented" code)
                            (and (number? status) (<= 400 status 499)
                                 (not (#{401 403} status))
                                 offset-collision?
                                 (not (contains? valid-offset-conflict-codes code))))]
              {:type (if (or (= 501 status) (= "NotImplemented" code))
                       :append-not-implemented
                       :unexpected-offset-error-code)
               :key k :write-offset-bytes off :status status :code code :index (:complete-idx a)})

            ;; 6. Elle strict-serializable list-append check
            elle-hist (project-append-elle-history hist)
            elle-res (if (and (seq elle-hist) (empty? corrupt-errs))
                       (elle-list/check {:consistency-models [:strict-serializable]} elle-hist)
                       {:valid? (if (seq corrupt-errs) false :unknown)})
            elle-errs (when (false? (:valid? elle-res))
                        [{:type :elle-list-append-anomaly
                          :anomalies (:anomalies elle-res)}])

            errors (vec (concat leak-errs
                                corrupt-errs
                                double-offset-errs
                                size-errs
                                monotonic-errs
                                get-errs
                                head-errs
                                final-probe-errs
                                final-get-div
                                final-head-mismatch
                                error-code-errs
                                elle-errs))
            has-coverage? (and (pos? (count ok-appends))
                               (pos? (count valid-gets))
                               (pos? (count final-gets)))]
        {:valid? (cond
                   (seq errors) false
                   (not has-coverage?) :unknown
                   (not (true? (:valid? elle-res))) (:valid? elle-res)
                   :else true)
         :ok-appends (count ok-appends)
         :promoted-info-appends (count promoted-info)
         :failed-appends (count fail-appends)
         :ok-gets (count valid-gets)
         :ok-heads (count ok-heads)
         :ok-final-gets (count final-gets)
         :ok-final-heads (count final-heads)
         :elle elle-res
         :errors errors}))))

(defn express-append-workload
  "JEP-01 (`:express-append`): dual/concurrent writers racing identical
  `x-amz-write-offset-bytes` interleaved with `GET` and `HEAD`."
  [opts]
  (let [zone-id (express-zone-id opts)
        bucket (express-bucket-name opts zone-id)
        key-count (max 1 (min 2 (long (:key-count opts 1))))
        keys (mapv #(str "jep01-append-" %) (range key-count))
        known-offsets (atom {})
        seq-id (atom 0)
        append-gen (fn [_ _]
                     (let [k (rand-nth keys)
                           off (long (get @known-offsets k 0))
                           cid (swap! seq-id inc)]
                       {:type :invoke :f :express-append
                        :value {:key k :chunk-id cid :write-offset-bytes off}}))
        get-gen (fn [_ _] {:type :invoke :f :express-get :value {:key (rand-nth keys)}})
        head-gen (fn [_ _] {:type :invoke :f :express-head :value {:key (rand-nth keys)}})
        final-gen (concat
                   (for [k keys]
                     (gen/each-node (gen/once {:type :invoke :f :express-final-get :value {:key k}})))
                   (for [k keys]
                     (gen/each-node (gen/once {:type :invoke :f :express-final-head :value {:key k}}))))]
    {:client (ExpressAppendClient. nil bucket zone-id nil known-offsets)
     :db-env (express-db-env opts)
     :warmup-generator (gen/time-limit 4 (gen/mix [append-gen append-gen get-gen head-gen]))
     :generator (gen/mix [append-gen append-gen append-gen get-gen head-gen])
     :final-generator (apply gen/phases final-gen)
     :checker (express-append-checker)}))

;; ===========================================================================
;; JEP-02: `:express-rename` — Dual-Key Atomic Rename & ClientToken Knossos Model
;; ===========================================================================

(def ^:private rename-key-a "jep02-ren-a")
(def ^:private rename-key-b "jep02-ren-b")

(defn rename-params-hash
  "Canonical deterministic digest of RenameObject parameters used for
  `x-amz-client-token` idempotency verification."
  [{:keys [src dst if-match if-none-match if-modified-since if-unmodified-since
           source-if-match source-if-none-match source-if-modified-since source-if-unmodified-since]}]
  (s3/sha256-hex
   (pr-str [src dst if-match if-none-match if-modified-since if-unmodified-since
            source-if-match source-if-none-match source-if-modified-since source-if-unmodified-since])))

(defrecord ExpressRenameModel [keys tokens tracked-keys]
  Model
  (step [this op]
    (let [v (:value op)]
      (case (:f op)
        (:rename-seed :rename-put)
        (let [{:keys [key id sha256 raw-etag last-modified if-none-match if-match]} v
              cur (get keys key)]
          (cond
            (and (= "*" if-none-match) (some? cur))
            (model/inconsistent (str "If-None-Match:* violated on " key))

            (and (some? if-match) (not= if-match (:raw-etag cur)))
            (model/inconsistent (str "If-Match violated on " key))

            :else
            (ExpressRenameModel.
             (assoc keys key {:id id :sha256 sha256 :raw-etag raw-etag :last-modified last-modified})
             tokens
             tracked-keys)))

        (:rename :rename-ab :rename-ba :rename-replay :rename-mismatch)
        (let [{:keys [src dst client-token params-hash if-none-match if-match
                      source-if-match source-if-none-match]} v
              ph (or params-hash (rename-params-hash v))
              existing-tok (when client-token (get tokens client-token))]
          (if existing-tok
            (if (= ph (:params-hash existing-tok))
              ;; Idempotent replay with identical parameters returns original success without mutation.
              this
              (model/inconsistent
               (str "ClientToken " client-token " succeeded with mutated params (expected IdempotentParameterMismatch)")))
            (let [src-obj (get keys src)
                  dst-obj (get keys dst)]
              (cond
                (nil? src-obj)
                (model/inconsistent (str "RenameObject succeeded with missing source " src))

                (and (= "*" if-none-match) (some? dst-obj))
                (model/inconsistent (str "RenameObject If-None-Match:* succeeded while dst " dst " exists"))

                (and (some? if-match) (not= if-match (:raw-etag dst-obj)))
                (model/inconsistent (str "RenameObject If-Match succeeded with mismatched dst etag on " dst))

                (and (some? source-if-match) (not= source-if-match (:raw-etag src-obj)))
                (model/inconsistent (str "RenameObject source If-Match succeeded with mismatched src etag on " src))

                (= "*" source-if-none-match)
                (model/inconsistent (str "RenameObject source If-None-Match:* succeeded while src exists"))

                :else
                (let [keys' (if (= src dst)
                              keys
                              (-> keys (dissoc src) (assoc dst src-obj)))
                      tokens' (if client-token
                                (assoc tokens client-token {:params-hash ph :outcome :ok})
                                tokens)]
                  (ExpressRenameModel. keys' tokens' tracked-keys))))))

        (:rename-read :rename-final-read)
        (let [{:keys [key found? id sha256 raw-etag last-modified]} v
              cur (get keys key)]
          (cond
            (not found?)
            (if (nil? cur)
              this
              (model/inconsistent (str "Read saw absent " key " but model holds " (:id cur))))

            (nil? cur)
            (model/inconsistent (str "Read saw present " key " (" id ") but model expects absent"))

            (and (some? id) (some? (:id cur)) (not= id (:id cur)))
            (model/inconsistent (str "Read saw id " id " on " key " but model expects " (:id cur)))

            (and (some? sha256) (some? (:sha256 cur)) (not= sha256 (:sha256 cur)))
            (model/inconsistent (str "Read saw sha256 mismatch on " key))

            (and (some? raw-etag) (some? (:raw-etag cur)) (not= raw-etag (:raw-etag cur)))
            (model/inconsistent (str "Read saw raw-etag mutation across rename on " key))

            (and (some? last-modified) (some? (:last-modified cur)) (not= last-modified (:last-modified cur)))
            (model/inconsistent (str "Read saw Last-Modified mutation across rename on " key))

            :else this))

        (:rename-list-page :rename-final-list)
        (let [{:keys [keys truncated?]} v
              observed-set (set (filter tracked-keys (or keys [])))
              expected-set (set (for [[k obj] (:keys this)
                                      :when (and (contains? tracked-keys k) (some? obj))]
                                  k))]
          (cond
            (true? truncated?)
            (model/inconsistent "Truncated LIST page cannot assert dual-key rename view")

            (= observed-set expected-set)
            this

            :else
            (model/inconsistent
             (str "Single-page LIST saw " (pr-str observed-set)
                  " but model expects " (pr-str expected-set)))))

        this))))

(defn express-rename-model
  ([] (express-rename-model #{rename-key-a rename-key-b}))
  ([tracked-keys]
   (ExpressRenameModel. {} {} (set tracked-keys))))

(defrecord ExpressRenameClient [conn bucket zone-id node state key-a key-b]
  client/Client
  (open! [this test n]
    (assoc this
           :conn (make-node-express-client test n :bucket bucket :zone-id zone-id)
           :node (topo/node-name n)))

  (setup! [_ test]
    (let [c (make-node-express-client test (first (:nodes test))
                                      :bucket bucket :zone-id zone-id :session-provider :iam-only)]
      (try
        (ex/ensure-directory-bucket! c bucket :zone-id zone-id)
        (finally (ex/close-client! c)))))

  (invoke! [_ _test op]
    (let [op (assoc op :node node :invoke-ns (System/nanoTime))]
      (case (:f op)
        (:rename-seed :rename-put)
        (let [{:keys [key id if-none-match if-match]} (:value op)
              payload (pr-str {:id id :kind :express-rename})
              sha (s3/sha256-hex payload)
              base-val (assoc (:value op) :sha256 sha)]
          (try
            (let [resp (ex/put-object! conn bucket key payload
                                       :if-none-match if-none-match
                                       :if-match if-match)
                  hd (try (ex/head-object! conn bucket key) (catch Throwable _ nil))
                  res-val (assoc base-val
                                 :raw-etag (or (:raw-etag resp) (:raw-etag hd))
                                 :last-modified (:last-modified hd)
                                 :status (:status resp))]
              (swap! state assoc-in [:etags key] (:raw-etag res-val))
              (assoc op :type :ok :complete-ns (System/nanoTime) :value res-val))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        (:rename :rename-ab :rename-ba :rename-replay :rename-mismatch)
        (let [{:keys [src dst client-token if-none-match if-match source-if-match
                      source-if-none-match if-modified-since if-unmodified-since
                      source-if-modified-since source-if-unmodified-since] :as v} (:value op)
              ph (or (:params-hash v) (rename-params-hash v))
              base-val (assoc v :params-hash ph)]
          (try
            (let [resp (ex/rename-object! conn bucket src dst
                                          :client-token client-token
                                          :if-none-match if-none-match
                                          :if-match if-match
                                          :if-modified-since if-modified-since
                                          :if-unmodified-since if-unmodified-since
                                          :source-if-match source-if-match
                                          :source-if-none-match source-if-none-match
                                          :source-if-modified-since source-if-modified-since
                                          :source-if-unmodified-since source-if-unmodified-since)]
              (when (and client-token (not= :rename-mismatch (:f op)))
                (swap! state update :committed-tokens (fnil conj [])
                       {:client-token client-token :src src :dst dst
                        :if-none-match if-none-match :if-match if-match
                        :source-if-match source-if-match :params-hash ph}))
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value (assoc base-val :status (:status resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        (:rename-read :rename-final-read)
        (let [key (get-in op [:value :key])]
          (try
            (let [resp (ex/get-object! conn bucket key)
                  parsed (s3/parse-strict-edn (:body resp))]
              (if (and (:ok? parsed) (map? (:value parsed)))
                (do
                  (swap! state assoc-in [:etags key] (:raw-etag resp))
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value {:key key :node node :found? true
                                 :id (:id (:value parsed))
                                 :sha256 (:sha256 resp)
                                 :raw-etag (:raw-etag resp)
                                 :last-modified (:last-modified resp)}))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc parsed :key key :node node :sha256 (:sha256 resp)))))
            (catch Throwable e
              (let [cl (ex/classify-error e)]
                (if (= :not-found (:class cl))
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value {:key key :node node :found? false})
                  (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime)))))))

        (:rename-list-page :rename-final-list)
        (try
          (let [prefix (get-in op [:value :prefix] "jep02-ren-")
                resp (ex/list-objects-v2! conn bucket :prefix prefix :max-keys 100)]
            (assoc op :type :ok :complete-ns (System/nanoTime)
                   :value {:node node
                           :keys (vec (:keys resp))
                           :truncated? (boolean (:truncated? resp))
                           :single-page? true}))
          (catch Throwable e
            (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime)))))))

  (teardown! [_ _test])
  (close! [_ _test] (ex/close-client! conn)))

(def ^:private rename-model-fs
  #{:rename-seed :rename-put :rename :rename-ab :rename-ba
    :rename-replay :rename-mismatch
    :rename-read :rename-final-read
    :rename-list-page :rename-final-list})

(defn express-rename-checker
  "Independent checker for `JEP-02` (`:express-rename`) combining:
    1. Dual-key + ClientToken idempotency-ledger Knossos linearizability model
       (proving single atomic visibility point, zero split-brain dual/absent
       LIST views, metadata invariance, and 0-or-1 `:info` commit semantics).
    2. Explicit `IdempotentParameterMismatch` verification for mutated-param
       token replays and zero `501 NotImplemented`.
    3. Single-page non-truncated LIST verification and post-heal cross-node
       convergence across all nodes."
  ([] (express-rename-checker #{rename-key-a rename-key-b}))
  ([tracked-keys]
   (reify checker/Checker
     (check [_ test history _opts]
       (let [hist (ensure-history history)
             leak-errs (secret-leak-errors hist)
             tracked (let [inferred (set (concat (keep #(get-in % [:value :key]) hist)
                                                 (keep #(get-in % [:value :src]) hist)
                                                 (keep #(get-in % [:value :dst]) hist)))]
                       (if (seq tracked-keys)
                         (set/union (set tracked-keys) inferred)
                         inferred))
             corrupt-errs (vec (for [op hist
                                     :when (and (= :ok (:type op))
                                                (rcheck/corrupt-payload? (:value op)))]
                                 {:type :corrupt-rename-payload
                                  :index (:index op) :value (:value op)}))
             mismatch-ops (paired-ops-by-f hist #{:rename-mismatch})
             mismatch-errs
             (for [op mismatch-ops
                   :let [err (:error op)
                         status (or (:status op) (when (sequential? err) (second err)))
                         code (or (:code op) (when (sequential? err) (nth err 2 nil)))]
                   :when (or (= :ok (:type op))
                             (and (= :fail (:type op)) (number? status)
                                  (not= "IdempotentParameterMismatch" code)))]
               (if (= :ok (:type op))
                 {:type :idempotent-parameter-mismatch-accepted
                  :client-token (get-in op [:value :client-token])
                  :index (:complete-idx op)}
                 {:type :unexpected-mismatch-error-code
                  :client-token (get-in op [:value :client-token])
                  :status status :code code :index (:complete-idx op)}))
             not-impl-errs
             (for [op hist
                   :when (and (= :fail (:type op)) (contains? rename-model-fs (:f op)))
                   :let [err (:error op)
                         status (or (:status op) (when (sequential? err) (second err)))
                         code (or (:code op) (when (sequential? err) (nth err 2 nil)))]
                   :when (or (= 501 status) (= "NotImplemented" code))]
               {:type :rename-not-implemented :f (:f op) :status status :code code :index (:index op)})
             all-final-lists (paired-ops-by-f hist #{:rename-final-list})
             all-final-reads (paired-ops-by-f hist #{:rename-final-read})
             final-probe-errs (failed-final-probe-errors (concat all-final-lists all-final-reads))
             final-lists (filterv #(= :ok (:type %)) all-final-lists)
             final-reads (filterv #(= :ok (:type %)) all-final-reads)
             final-list-div
             (when (> (count final-lists) 1)
               (let [sets (mapv #(set (filter tracked (get-in % [:value :keys] []))) final-lists)]
                 (when-not (apply = sets)
                   [{:type :cross-node-rename-list-divergence :observations sets}])))
             final-read-div
             (for [[k ops] (group-by #(get-in % [:value :key]) final-reads)
                   :let [obs (set (map #(select-keys (:value %) [:found? :id :sha256 :raw-etag]) ops))]
                   :when (> (count obs) 1)]
               {:type :cross-node-rename-read-divergence :key k :observations (vec obs)})
             knossos-hist (->> hist
                               (filter #(and (not= :nemesis (:process %))
                                             (contains? rename-model-fs (:f %))))
                               vec)
             time-limit-ms (long (or (:knossos-time-limit-ms test) 15000))
             knossos-res (if (and (seq knossos-hist) (empty? corrupt-errs))
                           (analyze-knossos (express-rename-model tracked) knossos-hist time-limit-ms)
                           {:valid? (if (seq corrupt-errs) false :unknown) :analyzer :wgl})
             knossos-errs (when (false? (:valid? knossos-res))
                            [{:type :rename-linearizability-violation
                              :op (:op knossos-res)
                              :last-op (:last-op knossos-res)}])
             ok-renames (count (filter #(and (= :ok (:type %))
                                             (#{:rename :rename-ab :rename-ba :rename-replay} (:f %)))
                                       hist))
             ok-lists (count (filter #(and (= :ok (:type %))
                                           (#{:rename-list-page :rename-final-list} (:f %)))
                                     hist))
             errors (vec (concat leak-errs corrupt-errs mismatch-errs not-impl-errs
                                 final-probe-errs final-list-div final-read-div knossos-errs))
             has-coverage? (and (pos? ok-renames)
                                (pos? ok-lists)
                                (pos? (count final-lists))
                                (pos? (count final-reads)))]
         {:valid? (cond
                    (seq errors) false
                    (not has-coverage?) :unknown
                    (not (true? (:valid? knossos-res))) (:valid? knossos-res)
                    :else true)
          :ok-renames ok-renames
          :ok-lists ok-lists
          :ok-final-lists (count final-lists)
          :ok-final-reads (count final-reads)
          :linearizable knossos-res
          :errors errors})))))

(defn express-rename-workload
  "JEP-02 (`:express-rename`): concurrent A->B / B->A conditional renames,
  ClientToken replays & mutated-param mismatch probes, single-page LIST & GET."
  [opts]
  (let [zone-id (express-zone-id opts)
        bucket (express-bucket-name opts zone-id)
        state (atom {:committed-tokens [] :etags {}})
        tok-seq (atom 0)
        next-tok (fn [prefix] (str prefix "-" (swap! tok-seq inc)))
        ab-gen (fn [_ _]
                 (let [cond-mode (rand-nth [:none :if-none-match :source-if-match])
                       src-etag (get-in @state [:etags rename-key-a])]
                   {:type :invoke :f :rename-ab
                    :value (cond-> {:src rename-key-a :dst rename-key-b
                                    :client-token (next-tok "tok-ab")}
                             (= :if-none-match cond-mode) (assoc :if-none-match "*")
                             (and (= :source-if-match cond-mode) src-etag)
                             (assoc :source-if-match src-etag))}))
        ba-gen (fn [_ _]
                 (let [cond-mode (rand-nth [:none :if-none-match])]
                   {:type :invoke :f :rename-ba
                    :value (cond-> {:src rename-key-b :dst rename-key-a
                                    :client-token (next-tok "tok-ba")}
                             (= :if-none-match cond-mode) (assoc :if-none-match "*"))}))
        replay-gen (fn [_ _]
                     (if-let [prev (when-let [ts (seq (:committed-tokens @state))] (rand-nth ts))]
                       {:type :invoke :f :rename-replay :value prev}
                       {:type :invoke :f :rename-list-page :value {:prefix "jep02-ren-"}}))
        mismatch-gen (fn [_ _]
                       (if-let [prev (when-let [ts (seq (:committed-tokens @state))] (rand-nth ts))]
                         ;; Reuse committed ClientToken with swapped dst/src -> must fail IdempotentParameterMismatch!
                         {:type :invoke :f :rename-mismatch
                          :value {:src (:dst prev) :dst (:src prev)
                                  :client-token (:client-token prev)
                                  :if-none-match "*"}}
                         {:type :invoke :f :rename-read :value {:key rename-key-a}}))
        read-gen (fn [_ _] {:type :invoke :f :rename-read :value {:key (rand-nth [rename-key-a rename-key-b])}})
        list-gen (fn [_ _] {:type :invoke :f :rename-list-page :value {:prefix "jep02-ren-"}})]
    {:client (ExpressRenameClient. nil bucket zone-id nil state rename-key-a rename-key-b)
     :db-env (express-db-env opts)
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :rename-seed
                                   :value {:key rename-key-a :id "ren-obj-1" :if-none-match "*"}})
                        (gen/once {:type :invoke :f :rename-ab
                                   :value {:src rename-key-a :dst rename-key-b
                                           :client-token "tok-warmup-ab" :if-none-match "*"}})
                        (gen/once {:type :invoke :f :rename-ba
                                   :value {:src rename-key-b :dst rename-key-a
                                           :client-token "tok-warmup-ba" :if-none-match "*"}}))
     :generator (gen/mix [ab-gen ba-gen replay-gen mismatch-gen read-gen list-gen])
     :final-generator (gen/phases
                       (gen/each-node (gen/once {:type :invoke :f :rename-final-list :value {:prefix "jep02-ren-"}}))
                       (gen/each-node (gen/once {:type :invoke :f :rename-final-read :value {:key rename-key-a}}))
                       (gen/each-node (gen/once {:type :invoke :f :rename-final-read :value {:key rename-key-b}})))
     :checker (express-rename-checker #{rename-key-a rename-key-b})}))

;; ===========================================================================
;; JEP-03: `:express-session-expiry` — Fixed-Stale vs Auto-Refresh & Revocation
;; ===========================================================================

(def ^:private secret-alphabet
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789")

(defn- gen-ephemeral-secret
  "Generate a 32-character cryptographically random secret kept strictly in
  client memory (NEVER written into Jepsen history or logs)."
  []
  (let [rng (SecureRandom.)
        n (count secret-alphabet)
        sb (StringBuilder. 32)]
    (dotimes [_ 32]
      (.append sb (.charAt ^String secret-alphabet (.nextInt rng n))))
    (.toString sb)))

(defn express-user-allow-policy-json
  "Build an IAM canned policy granting `s3express:CreateSession` on the real
  directory bucket ARN (and wildcard-account ARN fallback for RustFS IAM matcher).
  Optional `:session-mode` (e.g. `\"ReadOnly\"`) restricts the session mode."
  [bucket-arn region bucket & {:keys [session-mode]}]
  (let [arn (or bucket-arn (ex/express-bucket-arn region ex/default-account-id bucket))
        wildcard-arn (str "arn:aws:s3express:" (or region ex/default-region) ":*:bucket/" bucket)
        cond-clause (when session-mode
                      (str ",\"Condition\":{\"StringEquals\":{\"s3express:SessionMode\":\"" session-mode "\"}}"))]
    (str "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"AllowExpressCreateSession\","
         "\"Effect\":\"Allow\",\"Action\":[\"s3express:CreateSession\"],"
         "\"Resource\":[\"" arn "\",\"" wildcard-arn "\"]"
         cond-clause "}]}")))

(defn express-user-deny-policy-json
  "Build an explicit Deny IAM canned policy scoped to the real directory bucket
  ARN (never `000000000000`), keeping `s3express:*` and `s3:*` in separate
  single-family statements as required by RustFS's IAM policy validator."
  [bucket-arn region bucket]
  (let [arn (or bucket-arn (ex/express-bucket-arn region ex/default-account-id bucket))
        wildcard-arn (str "arn:aws:s3express:" (or region ex/default-region) ":*:bucket/" bucket)
        s3-bucket-arn (str "arn:aws:s3:::" bucket)]
    (str "{\"Version\":\"2012-10-17\",\"Statement\":["
         "{\"Sid\":\"DenyExpressSession\","
         "\"Effect\":\"Deny\",\"Action\":[\"s3express:*\"],"
         "\"Resource\":[\"" arn "\",\"" wildcard-arn "\"]},"
         "{\"Sid\":\"DenyExpressObjects\","
         "\"Effect\":\"Deny\",\"Action\":[\"s3:*\"],"
         "\"Resource\":[\"" s3-bucket-arn "\",\"" s3-bucket-arn "/*\"]}]}")))

(defn- session-expiry-secret-literals
  [state]
  (let [secs (:user-secrets @state)]
    (vec (remove nil? [(:stale-sk secs) (:refresh-sk secs) (:readonly-sk secs)]))))

(defn- assert-admin-ok!
  [step resp secret-literals]
  (when-not (<= 200 (long (:status resp 0)) 299)
    (throw (ex-info (str "Admin IAM setup failed at " step " (HTTP " (:status resp) ")")
                    {:step step
                     :status (:status resp)
                     :body (ex/redact-string (:body resp) secret-literals)}))))

(defn- provision-express-iam-users!
  "Provision 3 distinct non-root IAM principals (`stale-user`, `refresh-user`,
  `readonly-user`) with policies bound to the bucket's real ARN."
  [test http endpoint bucket bucket-arn region state]
  (let [{:keys [stale-ak refresh-ak readonly-ak
                stale-allow-pol stale-deny-pol refresh-allow-pol readonly-allow-pol]} (:principals @state)
        {:keys [stale-sk refresh-sk readonly-sk]} (:user-secrets @state)
        secrets [stale-sk refresh-sk readonly-sk]
        base {:http http
              :endpoint endpoint
              :admin-endpoint (:admin-endpoint test)
              :observation-route (admin/observation-route test)
              :access-key (:access-key test)
              :secret-key (:secret-key test)
              :timeout-ms (:request-timeout-ms test 10000)}]
    (assert-admin-ok! :add-stale-user
                      (admin/add-user! (assoc base :user-access-key stale-ak :user-secret-key stale-sk :status "enabled"))
                      secrets)
    (assert-admin-ok! :add-refresh-user
                      (admin/add-user! (assoc base :user-access-key refresh-ak :user-secret-key refresh-sk :status "enabled"))
                      secrets)
    (assert-admin-ok! :add-readonly-user
                      (admin/add-user! (assoc base :user-access-key readonly-ak :user-secret-key readonly-sk :status "enabled"))
                      secrets)
    (assert-admin-ok! :add-stale-allow-policy
                      (admin/add-canned-policy!
                       (assoc base :policy-name stale-allow-pol
                              :policy-json (express-user-allow-policy-json bucket-arn region bucket)))
                      secrets)
    (assert-admin-ok! :add-stale-deny-policy
                      (admin/add-canned-policy!
                       (assoc base :policy-name stale-deny-pol
                              :policy-json (express-user-deny-policy-json bucket-arn region bucket)))
                      secrets)
    (assert-admin-ok! :add-refresh-allow-policy
                      (admin/add-canned-policy!
                       (assoc base :policy-name refresh-allow-pol
                              :policy-json (express-user-allow-policy-json bucket-arn region bucket)))
                      secrets)
    (assert-admin-ok! :add-readonly-allow-policy
                      (admin/add-canned-policy!
                       (assoc base :policy-name readonly-allow-pol
                              :policy-json (express-user-allow-policy-json bucket-arn region bucket
                                                                           :session-mode "ReadOnly")))
                      secrets)
    (assert-admin-ok! :attach-stale-policy
                      (admin/set-user-policy! (assoc base :policy-name stale-allow-pol :user-access-key stale-ak))
                      secrets)
    (assert-admin-ok! :attach-refresh-policy
                      (admin/set-user-policy! (assoc base :policy-name refresh-allow-pol :user-access-key refresh-ak))
                      secrets)
    (assert-admin-ok! :attach-readonly-policy
                      (admin/set-user-policy! (assoc base :policy-name readonly-allow-pol :user-access-key readonly-ak))
                      secrets)))

(defrecord ExpressSessionExpiryClient [http stale-conn ttl-stale-conn refresh-conn readonly-conn
                                       bucket zone-id node endpoint state]
  client/Client
  (open! [this test n]
    (let [{:keys [stale-provider ttl-stale-provider refresh-provider readonly-provider
                  principals user-secrets]} @state
          {:keys [stale-ak refresh-ak readonly-ak]} principals
          {:keys [stale-sk refresh-sk readonly-sk]} user-secrets]
      (assoc this
             :http (admin/make-http-client (:request-timeout-ms test 5000))
             :stale-conn (make-node-express-client test n :bucket bucket :zone-id zone-id
                                                   :access-key stale-ak :secret-key stale-sk
                                                   :session-mode :read-write
                                                   :session-provider stale-provider)
             :ttl-stale-conn (make-node-express-client test n :bucket bucket :zone-id zone-id
                                                       :access-key refresh-ak :secret-key refresh-sk
                                                       :session-mode :read-write
                                                       :session-provider ttl-stale-provider)
             :refresh-conn (make-node-express-client test n :bucket bucket :zone-id zone-id
                                                     :access-key refresh-ak :secret-key refresh-sk
                                                     :session-mode :read-write
                                                     :session-provider refresh-provider)
             :readonly-conn (make-node-express-client test n :bucket bucket :zone-id zone-id
                                                      :access-key readonly-ak :secret-key readonly-sk
                                                      :session-mode :read-only
                                                      :session-provider readonly-provider)
             :node (topo/node-name n)
             :endpoint (topo/endpoint-url n (:s3-port test 9000)))))

  (setup! [_ test]
    (let [n0 (first (:nodes test))
          ep (topo/endpoint-url n0 (:s3-port test 9000))
          region (express-region test)
          account-id (express-account-id test)
          c (make-node-express-client test n0 :bucket bucket :zone-id zone-id :session-provider :iam-only)
          h (admin/make-http-client (:request-timeout-ms test 10000))]
      (try
        (let [created (ex/ensure-directory-bucket! c bucket :zone-id zone-id)
              headed (try (ex/head-bucket! c bucket :zone-id zone-id) (catch Throwable _ nil))
              bucket-arn (or (:bucket-arn headed)
                             (:bucket-arn created)
                             (ex/express-bucket-arn region account-id bucket))]
          (swap! state assoc :bucket-arn bucket-arn)
          (provision-express-iam-users! test h ep bucket bucket-arn region state))
        (finally
          (ex/close-client! c)
          (admin/close-http-client! h)))))

  (invoke! [_ test op]
    (let [invoke-ms (System/currentTimeMillis)
          secrets (session-expiry-secret-literals state)
          {:keys [stale-ak refresh-ak readonly-ak stale-allow-pol stale-deny-pol]} (:principals @state)
          op (assoc op :node node :invoke-ms invoke-ms :invoke-ns (System/nanoTime))]
      (case (:f op)
        :issue-session
        (try
          (let [stale-sess (ex/current-session! (:stale-provider @state)
                                                (assoc stale-conn :bucket bucket :zone-id zone-id))
                ttl-sess (ex/current-session! (:ttl-stale-provider @state)
                                              (assoc ttl-stale-conn :bucket bucket :zone-id zone-id))
                stale-sum (:summary stale-sess)
                ttl-sum (:summary ttl-sess)]
            (swap! state assoc
                   :stale-summary stale-sum
                   :ttl-stale-summary ttl-sum)
            (assoc op :type :ok
                   :complete-ms (System/currentTimeMillis)
                   :complete-ns (System/nanoTime)
                   :value (assoc stale-sum
                                 :principal stale-ak
                                 :principal-is-root? false
                                 :bucket-arn (:bucket-arn @state)
                                 :ttl-principal refresh-ak
                                 :ttl-session-fingerprint (:session-fingerprint ttl-sum)
                                 :ttl-expiration-ms (:expiration-ms ttl-sum)
                                 :ttl-has-all-4-fields? (:has-all-4-fields? ttl-sum)
                                 :node node)))
          (catch Throwable e
            (assoc (handle-express-read-err op e secrets)
                   :complete-ms (System/currentTimeMillis)
                   :complete-ns (System/nanoTime))))

        :stale-op
        (let [stale-kind (get-in op [:value :stale-kind] :revocation)
              ttl-kind? (= :ttl stale-kind)
              summary (if ttl-kind? (:ttl-stale-summary @state) (:stale-summary @state))
              target-conn (if ttl-kind? ttl-stale-conn stale-conn)
              principal (if ttl-kind? refresh-ak stale-ak)
              k (get-in op [:value :key] (if ttl-kind? "jep03-ttl-stale-probe" "jep03-stale-probe"))
              base-val (assoc (:value op)
                              :credential-kind :fixed-stale
                              :stale-kind stale-kind
                              :principal principal
                              :principal-is-root? false
                              :session-fingerprint (:session-fingerprint summary)
                              :expiration-ms (:expiration-ms summary)
                              :invoke-ms invoke-ms
                              :node node)]
          (try
            (let [resp (ex/put-object! target-conn bucket k (str "stale-" invoke-ms))]
              (assoc op :type :ok
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)
                     :value (assoc base-val :status (:status resp) :raw-etag (:raw-etag resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e secrets)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)))))

        :refresh-op
        (let [k (get-in op [:value :key] "jep03-refresh-probe")
              phase (get-in op [:value :phase] :active)
              force? (or (= :recovery phase) (true? (get-in op [:value :force-refresh?])))
              prev-count (:refresh-count (ex/provider-summary (:refresh-provider @state)) 0)
              base-val (assoc (:value op)
                              :credential-kind :auto-refresh
                              :principal refresh-ak
                              :principal-is-root? false
                              :phase phase
                              :invoke-ms invoke-ms
                              :node node)]
          (try
            (when force?
              (ex/force-refresh! (:refresh-provider @state)
                                 (assoc refresh-conn :bucket bucket :zone-id zone-id)))
            (let [eff-k (if (= :recovery phase) (str k "-" node) k)
                  resp (ex/put-object! refresh-conn bucket eff-k (str "refresh-" invoke-ms))
                  got (ex/get-object! refresh-conn bucket eff-k)
                  ps (ex/provider-summary (:refresh-provider @state))]
              (assoc op :type :ok
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)
                     :value (assoc base-val
                                   :status (:status resp)
                                   :read-status (:status got)
                                   :session-fingerprint (:session-fingerprint resp)
                                   :refresh-count (:refresh-count ps 0)
                                   :refreshed? (> (:refresh-count ps 0) prev-count))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e secrets)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)))))

        :readonly-op
        (let [k (get-in op [:value :key] "jep03-refresh-probe")
              base-val {:credential-kind :readonly-session
                        :principal readonly-ak
                        :principal-is-root? false
                        :mode "ReadOnly"
                        :invoke-ms invoke-ms
                        :node node}]
          (try
            (let [write-res (try
                              (let [r (ex/put-object! readonly-conn bucket "jep03-readonly-forbidden" "nope")]
                                {:write-accepted? true :write-denied? false :write-status (:status r)})
                              (catch Throwable e
                                (let [cl (ex/classify-error e secrets)]
                                  (if (contains? #{400 403} (:status cl))
                                    {:write-accepted? false
                                     :write-denied? true
                                     :write-status (:status cl)
                                     :write-code (:code cl)}
                                    (throw e)))))
                  list-res (ex/list-objects-v2! readonly-conn bucket :prefix "jep03-" :max-keys 20)
                  read-res (try
                             (let [g (ex/get-object! readonly-conn bucket k)]
                               {:read-ok? true :read-status (:status g)})
                             (catch Throwable e
                               (let [cl (ex/classify-error e secrets)]
                                 (if (= :not-found (:class cl))
                                   {:read-ok? true :read-status 404}
                                   (throw e)))))]
              (assoc op :type :ok
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)
                     :value (merge base-val write-res read-res
                                   {:list-status (:status list-res)
                                    :session-fingerprint (:session-fingerprint list-res)})))
            (catch Throwable e
              (assoc (handle-express-read-err (assoc op :value base-val) e secrets)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)))))

        :revoke-policy
        (let [fp (or (get-in op [:value :target-fingerprint])
                     (get-in @state [:stale-summary :session-fingerprint]))
              epoch (swap! state update :policy-epoch (fnil inc 0))
              base-val {:target-principal stale-ak
                        :target-fingerprint fp
                        :bucket-arn (:bucket-arn @state)
                        :policy-epoch (:policy-epoch epoch)
                        :revocation-method :iam-user-disable-and-policy-deny
                        :revoke-start-ms invoke-ms
                        :node node}
              live-cluster? (boolean (seq (:nodes test)))
              deadline-ms (+ (System/currentTimeMillis) (if live-cluster? 180000 0))
              candidate-eps (vec (distinct (cons endpoint
                                                 (map #(topo/endpoint-url % (:s3-port test 9000))
                                                      (:nodes test)))))]
          (try
            (let [{:keys [disable-resp deny-resp]}
                  (loop [eps (cycle candidate-eps)
                         attempts 0
                         last-err nil]
                    (let [ep (first eps)
                          attempt (try
                                    (let [dr (admin/set-user-status! {:http http
                                                                      :endpoint ep
                                                                      :admin-endpoint (:admin-endpoint test)
                                                                      :observation-route (admin/observation-route test)
                                                                      :user-access-key stale-ak
                                                                      :status "disabled"
                                                                      :access-key (:access-key test)
                                                                      :secret-key (:secret-key test)
                                                                      :timeout-ms (:request-timeout-ms test 10000)})
                                          pr (when (<= 200 (long (:status dr 0)) 299)
                                               (admin/set-user-policy! {:http http
                                                                        :endpoint ep
                                                                        :admin-endpoint (:admin-endpoint test)
                                                                        :observation-route (admin/observation-route test)
                                                                        :policy-name stale-deny-pol
                                                                        :user-access-key stale-ak
                                                                        :access-key (:access-key test)
                                                                        :secret-key (:secret-key test)
                                                                        :timeout-ms (:request-timeout-ms test 10000)}))]
                                      (if (and (<= 200 (long (:status dr 0)) 299)
                                               (<= 200 (long (:status pr 0)) 299))
                                        {:ok? true :disable-resp dr :deny-resp pr}
                                        {:ok? false :status (or (:status pr) (:status dr))}))
                                    (catch Throwable e {:ok? false :err e}))
                          next-attempts (inc attempts)]
                      (cond
                        (:ok? attempt)
                        attempt

                        (or (< (System/currentTimeMillis) deadline-ms)
                            (< next-attempts (count candidate-eps)))
                        (do
                          (when live-cluster? (Thread/sleep 1000))
                          (recur (rest eps) next-attempts attempt))

                        :else
                        (if-let [e (:err attempt (:err last-err))]
                          (throw e)
                          (throw (ex-info "IAM principal revocation failed"
                                          {:type :s3-express-error
                                           :class :definite-fail
                                           :status (or (:status attempt) (:status last-err) 500)
                                           :code "RevocationFailed"}))))))
                  done-ms (System/currentTimeMillis)]
              (assoc op :type :ok
                     :complete-ms done-ms
                     :complete-ns (System/nanoTime)
                     :value (assoc base-val
                                   :disable-status (:status disable-resp)
                                   :deny-policy-status (:status deny-resp)
                                   :revoke-confirmed-ms done-ms)))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e secrets)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)))))

        :restore-policy
        (let [live-cluster? (boolean (seq (:nodes test)))
              deadline-ms (+ (System/currentTimeMillis) (if live-cluster? 180000 0))
              candidate-eps (vec (distinct (cons endpoint
                                                 (map #(topo/endpoint-url % (:s3-port test 9000))
                                                      (:nodes test)))))]
          (try
            (let [res (loop [eps (cycle candidate-eps)
                             attempts 0
                             last-status 500]
                        (let [ep (first eps)
                              attempt (try
                                        (let [er (admin/set-user-status! {:http http
                                                                          :endpoint ep
                                                                          :admin-endpoint (:admin-endpoint test)
                                                                          :observation-route (admin/observation-route test)
                                                                          :user-access-key stale-ak
                                                                          :status "enabled"
                                                                          :access-key (:access-key test)
                                                                          :secret-key (:secret-key test)
                                                                          :timeout-ms (:request-timeout-ms test 10000)})
                                              ar (when (<= 200 (long (:status er 0)) 299)
                                                   (admin/set-user-policy! {:http http
                                                                            :endpoint ep
                                                                            :admin-endpoint (:admin-endpoint test)
                                                                            :observation-route (admin/observation-route test)
                                                                            :policy-name stale-allow-pol
                                                                            :user-access-key stale-ak
                                                                            :access-key (:access-key test)
                                                                            :secret-key (:secret-key test)
                                                                            :timeout-ms (:request-timeout-ms test 10000)}))]
                                          (if (and (<= 200 (long (:status er 0)) 299)
                                                   (<= 200 (long (:status ar 0)) 299))
                                            {:ok? true}
                                            {:ok? false :status (or (:status ar) (:status er) 500)}))
                                        (catch Throwable _ {:ok? false :status 500}))
                              next-attempts (inc attempts)]
                          (cond
                            (:ok? attempt)
                            attempt

                            (or (< (System/currentTimeMillis) deadline-ms)
                                (< next-attempts (count candidate-eps)))
                            (do
                              (when live-cluster? (Thread/sleep 1000))
                              (recur (rest eps) next-attempts (:status attempt)))

                            :else
                            {:ok? false :status (or (:status attempt) last-status 500)})))]
              (if (:ok? res)
                (assoc op :type :ok
                       :complete-ms (System/currentTimeMillis)
                       :complete-ns (System/nanoTime)
                       :value {:restored? true :target-principal stale-ak :node node
                               :restore-confirmed-ms (System/currentTimeMillis)})
                (assoc op :type :fail
                       :complete-ms (System/currentTimeMillis)
                       :complete-ns (System/nanoTime)
                       :status (:status res)
                       :value {:restored? false :target-principal stale-ak :node node})))
            (catch Throwable e
              (assoc (handle-express-write-err op e secrets)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime))))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (admin/close-http-client! http)
    (ex/close-client! stale-conn)
    (ex/close-client! ttl-stale-conn)
    (ex/close-client! refresh-conn)
    (ex/close-client! readonly-conn)))

(defn express-session-expiry-checker
  "Independent checker for `JEP-03` (`:express-session-expiry`) verifying:
    1. Zero raw session tokens, secret keys, or SigV4 signatures in history.
    2. Strictly non-root IAM principals (`stale-user`, `refresh-user`, `readonly-user`);
       rejects any root-bypassed (`:principal-is-root? true` / `rustfsadmin`) session op.
    3. Every `CreateSession` response contains all 4 fields and bounded TTL.
    4. ZERO `:stale-op` successes invoked after revocation confirmation.
    5. ZERO `:stale-op` successes invoked after session TTL expiration.
    6. Fail-closed on partitioned/unfresh nodes (ZERO `:stale-op` successes on
       partitioned stale nodes).
    7. Separate positive assertions (NEVER merged):
       - `:post-revocation-stale-rejections` >= 1 (when `:require-revocation?`)
       - `:post-ttl-stale-rejections` >= 1 (when `:require-ttl-expiry?`)
       - `:auto-refresh-renewals` >= `:min-renewals` (default 2)
       - optional `:min-duration-ms` span enforcement
    8. ReadOnly session write denial when `:readonly-op` is present.
    9. Fail-closed post-recovery availability: ALL recovery `:refresh-op`s must succeed."
  ([] (express-session-expiry-checker {}))
  ([{:keys [max-session-ttl-ms min-renewals min-duration-ms
            require-ttl-expiry? require-revocation?]
     :or {max-session-ttl-ms (* 6 60 1000)
          min-renewals 2
          min-duration-ms nil
          require-ttl-expiry? true
          require-revocation? true}}]
   (reify checker/Checker
     (check [_ test history _opts]
       (let [hist (ensure-history history)
             leak-errs (secret-leak-errors hist)
             issues (paired-ops-by-f hist #{:issue-session})
             revokes (paired-ops-by-f hist #{:revoke-policy})
             restores (paired-ops-by-f hist #{:restore-policy})
             stales (paired-ops-by-f hist #{:stale-op})
             refreshes (paired-ops-by-f hist #{:refresh-op})
             readonlys (paired-ops-by-f hist #{:readonly-op})
             expected-nodes (when (seq (:nodes test))
                              (set (map topo/node-name (:nodes test))))

             ;; 0. Reject root principal bypass
             root-bypass-errs
             (vec
              (for [op (concat issues stales refreshes readonlys)
                    :let [v (:value op)
                          p (:principal v)]
                    :when (and (= :ok (:type op))
                               (or (true? (:principal-is-root? v))
                                   (= "rustfsadmin" p)))]
                {:type :root-principal-bypass
                 :f (:f op) :principal p :index (:complete-idx op)}))

             ;; 1. Validate CreateSession 4 fields + bounded TTL
             ok-issues (filterv #(= :ok (:type %)) issues)
             issue-errs
             (for [op ok-issues
                   :let [{:keys [has-all-4-fields? session-fingerprint issued-at-ms expiration-ms]} (:value op)
                         ttl (when (and (number? issued-at-ms) (number? expiration-ms))
                               (- (long expiration-ms) (long issued-at-ms)))]
                   :when (or (not (true? has-all-4-fields?))
                             (str/blank? (str session-fingerprint))
                             (nil? ttl)
                             (<= ttl 0)
                             (> ttl (long max-session-ttl-ms)))]
               {:type :invalid-create-session-response
                :index (:complete-idx op) :value (:value op)})
             exp-by-fp (reduce (fn [acc op]
                                 (let [v (:value op)
                                       fp (:session-fingerprint v)
                                       exp (:expiration-ms v)
                                       tfp (:ttl-session-fingerprint v)
                                       texp (:ttl-expiration-ms v)]
                                   (cond-> acc
                                     (and fp (number? exp)) (assoc fp (long exp))
                                     (and tfp (number? texp)) (assoc tfp (long texp)))))
                               {}
                               ok-issues)

             ;; 2. Revocation confirmation boundaries (keyed by fingerprint AND principal)
             ok-revokes (filterv #(= :ok (:type %)) revokes)
             revoke-bounds
             (reduce (fn [acc r]
                       (let [v (:value r)
                             fp (:target-fingerprint v)
                             prin (:target-principal v)
                             r-idx (:complete-idx r)
                             r-ms (or (:revoke-confirmed-ms v) (:complete-ms r))
                             merge-bound (fn [cur]
                                           {:idx (if cur (min (:idx cur) r-idx) r-idx)
                                            :ms (cond
                                                  (and cur (:ms cur) r-ms) (min (long (:ms cur)) (long r-ms))
                                                  r-ms (long r-ms)
                                                  :else (:ms cur))})
                             keys-to-update (cond-> []
                                              fp (conj [:fp fp])
                                              prin (conj [:principal prin])
                                              (and (nil? fp) (nil? prin)) (conj [:all :all]))]
                         (reduce #(update %1 %2 merge-bound) acc keys-to-update)))
                     {}
                     ok-revokes)
             earliest-revoke-start (when (seq revokes)
                                     (apply min (map :start revokes)))

             ;; Track active partition windows and nemesis-measured per-node clock offsets
             has-nemesis-clock-offsets? (boolean (some #(and (= :nemesis (:process %))
                                                             (map? (:clock-offsets %)))
                                                       hist))
             clock-timeline
             (when has-nemesis-clock-offsets?
               (first
                (reduce (fn [[snaps cur] {:keys [process index clock-offsets]}]
                          (if (and (= :nemesis process) (map? clock-offsets))
                            (let [merged (reduce-kv (fn [m k v]
                                                      (if (number? v)
                                                        (assoc m (name k) (long (Math/round (* 1000.0 (double v)))))
                                                        m))
                                                    cur
                                                    clock-offsets)]
                              [(conj snaps [index merged]) merged])
                            [snaps cur]))
                        [[] {}]
                        hist)))
             node-clock-offset-ms
             (fn [idx node-name]
               (if (and (seq clock-timeline) node-name)
                 (let [nk (name node-name)
                       snap (last (take-while #(<= (first %) idx) clock-timeline))]
                   (long (get (second snap) nk 0)))
                 0))
             clock-jitter-grace-ms (if has-nemesis-clock-offsets? 2500 0)

             partition-windows
             (let [[wins open-start]
                   (reduce (fn [[wins open-s] {:keys [process f index]}]
                             (if (not= :nemesis process)
                               [wins open-s]
                               (cond
                                 (contains? #{:start-partition :start-asymmetric-partition :start} f)
                                 [wins (or open-s index)]
                                 (contains? #{:stop-partition :stop-asymmetric-partition :stop :heal} f)
                                 [(if open-s (conj wins [open-s index]) wins) nil]
                                 :else [wins open-s])))
                           [[] nil]
                           hist)]
               (if open-start (conj wins [open-start Long/MAX_VALUE]) wins))
             in-partition? (fn [idx]
                             (boolean (some (fn [[s e]] (and (<= s idx) (<= idx e))) partition-windows)))

             ;; 3, 4, 5. Evaluate every stale-op with SEPARATE revocation vs TTL rejection counters
             post-rev-rejections (atom 0)
             post-ttl-rejections (atom 0)
             stale-errs
             (vec
              (mapcat
               (fn [op]
                 (let [v (:value op)
                       fp (:session-fingerprint v)
                       prin (:principal v)
                       inv-idx (:start op)
                       inv-ms (or (:invoke-ms op) (:invoke-ms v))
                       rev-bound (or (when fp (get revoke-bounds [:fp fp]))
                                     (when prin (get revoke-bounds [:principal prin]))
                                     (get revoke-bounds [:all :all]))
                       after-revoke? (boolean
                                      (and rev-bound
                                           (or (> inv-idx (:idx rev-bound))
                                               (and (number? inv-ms) (number? (:ms rev-bound))
                                                    (> (long inv-ms) (long (:ms rev-bound)))))))
                       exp-ms (or (:expiration-ms v) (get exp-by-fp fp))
                       node-off-ms (node-clock-offset-ms inv-idx (:node v))
                       eff-node-ms (when (number? inv-ms)
                                     (+ (long inv-ms) (min 0 (long node-off-ms))))
                       after-expiry? (boolean
                                      (or (true? (:after-expiry? v))
                                          (and (number? eff-node-ms) (number? exp-ms)
                                               (> (long eff-node-ms) (+ (long exp-ms) (long clock-jitter-grace-ms))))))
                       partitioned-stale? (boolean
                                           (or (true? (:node-partitioned? v))
                                               (and (in-partition? inv-idx)
                                                    (or after-expiry?
                                                        (and rev-bound earliest-revoke-start
                                                             (>= inv-idx earliest-revoke-start))))))]
                   (when (= :fail (:type op))
                     (when after-revoke? (swap! post-rev-rejections inc))
                     (when after-expiry? (swap! post-ttl-rejections inc)))
                   (when (= :ok (:type op))
                     (cond-> []
                       after-revoke?
                       (conj {:type :stale-credential-accepted-after-revocation
                              :session-fingerprint fp :principal prin :node (:node v)
                              :index (:complete-idx op) :invoke-idx inv-idx
                              :revoke-confirmed-idx (:idx rev-bound)})

                       after-expiry?
                       (conj {:type :expired-session-accepted
                              :session-fingerprint fp :principal prin :node (:node v)
                              :index (:complete-idx op) :invoke-ms inv-ms :expiration-ms exp-ms})

                       partitioned-stale?
                       (conj {:type :partitioned-stale-node-failed-open
                              :session-fingerprint fp :principal prin :node (:node v)
                              :index (:complete-idx op)})))))
               stales))

             ;; 6. ReadOnly session write denial
             readonly-errs
             (vec
              (for [op readonlys
                    :let [v (:value op)]
                    :when (and (= :ok (:type op))
                               (or (true? (:write-accepted? v))
                                   (false? (:write-denied? v))))]
                {:type :readonly-session-write-accepted
                 :principal (:principal v) :node (:node v) :index (:complete-idx op)}))

             ;; 7. Auto-refresh renewal count & certification duration span
             ok-refreshes (filterv #(= :ok (:type %)) refreshes)
             distinct-refresh-fps (set (remove str/blank? (keep #(get-in % [:value :session-fingerprint]) ok-refreshes)))
             refreshed-flag-cnt (count (filter #(true? (get-in % [:value :refreshed?])) ok-refreshes))
             max-provider-refresh-cnt (apply max 0 (keep #(when-let [c (get-in % [:value :refresh-count])] (long c)) ok-refreshes))
             observed-renewals (max refreshed-flag-cnt
                                    (max 0 (dec (count distinct-refresh-fps)))
                                    (max 0 (dec max-provider-refresh-cnt)))
             all-timestamps (keep #(or (:invoke-ms %) (get-in % [:value :invoke-ms]) (:complete-ms %))
                                  (concat issues revokes stales refreshes readonlys))
             observed-duration-ms (if (seq all-timestamps)
                                    (- (long (apply max all-timestamps)) (long (apply min all-timestamps)))
                                    0)

             ;; 8. Restoration boundary & exact configured-node recovery availability —
             ;;    FAIL CLOSED if restoration or ANY recovery probe fails/is indeterminate,
             ;;    require explicit positive `:restored? true` confirmation, and return :unknown
             ;;    (inconclusive) if expected nodes, positive restoration confirmation,
             ;;    or 1-to-1 per-node recovery coverage is missing or duplicated!
             ok-restores (filterv #(and (= :ok (:type %))
                                        (true? (get-in % [:value :restored?])))
                                  restores)
             bad-restores (filterv #(or (not= :ok (:type %))
                                        (false? (get-in % [:value :restored?])))
                                   restores)
             restore-errs (when (seq bad-restores)
                            [{:type :restore-policy-failed
                              :failed-restore-ops (count bad-restores)
                              :samples (mapv #(select-keys % [:index :complete-idx :type :status :node])
                                             (take 5 bad-restores))}])
             restore-idx (when (seq ok-restores)
                           (apply max (map :complete-idx ok-restores)))
             max-revoke-idx (when (seq ok-revokes)
                              (apply max (map :complete-idx ok-revokes)))

             recovery-ops (filterv #(or (= :recovery (get-in % [:value :phase]))
                                        (and (seq ok-revokes)
                                             (> (:start %) max-revoke-idx)
                                             (= :recovery (get-in % [:value :phase] :recovery))))
                                   refreshes)
             ok-recovery (filterv #(= :ok (:type %)) recovery-ops)
             bad-recovery (filterv #(not= :ok (:type %)) recovery-ops)
             recovery-nodes (vec (keep #(some-> (or (get-in % [:value :node]) (:node %)) topo/node-name)
                                       ok-recovery))
             recovery-errs (when (seq bad-recovery)
                             [{:type :recovery-availability-failed
                               :failed-recovery-ops (count bad-recovery)
                               :samples (mapv #(select-keys % [:index :complete-idx :type :error :node])
                                              (take 5 bad-recovery))}])
             restoration-boundary-ok?
             (if require-revocation?
               (and (= 1 (count ok-restores))
                    (some? restore-idx)
                    (some? max-revoke-idx)
                    (> restore-idx max-revoke-idx)
                    (every? #(< restore-idx (:start %)) ok-recovery))
               (or (empty? ok-restores)
                   (every? #(< restore-idx (:start %)) ok-recovery)))
             exact-node-recovery?
             (and (seq expected-nodes)
                  (= (count expected-nodes) (count ok-recovery))
                  (= (count expected-nodes) (count recovery-nodes))
                  (= expected-nodes (set recovery-nodes)))

             any-activity? (boolean (or (seq issues) (seq revokes) (seq restores) (seq stales) (seq refreshes)))
             separate-proof-errs
             (cond-> []
               (and any-activity? require-revocation? (zero? @post-rev-rejections))
               (conj {:type :missing-post-revocation-rejection
                      :post-revocation-stale-rejections 0})

               (and any-activity? require-ttl-expiry? (zero? @post-ttl-rejections))
               (conj {:type :missing-post-ttl-rejection
                      :post-ttl-stale-rejections 0})

               (and any-activity? (pos? (long min-renewals)) (< observed-renewals (long min-renewals)))
               (conj {:type :insufficient-session-renewals
                      :required (long min-renewals)
                      :observed observed-renewals})

               (and any-activity? (some? min-duration-ms) (< observed-duration-ms (long min-duration-ms)))
               (conj {:type :certification-duration-too-short
                      :required-ms (long min-duration-ms)
                      :observed-ms observed-duration-ms}))

             errors (vec (concat leak-errs root-bypass-errs issue-errs stale-errs
                                 readonly-errs restore-errs recovery-errs separate-proof-errs))
             has-coverage? (and (pos? (count ok-issues))
                                restoration-boundary-ok?
                                exact-node-recovery?
                                (or (not require-revocation?) (pos? @post-rev-rejections))
                                (or (not require-ttl-expiry?) (pos? @post-ttl-rejections))
                                (>= observed-renewals (long min-renewals)))]
         {:valid? (cond
                    (seq errors) false
                    (not has-coverage?) :unknown
                    :else true)
          :sessions-issued (count ok-issues)
          :revocations-confirmed (count ok-revokes)
          :restorations-confirmed (count ok-restores)
          :post-revocation-stale-rejections @post-rev-rejections
          :post-ttl-stale-rejections @post-ttl-rejections
          :auto-refresh-renewals observed-renewals
          :observed-duration-ms observed-duration-ms
          :ok-recovery-ops (count ok-recovery)
          :recovery-nodes (vec (sort (set recovery-nodes)))
          :errors errors})))))

(defn express-session-expiry-workload
  "JEP-03 (`:express-session-expiry`): compares fixed-stale credentials against
  auto-refresh and ReadOnly credentials using 3 separate non-root IAM principals
  across TTL expiry, real IAM user disable + bucket-ARN policy revocation, clock
  jump, and network partitions."
  [opts]
  (let [zone-id (express-zone-id opts)
        bucket (express-bucket-name opts zone-id)
        margin-ms (* 1000 (long (:express-refresh-margin-sec opts 30)))
        min-renewals (long (:express-min-renewals opts 2))
        min-dur-ms (when-let [s (:express-min-duration-sec opts)] (* 1000 (long s)))
        state (atom {:stale-provider (ex/make-fixed-session-provider {:mode :read-write})
                     :ttl-stale-provider (ex/make-fixed-session-provider {:mode :read-write})
                     :refresh-provider (ex/make-auto-refresh-session-provider
                                        {:mode :read-write :refresh-margin-ms margin-ms})
                     :readonly-provider (ex/make-auto-refresh-session-provider
                                         {:mode :read-only :refresh-margin-ms margin-ms})
                     :principals {:stale-ak "jep03-stale-user"
                                  :refresh-ak "jep03-refresh-user"
                                  :readonly-ak "jep03-readonly-user"
                                  :stale-allow-pol "jep03-stale-allow"
                                  :stale-deny-pol "jep03-stale-deny"
                                  :refresh-allow-pol "jep03-refresh-allow"
                                  :readonly-allow-pol "jep03-readonly-allow"}
                     :user-secrets {:stale-sk (gen-ephemeral-secret)
                                    :refresh-sk (gen-ephemeral-secret)
                                    :readonly-sk (gen-ephemeral-secret)}
                     :policy-epoch 0})
        stale-rev-gen (fn [_ _] {:type :invoke :f :stale-op :value {:key "jep03-stale" :stale-kind :revocation}})
        stale-ttl-gen (fn [_ _] {:type :invoke :f :stale-op :value {:key "jep03-ttl-stale" :stale-kind :ttl}})
        refresh-gen (fn [_ _] {:type :invoke :f :refresh-op :value {:key "jep03-refresh" :phase :active}})
        readonly-gen (fn [_ _] {:type :invoke :f :readonly-op :value {:key "jep03-refresh"}})]
    {:client (ExpressSessionExpiryClient. nil nil nil nil nil bucket zone-id nil nil state)
     :db-env (express-db-env opts)
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :issue-session})
                        (gen/once {:type :invoke :f :refresh-op :value {:key "jep03-refresh" :phase :active}})
                        (gen/once {:type :invoke :f :readonly-op :value {:key "jep03-refresh"}}))
     :generator (gen/phases
                 (gen/time-limit (max 5 (quot (long (:time-limit opts 180)) 3))
                                 (gen/mix [stale-rev-gen refresh-gen readonly-gen]))
                 (gen/once {:type :invoke :f :revoke-policy})
                 (gen/mix [stale-rev-gen stale-ttl-gen refresh-gen readonly-gen]))
     :final-generator (gen/phases
                       (gen/each-node (gen/once {:type :invoke :f :stale-op
                                                 :value {:key "jep03-post-rev-stale" :stale-kind :revocation}}))
                       (gen/each-node (gen/once {:type :invoke :f :stale-op
                                                 :value {:key "jep03-post-ttl-stale" :stale-kind :ttl}}))
                       (gen/once {:type :invoke :f :restore-policy})
                       (gen/each-node (gen/once {:type :invoke :f :refresh-op
                                                 :value {:key "jep03-recovery" :phase :recovery}})))
     :checker (express-session-expiry-checker {:min-renewals min-renewals
                                               :min-duration-ms min-dur-ms})}))

;; ===========================================================================
;; JEP-04: `:express-zone` — A1->A2 Expansion + B1 Foreign Zone Isolation
;; ===========================================================================

(def ^:private zone-put-keys ["jep04-put-0" "jep04-put-1"])
(def ^:private zone-append-key "jep04-append-0")
(def ^:private zone-ren-a "jep04-ren-a")
(def ^:private zone-ren-b "jep04-ren-b")

(defn partition-zone-nodes
  "Partition cluster nodes into AZ-A initial pool (`:a1`), AZ-A expanded pool
  (`:a2`), and AZ-B foreign zone pool (`:b1`). Supports explicit `:az-pools`,
  real multi-pool topology boundaries, or deterministic fallback splitting."
  [opts]
  (if-let [explicit (:az-pools opts)]
    explicit
    (let [nodes (mapv topo/node-name (or (seq (:nodes opts)) ["n1" "n2" "n3" "n4"]))
          n (count nodes)
          pools (long (or (:pools opts) 1))
          per-pool (when-let [spec (get topo/topologies (:topology opts))]
                     (long (:nodes spec)))]
      (cond
        (and per-pool (>= pools 3) (>= n (* 3 per-pool)))
        {:a1 (subvec nodes 0 per-pool)
         :a2 (subvec nodes per-pool (* 2 per-pool))
         :b1 (subvec nodes (* 2 per-pool))}

        (and per-pool (= pools 2) (>= n (* 2 per-pool)))
        {:a1 (subvec nodes 0 per-pool)
         :a2 (subvec nodes per-pool (* 2 per-pool))
         :b1 []}

        (>= n 6)
        (let [third (quot n 3)]
          {:a1 (subvec nodes 0 third)
           :a2 (subvec nodes third (* 2 third))
           :b1 (subvec nodes (* 2 third))})

        (>= n 3)
        {:a1 (subvec nodes 0 (- n 2))
         :a2 [(nth nodes (- n 2))]
         :b1 [(nth nodes (dec n))]}

        :else
        {:a1 nodes :a2 [] :b1 []}))))

(defn- live-foreign-probe-endpoint
  "Choose a live reachable cluster node URL for sending AZ-B virtual-host
  cross-zone rejection probes (preferring an active B1 node when running,
  otherwise falling back to an active cluster node so probes exercise real
  server AZ enforcement rather than hitting an unstarted port)."
  [test fallback-node]
  (let [{:keys [b1]} (partition-zone-nodes test)
        active-nodes (vec (or (seq (try (rdb/active-cluster-nodes test) (catch Throwable _ nil)))
                              (:nodes test)
                              [fallback-node]))
        active-set (set (map topo/node-name active-nodes))
        live-b1 (first (filter #(contains? active-set %) b1))
        chosen (or live-b1 (first active-nodes) fallback-node)]
    {:target-node (topo/node-name chosen)
     :endpoint (topo/endpoint-url chosen (:s3-port test 9000))}))

(defn- count-admin-pools
  [pools-doc]
  (cond
    (sequential? pools-doc) (count pools-doc)
    (map? pools-doc) (let [p (or (get pools-doc "pools") (get pools-doc "data"))]
                       (when (sequential? p) (count p)))
    :else nil))

(defrecord ExpressZoneClient [conn foreign-conn http bucket zone-a zone-b node node-pool node-az endpoint state]
  client/Client
  (open! [this test n]
    (let [nm (topo/node-name n)
          {:keys [a1 a2 b1]} (partition-zone-nodes test)
          pool (cond
                 (some #{nm} a1) :a1
                 (some #{nm} a2) :a2
                 (some #{nm} b1) :b1
                 :else :a1)
          az (if (= :b1 pool) :az-b :az-a)
          a-node (if (= :az-a az) n (or (first a1) n))
          b-node (or (first b1) (first a1) n)]
      (assoc this
             :conn (make-node-express-client test a-node :bucket bucket :zone-id zone-a)
             :foreign-conn (make-node-express-client test b-node :bucket bucket :zone-id zone-b
                                                     :session-provider :iam-only)
             :http (admin/make-http-client (:request-timeout-ms test 10000))
             :node nm
             :node-pool pool
             :node-az az
             :endpoint (topo/endpoint-url a-node (:s3-port test 9000)))))

  (setup! [_ test]
    (let [{:keys [a1]} (partition-zone-nodes test)
          seed-node (or (first a1) (first (:nodes test)))
          c (make-node-express-client test seed-node :bucket bucket :zone-id zone-a :session-provider :iam-only)]
      (try
        (ex/ensure-directory-bucket! c bucket :zone-id zone-a)
        (finally (ex/close-client! c)))))

  (invoke! [_ test op]
    (let [op (assoc op :node node :pool node-pool :az node-az :invoke-ns (System/nanoTime))]
      (case (:f op)
        :expand-zone-pool
        (let [target-pools (long (or (get-in op [:value :target-pools]) (:pools test 1)))
              before-pools (when-let [a (:active-pools-atom test)] (long @a))]
          (if (or (< target-pools 2) (nil? (:active-pools-atom test)))
            (assoc op :type :fail :complete-ns (System/nanoTime)
                   :code "MultiPoolExpansionNotConfigured"
                   :value {:expanded? false :reason :multi-pool-not-configured
                           :before-pools before-pools :target-pools target-pools :node node})
            (try
              (let [exp-res (rdb/expand-cluster-pools! test target-pools)
                    pools-resp (admin/list-pools! {:http http :endpoint endpoint
                                                   :admin-endpoint (:admin-endpoint test)
                                                   :observation-route (admin/observation-route test)
                                                   :access-key (:access-key test)
                                                   :secret-key (:secret-key test)
                                                   :timeout-ms (:request-timeout-ms test 10000)})
                    caps-resp (admin/runtime-capabilities! {:http http :endpoint endpoint
                                                            :admin-endpoint (:admin-endpoint test)
                                                            :observation-route (admin/observation-route test)
                                                            :access-key (:access-key test)
                                                            :secret-key (:secret-key test)
                                                            :timeout-ms (:request-timeout-ms test 10000)})
                    pools-doc (admin/response-json pools-resp)
                    server-pools (count-admin-pools pools-doc)
                    caps (admin/parse-s3-express-capabilities caps-resp)
                    avail-zones (:available-zones caps)
                    pools-ok? (and (<= 200 (long (:status pools-resp 0)) 299)
                                   (or (nil? server-pools) (>= (long server-pools) target-pools)))
                    caps-ok? (and (<= 200 (long (:status caps-resp 0)) 299)
                                  (some? caps)
                                  (or (empty? avail-zones) (some #{zone-a} avail-zones)))]
                (if (and (= :expanded exp-res) pools-ok? caps-ok?)
                  (let [new-gen (:topology-gen (swap! state update :topology-gen (fnil inc 1)))]
                    (assoc op :type :ok :complete-ns (System/nanoTime)
                           :value {:expanded? true
                                   :topology-gen new-gen
                                   :before-pools before-pools
                                   :after-pools target-pools
                                   :server-pool-count server-pools
                                   :available-zones avail-zones
                                   :pools-active (if (>= target-pools 3) [:a1 :a2 :b1] [:a1 :a2])
                                   :foreign-pools [:b1]
                                   :node node}))
                  (assoc op :type :fail :complete-ns (System/nanoTime)
                         :code "PoolExpansionVerificationFailed"
                         :value {:expanded? false
                                 :before-pools before-pools
                                 :target-pools target-pools
                                 :pools-status (:status pools-resp)
                                 :server-pool-count server-pools
                                 :caps-status (:status caps-resp)
                                 :available-zones avail-zones
                                 :node node})))
              (catch Throwable e
                (assoc (handle-express-write-err op e) :complete-ns (System/nanoTime))))))

        (:zone-put :stale-topo-write)
        (let [{:keys [key op-kind topology-gen]} (:value op)
              cur-tg (or topology-gen (:topology-gen @state 1))
              obs (or (when-let [h (get-in @state [:put-state key])]
                        {:state :present :object-gen (:object-gen h) :raw-etag (:raw-etag h)})
                      (try
                        (let [r (ex/get-object! conn bucket key)
                              parsed (s3/parse-strict-edn (:body r))]
                          (if (and (:ok? parsed) (map? (:value parsed)))
                            {:state :present
                             :object-gen (long (or (get-in parsed [:value :object-gen]) 0))
                             :raw-etag (:raw-etag r)}
                            {:state :present :object-gen 0 :raw-etag (:raw-etag r)}))
                        (catch Throwable e
                          (if (= :not-found (:class (ex/classify-error e)))
                            {:state :absent}
                            {:state :read-failed :error e}))))]
          (if (= :read-failed (:state obs))
            (assoc (handle-express-read-err op (:error obs)) :complete-ns (System/nanoTime))
            (let [parent-og (when (= :present (:state obs)) (long (:object-gen obs)))
                  next-og (if (some? parent-og) (inc parent-og) 1)
                  parent-etag (:raw-etag obs)
                  payload (pr-str {:key key :object-gen next-og :parent-object-gen parent-og
                                   :topology-gen cur-tg :pool node-pool :az :az-a})
                  sha (s3/sha256-hex payload)
                  base-val {:key key :op-kind (or op-kind :put)
                            :object-gen next-og :parent-object-gen parent-og
                            :topology-gen cur-tg
                            :sha256 sha :length (count (.getBytes ^String payload StandardCharsets/UTF_8))
                            :az :az-a :pool node-pool :node node}]
              (try
                ;; Fenced CAS write via real S3 Express conditional headers (NO fictional headers!)
                (let [resp (if (= :absent (:state obs))
                             (ex/put-object! conn bucket key payload :if-none-match "*")
                             (ex/put-object! conn bucket key payload :if-match parent-etag))
                      new-etag (:raw-etag resp)]
                  (swap! state (fn [s]
                                 (-> s
                                     (update :keys (fnil conj #{}) key)
                                     (assoc-in [:put-state key] {:object-gen next-og :raw-etag new-etag}))))
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value (assoc base-val :raw-etag new-etag :status (:status resp))))
                (catch Throwable e
                  (when (= :precondition (:class (ex/classify-error e)))
                    (swap! state update :put-state dissoc key))
                  (assoc (handle-express-write-err (assoc op :value base-val) e)
                         :complete-ns (System/nanoTime)))))))

        :zone-append
        (let [{:keys [key chunk-id write-offset-bytes]} (:value op)
              k (or key zone-append-key)
              cur-tg (:topology-gen @state 1)
              offset (long (or write-offset-bytes (get-in @state [:append-offsets k] 0)))
              cid (long (or chunk-id (:append-seq (swap! state update :append-seq (fnil inc 0)))))
              frame (encode-append-chunk cid offset)
              fbytes (.getBytes ^String frame StandardCharsets/UTF_8)
              flen (alength fbytes)
              crc (ex/crc64nvme-base64 fbytes)
              base-val {:key k :op-kind :append :chunk-id cid
                        :write-offset-bytes offset :payload-len flen
                        :expected-new-size (+ offset flen)
                        :topology-gen cur-tg
                        :sha256 (s3/sha256-hex fbytes) :az :az-a :pool node-pool :node node}]
          (try
            (let [resp (ex/append-object! conn bucket k offset fbytes
                                          :checksum-algorithm "CRC64NVME"
                                          :checksum-crc64nvme crc)
                  new-sz (long (or (:object-size resp) (+ offset flen)))]
              (swap! state (fn [s]
                             (-> s
                                 (update :keys (fnil conj #{}) k)
                                 (update-in [:append-offsets k] #(max (long (or % 0)) new-sz)))))
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value (assoc base-val :object-size (:object-size resp)
                                   :raw-etag (:raw-etag resp) :status (:status resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        :zone-rename
        (let [{:keys [src dst client-token]} (:value op)
              cur-tg (:topology-gen @state 1)
              src-etag (get-in @state [:put-state src :raw-etag])
              base-val {:key dst :src src :dst dst :op-kind :rename
                        :client-token client-token :topology-gen cur-tg
                        :az :az-a :pool node-pool :node node}]
          (try
            (let [resp (ex/rename-object! conn bucket src dst
                                          :client-token client-token
                                          :if-none-match "*"
                                          :source-if-match src-etag)]
              (swap! state (fn [s]
                             (if-let [st (get-in s [:put-state src])]
                               (-> s
                                   (update :put-state dissoc src)
                                   (assoc-in [:put-state dst] st)
                                   (assoc :rename-exercised? true))
                               (assoc s :rename-exercised? true))))
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value (assoc base-val :status (:status resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        (:foreign-zone-op :zone-final-foreign-probe)
        (let [probe-kind (get-in op [:value :probe-kind] :iam-put-foreign-zone)
              key (get-in op [:value :key] "jep04-cross-az-probe")
              {:keys [target-node endpoint]} (live-foreign-probe-endpoint test node)
              base-val {:key key :probe-kind probe-kind
                        :target-bucket bucket :bucket-az :az-a
                        :endpoint-az :az-b :endpoint-zone-id zone-b
                        :target-node target-node :node node}
              f-client (assoc foreign-conn :endpoint endpoint)]
          (case probe-kind
            :create-session-foreign-zone
            (try
              (let [sess (ex/create-session! (assoc f-client :bucket bucket :zone-id zone-b
                                                    :session-mode :read-write))]
                ;; NEVER include raw session secrets in history!
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc base-val :accepted? true :foreign-rejected? false
                                     :session-fingerprint (get-in sess [:summary :session-fingerprint]))))
              (catch Throwable e
                (let [cl (ex/classify-error e)]
                  (assoc (handle-express-write-err
                          (assoc op :value (assoc base-val
                                                  :foreign-rejected? true
                                                  :http-rejected? (boolean (and (number? (:status cl))
                                                                                (<= 400 (long (:status cl)) 499)))))
                          e)
                         :complete-ns (System/nanoTime)))))

            :az-a-session-on-az-b
            (let [az-a-sess (try
                              (ex/current-session! (:session-provider conn)
                                                   (assoc conn :bucket bucket :zone-id zone-a))
                              (catch Throwable _ nil))
                  sess-secrets (when az-a-sess
                                 [(:secret-access-key az-a-sess) (:session-token az-a-sess)])]
              (if-not az-a-sess
                (assoc op :type :fail :complete-ns (System/nanoTime)
                       :code "AzASessionAcquireFailed"
                       :value (assoc base-val :foreign-rejected? false :http-rejected? false
                                     :reason :az-a-session-acquire-failed))
                (try
                  (let [resp (ex/express-request!
                              {:http (:http f-client)
                               :endpoint endpoint
                               :scheme (:scheme f-client)
                               :host (ex/zonal-host bucket zone-b (:region f-client) (:domain f-client))
                               :method "PUT"
                               :path (str "/" (ex/uri-encode key false))
                               :body "forbidden-az-a-token-on-az-b"
                               :access-key (:access-key-id az-a-sess)
                               :secret-key (:secret-access-key az-a-sess)
                               :session-token (:session-token az-a-sess)
                               :region (:region f-client)
                               :service "s3express"})]
                    (assoc op :type :ok :complete-ns (System/nanoTime)
                           :value (assoc base-val :accepted? true :foreign-rejected? false
                                         :status (:status resp)
                                         :session-fingerprint (get-in az-a-sess [:summary :session-fingerprint]))))
                  (catch Throwable e
                    (let [cl (ex/classify-error e sess-secrets)]
                      (assoc (handle-express-write-err
                              (assoc op :value (assoc base-val
                                                      :foreign-rejected? true
                                                      :http-rejected? (boolean (and (number? (:status cl))
                                                                                    (<= 400 (long (:status cl)) 499)))
                                                      :session-fingerprint (get-in az-a-sess [:summary :session-fingerprint])))
                              e sess-secrets)
                             :complete-ns (System/nanoTime)))))))

            ;; Default :iam-put-foreign-zone
            (try
              (let [resp (ex/put-object! f-client bucket key "forbidden-cross-zone"
                                         :zone-id zone-b :use-iam? true)]
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc base-val :status (:status resp) :accepted? true :foreign-rejected? false)))
              (catch Throwable e
                (let [cl (ex/classify-error e)]
                  (assoc (handle-express-write-err
                          (assoc op :value (assoc base-val
                                                  :foreign-rejected? true
                                                  :http-rejected? (boolean (and (number? (:status cl))
                                                                                (<= 400 (long (:status cl)) 499)))))
                          e)
                         :complete-ns (System/nanoTime)))))))

        (:zone-read :zone-final-read)
        ;; Honest single-request GET for ONE key (never stitched multi-GET snapshots!)
        (let [key (get-in op [:value :key])]
          (try
            (let [resp (ex/get-object! conn bucket key)]
              (if (= key zone-append-key)
                (let [parsed (parse-append-stream (:body resp))]
                  (if (:ok? parsed)
                    (do
                      (swap! state update-in [:append-offsets key] #(max (long (or % 0)) (long (:length resp))))
                      (assoc op :type :ok :complete-ns (System/nanoTime)
                             :value {:key key :found? true :kind :append :node node :az :az-a :pool node-pool
                                     :length (:length resp) :chunks (:chunks parsed)
                                     :chunk-ids (:chunk-ids parsed) :sha256 (:sha256 resp)
                                     :raw-etag (:raw-etag resp)}))
                    (assoc op :type :ok :complete-ns (System/nanoTime)
                           :value (assoc parsed :key key :kind :append :node node :az :az-a
                                         :sha256 (:sha256 resp)))))
                (let [parsed (s3/parse-strict-edn (:body resp))]
                  (if (and (:ok? parsed) (map? (:value parsed)))
                    (let [doc (:value parsed)]
                      (swap! state assoc-in [:put-state key]
                             {:object-gen (long (or (:object-gen doc) 0)) :raw-etag (:raw-etag resp)})
                      (assoc op :type :ok :complete-ns (System/nanoTime)
                             :value {:key key :found? true :kind :cas :node node :az :az-a :pool node-pool
                                     :object-gen (:object-gen doc) :topology-gen (:topology-gen doc)
                                     :sha256 (:sha256 resp) :length (:length resp)
                                     :raw-etag (:raw-etag resp)}))
                    (assoc op :type :ok :complete-ns (System/nanoTime)
                           :value (assoc parsed :key key :node node :az :az-a :sha256 (:sha256 resp)))))))
            (catch Throwable e
              (if (= :not-found (:class (ex/classify-error e)))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value {:key key :found? false :node node :az :az-a :pool node-pool})
                (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))))

        :zone-final-list
        ;; Honest single-page ListObjectsV2 snapshot across AZ-A nodes
        (try
          (let [prefix (get-in op [:value :prefix] "jep04-")
                resp (ex/list-objects-v2! conn bucket :prefix prefix :max-keys 100)]
            (assoc op :type :ok :complete-ns (System/nanoTime)
                   :value {:node node :az :az-a :pool node-pool
                           :keys (vec (:keys resp))
                           :truncated? (boolean (:truncated? resp))
                           :single-page? true}))
          (catch Throwable e
            (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime)))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (ex/close-client! conn)
    (ex/close-client! foreign-conn)
    (admin/close-http-client! http)))

(defn express-zone-checker
  "Independent checker for `JEP-04` (`:express-zone`) verifying:
    1. Real pool expansion (`:expand-zone-pool` succeeds; fails closed if expansion fails).
    2. Generation-fenced unique commits on `:zone-put`, offset-fenced monotonicity
       on `:zone-append`, and single-page atomic rename presence on `:zone-final-list`.
    3. Honest single-request per-key `:zone-final-read` and single-page `:zone-final-list`
       agreement across all AZ-A nodes, zero lost acknowledged writes, and fail-closed
       rejection on ANY failed/indeterminate post-recovery probe.
    4. Strict HTTP 4xx rejection on AZ-B endpoints for AZ-A buckets across `CreateSession`,
       AZ-A session token on AZ-B, and direct IAM probes."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [hist (ensure-history history)
            leak-errs (secret-leak-errors hist)
            expands (paired-ops-by-f hist #{:expand-zone-pool})
            puts (paired-ops-by-f hist #{:zone-put :stale-topo-write})
            appends (paired-ops-by-f hist #{:zone-append})
            renames (paired-ops-by-f hist #{:zone-rename})
            reads (paired-ops-by-f hist #{:zone-read :zone-final-read})
            all-final-reads (paired-ops-by-f hist #{:zone-final-read})
            all-final-lists (paired-ops-by-f hist #{:zone-final-list})
            foreigns (paired-ops-by-f hist #{:foreign-zone-op :zone-final-foreign-probe})

            ;; 0. Fail closed on failed expansion or failed post-recovery probes
            expand-errs
            (vec
             (for [e expands
                   :when (or (not= :ok (:type e))
                             (false? (get-in e [:value :expanded?])))]
               {:type :zone-pool-expansion-failed
                :op-type (:type e) :code (:code e) :value (:value e) :index (:complete-idx e)}))
            final-probe-errs (failed-final-probe-errors (concat all-final-reads all-final-lists))
            ok-final-reads (filterv #(= :ok (:type %)) all-final-reads)
            ok-final-lists (filterv #(= :ok (:type %)) all-final-lists)

            ;; 1. Zero cross-zone data acceptance + require real HTTP 4xx rejections
            cross-zone-errs
            (concat
             (for [fop foreigns :when (= :ok (:type fop))]
               {:type :cross-zone-data-accepted
                :probe-kind (get-in fop [:value :probe-kind])
                :endpoint-az (get-in fop [:value :endpoint-az] :az-b)
                :bucket (get-in fop [:value :target-bucket])
                :index (:complete-idx fop)})
             (for [w (concat puts appends renames)
                   :when (and (= :ok (:type w)) (= :az-b (get-in w [:value :az])))]
               {:type :cross-zone-write-accepted
                :key (get-in w [:value :key]) :node (get-in w [:value :node]) :index (:complete-idx w)}))
            http-foreign-rejections
            (filterv (fn [fop]
                       (let [err (:error fop)
                             st (or (:status fop) (when (sequential? err) (second err)))]
                         (and (= :fail (:type fop))
                              (number? st)
                              (<= 400 (long st) 499))))
                     foreigns)

            ;; 2. Corrupt payload checks on all reads
            ok-reads (filterv #(= :ok (:type %)) reads)
            corrupt-errs
            (vec
             (for [r ok-reads
                   :when (or (rcheck/corrupt-payload? (:value r))
                             (false? (get-in r [:value :ok?])))]
               {:type :corrupt-zone-payload :key (get-in r [:value :key])
                :reason (get-in r [:value :reason]) :index (:complete-idx r)}))
            valid-reads (remove #(or (rcheck/corrupt-payload? (:value %))
                                     (false? (get-in % [:value :ok?])))
                                ok-reads)

            ;; 3. CAS generation fencing on :zone-put (including witnessed :info promotion)
            witnessed-shas
            (reduce (fn [acc r]
                      (let [v (:value r)]
                        (if (and (:found? v) (:key v) (:sha256 v))
                          (update acc [(:key v) (:sha256 v)] #(if % (min % (:complete-idx r)) (:complete-idx r)))
                          acc)))
                    {}
                    valid-reads)
            ok-puts (filterv #(= :ok (:type %)) puts)
            promoted-put-info
            (vec (keep (fn [w]
                         (let [k (get-in w [:value :key])
                               sha (get-in w [:value :sha256])]
                           (when-let [w-idx (get witnessed-shas [k sha])]
                             (assoc w :effective-end w-idx :promoted-from-info? true))))
                       (filter #(= :info (:type %)) puts)))
            committed-puts (vec (concat (mapv #(assoc % :effective-end (:complete-idx %)) ok-puts)
                                        promoted-put-info))
            committed-puts-by-key (group-by #(get-in % [:value :key]) committed-puts)
            renamed-keys (set (concat (keep #(get-in % [:value :src]) (filter #(= :ok (:type %)) renames))
                                      (keep #(get-in % [:value :dst]) (filter #(= :ok (:type %)) renames))))

            gen-fence-errs
            (mapcat
             (fn [[k ops]]
               (let [dup-gen (for [[og winners] (group-by #(get-in % [:value :object-gen]) ops)
                                   :when (and (some? og) (> (count (set (keep #(get-in % [:value :sha256]) winners))) 1))]
                               {:type :duplicate-object-generation-commit :key k :object-gen og
                                :shas (vec (set (keep #(get-in % [:value :sha256]) winners)))})
                     stale-topo (for [w1 ops
                                      w2 ops
                                      :let [tg1 (get-in w1 [:value :topology-gen])
                                            tg2 (get-in w2 [:value :topology-gen])
                                            og1 (get-in w1 [:value :object-gen])
                                            og2 (get-in w2 [:value :object-gen])]
                                      :when (and (number? tg1) (number? tg2)
                                                 (< (:effective-end w1) (:start w2))
                                                 (or (< (long tg2) (long tg1))
                                                     (and (number? og1) (number? og2) (< (long og2) (long og1)))))]
                                  {:type :stale-topology-overwrite
                                   :key k
                                   :committed-topology-gen tg1 :committed-object-gen og1
                                   :stale-topology-gen tg2 :stale-object-gen og2
                                   :index (:complete-idx w2)})]
                 (concat dup-gen stale-topo)))
             committed-puts-by-key)

            ;; 4. Append offset fencing & contiguity on :zone-append
            ok-appends (filterv #(= :ok (:type %)) appends)
            append-witness-idx
            (reduce (fn [acc r]
                      (let [k (get-in r [:value :key])
                            idx (:complete-idx r)]
                        (reduce (fn [m cid] (update m [k cid] #(if % (min % idx) idx)))
                                acc
                                (get-in r [:value :chunk-ids] []))))
                    {}
                    valid-reads)
            promoted-append-info
            (vec (keep (fn [a]
                         (let [k (get-in a [:value :key])
                               cid (get-in a [:value :chunk-id])]
                           (when-let [w-idx (get append-witness-idx [k cid])]
                             (assoc a :effective-end w-idx :promoted-from-info? true))))
                       (filter #(= :info (:type %)) appends)))
            committed-appends (vec (concat (mapv #(assoc % :effective-end (:complete-idx %)) ok-appends)
                                           promoted-append-info))
            append-fence-errs
            (for [[[k off] winners] (group-by #(vector (get-in % [:value :key])
                                                       (get-in % [:value :write-offset-bytes]))
                                              committed-appends)
                  :when (and (some? off) (> (count winners) 1))]
              {:type :double-append-same-offset :key k :write-offset-bytes off
               :winners (mapv #(select-keys (:value %) [:chunk-id :payload-len]) winners)})

            ;; 5. Mid-run stale read regressions on non-renamed CAS keys
            read-errs
            (for [r valid-reads
                  :let [{:keys [key found? object-gen topology-gen]} (:value r)]
                  :when (not (contains? renamed-keys key))
                  :let [prior (filter #(< (:effective-end %) (:start r)) (get committed-puts-by-key key))
                        max-og (when (seq prior)
                                 (let [ogs (keep #(get-in % [:value :object-gen]) prior)]
                                   (when (seq ogs) (apply max ogs))))
                        max-tg (when (seq prior)
                                 (let [tgs (keep #(get-in % [:value :topology-gen]) prior)]
                                   (when (seq tgs) (apply max tgs))))]
                  :when (or (and (some? max-og) (not found?))
                            (and found? (some? max-og) (number? object-gen) (< (long object-gen) (long max-og)))
                            (and found? (some? max-tg) (number? topology-gen) (< (long topology-gen) (long max-tg))))]
              {:type :stale-generation-read-regression
               :key key :found? found? :expected-min-object-gen max-og :observed-object-gen object-gen
               :expected-min-topology-gen max-tg :observed-topology-gen topology-gen :index (:complete-idx r)})

            ;; 6. Honest per-key cross-node convergence & single-page LIST atomic rename check
            az-a-read-div-errs
            (for [[k ops] (group-by #(get-in % [:value :key])
                                    (remove #(or (rcheck/corrupt-payload? (:value %))
                                                 (false? (get-in % [:value :ok?])))
                                            ok-final-reads))
                  :let [obs (set (map #(select-keys (:value %)
                                                    [:found? :object-gen :topology-gen :chunk-ids :sha256 :length :raw-etag])
                                      ops))]
                  :when (> (count obs) 1)]
              {:type :az-a-read-divergence :key k
               :nodes (mapv #(get-in % [:value :node]) ops)
               :observations (vec obs)})

            az-a-list-errs
            (concat
             (for [l ok-final-lists :when (true? (get-in l [:value :truncated?]))]
               {:type :truncated-zone-final-list :node (get-in l [:value :node]) :index (:complete-idx l)})
             (when (> (count ok-final-lists) 1)
               (let [key-sets (mapv #(set (get-in % [:value :keys] [])) ok-final-lists)]
                 (when-not (apply = key-sets)
                   [{:type :az-a-list-divergence
                     :nodes (mapv #(get-in % [:value :node]) ok-final-lists)
                     :observations key-sets}])))
             (when (or (seq renamed-keys) (contains? committed-puts-by-key zone-ren-a)
                       (contains? committed-puts-by-key zone-ren-b))
               (for [l ok-final-lists
                     :let [present (set (filter #{zone-ren-a zone-ren-b} (get-in l [:value :keys] [])))]
                     :when (not= 1 (count present))]
                 {:type :zone-rename-list-split-brain
                  :node (get-in l [:value :node])
                  :present-rename-keys (vec (sort present))
                  :index (:complete-idx l)})))

            ;; 7. Final durability of acknowledged CAS puts & appends on per-key :zone-final-read
            final-reads-by-key (group-by #(get-in % [:value :key]) ok-final-reads)
            final-durability-errs
            (concat
             (for [[k ops] committed-puts-by-key
                   :when (not (contains? renamed-keys k))
                   :let [max-og (let [ogs (keep #(get-in % [:value :object-gen]) ops)]
                                  (when (seq ogs) (apply max ogs)))
                         max-tg (let [tgs (keep #(get-in % [:value :topology-gen]) ops)]
                                  (when (seq tgs) (apply max tgs)))
                         freads (get final-reads-by-key k)]
                   fr freads
                   :let [obs (:value fr)]
                   :when (or (not (:found? obs))
                             (and max-og (number? (:object-gen obs)) (< (long (:object-gen obs)) (long max-og)))
                             (and max-tg (number? (:topology-gen obs)) (< (long (:topology-gen obs)) (long max-tg))))]
               {:type :acknowledged-zone-write-lost :node (:node obs) :key k
                :expected-min-object-gen max-og :observed obs})
             (for [[k ops] (group-by #(get-in % [:value :key]) committed-appends)
                   :let [expected-cids (set (keep #(get-in % [:value :chunk-id]) ops))
                         freads (get final-reads-by-key k)]
                   fr freads
                   :let [obs (:value fr)
                         obs-cids (set (:chunk-ids obs))]
                   :when (or (not (:found? obs))
                             (not (set/subset? expected-cids obs-cids)))]
               {:type :acknowledged-zone-append-lost :node (:node obs) :key k
                :missing-chunk-ids (vec (sort (set/difference expected-cids obs-cids)))
                :observed obs}))

            errors (vec (concat leak-errs expand-errs final-probe-errs cross-zone-errs
                                corrupt-errs gen-fence-errs append-fence-errs read-errs
                                az-a-read-div-errs az-a-list-errs final-durability-errs))
            ok-az-a-writes (+ (count ok-puts) (count ok-appends) (count (filter #(= :ok (:type %)) renames)))
            has-coverage? (and (pos? ok-az-a-writes)
                               (pos? (count http-foreign-rejections))
                               (pos? (count ok-final-reads))
                               (pos? (count ok-final-lists)))]
        {:valid? (cond
                   (seq errors) false
                   (not has-coverage?) :unknown
                   :else true)
         :ok-az-a-writes ok-az-a-writes
         :ok-zone-puts (count ok-puts)
         :ok-zone-appends (count ok-appends)
         :ok-zone-renames (count (filter #(= :ok (:type %)) renames))
         :foreign-rejections (count http-foreign-rejections)
         :az-a-final-reads (count ok-final-reads)
         :az-a-final-lists (count ok-final-lists)
         :errors errors}))))

(defn express-zone-workload
  "JEP-04 (`:express-zone`): real A1->A2 multi-pool expansion (`rdb/expand-cluster-pools!`)
  + B1 foreign AZ isolation, exercising fenced `:zone-put`, `:zone-append`, `:zone-rename`,
  and all 3 cross-AZ rejection vectors (`CreateSession`, AZ-A session token on AZ-B, IAM PUT)."
  [opts]
  (let [zone-a (express-zone-id opts)
        zone-b (express-foreign-zone-id opts)
        bucket (express-bucket-name opts zone-a)
        target-pools (max 2 (long (:pools opts 2)))
        state (atom {:topology-gen 1 :put-state {} :append-offsets {} :append-seq 0 :keys #{}})
        tok-seq (atom 0)
        append-seq (atom 0)
        probe-seq (atom 0)
        probe-kinds [:create-session-foreign-zone :az-a-session-on-az-b :iam-put-foreign-zone]
        put-gen (fn [_ _] {:type :invoke :f :zone-put :value {:key (rand-nth zone-put-keys) :op-kind :put}})
        append-gen (fn [_ _]
                     (let [off (long (get-in @state [:append-offsets zone-append-key] 0))]
                       {:type :invoke :f :zone-append
                        :value {:key zone-append-key
                                :chunk-id (swap! append-seq inc)
                                :write-offset-bytes off}}))
        rename-gen (fn [_ _]
                     (let [[s d] (rand-nth [[zone-ren-a zone-ren-b] [zone-ren-b zone-ren-a]])]
                       {:type :invoke :f :zone-rename
                        :value {:src s :dst d :client-token (str "ztok-" (swap! tok-seq inc))}}))
        read-gen (fn [_ _]
                   {:type :invoke :f :zone-read
                    :value {:key (rand-nth (conj zone-put-keys zone-append-key))}})
        foreign-gen (fn [_ _]
                      (let [idx (mod (swap! probe-seq inc) (count probe-kinds))]
                        {:type :invoke :f :foreign-zone-op
                         :value {:key (rand-nth zone-put-keys)
                                 :probe-kind (nth probe-kinds idx)}}))
        final-keys (conj zone-put-keys zone-append-key zone-ren-a zone-ren-b)]
    {:client (ExpressZoneClient. nil nil nil bucket zone-a zone-b nil nil nil nil state)
     :db-env (express-db-env opts {:zones-spec (express-zone-pools-spec opts)})
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :zone-put :value {:key zone-ren-a :op-kind :put}})
                        (gen/once {:type :invoke :f :zone-put :value {:key (first zone-put-keys) :op-kind :put}}))
     :generator (gen/phases
                 (gen/time-limit (max 5 (quot (long (:time-limit opts 180)) 3))
                                 (gen/mix [put-gen append-gen rename-gen read-gen foreign-gen]))
                 (gen/once {:type :invoke :f :expand-zone-pool :value {:target-pools target-pools}})
                 (gen/mix [put-gen append-gen rename-gen read-gen foreign-gen]))
     :final-generator (apply gen/phases
                             (concat
                              (for [k final-keys]
                                (gen/each-node (gen/once {:type :invoke :f :zone-final-read :value {:key k}})))
                              [(gen/each-node (gen/once {:type :invoke :f :zone-final-list :value {:prefix "jep04-"}}))
                               (gen/once {:type :invoke :f :zone-final-foreign-probe
                                          :value {:key (first zone-put-keys) :probe-kind :create-session-foreign-zone}})
                               (gen/once {:type :invoke :f :zone-final-foreign-probe
                                          :value {:key (first zone-put-keys) :probe-kind :az-a-session-on-az-b}})]))
     :checker (express-zone-checker)}))

;; ===========================================================================
;; JEP-05: `:express-rolling` — Rolling Upgrade (GP CAS + Directory Buckets)
;; ===========================================================================

(def ^:private rolling-gp-key "jep05-gp-cas-0")
(def ^:private rolling-dir-key "jep05-dir-0")

(defn- query-binary-sha [test node]
  (get (c/on-nodes test [node]
         (fn [_ _]
           (c/su
            (let [exe (str "/proc/" (:pid (rdb/node-process!)) "/exe")]
              (first (str/split (c/exec :sha256sum exe) #"\s+"))))))
       node))

(defn- v7-checkpoint-refused?
  "A v8 checkpoint omits the gc_queue field required by a v7 writer.
  Only inspect the startup log suffix from this particular launch."
  [test node start]
  (and (nat-int? start)
       (true? (get (c/on-nodes test [node]
                     (fn [_ _]
                       (c/su
                        (= "yes" (str/trim
                                  (c/exec :sh :-c
                                          (str "if tail -c +\"$1\" \"$2\" | grep -iE "
                                               "'missing field .?gc_queue' > /dev/null; "
                                               "then echo yes; else echo no; fi")
                                          :sh (str (inc start)) rdb/log-file))))))
                   node))))

(defn- two-binary-configured?
  [test]
  (boolean (and (string? (:upgrade-from-binary test))
                (not (str/blank? (:upgrade-from-binary test))))))

(defn- query-node-capabilities!
  [http endpoint test]
  (let [resp (admin/runtime-capabilities! {:http http
                                           :endpoint endpoint
                                           :admin-endpoint (:admin-endpoint test)
                                           :observation-route (admin/observation-route test)
                                           :access-key (:access-key test)
                                           :secret-key (:secret-key test)
                                           :timeout-ms (:request-timeout-ms test 5000)})
        caps (admin/parse-s3-express-capabilities resp)]
    {:status (:status resp)
     :ok? (and (<= 200 (long (:status resp 0)) 299) (some? caps))
     :capabilities caps}))

(defn- probe-live-express-refusal!
  "When an `:old` release starts general-purpose S3 `:9000` (for example a
  pre-Express `rustfs` release predating `crates/s3express`), verify via live
  HTTP wire responses on `node` that the running binary lacks S3 Express
  write capability (`directory_write_v1` not true) AND actively refuses an
  S3 Express `CreateSession` request with an HTTP `>= 400` status. Never
  infers refusal from transport timeouts, same-SHA binaries, or unconfigured
  clients."
  [test {:keys [http endpoint ex-conn dir-bucket zone-id]} old-sha]
  (let [cand (:candidate-sha256 test)]
    (when (and http (string? endpoint) (not (str/blank? endpoint))
               ex-conn (string? dir-bucket)
               (or (str/blank? cand) (and (seq old-sha) (not= cand old-sha))))
      (let [cap-res (try (query-node-capabilities! http endpoint test)
                         (catch Throwable _ nil))
            cap-status (long (:status cap-res 0))
            express-cap-absent? (and (pos? cap-status)
                                     (not (true? (get-in cap-res [:capabilities :directory-write-v1]))))
            sess-probe (when express-cap-absent?
                         (try
                           (ex/create-session! (assoc ex-conn
                                                      :bucket dir-bucket
                                                      :zone-id zone-id
                                                      :session-mode :read-write))
                           {:accepted? true}
                           (catch clojure.lang.ExceptionInfo e
                             (let [{:keys [status code]} (ex-data e)]
                               (if (and (number? status) (>= (long status) 400))
                                 {:accepted? false :refused-http? true :status (long status) :code code}
                                 {:accepted? false :refused-http? false})))
                           (catch Throwable _
                             {:accepted? false :refused-http? false})))]
        (when (and express-cap-absent? (true? (:refused-http? sess-probe)))
          {:refused? true
           :refusal-stage :express-capability-refused
           :capabilities-status cap-status
           :create-session-status (:status sess-probe)
           :create-session-code (:code sess-probe)})))))

(defn- attempt-downgrade
  ([test node staged]
   (attempt-downgrade test node staged nil))
  ([test node staged probe-ctx]
   (let [attempt (try
                   (let [old (rnem/swap-node-binary! test node :old staged)
                         old-sha (:binary-sha256 old)
                         wire-refusal (when (:restarted? old)
                                        (probe-live-express-refusal! test probe-ctx old-sha))]
                     (if (:refused? wire-refusal)
                       {:old-node-accepted? false
                        :old-binary-sha256 old-sha
                        :downgrade-refused? true
                        :refusal-stage (:refusal-stage wire-refusal)
                        :capabilities-status (:capabilities-status wire-refusal)
                        :create-session-status (:create-session-status wire-refusal)
                        :create-session-code (:create-session-code wire-refusal)}
                       {:old-node-accepted? (true? (:restarted? old))
                        :old-binary-sha256 old-sha
                        :downgrade-refused? false}))
                   (catch Exception e
                     (let [{:keys [swap-stage binary-sha256 log-start]} (ex-data e)
                           refused? (and (= :readiness swap-stage) (seq binary-sha256)
                                         (try (v7-checkpoint-refused? test node log-start)
                                              (catch Exception _ false)))]
                       {:old-node-accepted? false :downgrade-refused? (boolean refused?)
                        :old-binary-sha256 binary-sha256
                        :refusal-stage (when refused? :incompatible-checkpoint)
                        :swap-stage swap-stage})))
         restored (try (rnem/swap-node-binary! test node :new staged)
                       (catch Exception _ nil))]
     (assoc attempt :two-binary? true
                    :restored-new? (and (true? (:swapped? restored)) (true? (:restarted? restored)))
                    :new-binary-sha256 (:binary-sha256 restored)))))

(defrecord ExpressRollingClient [gp-conn ex-conn http gp-bucket dir-bucket zone-id node endpoint state]
  client/Client
  (open! [this test n]
    (assoc this
           :gp-conn (make-node-gp-client test n)
           :ex-conn (make-node-express-client test n :bucket dir-bucket :zone-id zone-id)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :node (topo/node-name n)
           :endpoint (topo/endpoint-url n (:s3-port test 9000))))

  (setup! [_ test]
    ;; Creating a directory bucket here would change the on-disk format
    ;; before the pre-activation rollback had even started.
    (let [gc (make-node-gp-client test (first (:nodes test)))]
      (try (s3/ensure-bucket! gc gp-bucket :versioned? false)
           (finally (s3/close-client! gc)))))

  (invoke! [_ test op]
    (let [op (assoc op :node node :invoke-ns (System/nanoTime))]
      (case (:f op)
        :record-node-versions
        (try
          (let [cap-res (query-node-capabilities! http endpoint test)
                info-resp (try (admin/admin-request! {:http http :endpoint endpoint
                                                      :admin-endpoint (:admin-endpoint test)
                                                      :observation-route (admin/observation-route test)
                                                      :method "GET"
                                                      :path (:info admin/paths)
                                                      :access-key (:access-key test)
                                                      :secret-key (:secret-key test)
                                                      :timeout-ms (:request-timeout-ms test 5000)})
                               (catch Throwable _ {:status 0 :body ""}))
                doc (admin/response-json info-resp)
                sver (or (get doc "version") (get-in doc ["servers" 0 "version"]))
                bsha (query-binary-sha test node)
                caps (:capabilities cap-res)]
            (if (:ok? cap-res)
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value {:node node :server-version sver :binary-sha256 bsha
                             :directory-read-v1 (:directory-read-v1 caps)
                             :directory-write-v1 (:directory-write-v1 caps)
                             :available-zones (:available-zones caps)
                             :phase (get-in op [:value :phase] :mixed)})
              (assoc op :type :fail :complete-ns (System/nanoTime)
                     :status (:status cap-res)
                     :code "CapabilitiesQueryFailed"
                     :value {:node node :server-version sver :binary-sha256 bsha
                             :capabilities-status (:status cap-res)
                             :phase (get-in op [:value :phase] :mixed)})))
          (catch Throwable e
            (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))

        :gp-cas-commit
        (let [key (get-in op [:value :key] rolling-gp-key)
              obs (try
                    (let [{:keys [body etag sha256]} (s3/get-object! gp-conn gp-bucket key)
                          parsed (s3/parse-strict-edn body)]
                      (if (and (:ok? parsed) (map? (:value parsed)))
                        {:state :present :doc (:value parsed) :etag etag}
                        {:state :corrupt :corrupt (assoc parsed :key key :sha256 sha256)}))
                    (catch Throwable e
                      (if (= :not-found (:class (s3/classify-exception e)))
                        {:state :absent}
                        {:state :read-failed :error e})))]
          (case (:state obs)
            :corrupt (assoc op :type :ok :complete-ns (System/nanoTime) :value (:corrupt obs))
            :read-failed (assoc (handle-express-read-err op (:error obs)) :complete-ns (System/nanoTime))
            (let [cur-seq (when (= :present (:state obs)) (long (:seq (:doc obs))))
                  next-seq (if (some? cur-seq) (inc cur-seq) 0)
                  parent-etag (:etag obs)
                  lineage (conj (vec (or (get-in obs [:doc :lineage]) [])) next-seq)
                  body (pr-str {:key key :seq next-seq :parent-seq cur-seq
                                :parent-etag parent-etag :lineage lineage})
                  sha (s3/sha256-hex body)
                  base-val {:key key :seq next-seq :parent-seq cur-seq :parent-etag parent-etag
                            :lineage lineage :sha256 sha
                            :cluster-phase (cond (:activated? @state) :activated
                                                 (:mixed-active? @state) :mixed
                                                 :else :pre-mixed)}]
              (try
                (let [resp (if (= :absent (:state obs))
                             (s3/put-object! gp-conn gp-bucket key body :if-none-match "*")
                             (s3/put-object! gp-conn gp-bucket key body :if-match (str "\"" parent-etag "\"")))]
                  (swap! state update :gp-keys (fnil conj #{}) key)
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value (assoc base-val :etag (:etag resp))))
                (catch Throwable e
                  (assoc (handle-express-write-err (assoc op :value base-val) e)
                         :complete-ns (System/nanoTime)))))))

        (:gp-cas-read :rolling-final-gp-read)
        (let [key (get-in op [:value :key] rolling-gp-key)
              cphase (cond (:activated? @state) :activated
                           (:mixed-active? @state) :mixed
                           :else :pre-mixed)]
          (try
            (let [{:keys [body etag sha256]} (s3/get-object! gp-conn gp-bucket key)
                  parsed (s3/parse-strict-edn body)]
              (if (and (:ok? parsed) (map? (:value parsed)))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc (:value parsed) :found? true :etag etag :sha256 sha256
                                     :node node :cluster-phase cphase))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc parsed :key key :sha256 sha256 :node node :cluster-phase cphase))))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value {:key key :found? false :node node :cluster-phase cphase})
                (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))))

        :enter-mixed-version
        (if-not (two-binary-configured? test)
          (assoc op :type :fail :complete-ns (System/nanoTime)
                 :code "MissingUpgradeFromBinary"
                 :value {:node node :two-binary? false :mixed-active? false
                         :reason :upgrade-from-binary-not-configured})
          (let [staged (:staged-nodes @state)
                all-nodes (vec (or (seq (:nodes test)) [node]))
                old-target (topo/node-name (first all-nodes))]
            (try
              (let [old-swap (rnem/swap-node-binary! test old-target :old staged)
                    old-sha (:binary-sha256 old-swap)
                    cand-sha (:candidate-sha256 test)
                    node-binaries
                    (into {}
                          (for [n all-nodes
                                :let [nm (topo/node-name n)
                                      qsha (try (query-binary-sha test nm) (catch Throwable _ nil))]]
                            [nm (or qsha (when (= nm old-target) old-sha))]))
                    node-caps
                    (into {}
                          (for [n all-nodes
                                :let [nm (topo/node-name n)
                                      ep (topo/endpoint-url n (:s3-port test 9000))
                                      cr (try (query-node-capabilities! http ep test)
                                              (catch Throwable _ nil))]]
                            [nm (select-keys (:capabilities cr)
                                             [:directory-read-v1 :directory-write-v1])]))
                    ok? (and (true? (:swapped? old-swap))
                             (true? (:restarted? old-swap))
                             (string? old-sha)
                             (re-matches #"[0-9a-f]{64}" old-sha)
                             (or (str/blank? cand-sha) (not= cand-sha old-sha)))]
                (if ok?
                  (do
                    (swap! state assoc
                           :mixed-active? true
                           :mixed-old-node old-target
                           :old-binary-sha256 old-sha)
                    (assoc op :type :ok :complete-ns (System/nanoTime)
                           :value {:node node
                                   :old-node old-target
                                   :two-binary? true
                                   :mixed-active? true
                                   :old-binary-sha256 old-sha
                                   :candidate-sha256 cand-sha
                                   :node-binaries node-binaries
                                   :node-capabilities node-caps}))
                  (do
                    (try (rnem/swap-node-binary! test old-target :new staged) (catch Throwable _ nil))
                    (assoc op :type :fail :complete-ns (System/nanoTime)
                           :code "MixedVersionEntryFailed"
                           :value {:node node :old-node old-target :two-binary? true
                                   :mixed-active? false :old-binary-sha256 old-sha
                                   :node-binaries node-binaries}))))
              (catch Throwable e
                (try (rnem/swap-node-binary! test old-target :new staged) (catch Throwable _ nil))
                (assoc (handle-express-write-err op e) :complete-ns (System/nanoTime))))))

        :pre-activation-dir-probe
        (let [target-old (or (:mixed-old-node @state) node)
              target-ep (topo/endpoint-url target-old (:s3-port test 9000))
              cphase (if (:mixed-active? @state) :mixed :pre-mixed)
              old-bsha (or (try (query-binary-sha test target-old) (catch Throwable _ nil))
                           (:old-binary-sha256 @state))
              cap-res (try (query-node-capabilities! http target-ep test)
                           (catch Throwable _ nil))
              probe-conn (make-node-express-client test target-old :bucket dir-bucket :zone-id zone-id)]
          (try
            (try
              (ex/create-session! (assoc probe-conn
                                         :bucket dir-bucket
                                         :zone-id zone-id
                                         :session-mode :read-write))
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value {:node target-old
                             :target-binary-sha256 old-bsha
                             :cluster-phase cphase
                             :accepted? true
                             :refused-http? false
                             :capabilities-status (:status cap-res)
                             :directory-write-v1 (get-in cap-res [:capabilities :directory-write-v1])})
              (catch clojure.lang.ExceptionInfo e
                (let [{:keys [status code]} (ex-data e)]
                  (if (and (number? status) (>= (long status) 400))
                    (assoc op :type :fail :complete-ns (System/nanoTime)
                           :status (long status)
                           :code (or code "PreActivationRefused")
                           :value {:node target-old
                                   :target-binary-sha256 old-bsha
                                   :cluster-phase cphase
                                   :accepted? false
                                   :refused-http? true
                                   :status (long status)
                                   :code (or code "PreActivationRefused")
                                   :capabilities-status (:status cap-res)
                                   :directory-write-v1 (get-in cap-res [:capabilities :directory-write-v1])})
                    (assoc (handle-express-write-err op e) :complete-ns (System/nanoTime)))))
              (catch Throwable e
                (assoc (handle-express-write-err op e) :complete-ns (System/nanoTime))))
            (finally
              (ex/close-client! probe-conn))))

        :pre-activation-rollback
        (if-not (two-binary-configured? test)
          ;; Fail closed: never fake a rollback when --upgrade-from-binary is absent!
          (assoc op :type :fail :complete-ns (System/nanoTime)
                 :code "MissingUpgradeFromBinary"
                 :value {:node node :two-binary? false :rolled-back? false
                         :gp-intact? false :reason :upgrade-from-binary-not-configured})
          (let [staged (:staged-nodes @state)
                mixed-old (:mixed-old-node @state)
                all-nodes (mapv topo/node-name (or (seq (:nodes test)) [node]))
                rb-target (or (when (and (:mixed-active? @state) (> (count all-nodes) 1))
                                (first (remove #(= mixed-old %) all-nodes)))
                              node)
                gp-key (or (first (:gp-keys @state)) rolling-gp-key)]
            (try
              (let [before (:sha256 (s3/get-object! gp-conn gp-bucket gp-key))
                    old-swap (rnem/swap-node-binary! test rb-target :old staged)
                    gp-read (try
                              (let [r (s3/get-object! gp-conn gp-bucket gp-key)
                                    parsed (s3/parse-strict-edn (:body r))]
                                {:intact? (boolean (and (seq before) (= before (:sha256 r))
                                                       (:ok? parsed) (map? (:value parsed))))
                                 :seq (get-in parsed [:value :seq])
                                 :sha256 (:sha256 r)})
                              (catch Throwable _ {:intact? false}))
                    old-caps (try (:capabilities (query-node-capabilities!
                                                  http
                                                  (topo/endpoint-url rb-target (:s3-port test 9000))
                                                  test))
                                  (catch Throwable _ nil))]
                (let [new-swap (rnem/swap-node-binary! test rb-target :new staged)
                      mixed-restore (if (and mixed-old (not= mixed-old rb-target))
                                      (rnem/swap-node-binary! test mixed-old :new staged)
                                      new-swap)
                      _ (swap! state assoc :mixed-active? false :mixed-old-node nil)
                      ok? (and (:swapped? old-swap) (:restarted? old-swap)
                               (:intact? gp-read)
                               (:swapped? new-swap) (:restarted? new-swap)
                               (:swapped? mixed-restore) (:restarted? mixed-restore))]
                  (assoc op :type (if ok? :ok :fail) :complete-ns (System/nanoTime)
                         :value {:node rb-target :two-binary? true
                                 :rolled-back? (boolean (and (:swapped? old-swap) (:restarted? old-swap)))
                                 :restored-new? (boolean (and (:swapped? new-swap) (:restarted? new-swap)
                                                              (:swapped? mixed-restore) (:restarted? mixed-restore)))
                                 :gp-intact? (:intact? gp-read)
                                 :old-binary-sha256 (:binary-sha256 old-swap)
                                 :new-binary-sha256 (:binary-sha256 new-swap)
                                 :old-capabilities old-caps})))
              (catch Throwable e
                (try (rnem/swap-node-binary! test rb-target :new staged) (catch Throwable _ nil))
                (when (and mixed-old (not= mixed-old rb-target))
                  (try (rnem/swap-node-binary! test mixed-old :new staged) (catch Throwable _ nil)))
                (swap! state assoc :mixed-active? false :mixed-old-node nil)
                (assoc (handle-express-write-err op e) :complete-ns (System/nanoTime))))))

        :activate-express-capability
        (try
          (let [active-nodes (vec (or (seq (try (rdb/active-cluster-nodes test) (catch Throwable _ nil)))
                                      (:nodes test)
                                      [node]))
                caps-by-node
                (into {}
                      (for [n active-nodes
                            :let [nm (topo/node-name n)
                                  ep (topo/endpoint-url n (:s3-port test 9000))]]
                        [nm (try (query-node-capabilities! http ep test)
                                 (catch Throwable e {:ok? false :error (.getMessage e)}))]))
                all-ready? (and (seq caps-by-node)
                                (every? (fn [[_ r]]
                                          (and (:ok? r)
                                               (true? (get-in r [:capabilities :directory-read-v1]))
                                               (true? (get-in r [:capabilities :directory-write-v1]))))
                                        caps-by-node))]
            (if all-ready?
              (do
                (ex/ensure-directory-bucket! ex-conn dir-bucket :zone-id zone-id)
                (swap! state assoc :activated? true)
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value {:all-nodes-upgraded? true
                               :activated? true
                               :directory-read-v1 true
                               :directory-write-v1 true
                               :verified-nodes (vec (sort (keys caps-by-node)))
                               :node node}))
              (assoc op :type :fail :complete-ns (System/nanoTime)
                     :code "ExpressCapabilityNotActivated"
                     :value {:all-nodes-upgraded? false
                             :activated? false
                             :node-capabilities (into {} (for [[k v] caps-by-node]
                                                           [k (select-keys (:capabilities v)
                                                                           [:directory-read-v1 :directory-write-v1])]))
                             :node node})))
          (catch Throwable e
            (assoc (handle-express-write-err op e) :complete-ns (System/nanoTime))))

        :dir-write
        ;; Fenced directory append/create with exact write-offset-bytes + If-None-Match / If-Match
        (let [key (get-in op [:value :key] rolling-dir-key)
              phase (if (:activated? @state) :activated :mixed)
              live (get-in @state [:dir-live key])
              offset (long (or (:offset live) 0))
              parent-etag (:raw-etag live)
              cid (long (or (get-in op [:value :chunk-id])
                            (:dir-chunk-seq (swap! state update :dir-chunk-seq (fnil inc 0)))))
              frame (encode-append-chunk cid offset)
              fbytes (.getBytes ^String frame StandardCharsets/UTF_8)
              flen (alength fbytes)
              crc (ex/crc64nvme-base64 fbytes)
              base-val {:key key :seq cid :chunk-id cid
                        :write-offset-bytes offset :payload-len flen
                        :expected-new-size (+ offset flen)
                        :sha256 (s3/sha256-hex fbytes) :length flen
                        :cluster-phase phase :node node}]
          (try
            (let [resp (if (zero? offset)
                         (ex/append-object! ex-conn dir-bucket key 0 fbytes
                                            :if-none-match "*"
                                            :checksum-algorithm "CRC64NVME"
                                            :checksum-crc64nvme crc)
                         (ex/append-object! ex-conn dir-bucket key offset fbytes
                                            :if-match parent-etag
                                            :checksum-algorithm "CRC64NVME"
                                            :checksum-crc64nvme crc))
                  new-off (long (or (:object-size resp) (+ offset flen)))
                  new-etag (:raw-etag resp)]
              (swap! state (fn [s]
                             (-> s
                                 (update :dir-keys (fnil conj #{}) key)
                                 (assoc-in [:dir-live key] {:offset new-off :raw-etag new-etag}))))
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value (assoc base-val :raw-etag new-etag
                                   :object-size (:object-size resp)
                                   :status (:status resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        :post-activation-downgrade
        ;; Swap real binary via rnem/swap-node-binary! and inspect real runtime capabilities + health.
        ;; NEVER call nonexistent /rustfs/admin/v3/cluster/downgrade-check!
        (let [base-val {:node node :attempted-version :old :post-activation? true}]
          (if-not (two-binary-configured? test)
            (assoc op :type :fail :complete-ns (System/nanoTime)
                   :code "MissingUpgradeFromBinary"
                   :value (assoc base-val :two-binary? false
                                 :downgrade-refused? false
                                 :old-node-accepted? false
                                 :reason :upgrade-from-binary-not-configured))
            (let [result (attempt-downgrade test node (:staged-nodes @state)
                                            {:http http :endpoint endpoint
                                             :ex-conn ex-conn :dir-bucket dir-bucket
                                             :zone-id zone-id})]
              (assoc op :type (cond (not (:restored-new? result)) :fail
                                    (:old-node-accepted? result) :ok
                                    (:downgrade-refused? result) :fail
                                    :else :info)
                     :complete-ns (System/nanoTime)
                     :code (cond (not (:restored-new? result)) "CandidateRestoreFailed"
                                 (:downgrade-refused? result) "DowngradeRefusedOnStartup"
                                 (not (:old-node-accepted? result)) "DowngradeNotObserved")
                     :value (merge base-val result)))))

        :rolling-final-dir-read
        ;; Honest single-request GET on directory bucket (never stitched multi-GET!)
        (let [key (get-in op [:value :key] rolling-dir-key)]
          (try
            (let [r (ex/get-object! ex-conn dir-bucket key)
                  parsed (parse-append-stream (:body r))]
              (if (:ok? parsed)
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value {:key key :found? true :node node
                               :length (:length r)
                               :chunks (:chunks parsed)
                               :chunk-ids (:chunk-ids parsed)
                               :sha256 (:sha256 r)
                               :raw-etag (:raw-etag r)})
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc parsed :key key :node node :sha256 (:sha256 r)))))
            (catch Throwable e
              (if (= :not-found (:class (ex/classify-error e)))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value {:key key :found? false :node node :chunk-ids [] :length 0})
                (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))))

        :rolling-final-node-check
        ;; Honest per-node capability & binary SHA verification after upgrade
        (try
          (let [cap-res (query-node-capabilities! http endpoint test)
                caps (:capabilities cap-res)
                bsha (query-binary-sha test node)]
            (if (:ok? cap-res)
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value {:node node
                             :binary-sha256 bsha
                             :directory-read-v1 (:directory-read-v1 caps)
                             :directory-write-v1 (:directory-write-v1 caps)
                             :available-zones (:available-zones caps)})
              (assoc op :type :fail :complete-ns (System/nanoTime)
                     :status (:status cap-res)
                     :code "CapabilitiesQueryFailed"
                     :value {:node node :binary-sha256 bsha :capabilities-status (:status cap-res)})))
          (catch Throwable e
            (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime)))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! gp-conn)
    (ex/close-client! ex-conn)
    (admin/close-http-client! http)))

(defn express-rolling-checker
  "Independent checker for `JEP-05` (`:express-rolling`) verifying:
    1. Zero secret leaks and zero HTTP 500 `InternalError` spikes.
    2. No premature new-format directory writes succeed before capability activation.
    3. Real pre-activation rollback succeeds cleanly (fails closed if `--upgrade-from-binary`
       was omitted).
    4. Real post-activation downgrade attempts are strictly refused (fails closed if
       `--upgrade-from-binary` was omitted or if old node was accepted).
    5. Monotonic gap-free GP CAS commits and offset-fenced directory bucket writes.
    6. Honest single-request post-recovery reads (`:rolling-final-gp-read`,
       `:rolling-final-dir-read`, `:rolling-final-node-check`) confirming full durability,
       cross-node agreement, `directory_read_v1` & `directory_write_v1`, identical binary SHA,
       and failing closed on ANY failed/indeterminate final probe."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [hist (ensure-history history)
            leak-errs (secret-leak-errors hist)
            activations (filterv #(and (= :ok (:type %)) (= :activate-express-capability (:f %))) hist)
            act-idx (when (seq activations) (apply min (map :index activations)))
            mixed-enters (paired-ops-by-f hist #{:enter-mixed-version})
            pre-dir-probes (paired-ops-by-f hist #{:pre-activation-dir-probe})
            gp-commits (paired-ops-by-f hist #{:gp-cas-commit})
            non-final-gp-reads (paired-ops-by-f hist #{:gp-cas-read})
            gp-reads (paired-ops-by-f hist #{:gp-cas-read :rolling-final-gp-read})
            dir-writes (paired-ops-by-f hist #{:dir-write :dir-put :dir-append})
            rollbacks (paired-ops-by-f hist #{:pre-activation-rollback})
            downgrades (paired-ops-by-f hist #{:post-activation-downgrade})
            all-final-gp (paired-ops-by-f hist #{:rolling-final-gp-read})
            all-final-dir (paired-ops-by-f hist #{:rolling-final-dir-read})
            all-final-nodes (paired-ops-by-f hist #{:rolling-final-node-check})

            nodes (set (map topo/node-name (:nodes test)))
            candidate (:candidate-sha256 test)
            pinned? (boolean (and (string? candidate) (re-matches #"[0-9a-f]{64}" candidate)))
            covers? (fn [ops]
                      (and (= (count nodes) (count ops))
                           (= nodes (set (map #(get-in % [:value :node]) ops)))))
            activation (:value (first activations))
            old-sha (get-in (first rollbacks) [:value :old-binary-sha256])

            ;; 0. Fail closed on ANY failed/indeterminate post-recovery final probe
            final-probe-errs (failed-final-probe-errors
                              (concat all-final-gp all-final-dir all-final-nodes))
            ok-final-gp (filterv #(= :ok (:type %)) all-final-gp)
            ok-final-dir (filterv #(= :ok (:type %)) all-final-dir)
            ok-final-nodes (filterv #(= :ok (:type %)) all-final-nodes)

            ;; 1. HTTP 500 spikes
            http-500-errs
            (for [op hist
                  :when (and (not= :nemesis (:process op))
                             (#{:ok :fail :info} (:type op))
                             (let [err (:error op)
                                   st (or (:status op) (when (sequential? err) (second err)))
                                   cd (or (:code op) (when (sequential? err) (nth err 2 nil)))]
                               (or (= 500 st) (= "InternalError" cd))))]
              {:type :mixed-version-http-500 :f (:f op) :index (:index op) :error (:error op)})

            ;; 2. Premature new-format commits or CreateSession acceptance before activation
            ok-dir-writes (filterv #(= :ok (:type %)) dir-writes)
            premature-dir-errs
            (concat
             (for [dw ok-dir-writes
                   :when (or (= :mixed (get-in dw [:value :cluster-phase]))
                             (and act-idx (< (:complete-idx dw) act-idx)))]
               {:type :premature-new-format-commit-before-activation
                :key (get-in dw [:value :key]) :index (:complete-idx dw) :activation-index act-idx})
             (for [dp pre-dir-probes
                   :let [v (:value dp)]
                   :when (or (= :ok (:type dp)) (true? (:accepted? v)))]
               {:type :premature-new-format-commit-before-activation
                :f :pre-activation-dir-probe :node (:node v) :index (:complete-idx dp) :activation-index act-idx}))

            ;; 2b. Mixed-version interval entry errors
            mixed-enter-errs
            (for [me mixed-enters
                  :let [v (:value me)]
                  :when (or (not= :ok (:type me))
                            (not (true? (:two-binary? v)))
                            (not (true? (:mixed-active? v)))
                            (= :upgrade-from-binary-not-configured (:reason v)))]
              {:type (if (= :upgrade-from-binary-not-configured (:reason v))
                       :missing-upgrade-from-binary
                       :mixed-version-entry-failed)
               :index (:complete-idx me) :value v})

            ;; 3. Pre-activation rollback safety (fails closed if binary swap missing or rollback failed)
            rollback-errs
            (for [rb rollbacks
                  :let [v (:value rb)]
                  :when (or (not= :ok (:type rb))
                            (not-every? true? ((juxt :two-binary? :rolled-back? :restored-new? :gp-intact?) v))
                            (not (nodes (:node v)))
                            (not (re-matches #"[0-9a-f]{64}" (str (:old-binary-sha256 v))))
                            (= candidate (:old-binary-sha256 v))
                            (not= candidate (:new-binary-sha256 v))
                            (and act-idx (>= (:complete-idx rb) act-idx))
                            (= :upgrade-from-binary-not-configured (:reason v)))]
              {:type (if (= :upgrade-from-binary-not-configured (:reason v))
                       :missing-upgrade-from-binary
                       :pre-activation-rollback-failed)
               :index (:complete-idx rb) :value v})

            ;; 4. Post-activation downgrade refusal (fails closed if unconfigured or accepted!)
            downgrade-errs
            (for [dg downgrades
                  :let [v (:value dg)
                        missing-bin? (= :upgrade-from-binary-not-configured (:reason v))
                        accepted? (or (true? (:old-node-accepted? v))
                                      (and (= :ok (:type dg)) (not (true? (:downgrade-refused? v)))))]
                  :when (or missing-bin? accepted?)]
              {:type (if missing-bin?
                       :missing-upgrade-from-binary
                       :post-activation-downgrade-accepted)
               :node (:node v) :index (:complete-idx dg) :value v})

            ;; 5. Corrupt payload checks on GP & Dir reads
            corrupt-errs
            (vec
             (for [r (concat (filter #(= :ok (:type %)) gp-reads) ok-final-dir)
                   :when (or (rcheck/corrupt-payload? (:value r))
                             (false? (get-in r [:value :ok?])))]
               {:type :corrupt-rolling-payload :f (:f r) :key (get-in r [:value :key])
                :reason (get-in r [:value :reason]) :index (:complete-idx r)}))

            ;; 6. GP CAS & dir-write promotion of witnessed :info commits + monotonicity
            ok-gp-commits (filterv #(= :ok (:type %)) gp-commits)
            witnessed-gp-seqs
            (reduce (fn [acc r]
                      (let [v (:value r)]
                        (if (and (:found? v) (:key v) (number? (:seq v)))
                          (update acc [(:key v) (long (:seq v))] #(if % (min % (:complete-idx r)) (:complete-idx r)))
                          acc)))
                    {}
                    (filter #(= :ok (:type %)) gp-reads))
            promoted-gp-info
            (vec (keep (fn [op]
                         (let [k (get-in op [:value :key])
                               s (get-in op [:value :seq])]
                           (when (and k (number? s))
                             (when-let [w-idx (get witnessed-gp-seqs [k (long s)])]
                               (assoc op :effective-end w-idx :promoted-from-info? true)))))
                       (filter #(= :info (:type %)) gp-commits)))
            committed-gp (vec (concat (mapv #(assoc % :effective-end (:complete-idx %)) ok-gp-commits)
                                      promoted-gp-info))
            gp-cas-errs
            (mapcat
             (fn [[k ops]]
               (let [dual-seq (for [[s ws] (group-by #(get-in % [:value :seq]) ops)
                                    :when (and (some? s) (> (count ws) 1))]
                                {:type :gp-cas-dual-winner-same-seq :key k :seq s})
                     non-mono (for [op ops
                                    :let [s (get-in op [:value :seq])
                                          ps (get-in op [:value :parent-seq])]
                                    :when (and (number? s) (pos? (long s))
                                               (or (not (number? ps)) (not= (long s) (inc (long ps)))))]
                                {:type :gp-cas-non-monotonic :key k :seq s :parent-seq ps})]
                 (concat dual-seq non-mono)))
             (group-by #(get-in % [:value :key]) committed-gp))

            gp-read-errs
            (let [by-k (group-by #(get-in % [:value :key]) committed-gp)]
              (for [r (filter #(= :ok (:type %)) gp-reads)
                    :let [{:keys [key found?] obs-seq :seq} (:value r)
                          prior (filter #(< (:effective-end %) (:start r)) (get by-k key))
                          max-s (when (seq prior) (apply max (keep #(get-in % [:value :seq]) prior)))]
                    :when (and (some? max-s)
                               (or (not found?) (and (number? obs-seq) (< (long obs-seq) (long max-s)))))]
                {:type :gp-cas-stale-read :key key :min-expected-seq max-s :observed-seq obs-seq :index (:complete-idx r)}))

            dir-fence-errs
            (for [[[k off] winners] (group-by #(vector (get-in % [:value :key])
                                                       (get-in % [:value :write-offset-bytes]))
                                              ok-dir-writes)
                  :when (and (some? off) (> (count winners) 1))]
              {:type :dir-write-double-append-same-offset :key k :write-offset-bytes off
               :winners (mapv #(select-keys (:value %) [:chunk-id :seq :payload-len]) winners)})

            ;; 7. Final durability & cross-node convergence on honest per-key single-request reads
            gp-by-k (group-by #(get-in % [:value :key]) committed-gp)
            dir-by-k (group-by #(get-in % [:value :key]) ok-dir-writes)
            final-gp-by-k (group-by #(get-in % [:value :key]) ok-final-gp)
            final-dir-by-k (group-by #(get-in % [:value :key]) ok-final-dir)
            final-durability-errs
            (concat
             (for [[k ops] gp-by-k
                   :let [max-s (apply max (keep #(get-in % [:value :seq]) ops))
                         latest-op (last (sort-by #(get-in % [:value :seq]) ops))
                         exp-sha (get-in latest-op [:value :sha256])]
                   fr (get final-gp-by-k k)
                   :let [obs (:value fr)]
                   :when (or (not (:found? obs))
                             (< (long (or (:seq obs) -1)) (long max-s))
                             (and (= (long (or (:seq obs) -1)) (long max-s))
                                  exp-sha (:sha256 obs) (not= exp-sha (:sha256 obs))))]
               {:type :acknowledged-gp-write-lost :node (:node obs) :key k
                :expected-min-seq max-s :observed obs})
             (for [[k ops] dir-by-k
                   :let [expected-cids (set (keep #(or (get-in % [:value :chunk-id])
                                                       (get-in % [:value :seq]))
                                                  ops))
                         max-s (apply max (keep #(get-in % [:value :seq] 0) ops))
                         latest-op (last (sort-by #(get-in % [:value :seq] 0) ops))
                         exp-sha (get-in latest-op [:value :sha256])]
                   fr (get final-dir-by-k k)
                   :let [obs (:value fr)
                         obs-cids (when (seq (:chunk-ids obs)) (set (:chunk-ids obs)))]
                   :when (or (not (:found? obs))
                             (if obs-cids
                               (not (set/subset? expected-cids obs-cids))
                               (or (< (long (or (:seq obs) -1)) (long max-s))
                                   (and (= (long (or (:seq obs) -1)) (long max-s))
                                        exp-sha (:sha256 obs) (not= exp-sha (:sha256 obs))))))]
               {:type :acknowledged-dir-write-lost :node (:node obs) :key k
                :expected-min-seq max-s :observed obs}))

            final-div-errs
            (concat
             (for [[k ops] final-gp-by-k
                   :let [snaps (set (map #(select-keys (:value %) [:found? :seq :sha256 :etag]) ops))]
                   :when (> (count snaps) 1)]
               {:type :rolling-final-gp-divergence :key k :observations (vec snaps)})
             (for [[k ops] final-dir-by-k
                   :let [snaps (set (map #(select-keys (:value %) [:found? :chunk-ids :seq :length :sha256 :raw-etag]) ops))]
                   :when (> (count snaps) 1)]
               {:type :rolling-final-dir-divergence :key k :observations (vec snaps)})
             (for [nc ok-final-nodes
                   :let [v (:value nc)]
                   :when (not (and (true? (:directory-read-v1 v))
                                   (true? (:directory-write-v1 v))))]
               {:type :express-capability-missing-post-upgrade
                :node (:node v) :value v :index (:complete-idx nc)})
             (for [nc ok-final-nodes
                   :when (or (not pinned?) (not= candidate (get-in nc [:value :binary-sha256])))]
               {:type :rolling-candidate-mismatch :node (get-in nc [:value :node])})
             (for [dg downgrades :when (false? (get-in dg [:value :restored-new?]))]
               {:type :rolling-candidate-restore-failed :node (get-in dg [:value :node])}))

            errors (vec (concat leak-errs final-probe-errs http-500-errs premature-dir-errs
                                mixed-enter-errs rollback-errs downgrade-errs corrupt-errs gp-cas-errs
                                gp-read-errs dir-fence-errs final-durability-errs final-div-errs))
            me (first mixed-enters)
            mv (:value me)
            rb (first rollbacks)
            dg (first downgrades)
            dv (:value dg)
            mixed-start-idx (:complete-idx me)
            mixed-end-idx (:start rb)
            nb (:node-binaries mv)
            nb-vals (when (map? nb) (set (vals nb)))
            mixed-interval-valid?
            (boolean
             (and (= 1 (count mixed-enters))
                  (= :ok (:type me))
                  (some? mixed-start-idx) (some? mixed-end-idx)
                  (< mixed-start-idx mixed-end-idx)
                  (some? act-idx) (< (:complete-idx rb) act-idx)
                  (string? old-sha) (re-matches #"[0-9a-f]{64}" old-sha)
                  (not= candidate old-sha)
                  (= old-sha (:old-binary-sha256 mv))
                  (map? nb)
                  (= nodes (set (keys nb)))
                  (every? #{old-sha candidate} nb-vals)
                  (contains? nb-vals old-sha)
                  (contains? nb-vals candidate)))
            in-mixed-window?
            (fn [op]
              (and mixed-interval-valid?
                   (<= mixed-start-idx (:start op))
                   (<= (:complete-idx op) mixed-end-idx)))
            mixed-gp-commits (filterv in-mixed-window? ok-gp-commits)
            mixed-gp-reads (filterv (fn [op]
                                      (let [v (:value op)]
                                        (and (= :ok (:type op))
                                             (in-mixed-window? op)
                                             (true? (:found? v))
                                             (number? (:seq v))
                                             (string? (:sha256 v))
                                             (not (str/blank? (:sha256 v))))))
                                    non-final-gp-reads)
            ;; Scoped strictly to pre-activation baseline capability refusal on the old-binary node
            ;; (since the directory bucket does not exist yet prior to capability activation; this
            ;; witnesses baseline Express capability refusal rather than a candidate-node mutation fence).
            explicit-pre-activation-refusal?
            (fn [v op]
              (let [st (or (:status v) (:status op))
                    cd (or (:code v) (:code op))]
                (and (or (= 501 (when (number? st) (long st)))
                         (contains? #{"NotImplemented" "ExpressCapabilityNotActivated" "Unsupported"} cd))
                     (not (true? (:directory-write-v1 v))))))
            baseline-capability-refusals
            (filterv (fn [op]
                       (let [v (:value op)
                             nd (:node v)]
                         (and (in-mixed-window? op)
                              (= :fail (:type op))
                              (true? (:refused-http? v))
                              (false? (:accepted? v))
                              (explicit-pre-activation-refusal? v op)
                              (contains? nodes nd)
                              (= old-sha (get nb nd))
                              (= old-sha (:target-binary-sha256 v)))))
                     pre-dir-probes)
            has-coverage? (and (>= (count nodes) 2) pinned?
                               (= 1 (count mixed-enters) (count activations) (count rollbacks) (count downgrades))
                               mixed-interval-valid?
                               (seq mixed-gp-commits)
                               (seq mixed-gp-reads)
                               (seq baseline-capability-refusals)
                               (every? true? ((juxt :activated? :all-nodes-upgraded?
                                                    :directory-read-v1 :directory-write-v1) activation))
                               (= nodes (set (:verified-nodes activation)))
                               (seq ok-gp-commits) (seq ok-dir-writes)
                               (< act-idx (:start dg))
                               (every? #(< (:complete-idx %) (:start dg)) ok-dir-writes)
                               (= :fail (:type dg)) (nodes (:node dv))
                               (true? (:two-binary? dv)) (true? (:downgrade-refused? dv))
                               (false? (:old-node-accepted? dv)) (true? (:restored-new? dv))
                               (or (and (= :incompatible-checkpoint (:refusal-stage dv))
                                        (= :readiness (:swap-stage dv)))
                                   (and (= :express-capability-refused (:refusal-stage dv))
                                        (number? (:create-session-status dv))
                                        (>= (long (:create-session-status dv)) 400)))
                               (= old-sha (:old-binary-sha256 dv))
                               (= candidate (:new-binary-sha256 dv))
                               (every? covers? [ok-final-gp ok-final-dir ok-final-nodes])
                               (every? #(= rolling-gp-key (get-in % [:value :key])) ok-final-gp)
                               (every? #(= rolling-dir-key (get-in % [:value :key])) ok-final-dir)
                               (every? #(< (:complete-idx dg) (:start %))
                                       (concat ok-final-gp ok-final-dir ok-final-nodes)))]
        {:valid? (cond
                   (seq errors) false
                   (not has-coverage?) :unknown
                   :else true)
         :mixed-interval-witnessed? mixed-interval-valid?
         :mixed-node-binaries (when (map? nb) nb)
         :mixed-gp-commits (count mixed-gp-commits)
         :mixed-gp-reads (count mixed-gp-reads)
         :baseline-capability-refusals (count baseline-capability-refusals)
         :ok-gp-commits (count ok-gp-commits)
         :ok-dir-writes (count ok-dir-writes)
         :downgrade-probes (count downgrades)
         :ok-final-gp-reads (count ok-final-gp)
         :ok-final-dir-reads (count ok-final-dir)
         :verified-nodes (count ok-final-nodes)
         :errors errors}))))

(defn express-rolling-workload
  "JEP-05 (`:express-rolling`): rolling upgrade mixing general-purpose CAS and
  offset-fenced directory bucket writes, witnessed pre-activation mixed-version
  interval (per-node binary digests, live GP CAS commits & observed reads, and
  baseline Express capability refusal probe), real `rnem/swap-node-binary!`
  rollback & post-activation downgrade refusal, and honest single-request
  post-recovery reads."
  [opts]
  (let [zone-id (express-zone-id opts)
        gp-bucket (str (:bucket opts "jepsen") "-gp")
        dir-bucket (express-bucket-name opts zone-id)
        state (atom {:activated? false :mixed-active? false :mixed-old-node nil
                     :gp-keys #{rolling-gp-key} :dir-keys #{rolling-dir-key}
                     :dir-live {} :dir-chunk-seq 0 :staged-nodes (atom #{})})
        gp-commit-gen (fn [_ _] {:type :invoke :f :gp-cas-commit :value {:key rolling-gp-key}})
        gp-read-gen (fn [_ _] {:type :invoke :f :gp-cas-read :value {:key rolling-gp-key}})
        dir-write-gen (fn [_ _] {:type :invoke :f :dir-write :value {:key rolling-dir-key}})]
    {:client (ExpressRollingClient. nil nil nil gp-bucket dir-bucket zone-id nil nil state)
     :db-env (express-db-env opts)
     :warmup-generator (gen/phases
                        (gen/each-node (gen/once {:type :invoke :f :record-node-versions :value {:phase :pre-upgrade}}))
                        (gen/once {:type :invoke :f :gp-cas-commit :value {:key rolling-gp-key}}))
     :generator (gen/phases
                 (gen/once {:type :invoke :f :enter-mixed-version})
                 (gen/time-limit (max 5 (quot (long (:time-limit opts 180)) 4))
                                 (gen/mix [gp-commit-gen gp-read-gen]))
                 (gen/once {:type :invoke :f :gp-cas-commit :value {:key rolling-gp-key}})
                 (gen/each-node (gen/once {:type :invoke :f :gp-cas-read :value {:key rolling-gp-key}}))
                 (gen/once {:type :invoke :f :pre-activation-dir-probe})
                 (gen/once {:type :invoke :f :pre-activation-rollback})
                 (gen/once {:type :invoke :f :activate-express-capability})
                 (gen/mix [gp-commit-gen gp-read-gen dir-write-gen dir-write-gen]))
     :final-generator (gen/phases
                       (gen/once {:type :invoke :f :post-activation-downgrade})
                       (gen/each-node (gen/once {:type :invoke :f :rolling-final-node-check}))
                       (gen/each-node (gen/once {:type :invoke :f :rolling-final-gp-read :value {:key rolling-gp-key}}))
                       (gen/each-node (gen/once {:type :invoke :f :rolling-final-dir-read :value {:key rolling-dir-key}})))
     :checker (express-rolling-checker)}))

;; ===========================================================================
;; JEP-06: `:express-mixed` — Append + Rename + Conditional Delete + Recreate
;; ===========================================================================

(def ^:private mixed-key-1 "jep06-k1")
(def ^:private mixed-key-2 "jep06-k2")

(defn- mixed-chunk-tag
  [oid chunk-seq offset]
  (subs (s3/sha256-hex (str "jep06:" oid ":" chunk-seq ":" offset)) 0 8))

(defn encode-mixed-chunk
  "Build a deterministic self-verifying byte frame carrying stable `:object-id`,
  chunk sequence number, and byte offset so any cross-generation stale append
  contamination is immediately detected on readback."
  [object-id chunk-seq offset]
  (format "[OID=%s|SEQ=%06d|OFF=%010d|TAG=%s]\n"
          (str object-id)
          (long chunk-seq)
          (long offset)
          (mixed-chunk-tag object-id chunk-seq offset)))

(defn parse-mixed-stream
  "Parse an object body from `JEP-06` and verify that EVERY chunk carries the
  exact same `:object-id`, contiguous `SEQ = 0, 1, 2, ...`, and exact cumulative
  byte offsets. Immediately catches `:cross-generation-mutation` if a stale
  append from an older generation mutated a recreated object."
  [^String body]
  (cond
    (not (string? body))
    {:ok? false :reason :non-string-body :corrupt-body (pr-str body)}

    (= "" body)
    {:ok? false :reason :empty-mixed-body :corrupt-body body}

    (not (str/ends-with? body "\n"))
    {:ok? false :reason :truncated-mixed-frame :corrupt-body body}

    :else
    (let [records (butlast (str/split body #"\n" -1))]
      (loop [remaining records
             cursor 0
             expected-seq 0
             base-oid nil
             seqs []]
        (if-let [line (first remaining)]
          (let [flen (+ (alength (.getBytes ^String line StandardCharsets/UTF_8)) 1)]
            (if-let [[_ oid seq-s off-s tag]
                     (re-matches #"^\[OID=([^|\]]+)\|SEQ=(\d+)\|OFF=(\d+)\|TAG=([0-9a-f]{8})\]$" line)]
              (let [s (Long/parseLong seq-s)
                    off (Long/parseLong off-s)
                    exp-tag (mixed-chunk-tag oid s off)]
                (cond
                  (and base-oid (not= base-oid oid))
                  {:ok? false :reason :cross-generation-mutation
                   :base-object-id base-oid :foreign-object-id oid
                   :offset cursor :corrupt-body line}

                  (not= s expected-seq)
                  {:ok? false :reason :non-contiguous-chunk-seq
                   :object-id oid :expected-seq expected-seq :actual-seq s
                   :corrupt-body line}

                  (not= off cursor)
                  {:ok? false :reason :non-contiguous-chunk-offset
                   :object-id oid :expected-offset cursor :actual-offset off
                   :corrupt-body line}

                  (not= tag exp-tag)
                  {:ok? false :reason :corrupt-chunk-tag
                   :object-id oid :corrupt-body line}

                  :else
                  (recur (next remaining)
                         (+ cursor flen)
                         (inc expected-seq)
                         (or base-oid oid)
                         (conj seqs s))))
              {:ok? false :reason :malformed-mixed-frame :offset cursor :corrupt-body line}))
          {:ok? true
           :object-id base-oid
           :chunk-seqs seqs
           :byte-length cursor})))))

(defrecord ExpressMixedModel [keys deleted-oids created-oids]
  Model
  (step [this op]
    (let [v (:value op)]
      (case (:f op)
        :mixed-create
        (let [{:keys [key object-id payload-len raw-etag last-modified if-none-match]} v
              cur (get keys key)]
          (cond
            (and (= "*" if-none-match) (some? cur))
            (model/inconsistent (str "mixed-create If-None-Match:* violated on " key))

            (contains? created-oids object-id)
            (model/inconsistent (str "duplicate object-id created: " object-id))

            :else
            (ExpressMixedModel.
             (assoc keys key {:object-id object-id
                              :chunk-seqs [0]
                              :length (long payload-len)
                              :raw-etag raw-etag
                              :last-modified last-modified})
             deleted-oids
             (conj created-oids object-id))))

        :mixed-append
        (let [{:keys [key target-object-id chunk-seq write-offset-bytes payload-len raw-etag]} v
              cur (get keys key)]
          (cond
            (nil? cur)
            (model/inconsistent (str "mixed-append succeeded on absent key " key))

            (not= target-object-id (:object-id cur))
            (model/inconsistent
             (str "stale-generation append targeting " target-object-id
                  " mutated active generation " (:object-id cur) " on " key))

            (not= (long write-offset-bytes) (long (:length cur)))
            (model/inconsistent
             (str "mixed-append offset mismatch on " key ": expected " (:length cur)
                  " got " write-offset-bytes))

            (not= (long chunk-seq) (count (:chunk-seqs cur)))
            (model/inconsistent
             (str "mixed-append chunk-seq mismatch on " key ": expected " (count (:chunk-seqs cur))
                  " got " chunk-seq))

            :else
            (ExpressMixedModel.
             (assoc keys key (-> cur
                                 (update :chunk-seqs conj (long chunk-seq))
                                 (assoc :length (+ (long (:length cur)) (long payload-len)))
                                 (cond-> raw-etag (assoc :raw-etag raw-etag))))
             deleted-oids
             created-oids)))

        :mixed-rename
        (let [{:keys [src dst expected-object-id if-none-match]} v
              src-obj (get keys src)
              dst-obj (get keys dst)]
          (cond
            (nil? src-obj)
            (model/inconsistent (str "mixed-rename succeeded with absent src " src))

            (and expected-object-id (not= expected-object-id (:object-id src-obj)))
            (model/inconsistent
             (str "stale-generation rename expected " expected-object-id " but src holds " (:object-id src-obj)))

            (and (= "*" if-none-match) (some? dst-obj))
            (model/inconsistent (str "mixed-rename If-None-Match:* violated on " dst))

            :else
            (let [keys' (if (= src dst) keys (-> keys (dissoc src) (assoc dst src-obj)))
                  deleted' (if (and dst-obj (not= src dst))
                             (conj deleted-oids (:object-id dst-obj))
                             deleted-oids)]
              (ExpressMixedModel. keys' deleted' created-oids))))

        :mixed-cond-delete
        (let [{:keys [key target-object-id cond-size cond-if-match]} v
              cur (get keys key)]
          (cond
            ;; S3 Express contract: DeleteObject with size/mtime-only on missing key may return 204
            (and (nil? cur) (nil? cond-if-match) (some? cond-size))
            this

            (nil? cur)
            (model/inconsistent (str "mixed-cond-delete with ETag succeeded on absent key " key))

            (and (some? cond-size) (not= (long cond-size) (long (:length cur))))
            (model/inconsistent
             (str "conditional delete with mismatched size " cond-size " succeeded on object len " (:length cur)))

            (and (some? cond-if-match) (some? (:raw-etag cur)) (not= cond-if-match (:raw-etag cur)))
            (model/inconsistent
             (str "conditional delete with mismatched ETag succeeded on " key))

            (and (some? target-object-id) (not= target-object-id (:object-id cur)))
            (model/inconsistent
             (str "stale-generation conditional delete targeting " target-object-id
                  " deleted newer generation " (:object-id cur)))

            :else
            (ExpressMixedModel. (dissoc keys key)
                                (conj deleted-oids (:object-id cur))
                                created-oids)))

        (:mixed-read :mixed-final-read)
        (let [{:keys [key found? object-id chunk-seqs length]} v
              cur (get keys key)]
          (cond
            (not found?)
            (if (nil? cur)
              this
              (model/inconsistent (str "mixed-read saw absent " key " but model holds " (:object-id cur))))

            (nil? cur)
            (model/inconsistent (str "mixed-read saw " object-id " on " key " but model expects absent"))

            (contains? deleted-oids object-id)
            (model/inconsistent (str "deleted generation resurrected: " object-id))

            (not= object-id (:object-id cur))
            (model/inconsistent (str "mixed-read saw object-id " object-id " expected " (:object-id cur)))

            (and (some? chunk-seqs) (not= (vec chunk-seqs) (:chunk-seqs cur)))
            (model/inconsistent (str "mixed-read saw chunks " chunk-seqs " expected " (:chunk-seqs cur)))

            (and (some? length) (not= (long length) (long (:length cur))))
            (model/inconsistent (str "mixed-read saw length " length " expected " (:length cur)))

            :else this))

        this))))

(defn express-mixed-model
  []
  (ExpressMixedModel. {} #{} #{}))

(defrecord ExpressMixedClient [conn bucket zone-id node state key-1 key-2]
  client/Client
  (open! [this test n]
    (assoc this
           :conn (make-node-express-client test n :bucket bucket :zone-id zone-id)
           :node (topo/node-name n)))

  (setup! [_ test]
    (let [c (make-node-express-client test (first (:nodes test))
                                      :bucket bucket :zone-id zone-id :session-provider :iam-only)]
      (try
        (ex/ensure-directory-bucket! c bucket :zone-id zone-id)
        (finally (ex/close-client! c)))))

  (invoke! [_ _test op]
    (let [op (assoc op :node node :invoke-ns (System/nanoTime))]
      (case (:f op)
        :mixed-create
        (let [{:keys [key object-id if-none-match]} (:value op)
              frame (encode-mixed-chunk object-id 0 0)
              fbytes (.getBytes ^String frame StandardCharsets/UTF_8)
              flen (alength fbytes)
              sha (s3/sha256-hex fbytes)
              base-val {:key key :object-id object-id :payload-len flen
                        :if-none-match (or if-none-match "*") :sha256 sha}]
          (try
            (let [resp (ex/put-object! conn bucket key fbytes :if-none-match (or if-none-match "*"))
                  hd (try (ex/head-object! conn bucket key) (catch Throwable _ nil))
                  res-val (assoc base-val :raw-etag (or (:raw-etag resp) (:raw-etag hd))
                                 :last-modified (:last-modified hd) :status (:status resp))]
              (swap! state assoc-in [:live key]
                     {:object-id object-id :next-seq 1 :length flen
                      :raw-etag (:raw-etag res-val) :last-modified (:last-modified res-val)})
              (assoc op :type :ok :complete-ns (System/nanoTime) :value res-val))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        :mixed-append
        (let [{:keys [key target-object-id chunk-seq write-offset-bytes]} (:value op)
              hint (get-in @state [:live key])
              oid (or target-object-id (:object-id hint))
              cseq (or chunk-seq (:next-seq hint))
              off (or write-offset-bytes (:length hint))]
          (if (or (nil? oid) (nil? cseq) (nil? off))
            (assoc op :type :fail :complete-ns (System/nanoTime) :error :no-live-object-hint)
            (let [frame (encode-mixed-chunk oid cseq off)
                  fbytes (.getBytes ^String frame StandardCharsets/UTF_8)
                  flen (alength fbytes)
                  base-val {:key key :target-object-id oid :chunk-seq cseq
                            :write-offset-bytes off :payload-len flen
                            :sha256 (s3/sha256-hex fbytes)}]
              (try
                (let [resp (ex/append-object! conn bucket key off fbytes
                                              :if-match (:raw-etag hint))
                      hd (try (ex/head-object! conn bucket key) (catch Throwable _ nil))
                      fresh-lm (or (:last-modified resp) (:last-modified hd))
                      fresh-etag (or (:raw-etag resp) (:raw-etag hd))
                      res-val (assoc base-val :raw-etag fresh-etag :last-modified fresh-lm :status (:status resp))]
                  (swap! state update-in [:live key]
                         (fn [cur]
                           (if (= oid (:object-id cur))
                             (assoc cur :next-seq (inc (long cseq)) :length (+ (long off) flen)
                                    :raw-etag (or fresh-etag (:raw-etag cur))
                                    :last-modified fresh-lm)
                             cur)))
                  (assoc op :type :ok :complete-ns (System/nanoTime) :value res-val))
                (catch Throwable e
                  (assoc (handle-express-write-err (assoc op :value base-val) e)
                         :complete-ns (System/nanoTime)))))))

        :mixed-rename
        (let [{:keys [src dst client-token if-none-match]} (:value op)
              src-hint (get-in @state [:live src])
              oid (or (get-in op [:value :expected-object-id]) (:object-id src-hint))
              base-val (assoc (:value op) :expected-object-id oid)]
          (try
            (let [resp (ex/rename-object! conn bucket src dst
                                          :client-token client-token
                                          :if-none-match if-none-match
                                          :source-if-match (:raw-etag src-hint))]
              (swap! state (fn [s]
                             (if-let [obj (get-in s [:live src])]
                               (-> s
                                   (update :live dissoc src)
                                   (assoc-in [:live dst] obj))
                               s)))
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value (assoc base-val :status (:status resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        :mixed-cond-delete
        (let [{:keys [key mismatch-size?]} (:value op)
              hint (get-in @state [:live key])
              cond-sz (when hint (if mismatch-size? (+ (long (:length hint)) 999) (long (:length hint))))
              cond-etag (when hint (if mismatch-size? "\"wrong-etag\"" (:raw-etag hint)))
              base-val {:key key :target-object-id (:object-id hint)
                        :cond-size cond-sz :cond-if-match cond-etag
                        :cond-last-modified (:last-modified hint)
                        :mismatch-probe? (boolean mismatch-size?)}]
          (if-not hint
            (assoc op :type :fail :complete-ns (System/nanoTime) :error :no-live-object-hint)
            (try
              (let [resp (ex/delete-object! conn bucket key
                                            :if-match cond-etag
                                            :if-match-size cond-sz
                                            :if-match-last-modified-time (:last-modified hint))]
                (swap! state update :live dissoc key)
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc base-val :status (:status resp))))
              (catch Throwable e
                (assoc (handle-express-write-err (assoc op :value base-val) e)
                       :complete-ns (System/nanoTime))))))

        (:mixed-read :mixed-final-read)
        (let [key (get-in op [:value :key])]
          (try
            (let [resp (ex/get-object! conn bucket key)
                  parsed (parse-mixed-stream (:body resp))]
              (if (:ok? parsed)
                (do
                  (swap! state assoc-in [:live key]
                         {:object-id (:object-id parsed)
                          :next-seq (count (:chunk-seqs parsed))
                          :length (:length resp)
                          :raw-etag (:raw-etag resp)
                          :last-modified (:last-modified resp)})
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value {:key key :node node :found? true
                                 :object-id (:object-id parsed)
                                 :chunk-seqs (:chunk-seqs parsed)
                                 :length (:length resp)
                                 :sha256 (:sha256 resp)
                                 :raw-etag (:raw-etag resp)}))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc parsed :key key :node node :sha256 (:sha256 resp)))))
            (catch Throwable e
              (if (= :not-found (:class (ex/classify-error e)))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value {:key key :node node :found? false})
                (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime)))))))))

  (teardown! [_ _test])
  (close! [_ _test] (ex/close-client! conn)))

(def ^:private mixed-model-fs
  #{:mixed-create :mixed-append :mixed-rename :mixed-cond-delete
    :mixed-read :mixed-final-read})

(defn express-mixed-checker
  "Independent checker for `JEP-06` (`:express-mixed`) verifying:
    1. Zero secret leaks and zero cross-generation contaminated payloads.
    2. Dual-key stable-object-identity Knossos linearizability across create,
       append, rename, conditional delete, recreate, and reads (including 0-or-1
       `:info` dropped responses).
    3. Stale-generation operations NEVER mutate a newer generation of the same key.
    4. Failed conditional deletes NEVER mutate or delete object state.
    5. Terminal states on both fixed keys are rereadable and identical across all nodes."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [hist (ensure-history history)
            leak-errs (secret-leak-errors hist)
            corrupt-errs
            (vec (for [op hist
                       :when (and (= :ok (:type op))
                                  (or (rcheck/corrupt-payload? (:value op))
                                      (false? (get-in op [:value :ok?]))))]
                   {:type (if (= :cross-generation-mutation (get-in op [:value :reason]))
                            :stale-generation-mutation
                            :mixed-payload-corruption)
                    :index (:index op) :value (:value op)}))
            knossos-hist (->> hist
                              (filter #(and (not= :nemesis (:process %))
                                            (contains? mixed-model-fs (:f %))))
                              vec)
            time-limit-ms (long (or (:knossos-time-limit-ms test) 15000))
            knossos-res (if (and (seq knossos-hist) (empty? corrupt-errs))
                          (analyze-knossos (express-mixed-model) knossos-hist time-limit-ms)
                          {:valid? (if (seq corrupt-errs) false :unknown) :analyzer :wgl})
            knossos-errs (when (false? (:valid? knossos-res))
                           (let [failed-del? (some #(and (= :fail (:type %))
                                                         (= :mixed-cond-delete (:f %)))
                                                   hist)]
                             [{:type :mixed-linearizability-violation
                               :possible-failed-delete-mutation? (boolean failed-del?)
                               :op (:op knossos-res)
                               :last-op (:last-op knossos-res)}]))
            all-final-reads (paired-ops-by-f hist #{:mixed-final-read})
            final-probe-errs (failed-final-probe-errors all-final-reads)
            final-reads (filterv #(= :ok (:type %)) all-final-reads)
            final-div-errs
            (for [[k ops] (group-by #(get-in % [:value :key])
                                    (remove #(rcheck/corrupt-payload? (:value %)) final-reads))
                  :let [obs (set (map #(select-keys (:value %) [:found? :object-id :chunk-seqs :length :sha256]) ops))]
                  :when (> (count obs) 1)]
              {:type :cross-node-mixed-divergence :key k :observations (vec obs)})
            ok-creates (count (filter #(and (= :ok (:type %)) (= :mixed-create (:f %))) hist))
            ok-reads (count (filter #(and (= :ok (:type %)) (#{:mixed-read :mixed-final-read} (:f %))) hist))
            errors (vec (concat leak-errs corrupt-errs knossos-errs final-probe-errs final-div-errs))
            has-coverage? (and (pos? ok-creates) (pos? ok-reads) (pos? (count final-reads)))]
        {:valid? (cond
                   (seq errors) false
                   (not has-coverage?) :unknown
                   (not (true? (:valid? knossos-res))) (:valid? knossos-res)
                   :else true)
         :ok-creates ok-creates
         :ok-reads ok-reads
         :ok-final-reads (count final-reads)
         :linearizable knossos-res
         :errors errors}))))

(defn express-mixed-workload
  "JEP-06 (`:express-mixed`): alternating create, append, rename, conditional
  delete (matching & mismatching), and recreate across two fixed keys."
  [opts]
  (let [zone-id (express-zone-id opts)
        bucket (express-bucket-name opts zone-id)
        state (atom {:live {}})
        oid-seq (atom 0)
        tok-seq (atom 0)
        create-gen (fn [_ _]
                     {:type :invoke :f :mixed-create
                      :value {:key (rand-nth [mixed-key-1 mixed-key-2])
                              :object-id (str "oid-" (swap! oid-seq inc))
                              :if-none-match "*"}})
        append-gen (fn [_ _]
                     {:type :invoke :f :mixed-append
                      :value {:key (rand-nth [mixed-key-1 mixed-key-2])}})
        rename-gen (fn [_ _]
                     (let [[s d] (rand-nth [[mixed-key-1 mixed-key-2] [mixed-key-2 mixed-key-1]])]
                       {:type :invoke :f :mixed-rename
                        :value {:src s :dst d :client-token (str "mtok-" (swap! tok-seq inc))}}))
        cond-del-gen (fn [_ _]
                       {:type :invoke :f :mixed-cond-delete
                        :value {:key (rand-nth [mixed-key-1 mixed-key-2])
                                :mismatch-size? (zero? (rand-int 2))}})
        read-gen (fn [_ _]
                   {:type :invoke :f :mixed-read
                    :value {:key (rand-nth [mixed-key-1 mixed-key-2])}})]
    {:client (ExpressMixedClient. nil bucket zone-id nil state mixed-key-1 mixed-key-2)
     :db-env (express-db-env opts)
     :warmup-generator (gen/once {:type :invoke :f :mixed-create
                                  :value {:key mixed-key-1 :object-id "oid-0" :if-none-match "*"}})
     :generator (gen/mix [create-gen append-gen append-gen rename-gen cond-del-gen read-gen])
     :final-generator (gen/phases
                       (gen/each-node (gen/once {:type :invoke :f :mixed-final-read :value {:key mixed-key-1}}))
                       (gen/each-node (gen/once {:type :invoke :f :mixed-final-read :value {:key mixed-key-2}})))
     :checker (express-mixed-checker)}))

;; ===========================================================================
;; Registry of All 6 Mandatory S3 Express Jepsen Workloads (JEP-01..JEP-06)
;; ===========================================================================

(def express-workloads
  "All 6 S3 Express One Zone Jepsen workloads (`JEP-01..JEP-06`)."
  {:express-append         express-append-workload
   :express-rename         express-rename-workload
   :express-session-expiry express-session-expiry-workload
   :express-zone           express-zone-workload
   :express-rolling        express-rolling-workload
   :express-mixed          express-mixed-workload})
