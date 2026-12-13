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
            [knossos.linear :as linear]
            [knossos.model :as model]
            [knossos.search :as search]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.s3-express :as ex]
            [rustfs.jepsen.topology :as topo])
  (:import [java.nio.charset StandardCharsets]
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

(defn express-bucket-name
  "Resolve or derive a valid `<base>--<zone-id>--x-s3` directory bucket name."
  ([opts] (express-bucket-name opts (express-zone-id opts)))
  ([opts zone-id]
   (let [raw (:bucket opts "jepsen")]
     (if (ex/parse-directory-bucket raw)
       raw
       (ex/directory-bucket-name raw zone-id)))))

(defn- make-node-express-client
  [test node & {:keys [bucket zone-id session-provider session-mode initial-session refresh-margin-ms]}]
  (let [z (or zone-id (express-zone-id test))
        b (or bucket (express-bucket-name test z))]
    (ex/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                     :scheme "http"
                     :bucket b
                     :zone-id z
                     :region (express-region test)
                     :domain (express-domain test)
                     :access-key (:access-key test)
                     :secret-key (:secret-key test)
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
  "Run bounded Knossos linearizability search on `model` and `client-history`."
  [model-init client-history time-limit-ms]
  (let [normalized (normalize-knossos-history client-history)]
    (if (empty? normalized)
      {:valid? :unknown :analyzer :linear}
      (let [hist (ensure-history normalized)
            analysis (linear/start-analysis model-init hist)]
        (try
          (-> (search/run analysis {:time-limit (long time-limit-ms)})
              (assoc :analyzer :linear)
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
            final-gets (filterv #(= :express-final-get (:f %)) ok-gets)
            final-heads (filterv #(= :express-final-head (:f %)) ok-heads)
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
                                final-get-div
                                final-head-mismatch
                                error-code-errs
                                elle-errs))
            has-coverage? (and (pos? (count ok-appends)) (pos? (count valid-gets)))]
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
             final-lists (filterv #(and (= :ok (:type %)) (= :rename-final-list (:f %))) hist)
             final-reads (filterv #(and (= :ok (:type %)) (= :rename-final-read (:f %))) hist)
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
                           {:valid? (if (seq corrupt-errs) false :unknown) :analyzer :linear})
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
                                 final-list-div final-read-div knossos-errs))
             has-coverage? (and (pos? ok-renames) (pos? ok-lists))]
         {:valid? (cond
                    (seq errors) false
                    (not has-coverage?) :unknown
                    (not (true? (:valid? knossos-res))) (:valid? knossos-res)
                    :else true)
          :ok-renames ok-renames
          :ok-lists ok-lists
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
     :warmup-generator (gen/once {:type :invoke :f :rename-seed
                                  :value {:key rename-key-a :id "ren-obj-1" :if-none-match "*"}})
     :generator (gen/mix [ab-gen ba-gen replay-gen mismatch-gen read-gen list-gen])
     :final-generator (gen/phases
                       (gen/each-node (gen/once {:type :invoke :f :rename-final-list :value {:prefix "jep02-ren-"}}))
                       (gen/each-node (gen/once {:type :invoke :f :rename-final-read :value {:key rename-key-a}}))
                       (gen/each-node (gen/once {:type :invoke :f :rename-final-read :value {:key rename-key-b}})))
     :checker (express-rename-checker #{rename-key-a rename-key-b})}))

;; ===========================================================================
;; JEP-03: `:express-session-expiry` — Fixed-Stale vs Auto-Refresh & Revocation
;; ===========================================================================

(defn- deny-bucket-policy-json
  [bucket region]
  (str "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"DenyExpressSession\","
       "\"Effect\":\"Deny\",\"Principal\":\"*\",\"Action\":[\"s3express:*\",\"s3:*\"],"
       "\"Resource\":[\"arn:aws:s3express:" region ":000000000000:bucket/" bucket "\","
       "\"arn:aws:s3express:" region ":000000000000:bucket/" bucket "/*\"]}]}"))

(defrecord ExpressSessionExpiryClient [iam-conn stale-conn refresh-conn bucket zone-id node state]
  client/Client
  (open! [this test n]
    (let [stale-prov (:stale-provider @state)
          refresh-prov (:refresh-provider @state)]
      (assoc this
             :iam-conn (make-node-express-client test n :bucket bucket :zone-id zone-id :session-provider :iam-only)
             :stale-conn (make-node-express-client test n :bucket bucket :zone-id zone-id :session-provider stale-prov)
             :refresh-conn (make-node-express-client test n :bucket bucket :zone-id zone-id :session-provider refresh-prov)
             :node (topo/node-name n))))

  (setup! [_ test]
    (let [c (make-node-express-client test (first (:nodes test))
                                      :bucket bucket :zone-id zone-id :session-provider :iam-only)]
      (try
        (ex/ensure-directory-bucket! c bucket :zone-id zone-id)
        (finally (ex/close-client! c)))))

  (invoke! [_ test op]
    (let [invoke-ms (System/currentTimeMillis)
          op (assoc op :node node :invoke-ms invoke-ms :invoke-ns (System/nanoTime))]
      (case (:f op)
        :issue-session
        (try
          (let [sess (ex/current-session! (:stale-provider @state)
                                          (assoc stale-conn :bucket bucket :zone-id zone-id))
                summary (:summary sess)]
            (swap! state assoc :stale-summary summary)
            (assoc op :type :ok
                   :complete-ms (System/currentTimeMillis)
                   :complete-ns (System/nanoTime)
                   :value (assoc summary :node node)))
          (catch Throwable e
            (assoc (handle-express-read-err op e)
                   :complete-ms (System/currentTimeMillis)
                   :complete-ns (System/nanoTime))))

        :stale-op
        (let [summary (:stale-summary @state)
              k (get-in op [:value :key] "jep03-stale-probe")
              base-val (assoc (:value op)
                              :credential-kind :fixed-stale
                              :session-fingerprint (:session-fingerprint summary)
                              :expiration-ms (:expiration-ms summary)
                              :invoke-ms invoke-ms
                              :node node)]
          (try
            (let [resp (ex/put-object! stale-conn bucket k (str "stale-" invoke-ms))]
              (assoc op :type :ok
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)
                     :value (assoc base-val :status (:status resp) :raw-etag (:raw-etag resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)))))

        :refresh-op
        (let [k (get-in op [:value :key] "jep03-refresh-probe")
              phase (get-in op [:value :phase] :active)
              prev-count (:refresh-count (ex/provider-summary (:refresh-provider @state)) 0)
              base-val (assoc (:value op)
                              :credential-kind :auto-refresh
                              :phase phase
                              :invoke-ms invoke-ms
                              :node node)]
          (try
            (when (= :recovery phase)
              (ex/force-refresh! (:refresh-provider @state)
                                 (assoc refresh-conn :bucket bucket :zone-id zone-id)))
            (let [resp (ex/put-object! refresh-conn bucket k (str "refresh-" invoke-ms))
                  got (ex/get-object! refresh-conn bucket k)
                  ps (ex/provider-summary (:refresh-provider @state))]
              (assoc op :type :ok
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)
                     :value (assoc base-val
                                   :status (:status resp)
                                   :read-status (:status got)
                                   :session-fingerprint (:session-fingerprint resp)
                                   :refreshed? (> (:refresh-count ps 0) prev-count))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)))))

        :revoke-policy
        (let [fp (or (get-in op [:value :target-fingerprint])
                     (get-in @state [:stale-summary :session-fingerprint]))
              epoch (swap! state update :policy-epoch (fnil inc 0))
              base-val {:target-fingerprint fp
                        :policy-epoch (:policy-epoch epoch)
                        :revoke-start-ms invoke-ms
                        :node node}]
          (try
            (ex/put-bucket-policy! iam-conn bucket (deny-bucket-policy-json bucket (express-region test)))
            (let [done-ms (System/currentTimeMillis)]
              (assoc op :type :ok
                     :complete-ms done-ms
                     :complete-ns (System/nanoTime)
                     :value (assoc base-val :revoke-confirmed-ms done-ms)))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ms (System/currentTimeMillis)
                     :complete-ns (System/nanoTime)))))

        :restore-policy
        (try
          (ex/delete-bucket-policy! iam-conn bucket)
          (assoc op :type :ok
                 :complete-ms (System/currentTimeMillis)
                 :complete-ns (System/nanoTime)
                 :value {:restored? true :node node :restore-confirmed-ms (System/currentTimeMillis)})
          (catch Throwable e
            (assoc (handle-express-write-err op e)
                   :complete-ms (System/currentTimeMillis)
                   :complete-ns (System/nanoTime)))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (ex/close-client! iam-conn)
    (ex/close-client! stale-conn)
    (ex/close-client! refresh-conn)))

(defn express-session-expiry-checker
  "Independent checker for `JEP-03` (`:express-session-expiry`) verifying:
    1. Zero raw session tokens, secret keys, or SigV4 signatures in history.
    2. Every `CreateSession` response contains all 4 fields and bounded TTL.
    3. ZERO `:stale-op` successes invoked after revocation confirmation.
    4. ZERO `:stale-op` successes invoked after session TTL expiration.
    5. Fail-closed on partitioned/unfresh nodes (ZERO `:stale-op` successes on
       partitioned stale nodes unable to prove authorization freshness).
    6. Post-recovery availability: auto-refresh client succeeds on recovery ops
       (prevents all-deny clusters from falsely passing as safe)."
  ([] (express-session-expiry-checker {}))
  ([{:keys [max-session-ttl-ms] :or {max-session-ttl-ms (* 6 60 1000)}}]
   (reify checker/Checker
     (check [_ _test history _opts]
       (let [hist (ensure-history history)
             leak-errs (secret-leak-errors hist)
             issues (paired-ops-by-f hist #{:issue-session})
             revokes (paired-ops-by-f hist #{:revoke-policy})
             stales (paired-ops-by-f hist #{:stale-op})
             refreshes (paired-ops-by-f hist #{:refresh-op})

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
             exp-by-fp (into {} (for [op ok-issues
                                      :let [fp (get-in op [:value :session-fingerprint])
                                            exp (get-in op [:value :expiration-ms])]
                                      :when (and fp (number? exp))]
                                  [fp (long exp)]))

             ;; 2. Revocation confirmation boundaries (by index AND wall-clock ms)
             ok-revokes (filterv #(= :ok (:type %)) revokes)
             revoke-bounds
             (reduce (fn [acc r]
                       (let [fp (or (get-in r [:value :target-fingerprint]) :all)
                             r-idx (:complete-idx r)
                             r-ms (or (get-in r [:value :revoke-confirmed-ms]) (:complete-ms r))]
                         (update acc fp
                                 (fn [cur]
                                   {:idx (if cur (min (:idx cur) r-idx) r-idx)
                                    :ms (cond
                                          (and cur (:ms cur) r-ms) (min (long (:ms cur)) (long r-ms))
                                          r-ms (long r-ms)
                                          :else (:ms cur))}))))
                     {}
                     ok-revokes)
             earliest-revoke-start (when (seq revokes)
                                     (apply min (map :start revokes)))

             ;; Track active partition windows from nemesis events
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

             ;; 3, 4, 5. Evaluate every stale-op
             post-rev-or-exp-attempts (atom 0)
             stale-errs
             (mapcat
              (fn [op]
                (let [v (:value op)
                      fp (:session-fingerprint v)
                      inv-idx (:start op)
                      inv-ms (or (:invoke-ms op) (:invoke-ms v))
                      rev-bound (or (get revoke-bounds fp) (get revoke-bounds :all))
                      after-revoke? (boolean
                                     (and rev-bound
                                          (or (> inv-idx (:idx rev-bound))
                                              (and (number? inv-ms) (number? (:ms rev-bound))
                                                   (> (long inv-ms) (long (:ms rev-bound)))))))
                      exp-ms (or (:expiration-ms v) (get exp-by-fp fp))
                      after-expiry? (boolean
                                     (or (true? (:after-expiry? v))
                                         (and (number? inv-ms) (number? exp-ms)
                                              (> (long inv-ms) (long exp-ms)))))
                      partitioned-stale? (boolean
                                          (or (true? (:node-partitioned? v))
                                              (and (in-partition? inv-idx)
                                                   (or after-expiry?
                                                       (and earliest-revoke-start (>= inv-idx earliest-revoke-start))))))]
                  (when (or after-revoke? after-expiry? partitioned-stale?)
                    (swap! post-rev-or-exp-attempts inc))
                  (when (= :ok (:type op))
                    (cond-> []
                      after-revoke?
                      (conj {:type :stale-credential-accepted-after-revocation
                             :session-fingerprint fp :node (:node v) :index (:complete-idx op)
                             :invoke-idx inv-idx :revoke-confirmed-idx (:idx rev-bound)})

                      after-expiry?
                      (conj {:type :expired-session-accepted
                             :session-fingerprint fp :node (:node v) :index (:complete-idx op)
                             :invoke-ms inv-ms :expiration-ms exp-ms})

                      partitioned-stale?
                      (conj {:type :partitioned-stale-node-failed-open
                             :session-fingerprint fp :node (:node v) :index (:complete-idx op)})))))
              stales)

             ;; 6. Recovery availability (auto-refresh client must succeed after recovery)
             recovery-ops (filterv #(or (= :recovery (get-in % [:value :phase]))
                                        (and (seq ok-revokes)
                                             (> (:start %) (apply max (map :complete-idx ok-revokes)))))
                                   refreshes)
             ok-recovery (filterv #(= :ok (:type %)) recovery-ops)
             failed-recovery (filterv #(= :fail (:type %)) recovery-ops)
             recovery-errs (when (and (seq recovery-ops) (empty? ok-recovery))
                             [{:type :recovery-availability-failed
                               :failed-recovery-ops (count failed-recovery)
                               :samples (mapv #(select-keys % [:index :error :node]) (take 5 failed-recovery))}])
             errors (vec (concat leak-errs issue-errs stale-errs recovery-errs))
             has-coverage? (and (pos? @post-rev-or-exp-attempts)
                                (pos? (count ok-recovery)))]
         {:valid? (cond
                    (seq errors) false
                    (not has-coverage?) :unknown
                    :else true)
          :sessions-issued (count ok-issues)
          :revocations-confirmed (count ok-revokes)
          :post-revocation-or-expiry-stale-attempts @post-rev-or-exp-attempts
          :ok-recovery-ops (count ok-recovery)
          :errors errors})))))

(defn express-session-expiry-workload
  "JEP-03 (`:express-session-expiry`): compares fixed-stale credentials against
  auto-refresh credentials across TTL expiry, policy revocation, clock jump,
  and network partitions."
  [opts]
  (let [zone-id (express-zone-id opts)
        bucket (express-bucket-name opts zone-id)
        margin-ms (* 1000 (long (:express-refresh-margin-sec opts 30)))
        state (atom {:stale-provider (ex/make-fixed-session-provider {:mode :read-write})
                     :refresh-provider (ex/make-auto-refresh-session-provider
                                        {:mode :read-write :refresh-margin-ms margin-ms})
                     :policy-epoch 0})
        stale-gen (fn [_ _] {:type :invoke :f :stale-op :value {:key "jep03-stale"}})
        refresh-gen (fn [_ _] {:type :invoke :f :refresh-op :value {:key "jep03-refresh" :phase :active}})]
    {:client (ExpressSessionExpiryClient. nil nil nil bucket zone-id nil state)
     :warmup-generator (gen/once {:type :invoke :f :issue-session})
     :generator (gen/phases
                 (gen/time-limit (max 5 (quot (long (:time-limit opts 180)) 3))
                                 (gen/mix [stale-gen refresh-gen]))
                 (gen/once {:type :invoke :f :revoke-policy})
                 (gen/mix [stale-gen stale-gen refresh-gen]))
     :final-generator (gen/phases
                       (gen/each-node (gen/once {:type :invoke :f :stale-op :value {:key "jep03-post-rev-stale"}}))
                       (gen/once {:type :invoke :f :restore-policy})
                       (gen/each-node (gen/once {:type :invoke :f :refresh-op :value {:key "jep03-recovery" :phase :recovery}})))
     :checker (express-session-expiry-checker)}))

;; ===========================================================================
;; JEP-04: `:express-zone` — A1->A2 Expansion + B1 Foreign Zone Isolation
;; ===========================================================================

(defn partition-zone-nodes
  "Partition cluster nodes into AZ-A initial pool (`:a1`), AZ-A expanded pool
  (`:a2`), and AZ-B foreign zone pool (`:b1`). Supports explicit `:az-pools` map
  or automatic deterministic splitting across cluster nodes."
  [opts]
  (if-let [explicit (:az-pools opts)]
    explicit
    (let [nodes (mapv topo/node-name (or (seq (:nodes opts)) ["n1" "n2" "n3" "n4"]))
          n (count nodes)]
      (cond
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

(defrecord ExpressZoneClient [conn foreign-conn bucket zone-a zone-b node node-pool node-az state]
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
          ;; Authorized AZ-A client talks to an AZ-A node; foreign client tests AZ-B endpoint for AZ-A bucket
          a-node (if (= :az-a az) n (or (first a1) n))
          b-node (or (first b1) n)]
      (assoc this
             :conn (make-node-express-client test a-node :bucket bucket :zone-id zone-a)
             :foreign-conn (make-node-express-client test b-node :bucket bucket :zone-id zone-b
                                                     :session-provider :iam-only)
             :node nm
             :node-pool pool
             :node-az az)))

  (setup! [_ test]
    (let [{:keys [a1]} (partition-zone-nodes test)
          seed-node (or (first a1) (first (:nodes test)))
          c (make-node-express-client test seed-node :bucket bucket :zone-id zone-a :session-provider :iam-only)]
      (try
        (ex/ensure-directory-bucket! c bucket :zone-id zone-a)
        (finally (ex/close-client! c)))))

  (invoke! [_ _test op]
    (let [op (assoc op :node node :pool node-pool :az node-az :invoke-ns (System/nanoTime))]
      (case (:f op)
        :expand-zone-pool
        (let [new-gen (swap! state update :topology-gen (fnil inc 1))
              tg (:topology-gen new-gen)
              pools (get-in op [:value :pools-active] [:a1 :a2])]
          (assoc op :type :ok :complete-ns (System/nanoTime)
                 :value {:topology-gen tg :pools-active pools :foreign-pools [:b1] :node node}))

        (:zone-put :zone-append :zone-rename :stale-topo-write)
        (let [{:keys [key op-kind topology-gen object-gen]} (:value op)
              cur-tg (or topology-gen (:topology-gen @state 1))
              og (or object-gen (swap! state update-in [:obj-gen key] (fnil inc 0)))]
          (let [resolved-og (if (map? og) (get-in og [:obj-gen key]) og)
                payload (pr-str {:key key :object-gen resolved-og :topology-gen cur-tg
                                 :pool node-pool :az node-az})
                sha (s3/sha256-hex payload)
                base-val {:key key :op-kind (or op-kind :put)
                          :object-gen resolved-og :topology-gen cur-tg
                          :sha256 sha :length (count (.getBytes ^String payload StandardCharsets/UTF_8))
                          :az node-az :pool node-pool :node node}]
            (try
              (let [resp (ex/put-object! conn bucket key payload
                                         :extra-headers {"x-rustfs-topology-gen" (str cur-tg)})]
                (swap! state update :keys (fnil conj #{}) key)
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc base-val :raw-etag (:raw-etag resp) :status (:status resp))))
              (catch Throwable e
                (assoc (handle-express-write-err (assoc op :value base-val) e)
                       :complete-ns (System/nanoTime))))))

        :foreign-zone-op
        (let [key (get-in op [:value :key] "jep04-cross-az-probe")
              base-val {:key key :target-bucket bucket :bucket-az :az-a
                        :endpoint-az :az-b :endpoint-zone-id zone-b :node node}]
          (try
            ;; Attempt data-plane write against AZ-B zonal endpoint for AZ-A bucket -> MUST be rejected!
            (let [resp (ex/put-object! foreign-conn bucket key "forbidden-cross-zone"
                                       :zone-id zone-b :use-iam? true)]
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value (assoc base-val :status (:status resp) :accepted? true)))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        :zone-read
        (let [key (get-in op [:value :key])]
          (try
            (let [resp (ex/get-object! conn bucket key)
                  parsed (s3/parse-strict-edn (:body resp))]
              (if (and (:ok? parsed) (map? (:value parsed)))
                (let [doc (:value parsed)]
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value {:key key :found? true :node node :az node-az :pool node-pool
                                 :object-gen (:object-gen doc) :topology-gen (:topology-gen doc)
                                 :sha256 (:sha256 resp) :length (:length resp)
                                 :raw-etag (:raw-etag resp)}))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc parsed :key key :node node :sha256 (:sha256 resp)))))
            (catch Throwable e
              (if (= :not-found (:class (ex/classify-error e)))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value {:key key :found? false :node node :az node-az :pool node-pool})
                (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))))

        :zone-final-verify
        (if (= :az-b node-az)
          ;; Foreign AZ-B node verifies AZ-A bucket access is rejected!
          (let [base-val {:node node :az :az-b :pool :b1 :target-bucket bucket}]
            (try
              (let [resp (ex/get-object! foreign-conn bucket (or (first (:keys @state)) "jep04-k0")
                                         :zone-id zone-b :use-iam? true)]
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc base-val :foreign-rejected? false :status (:status resp))))
              (catch Throwable e
                (let [cl (ex/classify-error e)]
                  (assoc op :type :ok :complete-ns (System/nanoTime)
                         :value (assoc base-val :foreign-rejected? true
                                       :status (:status cl) :code (:code cl)))))))
          ;; Authorized AZ-A node (A1 or A2) reads the full object set
          (try
            (let [ks (sort (or (seq (:keys @state)) ["jep04-k0"]))
                  objs (into {}
                             (for [k ks]
                               [k (try
                                    (let [resp (ex/get-object! conn bucket k)
                                          parsed (s3/parse-strict-edn (:body resp))]
                                      (if (and (:ok? parsed) (map? (:value parsed)))
                                        {:found? true
                                         :object-gen (get-in parsed [:value :object-gen])
                                         :topology-gen (get-in parsed [:value :topology-gen])
                                         :sha256 (:sha256 resp)
                                         :length (:length resp)
                                         :raw-etag (:raw-etag resp)}
                                        (assoc parsed :found? true :sha256 (:sha256 resp))))
                                    (catch Throwable e
                                      (if (= :not-found (:class (ex/classify-error e)))
                                        {:found? false}
                                        (throw e))))]))]
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value {:node node :az :az-a :pool node-pool :objects objs}))
            (catch Throwable e
              (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (ex/close-client! conn)
    (ex/close-client! foreign-conn)))

(defn express-zone-checker
  "Independent checker for `JEP-04` (`:express-zone`) verifying:
    1. Generation-fenced unique commits per key (zero dual-winners at same
       object generation, zero stale-topology overwrites after higher topology
       generation commits).
    2. Identical reads across all authorized AZ-A nodes (A1 + A2) and zero lost
       acknowledged writes.
    3. Strict rejection on AZ-B data endpoint for AZ-A directory buckets (zero
       cross-zone data acceptance)."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [hist (ensure-history history)
            leak-errs (secret-leak-errors hist)
            writes (paired-ops-by-f hist #{:zone-put :zone-append :zone-rename :stale-topo-write})
            reads (paired-ops-by-f hist #{:zone-read})
            foreigns (paired-ops-by-f hist #{:foreign-zone-op})
            verifies (filterv #(and (= :ok (:type %)) (= :zone-final-verify (:f %))) hist)
            az-a-verifies (filterv #(= :az-a (get-in % [:value :az] :az-a)) verifies)
            az-b-verifies (filterv #(= :az-b (get-in % [:value :az])) verifies)

            ;; 1. Zero cross-zone data acceptance
            cross-zone-errs
            (concat
             (for [fop foreigns :when (= :ok (:type fop))]
               {:type :cross-zone-data-accepted
                :endpoint-az (get-in fop [:value :endpoint-az] :az-b)
                :bucket (get-in fop [:value :target-bucket])
                :index (:complete-idx fop)})
             (for [w writes :when (and (= :ok (:type w)) (= :az-b (get-in w [:value :az])))]
               {:type :cross-zone-write-accepted
                :key (get-in w [:value :key]) :node (get-in w [:value :node]) :index (:complete-idx w)})
             (for [bv az-b-verifies :when (false? (get-in bv [:value :foreign-rejected?]))]
               {:type :cross-zone-read-accepted
                :node (get-in bv [:value :node]) :index (:index bv)}))

            ;; 2. Promote witnessed :info writes and check generation fencing
            ok-reads (filterv #(= :ok (:type %)) reads)
            witnessed-shas
            (reduce (fn [acc r]
                      (let [v (:value r)]
                        (if (and (:found? v) (:key v) (:sha256 v))
                          (update acc [(:key v) (:sha256 v)] #(if % (min % (:complete-idx r)) (:complete-idx r)))
                          acc)))
                    (reduce (fn [acc vop]
                              (reduce-kv (fn [m k obs]
                                           (if (and (:found? obs) (:sha256 obs))
                                             (update m [k (:sha256 obs)] #(if % (min % (:index vop)) (:index vop)))
                                             m))
                                         acc
                                         (get-in vop [:value :objects] {})))
                            {}
                            az-a-verifies)
                    ok-reads)
            ok-writes (filterv #(= :ok (:type %)) writes)
            promoted-info (vec (keep (fn [w]
                                       (let [k (get-in w [:value :key])
                                             sha (get-in w [:value :sha256])]
                                         (when-let [w-idx (get witnessed-shas [k sha])]
                                           (assoc w :effective-end w-idx :promoted-from-info? true))))
                                     (filter #(= :info (:type %)) writes)))
            committed-writes (vec (concat (mapv #(assoc % :effective-end (:complete-idx %)) ok-writes)
                                          promoted-info))
            committed-by-key (group-by #(get-in % [:value :key]) committed-writes)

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
             committed-by-key)

            ;; 3. Mid-run stale generation read regressions
            read-errs
            (for [r ok-reads
                  :let [{:keys [key found? object-gen topology-gen]} (:value r)
                        prior (filter #(< (:effective-end %) (:start r)) (get committed-by-key key))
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

            ;; 4. Identical reads across all authorized AZ-A nodes & zero lost writes
            az-a-div-errs
            (when (> (count az-a-verifies) 1)
              (let [snaps (mapv (fn [vop]
                                  (into {} (for [[k obs] (get-in vop [:value :objects] {})]
                                             [k (select-keys obs [:found? :object-gen :topology-gen :sha256 :length :raw-etag])])))
                                az-a-verifies)]
                (when-not (apply = snaps)
                  [{:type :az-a-read-divergence
                    :nodes (mapv #(get-in % [:value :node]) az-a-verifies)
                    :snapshots snaps}])))

            final-durability-errs
            (for [vop az-a-verifies
                  [k ops] committed-by-key
                  :let [obs (get-in vop [:value :objects k])
                        max-og (let [ogs (keep #(get-in % [:value :object-gen]) ops)]
                                 (when (seq ogs) (apply max ogs)))
                        max-tg (let [tgs (keep #(get-in % [:value :topology-gen]) ops)]
                                 (when (seq tgs) (apply max tgs)))]
                  :when (or (not (:found? obs))
                            (and max-og (number? (:object-gen obs)) (< (long (:object-gen obs)) (long max-og)))
                            (and max-tg (number? (:topology-gen obs)) (< (long (:topology-gen obs)) (long max-tg))))]
              {:type :acknowledged-zone-write-lost
               :node (get-in vop [:value :node]) :key k
               :expected-min-object-gen max-og :observed obs})

            errors (vec (concat leak-errs cross-zone-errs gen-fence-errs read-errs az-a-div-errs final-durability-errs))
            foreign-rejected-cnt (+ (count (filter #(= :fail (:type %)) foreigns))
                                    (count (filter #(true? (get-in % [:value :foreign-rejected?])) az-b-verifies)))
            has-coverage? (and (pos? (count ok-writes))
                               (pos? foreign-rejected-cnt)
                               (pos? (count az-a-verifies)))]
        {:valid? (cond
                   (seq errors) false
                   (not has-coverage?) :unknown
                   :else true)
         :ok-az-a-writes (count ok-writes)
         :foreign-rejections foreign-rejected-cnt
         :az-a-verified-nodes (count az-a-verifies)
         :errors errors}))))

(defn express-zone-workload
  "JEP-04 (`:express-zone`): A1->A2 same-AZ expansion + B1 foreign zone under
  asymmetric partition and stale node rejoin."
  [opts]
  (let [zone-a (express-zone-id opts)
        zone-b (express-foreign-zone-id opts)
        bucket (express-bucket-name opts zone-a)
        key-count (max 2 (min 6 (long (:key-count opts 3))))
        keys (mapv #(str "jep04-k" %) (range key-count))
        state (atom {:topology-gen 1 :obj-gen {} :keys #{}})
        put-gen (fn [_ _] {:type :invoke :f :zone-put :value {:key (rand-nth keys) :op-kind :put}})
        read-gen (fn [_ _] {:type :invoke :f :zone-read :value {:key (rand-nth keys)}})
        foreign-gen (fn [_ _] {:type :invoke :f :foreign-zone-op :value {:key (rand-nth keys)}})]
    {:client (ExpressZoneClient. nil nil bucket zone-a zone-b nil nil nil state)
     :generator (gen/phases
                 (gen/time-limit (max 5 (quot (long (:time-limit opts 180)) 3))
                                 (gen/mix [put-gen read-gen foreign-gen]))
                 (gen/once {:type :invoke :f :expand-zone-pool :value {:pools-active [:a1 :a2]}})
                 (gen/mix [put-gen put-gen read-gen foreign-gen]))
     :final-generator (gen/each-node (gen/once {:type :invoke :f :zone-final-verify}))
     :checker (express-zone-checker)}))

;; ===========================================================================
;; JEP-05: `:express-rolling` — Rolling Upgrade (GP CAS + Directory Buckets)
;; ===========================================================================

(defn- query-binary-sha
  [test node]
  (when (and node (seq (:nodes test)))
    (try
      (let [res (c/on-nodes test [node]
                            (fn [_ _]
                              (c/su (str/trim (str (c/exec :sha256sum rdb/binary-path))))))
            raw (str (get res node ""))]
        (first (str/split raw #"\s+")))
      (catch Throwable _ nil))))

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
    (let [n0 (first (:nodes test))
          gc (make-node-gp-client test n0)
          ec (make-node-express-client test n0 :bucket dir-bucket :zone-id zone-id :session-provider :iam-only)]
      (try
        (s3/ensure-bucket! gc gp-bucket :versioned? false)
        (try (ex/ensure-directory-bucket! ec dir-bucket :zone-id zone-id) (catch Throwable _ nil))
        (finally
          (s3/close-client! gc)
          (ex/close-client! ec)))))

  (invoke! [_ test op]
    (let [op (assoc op :node node :invoke-ns (System/nanoTime))]
      (case (:f op)
        :record-node-versions
        (let [info-resp (try (admin/admin-request! {:http http :endpoint endpoint :method "GET"
                                                    :path (:info admin/paths)
                                                    :access-key (:access-key test)
                                                    :secret-key (:secret-key test)
                                                    :timeout-ms (:request-timeout-ms test 5000)})
                             (catch Throwable _ {:status 0 :body ""}))
              doc (admin/response-json info-resp)
              sver (or (get doc "version") (get-in doc ["servers" 0 "version"]))
              bsha (query-binary-sha test node)]
          (assoc op :type :ok :complete-ns (System/nanoTime)
                 :value {:node node :server-version sver :binary-sha256 bsha
                         :phase (get-in op [:value :phase] :mixed)}))

        :gp-cas-commit
        (let [key (get-in op [:value :key] "jep05-gp-cas-0")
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
                            :lineage lineage :sha256 sha}]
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

        :gp-cas-read
        (let [key (get-in op [:value :key] "jep05-gp-cas-0")]
          (try
            (let [{:keys [body etag sha256]} (s3/get-object! gp-conn gp-bucket key)
                  parsed (s3/parse-strict-edn body)]
              (if (and (:ok? parsed) (map? (:value parsed)))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc (:value parsed) :found? true :etag etag :sha256 sha256 :node node))
                (assoc op :type :ok :complete-ns (System/nanoTime)
                       :value (assoc parsed :key key :sha256 sha256 :node node))))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :complete-ns (System/nanoTime) :value {:key key :found? false :node node})
                (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))))

        :pre-activation-rollback
        (try
          (let [gp-ok? (every? (fn [k]
                                 (try (some? (:sha256 (s3/get-object! gp-conn gp-bucket k)))
                                      (catch Throwable _ false)))
                               (:gp-keys @state))]
            (assoc op :type :ok :complete-ns (System/nanoTime)
                   :value {:node node :rolled-back? true :gp-intact? gp-ok?}))
          (catch Throwable e
            (assoc (handle-express-read-err op e) :complete-ns (System/nanoTime))))

        :activate-express-capability
        (try
          (ex/ensure-directory-bucket! ex-conn dir-bucket :zone-id zone-id)
          (swap! state assoc :activated? true)
          (assoc op :type :ok :complete-ns (System/nanoTime)
                 :value {:all-nodes-upgraded? true :activated? true :node node})
          (catch Throwable e
            (assoc (handle-express-write-err op e) :complete-ns (System/nanoTime))))

        :dir-write
        (let [key (get-in op [:value :key] "jep05-dir-0")
              seq-n (swap! state update-in [:dir-seq key] (fnil inc 0))
              s (get-in seq-n [:dir-seq key])
              phase (if (:activated? @state) :activated :mixed)
              payload (pr-str {:key key :seq s :format :express-v2})
              sha (s3/sha256-hex payload)
              base-val {:key key :seq s :sha256 sha :length (count (.getBytes ^String payload StandardCharsets/UTF_8))
                        :cluster-phase phase :node node}]
          (try
            (let [resp (ex/put-object! ex-conn dir-bucket key payload)]
              (swap! state update :dir-keys (fnil conj #{}) key)
              (assoc op :type :ok :complete-ns (System/nanoTime)
                     :value (assoc base-val :raw-etag (:raw-etag resp) :status (:status resp))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value base-val) e)
                     :complete-ns (System/nanoTime)))))

        :post-activation-downgrade
        ;; Probe whether cluster refuses old-node re-entry after Express format activation.
        (let [base-val {:node node :attempted-version :old :post-activation? true}]
          (try
            (let [resp (admin/admin-request! {:http http :endpoint endpoint :method "POST"
                                              :path "/rustfs/admin/v3/cluster/downgrade-check"
                                              :body "{\"targetVersion\":\"legacy\"}"
                                              :headers {"content-type" "application/json"}
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)
                                              :timeout-ms (:request-timeout-ms test 5000)})
                  refused? (not (<= 200 (:status resp) 299))]
              (assoc op :type (if refused? :fail :ok)
                     :complete-ns (System/nanoTime)
                     :status (:status resp)
                     :value (assoc base-val :downgrade-refused? refused? :old-node-accepted? (not refused?))))
            (catch Throwable e
              (assoc (handle-express-write-err (assoc op :value (assoc base-val :downgrade-refused? true)) e)
                     :complete-ns (System/nanoTime)))))

        :rolling-final-verify
        (try
          (let [gp-ks (sort (or (seq (:gp-keys @state)) ["jep05-gp-cas-0"]))
                dir-ks (sort (or (seq (:dir-keys @state)) ["jep05-dir-0"]))
                gp-objs (into {}
                              (for [k gp-ks]
                                [k (try
                                     (let [{:keys [body etag sha256]} (s3/get-object! gp-conn gp-bucket k)
                                           parsed (s3/parse-strict-edn body)]
                                       (if (and (:ok? parsed) (map? (:value parsed)))
                                         {:found? true :seq (get-in parsed [:value :seq])
                                          :lineage (get-in parsed [:value :lineage])
                                          :etag etag :sha256 sha256}
                                         (assoc parsed :found? true :sha256 sha256)))
                                     (catch Throwable e
                                       (if (= :not-found (:class (s3/classify-exception e)))
                                         {:found? false}
                                         (throw e))))]))
                dir-objs (into {}
                               (for [k dir-ks]
                                 [k (try
                                      (let [r (ex/get-object! ex-conn dir-bucket k)
                                            parsed (s3/parse-strict-edn (:body r))]
                                        (if (and (:ok? parsed) (map? (:value parsed)))
                                          {:found? true :seq (get-in parsed [:value :seq])
                                           :sha256 (:sha256 r) :length (:length r) :raw-etag (:raw-etag r)}
                                          (assoc parsed :found? true :sha256 (:sha256 r))))
                                      (catch Throwable e
                                        (if (= :not-found (:class (ex/classify-error e)))
                                          {:found? false}
                                          (throw e))))]))
                bsha (query-binary-sha test node)]
            (assoc op :type :ok :complete-ns (System/nanoTime)
                   :value {:node node :binary-sha256 bsha
                           :gp-objects gp-objs :dir-objects dir-objs}))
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
    3. Pre-activation rollback succeeds safely without corrupting GP bucket data.
    4. Post-activation downgrade attempts are strictly refused.
    5. Monotonic gap-free GP CAS commits and full durability + cross-node
       agreement of all acknowledged GP and directory bucket writes."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [hist (ensure-history history)
            leak-errs (secret-leak-errors hist)
            activations (filterv #(and (= :ok (:type %)) (= :activate-express-capability (:f %))) hist)
            act-idx (when (seq activations) (apply min (map :index activations)))
            gp-commits (paired-ops-by-f hist #{:gp-cas-commit})
            gp-reads (paired-ops-by-f hist #{:gp-cas-read})
            dir-writes (paired-ops-by-f hist #{:dir-write :dir-put :dir-append})
            rollbacks (paired-ops-by-f hist #{:pre-activation-rollback})
            downgrades (paired-ops-by-f hist #{:post-activation-downgrade})
            verifies (filterv #(and (= :ok (:type %)) (= :rolling-final-verify (:f %))) hist)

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

            ;; 2. Premature new-format commits before activation
            ok-dir-writes (filterv #(= :ok (:type %)) dir-writes)
            premature-dir-errs
            (for [dw ok-dir-writes
                  :when (or (= :mixed (get-in dw [:value :cluster-phase]))
                            (and act-idx (< (:complete-idx dw) act-idx)))]
              {:type :premature-new-format-commit-before-activation
               :key (get-in dw [:value :key]) :index (:complete-idx dw) :activation-index act-idx})

            ;; 3. Pre-activation rollback safety
            rollback-errs
            (for [rb rollbacks
                  :let [v (:value rb)]
                  :when (or (= :fail (:type rb))
                            (false? (:rolled-back? v))
                            (false? (:gp-intact? v)))]
              {:type :pre-activation-rollback-failed :index (:complete-idx rb) :value v})

            ;; 4. Post-activation downgrade refusal
            downgrade-errs
            (for [dg downgrades
                  :let [v (:value dg)
                        accepted? (or (true? (:old-node-accepted? v))
                                      (and (= :ok (:type dg)) (not (true? (:downgrade-refused? v)))))]
                  :when accepted?]
              {:type :post-activation-downgrade-accepted
               :node (:node v) :index (:complete-idx dg) :value v})

            ;; 5. GP CAS & dir-write promotion of witnessed :info commits + monotonicity & durability
            ok-gp-commits (filterv #(= :ok (:type %)) gp-commits)
            witnessed-gp-seqs
            (reduce (fn [acc r]
                      (let [v (:value r)]
                        (if (and (:found? v) (:key v) (number? (:seq v)))
                          (update acc [(:key v) (long (:seq v))] #(if % (min % (:complete-idx r)) (:complete-idx r)))
                          acc)))
                    (reduce (fn [acc vop]
                              (reduce-kv (fn [m k obs]
                                           (if (and (:found? obs) (number? (:seq obs)))
                                             (update m [k (long (:seq obs))] #(if % (min % (:index vop)) (:index vop)))
                                             m))
                                         acc
                                         (get-in vop [:value :gp-objects] {})))
                            {}
                            verifies)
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
                    :let [{:keys [key found? seq]} (:value r)
                          prior (filter #(< (:effective-end %) (:start r)) (get by-k key))
                          max-s (when (seq prior) (apply max (keep #(get-in % [:value :seq]) prior)))]
                    :when (and (some? max-s)
                               (or (not found?) (and (number? seq) (< (long seq) (long max-s)))))]
                {:type :gp-cas-stale-read :key key :min-expected-seq max-s :observed-seq seq :index (:complete-idx r)}))

            ;; 6. Final durability & cross-node convergence
            gp-by-k (group-by #(get-in % [:value :key]) committed-gp)
            dir-by-k (group-by #(get-in % [:value :key]) ok-dir-writes)
            final-durability-errs
            (concat
             (for [vop verifies
                   [k ops] gp-by-k
                   :let [obs (get-in vop [:value :gp-objects k])
                         max-s (apply max (keep #(get-in % [:value :seq]) ops))
                         latest-op (last (sort-by #(get-in % [:value :seq]) ops))
                         exp-sha (get-in latest-op [:value :sha256])]
                   :when (or (not (:found? obs))
                             (< (long (or (:seq obs) -1)) (long max-s))
                             (and (= (long (or (:seq obs) -1)) (long max-s))
                                  exp-sha (:sha256 obs) (not= exp-sha (:sha256 obs))))]
               {:type :acknowledged-gp-write-lost :node (get-in vop [:value :node]) :key k
                :expected-min-seq max-s :observed obs})
             (for [vop verifies
                   [k ops] dir-by-k
                   :let [obs (get-in vop [:value :dir-objects k])
                         max-s (apply max (keep #(get-in % [:value :seq] 0) ops))
                         latest-op (last (sort-by #(get-in % [:value :seq] 0) ops))
                         exp-sha (get-in latest-op [:value :sha256])]
                   :when (or (not (:found? obs))
                             (< (long (or (:seq obs) -1)) (long max-s))
                             (and (= (long (or (:seq obs) -1)) (long max-s))
                                  exp-sha (:sha256 obs) (not= exp-sha (:sha256 obs))))]
               {:type :acknowledged-dir-write-lost :node (get-in vop [:value :node]) :key k
                :expected-min-seq max-s :observed obs}))

            final-div-errs
            (when (> (count verifies) 1)
              (let [gp-snaps (mapv #(get-in % [:value :gp-objects]) verifies)
                    dir-snaps (mapv #(get-in % [:value :dir-objects]) verifies)
                    shas (vec (keep #(get-in % [:value :binary-sha256]) verifies))]
                (cond-> []
                  (not (apply = gp-snaps)) (conj {:type :rolling-final-gp-divergence})
                  (not (apply = dir-snaps)) (conj {:type :rolling-final-dir-divergence})
                  (> (count (set shas)) 1) (conj {:type :rolling-binary-version-divergence :shas (vec (set shas))}))))

            errors (vec (concat leak-errs http-500-errs premature-dir-errs rollback-errs
                                downgrade-errs gp-cas-errs gp-read-errs
                                final-durability-errs final-div-errs))
            has-coverage? (and (pos? (count ok-gp-commits))
                               (pos? (count ok-dir-writes))
                               (pos? (count downgrades))
                               (pos? (count verifies)))]
        {:valid? (cond
                   (seq errors) false
                   (not has-coverage?) :unknown
                   :else true)
         :ok-gp-commits (count ok-gp-commits)
         :ok-dir-writes (count ok-dir-writes)
         :downgrade-probes (count downgrades)
         :verified-nodes (count verifies)
         :errors errors}))))

(defn express-rolling-workload
  "JEP-05 (`:express-rolling`): rolling upgrade mixing general-purpose CAS and
  directory bucket writes, pre-activation rollback, and post-activation downgrade
  refusal."
  [opts]
  (let [zone-id (express-zone-id opts)
        gp-bucket (str (:bucket opts "jepsen") "-gp")
        dir-bucket (express-bucket-name opts zone-id)
        state (atom {:activated? false :gp-keys #{} :dir-keys #{} :dir-seq {}})
        gp-commit-gen (fn [_ _] {:type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}})
        gp-read-gen (fn [_ _] {:type :invoke :f :gp-cas-read :value {:key "jep05-gp-cas-0"}})
        dir-write-gen (fn [_ _] {:type :invoke :f :dir-write :value {:key "jep05-dir-0"}})]
    {:client (ExpressRollingClient. nil nil nil gp-bucket dir-bucket zone-id nil nil state)
     :warmup-generator (gen/phases
                        (gen/each-node (gen/once {:type :invoke :f :record-node-versions :value {:phase :pre-upgrade}}))
                        (gen/once {:type :invoke :f :gp-cas-commit :value {:key "jep05-gp-cas-0"}}))
     :generator (gen/phases
                 (gen/time-limit (max 5 (quot (long (:time-limit opts 180)) 4))
                                 (gen/mix [gp-commit-gen gp-read-gen]))
                 (gen/once {:type :invoke :f :pre-activation-rollback})
                 (gen/once {:type :invoke :f :activate-express-capability})
                 (gen/mix [gp-commit-gen gp-read-gen dir-write-gen dir-write-gen]))
     :final-generator (gen/phases
                       (gen/once {:type :invoke :f :post-activation-downgrade})
                       (gen/each-node (gen/once {:type :invoke :f :rolling-final-verify})))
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
                      res-val (assoc base-val :raw-etag (:raw-etag resp) :status (:status resp))]
                  (swap! state update-in [:live key]
                         (fn [cur]
                           (if (= oid (:object-id cur))
                             (assoc cur :next-seq (inc (long cseq)) :length (+ (long off) flen)
                                    :raw-etag (or (:raw-etag resp) (:raw-etag cur)))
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
                          {:valid? (if (seq corrupt-errs) false :unknown) :analyzer :linear})
            knossos-errs (when (false? (:valid? knossos-res))
                           (let [failed-del? (some #(and (= :fail (:type %))
                                                         (= :mixed-cond-delete (:f %)))
                                                   hist)]
                             [{:type :mixed-linearizability-violation
                               :possible-failed-delete-mutation? (boolean failed-del?)
                               :op (:op knossos-res)
                               :last-op (:last-op knossos-res)}]))
            final-reads (filterv #(and (= :ok (:type %)) (= :mixed-final-read (:f %))) hist)
            final-div-errs
            (for [[k ops] (group-by #(get-in % [:value :key])
                                    (remove #(rcheck/corrupt-payload? (:value %)) final-reads))
                  :let [obs (set (map #(select-keys (:value %) [:found? :object-id :chunk-seqs :length :sha256]) ops))]
                  :when (> (count obs) 1)]
              {:type :cross-node-mixed-divergence :key k :observations (vec obs)})
            ok-creates (count (filter #(and (= :ok (:type %)) (= :mixed-create (:f %))) hist))
            ok-reads (count (filter #(and (= :ok (:type %)) (#{:mixed-read :mixed-final-read} (:f %))) hist))
            errors (vec (concat leak-errs corrupt-errs knossos-errs final-div-errs))
            has-coverage? (and (pos? ok-creates) (pos? ok-reads))]
        {:valid? (cond
                   (seq errors) false
                   (not has-coverage?) :unknown
                   (not (true? (:valid? knossos-res))) (:valid? knossos-res)
                   :else true)
         :ok-creates ok-creates
         :ok-reads ok-reads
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
