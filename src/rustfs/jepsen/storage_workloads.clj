(ns rustfs.jepsen.storage-workloads
  "Seven storage-engine chaos workloads targeting critical distributed object-store
  failure domains not covered by the original 5 core workloads:
    - :crash-recovery                -> full-cluster power-loss durability barrier (inline + non-inline EC objects)
    - :bitrot-heal                   -> non-inline EC part.* bit-flip + 1-byte tail truncation + xl.meta corruption,
                                        byte-Range parity reconstruction, and verified on-disk physical heal
    - :batch-delete                  -> S3 DeleteObjects batch atomicity + mixed WORM-locked batch protection
    - :dlock-cache-coherence         -> Head/Get/Range triple coherence, cross-node overwrite cache coherence,
                                        and post-heal /rustfs/admin/v5/topLocks leak detection
    - :bucket-lifecycle              -> concurrent CreateBucket/DeleteBucket, BucketNotEmpty protection,
                                        non-resurrection (#9647), and clean recreate without stale object ghosting
    - :hdd-slow-disk                 -> single-drive degraded HDD gray-failure tail-latency, zero-loss durability,
                                        and Scanner disk_io_budget backpressure & concurrency recovery
    - :unversioned-overwrite-recovery -> PR #9892 unversioned sub-W overwrite split recovery (witnessed remote
                                        incarnation-bound heal, unwitnessed clock-skew V2->V1 fail-closed,
                                        consecutive V4->V3 rq<wq fail-closed, delayed undo racing PUT/tagging),
                                        versioned tagged GET/HEAD :tag-count across restart, and EC:2 2+2 split slowtail"
  (:require [clojure.string :as str]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.io IOException]
           [java.time Instant]
           [java.time.temporal ChronoUnit]
           [software.amazon.awssdk.core.exception SdkClientException]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- node-client
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms (:request-timeout-ms test 5000)}))

(defn- transient-transport-error?
  [^Throwable e]
  (when (and e (not (instance? S3Exception e)))
    (let [causes (take-while some? (iterate #(.getCause ^Throwable %) e))
          msg (str/join " " (keep #(.getMessage ^Throwable %) causes))]
      (boolean
       (or (instance? SdkClientException e)
           (some #(or (instance? SdkClientException %)
                      (instance? IOException %))
                 causes)
           (re-find #"(?i)failed to respond|connection reset|nohttpresponseexception|connection refused|broken pipe|eof|closed|socket"
                    msg))))))

(defn- retry-transient-read!
  ([f] (retry-transient-read! 5 500 f))
  ([max-attempts delay-ms f]
   (let [attempts (max 1 (long max-attempts))
         sleep-ms (max 0 (long delay-ms))]
     (loop [attempt 1]
       (let [res (try
                   {:ok true :val (f)}
                   (catch Throwable e
                     {:ok false :err e}))]
         (if (:ok res)
           (:val res)
           (if (and (< attempt attempts)
                    (transient-transport-error? (:err res)))
             (do (when (pos? sleep-ms) (Thread/sleep sleep-ms))
                 (recur (inc attempt)))
             (throw ^Throwable (:err res)))))))))

(defn- write-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- read-err [op ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

(defn- observe-object [conn bucket key & {:keys [version-id]}]
  (try
    (let [{:keys [sha256 etag bytes] returned-id :version-id} (s3/get-object! conn bucket key :version-id version-id)]
      (cond-> {:found? true :sha256 sha256 :etag etag :size (alength ^bytes bytes)}
        returned-id (assoc :version-id returned-id)))
    (catch Throwable e
      (if (= :not-found (:class (s3/classify-exception e)))
        {:found? false}
        (throw e)))))

;; ---------------------------------------------------------------------------
;; 1. Crash-Recovery / Power-Loss Durability Barrier Workload
;; ---------------------------------------------------------------------------

(defn- observe-crash-versions
  [conn {:keys [versioned-bucket version-ids]}]
  {:objects (into {}
                  (for [[key {:keys [retained target]}] version-ids
                        :when (and retained target)]
                    [key {:retained (observe-object conn versioned-bucket key :version-id retained)
                          :target (observe-object conn versioned-bucket key :version-id target)
                          :latest (observe-object conn versioned-bucket key)}]))
   :listing (s3/list-versions! conn versioned-bucket)})

(defrecord CrashRecoveryClient [conn endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (when-let [versioned-bucket (:versioned-bucket @state)]
          (s3/ensure-bucket! c versioned-bucket :versioned? true))
        (finally (s3/close-client! c)))))

  (invoke! [_ _test op]
    (case (:f op)
      :durable-put
      (let [{:keys [key seed size]} (:value op)
            payload (s3/deterministic-payload-bytes seed size)
            expected-sha (s3/sha256-hex payload)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key payload)]
            (assoc op :type :ok :value {:key key :seed seed :size size
                                        :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                res)))))

      :durable-delete
      (let [{:keys [key]} (:value op)]
        (swap! state update :keys conj key)
        (try
          (s3/delete-object! conn bucket key)
          (assoc op :type :ok :value {:key key})
          (catch Throwable e
            (write-err op e))))

      :durable-version-put
      (let [{:keys [key role seed]} (:value op)
            body (s3/deterministic-payload-bytes seed 4096)]
        (try
          (let [{:keys [sha256 version-id]} (s3/put-object! conn (:versioned-bucket @state) key body)]
            (if (or (str/blank? version-id) (= "null" version-id))
              (assoc op :type :fail :error :version-id-required)
              (do
                (swap! state assoc-in [:version-ids key role] version-id)
                (assoc op :type :ok :value {:key key :role role :version-id version-id :sha256 sha256}))))
          (catch Throwable e
            (write-err op e))))

      :durable-version-batch-delete
      (let [targets (mapv (fn [key] {:key key :version-id (get-in @state [:version-ids key :target])})
                          (:value op))]
        (if (some (comp nil? :version-id) targets)
          (assoc op :type :fail :error :missing-acknowledged-target-version)
          (try
            (let [result (s3/delete-objects! conn (:versioned-bucket @state) targets)]
              (assoc op :type :ok :value (assoc result :targets targets)))
            (catch Throwable e
              (write-err op e)))))

      :crash-final-verify
      (try
        (let [listed (mapv :key (s3/list-objects! conn bucket :prefix "crash-"))
              all-keys (into (set listed) (:keys @state))
              objects (into {}
                            (for [k all-keys]
                              [k (observe-object conn bucket k)]))]
          (assoc op :type :ok
                 :value (cond-> {:endpoint endpoint
                                 :listed-keys listed
                                 :duplicate-in-list? (not= (count listed) (count (set listed)))
                                 :objects objects}
                          (:versioned-bucket @state) (assoc :versioned (observe-crash-versions conn @state)))))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn crash-recovery-workload
  "Writes a mix of inline objects and non-inline EC-striped objects across keys
  while tolerating full-cluster power-loss kills (`:crash-all`), then
  verifies 100% survival and cross-node bit-exact agreement post-heal."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        non-inline-size (topo/non-inline-object-bytes topo-kw false)
        key-count (:key-count opts 8)
        seq-n (atom 0)
        delete-log? (= "true" (get-in opts [:rustfs-env :RUSTFS_DELETE_LOG_ENABLE]))
        state (atom (cond-> {:keys #{}}
                      delete-log? (assoc :versioned-bucket (str "crash-versions-" (random-uuid)))))
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)
                        k (str "crash-k-" (mod i key-count))
                        ;; Alternate inline (4 KiB) and true non-inline EC-striped sizes
                        size (if (zero? (mod i 3)) non-inline-size 4096)]
                    {:type :invoke :f :durable-put :value {:key k :seed i :size size}}))
        del-gen (fn [_ _]
                  {:type :invoke :f :durable-delete :value {:key (str "crash-k-" (rand-int key-count))}})
        final-gen (gen/each-node (gen/once {:type :invoke :f :crash-final-verify}))
        workload {:client (CrashRecoveryClient. nil nil (:bucket opts) state)
                  ;; These distinct keys cannot be overwritten by later random
                  ;; operations. Each remains a witness through the last crash.
                  :warmup-generator (gen/phases
                                     (gen/once {:type :invoke :f :durable-put
                                                :value {:key "crash-witness-inline" :seed 11 :size 4096}})
                                     (gen/once {:type :invoke :f :durable-put
                                                :value {:key "crash-witness-striped" :seed 12 :size non-inline-size}}))
                  :generator (gen/mix [put-gen put-gen put-gen del-gen])
                  :final-generator final-gen
                  :checker (rcheck/crash-recovery-checker)}]
    (if delete-log?
      (let [absent "crash-delete-log-absent"
            replaced "crash-delete-log-replaced"
            versioned-keys ["crash-versioned-a" "crash-versioned-b"]
            versioned-puts (map-indexed
                            (fn [i [key role]]
                              (gen/once {:type :invoke :f :durable-version-put
                                         :value {:key key :role role :seed (+ i 4)}}))
                            (for [key versioned-keys role [:retained :target]] [key role]))
            put-once (fn [key seed] (gen/once {:type :invoke :f :durable-put :value {:key key :seed seed :size 4096}}))
            delete-once (fn [key] (gen/once {:type :invoke :f :durable-delete :value {:key key}}))]
        (when-not (= #{:crash-all} (:faults opts))
          (throw (ex-info "Delete-log crash recovery requires --faults crash-all" {})))
        (assoc workload
               :phased-generator-fn
               (fn [_ _ recovery-gen]
                 (gen/phases
                  (gen/clients
                   (apply gen/phases (concat [(put-once absent 1)
                                              (put-once replaced 2)
                                              (delete-once replaced)
                                              (put-once replaced 3)
                                              (delete-once absent)]
                                             versioned-puts
                                             [(gen/once {:type :invoke :f :durable-version-batch-delete
                                                         :value versioned-keys})])))
                  (gen/nemesis (gen/once {:type :info :f :crash-all}))
                  recovery-gen
                  (gen/clients final-gen)))
               :checker (rcheck/crash-recovery-checker {:absent absent :replaced replaced :versioned-keys versioned-keys})))
      workload)))

;; ---------------------------------------------------------------------------
;; 2. Active Bitrot, Tail Truncation & Range-Read Parity Reconstruction Workload
;; ---------------------------------------------------------------------------

(defn- snapshot-shard-digests!
  "Collect `{path {:size n :sha256 h}}` for `part.*` and `xl.meta` files under
  `<data1>/<bucket>` on `node` via SSH."
  [test node bucket]
  (try
    (let [dir (str (topo/data-dir 1) "/" bucket)
          script (str "if [ -d \"" dir "\" ]; then "
                      "find \"" dir "\" -type f \\( -name 'part.*' -o -name 'xl.meta' \\) 2>/dev/null "
                      "| sort | while IFS= read -r f; do "
                      "  sz=$(stat -c '%s' \"$f\" 2>/dev/null || echo 0); "
                      "  sh=$(sha256sum \"$f\" 2>/dev/null | awk '{print $1}'); "
                      "  printf '%s|%s|%s\\n' \"$f\" \"$sz\" \"$sh\"; "
                      "done; fi")
          res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
          raw (str (get res node ""))]
      (into {}
            (for [line (str/split-lines raw)
                  :when (not (str/blank? line))
                  :let [[path sz sh] (str/split line #"\|" 3)]
                  :when (and (seq path) (seq sh))]
              [path {:size (try (Long/parseLong sz) (catch Throwable _ 0)) :sha256 sh}])))
    (catch Throwable _
      {})))

(defrecord BitrotHealClient [conn http node bucket non-inline-size state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :node node))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? true)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (let [endpoint (topo/endpoint-url node (:s3-port test 9000))]
      (case (:f op)
        :ec-put
        (let [{:keys [key seed size]} (:value op)
              payload (s3/deterministic-payload-bytes seed size)
              expected-sha (s3/sha256-hex payload)]
          (try
            (let [{:keys [sha256 version-id]} (s3/put-object! conn bucket key payload)]
              (swap! state assoc-in [:objects key]
                     {:key key :seed seed :size size :sha256 sha256 :version-id version-id})
              (assoc op :type :ok :value {:key key :seed seed :size size
                                          :sha256 sha256 :version-id version-id}))
            (catch Throwable e
              (let [res (write-err op e)]
                (if (= :info (:type res))
                  (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                  res)))))

        :ec-get
        (if-let [obj (when-let [objs (seq (vals (:objects @state)))] (rand-nth objs))]
          (try
            (let [{:keys [sha256]} (s3/get-object! conn bucket (:key obj) :version-id (:version-id obj))]
              (assoc op :type :ok :value (cond-> {:key (:key obj) :found? true :actual-sha256 sha256}
                                           (:version-id obj) (assoc :version-id (:version-id obj)))))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value (cond-> {:key (:key obj) :found? false}
                                             (:version-id obj) (assoc :version-id (:version-id obj))))
                (read-err op e))))
          (assoc op :type :fail :error :no-objects-yet))

        :ec-range-get
        (if-let [obj (when-let [objs (seq (vals (:objects @state)))] (rand-nth objs))]
          (let [sz (long (:size obj))
                ;; Read across stripe boundaries (middle + tail bytes)
                start (max 0 (min (- sz 4096) (long (rand-int (max 1 (- sz 4096))))))
                end (min (dec sz) (+ start 8191))
                full (s3/deterministic-payload-bytes (:seed obj) sz)
                slice (java.util.Arrays/copyOfRange full (int start) (int (inc end)))
                expected-sha (s3/sha256-hex slice)]
            (try
              (let [{:keys [sha256]} (s3/get-object-range! conn bucket (:key obj) start end
                                                           :version-id (:version-id obj))]
                (assoc op :type :ok
                       :value {:key (:key obj) :start start :end end :found? true
                               :expected-sha256 expected-sha :actual-sha256 sha256}))
              (catch Throwable e
                (if (= :not-found (:class (s3/classify-exception e)))
                  (assoc op :type :ok :value {:key (:key obj) :start start :end end :found? false
                                              :expected-sha256 expected-sha})
                  (read-err op e)))))
          (assoc op :type :fail :error :no-objects-yet))

        :bitrot-final-verify
        (try
          (let [objs (vals (:objects @state))
                target-node (first (:nodes test))
                before (snapshot-shard-digests! test target-node bucket)
                corrupt-res (if (seq objs)
                              (rnem/inject-bitrot-on-node! test target-node 1 bucket)
                              {:injected? false})
                after-corrupt (when (:injected? corrupt-res)
                                (snapshot-shard-digests! test target-node bucket))
                mutated-paths (for [[p orig] before
                                    :let [cur (get after-corrupt p)]
                                    :when (and cur (not= orig cur))]
                                p)
                heal-resp (when (:injected? corrupt-res)
                            (admin/wait-bucket-heal! {:http http
                                                      :endpoint endpoint
                                                      :bucket bucket
                                                      :scan-mode 2
                                                      :recursive? true
                                                      :access-key (:access-key test)
                                                      :secret-key (:secret-key test)
                                                      :timeout-ms 30000
                                                      :wait-timeout-ms 45000}))
                heal-ok? (boolean (and heal-resp (<= 200 (:status heal-resp) 299)))
                ;; Read every object (full + tail range) to verify parity reconstruction + trigger read-repair
                payload-checks
                (for [{:keys [key seed size sha256 version-id]} objs]
                  (let [got (observe-object conn bucket key :version-id version-id)
                        full (s3/deterministic-payload-bytes seed size)
                        tail-start (max 0 (- size 4096))
                        tail-end (dec size)
                        exp-tail (s3/sha256-hex (java.util.Arrays/copyOfRange full (int tail-start) (int size)))
                        got-tail (try (:sha256 (s3/get-object-range! conn bucket key tail-start tail-end
                                                                     :version-id version-id))
                                      (catch Throwable _ nil))]
                    {:key key
                     :payload-ok? (and (:found? got) (= sha256 (:sha256 got)))
                     :range-ok? (= exp-tail got-tail)}))
                ;; Wait briefly if read-repair or MRF metadata rewrite was just triggered
                _ (when (:injected? corrupt-res) (Thread/sleep 2000))
                after-heal (when (:injected? corrupt-res)
                             (snapshot-shard-digests! test target-node bucket))
                unhealed (vec (for [p mutated-paths
                                    :let [expected (get before p)
                                          corrupted (get after-corrupt p)
                                          actual (get after-heal p)
                                          healed? (if (str/ends-with? p "/xl.meta")
                                                    (and (some? actual) (not= corrupted actual))
                                                    (= expected actual))]
                                    :when (not healed?)]
                                {:path p :expected expected :actual actual}))]
            (assoc op :type :ok
                   :value {:corruption-injected? (boolean (:injected? corrupt-res))
                           :corruption-details corrupt-res
                           :heal-status (:status heal-resp)
                           :heal-succeeded? heal-ok?
                           :mutated-file-count (count mutated-paths)
                           :physical-shards-healed? (when (seq mutated-paths) (empty? unhealed))
                           :unhealed-files unhealed
                           :payload-mismatches (count (remove :payload-ok? payload-checks))
                           :range-mismatches (count (remove :range-ok? payload-checks))}))
          (catch Throwable e
            (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn bitrot-heal-workload
  "Writes non-inline EC-striped objects guaranteed to exceed `inline_block`,
  verifies full and cross-stripe byte-Range reads under faults, injects real
  `part.*` bit-flip / 1-byte tail truncation / `xl.meta` corruption, triggers
  deep heal (`scanMode=2`), and verifies physical on-disk shard restoration."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        ;; Versioned bucket: non-inline threshold is 16 KiB/shard -> ~256 KiB on 4x4
        non-inline-size (topo/non-inline-object-bytes topo-kw true)
        key-count (:key-count opts 4)
        seq-n (atom 0)
        state (atom {:objects {}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :ec-put
                     :value {:key (str "ec-bitrot-" (mod i key-count))
                             :seed i
                             :size non-inline-size}}))
        get-gen (fn [_ _] {:type :invoke :f :ec-get})
        range-gen (fn [_ _] {:type :invoke :f :ec-range-get})]
    {:client (BitrotHealClient. nil nil nil (:bucket opts) non-inline-size state)
     :generator (gen/mix [put-gen get-gen range-gen])
     :final-generator (gen/once {:type :invoke :f :bitrot-final-verify})
     :checker (rcheck/bitrot-heal-checker)}))

;; ---------------------------------------------------------------------------
;; 3. Batch DeleteObjects Atomicity + Mixed WORM Protection Workload
;; ---------------------------------------------------------------------------

(defrecord BatchDeleteClient [conn endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :object-lock? true)
        (finally (s3/close-client! c)))))

  (invoke! [_ _test op]
    (case (:f op)
      :batch-put
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [sha256 version-id]} (s3/put-object! conn bucket key body)]
            (swap! state assoc-in [:plain key] {:key key :sha256 sha256 :version-id version-id})
            (assoc op :type :ok :value {:key key :sha256 sha256 :version-id version-id}))
          (catch Throwable e
            (write-err op e))))

      :batch-put-worm
      (let [{:keys [key body]} (:value op)
            until (.plus (Instant/now) 30 ChronoUnit/DAYS)]
        (try
          (let [{:keys [sha256 version-id]} (s3/put-object! conn bucket key body)]
            (s3/put-object-retention! conn bucket key :compliance until :version-id version-id)
            (s3/put-object-legal-hold! conn bucket key true :version-id version-id)
            (swap! state assoc-in [:worm key] {:key key :sha256 sha256 :version-id version-id})
            (assoc op :type :ok :value {:key key :sha256 sha256 :version-id version-id}))
          (catch Throwable e
            (write-err op e))))

      :batch-delete
      (let [plain-items (take 3 (shuffle (vals (:plain @state))))
            worm-items (take 1 (shuffle (vals (:worm @state))))
            targets (vec (concat (map #(select-keys % [:key]) plain-items)
                                 (map #(select-keys % [:key :version-id]) worm-items)))
            req-keys (mapv :key targets)]
        (if (empty? targets)
          (assoc op :type :fail :error :no-batch-targets-yet)
          (try
            (let [res (s3/delete-objects! conn bucket targets :bypass-governance? true)]
              (assoc op :type :ok
                     :value (assoc res :requested-keys req-keys)))
            (catch Throwable e
              (let [err-op (write-err op e)]
                (assoc-in err-op [:value :requested-keys] req-keys))))))

      :batch-final-verify
      (try
        (let [listed (mapv :key (s3/list-objects! conn bucket :prefix "batch-"))
              worm-checks (into {}
                                (for [[k {:keys [version-id]}] (:worm @state)]
                                  [k (observe-object conn bucket k :version-id version-id)]))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :listed-keys listed
                         :worm-checks worm-checks}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn batch-delete-workload
  "Exercises S3 batch `DeleteObjects` mixing unlocked objects and COMPLIANCE+LegalHold
  WORM objects under partitions and node kills."
  [opts]
  (let [seq-n (atom 0)
        state (atom {:plain {} :worm {}})
        put-plain (fn [_ _]
                    (let [i (swap! seq-n inc)]
                      {:type :invoke :f :batch-put
                       :value {:key (str "batch-plain-" i) :body (str "plain-body-" i)}}))
        put-worm (fn [_ _]
                   (let [i (swap! seq-n inc)]
                     {:type :invoke :f :batch-put-worm
                      :value {:key (str "batch-worm-" (mod i 3)) :body (str "worm-body-" i)}}))
        del-batch (fn [_ _] {:type :invoke :f :batch-delete})]
    {:client (BatchDeleteClient. nil nil (:bucket opts) state)
     :warmup-generator (gen/once {:type :invoke :f :batch-put-worm
                                  :value {:key "batch-worm-seed" :body "worm-seed-payload"}})
     :generator (gen/mix [put-plain put-plain put-worm del-batch])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :batch-final-verify}))
     :checker (rcheck/batch-delete-checker)}))

;; ---------------------------------------------------------------------------
;; 4. Distributed Lock Hygiene & Object Data Cache Coherence Workload
;; ---------------------------------------------------------------------------

(def ^:private coherence-seed-payload
  "coh-seed-payload-0123456789abcdef")

(def ^:private coherence-seed-sha256
  (s3/sha256-hex coherence-seed-payload))

(defrecord DlockCacheCoherenceClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (s3/put-object! c bucket "coh-seed" coherence-seed-payload)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (case (:f op)
      :coherence-put
      (let [{:keys [key body]} (:value op)
            expected-sha (s3/sha256-hex body)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key body)]
            (assoc op :type :ok :value {:key key :body body :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :body body :sha256 expected-sha})
                res)))))

      :coherence-copy
      (let [{:keys [src-key dst-key]} (:value op)
            base-val (cond-> {:key dst-key :src-key src-key}
                       (= src-key "coh-seed")
                       (assoc :sha256 coherence-seed-sha256))]
        (swap! state update :keys conj dst-key)
        (try
          (let [res (s3/copy-object! conn bucket src-key bucket dst-key)]
            (assoc op :type :ok :value (merge base-val res)))
          (catch Throwable e
            (if (= :not-found (:class (s3/classify-exception e)))
              (assoc op :type :fail :error :source-not-found)
              (let [res (write-err op e)]
                (if (= :info (:type res))
                  (assoc res :value base-val)
                  res))))))

      :coherence-delete
      (let [{:keys [key]} (:value op)]
        (swap! state update :keys conj key)
        (try
          (s3/delete-object! conn bucket key)
          (assoc op :type :ok :value {:key key})
          (catch Throwable e
            (write-err op e))))

      :coherence-read
      (let [{:keys [key]} (:value op)]
        (try
          (let [head (s3/head-object! conn bucket key)
                get-res (s3/get-object! conn bucket key)
                raw ^bytes (:bytes get-res)
                sz (alength raw)
                [range-etag range-ok?] (if (pos? sz)
                                         (let [end (min (dec sz) 63)
                                               r (s3/get-object-range! conn bucket key 0 end)
                                               expected (s3/sha256-hex (java.util.Arrays/copyOfRange raw 0 (inc end)))]
                                           [(:etag r) (= expected (:sha256 r))])
                                         [(:etag get-res) true])]
            (assoc op :type :ok
                   :value {:key key
                           :found? true
                           :head-etag (:etag head)
                           :get-etag (:etag get-res)
                           :range-etag range-etag
                           :head-len (:content-length head)
                           :get-len (long sz)
                           :sha256 (:sha256 get-res)
                           :range-ok? range-ok?}))
          (catch Throwable e
            (if (= :not-found (:class (s3/classify-exception e)))
              (assoc op :type :ok :value {:key key :found? false})
              (read-err op e)))))

      :coherence-warm-read
      (try
        (let [objects (into {}
                            (for [k (:keys @state)]
                              [k (observe-object conn bucket k)]))]
          (swap! state assoc-in [:observed endpoint] objects)
          (assoc op :type :ok :value {:endpoint endpoint :observed-keys (count objects)}))
        (catch Throwable e
          (read-err op e)))

      :coherence-final-verify
      (locking state
        (try
          (let [objects (into {}
                              (for [k (:keys @state)]
                                [k (retry-transient-read! #(observe-object conn bucket k))]))
                ;; Inspect locks only after this worker's reads finish (and serialized
                ;; across workers so no peer GET READ lock overlaps the top-locks check).
                ;; Retry up to 5 attempts (500ms apart) whenever any lock has elapsed_secs < 2.
                locks-res (admin/poll-leaked-locks! {:http http
                                                     :observation-route (admin/observation-route test)
                                                     :endpoint endpoint
                                                     :access-key (:access-key test)
                                                     :secret-key (:secret-key test)
                                                     :bucket-prefixes [bucket]
                                                     :timeout-ms (:request-timeout-ms test 5000)
                                                     :max-attempts 5
                                                     :poll-ms 500
                                                     :filter-lock-types? false})
                cache-resp (try
                             (admin/get-object-data-cache-stats! {:http http
                                                                  :observation-route (admin/observation-route test)
                                                                  :endpoint endpoint
                                                                  :access-key (:access-key test)
                                                                  :secret-key (:secret-key test)})
                             (catch Throwable _ nil))]
            (assoc op :type :ok
                   :value {:endpoint endpoint
                           :objects objects
                           :leaked-locks (:leaked locks-res)
                           :top-locks-status (when (pos? (long (or (:status locks-res) 0)))
                                               (:status locks-res))
                           :cache-stats-status (:status cache-resp)}))
          (catch Throwable e
            (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn dlock-cache-coherence-workload
  "Drives hot-key overwrites, CopyObject, deletes, and triple Head/Get/Range
  reads across nodes under partitions and crashes, then checks cross-node value
  coherence and zero orphaned locks in `/rustfs/admin/v5/topLocks`."
  [opts]
  (let [key-count (:key-count opts 4)
        seq-n (atom 0)
        state (atom {:keys #{}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :coherence-put
                     :value {:key (str "coh-" (mod i key-count))
                             :body (str "coh-v-" i "-" (apply str (repeat 128 (char (+ 65 (mod i 26))))))}}))
        copy-gen (fn [_ _]
                   {:type :invoke :f :coherence-copy
                    :value {:src-key (str "coh-" (rand-int key-count))
                            :dst-key (str "coh-copy-" (rand-int 2))}})
        del-gen (fn [_ _]
                  {:type :invoke :f :coherence-delete
                   :value {:key (str "coh-" (rand-int key-count))}})
        read-gen (fn [_ _]
                   {:type :invoke :f :coherence-read
                    :value {:key (str "coh-" (rand-int key-count))}})]
    {:client (DlockCacheCoherenceClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix [put-gen put-gen copy-gen del-gen read-gen read-gen])
     :final-generator (gen/phases
                       ;; Allow any SIGCONT-resumed in-flight PutObject / CopyObject
                       ;; server handlers to finish draining before post-heal copy & verify.
                       (gen/sleep 8)
                       (gen/each-node (gen/once {:type :invoke :f :coherence-warm-read}))
                       (gen/once {:type :invoke :f :coherence-copy
                                  :value {:src-key "coh-seed" :dst-key "coh-copy-post"}})
                       (gen/once {:type :invoke :f :coherence-read
                                  :value {:key "coh-copy-post"}})
                       (gen/sleep 2)
                       (gen/each-node (gen/once {:type :invoke :f :coherence-final-verify})))
     :checker (rcheck/dlock-cache-coherence-checker)}))

;; ---------------------------------------------------------------------------
;; 5. Concurrent Bucket Lifecycle & Non-Resurrection Workload (`#9647`)
;; ---------------------------------------------------------------------------

(defrecord BucketLifecycleClient [conn endpoint prefix state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ _test] :ok)

  (invoke! [_ _test op]
    (case (:f op)
      :create-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          (s3/ensure-bucket! conn b)
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (write-err op e))))

      :delete-non-empty-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          (s3/ensure-bucket! conn b)
          (s3/put-object! conn b "guard-obj" "must-block-bucket-delete")
          (s3/delete-bucket! conn b)
          ;; Reaching here means a non-empty bucket was deleted (invariant breach!).
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (assoc op :type :fail :error [class status code message])))))

      :delete-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          ;; Empty any objects first so delete-bucket tests clean bucket removal.
          (when (s3/head-bucket! conn b)
            (doseq [{:keys [key]} (s3/list-objects! conn b)]
              (s3/delete-object! conn b key))
            (s3/delete-bucket! conn b))
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (write-err op e))))

      :recreate-bucket
      (let [b (get-in op [:value :bucket])]
        (swap! state update :buckets conj b)
        (try
          (s3/ensure-bucket! conn b)
          (s3/put-object! conn b "pre-delete-ghost" "must-not-resurrect")
          (s3/delete-object! conn b "pre-delete-ghost")
          (s3/delete-bucket! conn b)
          (s3/ensure-bucket! conn b)
          (swap! state update :recreated conj b)
          (assoc op :type :ok :value {:bucket b :key b})
          (catch Throwable e
            (write-err op e))))

      :bucket-final-verify
      (try
        (let [all-listed (filter #(str/starts-with? % prefix) (s3/list-buckets! conn))
              stale (into {}
                          (for [b (:recreated @state)
                                :when (s3/head-bucket! conn b)]
                            [b (mapv :key (s3/list-objects! conn b :prefix "pre-delete-ghost"))]))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :buckets (vec (sort all-listed))
                         :stale-objects-in-recreated stale}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ test]
    (locking state
      (when-not (:teardown-done? @state)
        (swap! state assoc :teardown-done? true)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (doseq [b (:buckets @state)]
              (try
                (when (s3/head-bucket! c b)
                  (doseq [{:keys [key]} (s3/list-objects! c b)]
                    (s3/delete-object! c b key))
                  (s3/delete-bucket! c b))
                (catch Throwable _)))
            (finally
              (s3/close-client! c)))))))

  (close! [_ _test] (s3/close-client! conn)))

(defn bucket-lifecycle-workload
  "Tests distributed bucket creation, non-empty bucket deletion protection,
  deleted-bucket non-resurrection (`#9647`), and clean recreate under chaos."
  [opts]
  (let [prefix (str (:bucket opts "jepsen") "-bkt-")
        bucket-count (max 3 (:key-count opts 4))
        seq-n (atom 0)
        state (atom {:buckets #{} :recreated #{}})
        mk-bkt (fn [idx] (str prefix idx))
        create-gen (fn [_ _]
                     (let [i (swap! seq-n inc)
                           b (mk-bkt (mod i bucket-count))]
                       {:type :invoke :f :create-bucket :value {:bucket b :key b}}))
        del-gen (fn [_ _]
                  (let [b (mk-bkt (rand-int bucket-count))]
                    {:type :invoke :f :delete-bucket :value {:bucket b :key b}}))
        non-empty-gen (fn [_ _]
                        (let [b (str prefix "guard-" (rand-int 2))]
                          {:type :invoke :f :delete-non-empty-bucket :value {:bucket b :key b}}))
        recreate-gen (fn [_ _]
                       (let [b (str prefix "recreate-" (rand-int 2))]
                         {:type :invoke :f :recreate-bucket :value {:bucket b :key b}}))]
    {:client (BucketLifecycleClient. nil nil prefix state)
     :generator (gen/mix [create-gen del-gen non-empty-gen recreate-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :bucket-final-verify}))
     :checker (rcheck/bucket-lifecycle-checker)}))

;; ---------------------------------------------------------------------------
;; 6. HDD Slow-Disk Gray-Failure, Tail-Latency & Scanner Backpressure Workload
;; ---------------------------------------------------------------------------

(defrecord HddSlowDiskClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (let [c (node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (case (:f op)
      :hdd-put
      (let [{:keys [key seed size]} (:value op)
            payload (s3/deterministic-payload-bytes seed size)
            expected-sha (s3/sha256-hex payload)
            t0 (System/nanoTime)]
        (swap! state (fn [s]
                       (-> s
                           (update :keys conj key)
                           (update-in [:shas key] (fnil conj #{}) expected-sha))))
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key payload)
                lat-ms (/ (- (System/nanoTime) t0) 1e6)]
            (assoc op :type :ok :value {:key key :seed seed :size size
                                        :sha256 sha256 :etag etag :latency-ms lat-ms}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                res)))))

      :hdd-get
      (let [k (get-in op [:value :key])
            pre-shas (or (get-in @state [:shas k]) #{})
            t0 (System/nanoTime)]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket k)
                lat-ms (/ (- (System/nanoTime) t0) 1e6)
                known-shas (into pre-shas (get-in @state [:shas k]))]
            (assoc op :type :ok :value {:key k :found? true :actual-sha256 sha256
                                        :valid-shas known-shas :latency-ms lat-ms}))
          (catch Throwable e
            (let [known-shas (into pre-shas (get-in @state [:shas k]))]
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value {:key k :found? false :valid-shas known-shas
                                            :latency-ms (/ (- (System/nanoTime) t0) 1e6)})
                (read-err op e))))))

      :hdd-scanner-probe
      (try
        (let [resp (admin/admin-request! {:http http
                                          :endpoint endpoint
                                          :path (:scanner-status admin/paths)
                                          :observation-route (admin/observation-route test)
                                          :access-key (:access-key test)
                                          :secret-key (:secret-key test)
                                          :timeout-ms (:request-timeout-ms test 5000)})
              doc (admin/response-json resp)
              cur-c (get-in doc ["metrics" "current_set_scan_concurrency_limit"])
              last-c (get-in doc ["metrics" "last_cycle_set_scan_concurrency_limit"])
              conc (if (and (number? cur-c) (pos? (long cur-c))) cur-c (or last-c cur-c))]
          (if doc
            (assoc op :type :ok
                   :value {:disk-io-budget (get doc "disk_io_budget")
                           :concurrency-limit conc
                           :yield-events (get-in doc ["metrics" "current_cycle_yield_events"])
                           :throttle-sleeps (get-in doc ["metrics" "current_cycle_throttle_sleep_events"])
                           :budget-waits (get-in doc ["metrics" "current_cycle_disk_io_budget_wait_events"])})
            (assoc op :type :fail :error [:scanner-status-unavailable (:status resp)])))
        (catch Throwable e
          (read-err op e)))

      :hdd-final-verify
      (try
        (let [objects (into {}
                            (for [k (:keys @state)]
                              [k (observe-object conn bucket k)]))
              scan-resp (try
                          (admin/admin-request! {:http http
                                                 :endpoint endpoint
                                                 :path (:scanner-status admin/paths)
                                                 :observation-route (admin/observation-route test)
                                                 :access-key (:access-key test)
                                                 :secret-key (:secret-key test)
                                                 :timeout-ms 5000})
                          (catch Throwable _ nil))
              scan-doc (when scan-resp (admin/response-json scan-resp))
              pos-conc (fn [doc]
                         (let [cur-c (get-in doc ["metrics" "current_set_scan_concurrency_limit"])
                               last-c (get-in doc ["metrics" "last_cycle_set_scan_concurrency_limit"])]
                           (cond
                             (and (number? cur-c) (pos? (long cur-c))) (long cur-c)
                             (and (number? last-c) (pos? (long last-c))) (long last-c)
                             :else nil)))
              conc (or (pos-conc scan-doc)
                       (some (fn [n]
                               (try
                                 (pos-conc
                                  (admin/response-json
                                   (admin/admin-request! {:http http
                                                          :endpoint (topo/endpoint-url n (:s3-port test 9000))
                                                          :path (:scanner-status admin/paths)
                                                          :observation-route (admin/observation-route test)
                                                          :access-key (:access-key test)
                                                          :secret-key (:secret-key test)
                                                          :timeout-ms 4000})))
                                 (catch Throwable _ nil)))
                             (:nodes test))
                       (get-in scan-doc ["metrics" "last_cycle_set_scan_concurrency_limit"])
                       (get-in scan-doc ["metrics" "current_set_scan_concurrency_limit"]))]
          (assoc op :type :ok
                 :value {:endpoint endpoint
                         :objects objects
                         :disk-io-budget (get scan-doc "disk_io_budget")
                         :scanner-concurrency-limit conc}))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn hdd-slow-disk-workload
  "Exercises mixed inline + non-inline EC-striped reads/writes alongside scanner
  `disk_io_budget` telemetry while `:slow-disk` throttles a single drive to
  degraded HDD throughput/IOPS."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        non-inline-size (topo/non-inline-object-bytes topo-kw false)
        key-count (:key-count opts 6)
        seq-n (atom 0)
        state (atom {:keys #{} :shas {}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)
                        k (str "hdd-k-" (mod i key-count))
                        size (if (zero? (mod i 3)) non-inline-size 32768)]
                    {:type :invoke :f :hdd-put :value {:key k :seed i :size size}}))
        get-gen (fn [_ _]
                  {:type :invoke :f :hdd-get :value {:key (str "hdd-k-" (rand-int key-count))}})
        probe-gen (fn [_ _] {:type :invoke :f :hdd-scanner-probe})]
    {:client (HddSlowDiskClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix [put-gen put-gen get-gen get-gen probe-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :hdd-final-verify}))
     :checker (rcheck/hdd-slow-disk-checker)}))

;; ---------------------------------------------------------------------------
;; 7. Unversioned Overwrite Recovery & Post-Restart Tag-Count Workload (#9892)
;; ---------------------------------------------------------------------------

(defn- cluster-drive-slots
  "Ordered vector of `{:node n :drive-idx d :dir (topo/data-dir d)}` across all nodes."
  [test]
  (let [spec (get topo/topologies (:topology test :4x1))
        dpn (long (or (:drives-per-node spec) 1))
        nodes (vec (or (seq (:nodes test)) ["n1"]))]
    (vec (for [n nodes
               d (range 1 (inc dpn))]
           {:node n :drive-idx d :dir (topo/data-dir d)}))))

(defn overwrite-split-geometry
  "Compute read/write quorum and sub-W split slot count for the active topology.
  On `R < W` geometries (`1x4`/`4x1`/`2x2` -> 2/4, `3x2` -> 3/6, `4x2` -> 4/8),
  `sub-w-count` equals `R = W - 1` so witnessed rollback exercises the hardest
  boundary where `k_new == R < W`."
  [test]
  (let [topo-kw (:topology test :4x1)
        spec (get topo/topologies topo-kw (get topo/topologies :4x1))
        drives (long (:drives spec))
        parity (long (:parity spec))
        rq (long (:read-quorum spec))
        wq (long (:write-quorum spec))
        sub-w (min (dec wq) (max 1 (inc (- drives rq))))
        ec2-2plus2? (and (= 4 drives) (= 2 parity) (= 2 rq) (= 3 wq))]
    {:topology topo-kw
     :drives drives
     :parity parity
     :rq rq
     :wq wq
     :sub-w-count sub-w
     :ec2-2plus2? ec2-2plus2?}))

(defn serialized-wait-bucket-heal!
  "Serialize cluster-wide Admin Heal requests across concurrent Jepsen workers
  via `heal-lock` and retry up to 3 times with 500ms backoff on HTTP 409
  (`HealAlreadyRunning`) or transient transport errors."
  ([heal-lock opts]
   (serialized-wait-bucket-heal! heal-lock opts 500))
  ([heal-lock opts backoff-ms]
   (locking heal-lock
     (loop [attempt 1]
       (let [res (try
                   {:ok true :resp (admin/wait-bucket-heal! opts)}
                   (catch Throwable e
                     {:ok false :err e}))]
         (cond
           (and (:ok res) (= 409 (:status (:resp res))) (< attempt 4))
           (do (when (pos? (long backoff-ms))
                 (Thread/sleep (* (long backoff-ms) attempt)))
               (recur (inc attempt)))

           (and (not (:ok res)) (< attempt 4) (transient-transport-error? (:err res)))
           (do (when (pos? (long backoff-ms))
                 (Thread/sleep (* (long backoff-ms) attempt)))
               (recur (inc attempt)))

           (:ok res)
           (:resp res)

           :else
           (throw ^Throwable (:err res))))))))

(defn- overwrite-on-slots!
  "Run one strict Bash script per node. A successful node must finish every drive."
  [test slots bucket key slot-script]
  (let [by-node (group-by :node slots)
        ids (map (juxt :node :drive-idx :dir) slots)
        expected (when (and (:topology test) (seq (:nodes test)))
                   (map (juxt :node :drive-idx :dir) (cluster-drive-slots test)))]
    (when-not (and (seq slots) (= (count ids) (count (distinct ids)))
                   (or (nil? expected) (= (frequencies expected) (frequencies ids))))
      (throw (ex-info "Incomplete or duplicate overwrite slots" {:key key :slots slots})))
    (let [results
          (c/on-nodes
           test (vec (keys by-node))
           (fn [_ node]
             (let [script (apply str "set -euo pipefail\n"
                                 (for [{:keys [dir drive-idx] :as slot} (by-node node)]
                                   (str "obj=" (c/escape (str dir "/" bucket "/" key)) "\n"
                                        "base=" (c/escape (str dir "/../.jepsen-ovr-snaps/" bucket "/" key "/d" drive-idx)) "\n"
                                        (slot-script slot) "\n")))]
               (c/su (c/exec :bash :-c script)))))]
      (when-not (every? #(string? (get results %)) (keys by-node))
        (throw (ex-info "Missing overwrite node response" {:key key :nodes (keys results)})))
      results)))

(def ^:private overwrite-generation
  ;; Each probe is a single, non-inline PUT. Never choose an arbitrary old UUID.
  "generation() {
     local parts=(\"$1\"/*/part.1)
     [[ -s \"$1/xl.meta\" && ${#parts[@]} == 1 && -s ${parts[0]} ]]
     uuid=${parts[0]%/part.1}
     uuid=${uuid##*/}
     [[ $uuid =~ ^[[:xdigit:]]{8}(-[[:xdigit:]]{4}){3}-[[:xdigit:]]{12}$ ]]
   }
")

(defn- snapshot-gen-on-slots!
  "Snapshot each drive's unversioned xl.meta and its physical part.1 shard."
  [test slots bucket key gen-tag]
  (overwrite-on-slots!
   test slots bucket key
   (fn [_]
     (str overwrite-generation
          "generation \"$obj\"
           snap=\"$base/" gen-tag "\"
           rm -rf \"$snap\"
           mkdir -p \"$snap\"
           cp -p \"$obj/xl.meta\" \"$snap/\"
           cp -a \"$obj/$uuid\" \"$snap/\"
           rm -f \"$snap/$uuid/xl.meta.bkp\" \"$snap/$uuid/xl.meta.overwrite-aborted\"
           cmp \"$obj/xl.meta\" \"$snap/xl.meta\"
           cmp \"$obj/$uuid/part.1\" \"$snap/$uuid/part.1\""))))

(defn- stage-overwrite-split!
  "Install the selected generation per slot. Rollback proof is the two raw SHA-256
  digests of live xl.meta and xl.meta.bkp in that order."
  [test aborted-slots surviving-slots bucket key
   {:keys [live-gen surviving-gen backup-gen write-receipt?]}]
  (when-not (and (seq aborted-slots) (seq surviving-slots))
    (throw (ex-info "Overwrite split requires both sides" {:key key})))
  (overwrite-on-slots!
   test (concat (map #(assoc % :aborted? true) aborted-slots) surviving-slots) bucket key
   (fn [{:keys [aborted? live backup]}]
     (str overwrite-generation
          "src=\"$base/" (or live (if aborted? live-gen surviving-gen)) "\"
           generation \"$src\"
           live=$uuid
           test -d \"$obj\"\n"
          (when aborted?
            (str "prev=\"$base/" (or backup backup-gen) "\"
                  generation \"$prev\"
                  [[ $live != \"$uuid\" ]]
                  backup=\"$obj/$uuid\"\n"))
          "find \"$obj\" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
           cp -p \"$src/xl.meta\" \"$obj/\"
           cp -a \"$src/$live\" \"$obj/\"
           cmp \"$src/xl.meta\" \"$obj/xl.meta\"
           cmp \"$src/$live/part.1\" \"$obj/$live/part.1\"\n"
          (when aborted?
            (str "cp -a \"$prev/$uuid\" \"$obj/\"
                  cp -p \"$prev/xl.meta\" \"$backup/xl.meta.bkp\"
                  cmp \"$prev/xl.meta\" \"$backup/xl.meta.bkp\"
                  cmp \"$prev/$uuid/part.1\" \"$backup/part.1\"\n"
                 (when write-receipt?
                   ;; Inherit the service's metadata owner/mode even under root umask 077.
                   "proof=\"$base/proof\"
                    cp -p \"$src/xl.meta\" \"$proof\"
                    hex=$(sha256sum \"$obj/xl.meta\" \"$backup/xl.meta.bkp\" | cut -c1-64 | tr -d '\\n')
                    [[ ${#hex} == 128 ]]
                    for ((i=0; i<128; i+=2)); do printf '%b' \"\\\\x${hex:i:2}\"; done > \"$proof\"
                    test \"$(wc -c < \"$proof\")\" -eq 64
                    cp -p \"$proof\" \"$backup/xl.meta.overwrite-aborted\"\n")))))))

(defn- clock-skew-slots
  "Recreate the unwitnessed three-generation split from #9892. Only a
  minority holds stale V1. V2 could have committed on the first two groups
  before a backwards-clock overwrite replaced it on the first group."
  [slots {:keys [drives rq wq]}]
  (let [n (min (quot drives 3) (- drives wq) (dec rq))
        live-end (- drives n)]
    (when-not (and (pos? n) (= (count slots) drives) (< (- live-end n) wq))
      (throw (ex-info "Cannot stage an unwitnessed overwrite split" {:drives drives :rq rq :wq wq})))
    [(mapv (fn [i slot]
             (if (< i n)
               (assoc slot :live "skew" :backup "v2")
               (assoc slot :live "v2" :backup "v1")))
           (range live-end) (take live-end slots))
     (drop live-end slots)]))

(defn- read-after-split!
  "Only a server-side quorum/availability response can demonstrate refusal.
  A lost transport reply or an unexpected service error is inconclusive."
  [conn bucket k]
  (try
    {:found? true :failed-closed? false :returned-sha256 (:sha256 (s3/get-object! conn bucket k))}
    (catch Exception e
      (let [{:keys [status code]} (s3/classify-exception e)]
        (if (and (#{500 503} status)
                 (#{"ServiceUnavailable" "SlowDown" "SlowDownRead" "InternalError"} code))
          {:found? false :failed-closed? true :code code :status status}
          (throw e))))))

(defn- scan-overwrite-residue!
  "An unavailable drive or a missing object is not evidence of a clean heal."
  [test slots bucket key]
  (try
    (let [results (overwrite-on-slots!
                   test slots bucket key
                   (constantly "test -s \"$obj/xl.meta\"
                                parts=(\"$obj\"/*/part.1)
                                test -s \"${parts[0]}\"
                                find \"$obj\" -type f -name 'xl.meta.bkp' -print | sed 's/^/BKP|/'
                                find \"$obj\" -type f -name 'xl.meta.overwrite-aborted' -print | sed 's/^/RCPT|/'"))
          paths (fn [prefix]
                  (vec (for [[node raw] results
                             line (str/split-lines raw)
                             :when (str/starts-with? line prefix)]
                         (str node ":" (subs line (count prefix))))))]
      {:residue-checked? true
       :residual-backup-files (paths "BKP|")
       :residual-receipt-files (paths "RCPT|")})
    (catch Exception e
      {:residue-checked? false
       :residue-errors [{:key key :message (.getMessage e)}]
       :residual-backup-files [] :residual-receipt-files []})))

(defn wait-overwrite-residue-cleared!
  "Verify that `<bucket>/<key>` has zero `xl.meta.bkp` or
  `xl.meta.overwrite-aborted` residue after object-scoped heal. Returns
  immediately when clean; otherwise polls up to `max-wait-ms` (default 5000ms,
  sleeping `poll-ms` between scans) while invoking optional `reheal-fn` once
  if async rollback cleanup is still finishing."
  ([test slots bucket key]
   (wait-overwrite-residue-cleared! test slots bucket key {}))
  ([test slots bucket key {:keys [max-wait-ms poll-ms reheal-fn]
                           :or {max-wait-ms 5000 poll-ms 500}}]
   (let [deadline (+ (System/currentTimeMillis) (long max-wait-ms))
         sleep-ms (max 0 (long poll-ms))]
     (loop [attempt 1
            rehealed? false]
       (let [residue (scan-overwrite-residue! test slots bucket key)
             clean? (and (:residue-checked? residue)
                         (empty? (:residual-backup-files residue))
                         (empty? (:residual-receipt-files residue)))]
         (if (or clean? (>= (System/currentTimeMillis) deadline))
           residue
           (do
             (when (and reheal-fn (not rehealed?) (= attempt 2))
               (try (reheal-fn) (catch Throwable _ nil)))
             (when (pos? sleep-ms)
               (Thread/sleep sleep-ms))
             (recur (inc attempt) (or rehealed? (= attempt 2))))))))))

(defn- deny-overwrite-drive!
  [test saved-modes [node dir :as slot]]
  (let [result (c/on-nodes test [node]
                 (fn [_ _]
                   (c/sudo rdb/daemon-user (c/exec :test :-x dir))
                   (c/su
                    (let [mode (str/trim (c/exec :stat :-c "%a" dir))]
                      (when-not (re-matches #"[0-7]{1,4}" mode)
                        (throw (ex-info "Missing original drive mode" {:slot slot})))
                      ;; The SSH reply can be lost after chmod took effect.
                      (swap! saved-modes assoc slot mode)
                      (c/exec :chmod "0000" dir)))
                   (c/sudo rdb/daemon-user (c/exec :test :! :-x dir))
                   :denied))]
    (when-not (= :denied (get result node))
      (throw (ex-info "Drive denial not confirmed" {:slot slot})))))

(defn- restore-overwrite-drive!
  [test [node dir :as slot] mode]
  (let [result (c/on-nodes test [node]
                 (fn [_ _]
                   (c/su (c/exec :chmod mode dir))
                   (c/sudo rdb/daemon-user (c/exec :test :-x dir))
                   (c/su (str/trim (c/exec :stat :-c "%a" dir)))))]
    (when-not (= mode (get result node))
      (throw (ex-info "Original drive mode not confirmed" {:slot slot :expected mode})))))

(defn- sub-w-put!
  "Record an HTTP refusal separately from a lost reply. Neither proves that
  the server did not commit the request."
  [put!]
  (try
    (assoc (select-keys (put!) [:sha256 :etag]) :outcome :acknowledged)
    (catch Exception e
      (let [{:keys [status code] :as error} (s3/classify-exception e)
            rejected? (and (= 503 status)
                           (#{"ServiceUnavailable" "XMinioWriteQuorum" "XMinioInsufficientWriteQuorum"
                              "ErasureWriteQuorum" "InsufficientWriteQuorum"} code))]
        (assoc error :outcome (if rejected? :http-rejected :indeterminate))))))

(defn- attempt-overwrite-split!
  [test targets put!]
  (let [saved-modes (atom {})
        denied (atom [])
        restored (atom [])
        restore-errors (atom {})
        attempt (try
                  (doseq [slot targets]
                    (deny-overwrite-drive! test saved-modes slot)
                    (swap! denied conj slot))
                  (sub-w-put! put!)
                  (catch Exception e
                    {:outcome :not-attempted :message (ex-message e)})
                  (finally
                    ;; Always try every touched slot, even if one restoration fails.
                    (doseq [[slot mode] @saved-modes]
                      (try
                        (restore-overwrite-drive! test slot mode)
                        (swap! restored conj slot)
                        (catch Exception e
                          (swap! restore-errors assoc slot (ex-message e)))))))]
    {:faulted-slots @denied :restored-slots @restored :restore-errors @restore-errors
     :sub-w-attempt attempt}))

(defrecord UnversionedOverwriteRecoveryClient [conn http node endpoint base-bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :node node
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [first-node (first (:nodes test))
              c (node-client test first-node)
              unver-bkt base-bucket
              ver-tag-bkt (str base-bucket "-ver-tags")]
          (try
            (s3/ensure-bucket! c unver-bkt :versioned? false)
            (s3/ensure-bucket! c ver-tag-bkt :versioned? true)
            (swap! state assoc
                   :unver-bucket unver-bkt
                   :ver-tag-bucket ver-tag-bkt
                   :versioned-tagged []
                   :witnessed-keys #{}
                   :setup-done? true)
            (finally
              (s3/close-client! c)))))))

  (invoke! [_ test op]
    (let [unver-bkt (or (:unver-bucket @state) base-bucket)
          ver-tag-bkt (or (:ver-tag-bucket @state) (str base-bucket "-ver-tags"))
          heal-lock (or (:heal-lock @state) state)
          probe-id (or (get-in op [:value :probe-id])
                       (:probe-seq (swap! state update :probe-seq (fnil inc 0))))
          topo-kw (:topology test :4x1)
          non-inline-size (topo/non-inline-object-bytes topo-kw false)
          slots (cluster-drive-slots test)
          {:keys [sub-w-count drives rq wq ec2-2plus2?] :as geom} (overwrite-split-geometry test)
          aborted-slots (vec (take sub-w-count slots))
          surviving-slots (vec (drop sub-w-count slots))
          remote-node (or (last (:nodes test)) node)
          remote-ep (topo/endpoint-url remote-node (:s3-port test 9000))]
      (case (:f op)
        :overwrite-put
        ;; Distinct keys keep the last acknowledged overwrite unambiguous
        ;; even when another worker loses contact with a coordinator.
        (let [k (str "ovr-put-" probe-id)
              seed (+ 601 (* 10 probe-id))]
          (try
            (s3/put-object! conn unver-bkt k (s3/deterministic-payload-bytes seed non-inline-size))
            (let [r (s3/put-object! conn unver-bkt k (s3/deterministic-payload-bytes (inc seed) non-inline-size))]
              (swap! state assoc-in [:expected-objects k] {:sha256 (:sha256 r)})
              (assoc op :type :ok :value {:key k :endpoint endpoint :sha256 (:sha256 r)}))
            (catch Exception e
              (write-err op e))))

        :witnessed-overwrite-heal-probe
        ;; Witnessed xl.meta.overwrite-aborted split -> remote incarnation-bound admin heal -> V1 + 0 residue
        (let [k (str "ovr-witnessed-" probe-id)
              p1 (s3/deterministic-payload-bytes (+ 101 (* 10 probe-id)) non-inline-size)
              p2 (s3/deterministic-payload-bytes (+ 102 (* 10 probe-id)) non-inline-size)]
          (try
            (let [r1 (s3/put-object! conn unver-bkt k p1)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v1")
                  _ (s3/put-object! conn unver-bkt k p2)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v2")
                  _ (stage-overwrite-split! test aborted-slots surviving-slots unver-bkt k
                                            {:live-gen "v2" :surviving-gen "v1" :backup-gen "v1"
                                             :write-receipt? true})
                  heal-opts {:http http
                             :endpoint remote-ep
                             :bucket unver-bkt
                             :prefix k
                             :recursive? false
                             :scan-mode 1
                             :access-key (:access-key test)
                             :secret-key (:secret-key test)
                             :timeout-ms 5000 :wait-timeout-ms 30000}
                  heal-resp (serialized-wait-bucket-heal! heal-lock heal-opts)
                  heal-ok? (and (number? (:status heal-resp)) (<= 200 (:status heal-resp) 299))
                  obs (observe-object conn unver-bkt k)
                  residue (wait-overwrite-residue-cleared!
                           test slots unver-bkt k
                           {:max-wait-ms 5000
                            :poll-ms 500
                            :reheal-fn #(serialized-wait-bucket-heal! heal-lock heal-opts)})]
              (swap! state (fn [s]
                             (-> s
                                 (assoc-in [:expected-objects k] {:sha256 (:sha256 r1)})
                                 (update :witnessed-keys (fnil conj #{}) k))))
              (assoc op :type :ok
                     :value (merge residue
                                   {:key k
                                    :sub-w-count sub-w-count
                                    :rq rq
                                    :wq wq
                                    :remote-heal-endpoint remote-ep
                                    :v1-sha256 (:sha256 r1)
                                    :actual-sha256 (:sha256 obs)
                                    :found? (boolean (:found? obs))
                                    :heal-succeeded? heal-ok?
                                    :heal-status (:status heal-resp)})))
            (catch Throwable e
              (write-err op e))))

        :unwitnessed-clock-skew-probe
        ;; Unwitnessed clock-skew V2->V1 split -> MUST fail closed (never roll back to V1!)
        (let [k (str "ovr-clockskew-" probe-id)
              p1 (s3/deterministic-payload-bytes (+ 201 (* 10 probe-id)) non-inline-size)
              p2 (s3/deterministic-payload-bytes (+ 202 (* 10 probe-id)) non-inline-size)
              p-skew (s3/deterministic-payload-bytes (+ 203 (* 10 probe-id)) non-inline-size)
              [with-backup stale] (clock-skew-slots slots geom)]
          (try
            (let [r1 (s3/put-object! conn unver-bkt k p1)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v1")
                  ;; Use three real embedded metadata timestamps. Changing the
                  ;; filesystem mtime alone does not alter the version order.
                  _ (s3/put-object! conn unver-bkt k p-skew)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "skew")
                  r2 (s3/put-object! conn unver-bkt k p2)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v2")
                  _ (stage-overwrite-split! test with-backup stale unver-bkt k
                                            {:surviving-gen "v1" :write-receipt? false})
                  heal (serialized-wait-bucket-heal! heal-lock
                                                     {:http http :endpoint remote-ep :bucket unver-bkt
                                                      :prefix k :recursive? false :scan-mode 1
                                                      :access-key (:access-key test) :secret-key (:secret-key test)
                                                      :timeout-ms 5000 :wait-timeout-ms 15000})
                  _ (when-not (<= 200 (:status heal 0) 299)
                      (throw (ex-info "Overwrite heal request failed" {:status (:status heal)})))
                  read-res (read-after-split! conn unver-bkt k)]
              (assoc op :type :ok
                     :value (merge read-res
                                   {:key k
                                    :v1-sha256 (:sha256 r1)
                                    :v2-sha256 (:sha256 r2)
                                    :rolled-back-to-v1? (and (:found? read-res)
                                                             (= (:returned-sha256 read-res) (:sha256 r1)))})))
            (catch Throwable e
              (write-err op e))))

        :consecutive-failed-overwrite-probe
        ;; Consecutive V4->V3 (rq < wq) split -> MUST fail closed (never resurrect uncommitted V3!)
        (let [k (str "ovr-consec-v4v3-" probe-id)
              p1 (s3/deterministic-payload-bytes (+ 301 (* 10 probe-id)) non-inline-size)
              p2 (s3/deterministic-payload-bytes (+ 302 (* 10 probe-id)) non-inline-size)
              p3 (s3/deterministic-payload-bytes (+ 303 (* 10 probe-id)) non-inline-size)
              p4 (s3/deterministic-payload-bytes (+ 304 (* 10 probe-id)) non-inline-size)]
          (try
            (let [_ (s3/put-object! conn unver-bkt k p1)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v1")
                  r2 (s3/put-object! conn unver-bkt k p2)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v2")
                  r3 (s3/put-object! conn unver-bkt k p3)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v3")
                  r4 (s3/put-object! conn unver-bkt k p4)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v4")
                  _ (stage-overwrite-split! test aborted-slots surviving-slots unver-bkt k
                                            {:live-gen "v4" :surviving-gen "v2" :backup-gen "v3"
                                             :write-receipt? true})
                  heal (serialized-wait-bucket-heal! heal-lock
                                                     {:http http :endpoint remote-ep :bucket unver-bkt
                                                      :prefix k :recursive? false :scan-mode 1
                                                      :access-key (:access-key test) :secret-key (:secret-key test)
                                                      :timeout-ms 5000 :wait-timeout-ms 15000})
                  _ (when-not (<= 200 (:status heal 0) 299)
                      (throw (ex-info "Overwrite heal request failed" {:status (:status heal)})))
                  read-res (read-after-split! conn unver-bkt k)]
              (assoc op :type :ok
                     :value (merge read-res
                                   {:key k
                                    :rq rq :wq wq
                                    :v2-sha256 (:sha256 r2)
                                    :v3-sha256 (:sha256 r3)
                                    :v4-sha256 (:sha256 r4)
                                    :committed-shas [(:sha256 r2) (:sha256 r4)]
                                    :resurrected-v3? (and (:found? read-res)
                                                          (= (:returned-sha256 read-res) (:sha256 r3)))})))
            (catch Throwable e
              (write-err op e))))

        :delayed-undo-race-probe
        ;; Delayed undo racing newer PUT + PutObjectTagging -> newer PUT & tags MUST survive!
        (let [k (str "ovr-race-undo-" probe-id)
              p1 (s3/deterministic-payload-bytes (+ 401 (* 10 probe-id)) non-inline-size)
              p2 (s3/deterministic-payload-bytes (+ 402 (* 10 probe-id)) non-inline-size)
              p-new (s3/deterministic-payload-bytes (+ 403 (* 10 probe-id)) non-inline-size)
              tags {"race" "post-undo" "owner" "jepsen"}]
          (try
            (let [r1 (s3/put-object! conn unver-bkt k p1)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v1")
                  _ (s3/put-object! conn unver-bkt k p2)
                  _ (snapshot-gen-on-slots! test slots unver-bkt k "v2")
                  _ (stage-overwrite-split! test aborted-slots surviving-slots unver-bkt k
                                            {:live-gen "v2" :surviving-gen "v1" :backup-gen "v1"
                                             :write-receipt? true})
                  heal-fut (future
                             (try
                               (serialized-wait-bucket-heal! heal-lock
                                                             {:http http :endpoint remote-ep :bucket unver-bkt
                                                              :prefix k :recursive? false :scan-mode 1
                                                              :access-key (:access-key test) :secret-key (:secret-key test)
                                                              :wait-timeout-ms 20000})
                               (catch Throwable _ nil)))
                  r-new (s3/put-object! conn unver-bkt k p-new)
                  _ (s3/put-object-tagging! conn unver-bkt k tags)
                  _ (deref heal-fut 25000 nil)
                  g (s3/get-object! conn unver-bkt k)
                  h (s3/head-object! conn unver-bkt k)
                  actual-tags (s3/get-object-tagging! conn unver-bkt k)]
              (swap! state assoc-in [:expected-objects k] {:sha256 (:sha256 r-new)})
              (assoc op :type :ok
                     :value {:key k
                             :older-sha256 (:sha256 r1)
                             :newer-sha256 (:sha256 r-new)
                             :actual-sha256 (:sha256 g)
                             :clobbered-to-older? (= (:sha256 g) (:sha256 r1))
                             :expected-tag-count (count tags)
                             :get-tag-count (:tag-count g)
                             :head-tag-count (:tag-count h)
                             :expected-tags tags
                             :actual-tags actual-tags}))
            (catch Throwable e
              (write-err op e))))

        :versioned-tag-seed
        ;; Seed versioned tagged objects to verify GET/HEAD :tag-count across cluster restart
        (let [k "ver-tagged-0"
              tags-v1 {"stage" "v1" "audit" "pr9892"}
              tags-v2 {"stage" "v2" "audit" "pr9892" "tier" "hot"}]
          (try
            (let [r1 (s3/put-object! conn ver-tag-bkt k "ver-tagged-payload-v1")
                  _ (s3/put-object-tagging! conn ver-tag-bkt k tags-v1 :version-id (:version-id r1))
                  r2 (s3/put-object! conn ver-tag-bkt k "ver-tagged-payload-v2")
                  _ (s3/put-object-tagging! conn ver-tag-bkt k tags-v2 :version-id (:version-id r2))
                  g1 (s3/get-object! conn ver-tag-bkt k :version-id (:version-id r1))
                  h1 (s3/head-object! conn ver-tag-bkt k :version-id (:version-id r1))
                  g2 (s3/get-object! conn ver-tag-bkt k :version-id (:version-id r2))
                  h2 (s3/head-object! conn ver-tag-bkt k :version-id (:version-id r2))
                  entries [{:key k :version-id (:version-id r1) :expected-sha256 (:sha256 r1)
                            :expected-tag-count (count tags-v1) :expected-tags tags-v1}
                           {:key k :version-id (:version-id r2) :expected-sha256 (:sha256 r2)
                            :expected-tag-count (count tags-v2) :expected-tags tags-v2}]]
              (swap! state assoc :versioned-tagged entries)
              (assoc op :type :ok
                     :value {:bucket ver-tag-bkt
                             :seeded-versions (count entries)
                             :pre-restart-tag-counts [{:version-id (:version-id r1)
                                                       :get-tag-count (:tag-count g1)
                                                       :head-tag-count (:tag-count h1)}
                                                      {:version-id (:version-id r2)
                                                       :get-tag-count (:tag-count g2)
                                                       :head-tag-count (:tag-count h2)}]}))
            (catch Throwable e
              (write-err op e))))

        :ec2-split-slowtail-probe
        ;; EC:2 2+2 split slowtail (:4x1/:2x2/:1x4) & generalized sub-W rejection + convergence
        (let [k (str "ovr-ec2-slowtail-" probe-id)
              p-init (s3/deterministic-payload-bytes (+ 501 (* 10 probe-id)) non-inline-size)
              p-subw (s3/deterministic-payload-bytes (+ 502 (* 10 probe-id)) non-inline-size)
              p-final (s3/deterministic-payload-bytes (+ 503 (* 10 probe-id)) non-inline-size)
              required (inc (- drives wq))
              targets (mapv (juxt :node :dir) (take required slots))
              evidence (assoc geom :key k :required-offline required :target-slots targets)]
          (if-not (and (seq (:nodes test)) (= drives (count slots))
                       (apply distinct? (map topo/node-name (:nodes test)))
                       (pos? required) (= required (count targets)))
            (assoc op :type :info :error :invalid-drive-geometry :value evidence)
            (try
              (s3/put-object! conn unver-bkt k p-init)
              (let [split (attempt-overwrite-split! test targets #(s3/put-object! conn unver-bkt k p-subw))
                    result (merge evidence split)
                    outcome (get-in result [:sub-w-attempt :outcome])]
                (cond
                  ;; A successful sub-W write is conclusive even if cleanup failed.
                  (= :acknowledged outcome)
                  (assoc op :type :ok :value (assoc result :sub-w-write-acknowledged? true))

                  (seq (:restore-errors result))
                  (assoc op :type :info :error :drive-restore-failed :value result)

                  (not= :http-rejected outcome)
                  (assoc op :type :info :error :unconfirmed-sub-w-rejection :value result)

                  :else
                  (try
                    (Thread/sleep 400)
                    (let [r-final (s3/put-object! conn unver-bkt k p-final)
                          _ (swap! state assoc-in [:expected-objects k] {:sha256 (:sha256 r-final)})
                          _ (try (serialized-wait-bucket-heal! heal-lock
                                                               {:http http :endpoint remote-ep :bucket unver-bkt
                                                                :prefix k :recursive? false :scan-mode 1
                                                                :access-key (:access-key test) :secret-key (:secret-key test)
                                                                :wait-timeout-ms 20000})
                                 (catch Throwable _ nil))
                          endpoint-shas
                          (into {}
                                (for [n (:nodes test)]
                                  (let [ep (topo/endpoint-url n (:s3-port test 9000))
                                        nc (node-client test n)]
                                    (try
                                      [ep (:sha256 (retry-transient-read! #(observe-object nc unver-bkt k)))]
                                      (finally (s3/close-client! nc))))))]
                      (assoc op :type :ok
                             :value (assoc result :expected-sha256 (:sha256 r-final)
                                           :sub-w-write-acknowledged? false
                                           :endpoint-shas endpoint-shas
                                           :converged? (= #{(:sha256 r-final)} (set (vals endpoint-shas))))))
                    (catch Throwable e
                      (write-err (assoc op :value result) e)))))
              (catch Throwable e
                (write-err (assoc op :value evidence) e)))))

        :overwrite-restart-barrier
        (try
          (if (seq (:nodes test))
            (let [processes #(c/on-nodes test (:nodes test)
                                         (fn [_ _] (c/su (rdb/node-process!))))
                  before (processes)
                  r (rdb/reconfigure-and-restart-cluster! test {})
                  after (processes)
                  restarted? (every? (fn [n] (and (get before n) (get after n)
                                                  (not= (get before n) (get after n))))
                                     (:nodes test))]
              (assoc op :type :ok :value (assoc r :restarted? restarted?
                                                :before-processes before :after-processes after)))
            (assoc op :type :ok :value {:restarted? false :reason :no-nodes}))
          (catch Throwable e
            (read-err op e)))

        :versioned-tag-restart-verify
        (try
          (let [entries (:versioned-tagged @state)
                checked
                (mapv (fn [{:keys [key version-id expected-sha256 expected-tag-count expected-tags]}]
                        (try
                          (let [g (retry-transient-read! #(s3/get-object! conn ver-tag-bkt key :version-id version-id))
                                h (retry-transient-read! #(s3/head-object! conn ver-tag-bkt key :version-id version-id))
                                t (retry-transient-read! #(s3/get-object-tagging! conn ver-tag-bkt key :version-id version-id))]
                            {:key key
                             :version-id version-id
                             :found? true
                             :expected-sha256 expected-sha256
                             :actual-sha256 (:sha256 g)
                             :expected-tag-count expected-tag-count
                             :get-tag-count (:tag-count g)
                             :head-tag-count (:tag-count h)
                             :expected-tags expected-tags
                             :actual-tags t})
                          (catch Throwable e
                            (if (= :not-found (:class (s3/classify-exception e)))
                              {:key key :version-id version-id :found? false
                               :expected-sha256 expected-sha256
                               :expected-tag-count expected-tag-count
                               :expected-tags expected-tags}
                              (throw e)))))
                      entries)]
            (assoc op :type :ok :value {:endpoint endpoint :versions checked}))
          (catch Throwable e
            (assoc (read-err op e) :endpoint endpoint)))

        :overwrite-final-verify
        (try
          (let [expected-keys (keys (:expected-objects @state))
                objects (into {} (for [k expected-keys]
                                   [k (retry-transient-read! #(observe-object conn unver-bkt k))]))
                witnessed-ks (let [ks (seq (:witnessed-keys @state))]
                               (if ks (vec (sort ks)) ["ovr-witnessed-0"]))
                scans (mapv #(scan-overwrite-residue! test slots unver-bkt %) witnessed-ks)
                residue {:residue-checked? (boolean (and (seq scans) (every? :residue-checked? scans)))
                         :residue-errors (vec (mapcat :residue-errors scans))
                         :residual-backup-files (vec (mapcat :residual-backup-files scans))
                         :residual-receipt-files (vec (mapcat :residual-receipt-files scans))}]
            (assoc op :type :ok
                   :value (merge residue
                                 {:endpoint endpoint
                                  :objects objects})))
          (catch Throwable e
            (assoc (read-err op e) :endpoint endpoint))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn unversioned-overwrite-recovery-workload
  "Exercises PR `#9892` unversioned sub-W overwrite split recovery (witnessed
  `xl.meta.overwrite-aborted` via remote incarnation-bound admin heal,
  unwitnessed clock-skew `V2->V1` fail-closed, consecutive `V4->V3` `rq < wq`
  fail-closed, delayed undo racing newer PUT/tagging), versioned tagged
  GET/HEAD `:tag-count` survival across cluster restart, and EC:2 `2+2` split
  slowtail (`:4x1`/`:2x2`/`:1x4`)."
  [opts]
  (when (or (< 1 (or (:pools opts) 1))
            (< 1 (get-in topo/topologies [(:topology opts) :set-count] 1))
            (< (get-in topo/topologies [(:topology opts) :drives] 4) 3))
    (throw (IllegalArgumentException.
            "Overwrite recovery requires one pool with one erasure set of at least three drives.")))
  (when (and (:concurrency opts) (< (:concurrency opts) (count (:nodes opts))))
    (throw (IllegalArgumentException.
            "Overwrite recovery requires at least one worker per node for final verification.")))
  (let [seq-n (atom 0)
        next-id (fn [] (swap! seq-n inc))
        state (atom {:versioned-tagged []
                     :expected-objects {}
                     :witnessed-keys #{}
                     :heal-lock (Object.)})
        mk-probe (fn [f]
                   (fn [_ _]
                     {:type :invoke :f f :value {:probe-id (next-id)}}))
        probes [(gen/once {:type :invoke :f :versioned-tag-seed})
                (gen/once {:type :invoke :f :witnessed-overwrite-heal-probe :value {:probe-id (next-id)}})
                (gen/once {:type :invoke :f :unwitnessed-clock-skew-probe :value {:probe-id (next-id)}})
                (gen/once {:type :invoke :f :consecutive-failed-overwrite-probe :value {:probe-id (next-id)}})
                (gen/once {:type :invoke :f :delayed-undo-race-probe :value {:probe-id (next-id)}})]]
    {:client (UnversionedOverwriteRecoveryClient. nil nil nil nil (:bucket opts) state)
     ;; Never let the timed, faulted workload truncate a required probe.
     :warmup-generator (apply gen/phases probes)
     :generator (gen/mix [(mk-probe :overwrite-put)
                          (gen/mix [(mk-probe :witnessed-overwrite-heal-probe)
                                    (mk-probe :unwitnessed-clock-skew-probe)
                                    (mk-probe :consecutive-failed-overwrite-probe)
                                    (mk-probe :delayed-undo-race-probe)])])
     :final-generator (gen/phases
                       ;; Run drive-faulting EC:2 split slowtail probe in its own isolated
                       ;; single-threaded phase after concurrent probes drain so chmod 000
                       ;; never disrupts other workers.
                       (gen/once {:type :invoke :f :ec2-split-slowtail-probe :value {:probe-id (next-id)}})
                       (gen/once {:type :invoke :f :overwrite-restart-barrier})
                       (gen/each-node (gen/once {:type :invoke :f :versioned-tag-restart-verify}))
                       (gen/each-node (gen/once {:type :invoke :f :overwrite-final-verify})))
     :checker (rcheck/unversioned-overwrite-recovery-checker)}))

(def storage-workloads
  {:crash-recovery                 crash-recovery-workload
   :bitrot-heal                    bitrot-heal-workload
   :batch-delete                   batch-delete-workload
   :dlock-cache-coherence          dlock-cache-coherence-workload
   :bucket-lifecycle               bucket-lifecycle-workload
   :hdd-slow-disk                  hdd-slow-disk-workload
   :unversioned-overwrite-recovery unversioned-overwrite-recovery-workload})
