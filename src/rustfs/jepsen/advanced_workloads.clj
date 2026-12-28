(ns rustfs.jepsen.advanced-workloads
  "Eleven advanced chaos, upgrade, multi-pool, provenance, quota, HTTP/2 lock-RPC,
  S3 Tables, dual-site bulk-purge, adversarial WORM, fresh-cluster MRF, and
  windowed bulk-delete S3C-1307 workloads for RustFS Jepsen verification:
    1. :rolling-upgrade-rollback          (#6747, #5922, #8003, #9815, #9892)
    2. :cross-pool-lock-and-dual-commit   (#9081, --pools 2)
    3. :ec1-rejoin-and-double-fault       (#9480, #8953, #9474, #9815)
    4. :donor-shard-provenance
    5. :quota-v2-sharded-chaos            (#9807)
    6. :slow-lock-rpc-h2-chaos            (#7962, #9811, #8843)
    7. :s3-tables-rename-chaos            (#9421, #8993)
    8. :versioned-site-repl-bulk-purge    (dual-3x2, #9068, #9670)
    9. :worm-adversarial-chaos
   10. :fresh-cluster-mrf-no-legacy-storm (#9810, #9790)
   11. :bulk-delete-windowed-s3c1307      (#9707, #9893, #9892-B4)"
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.advanced-checkers :as acheck]
            [rustfs.jepsen.conditional-cas :as ccas]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.repl-delete-marker :as rdm]
            [rustfs.jepsen.replacement-timeout :as replacement]
            [rustfs.jepsen.rolling-upgrade-cas :as rucas]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.io IOException]
           [java.nio.charset StandardCharsets]
           [java.time Instant]
           [java.time.temporal ChronoUnit]
           [java.util.concurrent.locks ReentrantReadWriteLock]
           [software.amazon.awssdk.core.exception SdkClientException]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- node-client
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

(defn- observe-object [conn bucket key & {:keys [version-id]}]
  (try
    (let [{:keys [sha256 etag bytes]} (s3/get-object! conn bucket key :version-id version-id)]
      {:found? true :sha256 sha256 :etag etag :size (alength ^bytes bytes)})
    (catch Throwable e
      (if (= :not-found (:class (s3/classify-exception e)))
        {:found? false}
        (throw e)))))

(defn- probe-cluster-health [http endpoint timeout-ms]
  (try
    (let [r1 (admin/health-cluster! {:http http :endpoint endpoint :read? false :timeout-ms timeout-ms})
          r2 (try (admin/health-cluster! {:http http :endpoint endpoint :read? true :timeout-ms timeout-ms})
                  (catch Throwable _ {:status 0}))]
      {:cluster-status (:status r1)
       :read-status (:status r2)})
    (catch Throwable _
      {:cluster-status 0 :read-status 0})))

(defn transient-transport-error?
  "True when `e` is a transient client/socket/keep-alive transport error
  (such as `SdkClientException` 'failed to respond', `Connection reset`, or
  `NoHttpResponseException`) after a cluster restart, never an `S3Exception`."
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

(defn retry-transient-read!
  "Invoke idempotent read `f`, retrying up to `max-attempts` (default 5) with
  `delay-ms` (default 500ms) sleep on transient keep-alive/socket transport errors."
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

(defn- fetch-leaked-locks
  ([http test endpoint bucket-prefixes]
   (fetch-leaked-locks http test endpoint bucket-prefixes {}))
  ([http test endpoint bucket-prefixes {:keys [max-attempts poll-ms]
                                        :or {max-attempts 5 poll-ms 500}}]
   (admin/poll-leaked-locks! {:http http
                              :endpoint endpoint
                              :access-key (:access-key test)
                              :secret-key (:secret-key test)
                              :bucket-prefixes bucket-prefixes
                              :timeout-ms (:request-timeout-ms test 5000)
                              :max-attempts max-attempts
                              :poll-ms poll-ms
                              :filter-lock-types? true})))

;; ---------------------------------------------------------------------------
;; 1. Rolling Upgrade & Rollback Workload (`:rolling-upgrade-rollback`)
;; ---------------------------------------------------------------------------

(defn- key-lock-for
  "Return a shared per-key monitor Object stored under `[:key-locks k]` in `state-atom`."
  [state-atom k]
  (or (get-in @state-atom [:key-locks k])
      (locking state-atom
        (or (get-in @state-atom [:key-locks k])
            (let [lk (Object.)]
              (swap! state-atom assoc-in [:key-locks k] lk)
              lk)))))

(defrecord RollingUpgradeClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :upgrade-put
      (let [{:keys [key body]} (:value op)
            expected-sha (s3/sha256-hex body)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key body)]
            (assoc op :type :ok :value {:key key :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :sha256 expected-sha})
                res)))))

      :upgrade-get
      (let [k (get-in op [:value :key])]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket k)]
            (assoc op :type :ok :value {:key k :found? true :status 200 :sha256 sha256}))
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (cond
                (= :not-found class)
                (assoc op :type :ok :value {:key k :found? false :status 404})

                (= 503 status)
                (assoc op :type :fail
                       :value {:key k :status 503 :code code :http-503? true}
                       :error [class status code message])

                :else
                (assoc op :type :fail :error [class status code message]))))))

      :upgrade-delete
      (let [k (get-in op [:value :key])]
        (swap! state update :keys conj k)
        (try
          (s3/delete-object! conn bucket k)
          (assoc op :type :ok :value {:key k})
          (catch Throwable e
            (write-err op e))))

      :cluster-health-probe
      (let [{:keys [cluster-status read-status]} (probe-cluster-health http endpoint (:request-timeout-ms test 5000))]
        (if (pos? cluster-status)
          (assoc op :type :ok :value {:endpoint endpoint
                                      :cluster-status cluster-status
                                      :read-status read-status
                                      :quorum-holds? true})
          (assoc op :type :fail :error [:health-endpoint-unreachable endpoint])))

      :upgrade-overwrite-and-tag
      ;; Mixed-version overwrite undo safety + :tag-count survival across rolling restarts (#9892).
      ;; Serialize per key across concurrent workers so put -> put-tagging -> get/head/get-tagging
      ;; -> swap! state execute atomically for each shared `upg-ovr-tag-{0..2}` key.
      (let [{:keys [key body-v1 body-v2 tags]} (:value op)
            tags-map (or tags {"upgrade-stage" "mixed" "owner" "jepsen"})
            expected-tag-count (count tags-map)]
        (locking (key-lock-for state key)
          (try
            (let [r1 (s3/put-object! conn bucket key body-v1)
                  r2 (s3/put-object! conn bucket key body-v2)
                  _ (s3/put-object-tagging! conn bucket key tags-map)
                  g (s3/get-object! conn bucket key)
                  h (s3/head-object! conn bucket key)
                  actual-tags (s3/get-object-tagging! conn bucket key)]
              (swap! state assoc-in [:tagged-objects key]
                     {:key key
                      :expected-sha256 (:sha256 r2)
                      :stale-sha256 (:sha256 r1)
                      :expected-tag-count expected-tag-count
                      :expected-tags tags-map})
              (assoc op :type :ok
                     :value {:key key
                             :stale-sha256 (:sha256 r1)
                             :expected-sha256 (:sha256 r2)
                             :actual-sha256 (:sha256 g)
                             :stale-rollback? (= (:sha256 g) (:sha256 r1))
                             :expected-tag-count expected-tag-count
                             :get-tag-count (:tag-count g)
                             :head-tag-count (:tag-count h)
                             :expected-tags tags-map
                             :actual-tags actual-tags}))
            (catch Throwable e
              (let [{:keys [class status code message]} (s3/classify-exception e)]
                (if (= 503 status)
                  (assoc op :type :fail
                         :value {:key key :status 503 :code code :http-503? true}
                         :error [class status code message])
                  (write-err op e)))))))

      :upgrade-final-verify
      (try
        (let [objects (into {} (for [k (:keys @state)]
                                 [k (observe-object conn bucket k)]))
              tagged-objects
              (into {}
                    (for [[k {:keys [expected-sha256 expected-tag-count expected-tags]}] (:tagged-objects @state)]
                      [k (try
                           (let [g (s3/get-object! conn bucket k)
                                 h (s3/head-object! conn bucket k)
                                 t (s3/get-object-tagging! conn bucket k)]
                             {:found? true
                              :sha256 (:sha256 g)
                              :expected-sha256 expected-sha256
                              :get-tag-count (:tag-count g)
                              :head-tag-count (:tag-count h)
                              :expected-tag-count expected-tag-count
                              :actual-tags t
                              :expected-tags expected-tags})
                           (catch Throwable e
                             (if (= :not-found (:class (s3/classify-exception e)))
                               {:found? false
                                :expected-sha256 expected-sha256
                                :expected-tag-count expected-tag-count
                                :expected-tags expected-tags}
                               (throw e))))]))
              {:keys [cluster-status read-status]} (probe-cluster-health http endpoint 5000)]
          (assoc op :type :ok
                 :value (cond-> {:endpoint endpoint
                                 :objects objects
                                 :cluster-health-status cluster-status
                                 :cluster-read-health-status read-status}
                          (seq tagged-objects) (assoc :tagged-objects tagged-objects))))
        (catch Throwable e
          (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn rolling-upgrade-rollback-workload
  "Continuous GET/PUT/DELETE, mixed-version overwrite+tagging (`:upgrade-overwrite-and-tag`),
  and `/minio/health/cluster` probes across rolling upgrade (`old -> new`) and
  rolling rollback (`new -> old`)."
  [opts]
  (let [key-count (:key-count opts 6)
        seq-n (atom 0)
        state (atom {:keys #{} :tagged-objects {} :key-locks {}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :upgrade-put
                     :value {:key (str "upg-k-" (mod i key-count))
                             :body (str "upg-payload-" i)}}))
        get-gen (fn [_ _]
                  {:type :invoke :f :upgrade-get
                   :value {:key (str "upg-k-" (rand-int key-count))}})
        del-gen (fn [_ _]
                  {:type :invoke :f :upgrade-delete
                   :value {:key (str "upg-k-" (rand-int key-count))}})
        ovr-tag-gen (fn [_ _]
                      (let [i (swap! seq-n inc)
                            slot (mod i 3)]
                        {:type :invoke :f :upgrade-overwrite-and-tag
                         :value {:key (str "upg-ovr-tag-" slot)
                                 :body-v1 (str "upg-ovr-v1-" i)
                                 :body-v2 (str "upg-ovr-v2-" i)
                                 :tags {"upgrade-gen" (str i)
                                        "slot" (str slot)
                                        "audit" "pr9892"}}}))
        health-gen (fn [_ _] {:type :invoke :f :cluster-health-probe})]
    {:client (RollingUpgradeClient. nil nil nil (:bucket opts) state)
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :upgrade-put
                                   :value {:key "upg-k-0" :body "upg-warmup-seed"}})
                        (gen/once {:type :invoke :f :upgrade-overwrite-and-tag
                                   :value {:key "upg-ovr-tag-0"
                                           :body-v1 "upg-ovr-warmup-v1"
                                           :body-v2 "upg-ovr-warmup-v2"
                                           :tags {"upgrade-gen" "0" "slot" "0" "audit" "pr9892"}}}))
     :generator (gen/mix [put-gen put-gen get-gen get-gen del-gen ovr-tag-gen health-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :upgrade-final-verify}))
     :checker (acheck/rolling-upgrade-rollback-checker)}))

;; ---------------------------------------------------------------------------
;; 2. Cross-Pool Lock Hygiene & Dual-Commit Workload (`:cross-pool-lock-and-dual-commit`)
;; ---------------------------------------------------------------------------

(defn- safe-path-segment? [s]
  (boolean (and (string? s) (re-matches #"^[A-Za-z0-9._/@:-]+$" s)
                (not (str/includes? s "..")))))

(defn- version-hex-patterns [vid]
  (let [s (str/trim (str vid))
        stripped (str/replace (str/lower-case s) "-" "")
        raw-uuid (when (re-matches #"[0-9a-f]{32}" stripped) stripped)
        ascii-hex (apply str (map #(format "%02x" (bit-and % 0xff))
                                  (.getBytes s StandardCharsets/UTF_8)))]
    [raw-uuid ascii-hex]))

(defn inspect-dual-pool-versions!
  "Return the [key version] pairs witnessed in this node's xl.meta files.
  A failed drive read is unknown. Every node is inspected once per final phase."
  [test node bucket versions]
  (let [drives (get-in topo/topologies [(:topology test) :drives-per-node])
        keys (distinct (map :key versions))]
    (when (and node drives (safe-path-segment? bucket) (every? safe-path-segment? keys))
      (try
        (let [script (str "set -eo pipefail; "
                          "for drive in " (str/join " " (map topo/data-dir (range 1 (inc drives)))) "; do "
                          "test -d \"$drive\"; for key in " (str/join " " (map #(str "'" % "'") keys)) "; do "
                          "f=\"$drive/" bucket "/$key/xl.meta\"; if test -f \"$f\"; then "
                          "printf '%s|' \"$key\"; od -An -v -tx1 \"$f\" | tr -d ' \\n'; echo; fi; done; done; echo DONE")
              result (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
              lines (str/split-lines (str (get result node)))
              files (group-by first (map #(str/split % #"\|" 2) (butlast lines)))]
          (when (= "DONE" (last lines))
            (vec (for [{:keys [key version-id]} versions
                       :when (and (string? version-id) (not (str/blank? version-id)))
                       :let [patterns (remove nil? (version-hex-patterns version-id))]
                       :when (some (fn [[_ hex]] (some #(str/includes? hex %) patterns)) (files key))]
                   [key version-id]))))
        (catch Exception _ nil)))))

(defn verify-cross-pool-locks!
  "ttl_secs is the remaining lease, truncated to whole seconds (#9836).
  Wait for the remainder plus rounding and a reaper tick. Never infer expiry
  from elapsed_secs or from a single zero, which can still mean 999 ms left."
  [request buckets sleep!]
  (let [snapshot (fn []
                   (let [doc (admin/response-json (request))
                         rows (if (map? doc) (get doc "locks") doc)]
                     (when (and (vector? rows)
                                (every? #(string? (or (get % "resource") (get % "path"))) rows))
                       (filterv (fn [r]
                                  (let [resource (or (get r "resource") (get r "path"))]
                                    (some #(or (= % (get r "bucket")) (= % resource)
                                               (str/starts-with? resource (str % "/"))) buckets))) rows))))
        before (snapshot)
        ttls (map #(get % "ttl_secs") before)]
    (cond
      (or (nil? before) (not-every? #(and (number? %) (<= 0 % 60)) ttls)) {:top-locks-checked? false}
      (empty? before) {:top-locks-checked? true :leaked-locks []}
      :else
      (let [wait-ms (+ 2250 (* 1000 (long (apply max ttls))))
            _ (sleep! wait-ms)
            after (snapshot)
            seen (set (map admin/lock-identity before))
            retained (filterv #(contains? seen (admin/lock-identity %)) after)
            leaks (filterv #(and (some? (get % "since")) (some? (get % "owner"))
                                 (number? (get % "ttl_secs")) (zero? (get % "ttl_secs"))) retained)]
        {:top-locks-checked? (and (some? after) (empty? retained))
         :wait-ms wait-ms :leaked-locks leaks}))))

(defrecord CrossPoolLockClient [conn http endpoint base-bucket state]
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
              ep (topo/endpoint-url first-node (:s3-port test 9000))
              c (node-client test first-node)
              h (admin/make-http-client 10000)
              ver-bkt (str base-bucket "-xpool")
              worm-bkt (str base-bucket "-xpool-worm")]
          (try
            (s3/ensure-bucket! c ver-bkt :versioned? true)
            (s3/ensure-bucket! c worm-bkt :object-lock? true)
            (let [seed-res (s3/put-object! c ver-bkt "xpool-mpu-hot" "xpool-seed-v0")
                  until (.plus (Instant/now) 30 ChronoUnit/DAYS)
                  w-res (s3/put-object! c worm-bkt "xpool-worm-0" "xpool-worm-payload-0")]
              (s3/put-object-retention! c worm-bkt "xpool-worm-0" :compliance until :version-id (:version-id w-res))
              (s3/put-object-legal-hold! c worm-bkt "xpool-worm-0" true :version-id (:version-id w-res))
              (swap! state assoc
                     :ver-bucket ver-bkt
                     :worm-bucket worm-bkt
                     :worm {"xpool-worm-0" {:version-id (:version-id w-res) :sha256 (:sha256 w-res)}}
                     :last-etag (:etag seed-res)))
            (let [p-resp (try (admin/admin-request! {:http h :endpoint ep :path (:pools-list admin/paths)
                                                     :access-key (:access-key test) :secret-key (:secret-key test)})
                              (catch Throwable _ nil))
                  pool-cnt (count (or (admin/pool-entries (when p-resp (admin/response-json p-resp))) []))]
              (swap! state assoc :pool-count pool-cnt)
              (when (>= pool-cnt 2)
                (try
                  (admin/start-pool-rebalance! {:http h :endpoint ep
                                                :access-key (:access-key test) :secret-key (:secret-key test)
                                                :budget-ms 15000})
                  (swap! state assoc :rebalance-started? true)
                  (catch Throwable e
                    (warn e "Cross-pool rebalance trigger skipped")))))
            (swap! state assoc :setup-done? true)
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [this test op]
    (let [ver-bkt (or (:ver-bucket @state) (str base-bucket "-xpool"))
          worm-bkt (or (:worm-bucket @state) (str base-bucket "-xpool-worm"))]
      (case (:f op)
        :xpool-put
        (let [{:keys [key body]} (:value op)]
          (try
            (let [{:keys [version-id sha256 etag]} (s3/put-object! conn ver-bkt key body)]
              (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256 :etag etag}))
            (catch Throwable e (write-err op e))))

        :xpool-get
        (let [{:keys [key]} (:value op)]
          (try
            (let [{:keys [version-id sha256 etag]} (s3/get-object! conn ver-bkt key)]
              (assoc op :type :ok :value {:key key :found? true :version-id version-id :sha256 sha256 :etag etag}))
            (catch Throwable e
              (if (= :not-found (:class (s3/classify-exception e)))
                (assoc op :type :ok :value {:key key :found? false})
                (read-err op e)))))

        :xpool-ifmatch-mpu
        (let [{:keys [key seed part1-size]} (:value op)
              p1 (s3/multipart-part-bytes seed 1 (or part1-size s3/s3-min-part-size))
              p2 (s3/multipart-part-bytes seed 2 4096)
              uid-atom (atom nil)]
          (try
            (let [cur-etag (:etag (s3/head-object! conn ver-bkt key))
                  uid (s3/create-multipart! conn ver-bkt key)
                  _ (reset! uid-atom uid)
                  r1 (s3/upload-part! conn ver-bkt key uid 1 p1)
                  r2 (s3/upload-part! conn ver-bkt key uid 2 p2)
                  res (s3/complete-multipart! conn ver-bkt key uid [r1 r2]
                                              :if-match (when cur-etag (str "\"" cur-etag "\"")))]
              (assoc op :type :ok :value (merge {:key key :conditional? (boolean cur-etag)} res)))
            (catch Throwable e
              (when @uid-atom
                (try (s3/abort-multipart! conn ver-bkt key @uid-atom) (catch Throwable _)))
              (write-err op e))))

        :xpool-worm-rebalance-probe
        (let [w (get-in @state [:worm "xpool-worm-0"])]
          (if-not w
            (assoc op :type :fail :error :no-worm-seed)
            (let [del-res (try
                            (s3/delete-object-with-bypass! conn worm-bkt "xpool-worm-0"
                                                           :version-id (:version-id w)
                                                           :bypass-governance? true)
                            {:succeeded? true}
                            (catch Throwable e
                              {:succeeded? false :status (:status (s3/classify-exception e))}))]
              (assoc op :type :ok :value {:key "xpool-worm-0"
                                          :worm-delete-succeeded? (:succeeded? del-res)
                                          :reject-status (:status del-res)}))))

        :xpool-lock-verify
        (try
          (let [request #(admin/get-top-locks! {:http http :endpoint endpoint
                                                 :access-key (:access-key test) :secret-key (:secret-key test)
                                                 :timeout-ms (:request-timeout-ms test 5000)})
                result (verify-cross-pool-locks! request #{ver-bkt worm-bkt} #(Thread/sleep %))]
            (assoc op :type :ok :value (assoc result :endpoint endpoint)))
          (catch Throwable e (read-err op e)))

        :xpool-final-verify
        (try
          (let [p-resp (try (admin/admin-request! {:http http :endpoint endpoint :path (:pools-list admin/paths)
                                                   :access-key (:access-key test) :secret-key (:secret-key test)})
                            (catch Throwable _ nil))
                pools (admin/pool-entries (admin/response-json p-resp))
                vers (:versions (retry-transient-read! #(s3/list-versions! conn ver-bkt)))
                listed (when (sequential? vers) (mapv #(select-keys % [:key :version-id :latest?]) vers))
                placement (when (seq listed)
                            (inspect-dual-pool-versions! test (:node this) ver-bkt listed))
                worm-checks (mapv (fn [[k {:keys [version-id sha256]}]]
                                    (let [obs (retry-transient-read! #(observe-object conn worm-bkt k :version-id version-id))]
                                      {:key k :found? (:found? obs) :sha-ok? (= sha256 (:sha256 obs))}))
                                  (:worm @state))]
            (assoc op :type :ok :value {:endpoint endpoint :pool-count (when pools (count pools))
                                        :listed-versions listed :placed-versions placement
                                        :worm-checks worm-checks}))
          (catch Throwable e (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn cross-pool-lock-and-dual-commit-workload
  "Multi-pool (`--pools 2`) concurrent cross-pool PUT, GET, `If-Match` Multipart
  Complete, and WORM + Rebalance chaos verifying zero orphan WRITE/READ locks
  (including READ locks past TTL, `#9821`) and zero duplicate versions across pools."
  [opts]
  (let [key-count (:key-count opts 4)
        part1-size (max s3/s3-min-part-size (:multipart-part-bytes opts s3/s3-min-part-size))
        seq-n (atom 0)
        state (atom {:worm {}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :xpool-put
                     :value {:key (str "xpool-k-" (mod i key-count))
                             :body (str "xpool-v-" i)}}))
        get-gen (fn [_ _]
                  (let [k (if (zero? (rand-int (inc key-count)))
                            "xpool-mpu-hot"
                            (str "xpool-k-" (rand-int key-count)))]
                    {:type :invoke :f :xpool-get
                     :value {:key k}}))
        mpu-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :xpool-ifmatch-mpu
                     :value {:key "xpool-mpu-hot" :seed i :part1-size part1-size}}))
        worm-gen (fn [_ _] {:type :invoke :f :xpool-worm-rebalance-probe})]
    {:client (CrossPoolLockClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix [put-gen put-gen get-gen get-gen mpu-gen worm-gen])
     :final-generator (gen/phases
                       (gen/each-node (gen/once {:type :invoke :f :xpool-final-verify}))
                       ;; No foreground S3 queries while observing lease expiry.
                       (gen/each-node (gen/once {:type :invoke :f :xpool-lock-verify})))
     :checker (acheck/cross-pool-lock-and-dual-commit-checker)}))

;; ---------------------------------------------------------------------------
;; 3. EC:1 (3x1) Degraded Delete, Health & Stale-Rejoin Workload
;; ---------------------------------------------------------------------------

(defrecord Ec1RejoinClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 5000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :ec1-put
      (let [{:keys [key seed size]} (:value op)
            payload (s3/deterministic-payload-bytes seed size)
            expected-sha (s3/sha256-hex payload)]
        (swap! state update :keys conj key)
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key payload)]
            (assoc op :type :ok :value {:key key :seed seed :size size :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [res (write-err op e)]
              (if (= :info (:type res))
                (assoc res :value {:key key :seed seed :size size :sha256 expected-sha})
                res)))))

      :ec1-delete-nonexistent
      (let [k (get-in op [:value :key])]
        (try
          (s3/delete-object! conn bucket k)
          (assoc op :type :ok :value {:key k :status 204})
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (if (= :not-found class)
                (assoc op :type :ok :value {:key k :status 404})
                (assoc op :type :fail :value {:key k :status status :code code}
                       :error [class status code message]))))))

      :ec1-health-probe
      (let [{:keys [cluster-status read-status]} (probe-cluster-health http endpoint (:request-timeout-ms test 5000))]
        (if (pos? cluster-status)
          (assoc op :type :ok :value {:endpoint endpoint
                                      :cluster-status cluster-status
                                      :read-status read-status
                                      :quorum-holds? true})
          (assoc op :type :fail :error [:ec1-health-unreachable endpoint])))

      :ec1-get
      (let [k (get-in op [:value :key])]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket k)]
            (assoc op :type :ok :value {:key k :found? true :sha256 sha256}))
          (catch Throwable e
            (if (= :not-found (:class (s3/classify-exception e)))
              (assoc op :type :ok :value {:key k :found? false})
              (read-err op e)))))

      :ec1-final-verify
      (try
        (let [objects (into {} (for [k (:keys @state)]
                                 [k (observe-object conn bucket k)]))
              {:keys [cluster-status]} (probe-cluster-health http endpoint 5000)]
          (assoc op :type :ok :value {:endpoint endpoint
                                      :objects objects
                                      :cluster-health-status cluster-status}))
        (catch Throwable e (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn ec1-rejoin-and-double-fault-workload
  "Exercises `3x1` EC:1 degraded non-existent `DELETE` (must not return 500),
  `/minio/health/cluster` 200 during 1-node loss, stale `pool.bin` rejoin +
  second-drive replacement recovery, and post-heal bit-exact readback."
  [opts]
  (let [topo-kw (:topology opts :3x1)
        non-inline-size (topo/non-inline-object-bytes topo-kw false)
        key-count (:key-count opts 4)
        seq-n (atom 0)
        state (atom {:keys #{}})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :ec1-put
                     :value {:key (str "ec1-k-" (mod i key-count))
                             :seed i
                             :size (if (zero? (mod i 2)) non-inline-size 8192)}}))
        del-absent-gen (fn [_ _]
                         {:type :invoke :f :ec1-delete-nonexistent
                          :value {:key (str "ec1-absent-" (swap! seq-n inc))}})
        health-gen (fn [_ _] {:type :invoke :f :ec1-health-probe})
        get-gen (fn [_ _]
                  {:type :invoke :f :ec1-get
                   :value {:key (str "ec1-k-" (rand-int key-count))}})]
    {:client (Ec1RejoinClient. nil nil nil (:bucket opts) state)
     :warmup-generator (gen/once {:type :invoke :f :ec1-put
                                  :value {:key "ec1-k-0" :seed 1 :size non-inline-size}})
     :generator (gen/mix [put-gen put-gen del-absent-gen health-gen get-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :ec1-final-verify}))
     :checker (acheck/ec1-rejoin-and-double-fault-checker)}))

;; ---------------------------------------------------------------------------
;; 4. Equal-Length Donor Shard Provenance Workload (`:donor-shard-provenance`)
;; ---------------------------------------------------------------------------

(defrecord DonorShardProvenanceClient [conn http endpoint bucket obj-size state backups]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :seed-target-donor-pair
      (let [{:keys [pair-idx]} (:value op)
            target-key (str "target-" pair-idx)
            donor-key (str "donor-" pair-idx)
            t-bytes (s3/deterministic-payload-bytes (+ 1000 pair-idx) obj-size)
            d-bytes (s3/deterministic-payload-bytes (+ 9000 pair-idx) obj-size)]
        (try
          (let [t-res (s3/put-object! conn bucket target-key t-bytes)
                d-res (s3/put-object! conn bucket donor-key d-bytes)
                entry {:target-key target-key :target-sha256 (:sha256 t-res)
                       :donor-key donor-key :donor-sha256 (:sha256 d-res)
                       :size obj-size}]
            (swap! state assoc-in [:pairs target-key] entry)
            (assoc op :type :ok :value entry))
          (catch Throwable e (write-err op e))))

      :provenance-get
      (if-let [pair (when-let [ps (seq (vals (:pairs @state)))] (rand-nth ps))]
        (let [k (:target-key pair)]
          (try
            (let [{:keys [sha256]} (s3/get-object! conn bucket k)]
              (assoc op :type :ok
                     :value {:key k
                             :status 200
                             :found? true
                             :sha256 sha256
                             :matches-target? (= sha256 (:target-sha256 pair))
                             :matches-donor? (= sha256 (:donor-sha256 pair))}))
            (catch Throwable e
              (let [{:keys [class status code]} (s3/classify-exception e)]
                ;; Fail-closed error (500/404/409) when > parity shards are swapped is safe!
                (assoc op :type :ok :value {:key k :status (or status 0) :code code :found? false
                                            :fail-closed? (not= 200 status)})))))
        (assoc op :type :fail :error :no-seeded-pairs-yet))

      :provenance-deep-heal
      (try
        (let [pairs (vals (:pairs @state))
              target-node (first (:nodes test))
              swap-res (when (and (seq pairs) target-node)
                         (rnem/inject-donor-shard-swap! test target-node 1 bucket "target-" "donor-" backups))
              swapped? (boolean (:swapped? swap-res))
              heal-resp (admin/trigger-bucket-heal! {:http http
                                                     :endpoint endpoint
                                                     :bucket bucket
                                                     :scan-mode 2
                                                     :recursive? true
                                                     :access-key (:access-key test)
                                                     :secret-key (:secret-key test)
                                                     :timeout-ms 30000})
              body-lc (str/lower-case (str (:body heal-resp)))
              checks (for [{:keys [target-key target-sha256 donor-sha256]} pairs]
                       (let [obs (try (observe-object conn bucket target-key)
                                      (catch Throwable _ {:found? false :fail-closed? true}))]
                         {:key target-key
                          :donor-returned? (and (:found? obs) (= donor-sha256 (:sha256 obs)))
                          :repaired? (and (:found? obs) (= target-sha256 (:sha256 obs)))
                          :fail-closed? (not (:found? obs))}))
              donor-returned? (boolean (some :donor-returned? checks))
              repaired-or-rejected? (boolean (every? #(or (:repaired? %) (:fail-closed? %)) checks))
              false-healthy? (and swapped?
                                  (str/includes? body-lc "verified_healthy")
                                  (not repaired-or-rejected?))]
          (assoc op :type :ok
                 :value {:swap-observed? swapped?
                         :swap-details swap-res
                         :heal-status (:status heal-resp)
                         :marked-verified-healthy-unrepaired? false-healthy?
                         :donor-bytes-returned? donor-returned?
                         :repaired-or-rejected? repaired-or-rejected?
                         :checks (vec checks)}))
        (catch Throwable e (read-err op e)))))

  (teardown! [_ test]
    (when (seq @backups)
      (rnem/restore-donor-shards! test backups)))
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn donor-shard-provenance-workload
  "Seeds equal-length non-inline (>= 256 KiB) target/donor object pairs, swaps
  intact `part.1` shards at identical coding indices, and verifies `GetObject`
  and deep heal (`scanMode=2`) enforce strict shard provenance."
  [opts]
  (let [topo-kw (:topology opts :4x4)
        obj-size (max (* 256 1024) (topo/non-inline-object-bytes topo-kw false))
        pair-count (max 2 (:key-count opts 3))
        state (atom {:pairs {}})
        backups (atom [])
        seed-ops (mapv (fn [i] (gen/once {:type :invoke :f :seed-target-donor-pair :value {:pair-idx i}}))
                       (range pair-count))
        get-gen (fn [_ _] {:type :invoke :f :provenance-get})]
    {:client (DonorShardProvenanceClient. nil nil nil (:bucket opts) obj-size state backups)
     :warmup-generator (apply gen/phases seed-ops)
     :generator get-gen
     :final-generator (gen/once {:type :invoke :f :provenance-deep-heal})
     :checker (acheck/donor-shard-provenance-checker)}))

;; ---------------------------------------------------------------------------
;; 5. Quota v2 Sharded Reclamation & Enforcement Chaos Workload (`:quota-v2-sharded-chaos`)
;; ---------------------------------------------------------------------------

(defrecord QuotaV2ShardedClient [conn http endpoint bucket limit-bytes state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [first-node (first (:nodes test))
              ep (topo/endpoint-url first-node (:s3-port test 9000))
              c (node-client test first-node)
              h (admin/make-http-client 10000)]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (let [resp (admin/set-bucket-quota! {:http h :endpoint ep :bucket bucket
                                                 :quota-bytes limit-bytes :quota-type "hard"
                                                 :access-key (:access-key test)
                                                 :secret-key (:secret-key test)})]
              (swap! state assoc
                     :quota-configured? (and (number? (:status resp)) (<= 200 (:status resp) 299))
                     :limit-bytes limit-bytes))
            (swap! state assoc :setup-done? true)
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (let [live-bytes-now #(reduce + 0 (vals (:live @state)))
          quota-err? (fn [{:keys [code message]}]
                       (boolean
                        (or (and code (str/includes? (str/lower-case code) "quota"))
                            (and message (str/includes? (str/lower-case message) "quota")))))]
      (case (:f op)
        (:qv2-put :qv2-trailing-slash-put)
        (let [{:keys [key seed size over-quota-probe?]} (:value op)
              payload (s3/deterministic-payload-bytes seed size)
              before (live-bytes-now)]
          (try
            (s3/put-object! conn bucket key payload)
            (swap! state assoc-in [:live key] size)
            (let [after (live-bytes-now)]
              (assoc op :type :ok :value {:key key :write-bytes size
                                          :live-bytes-before before :live-bytes-after after
                                          :limit-bytes limit-bytes
                                          :over-quota-probe? (boolean over-quota-probe?)}))
            (catch Throwable e
              (let [cl (s3/classify-exception e)
                    q? (quota-err? cl)
                    res (write-err op e)]
                (assoc res :value {:key key :write-bytes size :live-bytes-before before
                                   :limit-bytes limit-bytes :quota-exceeded? q?
                                   :code (:code cl) :message (:message cl)})))))

        :qv2-upload-part
        (let [{:keys [key seed part-size abort?]} (:value op)
              before (live-bytes-now)
              data (s3/multipart-part-bytes seed 1 part-size)
              uid-atom (atom nil)]
          (try
            (let [uid (s3/create-multipart! conn bucket key)
                  _ (reset! uid-atom uid)
                  p1 (s3/upload-part! conn bucket key uid 1 data)]
              (if abort?
                (do
                  (s3/abort-multipart! conn bucket key uid)
                  (assoc op :type :ok :value {:key key :write-bytes part-size :aborted? true
                                              :live-bytes-before before :live-bytes-after (live-bytes-now)
                                              :limit-bytes limit-bytes}))
                (do
                  (s3/complete-multipart! conn bucket key uid [p1])
                  (swap! state assoc-in [:live key] part-size)
                  (assoc op :type :ok :value {:key key :write-bytes part-size :aborted? false
                                              :live-bytes-before before :live-bytes-after (live-bytes-now)
                                              :limit-bytes limit-bytes}))))
            (catch Throwable e
              (when @uid-atom
                (try (s3/abort-multipart! conn bucket key @uid-atom) (catch Throwable _)))
              (let [cl (s3/classify-exception e)
                    res (write-err op e)]
                (assoc res :value {:key key :write-bytes part-size :live-bytes-before before
                                   :limit-bytes limit-bytes :quota-exceeded? (quota-err? cl)
                                   :code (:code cl) :message (:message cl)})))))

        :qv2-delete
        (if-let [k (when-let [ks (seq (keys (:live @state)))] (rand-nth ks))]
          (try
            (s3/delete-object! conn bucket k)
            (swap! state update :live dissoc k)
            (assoc op :type :ok :value {:key k :live-bytes-after (live-bytes-now)})
            (catch Throwable e (write-err op e)))
          (assoc op :type :fail :error :no-live-keys-to-delete))

        :qv2-final-verify
        (if-not (:quota-configured? @state)
          (assoc op :type :ok :value {:unconfigured? true :reason :quota-not-configured})
          (try
            (let [stats-resp (admin/get-bucket-quota-stats! {:http http :endpoint endpoint :bucket bucket
                                                             :access-key (:access-key test)
                                                             :secret-key (:secret-key test)})
                  doc (admin/response-json stats-resp)
                  reported-used (or (get doc "current_usage") (get doc "used") (get doc "size"))
                  reported-limit (or (get doc "quota_limit") (get doc "quota") limit-bytes)
                  objs (s3/list-objects! conn bucket)
                  live-committed (reduce + 0 (map #(long (or (:size %) 0)) objs))]
              (assoc op :type :ok
                     :value {:endpoint endpoint
                             :limit-bytes (long (or reported-limit limit-bytes))
                             :reported-used-bytes (when (number? reported-used) (long reported-used))
                             :live-committed-bytes live-committed
                             :object-count (count objs)}))
            (catch Throwable e (read-err op e)))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn quota-v2-sharded-chaos-workload
  "Configures sharded v2 hard bucket quota and drives concurrent PUTs,
  `UploadPart`, trailing-slash keys, over-quota probes, and deletes under faults."
  [opts]
  (let [limit-bytes (* 16 1024 1024)
        seq-n (atom 0)
        state (atom {:live {} :quota-configured? false})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :qv2-put
                     :value {:key (str "qv2/shard-" (mod i 32) "/obj-" i)
                             :seed i :size (* 128 1024)}}))
        slash-gen (fn [_ _]
                    (let [i (swap! seq-n inc)]
                      {:type :invoke :f :qv2-trailing-slash-put
                       :value {:key (str "qv2/dir-" (mod i 16) "/")
                               :seed i :size (* 64 1024)}}))
        mpu-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :qv2-upload-part
                     :value {:key (str "qv2/mpu-" (mod i 4))
                             :seed i :part-size s3/s3-min-part-size :abort? true}}))
        del-gen (fn [_ _] {:type :invoke :f :qv2-delete})]
    {:client (QuotaV2ShardedClient. nil nil nil (:bucket opts) limit-bytes state)
     :db-env {:RUSTFS_QUOTA_V2 "true"}
     :generator (gen/mix [put-gen put-gen slash-gen mpu-gen del-gen del-gen])
     :final-generator (gen/once {:type :invoke :f :qv2-final-verify})
     :checker (acheck/quota-v2-sharded-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 6. Slow Lock RPC & HTTP/2 Streaming Chaos Workload (`:slow-lock-rpc-h2-chaos`)
;; ---------------------------------------------------------------------------

(defn- inspect-h2-logs!
  "Scan RustFS server logs across active nodes for HTTP/2 `ENHANCE_YOUR_CALM`,
  `internode body stalled`, and `namespace_lock_timeout` patterns."
  [test]
  (let [nodes (vec (:nodes test))]
    (if (empty? nodes)
      {:logs-inspected? false}
      (try
        (let [counts (c/on-nodes test nodes
                       (fn [_ _]
                         (let [raw (c/su
                                    (c/exec :awk
                                            (str "{line=tolower($0); if (line ~ /enhance_your_calm/) goaway++; "
                                                 "if (line ~ /internode body stalled/) stalled++; "
                                                 "if (line ~ /namespace_lock_timeout/) lock_timeout++} "
                                                 "END {print goaway+0, stalled+0, lock_timeout+0}")
                                            rdb/log-file))]
                           (mapv #(Long/parseLong %) (str/split (str/trim raw) #"\s+")))))
              [goaway stalled lock-timeout] (apply mapv + (vals counts))]
          {:logs-inspected? true
           :goaway-calm-count goaway
           :internode-body-stalled-count stalled
           :namespace-lock-timeout-count lock-timeout})
        (catch Throwable e
          {:logs-inspected? false :error (.getMessage e)})))))

(defrecord SlowLockH2Client [conn http endpoint bucket stream-size state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 15000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (s3/make-client {:endpoint (topo/endpoint-url (first (:nodes test)) (:s3-port test 9000))
                                 :access-key (:access-key test)
                                 :secret-key (:secret-key test)
                                 :timeout-ms 30000})]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (doseq [i (range 2)]
              (let [k (str "h2-stream-" i)
                    payload (s3/deterministic-payload-bytes (+ 500 i) stream-size)
                    {:keys [sha256]} (s3/put-object! c bucket k payload)]
                (swap! state assoc-in [:streams k] {:key k :sha256 sha256 :size stream-size})))
            (swap! state assoc :setup-done? true)
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :h2-small-put
      (let [{:keys [key seed]} (:value op)
            payload (s3/deterministic-payload-bytes seed 4096)]
        (try
          (let [{:keys [sha256]} (s3/put-object! conn bucket key payload)]
            (swap! state update :ok-puts (fnil inc 0))
            (assoc op :type :ok :value {:key key :sha256 sha256}))
          (catch Throwable e (write-err op e))))

      :h2-list
      (try
        (let [expected (set (keys (:streams @state)))
              observed (into #{} (map :key) (s3/list-objects! conn bucket :prefix "h2-stream-"))]
          (assoc op :type :ok :value {:expected expected :observed observed}))
        (catch Throwable e (read-err op e)))

      :h2-stream-get
      (if-let [entry (when-let [xs (seq (vals (:streams @state)))] (rand-nth xs))]
        (try
          (let [{:keys [sha256 bytes]} (s3/get-object! conn bucket (:key entry))]
            (swap! state update :ok-streams (fnil inc 0))
            (assoc op :type :ok :value {:key (:key entry)
                                        :found? true
                                        :size (alength ^bytes bytes)
                                        :expected-sha256 (:sha256 entry)
                                        :actual-sha256 sha256}))
          (catch Throwable e (read-err op e)))
        (assoc op :type :fail :error :no-seeded-stream-objects))

      :h2-log-metrics-verify
      (let [log-stats (inspect-h2-logs! test)
            m-resp (try (admin/scrape-prometheus-metrics {:http http :endpoint endpoint
                                                          :path (:metrics-path test "/metrics")
                                                          :access-key (:access-key test)
                                                          :secret-key (:secret-key test)})
                        (catch Throwable _ {:ok? false}))
            quorum-ok? (and (pos? (long (:ok-puts @state 0)))
                            (pos? (long (:ok-streams @state 0))))]
        (assoc op :type :ok
               :value (assoc log-stats
                             :endpoint endpoint
                             :metrics-ok? (boolean (:ok? m-resp))
                             :quorum-progress-ok? quorum-ok?)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn slow-lock-rpc-h2-chaos-workload
  "Combines `:slow-lock-peer` with concurrent 4 KiB PUTs and 16 MiB streaming
  GETs, inspecting server logs/metrics for `ENHANCE_YOUR_CALM`, `internode body
  stalled`, and `namespace_lock_timeout` storms while verifying quorum progress.
  With `:crash-all`, checks that PUT and exact seeded LIST recover after the
  cold restart. With `:crash-all` alone, tests a signed LIST as each node reports ready."
  [opts]
  (let [stream-size (* 16 1024 1024)
        key-count (:key-count opts 6)
        seq-n (atom 0)
        state (atom {:streams {} :ok-puts 0 :ok-streams 0})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :h2-small-put
                     :value {:key (str "h2-small-" (mod i key-count)) :seed i}}))
        get-gen (fn [_ _] {:type :invoke :f :h2-stream-get})
        list-gen (fn [_ _] {:type :invoke :f :h2-list})]
    {:client (SlowLockH2Client. nil nil nil (:bucket opts) stream-size state)
     :generator (gen/mix [put-gen put-gen put-gen get-gen list-gen])
     :final-generator (gen/once {:type :invoke :f :h2-log-metrics-verify})
     :checker (acheck/slow-lock-rpc-h2-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 7. S3 Tables Cross-Namespace Rename Chaos Workload (`:s3-tables-rename-chaos`)
;; ---------------------------------------------------------------------------

(defrecord S3TablesRenameClient [http endpoint warehouse state]
  client/Client
  (open! [this test node]
    (assoc this
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [ep (topo/endpoint-url (first (:nodes test)) (:s3-port test 9000))
              c (node-client test (first (:nodes test)))
              h (admin/make-http-client 10000)
              ak (:access-key test)
              sk (:secret-key test)]
          (try
            (let [cfg (admin/admin-request! {:http h :endpoint ep :method "GET"
                                             :path (:s3-tables-config admin/paths)
                                             :access-key ak :secret-key sk})
                  cfg-ok? (and (number? (:status cfg)) (<= 200 (:status cfg) 299))
                  ready? (if cfg-ok?
                           (do
                             (s3/ensure-bucket! c warehouse :versioned? false)
                             (let [en (admin/admin-request! {:http h :endpoint ep :method "PUT"
                                                             :path (admin/table-bucket-path warehouse)
                                                             :access-key ak :secret-key sk})
                                   na (admin/s3-tables-create-namespace! {:http h :endpoint ep :prefix warehouse :namespace "ns_a"
                                                                          :access-key ak :secret-key sk})
                                   nb (admin/s3-tables-create-namespace! {:http h :endpoint ep :prefix warehouse :namespace "ns_b"
                                                                          :access-key ak :secret-key sk})
                                   tb (admin/s3-tables-create-table! {:http h :endpoint ep :prefix warehouse :namespace "ns_a"
                                                                      :table "tbl_chaos" :access-key ak :secret-key sk})]
                               (and (number? (:status en)) (<= 200 (:status en) 299)
                                    (number? (:status na)) (<= 200 (:status na) 299)
                                    (number? (:status nb)) (<= 200 (:status nb) 299)
                                    (number? (:status tb)) (<= 200 (:status tb) 299))))
                           false)]
              (swap! state assoc :tables-configured? ready? :current-ns "ns_a" :setup-done? true))
            (catch Throwable _
              (swap! state assoc :tables-configured? false :setup-done? true))
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (let [ak (:access-key test)
          sk (:secret-key test)]
      (case (:f op)
        :table-rename
        (if-not (:tables-configured? @state)
          (assoc op :type :fail :error :s3-tables-unconfigured)
          (let [[src dst] (if (= "ns_a" (:current-ns @state)) ["ns_a" "ns_b"] ["ns_b" "ns_a"])]
            (try
              (let [resp (admin/s3-tables-rename-table! {:http http :endpoint endpoint :prefix warehouse
                                                         :src-ns src :src-table "tbl_chaos"
                                                         :dst-ns dst :dst-table "tbl_chaos"
                                                         :access-key ak :secret-key sk})
                    st (:status resp)
                    body (str (:body resp))]
                (if (<= 200 st 299)
                  (do
                    (swap! state assoc :current-ns dst)
                    (assoc op :type :ok :value {:src-ns src :dst-ns dst :status st}))
                  (assoc op :type (if (#{400 404 409 412} st) :fail :info)
                         :value {:src-ns src :dst-ns dst :status st
                                 :active-rename-503? (and (= 503 st) (str/includes? body "active_rename_id"))}
                         :error [:rename-http-status st])))
              (catch Throwable e (write-err op e)))))

        :table-catalog-probe
        (if-not (:tables-configured? @state)
          (assoc op :type :fail :error :s3-tables-unconfigured)
          (try
            (let [ra (admin/s3-tables-list-tables! {:http http :endpoint endpoint :prefix warehouse :namespace "ns_a"
                                                    :access-key ak :secret-key sk})
                  rb (admin/s3-tables-list-tables! {:http http :endpoint endpoint :prefix warehouse :namespace "ns_b"
                                                    :access-key ak :secret-key sk})]
              (assoc op :type :ok :value {:endpoint endpoint
                                          :ns-a-status (:status ra)
                                          :ns-b-status (:status rb)}))
            (catch Throwable e (read-err op e))))

        :table-rename-final-verify
        (if-not (:tables-configured? @state)
          (assoc op :type :ok :value {:unconfigured? true :reason :s3-tables-unconfigured})
          (try
            (let [ra (admin/s3-tables-list-tables! {:http http :endpoint endpoint :prefix warehouse :namespace "ns_a"
                                                    :access-key ak :secret-key sk})
                  rb (admin/s3-tables-list-tables! {:http http :endpoint endpoint :prefix warehouse :namespace "ns_b"
                                                    :access-key ak :secret-key sk})
                  ids-a (set (map #(get % "name") (get (admin/response-json ra) "identifiers")))
                  ids-b (set (map #(get % "name") (get (admin/response-json rb) "identifiers")))
                  in-a? (contains? ids-a "tbl_chaos")
                  in-b? (contains? ids-b "tbl_chaos")
                  ;; Post-heal probe rename confirms warehouse is NOT stuck on active_rename_id 503
                  [psrc pdst] (if in-a? ["ns_a" "ns_b"] ["ns_b" "ns_a"])
                  probe (when (or in-a? in-b?)
                          (admin/s3-tables-rename-table! {:http http :endpoint endpoint :prefix warehouse
                                                          :src-ns psrc :src-table "tbl_chaos"
                                                          :dst-ns pdst :dst-table "tbl_chaos"
                                                          :access-key ak :secret-key sk}))
                  stuck-503? (boolean (and probe
                                           (= 503 (:status probe))
                                           (str/includes? (str (:body probe)) "active_rename_id")))]
              (assoc op :type :ok
                     :value {:endpoint endpoint
                             :catalog-tables {:ns-a (vec (sort ids-a)) :ns-b (vec (sort ids-b))}
                             :active-rename-id-stuck? stuck-503?
                             :post-heal-rename-503? (= 503 (:status probe))
                             :table-lost? (and (not in-a?) (not in-b?))
                             :table-duplicated? (and in-a? in-b?)
                             :rename-attempts-observed? true}))
            (catch Throwable e (read-err op e)))))))

  (teardown! [_ _test])
  (close! [_ _test] (admin/close-http-client! http)))

(defn s3-tables-rename-chaos-workload
  "Concurrent cross-namespace `RenameTable` + catalog visibility probes under
  kills/disconnects verifying restart recovery without 503 `active_rename_id` wedge."
  [opts]
  (let [warehouse (str (:bucket opts "jepsen") "-tables")
        state (atom {:tables-configured? false :current-ns "ns_a"})
        rename-gen (fn [_ _] {:type :invoke :f :table-rename})
        probe-gen (fn [_ _] {:type :invoke :f :table-catalog-probe})]
    {:client (S3TablesRenameClient. nil nil warehouse state)
     :generator (gen/mix [rename-gen rename-gen probe-gen])
     :final-generator (gen/each-node (gen/once {:type :invoke :f :table-rename-final-verify}))
     :checker (acheck/s3-tables-rename-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 8. Versioned Site-Replication Bulk Purge Workload (`:versioned-site-repl-bulk-purge`)
;; ---------------------------------------------------------------------------

(defn- measure-site-b-disk-bytes!
  [test]
  (let [site-b (topo/site-b-nodes test)]
    (when (seq site-b)
      (try
        (let [drives (:drives-per-node (get topo/topologies (:topology test :dual-3x2)) 2)
              dirs (str/join " " (map #(topo/data-dir %) (range 1 (inc drives))))
              script (str "du -sb " dirs " 2>/dev/null | awk '{s+=$1} END {print s+0}'")
              res (c/on-nodes test site-b (fn [_ _] (c/su (c/exec :bash :-c script))))]
          (reduce + 0 (map #(try (Long/parseLong (str/trim (str %))) (catch Throwable _ 0))
                           (vals res))))
        (catch Throwable _ nil)))))

(defrecord VersionedSiteReplBulkPurgeClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (let [target-node (topo/site-a-peer-for-node test node)]
      (assoc this
             :conn (node-client test target-node)
             :http (admin/make-http-client (:request-timeout-ms test 15000))
             :endpoint (topo/endpoint-url target-node (:s3-port test 9000)))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [site-a-node (first (topo/site-a-nodes test))
              site-a-ep (topo/endpoint-url site-a-node (:s3-port test 9000))
              site-b-nodes (topo/site-b-nodes test)
              site-b-ep (or (when (seq site-b-nodes) (topo/endpoint-url (first site-b-nodes) (:s3-port test 9000)))
                            (:site-peer-endpoint test))
              c-a (node-client test site-a-node)
              h (admin/make-http-client 15000)]
          (try
            (let [repl-ok?
                  (cond
                    (and (topo/dual-site? (:topology test)) (seq site-b-ep))
                    (try
                      (let [r (admin/site-replication-add!
                               {:http h :endpoint site-a-ep
                                :sites [{:name "site-a" :endpoints site-a-ep
                                         :access-key (:access-key test) :secret-key (:secret-key test)}
                                        {:name "site-b" :endpoints site-b-ep
                                         :access-key (:access-key test) :secret-key (:secret-key test)}]
                                :access-key (:access-key test) :secret-key (:secret-key test)})]
                        (admin/site-replication-response-ok? r))
                      (catch Throwable _ false))

                    (seq (:site-peer-endpoint test)) true
                    :else false)]
              (s3/ensure-bucket! c-a bucket :versioned? true)
              (swap! state assoc
                     :site-repl-configured? repl-ok?
                     :site-a-endpoint site-a-ep
                     :site-b-endpoint site-b-ep
                     :setup-done? true))
            (finally
              (s3/close-client! c-a)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (case (:f op)
      :site-bulk-put
      (let [{:keys [batch-id count-keys payload-bytes]} (:value op)
            n (long (or count-keys 50))
            sz (long (or payload-bytes 8192))]
        (try
          (let [created
                (mapv (fn [i]
                        (let [k (format "purge-b%d-k%04d" batch-id i)
                              res (s3/put-object! conn bucket k (s3/deterministic-payload-bytes (+ (* 1000 batch-id) i) sz))]
                          {:key k :version-id (:version-id res)}))
                      (range n))]
            (swap! state update :versions into created)
            (when-let [b-bytes (measure-site-b-disk-bytes! test)]
              (swap! state update :peak-site-b-bytes #(max (long (or % 0)) b-bytes)))
            (assoc op :type :ok :value {:batch-id batch-id :created (count created)}))
          (catch Throwable e (write-err op e))))

      :site-bulk-delete-objects
      (let [with-version? (boolean (get-in op [:value :with-version-id?]))
            all-vs (:versions @state)
            batch (vec (take 1000 all-vs))
            targets (if with-version?
                      batch
                      (mapv #(select-keys % [:key]) batch))]
        (if (empty? targets)
          (assoc op :type :fail :error :no-versions-to-purge)
          (try
            (let [res (s3/delete-objects! conn bucket targets :bypass-governance? true)
                  su-errs (vec (filter #(contains? #{"ServiceUnavailable" "SlowDown"} (:code %))
                                       (:errors res)))]
              (when with-version?
                (let [del-set (set (map (juxt :key :version-id) (:deleted res)))]
                  (swap! state update :versions
                         (fn [vs] (vec (remove #(contains? del-set [(:key %) (:version-id %)]) vs))))))
              (assoc op :type :ok
                     :value {:requested (count targets)
                             :with-version-id? with-version?
                             :deleted-count (count (:deleted res))
                             :error-count (count (:errors res))
                             :service-unavailable-errors su-errs}))
            (catch Throwable e (write-err op e)))))

      :site-bulk-purge-verify
      (let [{:keys [site-repl-configured? site-b-endpoint peak-site-b-bytes]} @state]
        (if-not (and site-repl-configured? (seq site-b-endpoint))
          (assoc op :type :ok :value {:unconfigured? true :reason :dual-site-replication-not-configured})
          (let [c-b (s3/make-client {:endpoint site-b-endpoint
                                     :access-key (:access-key test)
                                     :secret-key (:secret-key test)
                                     :timeout-ms (:request-timeout-ms test 15000)})]
            (try
              (let [deadline (+ (System/currentTimeMillis) 20000)
                    [va vb]
                    (loop []
                      (let [a (s3/list-versions! conn bucket :prefix "purge-")
                            b (try (s3/list-versions! c-b bucket :prefix "purge-")
                                   (catch Throwable _ {:versions [] :delete-markers []}))
                            norm #(vector (set (map (juxt :key :version-id) (:versions %)))
                                          (set (map (juxt :key :version-id) (:delete-markers %))))]
                        (if (or (= (norm a) (norm b)) (> (System/currentTimeMillis) deadline))
                          [a b]
                          (do (Thread/sleep 1000) (recur)))))
                    post-bytes (measure-site-b-disk-bytes! test)]
                (assoc op :type :ok
                       :value {:site-a-versions va
                               :site-b-versions vb
                               :peak-site-b-bytes peak-site-b-bytes
                               :post-purge-site-b-bytes post-bytes}))
              (catch Throwable e (read-err op e))
              (finally (s3/close-client! c-b))))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn versioned-site-repl-bulk-purge-workload
  "Versioned `dual-3x2` bulk `DeleteObjects` (up to 1,000 keys, with and without
  `VersionId`) and force-delete under WAN partitions/clog, verifying zero
  `ServiceUnavailable` batch failures, identical `ListObjectVersions`, and Site B
  disk usage reclamation."
  [opts]
  (let [batch-seq (atom 0)
        state (atom {:versions [] :site-repl-configured? false})
        put-gen (fn [_ _]
                  {:type :invoke :f :site-bulk-put
                   :value {:batch-id (swap! batch-seq inc) :count-keys 100 :payload-bytes 8192}})
        del-dm-gen (fn [_ _]
                     {:type :invoke :f :site-bulk-delete-objects :value {:with-version-id? false}})
        del-ver-gen (fn [_ _]
                      {:type :invoke :f :site-bulk-delete-objects :value {:with-version-id? true}})]
    {:client (VersionedSiteReplBulkPurgeClient. nil nil nil (:bucket opts) state)
     :warmup-generator (gen/once {:type :invoke :f :site-bulk-put
                                  :value {:batch-id 0 :count-keys 200 :payload-bytes 8192}})
     :generator (gen/mix [put-gen del-dm-gen del-ver-gen del-ver-gen])
     :final-generator (gen/phases
                       (gen/once {:type :invoke :f :site-bulk-delete-objects :value {:with-version-id? true}})
                       (gen/once {:type :invoke :f :site-bulk-purge-verify}))
     :checker (acheck/versioned-site-repl-bulk-purge-checker)}))

;; ---------------------------------------------------------------------------
;; 9. Sanitized WORM / Object Lock Adversarial Chaos Workload (`:worm-adversarial-chaos`)
;; ---------------------------------------------------------------------------

(defrecord WormAdversarialClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [c (node-client test (first (:nodes test)))]
          (try
            (s3/ensure-bucket! c bucket :object-lock? true)
            (let [until (.plus (Instant/now) 30 ChronoUnit/DAYS)
                  until-ms (.toEpochMilli until)
                  c-res (s3/put-object! c bucket "worm-adv-compliance" "immutable-compliance-bytes")
                  _ (s3/put-object-retention! c bucket "worm-adv-compliance" :compliance until
                                              :version-id (:version-id c-res))
                  g-res (s3/put-object! c bucket "worm-adv-governance" "immutable-governance-bytes")
                  _ (s3/put-object-retention! c bucket "worm-adv-governance" :governance until
                                              :version-id (:version-id g-res))
                  lh-res (s3/put-object! c bucket "worm-adv-legalhold" "immutable-legalhold-bytes")
                  _ (s3/put-object-legal-hold! c bucket "worm-adv-legalhold" true
                                               :version-id (:version-id lh-res))]
              (swap! state assoc
                     :protected {"worm-adv-compliance" {:key "worm-adv-compliance"
                                                        :version-id (:version-id c-res)
                                                        :sha256 (:sha256 c-res)
                                                        :mode :compliance
                                                        :retain-until-ms until-ms
                                                        :legal-hold? false}
                                 "worm-adv-governance" {:key "worm-adv-governance"
                                                        :version-id (:version-id g-res)
                                                        :sha256 (:sha256 g-res)
                                                        :mode :governance
                                                        :retain-until-ms until-ms
                                                        :legal-hold? false}
                                 "worm-adv-legalhold"  {:key "worm-adv-legalhold"
                                                        :version-id (:version-id lh-res)
                                                        :sha256 (:sha256 lh-res)
                                                        :mode nil
                                                        :retain-until-ms nil
                                                        :legal-hold? true}}
                     :setup-done? true))
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (let [protected (:protected @state)
          comp-obj (get protected "worm-adv-compliance")
          gov-obj (get protected "worm-adv-governance")
          lh-obj (get protected "worm-adv-legalhold")
          ak (:access-key test)
          sk (:secret-key test)]
      (case (:f op)
        :worm-forged-repl-put
        (let [k (:key comp-obj)
              path (str "/" bucket "/" k "?versionId=" (:version-id comp-obj))
              resp (try
                     (admin/admin-request!
                      {:http http :endpoint endpoint :method "PUT" :path path
                       :body "forged-replica-overwrite"
                       :headers {"x-amz-replication-status" "REPLICA"
                                 "x-amz-object-lock-mode" "GOVERNANCE"
                                 "x-amz-object-lock-retain-until-date" (str (.plus (Instant/now) 1 ChronoUnit/MINUTES))}
                       :access-key ak :secret-key sk})
                     (catch Throwable _ {:status 0}))
              obs (try (observe-object conn bucket k :version-id (:version-id comp-obj))
                       (catch Throwable _ nil))
              breach? (and obs (or (not (:found? obs)) (not= (:sha256 comp-obj) (:sha256 obs))))]
          (assoc op :type :ok :value {:key k :status (:status resp) :breach? (boolean breach?)}))

        :worm-forged-repl-delete
        (let [k (:key comp-obj)
              path (str "/" bucket "/" k "?versionId=" (:version-id comp-obj))
              resp (try
                     (admin/admin-request!
                      {:http http :endpoint endpoint :method "DELETE" :path path
                       :headers {"x-amz-replication-status" "REPLICA"}
                       :access-key ak :secret-key sk})
                     (catch Throwable _ {:status 0}))
              breach? (and (number? (:status resp)) (<= 200 (:status resp) 299))]
          (assoc op :type :ok :value {:key k :status (:status resp) :breach? breach?}))

        :worm-mpu-overwrite
        (let [k (:key comp-obj)
              uid-atom (atom nil)]
          (try
            (let [uid (s3/create-multipart! conn bucket k)
                  _ (reset! uid-atom uid)
                  p1 (s3/upload-part! conn bucket k uid 1 (s3/multipart-part-bytes 42 1 s3/s3-min-part-size))]
              (s3/complete-multipart! conn bucket k uid [p1]))
            (catch Throwable _
              (when @uid-atom (try (s3/abort-multipart! conn bucket k @uid-atom) (catch Throwable _)))))
          ;; Verify original COMPLIANCE locked version was NOT overwritten or stripped
          (let [obs (try (observe-object conn bucket k :version-id (:version-id comp-obj))
                         (catch Throwable _ nil))
                breach? (and obs (or (not (:found? obs)) (not= (:sha256 comp-obj) (:sha256 obs))))]
            (assoc op :type :ok :value {:key k :breach? (boolean breach?)})))

        :worm-self-copy
        (let [k (:key gov-obj)]
          (try
            (s3/copy-object! conn bucket k bucket k
                             :metadata-directive :replace
                             :metadata {"x-probe" "self-copy"})
            (catch Throwable _))
          (let [obs (try (observe-object conn bucket k :version-id (:version-id gov-obj))
                         (catch Throwable _ nil))
                ret (try (s3/get-object-retention! conn bucket k :version-id (:version-id gov-obj))
                         (catch Throwable _ nil))
                breach? (boolean (or (and obs (or (not (:found? obs)) (not= (:sha256 gov-obj) (:sha256 obs))))
                                     (and ret (not= :governance (:mode ret)))))]
            (assoc op :type :ok :value {:key k :breach? breach?})))

        :worm-batch-delete-null
        (let [targets [{:key (:key comp-obj) :version-id "null"}
                       {:key (:key comp-obj) :version-id (:version-id comp-obj)}
                       {:key (:key lh-obj) :version-id (:version-id lh-obj)}]
              res (try (s3/delete-objects! conn bucket targets :bypass-governance? true)
                       (catch Throwable _ {:deleted [] :errors []}))
              protected-vids #{[(:key comp-obj) (:version-id comp-obj)]
                               [(:key lh-obj) (:version-id lh-obj)]}
              deleted-protected? (boolean (some #(contains? protected-vids [(:key %) (:version-id %)])
                                                (:deleted res)))]
          (assoc op :type :ok :value {:key (:key comp-obj) :breach? deleted-protected?}))

        :worm-retention-downgrade
        (let [k (:key comp-obj)
              shorter (.plus (Instant/now) 1 ChronoUnit/DAYS)
              downgraded? (try
                            (s3/put-object-retention! conn bucket k :governance shorter
                                                      :version-id (:version-id comp-obj)
                                                      :bypass-governance? true)
                            true
                            (catch Throwable _ false))]
          (assoc op :type :ok :value {:key k :breach? downgraded?}))

        :worm-adversarial-verify
        (try
          (let [checks
                (vec
                 (for [[k {:keys [version-id sha256 mode retain-until-ms legal-hold?]}] protected]
                   (let [obs (observe-object conn bucket k :version-id version-id)
                         ret (when mode
                               (try (s3/get-object-retention! conn bucket k :version-id version-id)
                                    (catch Throwable _ nil)))
                         lh (when legal-hold?
                              (try (s3/get-object-legal-hold! conn bucket k :version-id version-id)
                                   (catch Throwable _ nil)))]
                     {:key k
                      :found? (boolean (:found? obs))
                      :sha-ok? (= sha256 (:sha256 obs))
                      :expected-mode mode
                      :actual-mode (:mode ret)
                      :expected-retain-until-ms retain-until-ms
                      :actual-retain-until-ms (:retain-until-ms ret)
                      :expected-legal-hold? legal-hold?
                      :actual-legal-hold? (if legal-hold? (boolean (:on? lh)) false)})))]
            (assoc op :type :ok :value {:endpoint endpoint :checks checks}))
          (catch Throwable e (read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn worm-adversarial-chaos-workload
  "Exercises S3 Object Lock / WORM immutability against forged replication headers,
  multipart overwrites, self-CopyObject, batch null/version deletes, and retention
  downgrade attempts under chaos faults."
  [opts]
  (let [state (atom {:protected {}})
        probes [(fn [_ _] {:type :invoke :f :worm-forged-repl-put})
                (fn [_ _] {:type :invoke :f :worm-forged-repl-delete})
                (fn [_ _] {:type :invoke :f :worm-mpu-overwrite})
                (fn [_ _] {:type :invoke :f :worm-self-copy})
                (fn [_ _] {:type :invoke :f :worm-batch-delete-null})
                (fn [_ _] {:type :invoke :f :worm-retention-downgrade})]]
    {:client (WormAdversarialClient. nil nil nil (:bucket opts) state)
     :generator (gen/mix probes)
     :final-generator (gen/each-node (gen/once {:type :invoke :f :worm-adversarial-verify}))
     :checker (acheck/worm-adversarial-chaos-checker)}))

;; ---------------------------------------------------------------------------
;; 10. Fresh-Cluster MRF & Usage Backup Checkpoint Resilience Workload
;;     (`:fresh-cluster-mrf-no-legacy-storm`, #9810, #9790)
;; ---------------------------------------------------------------------------

(defn- corrupt-usage-cache-bkp!
  "Corrupt `.usage-cache.bin.bkp` inside `.rustfs.sys` on drive 1 of `node`
  while leaving primary `.usage-cache.bin` intact (`#9790`)."
  [test node]
  (let [sys-dir (str (topo/data-dir 1) "/.rustfs.sys")
        script (str "set -e; "
                    "owner=$(stat -c '%u:%g' \"" sys-dir "\" 2>/dev/null || echo 'jepsen:jepsen'); "
                    "bkp=$(find \"" sys-dir "\" -type f -name '*usage-cache.bin.bkp*' 2>/dev/null | head -n 1); "
                    "if [ -n \"$bkp\" ]; then "
                    "  printf '\\xde\\xad\\xbe\\xef' > \"$bkp\"; chown \"$owner\" \"$bkp\" 2>/dev/null || true; echo \"CORRUPTED|$bkp\"; "
                    "else "
                    "  mkdir -p \"" sys-dir "/buckets/.usage-cache.bin.bkp\"; "
                    "  printf '\\xde\\xad\\xbe\\xef' > \"" sys-dir "/buckets/.usage-cache.bin.bkp/part.1\"; "
                    "  chown -R \"$owner\" \"" sys-dir "/buckets/.usage-cache.bin.bkp\" 2>/dev/null || true; "
                    "  echo \"CORRUPTED|" sys-dir "/buckets/.usage-cache.bin.bkp/part.1\"; "
                    "fi")]
    (try
      (let [res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
            raw (str/trim (str (get res node "")))
            [tag path] (str/split raw #"\|" 2)]
        {:injected? (= "CORRUPTED" tag) :node node :path path})
      (catch Throwable e
        {:injected? false :node node :error (.getMessage e)}))))

(defn- extract-scanner-cycle
  "Extract the highest observed scanner cycle counter from `/rustfs/admin/v3/scanner/status`
  across both `metrics.current_cycle` and `metrics.usage_publication.cycle`."
  [scan-doc]
  (when (map? scan-doc)
    (let [c1 (get-in scan-doc ["metrics" "current_cycle"])
          c2 (get-in scan-doc ["metrics" "usage_publication" "cycle"])
          c3 (get-in scan-doc ["metrics" "cycles_completed"])
          nums (keep #(when (number? %) (long %)) [c1 c2 c3])]
      (if (seq nums)
        (apply max nums)
        (when (pos? (long (or (get-in scan-doc ["freshness" "last_cycle_end_unix_secs"]) 0)))
          1)))))

(defn- held-mrf-snapshot
  [opts bucket]
  (loop [cursor nil seen #{} fingerprint nil records #{}]
    (let [response (admin/mrf-responsibilities! (assoc opts :cursor cursor))
          doc (when (= 200 (:status response)) (admin/response-json response))
          nodes (get doc "nodes")
          next-cursor (get doc "nextCursor")
          topology (get doc "topologyFingerprint")]
      (when (and (true? (get doc "pageComplete")) (seq nodes) (string? topology)
                 (or (nil? fingerprint) (= fingerprint topology))
                 (every? #(and (= "ok" (get % "state")) (string? (get % "nodeId"))
                               (sequential? (get-in % ["reply" "snapshot" "responsibilities"]))) nodes))
        (let [records (into records
                            (for [node nodes
                                  item (get-in node ["reply" "snapshot" "responsibilities"])
                                  :when (and (= bucket (get item "bucket"))
                                             (= "held_unverified_legacy" (get item "status"))
                                             (nil? (get item "versionId"))
                                             (string? (get item "responsibilityId"))
                                             (string? (get item "object"))
                                             (string? (get item "bucketIncarnationId"))
                                             (= (get item "bucketIncarnationId")
                                                (get item "sourceBucketIncarnationId"))
                                             (every? #(and (number? %) (<= 0 %) (zero? (rem % 1)))
                                                     (map item ["poolIndex" "setIndex"])))]
                              {:node (get node "nodeId")
                               :id (get item "responsibilityId")
                               :topology topology
                               :key (get item "object")}))]
          (cond
            (nil? next-cursor) {:topology topology :records records}
            (and (string? next-cursor) (< (count seen) 15)
                 (not (contains? seen next-cursor)))
            (recur next-cursor (conj seen next-cursor) topology records)))))))

(defn- mrf-replay-idle?
  [opts expected-nodes topology]
  (let [response (admin/mrf-status! opts)
        doc (when (= 200 (:status response)) (admin/response-json response))
        nodes (get doc "nodes")]
    (and (true? (get doc "pageComplete")) (nil? (get doc "nextCursor"))
         (= topology (get doc "topologyFingerprint"))
         (pos? expected-nodes) (= expected-nodes (count nodes))
         (every? (fn [node]
                   (let [summary (get-in node ["reply" "summary"])
                         active (get summary "activeResponsibilityCount")]
                     (and (= "ok" (get node "state"))
                          (true? (get summary "checkpointReadable"))
                          (number? active) (zero? active))))
                 nodes))))

(defn- held-mrf-witness-status
  [opts {:keys [node id topology]}]
  (try
    (let [response (admin/mrf-responsibility! (assoc opts :node node :id id))
          doc (when (= 200 (:status response)) (admin/response-json response))
          [peer] (get doc "nodes")
          observation (get-in peer ["reply" "observation"])
          version (get observation "contractVersion")
          item (get observation "responsibility")]
      (when (and (true? (get doc "pageComplete")) (= topology (get doc "topologyFingerprint"))
                 (= 1 (count (get doc "nodes"))) (= node (get peer "nodeId")) (= "ok" (get peer "state"))
                 (number? version) (== 1 version) (contains? observation "responsibility"))
        (cond
          (nil? item) :absent
          (= id (get item "responsibilityId")) :retained)))
    (catch IOException _ nil)))

(defn- wait-for-held-delete-candidate
  [opts bucket keys]
  (let [deadline (+ (System/nanoTime) 45000000000)]
    (loop []
      (let [records (:records (try (held-mrf-snapshot opts bucket) (catch IOException _ nil)))]
        (if-let [key (some #(when (contains? keys (:key %)) (:key %)) records)]
          {:key key :mrf-witnesses (set (filter #(= key (:key %)) records))}
          (when (< (System/nanoTime) deadline)
            (Thread/sleep 1000)
            (recur)))))))

(defn- observe-deleted-mrf-keys
  [test bucket witnesses]
  (let [keys (set (map :key witnesses))
        observations (for [node (:nodes test)]
                       (let [conn (node-client test node)]
                         (try
                           (into {} (for [key keys]
                                      [key (try
                                             (s3/head-object! conn bucket key)
                                             :present
                                             (catch S3Exception e
                                               (when (= 404 (.statusCode e)) :absent))
                                             (catch SdkClientException _ nil))]))
                           (finally (s3/close-client! conn)))))
        observations (vec observations)]
    {:verified-deleted-keys (set (filter (fn [key]
                                          (and (seq observations)
                                               (every? #(= :absent (get % key)) observations))) keys))
     :resurrected-keys (set (filter (fn [key] (some #(= :present (get % key)) observations)) keys))}))

(defrecord FreshClusterMrfClient [conn http endpoint bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (node-client test node)
           :http (admin/make-http-client (:request-timeout-ms test 10000))
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [first-node (first (:nodes test))
              ep (topo/endpoint-url first-node (:s3-port test 9000))
              c (node-client test first-node)
              h (admin/make-http-client 5000)]
          (try
            (s3/ensure-bucket! c bucket :versioned? false)
            (let [s-doc (admin/response-json (admin/scanner-status! {:http h :endpoint ep
                                                                     :access-key (:access-key test)
                                                                     :secret-key (:secret-key test)}))
                  base-cycle (long (or (extract-scanner-cycle s-doc) 0))]
              (swap! state assoc :baseline-cycle base-cycle :setup-done? true))
            (finally
              (s3/close-client! c)
              (admin/close-http-client! h)))))))

  (invoke! [_ test op]
    (case (:f op)
      :fresh-mrf-put
      (let [key (get-in op [:value :key])]
        (try
          (let [{:keys [sha256]} (s3/put-object! conn bucket key (:payload @state))]
            (swap! state update :keys conj key)
            (assoc op :type :ok :value {:key key :sha256 sha256}))
          (catch Throwable e (write-err op e))))

      :fresh-mrf-delete
      (if-let [keys (not-empty (:keys @state))]
        (try
          (let [opts {:http http :endpoint endpoint :access-key (:access-key test)
                      :secret-key (:secret-key test)}
                candidate (if (get-in op [:value :held-only?])
                            (wait-for-held-delete-candidate opts bucket keys)
                            {:key (rand-nth (vec keys)) :mrf-witnesses #{}})]
            (if-let [{:keys [key mrf-witnesses]} candidate]
              (do
                (s3/delete-object! conn bucket key)
                (swap! state #(-> % (update :keys disj key) (update :mrf-witnesses into mrf-witnesses)))
                (assoc op :type :ok :value candidate))
              (assoc op :type :fail :error :no-witnessed-held-key)))
          (catch Throwable e (write-err op e)))
        (assoc op :type :fail :error :no-keys-yet))

      :corrupt-usage-bkp
      (let [target (first (:nodes test))
            res (if target (corrupt-usage-cache-bkp! test target) {:injected? false})]
        (when (:injected? res)
          (swap! state assoc :bkp-corrupted? true))
        (assoc op :type :ok :value res))

      :fresh-mrf-verify
      (try
        (let [mrf-opts {:http http :endpoint endpoint :access-key (:access-key test)
                        :secret-key (:secret-key test)}
              witnesses (:mrf-witnesses @state)
              topology (:topology (first witnesses))
              mrf-deadline (+ (System/nanoTime) 120000000000)
              mrf-evidence (when (seq witnesses)
                             (loop []
                               (let [idle? (try (mrf-replay-idle? mrf-opts (count (:nodes test)) topology)
                                                (catch IOException _ false))
                                     statuses (when idle?
                                                (mapv #(held-mrf-witness-status mrf-opts %) witnesses))
                                     complete? (and idle? (every? some? statuses))
                                     retained (when complete?
                                                (into #{} (keep (fn [[witness status]]
                                                                  (when (= :retained status) witness)))
                                                      (map vector witnesses statuses)))]
                                 (if (or (and complete? (empty? retained))
                                         (>= (System/nanoTime) mrf-deadline))
                                   {:mrf-observation-complete? complete? :retained-witnesses retained}
                                   (do (Thread/sleep 1000) (recur))))))
              key-evidence (when (seq witnesses) (observe-deleted-mrf-keys test bucket witnesses))
              resp-r (admin/mrf-responsibilities! {:http http :endpoint endpoint
                                                   :access-key (:access-key test)
                                                   :secret-key (:secret-key test)})
              resp-c (admin/mrf-status! {:http http :endpoint endpoint
                                         :access-key (:access-key test)
                                         :secret-key (:secret-key test)})
              held (or (admin/extract-held-unverified-legacy-count resp-r)
                       (admin/extract-held-unverified-legacy-count resp-c))
              deadline (+ (System/currentTimeMillis) (if (seq (:nodes test)) 20000 0))
              base-cycle (long (:baseline-cycle @state 0))
              cluster-eps (if (seq (:nodes test))
                            (mapv #(topo/endpoint-url % (:s3-port test 9000)) (:nodes test))
                            [endpoint])
              poll-cluster-scanner (fn []
                                     (let [docs (keep (fn [ep]
                                                        (try
                                                          (admin/response-json
                                                           (admin/scanner-status! {:http http :endpoint ep
                                                                                   :access-key (:access-key test)
                                                                                   :secret-key (:secret-key test)}))
                                                          (catch Throwable _ nil)))
                                                      cluster-eps)]
                                       (when (seq docs)
                                         (apply max-key #(long (or (extract-scanner-cycle %) -1)) docs))))
              scan-doc
              (loop []
                (let [sd (poll-cluster-scanner)
                      cyc (long (or (extract-scanner-cycle sd) 0))]
                  (if (or (> cyc base-cycle) (> (System/currentTimeMillis) deadline))
                    sd
                    (do (Thread/sleep 1000) (recur)))))
              post-cycle (extract-scanner-cycle scan-doc)
              failed-cycles (long (or (get-in scan-doc ["metrics" "failed_cycles"]) 0))
              cycles-ok? (when (number? post-cycle)
                           (> (long post-cycle) base-cycle))
              retry-storm? (when (map? scan-doc)
                             (>= failed-cycles 10))]
          (assoc op :type :ok
                 :value (merge {:endpoint endpoint
                         :admin-unavailable? (and (nil? held) (nil? scan-doc))
                         :held-unverified-legacy held
                         :baseline-cycle base-cycle
                         :post-cycle post-cycle
                         :scanner-cycles-completed? cycles-ok?
                         :bkp-quorum-stalled? (if (boolean? cycles-ok?) (not cycles-ok?) nil)
                         :retry-bucket-storm? retry-storm?} mrf-evidence key-evidence)))
        (catch Throwable e (read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn fresh-cluster-mrf-no-legacy-storm-workload
  "Freshly initialized cluster under `:slow-disk` + `:packet` write stalls and
  `.usage-cache.bin.bkp` corruption. Verifies retirement of observed held
  responsibilities after acknowledged deletes and independent scanner progress."
  [opts]
  (let [seq-n (atom 0)
        state (atom {:keys #{} :baseline-cycle 0 :mrf-witnesses #{}
                     :payload (byte-array (* 2 1024 1024))})
        put-gen (fn [_ _]
                  (let [i (swap! seq-n inc)]
                    {:type :invoke :f :fresh-mrf-put
                     :value {:key (str "fresh-mrf-" i)}}))
        del-gen (fn [_ _] {:type :invoke :f :fresh-mrf-delete})]
    {:client (FreshClusterMrfClient. nil nil nil (:bucket opts) state)
     :db-env {:RUSTFS_SCANNER_ENABLED "true"
              :RUSTFS_SCANNER_START_DELAY_SECS "2"
              :RUSTFS_SCANNER_CYCLE "3"
              :RUSTFS_SCANNER_SPEED "fastest"
              :RUSTFS_HEAL_ENABLED "true"
              :RUSTFS_HEAL_AUTO_HEAL_ENABLE "true"
              :RUSTFS_HEAL_MRF_ENABLE "true"
              :RUSTFS_SHARD_INTEGRITY_WRITE "false"}
     :warmup-generator (gen/once {:type :invoke :f :corrupt-usage-bkp})
     :generator (gen/mix [put-gen put-gen del-gen])
     :final-generator (gen/phases
                       (gen/once {:type :invoke :f :fresh-mrf-delete :value {:held-only? true}})
                       (gen/once {:type :invoke :f :fresh-mrf-verify}))
     :checker (acheck/fresh-cluster-mrf-no-legacy-storm-checker)}))

;; ---------------------------------------------------------------------------
;; 11. Windowed Bulk Delete S3C-1307 & Precondition Preservation Workload
;;     (#9707, #9893, #9892-B4)
;; ---------------------------------------------------------------------------

(def ^:private s3c1307-timeout-ms 10000)

(defn- s3c1307-deadline-client
  "Build an S3 client with strict `maxAttempts=1` and 10,000 ms read/API deadline."
  [test node]
  (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test 9000))
                   :access-key (:access-key test)
                   :secret-key (:secret-key test)
                   :timeout-ms s3c1307-timeout-ms}))

(defn- s3c1307-mixed-keys
  "Generate `n` distinct physical keys mixing lowercase, uppercase, UTF-8, and
  directory trailing-slash spellings to exercise lock-window grouping and path safety."
  [prefix n]
  (mapv (fn [i]
          (case (long (mod i 4))
            0 (format "%s-lower/k-%03d" prefix i)
            1 (format "%s-Upper/K-%03d" prefix i)
            2 (format "%s-café/k-%03d" prefix i)
            3 (format "%s-dir-%03d/" prefix i)))
        (range n)))

(defn- interleave-hot-rows
  "Insert 16 repeated rows for `hot-key` non-adjacently across `base-rows` so
  windowed locking must group non-adjacent duplicates under one physical lock."
  [hot-key base-rows]
  (let [v (vec base-rows)
        n (count v)
        q1 (quot n 4)
        q2 (quot n 2)
        q3 (quot (* 3 n) 4)
        hot4 (vec (repeat 4 {:key hot-key}))]
    (vec (concat hot4
                 (subvec v 0 q1)
                 hot4
                 (subvec v q1 q2)
                 hot4
                 (subvec v q2 q3)
                 hot4
                 (subvec v q3 n)))))

(defn- run-overlapping-puts!
  "Spawn concurrent PUT workers against `targets` while `stop-flag` is false.
  Returns a future resolving to `{:attempts :ok :put-503-count :outcomes}`."
  [test bucket targets stop-flag]
  (let [nodes (vec (or (seq (:nodes test)) ["n1"]))]
    (future
      (let [clients (mapv #(s3c1307-deadline-client test %) (take (min 4 (count nodes)) nodes))]
        (try
          (loop [iter 0
                 ok 0
                 http-503 0
                 outcomes []]
            (if (or @stop-flag (>= iter 32))
              {:attempts iter :ok ok :put-503-count http-503 :outcomes outcomes}
              (let [target (nth targets (mod iter (count targets)))
                    c (nth clients (mod iter (count clients)))
                    body (str "s3c1307-overlap-" iter "-" target)
                    res (try
                          (let [r (s3/put-object! c bucket target body)]
                            {:ok? true :key target :version-id (:version-id r) :sha256 (:sha256 r)})
                          (catch Throwable e
                            (let [{:keys [class status code message]} (s3/classify-exception e)]
                              {:ok? false :key target :status status :code code :class class :message message})))]
                (recur (inc iter)
                       (if (:ok? res) (inc ok) ok)
                       (if (or (= 503 (:status res))
                               (contains? #{"ServiceUnavailable" "SlowDown"} (:code res)))
                         (inc http-503)
                         http-503)
                       (conj outcomes res)))))
          (finally
            (doseq [c clients] (s3/close-client! c))))))))

(defn- temporarily-degrade-to-rq!
  "When the topology has `rq < wq` (for example `:4x1`, `:2x2`, `:3x2`, `:4x2`),
  temporarily make `(- drives rq)` drives inaccessible so `rq <= online < wq`,
  invoke `(f degraded?)`, and unconditionally restore drive permissions in `finally`."
  [test f]
  (let [spec (get topo/topologies (:topology test))
        rq (long (or (:read-quorum spec) 0))
        wq (long (or (:write-quorum spec) 0))
        drives (long (or (:drives spec) 0))
        dpn (long (or (:drives-per-node spec) 1))
        nodes (vec (:nodes test))
        to-fault (if (and (pos? rq) (< rq wq) (seq nodes))
                   (- drives rq)
                   0)
        targets (when (pos? to-fault)
                  (vec (take to-fault
                             (for [n (reverse nodes)
                                   d (range 1 (inc dpn))]
                               [n (topo/data-dir d)]))))]
    (if (empty? targets)
      (f {:degraded? false :online-drives drives :rq rq :wq wq})
      (let [faulted (atom [])]
        (try
          (doseq [[n dir] targets]
            (try
              (c/on-nodes test [n]
                          (fn [_ _]
                            (c/su (c/exec :chmod "000" dir))))
              (swap! faulted conj [n dir])
              (catch Throwable _)))
          (when (seq @faulted)
            (Thread/sleep 400))
          (f {:degraded? (boolean (seq @faulted))
              :faulted-drives (count @faulted)
              :online-drives (- drives (count @faulted))
              :rq rq
              :wq wq})
          (finally
            (doseq [[n dir] @faulted]
              (try
                (c/on-nodes test [n]
                            (fn [_ _]
                              (c/su (c/exec :chmod "755" dir))))
                (catch Throwable _)))
            (when (seq @faulted)
              (Thread/sleep 300))))))))

(defn- susp-rwlock-for
  "Return a shared ReentrantReadWriteLock coordinating Suspended bucket
  versioning transitions against concurrent Suspended batch/overlap ops."
  ^ReentrantReadWriteLock [state-atom]
  (or (:susp-rw-lock @state-atom)
      (locking state-atom
        (or (:susp-rw-lock @state-atom)
            (let [rw (ReentrantReadWriteLock.)]
              (swap! state-atom assoc :susp-rw-lock rw)
              rw)))))

(defn- with-read-lock*
  [^ReentrantReadWriteLock rw f]
  (let [rl (.readLock rw)]
    (.lock rl)
    (try (f) (finally (.unlock rl)))))

(defn- with-write-lock*
  [^ReentrantReadWriteLock rw f]
  (let [wl (.writeLock rw)]
    (.lock wl)
    (try (f) (finally (.unlock wl)))))

(defrecord BulkDeleteWindowedS3C1307Client [conn http endpoint base-bucket state]
  client/Client
  (open! [this test node]
    (assoc this
           :conn (s3c1307-deadline-client test node)
           :http (admin/make-http-client s3c1307-timeout-ms)
           :endpoint (topo/endpoint-url node (:s3-port test 9000))))

  (setup! [_ test]
    (locking state
      (when-not (:setup-done? @state)
        (let [first-node (first (:nodes test))
              c (s3c1307-deadline-client test first-node)
              en-bkt (str base-bucket "-s3c-en")
              susp-bkt (str base-bucket "-s3c-susp")
              worm-bkt (str base-bucket "-s3c-worm")
              unver-bkt (str base-bucket "-s3c-unver")]
          (try
            (s3/ensure-bucket! c en-bkt :versioned? true)
            (s3/ensure-bucket! c susp-bkt :versioned? true)
            (s3/set-bucket-versioning! c susp-bkt :suspended)
            (s3/ensure-bucket! c worm-bkt :object-lock? true)
            (s3/ensure-bucket! c unver-bkt :versioned? false)
            (let [until (.plus (Instant/now) 30 ChronoUnit/DAYS)
                  w-res (s3/put-object! c worm-bkt "s3c-worm-locked-0" "s3c1307-worm-compliance-body")]
              (s3/put-object-retention! c worm-bkt "s3c-worm-locked-0" :compliance until
                                        :version-id (:version-id w-res))
              (s3/put-object-legal-hold! c worm-bkt "s3c-worm-locked-0" true
                                         :version-id (:version-id w-res))
              (swap! state assoc
                     :en-bucket en-bkt
                     :susp-bucket susp-bkt
                     :worm-bucket worm-bkt
                     :unver-bucket unver-bkt
                     :worm {"s3c-worm-locked-0" {:version-id (:version-id w-res)
                                                 :sha256 (:sha256 w-res)}}
                     :hot-targets #{}
                     :tail-targets #{}
                     :setup-done? true))
            (finally
              (s3/close-client! c)))))))

  (invoke! [_ test op]
    (let [{:keys [en-bucket susp-bucket worm-bucket unver-bucket]} @state
          en-bkt (or en-bucket (str base-bucket "-s3c-en"))
          susp-bkt (or susp-bucket (str base-bucket "-s3c-susp"))
          worm-bkt (or worm-bucket (str base-bucket "-s3c-worm"))
          unver-bkt (or unver-bucket (str base-bucket "-s3c-unver"))]
      (case (:f op)
        :s3c1307-batch-delete
        (let [{:keys [batch-size mode seq-id]} (:value op)
              bkt (if (= :suspended mode) susp-bkt en-bkt)
              prefix (format "b%d-%s-%d" (long batch-size) (name mode) (long (or seq-id 0)))
              hot-key (str prefix "-hot/k-000")
              seeded-keys (s3c1307-mixed-keys prefix (long batch-size))
              tail-key (last seeded-keys)
              older-null-key (str prefix "-older-null/k-0")
              susp-overlap-key (str prefix "-susp-overlap/k-0")
              dir-null-key (str prefix "-dir-null/")
              rw (when (= :suspended mode) (susp-rwlock-for state))]
          (try
            (let [older-null-newer-vid
                  (when (= :suspended mode)
                    ;; Write-lock protects the brief Suspended -> Enabled -> Suspended transition
                    ;; so concurrent Suspended batches/overlap PUTs never observe Enabled mode.
                    (with-write-lock*
                     rw
                     (fn []
                       ;; Seed a `"null"` delete marker while Suspended, enable versioning to write
                       ;; a newer UUID version above it (demoting `"null"` DM to isLatest=false,
                       ;; matching S3C-1310 / DST Phase 6c), then unconditionally restore Suspended.
                       (s3/put-object! conn bkt older-null-key (str "older-null-seed-" prefix))
                       (s3/delete-object! conn bkt older-null-key)
                       (try
                         (s3/set-bucket-versioning! conn bkt :enabled)
                         (:version-id (s3/put-object! conn bkt older-null-key (str "older-null-newer-" prefix)))
                         (finally
                           (s3/set-bucket-versioning! conn bkt :suspended))))))
                  run-batch!
                  (fn []
                    ;; Seed hot key + all mixed physical keys (lowercase, Uppercase, UTF-8, dir/)
                    (s3/put-object! conn bkt hot-key (str "seed-hot-" prefix))
                    (doseq [k seeded-keys]
                      (s3/put-object! conn bkt k (str "seed-" k)))
                    (when (= :suspended mode)
                      ;; Seed dir-null/ with `versionId=null` and susp-overlap-key for concurrent PUT checks.
                      (s3/put-object! conn bkt dir-null-key (str "dir-null-seed-" prefix))
                      (s3/put-object! conn bkt susp-overlap-key (str "susp-overlap-seed-" prefix)))
                    (swap! state (fn [s]
                                   (-> s
                                       (update :hot-targets (fnil conj #{}) [bkt hot-key])
                                       (update :tail-targets (fnil conj #{}) [bkt tail-key]))))
                    (let [base-rows (cond-> (mapv (fn [k] {:key k}) seeded-keys)
                                      (= :suspended mode)
                                      (into [{:key older-null-key}
                                             {:key dir-null-key}
                                             {:key dir-null-key :version-id "null"}]))
                          batch-rows (interleave-hot-rows hot-key base-rows)
                          overlap-targets (if (= :suspended mode)
                                            [tail-key susp-overlap-key]
                                            [hot-key tail-key])
                          stop-flag (atom false)
                          overlap-fut (run-overlapping-puts! test bkt overlap-targets stop-flag)
                          t0 (System/nanoTime)
                          del-res (try
                                    {:ok? true
                                     :resp (s3/delete-objects! conn bkt batch-rows :timeout-ms s3c1307-timeout-ms)
                                     :latency-ms (/ (- (System/nanoTime) t0) 1e6)}
                                    (catch Throwable e
                                      {:ok? false
                                       :error e
                                       :latency-ms (/ (- (System/nanoTime) t0) 1e6)}))
                          _ (reset! stop-flag true)
                          overlap-stats (try
                                          (deref overlap-fut 15000 {:attempts 0 :ok 0 :put-503-count 0 :outcomes []})
                                          (catch Throwable _ {:attempts 0 :ok 0 :put-503-count 0 :outcomes []}))]
                      (if-not (:ok? del-res)
                        (let [e (:error del-res)
                              {:keys [class status code message]} (s3/classify-exception e)]
                          (assoc op :type (if (#{:precondition :definite-fail} class) :fail :info)
                                 :value {:bucket bkt :batch-size batch-size :mode mode
                                         :latency-ms (:latency-ms del-res)
                                         :timed-out? (boolean (re-find #"(?i)timeout|timed out|deadline" (str message)))
                                         :overlap-put-503-count (:put-503-count overlap-stats)}
                                 :error [class status code message]))
                        (let [{:keys [deleted errors]} (:resp del-res)
                              hot-slots (vec (filter #(= hot-key (:key %)) deleted))
                              older-null-ok?
                              (when (= :suspended mode)
                                (let [lv (s3/list-versions! conn bkt :prefix older-null-key)
                                      dms (filter #(= older-null-key (:key %)) (:delete-markers lv))
                                      vs (filter #(= older-null-key (:key %)) (:versions lv))
                                      latest-dms (filter :latest? dms)]
                                  (and (not (str/blank? (str older-null-newer-vid)))
                                       (not= "null" older-null-newer-vid)
                                       (= 1 (count dms))
                                       (= 1 (count latest-dms))
                                       (= "null" (:version-id (first latest-dms)))
                                       (empty? (filter :latest? vs))
                                       (boolean (some #(and (= older-null-newer-vid (:version-id %))
                                                            (not (:latest? %)))
                                                      vs)))))
                              dir-null-ok?
                              (when (= :suspended mode)
                                (let [dir-errs (filter #(= dir-null-key (:key %)) errors)
                                      dir-dels (filter #(= dir-null-key (:key %)) deleted)]
                                  (and (empty? dir-errs) (>= (count dir-dels) 2))))
                              susp-overlap-ok?
                              (when (= :suspended mode)
                                (let [post-put (s3/put-object! conn bkt susp-overlap-key (str "susp-overlap-post-" prefix))
                                      obs (observe-object conn bkt susp-overlap-key)]
                                  (and (:found? obs) (= (:sha256 post-put) (:sha256 obs)))))]
                          (assoc op :type :ok
                                 :value (cond-> {:bucket bkt
                                                 :batch-size batch-size
                                                 :mode mode
                                                 :pools (long (:pools test 1))
                                                 :latency-ms (:latency-ms del-res)
                                                 :hot-key hot-key
                                                 :hot-key-slot-count 16
                                                 :hot-key-slots hot-slots
                                                 :deleted-count (count deleted)
                                                 :errors errors
                                                 :overlap-put-attempts (:attempts overlap-stats)
                                                 :overlap-put-ok (:ok overlap-stats)
                                                 :overlap-put-503-count (:put-503-count overlap-stats)}
                                          (= :suspended mode)
                                          (assoc :older-null-newer-vid older-null-newer-vid
                                                 :suspended-older-null-replaced? (boolean older-null-ok?)
                                                 :suspended-overlap-null-slot-ok? (boolean susp-overlap-ok?)
                                                 :dir-null-pair-ok? (boolean dir-null-ok?))))))))]
              (if (= :suspended mode)
                (with-read-lock* rw run-batch!)
                (run-batch!)))
            (catch Throwable e
              (write-err op e))))

        :s3c1307-multipool-batch
        (let [seq-id (long (get-in op [:value :seq-id] 0))
              unver-keys (s3c1307-mixed-keys (str "mp-unver-" seq-id) 32)
              ver-keys (s3c1307-mixed-keys (str "mp-ver-" seq-id) 16)]
          (try
            ;; 1. Unversioned multi-pool batch
            (doseq [k unver-keys]
              (s3/put-object! conn unver-bkt k (str "unver-" k)))
            (let [t0 (System/nanoTime)
                  u-res (s3/delete-objects! conn unver-bkt (mapv #(hash-map :key %) unver-keys)
                                            :timeout-ms s3c1307-timeout-ms)
                  u-lat (/ (- (System/nanoTime) t0) 1e6)
                  ;; 2. Explicit-version multi-pool batch (two versions per key, non-adjacent)
                  v1-rows (mapv (fn [k]
                                  (let [r (s3/put-object! conn en-bkt k (str "mp-v1-" k))]
                                    {:key k :version-id (:version-id r)}))
                                ver-keys)
                  v2-rows (mapv (fn [k]
                                  (let [r (s3/put-object! conn en-bkt k (str "mp-v2-" k))]
                                    {:key k :version-id (:version-id r)}))
                                ver-keys)
                  explicit-rows (vec (concat v1-rows v2-rows))
                  t1 (System/nanoTime)
                  v-res (s3/delete-objects! conn en-bkt explicit-rows :timeout-ms s3c1307-timeout-ms)
                  v-lat (/ (- (System/nanoTime) t1) 1e6)
                  all-errs (vec (concat (:errors u-res) (:errors v-res)))
                  expected-vset (set (map (juxt :key :version-id) explicit-rows))
                  deleted-vset (set (map (juxt :key :version-id) (:deleted v-res)))]
              (assoc op :type :ok
                     :value {:pools (long (:pools test 1))
                             :latency-ms (max u-lat v-lat)
                             :unversioned-latency-ms u-lat
                             :explicit-version-latency-ms v-lat
                             :unversioned-ok? (and (empty? (:errors u-res))
                                                   (= (count unver-keys) (count (:deleted u-res))))
                             :explicit-version-ok? (and (empty? (:errors v-res))
                                                        (= expected-vset deleted-vset))
                             :errors all-errs}))
            (catch Throwable e
              (write-err op e))))

        :s3c1307-overlap-put
        (let [targets (vec (concat (:hot-targets @state) (:tail-targets @state)))
              [target-bkt target-k] (if (seq targets)
                                      (rand-nth targets)
                                      [en-bkt "s3c-overlap-fallback-0"])
              body (str "s3c-concurrent-put-" (System/nanoTime))]
          (try
            (let [put-fn #(s3/put-object! conn target-bkt target-k body)
                  r (if (= target-bkt susp-bkt)
                      (with-read-lock* (susp-rwlock-for state) put-fn)
                      (put-fn))]
              (assoc op :type :ok :value {:bucket target-bkt :key target-k :version-id (:version-id r) :sha256 (:sha256 r)}))
            (catch Throwable e
              (let [{:keys [class status code message]} (s3/classify-exception e)]
                (if (= 503 status)
                  (assoc op :type :fail
                         :value {:bucket target-bkt :key target-k :status 503 :code code :http-503? true}
                         :error [class status code message])
                  (let [res (write-err op e)]
                    (if (= :info (:type res))
                      (assoc res :value {:bucket target-bkt :key target-k})
                      res)))))))

        :s3c1307-conditional-pair
        ;; PR #9892-B4: duplicate [valid If-Match, stale If-Match] in BOTH orders must
        ;; preserve per-row Deleted vs PreconditionFailed without collapsing results.
        (let [{:keys [order seq-id]} (:value op)
              k (format "s3c-cond-%s-%d" (name order) (long (or seq-id 0)))
              body (str "s3c-cond-payload-" k)]
          (try
            (let [put-res (s3/put-object! conn unver-bkt k body)
                  hd (s3/head-object! conn unver-bkt k)
                  valid-etag (str "\"" (:etag put-res) "\"")
                  stale-etag "\"00000000000000000000000000000000\""
                  valid-row (cond-> {:key k :if-match valid-etag}
                              (number? (:content-length hd)) (assoc :if-match-size (:content-length hd))
                              (number? (:last-modified hd)) (assoc :if-match-last-modified-time (:last-modified hd)))
                  stale-row {:key k :if-match stale-etag}
                  rows (if (= :stale-first order)
                         [stale-row valid-row]
                         [valid-row stale-row])
                  t0 (System/nanoTime)
                  res (s3/delete-objects! conn unver-bkt rows :timeout-ms s3c1307-timeout-ms)
                  lat (/ (- (System/nanoTime) t0) 1e6)
                  valid-deleted? (and (= 1 (count (:deleted res)))
                                      (= k (:key (first (:deleted res)))))
                  stale-precond? (and (= 1 (count (:errors res)))
                                      (= k (:key (first (:errors res))))
                                      (= "PreconditionFailed" (:code (first (:errors res)))))]
              (assoc op :type :ok
                     :value {:order order
                             :key k
                             :latency-ms lat
                             :deleted (:deleted res)
                             :errors (:errors res)
                             :valid-deleted? valid-deleted?
                             :stale-precondition-failed? stale-precond?}))
            (catch Throwable e
              (write-err op e))))

        :s3c1307-degraded-worm-delete
        ;; Degraded WORM (rq <= online < wq): batch DeleteObjects MUST preserve
        ;; `:code "AccessDenied"` (never ServiceUnavailable or ErasureWriteQuorum).
        (let [w (get-in @state [:worm "s3c-worm-locked-0"])]
          (if-not w
            (assoc op :type :fail :error :no-worm-seed)
            (temporarily-degrade-to-rq!
             test
             (fn [deg-info]
               (try
                 (let [t0 (System/nanoTime)
                       res (s3/delete-objects! conn worm-bkt
                                               [{:key "s3c-worm-locked-0" :version-id (:version-id w)}]
                                               :bypass-governance? true
                                               :timeout-ms s3c1307-timeout-ms)
                       lat (/ (- (System/nanoTime) t0) 1e6)
                       worm-del? (boolean (some #(= "s3c-worm-locked-0" (:key %)) (:deleted res)))
                       worm-err (first (filter #(= "s3c-worm-locked-0" (:key %)) (:errors res)))]
                   (assoc op :type :ok
                          :value (merge deg-info
                                        {:key "s3c-worm-locked-0"
                                         :version-id (:version-id w)
                                         :latency-ms lat
                                         :worm-deleted? worm-del?
                                         :worm-error-code (:code worm-err)
                                         :deleted (:deleted res)
                                         :errors (:errors res)})))
                 (catch Throwable e
                   (let [{:keys [class status code message]} (s3/classify-exception e)]
                     (assoc op :type :fail
                            :value (merge deg-info
                                          {:key "s3c-worm-locked-0"
                                           :status status
                                           :code code
                                           :worm-error-code code})
                            :error [class status code message]))))))))

        :s3c1307-restart-barrier
        (try
          (if (seq (:nodes test))
            (let [r (rdb/reconfigure-and-restart-cluster! test {})]
              (assoc op :type :ok :value (assoc r :restarted? true)))
            (assoc op :type :ok :value {:restarted? false :reason :no-nodes}))
          (catch Throwable e
            (read-err op e)))

        :s3c1307-final-verify
        (locking state
          (try
            (let [inv-en (retry-transient-read! #(s3/list-versions! conn en-bkt))
                  inv-susp (retry-transient-read! #(s3/list-versions! conn susp-bkt))
                  inv-worm (retry-transient-read! #(s3/list-versions! conn worm-bkt))
                  worm-checks (vec
                               (for [[k {:keys [version-id sha256]}] (:worm @state)]
                                 (let [obs (retry-transient-read! #(observe-object conn worm-bkt k :version-id version-id))]
                                   {:key k
                                    :version-id version-id
                                    :found? (boolean (:found? obs))
                                    :sha-ok? (= sha256 (:sha256 obs))})))
                  ;; Inspect locks only after all S3 inventory and WORM reads finish
                  ;; (serialized across workers). Poll up to 5s (1s apart) when any fresh
                  ;; (elapsed_secs < 2) lock appears so transient background delete-recovery
                  ;; locks settle while genuinely leaked locks persist and age.
                  locks-res (fetch-leaked-locks http test endpoint [en-bkt susp-bkt worm-bkt unver-bkt]
                                                {:max-attempts 6 :poll-ms 1000})]
              (assoc op :type :ok
                     :value {:endpoint endpoint
                             :inventories {en-bkt inv-en
                                           susp-bkt inv-susp
                                           worm-bkt inv-worm}
                             :top-locks-checked? (:checked? locks-res)
                             :top-locks-status (:status locks-res)
                             :leaked-locks (:leaked locks-res)
                             :worm-checks worm-checks}))
            (catch Throwable e
              (read-err op e)))))))

  (teardown! [_ _test])
  (close! [_ _test]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn bulk-delete-windowed-s3c1307-workload
  "Windowed bulk-delete workload covering PRs `#9707`, `#9893`, and `#9892-B4`
  on single-pool and multi-pool (`--pools >= 2`) clusters:
    - 32-key & 128-key `S3C-1307` (`Enabled` & `Suspended` with older `null` delete
      marker) mixing lowercase, uppercase, UTF-8, and directory keys with 16x
      repeated non-adjacent hot-key rows under 10s read deadline (`maxAttempts=1`);
    - Overlapping concurrent PUTs on hot & tail keys asserting 0 HTTP 503s;
    - Multi-pool unversioned & explicit-version batches;
    - `dir/` + `dir/?versionId=null` suspended pair;
    - Duplicate `[valid If-Match, stale If-Match]` in both orders;
    - Isolated sequential degraded WORM (`AccessDenied` preservation under
      `rq <= online < wq`) after concurrent bulk deletes drain and before restart;
    - Post-restart cross-node `ListObjectVersions` reconciliation + `/top/locks` leak check."
  [opts]
  (let [seq-n (atom 100)
        state (atom {:worm {} :hot-targets #{} :tail-targets #{} :susp-rw-lock (ReentrantReadWriteLock.)})
        batch-op (fn [sz mode]
                   (fn [_ _]
                     {:type :invoke :f :s3c1307-batch-delete
                      :value {:batch-size sz :mode mode :seq-id (swap! seq-n inc)}}))
        mp-gen (fn [_ _]
                 {:type :invoke :f :s3c1307-multipool-batch
                  :value {:seq-id (swap! seq-n inc)}})
        cond-op (fn [order]
                  (fn [_ _]
                    {:type :invoke :f :s3c1307-conditional-pair
                     :value {:order order :seq-id (swap! seq-n inc)}}))
        overlap-gen (fn [_ _] {:type :invoke :f :s3c1307-overlap-put})
        initial-matrix
        [(gen/once {:type :invoke :f :s3c1307-batch-delete :value {:batch-size 32 :mode :enabled :seq-id 1}})
         (gen/once {:type :invoke :f :s3c1307-batch-delete :value {:batch-size 128 :mode :enabled :seq-id 2}})
         (gen/once {:type :invoke :f :s3c1307-batch-delete :value {:batch-size 32 :mode :suspended :seq-id 3}})
         (gen/once {:type :invoke :f :s3c1307-batch-delete :value {:batch-size 128 :mode :suspended :seq-id 4}})
         (gen/once {:type :invoke :f :s3c1307-multipool-batch :value {:seq-id 5}})
         (gen/once {:type :invoke :f :s3c1307-conditional-pair :value {:order :valid-first :seq-id 6}})
         (gen/once {:type :invoke :f :s3c1307-conditional-pair :value {:order :stale-first :seq-id 7}})]]
    {:client (BulkDeleteWindowedS3C1307Client. nil nil nil (:bucket opts) state)
     :generator (gen/phases
                 initial-matrix
                 (gen/mix [(batch-op 32 :enabled)
                           (batch-op 128 :enabled)
                           (batch-op 32 :suspended)
                           (batch-op 128 :suspended)
                           mp-gen
                           (cond-op :valid-first)
                           (cond-op :stale-first)
                           overlap-gen
                           overlap-gen
                           overlap-gen]))
     :final-generator (gen/phases
                       ;; Run degraded WORM delete in its own isolated single-threaded phase
                       ;; after all concurrent bulk-delete workers drain, restoring all drives
                       ;; before the restart barrier.
                       (gen/once {:type :invoke :f :s3c1307-degraded-worm-delete})
                       (gen/once {:type :invoke :f :s3c1307-restart-barrier})
                       (gen/each-node (gen/once {:type :invoke :f :s3c1307-final-verify})))
     :checker (acheck/bulk-delete-windowed-s3c1307-checker)}))

;; ---------------------------------------------------------------------------
;; Registry
;; ---------------------------------------------------------------------------

(def upgrade-workloads
  {:rolling-upgrade-rollback rolling-upgrade-rollback-workload
   :rolling-upgrade-cas      rucas/rolling-upgrade-cas-workload})

(def advanced-workloads
  {:rolling-upgrade-rollback         rolling-upgrade-rollback-workload
   :rolling-upgrade-cas              rucas/rolling-upgrade-cas-workload
   :conditional-cas                  ccas/conditional-cas-workload
   :repl-delete-marker-chaos         rdm/repl-delete-marker-chaos-workload
   :cross-pool-lock-and-dual-commit  cross-pool-lock-and-dual-commit-workload
   :ec1-rejoin-and-double-fault      ec1-rejoin-and-double-fault-workload
   :donor-shard-provenance           donor-shard-provenance-workload
   :quota-v2-sharded-chaos           quota-v2-sharded-chaos-workload
   :slow-lock-rpc-h2-chaos           slow-lock-rpc-h2-chaos-workload
   :s3-tables-rename-chaos           s3-tables-rename-chaos-workload
   :versioned-site-repl-bulk-purge   versioned-site-repl-bulk-purge-workload
   :worm-adversarial-chaos           worm-adversarial-chaos-workload
   :fresh-cluster-mrf-no-legacy-storm fresh-cluster-mrf-no-legacy-storm-workload
   :bulk-delete-windowed-s3c1307     bulk-delete-windowed-s3c1307-workload})

;; rustfs/rustfs#9918. Overlay the stopped fixture drive with a fresh volume.
;; Keep the original filesystem mounted and restore it in DB teardown.
(def ^:private rhd-drive (topo/data-dir 1))
(def ^:private rhd-source "jepsen-delete-during-heal")

(defn- rhd-mounted? []
  ;; findmnt returns both the original mount and the overlay on Linux.
  ;; Match the visible filesystem by device number, not by line order.
  (let [visible (str/trim (c/exec :stat :-c "%Hd:%Ld" rhd-drive))
        mounts (str/split-lines (c/exec :findmnt :-nro "MAJ:MIN,SOURCE" :--target rhd-drive))]
    (boolean (some #{(str visible " " rhd-source)} mounts))))

(defn- rhd-fixture []
  (reify db/DB
    (setup! [_ _ _])
    (teardown! [_ test node]
      (when (= node (last (:nodes test)))
        (c/su
         (rdb/stop-node! test node)
         (when (rhd-mounted?) (c/exec :umount rhd-drive)))))))

(defn- rhd-trigger! [test conn target]
  (let [bucket (:bucket test)
        _ (s3/ensure-bucket! conn bucket :versioned? false)
        hashes (into (sorted-map)
                     (for [i (range (max 128 (:key-count test 128)))
                           :let [k (format "heal/key-%06d" i)
                                 size (if (zero? (mod i 8)) (topo/non-inline-object-bytes :4x1) 8192)
                                 body (s3/deterministic-payload-bytes (+ 100 i) size)]]
                       [k (:sha256 (s3/put-object! conn bucket k body))]))]
    (c/on-nodes test [target]
      (fn [t n]
        (c/su
         (rdb/stop-node! t n)
         (c/exec :mount :-t :tmpfs :-o "size=256m" rhd-source rhd-drive)
         (when-not (and (rhd-mounted?)
                        (str/blank? (c/exec :find rhd-drive :-mindepth 1 :-print :-quit)))
           (throw (ex-info "Expected a blank replacement drive" {:node n})))
         (c/exec :chown rdb/daemon-user rhd-drive)
         (rdb/start-node! t n))))
    {:replaced? true :node target :hashes hashes}))

(defn- rhd-healing? [test target]
  (get (c/on-nodes test [target]
         (fn [_ _]
           (c/su
            (and (rhd-mounted?)
                 (= "yes" (str/trim (c/exec :sh :-c
                                             "if test -f \"$1\"; then echo yes; else echo no; fi"
                                             :sh (str rhd-drive "/.rustfs.sys/healing.bin"))))))))
       target))

(defn- rhd-delete! [test conn target hashes]
  ;; Keep only distinct seeded keys. A second DELETE of an already missing key
  ;; cannot satisfy the overlap condition.
  (let [deadline (+ (System/nanoTime) (* 1000000000 (:time-limit test)))]
    (loop [targets (seq (take-nth 2 (rest (keys hashes)))) removed #{} overlap #{}]
      (cond
        (or (empty? targets) (> (System/nanoTime) deadline)) {:removed removed :overlap overlap}
        (rhd-healing? test target)
        (let [k (first targets)]
          (s3/delete-object! conn (:bucket test) k)
          (recur (next targets) (conj removed k)
                 (cond-> overlap (rhd-healing? test target) (conj k))))
        (seq removed) {:removed removed :overlap overlap}
        :else (do (Thread/sleep 100) (recur targets removed overlap))))))

(defn- rhd-final! [test node conn hashes removed]
  (let [http (admin/make-http-client (:request-timeout-ms test 5000))
        bucket (:bucket test)]
    (try
      (let [info (admin/get-storage-info!
                  (assoc (select-keys test [:access-key :secret-key])
                         :http http :endpoint (topo/endpoint-url node (:s3-port test))))
            storage (acheck/analyze-storage-info-healing (admin/response-json info))
            survivors (into {} (for [k (remove removed (keys hashes))]
                                 [k (:sha256 (s3/get-object! conn bucket k))]))
            absent (set (filter (fn [k]
                                  (try (s3/get-object! conn bucket k) false
                                       (catch Exception e
                                         (let [{:keys [class status]} (s3/classify-exception e)]
                                           (and (= :not-found class) (= 404 status))))))
                                removed))]
        {:node node :storage storage :survivors survivors :absent absent})
      (finally (admin/close-http-client! http)))))

(defrecord ReplacementHealDeleteClient [state]
  client/Client
  (open! [this _ _] this)
  (setup! [_ _])
  (invoke! [_ test {:keys [f node] :as op}]
    (let [target (last (:nodes test))
          conn (node-client test node)]
      (try
        (let [{:keys [hashes removed]} @state
              result (case f
                       :rhd-trigger-replacement (rhd-trigger! test conn target)
                       :rhd-delete (rhd-delete! test conn target hashes)
                       :rhd-proof (replacement/wait-for-record! test node target false)
                       :rhd-final-verify (rhd-final! test node conn hashes removed))]
          (when (#{:rhd-trigger-replacement :rhd-delete} f) (swap! state merge result))
          (assoc op :type (if (or (:error result) (and (= :rhd-proof f) (nil? (:proof result))))
                            :fail :ok)
                 :value result))
        (catch Exception e (read-err op e))
        (finally (s3/close-client! conn)))))
  (teardown! [_ _])
  (close! [_ _]))

(defn replacement-heal-delete-workload [{:keys [nodes topology pools faults]}]
  (when-not (and (= :4x1 topology) (= 1 pools) (= 4 (count nodes) (count (set nodes))) (empty? faults))
    (throw (ex-info "Use --topology 4x1 --pools 1 --faults none. The fixture replaces one drive." {})))
  (let [one (fn [f] (gen/once {:f f :node (first nodes)}))]
    {:client (->ReplacementHealDeleteClient (atom {}))
     :db-fixture (rhd-fixture)
     :db-env {:RUSTFS_HEAL_ENABLED "true" :RUSTFS_HEAL_AUTO_HEAL_ENABLE "true"
              :RUSTFS_HEAL_PAGE_PARALLEL_ENABLE "false"
              :RUSTFS_HEAL_REPLACEMENT_MOUNT_ROOTS rhd-drive
              :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
     :phased-generator-fn
     (fn [_ _ _]
       (gen/clients
        (gen/phases (one :rhd-trigger-replacement) (one :rhd-delete) (one :rhd-proof)
                    (map (fn [n] {:f :rhd-final-verify :node n}) nodes))))
     :checker (acheck/replacement-heal-delete-checker)}))
