(ns rustfs.jepsen.workloads
  "Core Jepsen consistency workloads for RustFS plus registry of storage,
  enterprise, scanner, and composite suites:
    - :register  -> Knossos linearizable single-object PUT / GET / DELETE / CAS
    - :append    -> Elle strict-serializable list-append over S3 conditional writes
    - :versioned -> S3 bucket versioning durability, hard-delete & non-resurrection
    - :multipart -> All-or-nothing multipart upload atomicity, abort & out-of-order parts
    - :list      -> Read-after-write & cross-node ListObjectsV2 convergence"
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [warn]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.util :as util]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.advanced-workloads :as awork]
            [rustfs.jepsen.api-compat :as api]
            [rustfs.jepsen.availability :as availability]
            [rustfs.jepsen.bootstrap-recovery :as bootstrap]
            [rustfs.jepsen.bucket-resync-scan-failure :as bucket-resync-scan-failure]
            [rustfs.jepsen.repl-delete-marker :as rdm]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.composite-workloads :as cwork]
            [rustfs.jepsen.delete-marker-recovery :as delete-markers]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.enterprise-workloads :as ework]
            [rustfs.jepsen.encrypted-versions :as enc]
            [rustfs.jepsen.ephyra-workloads :as ephyra-work]
            [rustfs.jepsen.express-workloads :as exwork]
            [rustfs.jepsen.mixed-replication :as mixed-repl]
            [rustfs.jepsen.foreground :as fg]
            [rustfs.jepsen.missing-shard :as shard]
            [rustfs.jepsen.iceberg-noop :as ino]
            [rustfs.jepsen.list-pressure :as lp]
            [rustfs.jepsen.oidc-rotation :as oidc-rotation]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.scanner-all-in-one :as saio]
            [rustfs.jepsen.scanner-hot-observation :as hot]
            [rustfs.jepsen.scanner-workloads :as swork]
            [rustfs.jepsen.storage-health :as health]
            [rustfs.jepsen.storage-workloads :as stwork]
            [rustfs.jepsen.suspended-versioning :as suspended]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.replacement-timeout :as replacement-timeout]
            [rustfs.jepsen.unmounted-drive :as unmounted-drive]))

(defn- make-node-client
  [test node]
  (s3/make-client (s3/client-opts-from-test test node)))

(defn- active-register-conn
  [client-rec test]
  (if (and (:conn-state client-rec) (:active-scheme-atom test) (:coordinator client-rec))
    (s3/retarget-client! (:conn-state client-rec) test (:coordinator client-rec))
    (:conn client-rec)))

(defn- handle-write-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (if (#{:precondition :definite-fail} class)
      (assoc op :type :fail :error [class status code message])
      (assoc op :type :info :error [class status code message]))))

(defn- handle-read-err
  [op ^Throwable e]
  (let [{:keys [class message code status]} (s3/classify-exception e)]
    (assoc op :type :fail :error [class status code message])))

;; ---------------------------------------------------------------------------
;; 1. Linearizable Register + Conditional CAS Workload (Knossos)
;; ---------------------------------------------------------------------------

(defn- await-mrf-drain
  [test coordinator]
  (let [http (admin/make-http-client-for-test test 2000)
        endpoint (topo/endpoint-url coordinator (:s3-port test) test)
        deadline (+ (System/nanoTime) (* 120 1000000000))]
    (try
      (loop []
        (let [doc (admin/response-json
                   (admin/mrf-status! {:http http :endpoint endpoint
                                       :access-key (:access-key test)
                                       :secret-key (:secret-key test) :timeout-ms 2000}))
              rows (get doc "nodes")
              counts (map #(get-in % ["reply" "summary" "activeResponsibilityCount"]) rows)]
          (cond
            (and (true? (get doc "pageComplete"))
                 (= (count (:nodes test)) (count rows))
                 (= (count rows) (count (set (map #(get % "nodeId") rows))))
                 (every? #(and (number? %) (zero? %)) counts))
            {:active (vec counts)}

            (< (System/nanoTime) deadline)
            (do (Thread/sleep 1000) (recur))

            :else
            (throw (ex-info "MRF did not report a complete drained cluster"
                            {:reported-active (vec counts)})))))
      (finally (admin/close-http-client! http)))))

(defrecord RegisterClient [conn bucket key]
  client/Client
  (open! [this test node]
    (let [client (make-node-client test node)
          state (atom {:scheme (topo/normalize-scheme test)
                       :endpoint (topo/endpoint-url node (:s3-port test 9000) test)
                       :client client})]
      (assoc this :conn client :conn-state state :coordinator node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [this test op]
    (let [key (get op :register-key key)
          active-conn (active-register-conn this test)
          op (cond-> (assoc op :coordinator (:coordinator this))
               (:cold-probe op) (assoc :node (:coordinator this)))]
      (case (:f op)
        :await-mrf-drain
        (try
          (assoc op :type :ok :value (await-mrf-drain test (:coordinator this)))
          (catch Throwable e
            (handle-read-err op e)))

        :read
        ;; Keep HTTP GET separate from strict EDN parsing so HTTP 200 silent
        ;; corruption or 0-byte truncation is recorded as an `:ok` corrupt
        ;; sentinel (which Knossos immediately rejects) instead of being
        ;; swallowed into a `:fail` read or misread as 404 `nil`.
        (let [fetched (try
                        {:ok? true :resp (s3/get-object! active-conn bucket key)}
                        (catch Throwable e
                          {:ok? false :error e}))]
          (if (:ok? fetched)
            (let [{:keys [body sha256]} (:resp fetched)
                  parsed (s3/parse-strict-edn body)]
              (if (:ok? parsed)
                (cond-> (assoc op :type :ok :value (:value parsed))
                  (:cold-probe op) (assoc :sha256 sha256))
                (assoc op :type :ok :value (assoc parsed :sha256 sha256))))
            (let [e (:error fetched)
                  {:keys [class]} (s3/classify-exception e)]
              (if (= class :not-found)
                (assoc op :type :ok :value nil)
                (handle-read-err op e)))))

        :write
        (try
          (s3/put-object! active-conn bucket key (pr-str (:value op)))
          (assoc op :type :ok)
          (catch Throwable e
            (handle-write-err op e)))

        :delete
        (try
          (s3/delete-object! active-conn bucket key)
          (assoc op :type :ok)
          (catch Throwable e
            (handle-write-err op e)))

        :cas
        (let [[expected replacement] (:value op)]
          ;; Only the conditional PUT is a write. A failed read means the PUT was
          ;; never sent, so the CAS definitely did not happen. Recording that as
          ;; :info lets Knossos explain an illegal later read as "the CAS landed".
          (if (nil? expected)
            (try
              (s3/put-object! active-conn bucket key (pr-str replacement) :if-none-match "*")
              (assoc op :type :ok)
              (catch Throwable e
                (handle-write-err op e)))
            (let [observed (try
                             (let [{:keys [body etag sha256]} (s3/get-object! active-conn bucket key)
                                   parsed (s3/parse-strict-edn body)]
                               (if (:ok? parsed)
                                 {:value (:value parsed) :etag etag}
                                 {:corrupt? true :corrupt (assoc parsed :sha256 sha256)}))
                             (catch Throwable e
                               (let [classified (s3/classify-exception e)]
                                 (if (= :not-found (:class classified))
                                   :absent
                                   {:read-failed? true :classified classified}))))]
              (cond
                (:corrupt? observed)
                ;; Surface HTTP 200 payload corruption explicitly so checkers fail closed!
                (assoc op :type :ok :value (:corrupt observed))

                (= observed :absent)
                (assoc op :type :fail :error :not-found)

                (:read-failed? observed)
                (let [{:keys [class status code message]} (:classified observed)]
                  (assoc op :type :fail :error [:cas-read-not-attempted class status code message]))

                (not= (:value observed) expected)
                (assoc op :type :fail :error :cas-value-mismatch)

                :else
                (try
                  (let [written (s3/put-object! active-conn bucket key (pr-str replacement)
                                                :if-match (str "\"" (:etag observed) "\""))]
                    (cond-> (assoc op :type :ok)
                      (:cold-probe op) (assoc :sha256 (:sha256 written))))
                  (catch Throwable e
                    (handle-write-err op e))))))))))

  (teardown! [_ _test])
  (close! [this _test]
    (if-let [state (:conn-state this)]
      (s3/close-retargetable-client! state)
      (s3/close-client! conn))))

(defrecord RegisterGenerator [gen next-value observed]
  gen/Generator
  (op [this test ctx]
    (when-let [[op gen'] (gen/op gen test ctx)]
      (let [this' (assoc this :gen gen')
            n (inc next-value)]
        (case (:f op)
          :write [(assoc op :value n) (assoc this' :next-value n)]
          :cas [(assoc op :value [(get observed (:register-key op)) n])
                (assoc this' :next-value n)]
          [op this']))))

  (update [this test ctx {:keys [f type value register-key] :as event}]
    (let [this' (assoc this :gen (gen/update gen test ctx event))]
      (if (and (= :ok type) register-key (not (rcheck/corrupt-payload? value)))
        (assoc-in this' [:observed register-key]
                  (case f :delete nil :cas (second value) value))
        this'))))

(defn register-workload
  [opts]
  (let [first-key "jepsen-register"
        keys (cons first-key (map #(str first-key "-" %) (range 1 (:key-count opts 4))))
        cold-key (str "jepsen-register-cold-" (random-uuid))
        cold-read {:type :invoke :f :read :register-key cold-key}
        choices (for [key keys f [:read :read :write :cas :delete]]
                  (fn [_ _] {:type :invoke :f f :register-key key}))
        ;; One cold read every 20 operations, independent of the hot key count.
        ops (cycle [(gen/once (assoc cold-read :cold-probe :sample))
                    (gen/limit 19 (gen/mix choices))])]
    {:client (RegisterClient. nil (:bucket opts) first-key)
     :warmup-generator (gen/phases
                        (gen/once {:type :invoke :f :cas :register-key first-key :value [nil -1] :register-probe :create})
                        (gen/once {:type :invoke :f :cas :register-key first-key :value [nil -2] :register-probe :conflict})
                        (gen/once {:type :invoke :f :cas :register-key first-key :value [-1 -3] :register-probe :replace})
                        (gen/once {:type :invoke :f :cas :register-key cold-key :value [nil -4] :cold-probe :create})
                        (gen/once {:type :invoke :f :cas :register-key cold-key :value [-4 -5] :cold-probe :replace}))
     :generator (->RegisterGenerator ops 0 {first-key -3})
     ;; Every worker thread is bound to node (thread mod node-count).
     ;; With fewer workers than nodes, emit the reachable probes and let
     ;; the checker report :unknown for the missing endpoints.
     :final-generator (gen/on-threads
                       #(and (integer? %) (< % (count (:nodes opts))))
                       (gen/each-thread (gen/once (assoc cold-read :cold-probe :final))))
     :checker (checker/compose
               {:cold-key (rcheck/register-cold-key-checker)
                :linearizable (rcheck/linearizable-register-checker)
                :conditional-coverage (rcheck/register-conditional-coverage-checker)
                :conditional (rcheck/conditional-write-checker :cas)})}))

(defn degraded-put-register-workload
  "Exercise single-node write availability and require repaired shards in a second outage."
  [opts]
  (when-not (and (= :4x4 (:topology opts))
                 (= 1 (:pools opts 1))
                 (= #{:kill} (:faults opts))
                 (<= 4 (:concurrency opts 0))
                 (<= 15000 (:request-timeout-ms opts 0)))
    (throw (ex-info "Use --topology 4x4 --pools 1 --faults kill --concurrency >=4 and --request-timeout-ms >=15000."
                    (select-keys opts [:topology :pools :faults :concurrency :request-timeout-ms]))))
  (let [key "degraded-put-register"
        canary-key "degraded-put-canary"
        victim (last (:nodes opts))
        survivor (first (:nodes opts))
        write-op {:type :invoke :f :write :register-key key :admission-phase :outage}
        read-phase (fn [phase]
                     (gen/clients
                      (gen/each-node (gen/once {:type :invoke :f :read :register-key key
                                               :admission-phase phase}))))]
    {:client (RegisterClient. nil (:bucket opts) key)
     :phased-generator-fn
     (fn [test _nemesis recovery]
       (gen/phases
        (gen/clients (gen/once {:type :invoke :f :write :register-key key :value 0}))
        (gen/clients (gen/once {:type :invoke :f :write :register-key canary-key :value :intact}))
        (gen/nemesis (gen/once {:type :info :f :kill :value [victim]}))
        (gen/clients
         (gen/time-limit (:time-limit test)
                         (gen/stagger (/ 1.0 (:rate test))
                                      (->RegisterGenerator (repeat write-op) 0 {}))))
        (gen/clients (gen/each-node (gen/once {:type :invoke :f :read :register-key canary-key
                                              :admission-phase :outage-canary})))
        recovery
        (gen/clients (gen/once {:type :invoke :f :await-mrf-drain :register-key key}))
        (read-phase :rejoined)
        (gen/nemesis (gen/once {:type :info :f :kill :value [survivor]}))
        (read-phase :reduced-quorum)
        recovery))
     :checker (checker/compose
               {:linearizable (rcheck/linearizable-register-checker)
                :degraded-admission (rcheck/degraded-put-admission-checker victim survivor)})}))

;; ---------------------------------------------------------------------------
;; 2. Elle List-Append Workload (Conditional S3 Append)
;; ---------------------------------------------------------------------------

(defrecord AppendClient [conn bucket]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ _test op]
    (let [[[mop k v]] (:value op)
          obj-key (str "elle-k-" k)]
      (case mop
        :r
        (let [fetched (try
                        {:ok? true :resp (s3/get-object! conn bucket obj-key)}
                        (catch Throwable e
                          {:ok? false :error e}))]
          (if (:ok? fetched)
            (let [{:keys [body sha256]} (:resp fetched)
                  parsed (s3/parse-strict-edn body)]
              (if (and (:ok? parsed) (vector? (:value parsed)))
                (assoc op :type :ok :value [[:r k (:value parsed)]])
                (assoc op :type :ok :value [[:r k {:corrupt-body body
                                                   :reason (or (:reason parsed) :non-vector-list)
                                                   :sha256 sha256}]])))
            (let [e (:error fetched)
                  {:keys [class]} (s3/classify-exception e)]
              (if (= class :not-found)
                (assoc op :type :ok :value [[:r k nil]])
                (handle-read-err op e)))))

        :append
        (let [existing (try
                         (let [{:keys [body etag sha256]} (s3/get-object! conn bucket obj-key)
                               parsed (s3/parse-strict-edn body)]
                           (if (and (:ok? parsed) (vector? (:value parsed)))
                             {:list (:value parsed) :etag etag}
                             {:corrupt? true :corrupt {:corrupt-body body
                                                       :reason (or (:reason parsed) :non-vector-list)
                                                       :sha256 sha256}}))
                         (catch Throwable e
                           (let [classified (s3/classify-exception e)]
                             (if (= :not-found (:class classified))
                               :absent
                               {:read-failed? true :classified classified}))))]
          (cond
            (:corrupt? existing)
            (assoc op :type :ok :value [[:r k (:corrupt existing)]])

            (:read-failed? existing)
            (let [{:keys [class status code message]} (:classified existing)]
              (assoc op :type :fail :error [:append-read-not-attempted class status code message]))

            :else
            (try
              (if (= existing :absent)
                (s3/put-object! conn bucket obj-key (pr-str [v]) :if-none-match "*")
                (let [updated (conj (vec (:list existing)) v)]
                  (s3/put-object! conn bucket obj-key (pr-str updated)
                                  :if-match (str "\"" (:etag existing) "\""))))
              (assoc op :type :ok :value [[:append k v]])
              (catch Throwable e
                (handle-write-err op e))))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn append-workload
  [opts]
  (let [key-count (:key-count opts 4)
        next-v (atom 0)
        r (fn [_ _] {:type :invoke :f :txn :value [[:r (rand-int key-count) nil]]})
        a (fn [_ _] {:type :invoke :f :txn :value [[:append (rand-int key-count) (swap! next-v inc)]]})]
    {:client (AppendClient. nil (:bucket opts))
     :generator (gen/mix [r a])
     :checker (checker/compose
               {:elle (rcheck/elle-append-checker)
                :coverage (rcheck/append-coverage-checker)
                :conditional (rcheck/conditional-write-checker :txn)})}))

;; ---------------------------------------------------------------------------
;; 3. S3 Bucket Versioning Durability & Hard-Delete Workload
;; ---------------------------------------------------------------------------

(def ^:private marker-fixture-key "conditional-put-marker")
(def ^:private range-fixture-key "large-versioned-range")
(def ^:private range-fixture-size (* 6 1024 1024))
(def ^:private range-start (dec (* 1024 1024)))
(def ^:private range-length (* 4 1024 1024))

(defrecord VersionedClient [conn bucket recorded]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node) :node node))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? true)
        (finally (s3/close-client! c)))))

  (invoke! [this _test op]
    (case (:f op)
      :seed-if-match-marker
      (try
        (let [{:keys [etag version-id sha256]}
              (s3/put-object! conn bucket marker-fixture-key "retained object")
              marker (s3/delete-object! conn bucket marker-fixture-key)
              marker-id (:version-id marker)]
          (if (and (:delete-marker? marker)
                   (not (some str/blank? [etag version-id marker-id]))
                   (not= "null" version-id)
                   (not= version-id marker-id))
            (do
              (swap! recorded assoc :if-match-marker
                     {:etag etag :version-id version-id :sha256 sha256 :marker-id marker-id})
              (assoc op :type :ok))
            (assoc op :type :fail :error :invalid-marker-fixture)))
        (catch Exception e
          (handle-read-err op e)))

      :verify-if-match-marker
      (let [op (assoc op :node (:node this))]
        (if-let [{:keys [etag version-id sha256 marker-id]} (:if-match-marker @recorded)]
          (try
            (let [reply (try
                          (s3/put-object! conn bucket marker-fixture-key "unexpected replacement"
                                          :if-match (str "\"" etag "\""))
                          {:status 200}
                          (catch Exception e
                            (select-keys (s3/classify-exception e) [:status :code])))
                  {:keys [versions delete-markers]}
                  (s3/list-versions! conn bucket :prefix marker-fixture-key)
                  retained (s3/get-object! conn bucket marker-fixture-key :version-id version-id)
                  evidence {:reply reply
                            :versions (mapv (juxt :version-id :latest?) versions)
                            :markers (mapv (juxt :version-id :latest?) delete-markers)
                            :sha256 (:sha256 retained)}]
              (if (and (= {:status 404 :code "NoSuchKey"} reply)
                       (= [[version-id false]] (:versions evidence))
                       (= [[marker-id true]] (:markers evidence))
                       (= sha256 (:sha256 evidence)))
                (assoc op :type :ok :value evidence)
                (assoc op :type :fail :error evidence)))
            (catch Exception e
              (handle-read-err op e)))
          (assoc op :type :fail :error :missing-marker-fixture)))

      :seed-large-range-versions
      (try
        (let [versions (mapv (fn [seed]
                               (let [payload (s3/deterministic-payload-bytes seed range-fixture-size)
                                     end (+ range-start range-length)
                                     slice (java.util.Arrays/copyOfRange payload (int range-start) (int end))
                                     {:keys [version-id]} (s3/put-object! conn bucket range-fixture-key payload)]
                                 {:version-id version-id :sha256 (s3/sha256-hex slice)}))
                             [1 2])
              ids (map :version-id versions)]
          (if (and (every? #(and (not (str/blank? %)) (not= "null" %)) ids)
                   (= 2 (count (set ids))))
            (do (swap! recorded assoc :large-range-versions versions)
                (assoc op :type :ok :value versions))
            (assoc op :type :fail :error :invalid-large-range-versions)))
        (catch Exception e
          (handle-read-err op e)))

      :verify-large-range-versions
      (let [op (assoc op :node (:node this))
            end (dec (+ range-start range-length))]
        (if-let [versions (:large-range-versions @recorded)]
          (try
            (let [errors (vec
                          (for [{:keys [version-id] :as version} (concat versions versions)
                                :let [expected (assoc version :status 206 :length range-length :content-length range-length
                                                      :content-range (format "bytes %d-%d/%d" range-start end range-fixture-size))
                                      actual (s3/get-object-range! conn bucket range-fixture-key range-start end :version-id version-id)
                                      observed (select-keys actual (keys expected))]
                                :when (not= expected observed)]
                            {:expected expected :observed observed}))]
              (if (seq errors)
                (assoc op :type :fail :error errors)
                (assoc op :type :ok)))
            (catch Exception e
              (handle-read-err op e)))
          (assoc op :type :fail :error :missing-large-range-versions)))

      :put-version
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [version-id sha256]} (s3/put-object! conn bucket key body)]
            (when version-id
              (swap! recorded update :versions conj {:key key :version-id version-id :sha256 sha256}))
            (assoc op :type :ok :value {:key key :version-id version-id :sha256 sha256}))
          (catch Throwable e
            (handle-write-err op e))))

      :get-version
      (if-let [sample (when-let [items (seq (:versions @recorded))] (rand-nth items))]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket (:key sample)
                                                 :version-id (:version-id sample))]
            (assoc op :type :ok :value (assoc sample :found? true :sha256 sha256)))
          (catch Throwable e
            (let [{:keys [class]} (s3/classify-exception e)]
              (if (= class :not-found)
                (assoc op :type :ok :value (assoc sample :found? false))
                (handle-read-err op e)))))
        (assoc op :type :fail :error :no-recorded-versions-yet))

      :delete-marker
      (let [k (get-in op [:value :key])]
        ;; The key is chosen when the operation is invoked so an indeterminate
        ;; result still names the object. Otherwise a committed delete marker
        ;; whose response was lost looks like a lost current version.
        (if (str/blank? k)
          (assoc op :type :fail :error :no-recorded-versions-yet)
          (try
            (let [{:keys [version-id delete-marker?]}
                  (s3/delete-object! conn bucket k)]
              (when (and delete-marker? version-id)
                (swap! recorded update :markers conj {:key k :version-id version-id}))
              (assoc op :type :ok
                     :value {:key k
                             :version-id version-id
                             :delete-marker? (boolean delete-marker?)}))
            (catch Throwable e
              (handle-write-err op e)))))

      :delete-version
      ;; Hard-delete either an older recorded version or a delete marker (testing
      ;; both permanent version removal non-resurrection and delete-marker removal).
      (let [k (get-in op [:value :key])
            vid (get-in op [:value :version-id])]
        (if (or (str/blank? k) (str/blank? vid))
          (assoc op :type :fail :error :no-recorded-versions-yet)
          (try
            (s3/delete-object! conn bucket k :version-id vid)
            (assoc op :type :ok :value {:key k :version-id vid})
            (catch Throwable e
              (handle-write-err op e)))))

      (:final-list-versions :final-get-current)
      (try
        (case (:f op)
          :final-list-versions
          (let [res (s3/list-versions! conn bucket :prefix "ver-")]
            (assoc op :type :ok :value res))

          :final-get-current
          (let [k (get-in op [:value :key])]
            (try
              (let [{:keys [sha256 version-id]} (s3/get-object! conn bucket k)]
                (assoc op :type :ok :value {:key k :found? true :sha256 sha256
                                            :version-id version-id}))
              (catch Throwable e
                (let [{:keys [class]} (s3/classify-exception e)]
                  (if (= class :not-found)
                    (assoc op :type :ok :value {:key k :found? false})
                    (handle-read-err op e)))))))
        (catch Throwable e
          (handle-read-err op e)))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn versioned-workload
  [opts]
  (let [recorded (atom {:versions [] :markers []})
        seq-id (atom 0)
        key-count (:key-count opts 4)
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)
                        k (str "ver-" (mod n key-count))]
                    {:type :invoke :f :put-version :value {:key k :body (str "rustfs-version-" n)}}))
        get-gen (fn [_ _] {:type :invoke :f :get-version})
        del-gen (fn [_ _]
                  (let [sample (when-let [items (seq (:versions @recorded))] (rand-nth items))]
                    {:type :invoke :f :delete-marker :value {:key (:key sample)}}))
        hard-del-gen (fn [_ _]
                       (let [{:keys [versions markers]} @recorded
                             pool (concat (when (> (count versions) 3) (butlast versions)) markers)
                             sample (when (seq pool) (rand-nth (vec pool)))]
                         {:type :invoke :f :delete-version
                          :value {:key (:key sample) :version-id (:version-id sample)}}))]
    {:client (VersionedClient. nil (:bucket opts) recorded)
     :warmup-generator (gen/phases (gen/once {:type :invoke :f :seed-if-match-marker})
                                   (gen/once {:type :invoke :f :seed-large-range-versions}))
     :generator (gen/mix [put-gen put-gen put-gen get-gen del-gen hard-del-gen])
     :final-generator (concat [(gen/each-node (gen/once {:type :invoke :f :final-list-versions}))
                               (gen/each-node (gen/once {:type :invoke :f :verify-if-match-marker}))
                               (gen/each-node (gen/once {:type :invoke :f :verify-large-range-versions}))]
                              (map (fn [i]
                                     (gen/each-node
                                      (gen/once {:type :invoke
                                                 :f :final-get-current
                                                 :value {:key (str "ver-" i)}})))
                                   (range key-count)))
     :checker (checker/compose
               {:versioned (rcheck/versioned-checker)
                :large-range-versions (rcheck/large-range-versions-checker)
                :if-match-marker (rcheck/if-match-marker-checker)})}))

;; ---------------------------------------------------------------------------
;; 4. Multipart Upload Atomicity, Explicit Abort & Out-of-Order Parts Workload
;; ---------------------------------------------------------------------------

(defn- multipart-http-counts!
  [test peer]
  (let [timeout-ms (:request-timeout-ms test 5000)
        http (admin/make-http-client timeout-ms)]
    (try
      (let [response (admin/admin-request!
                      {:http http :endpoint (topo/endpoint-url peer (:s3-port test))
                       :access-key (:access-key test) :secret-key (:secret-key test)
                       :observation-route (admin/observation-route test)
                       :path (:multipart-realtime admin/paths) :timeout-ms timeout-ms})
            doc (admin/response-json response)
            rows (get-in doc ["aggregated" "http" "requests"])]
        (when-not (and (= [] (get doc "errors")) (vector? rows))
          (throw (ex-info "Multipart coordinator omitted HTTP metrics" {:peer peer :status (:status response)})))
        (mapv (fn [operation]
                (reduce + 0 (for [row rows
                                  :when (= ["POST" "2xx" operation]
                                           (mapv row ["method" "outcome" "operation"]))]
                              (get row "total"))))
              ["s3:CompleteMultipartUpload" "unknown"]))
      (finally (admin/close-http-client! http)))))

(defn- verify-http10-etag!
  [conn bucket test node]
  (let [nodes (vec (distinct (:nodes test)))
        index (.indexOf ^java.util.List nodes node)
        _ (when (neg? index)
            (throw (ex-info "HTTP/1.0 ETag probe coordinator is outside its topology" {:node node})))
        peer (nth nodes (mod (inc index) (count nodes)))
        key (str "http1-etag-" (random-uuid))
        body (.getBytes "rustfs HTTP/1.0 UploadPart ETag" java.nio.charset.StandardCharsets/UTF_8)
        peer-conn (make-node-client test peer)]
    (try
      (let [upload-id (s3/create-multipart! peer-conn bucket key)
            completed? (volatile! false)
            failure (volatile! nil)]
        (try
          (let [part (s3/upload-part-http10! {:endpoint (topo/endpoint-url node (:s3-port test))
                                             :access-key (:access-key test)
                                             :secret-key (:secret-key test)
                                             :timeout-ms (:request-timeout-ms test 5000)
                                             :bucket bucket :key key :upload-id upload-id :body body})]
            (let [checking? (:verify-multipart-http-metrics test)
                  before (when checking? (multipart-http-counts! test peer))]
              (s3/complete-multipart! peer-conn bucket key upload-id [part])
              (vreset! completed? true)
              (when checking?
                (let [after (multipart-http-counts! test peer)
                      [complete unknown] (mapv - after before)]
                  (when-not (and (== 1 complete) (zero? unknown))
                    (throw (ex-info "Multipart coordinator misattributed the successful completion"
                                    {:peer peer :before before :after after}))))))
            (let [{:keys [status sha256]} (s3/get-object! conn bucket key)]
              (when-not (and (= 200 status) (= (s3/sha256-hex body) sha256))
                (throw (ex-info "Completed HTTP/1.0 multipart probe has unexpected content"
                                {:status status :sha256 sha256})))
              {:peer peer :sha256 sha256}))
          (catch Throwable e
            (vreset! failure e)
            (throw e))
          (finally
            (try
              (if @completed?
                (s3/delete-object! peer-conn bucket key)
                (s3/abort-multipart! peer-conn bucket key upload-id))
              (catch Throwable cleanup
                (if-let [^Throwable primary @failure]
                  (when-not (identical? primary cleanup)
                    (.addSuppressed primary cleanup))
                  (throw cleanup)))))))
      (finally (s3/close-client! peer-conn)))))

(defn- current-time-nanos
  "Monotonic timestamp aligned with Jepsen's history `:time` origin when running
  under `jepsen.core/run!`, falling back to `System/nanoTime` in isolated tests."
  []
  (if (some? util/*relative-time-origin*)
    (util/relative-time-nanos)
    (System/nanoTime)))

(defn- upload-multipart-parts!
  "Create a multipart upload, verify ListParts returns empty before any part is
  uploaded (#10678), upload the first part and verify ListParts reports it,
  then upload the second part."
  [conn bucket key {:keys [seed part1-size part2-size reverse-order?]} stage-atom stage-times-atom upload-id-atom]
  (let [p1 (s3/multipart-part-bytes seed 1 part1-size)
        p2 (s3/multipart-part-bytes seed 2 part2-size)
        [first-num first-bytes second-num second-bytes] (if reverse-order?
                                                          [2 p2 1 p1]
                                                          [1 p1 2 p2])]
    (reset! stage-atom :create-multipart)
    (let [uid (s3/create-multipart-upload! conn bucket key)]
      (reset! upload-id-atom uid)
      (reset! stage-atom :empty-list-parts)
      (swap! stage-times-atom assoc :empty-list-parts-start-nanos (current-time-nanos))
      (let [empty-parts (try
                          (s3/list-parts! conn bucket key uid)
                          (finally
                            (swap! stage-times-atom assoc :empty-list-parts-end-nanos (current-time-nanos))))]
        (when (seq empty-parts)
          (throw (ex-info "Empty multipart upload unexpectedly returned parts"
                          {:key key :upload-id uid :parts empty-parts}))))
      ;; Exercise out-of-order part uploads (Part 2 before Part 1) on odd seeds
      (reset! stage-atom :upload-first-part)
      (let [first-part (s3/upload-part! conn bucket key uid first-num first-bytes)]
        (reset! stage-atom :first-part-list-parts)
        (swap! stage-times-atom assoc :first-part-list-parts-start-nanos (current-time-nanos))
        (let [listed-parts (try
                             (s3/list-parts! conn bucket key uid)
                             (finally
                               (swap! stage-times-atom assoc :first-part-list-parts-end-nanos (current-time-nanos))))
              listed (first listed-parts)
              expected-etag (s3/normalize-etag (:etag first-part))]
          (when-not (and (= 1 (count listed-parts))
                         (= first-num (:part-number listed))
                         (= expected-etag (:etag listed))
                         (= (long (alength first-bytes)) (:size listed)))
            (throw (ex-info "ListParts after first UploadPart did not match uploaded part"
                            {:key key :upload-id uid :expected-part first-num
                             :expected-etag expected-etag :expected-size (alength first-bytes)
                             :parts listed-parts}))))
        (reset! stage-atom :upload-second-part)
        (let [second-part (s3/upload-part! conn bucket key uid second-num second-bytes)]
          {:upload-id uid
           :stage-times @stage-times-atom
           :parts (if reverse-order? [second-part first-part] [first-part second-part])})))))

(defn- multipart-op-error
  [conn bucket op node upload-id stage stage-times terminal-stage ^Throwable e]
  (let [{:keys [class status code message]} (s3/classify-exception e)
        terminal? (= stage terminal-stage)
        key (get-in op [:value :key])
        op' (cond-> op
              (seq stage-times) (update :value merge stage-times))]
    ;; Abort only when CompleteMultipartUpload was not attempted, or
    ;; when it was definitely rejected. An indeterminate complete may
    ;; already be the visible object; aborting it races the commit.
    (when (and upload-id
               (or (not terminal?)
                   (and (= :complete-multipart terminal-stage)
                        (#{:definite-fail :precondition :not-found} class))))
      (try (s3/abort-multipart! conn bucket key upload-id) (catch Throwable _)))
    (if terminal?
      (assoc (handle-write-err op' e) :coordinator node :stage stage)
      (assoc op' :type :fail :coordinator node :stage stage
             :error [:multipart-before-complete class status code message]))))

(defrecord MultipartClient [conn bucket node]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node) :node node))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (s3/verify-upload-part-checksum! c bucket "multipart-checksum-probe")
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (case (:f op)
      :verify-http1-etag
      (try
        (assoc op :type :ok :value (assoc (verify-http10-etag! conn bucket test node) :node node))
        (catch Exception e
          (let [suppressed (seq (.getSuppressed e))]
            (assoc op :type :fail
                   :value (cond-> {:node node :message (ex-message e) :detail (ex-data e)}
                            suppressed (assoc :suppressed-errors (mapv ex-message suppressed)))))))

      :complete-multipart
      (let [key (get-in op [:value :key])
            upload-id (atom nil)
            stage (atom :create-multipart)
            stage-times (atom {})]
        (try
          (let [{:keys [upload-id parts stage-times]}
                (upload-multipart-parts! conn bucket key (:value op) stage stage-times upload-id)]
            (reset! stage :complete-multipart)
            (let [res (s3/complete-multipart! conn bucket key upload-id parts)]
              (assoc op :type :ok :coordinator node
                     :value (merge (:value op) res stage-times
                                   {:empty-parts-count 0 :first-part-list-count 1}))))
          (catch Throwable e
            (multipart-op-error conn bucket op node @upload-id @stage @stage-times :complete-multipart e))))

      :abort-multipart
      ;; Upload real parts (targeting a live key!) then explicitly AbortMultipartUpload
      ;; to verify aborted assemblies never become visible and never clobber existing data.
      (let [key (get-in op [:value :key])
            upload-id (atom nil)
            stage (atom :create-multipart)
            stage-times (atom {})]
        (try
          (let [{:keys [upload-id stage-times]}
                (upload-multipart-parts! conn bucket key (:value op) stage stage-times upload-id)]
            (reset! stage :abort-multipart)
            (s3/abort-multipart! conn bucket key upload-id)
            (assoc op :type :ok :coordinator node
                   :value (merge (:value op) stage-times
                                 {:upload-id upload-id :aborted? true
                                  :empty-parts-count 0 :first-part-list-count 1})))
          (catch Throwable e
            (multipart-op-error conn bucket op node @upload-id @stage @stage-times :abort-multipart e))))

      (:get-object :final-get)
      (let [k (get-in op [:value :key])]
        (try
          (let [{:keys [sha256]} (s3/get-object! conn bucket k)]
            (assoc op :type :ok :value {:key k :found? true :sha256 sha256}))
          (catch Throwable e
            (let [{:keys [class]} (s3/classify-exception e)]
              (if (= class :not-found)
                (assoc op :type :ok :value {:key k :found? false})
                (handle-read-err op e))))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn multipart-workload
  [opts]
  (let [verify-etag? (or (:verify-http1-etag opts) (:verify-multipart-http-metrics opts))
        nodes (:nodes opts)
        _ (when (and verify-etag? (< (count (distinct nodes)) 2))
            (throw (ex-info "The HTTP/1.0 ETag multipart probe requires at least two nodes" {})))
        require-degraded? (or (:verify-degraded-empty-list-parts opts)
                              (and (= #{:kill} (:faults opts))
                                   (= [:one] (:kill-targets opts [:one]))
                                   (>= (count (distinct nodes)) 3)))
        key-count (:key-count opts 3)
        seq-id (atom 0)
        ;; S3 and RustFS require every non-final part to be at least 5 MiB.
        ;; The part body is rebuilt from `seed` in the client so the history
        ;; does not store multi-megabyte payloads.
        part1-size (max s3/s3-min-part-size (:multipart-part-bytes opts s3/s3-min-part-size))
        part2-size 1024
        mk-val (fn [n]
                 (let [k (str "mp-" (mod n key-count))
                       expected (s3/sha256-hex-chunks
                                 [(s3/multipart-part-bytes n 1 part1-size)
                                  (s3/multipart-part-bytes n 2 part2-size)])]
                   {:key k
                    :seed n
                    :part1-size part1-size
                    :part2-size part2-size
                    :reverse-order? (odd? n)
                    :expected-sha256 expected}))
        mp-gen (fn [_ _]
                 {:type :invoke :f :complete-multipart :value (mk-val (swap! seq-id inc))})
        abort-gen (fn [_ _]
                    {:type :invoke :f :abort-multipart :value (mk-val (swap! seq-id inc))})
        get-gen (fn [_ _]
                  {:type :invoke
                   :f :get-object
                   :value {:key (str "mp-" (rand-int key-count))}})
        final-gen (map (fn [i]
                         (gen/each-node
                          (gen/once {:type :invoke :f :final-get :value {:key (str "mp-" i)}})))
                       (range key-count))
        mp-checker (rcheck/multipart-checker
                    {:require-degraded-empty-list-parts? require-degraded?})]
    {:client (MultipartClient. nil (:bucket opts) nil)
     :generator (gen/mix [mp-gen mp-gen abort-gen get-gen get-gen])
     :final-generator (if verify-etag?
                        (gen/phases final-gen
                                    (gen/each-node (gen/once {:type :invoke :f :verify-http1-etag})))
                        final-gen)
     :checker (if verify-etag?
                (checker/compose {:multipart mp-checker
                                  :http1-etag (rcheck/multipart-http10-etag-checker nodes)})
                mp-checker)}))

;; ---------------------------------------------------------------------------
;; 5. Read-After-Write & Cross-Node ListObjectsV2 Convergence Workload
;; ---------------------------------------------------------------------------

(defrecord ListClient [conn bucket]
  client/Client
  (open! [this test node]
    (assoc this :conn (make-node-client test node) :node (topo/node-name node)))

  (setup! [_ test]
    (let [c (make-node-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [{:keys [node]} _test op]
    (case (:f op)
      :put
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn bucket key body)]
            (assoc op :type :ok :value {:key key :sha256 sha256 :etag etag}))
          (catch Throwable e
            (handle-write-err op e))))

      :delete
      (let [{:keys [key]} (:value op)]
        (try
          (s3/delete-object! conn bucket key)
          (assoc op :type :ok :value {:key key})
          (catch Throwable e
            (handle-write-err op e))))

      :mid-list
      (try
        (let [items (s3/list-objects! conn bucket :prefix "list-")]
          (assoc op :type :ok :value {:count (count items)}))
        (catch Throwable e
          (handle-read-err op e)))

      :final-list
      (let [op (assoc op :node node)]
        (try
          (let [items (s3/list-objects! conn bucket :prefix "list-")]
            (assoc op :type :ok :value items))
          (catch Throwable e
            (handle-read-err op e))))))

  (teardown! [_ _test])
  (close! [_ _test] (s3/close-client! conn)))

(defn list-workload
  [opts]
  (let [seq-id (atom 0)
        key-pool (max 16 (* 4 (:key-count opts 4)))
        ;; Exercise nested directory prefixes, key overwrites, and delete-then-recreate!
        key-for (fn [idx] (str "list-d" (mod idx 4) "/k-" idx))
        put-gen (fn [_ _]
                  (let [n (swap! seq-id inc)
                        ;; Mix fresh keys with overwrites / delete-recreates on bounded pool
                        idx (if (zero? (mod n 3)) (inc (rand-int key-pool)) n)
                        k (key-for idx)]
                    {:type :invoke :f :put :value {:key k :body (str "payload-" n)}}))
        del-gen (fn [_ _]
                  (let [max-n @seq-id
                        idx (if (pos? max-n) (inc (rand-int (min max-n key-pool))) 1)
                        k (key-for idx)]
                    {:type :invoke :f :delete :value {:key k}}))
        mid-list-gen (fn [_ _] {:type :invoke :f :mid-list})]
    {:client (ListClient. nil (:bucket opts))
     :generator (gen/mix [put-gen put-gen put-gen del-gen mid-list-gen])
     ;; One worker per reachable node. With fewer workers than nodes, finish
     ;; and report missing coverage instead of waiting for an unbound node.
     :final-generator (gen/on-threads
                       #(and (integer? %) (< % (count (:nodes opts))))
                       (gen/each-thread (gen/once {:type :invoke :f :final-list})))
     :checker (rcheck/list-consistency-checker)}))

(def core-workloads
  {:register register-workload
   :append append-workload
   :versioned versioned-workload
   :multipart multipart-workload
   :list list-workload})

(def storage-workloads stwork/storage-workloads)

(def enterprise-workloads ework/enterprise-workloads)

(def enterprise-stubs
  (into {} (map (fn [[k build]]
                  [k (fn [opts]
                       (warn "Explicit enterprise stub, feature evidence unavailable" k)
                       (assoc (build opts) :unimplemented-stub? true))])
                ework/unimplemented-enterprise-stubs)))

(def identity-and-encryption-workloads
  {:encrypted-version-history (partial enc/workload false)
   :encrypted-tier-history (partial enc/workload true)
   :oidc-jwks-rotation oidc-rotation/workload})

(def scanner-workloads
  (merge swork/scanner-workloads saio/scanner-all-in-one-workloads))

(def scanner-full-workloads
  "Extended scanner regression suite covering all 9 scanner workloads (S1-S7,
  all-responsibilities, foreground-sla) plus scanner-coupled storage/enterprise checks."
  (merge scanner-workloads
         (select-keys storage-workloads [:bitrot-heal :hdd-slow-disk])
         (select-keys enterprise-workloads [:lifecycle-expiration :lifecycle-tag
                                            :lifecycle-transition :bucket-replication :worm])))

(def composite-workloads cwork/composite-workloads)

(def upgrade-workloads awork/upgrade-workloads)

(def advanced-workloads awork/advanced-workloads)

(def ephyra-workloads ephyra-work/ephyra-workloads)

(def express-workloads exwork/express-workloads)

(def workloads
  (merge core-workloads storage-workloads enterprise-workloads scanner-workloads composite-workloads advanced-workloads
         identity-and-encryption-workloads ephyra-workloads express-workloads))

(def explicitly-configured-workloads
  (merge express-workloads
         {:expired-retention-chaos rdm/expired-retention-chaos-workload
          :availability availability/workload
          :ec1-small-put (partial fg/workload true)
          :concurrent-list-ready (partial fg/workload false)
          :expansion-gate expansion/workload
          :list-pressure lp/workload
          :s3-tables-merge ino/workload
          :scanner-hot-observation hot/workload
          :sse-s3-without-kms-default (partial enc/workload false)
          :mixed-version-replication mixed-repl/workload
          :ec0-fail-closed (partial shard/workload 0)
          :ec1-heal (partial shard/workload 1)
          :degraded-put-register degraded-put-register-workload
          :delete-marker-recovery delete-markers/workload
          :multipart-memory-bound (partial health/workload true)
          :idle-drive-health (partial health/workload false)
          :unmounted-drive-restart unmounted-drive/workload
          :bucket-resync-scan-failure bucket-resync-scan-failure/workload
          :replacement-heal-delete awork/replacement-heal-delete-workload
          :suspended-versioning suspended/workload
          :replacement-timeout replacement-timeout/workload
          :replacement-delete-remnant replacement-timeout/workload
          :interrupted-first-format bootstrap/workload
          :blank-member-rebuild bootstrap/workload
          :partition-delete-storm expansion/partition-delete-storm-workload
          :partition-heal-delete-bucket expansion/partition-heal-delete-bucket-workload
          :http1-expect-continue expansion/http1-expect-continue-workload
          :scanner-hdd-convergence swork/scanner-hdd-convergence-workload
          :conditional-get (partial api/workload :conditional-get)
          :copy-object (partial api/workload :copy-object)
          :create-bucket-compat (partial api/workload :create-bucket-compat)}))
