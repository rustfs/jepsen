(ns rustfs.jepsen.foreground
  "Bounded, no-fault controls for rustfs/rustfs#9329 and #9028."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- payload [i] (s3/deterministic-payload-bytes i 4096))
(defn- object-key [prefix i] (str prefix (format "object_2B_4KiB_%03d" (long i))))
(defn- expected [prefix n]
  (into (sorted-map) (for [i (range n)]
                       [(object-key prefix i) (s3/sha256-hex (payload i))])))

(defn- plan [put? {:keys [nodes concurrency key-count]}]
  (let [hosts (count nodes)
        op (fn [f round slot] {:type :invoke :f f :round round :slot slot})
        each (fn [f round] (mapv #(op f round %) (range hosts)))
        rounds (if put?
                 (map-indexed (fn [round ids]
                                (mapv #(assoc (op :small-put round %1) :object-id %2)
                                      (range) ids))
                              (partition-all concurrency (range key-count)))
                 (for [round (range 4)]
                   (mapv #(op (if (< % hosts) :ready :prefix-list) round %) (range concurrency))))]
    (concat [[(op :foreground-seed :seed 0)] (each :baseline :before)] rounds
            [(each :foreground-final :after)])))

(defn- ready! [http endpoint timeout]
  (:status (admin/admin-request! {:http http :endpoint endpoint :path "/health/ready"
                                 :timeout-ms timeout})))

(defn- list! [conn bucket prefix]
  ;; Flink's Presto client uses ListObjects V1 on the checkpoint directory.
  (select-keys (s3/list-objects-v1! conn bucket :prefix prefix :delimiter "/" :max-keys 1000)
               [:keys :truncated? :common-prefixes]))

(defn- geometry! [http endpoint test]
  (let [resp (admin/get-storage-info! (assoc (select-keys test [:access-key :secret-key])
                                             :observation-route (admin/observation-route test)
                                             :http http :endpoint endpoint))
        backend (get (admin/response-json resp) "backend")]
    (into {} (for [k ["standardSCParity" "onlineDisks" "offlineDisks" "unknownDisks"]
                   :let [v (get backend k)] :when (number? v)]
               [k (.longValueExact (bigdec v))]))))

(defn- error [e]
  (let [result (select-keys (s3/classify-exception e) [:status :code :message])
        response (when (instance? S3Exception e) (some-> e .awsErrorDetails .sdkHttpResponse))]
    (cond-> result
      response (assoc :cause (.orElse (.firstMatchingHeader response "x-rustfs-error-cause") nil)))))

(defn now [] (System/nanoTime))

(defrecord ForegroundClient [put? prefix bucket node conn http endpoint]
  client/Client
  (open! [this test n]
    (let [endpoint (topo/endpoint-url n (:s3-port test 9000))
          timeout (:request-timeout-ms test 5000)]
      (assoc this :node n :endpoint endpoint :http (admin/make-http-client timeout)
             :conn (s3/make-client (assoc (select-keys test [:access-key :secret-key])
                                          :endpoint endpoint :timeout-ms (max 8000 timeout))))))
  (setup! [_ _])
  (invoke! [_ test op]
    (let [n (:key-count test)
          i (:object-id op)
          body (when i (payload i))
          key (when i (object-key prefix i))
          timeout (:request-timeout-ms test 5000)
          op (assoc op :node node :prefix prefix :begin (now))]
      (try
        (let [result
              (case (:f op)
                :foreground-seed
                (do (s3/ensure-bucket! conn bucket)
                    (if put?
                      {:seeded 0}
                      (do (dotimes [i n] (s3/put-object! conn bucket (object-key prefix i) (payload i)))
                          {:seeded n})))
                :baseline
                (cond-> {:ready (ready! http endpoint timeout) :page (list! conn bucket prefix)}
                  put? (assoc :geometry (geometry! http endpoint test)))
                :small-put
                (let [put (s3/put-object! conn bucket key body)]
                  {:key key :size (alength ^bytes body) :sha256 (:sha256 put) :etag (:etag put)})
                :prefix-list (list! conn bucket prefix)
                :ready {:ready (ready! http endpoint timeout)}
                :foreground-final
                (cond-> {:ready (ready! http endpoint timeout) :page (list! conn bucket prefix)}
                  put? (assoc :reads (into {} (for [i (range n) :let [k (object-key prefix i)]]
                                                 [k (:sha256 (s3/get-object! conn bucket k))])))))]
          (assoc op :type :ok :value result :end (now)))
        (catch Exception e
          (assoc op :type :fail :error (error e) :end (now))))))
  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn) (admin/close-http-client! http)))

(defn- interval? [{:keys [begin end]}]
  (and (integer? begin) (integer? end) (< begin end)))

(defn- overlap? [a b]
  (and (= (:round a) (:round b)) (not= (:slot a) (:slot b))
       (interval? a) (interval? b) (< (:begin a) (:end b)) (< (:begin b) (:end a))))

(defn- outcome [put? expected {:keys [f type value object-id prefix]}]
  (let [page (if (= :prefix-list f) value (:page value))
        want (if (and put? (= f :baseline)) [] (vec (keys expected)))
        key (when (integer? object-id) (object-key prefix object-id))]
    (cond
      (= type :fail) :request-failed
      (not= type :ok) :unknown
      (= :foreground-seed f) (if (= (:seeded value) (if put? 0 (count expected))) :ok :unknown)
      (= :small-put f)
      (cond (or (nil? key) (str/blank? (:etag value))) :unknown
            (and (= key (:key value)) (= 4096 (:size value))
                 (= (expected key) (:sha256 value))) :ok
            :else :wrong-put)
      (and (#{:ready :baseline :foreground-final} f) (not= 200 (:ready value)))
      (if (:ready value) :readiness-failed :unknown)
      (= :ready f) :ok
      (nil? page) :unknown
      (not= {:keys want :truncated? false :common-prefixes []} page) :unexpected-list
      (and put? (= :baseline f)
           (not= {"standardSCParity" 1 "onlineDisks" 3 "offlineDisks" 0 "unknownDisks" 0}
                 (:geometry value))) :unknown
      (and put? (= :foreground-final f) (not= expected (:reads value))) :wrong-readback
      :else :ok)))

(defn- operation-id [op] (select-keys op [:f :round :slot :object-id]))

(defn foreground-checker [put? prefix]
  (reify checker/Checker
    (check [_ test history _]
      (let [nodes (vec (:nodes test))
            expected (expected prefix (:key-count test))
            batches (plan put? test)
            wanted (mapcat identity batches)
            invocations (filter #(= :invoke (:type %)) history)
            results (for [op history :when (#{:ok :fail :info} (:type op))
                          :let [inv (h/invocation history op)]]
                      (assoc op :inv-index (:index inv) :paired? (= (operation-id inv) (operation-id op))
                             :outcome (outcome put? expected op)))
            calls (filter #(integer? (:round %)) results)
            data (filter #(#{:small-put :prefix-list} (:f %)) calls)
            simultaneous (filter (fn [a] (some #(overlap? a %) data)) data)
            concurrent-ready (set (for [a calls
                                        :when (and (= :ready (:f a))
                                                   (some #(and (= (:node a) (:node %)) (overlap? a %))
                                                         simultaneous))]
                                    (:node a)))
            schedule (group-by :round results)
            covered? (and (seq nodes) (empty? (:faults test))
                          (= (frequencies (map operation-id wanted))
                             (frequencies (map operation-id invocations))
                             (frequencies (map operation-id results)))
                          (every? #(and (:paired? %) (:inv-index %) (interval? %)
                                        (= :ok (:outcome %)) (= prefix (:prefix %))
                                        (= (:node %) (nodes (mod (:slot %) (count nodes))))) results)
                          (every? (fn [[a b]]
                                    (< (apply max (map :index (schedule (:round (first a)))))
                                       (apply min (map :inv-index (schedule (:round (first b)))))))
                                  (partition 2 1 batches))
                          (seq simultaneous)
                          (or put? (= (set nodes) concurrent-ready)))
            errors (filter #(not (#{:ok :unknown} (:outcome %))) results)]
        {:valid? (cond (seq errors) false covered? true :else :unknown)
         :requests (count data) :overlapping-requests (count simultaneous)
         :ready-during-list concurrent-ready
         :max-request-ms (when-let [timed (seq (filter interval? calls))]
                           (/ (apply max (map #(- (:end %) (:begin %)) timed)) 1e6))
         :errors (mapv #(select-keys % [:f :index :round :node :outcome :error])
                       (take 10 errors))}))))

(defn workload [put? {:keys [topology pools faults concurrency nodes key-count rustfs-env] :as opts}]
  (let [hosts (if put? 3 4)
        override (or (:RUSTFS_STORAGE_CLASS_STANDARD rustfs-env) (get rustfs-env "RUSTFS_STORAGE_CLASS_STANDARD"))]
    (when-not (and (empty? faults) (= 1 pools) (= hosts (count nodes) (count (set nodes)))
                   (integer? concurrency) (integer? key-count) (<= 1 key-count 128)
                   (if put?
                     (and (= :3x1 topology) (<= 3 concurrency 16) (<= concurrency key-count)
                          (or (nil? override) (= "EC:1" override)))
                     (and (#{:4x1 :4x4} topology) (<= 8 concurrency 16))))
      (throw (IllegalArgumentException.
              (if put? "Use one 3x1 EC:1 pool, --faults none, 3-16 workers and worker-count to 128 keys."
                  "Use one 4x1 or 4x4 pool, --faults none, 8-16 workers and 1-128 keys."))))
    (let [prefix (str (if put? "put/" "checkpoints/") (random-uuid) "/")]
      {:client (->ForegroundClient put? prefix (:bucket opts) nil nil nil nil)
       :db-env (when put? {:RUSTFS_STORAGE_CLASS_STANDARD "EC:1"})
       :phased-generator-fn
       (fn [_ _ _]
         (gen/clients
          (apply gen/phases
                 (for [batch (plan put? opts)]
                   (apply gen/any (for [op batch]
                                    (gen/on-threads #{(:slot op)} (gen/once op))))))))
       :checker (foreground-checker put? prefix)})))
