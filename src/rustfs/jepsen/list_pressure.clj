(ns rustfs.jepsen.list-pressure
  "Single-reader ListObjectsV2 pressure, rustfs/rustfs#9395."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def ^:private sample-prefix "ebay-37514/")
(def ^:private sample-size 5139)
(defn- payload [test]
  (s3/deterministic-payload-bytes 9395 (:list-object-bytes test 1)))

(defn- object-key [root i]
  ;; Fixed-width names allow an exact streaming comparison in LIST order.
  (str root "ebay-" (+ 37514 (quot i sample-size)) "/" (format "%019d" (long i))))

(defn- page! [conn bucket opts]
  (let [t (System/nanoTime)
        result (try (s3/list-objects-v2! conn bucket opts)
                    (catch Exception e {:error (s3/classify-exception e)}))]
    (assoc result :latency-ms (/ (- (System/nanoTime) t) 1e6))))

(defn- scan! [conn bucket root n small?]
  ;; Keep at most one page of object metadata, including at the 622k scale.
  (let [total (if small? (min sample-size n) n)
        limit (if small? 10 1000)
        prefix (if small? (str root sample-prefix) root)]
    (loop [i 0 token nil seen #{} pages 0]
      (let [{:keys [keys truncated? next-continuation-token latency-ms error]}
            (page! conn bucket {:prefix prefix :max-keys limit :paginate? false
                                :continuation-token token})
            end (+ i (count keys))
            failure (cond
                      error :request
                      (or (empty? keys) (> (count keys) limit) (> end total)
                          (not= keys (mapv #(object-key root %) (range i end)))) :wrong-keys
                      (not= truncated? (< end total)) :wrong-truncation
                      (and truncated? (or (str/blank? next-continuation-token)
                                          (seen next-continuation-token))) :bad-token
                      (and small? (not= end (min 10 total))) :short-prefix-page)]
        (if (or failure small? (not truncated?))
          (cond-> {:status (if error (:status error) 200) :listed end
                   :pages (inc pages) :latency-ms latency-ms :verified? (nil? failure)}
            failure (assoc :failure failure)
            error (assoc :error error))
          (recur end next-continuation-token (conj seen next-continuation-token) (inc pages)))))))

(defn- controls! [conn bucket root]
  (let [k (object-key root 0)]
    (try
      {:head-length (:content-length (s3/head-object! conn bucket k))
       :get-sha256 (:sha256 (s3/get-object! conn bucket k))}
      (catch Exception e {:error (s3/classify-exception e)}))))

(defrecord ListPressureClient [bucket root n node conn]
  client/Client
  (open! [this test node]
    ;; The original 503 arrived after ~31 seconds. Allow it to reach the SDK.
    (assoc this :node node
           :conn (s3/make-client (assoc (select-keys test [:access-key :secret-key])
                                        :endpoint (topo/endpoint-url node (:s3-port test 9000))
                                        :timeout-ms (max 45000 (:request-timeout-ms test 5000))))))
  (setup! [_ _])
  (invoke! [_ test op]
    (try
      (assoc op :node node :root root :type :ok
             :value (case (:f op)
                      :seed-list-pressure
                      (let [body (payload test)]
                        (s3/ensure-bucket! conn bucket)
                        (dotimes [i n] (s3/put-object! conn bucket (object-key root i) body))
                        {:seeded n :bytes-per-object (alength ^bytes body)})
                      :list-pressure
                      (let [small (scan! conn bucket root n true)]
                        (cond-> {:small small}
                          (not= :during (:phase op))
                          (assoc :controls (controls! conn bucket root)
                                 :full (scan! conn bucket root n false))))))
      (catch Exception e
        (assoc op :type :info :node node :root root :error (s3/classify-exception e)))))
  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn)))

(defn- verified? [expected scan]
  (and (true? (:verified? scan)) (= 200 (:status scan))
       (= expected (:listed scan)) (pos-int? (:pages scan))
       (not (:error scan)) (not (:failure scan))))

(defn- failure [scan n fault-window?]
  (cond
    (and (not fault-window?) (= 503 (:status scan))) :list-objects-503
    (and (not fault-window?) (or (:error scan)
                                 (and (:status scan) (not= 200 (:status scan))))) :list-request-failed
    (and (= 200 (:status scan))
         (or (false? (:verified? scan)) (and (:listed scan) (not= n (:listed scan)))))
    :list-seeded-keys-mismatch))

(defn pressure-checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [n (:list-object-count test 2000)
            bytes (:list-object-bytes test 1)
            digest (s3/sha256-hex (payload test))
            nodes (set (:nodes test))
            seed (first (filter #(and (= :seed-list-pressure (:f %)) (= :ok (:type %))
                                      (seq (:root %)) (= n (get-in % [:value :seeded]))
                                      (= bytes (get-in % [:value :bytes-per-object]))) history))
            faults (filter #(= :nemesis (:process %)) history)
            barrier (last (filter #(and (= :wait-cluster-ready (:f %)) (= :info (:type %))
                                        (= :all-nodes-ready (:value %)) (not (:exception %))
                                        (not (:error %))) faults))
            reads (when seed
                    (for [op history
                          :when (and (= :list-pressure (:f op)) (= :ok (:type op))
                                     (= (:root seed) (:root op)) (nodes (:node op)))
                          :let [start (h/invocation history op)
                                phase (:phase op)]
                          :when (and start (= phase (:phase start)) (< (:index seed) (:index start))
                                     (case phase
                                       :baseline (or (empty? faults) (< (:index op) (:index (first faults))))
                                       :final (or (empty? (:faults test))
                                                  (and barrier (< (:index barrier) (:index start))))
                                       :during true
                                       false))
                          :let [{:keys [small full controls]} (:value op)
                                size (min n 10)
                                transient? (and (= :during phase) (seq (:faults test)))
                                error (or (failure small size transient?)
                                          (failure full n transient?)
                                          (when (or (and (:head-length controls) (not= bytes (:head-length controls)))
                                                    (and (:get-sha256 controls) (not= digest (:get-sha256 controls))))
                                            :control-object-mismatch))]]
                      {:node (:node op) :phase phase :index (:index op) :error error
                       :latency-ms (:latency-ms small) :status (:status small)
                       :verified? (and (verified? size small) (verified? n full)
                                       (= {:head-length bytes :get-sha256 digest} controls))}))
            missing (fn [phase] (set/difference nodes (set (for [r reads :when (and (= phase (:phase r))
                                                                                    (:verified? r))]
                                                              (:node r)))))
            initial (missing :baseline)
            final (missing :final)
            errors (filter :error reads)
            valid? (cond (seq errors) false
                         (and (seq nodes) (empty? initial) (empty? final)) true
                         :else :unknown)]
        {:valid? valid? :requested n :seeded (get-in seed [:value :seeded])
         :bytes-per-object bytes
         :issue-object-count? (and (true? valid?) (>= n 622669))
         :missing-baseline-nodes initial :missing-final-nodes final
         :during-statuses (frequencies (map :status (filter #(= :during (:phase %)) reads)))
         :observations (vec (remove #(= :during (:phase %)) reads))
         :errors (vec (take 10 errors))}))))

(defn workload [{:keys [bucket nodes concurrency list-object-count] :or {list-object-count 2000}}]
  ;; #9395 occurred with one client. Serialize the probes even on a cluster.
  (let [each-node (fn [phase]
                    (apply gen/phases
                           (for [i (range (min (or concurrency (count nodes)) (count nodes)))]
                             (gen/on-threads #{i}
                                             (gen/once {:type :invoke :f :list-pressure :phase phase})))))]
    {:client (->ListPressureClient bucket (str "listp-" (random-uuid) "-") list-object-count nil nil)
     :warmup-generator (gen/phases (gen/once {:type :invoke :f :seed-list-pressure}) (each-node :baseline))
     :generator (gen/on-threads #{0} (repeat {:type :invoke :f :list-pressure :phase :during}))
     :final-generator (each-node :final)
     :checker (pressure-checker)}))
