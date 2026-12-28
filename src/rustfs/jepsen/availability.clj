(ns rustfs.jepsen.availability
  "Small-object and MPU health before a single graceful departure. This
   workload owns the TERM / restart window and must run without a nemesis."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def small (apply str (repeat 837 "a")))
(def writes (into (sorted-map) (for [i (range 8)] [(str "live-" i) (str "payload-" i)])))
(def sessions (mapv #(str "mp-" %) (range 6)))

(defn- measured [f]
  (let [start (System/nanoTime)
        result (try (assoc (f) :ok? true)
                    (catch Exception e
                      (assoc (select-keys (s3/classify-exception e) [:status :code :class])
                             :ok? false)))]
    (assoc result :ms (/ (- (System/nanoTime) start) 1e6))))

(defn- read-pair [conn bucket key body]
  (let [head (measured #(select-keys (s3/head-object! conn bucket key) [:content-length]))
        get-result (measured #(hash-map :match? (= body (:body (s3/get-object! conn bucket key)))))]
    {:key key :head head :get get-result}))

(defn- with-node [test node f]
  (let [conn (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                              :access-key (:access-key test) :secret-key (:secret-key test)
                              :timeout-ms (:request-timeout-ms test)})]
    (try (f conn) (finally (s3/close-client! conn)))))

(defn- term-writes! [test victim conn bucket]
  (let [on-victim (fn [f] (get (c/on-nodes test [victim] (fn [_ _] (c/su (f)))) victim))
        before (on-victim rdb/node-process!)]
    (try
      (on-victim #(c/sudo rdb/daemon-user
                    (c/exec :start-stop-daemon :--stop :--pidfile rdb/pid-file
                            :--exec rdb/binary-path :--signal :TERM)))
      ;; Submit to a survivor immediately, before waiting for the old PID to exit.
      (let [puts (mapv (fn [[k body]]
                         (assoc (measured #(select-keys (s3/put-object! conn bucket k body) [:etag]))
                                :key k)) writes)]
        (on-victim #(c/exec :timeout "30" :tail "--pid" (str (:pid before)) :-f "/dev/null"))
        {:before before :victim (topo/node-name victim) :puts puts :terminated? true})
      (finally
        (c/on-nodes test [victim] (fn [t n] (db/start! (:db t) t n)))
        (rdb/wait-ready! test victim)))))

(defn- probe! [test]
  (let [[survivor victim] (:nodes test)
        bucket (:bucket test)]
    (with-node test survivor
      (fn [conn]
        (s3/ensure-bucket! conn bucket :versioned? false)
        (s3/put-object! conn bucket "small" small)
        (let [pairs (mapv (fn [n] (assoc (with-node test n #(read-pair % bucket "small" small))
                                           :node (topo/node-name n))) (:nodes test))
              mpu (mapv (fn [k]
                          (let [created (measured #(hash-map :id (s3/create-multipart! conn bucket k)))
                                id (:id created)]
                            {:key k :create (assoc (dissoc created :id) :issued? (not (str/blank? id)))
                             :abort (when-not (str/blank? id)
                                      (measured #(hash-map :aborted? (= :aborted (s3/abort-multipart! conn bucket k id)))))}))
                        sessions)
              fault (term-writes! test victim conn bucket)
              after (get (c/on-nodes test [victim] (fn [_ _] (c/su (rdb/node-process!)))) victim)]
          (assoc fault :after after :pairs pairs :mpu mpu
                 :final (mapv (fn [n]
                                {:node (topo/node-name n)
                                 :reads (with-node test n
                                          (fn [s] (mapv (fn [[k body]] (read-pair s bucket k body))
                                                        (assoc writes "small" small))))})
                              (:nodes test))))))))

(defn- complete? [xs field expected]
  (= (frequencies expected) (frequencies (map field xs))))

(defn- measured? [{:keys [ok? ms]}]
  (and (true? ok?) (number? ms) (Double/isFinite (double ms)) (<= 0 ms)))

(defn verdict [test {:keys [pairs mpu puts victim terminated? before after final]}]
  (let [nodes (mapv topo/node-name (:nodes test))
        bodies (assoc writes "small" small)
        reads (concat pairs (mapcat :reads final))
        calls (concat puts (mapcat (juxt :create :abort) mpu) (mapcat (juxt :head :get) reads))
        failures (vec (filter #(or (false? (:ok? %)) (and (number? (:status %)) (>= (:status %) 400))) calls))
        mismatches (vec (filter #(or (false? (get-in % [:get :match?]))
                                     (and (number? (get-in % [:head :content-length]))
                                          (not= (count (bodies (:key %))) (get-in % [:head :content-length])))) reads))
        slow (filterv #(and (number? (:ms %)) (>= (:ms %) 4000)) (concat puts (mapcat (juxt :create :abort) mpu)))
        covered? (and (>= (count (distinct nodes)) 3) (= victim (second nodes)) (true? terminated?)
                      (every? #(and (pos-int? (:pid %)) (seq (:start-ticks %))) [before after])
                      (not= before after)
                      (complete? pairs :node nodes) (every? #(= "small" (:key %)) pairs)
                      (complete? mpu :key sessions)
                      (every? #(and (true? (get-in % [:create :issued?])) (true? (get-in % [:abort :aborted?]))) mpu)
                      (complete? puts :key (keys writes))
                      (complete? final :node nodes)
                      (every? #(complete? (:reads %) :key (keys bodies)) final)
                      (every? #(and (true? (get-in % [:get :match?]))
                                    (some? (get-in % [:head :content-length]))) reads)
                      (every? measured? calls))]
    {:valid? (cond (or (seq failures) (seq mismatches) (seq slow)) false covered? true :else :unknown)
     :complete? (boolean covered?) :failed-calls failures :mismatches mismatches :stalled slow
     :final-nodes (mapv :node final) :mpu-sessions (count mpu) :writes (count puts)}))

(defn workload [{:keys [topology pools faults]}]
  (when-not (and (empty? faults) (= 1 pools) (#{:3x1 :3x2 :4x1 :4x2 :4x4} topology)
                 (:survives-one-node-loss? (topo/topologies topology)))
    (throw (ex-info "Use a single 3- or 4-node pool with write quorum after one departure and --faults none." {})))
  {:client (reify client/Client
             (open! [this _ _] this)
             (setup! [_ _])
             (invoke! [_ test op] (assoc op :type :ok :value (probe! test)))
             (teardown! [_ _])
             (close! [_ _]))
   :generator (gen/once {:type :invoke :f :availability})
   :checker (reify checker/Checker
              (check [_ test history _]
                (let [samples (filter #(and (= :availability (:f %)) (= :ok (:type %))) history)]
                  (if (= 1 (count samples))
                    (verdict test (:value (first samples)))
                    {:valid? :unknown :reason :missing-or-duplicate-probe}))))})
