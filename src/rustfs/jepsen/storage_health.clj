(ns rustfs.jepsen.storage-health
  "Idle disk health and process RSS across sustained multipart cycles."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(defn- digest [^String s] (s3/sha256-hex (.getBytes s "UTF-8")))

(defn node-rss! [test node]
  ;; Tie each VmRSS reading to one Linux process lifetime. A restart can
  ;; otherwise hide an OOM by returning a very low final RSS.
  (try
    (get (c/on-nodes test [node]
                     (fn [_ _]
                       (c/su
                        (let [{:keys [pid start-ticks] :as before} (db/node-process!)
                              status (c/exec :cat (str "/proc/" pid "/status"))
                              kb (some-> (re-find #"(?m)^VmRSS:\s+(\d+)\s+kB" status) second parse-long)]
                          (when (= before (db/node-process!))
                            {:pid pid :start (parse-long start-ticks) :rss-kib kb}))))) node)
    (catch Exception _ nil)))

(defn- counter [n]
  (when (number? n) (.longValueExact (bigdec n))))

(defn- storage! [opts]
  (let [response (admin/get-storage-info! opts)
        doc (admin/response-json response)
        backend (get doc "backend")
        observations (get-in doc ["info" "observations"])]
    {:status (:status response)
     :online (counter (get backend "onlineDisks"))
     :offline (counter (get backend "offlineDisks"))
     :unknown (counter (get backend "unknownDisks"))
     :unconfirmed (count (remove #(and (= "succeeded" (get % "status"))
                                       (false? (get % "cached"))) observations))}))

(defn quiet! [seconds]
  (let [start (System/nanoTime)]
    (Thread/sleep (* 1000 seconds))
    {:elapsed-ms (quot (- (System/nanoTime) start) 1000000)}))

(defn- cycle! [{:keys [conn bucket key body node]} test sample?]
  (let [name (str key "/" (random-uuid))
        uid (s3/create-multipart! conn bucket name)
        part (try (s3/upload-part! conn bucket name uid 1 body)
                  (catch Exception e
                    (try (s3/abort-multipart! conn bucket name uid) (catch Exception _))
                    (throw e)))
        rss (when sample? (node-rss! test node))
        completed (s3/complete-multipart! conn bucket name uid [part])
        got (s3/get-object! conn bucket name)
        _ (s3/delete-object! conn bucket name)
        gone? (try (s3/get-object! conn bucket name) false
                   (catch Exception e
                     (if (= "NoSuchKey" (:code (s3/classify-exception e))) true (throw e))))
        abort-key (str name "-abort")
        abort-id (s3/create-multipart! conn bucket abort-key)
        abort (s3/abort-multipart! conn bucket abort-key abort-id)
        uploads (s3/list-multipart-uploads! conn bucket :prefix name)]
    {:key name :sample rss :size (alength ^bytes body) :sha256 (:sha256 got)
     :completed? (and (not (str/blank? uid)) (not (str/blank? (:etag completed))))
     :deleted? gone? :aborted? (and (not (str/blank? abort-id)) (= :aborted abort))
     :uploads (when (sequential? uploads) (count uploads))}))

(defrecord HealthClient [bucket key body node conn http opts]
  client/Client
  (open! [this test n]
    (let [options (assoc (select-keys test [:access-key :secret-key])
                         :endpoint (topo/endpoint-url n (:s3-port test 9000))
                         :timeout-ms (:request-timeout-ms test 5000))
          http (when-not body (admin/make-http-client (:timeout-ms options)))]
      (assoc this :node n :conn (s3/make-client options) :http http :opts (assoc options :http http :observation-route (admin/observation-route test)))))
  (setup! [_ _])
  (invoke! [this test op]
    (let [op (assoc op :node node :fixture key)]
      (try
        (assoc op :type :ok
               :value (case (:f op)
                        :health-seed (do (s3/ensure-bucket! conn bucket)
                                         (select-keys (s3/put-object! conn bucket key "baseline") [:sha256]))
                        :quiet-window (quiet! (:seconds op))
                        (:idle-before :idle-after) {:disk (storage! opts)
                                                   :sha256 (:sha256 (s3/get-object! conn bucket key))}
                        :idle-commit (select-keys (s3/put-object! conn bucket key "committed") [:sha256])
                        :idle-verify (select-keys (s3/get-object! conn bucket key) [:sha256])
                        (:rss-before :rss-drained :rss-reclaim) {:sample (node-rss! test node)}
                        :rss-during (cycle! this test true)
                        :multipart-cycle (cycle! this test false)))
        (catch Exception e
          (assoc op :type :fail :error (s3/classify-exception e))))))
  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn) (admin/close-http-client! http)))

(def ^:private memory-plan
  [:health-seed :rss-before :rss-during :multipart-cycle :rss-drained :quiet-window :rss-reclaim])
(def ^:private idle-plan
  [:health-seed :idle-before :quiet-window :idle-after :idle-commit :idle-verify])
(def ^:private once-only #{:health-seed :quiet-window :idle-commit})

(defn- known-rss? [{:keys [pid start rss-kib]}]
  (every? pos-int? [pid start rss-kib]))

(defn- rss-check [samples]
  (let [by-phase (into {} (for [op samples] [(:f op) (get-in op [:value :sample])]))
        initial (get-in by-phase [:rss-before :rss-kib])
        after (get-in by-phase [:rss-reclaim :rss-kib])
        cap (when (pos-int? initial) (+ initial (max (quot initial 2) (* 128 1024))))
        valid (filter known-rss? (vals by-phase))
        restarted? (> (count (set (map (juxt :pid :start) valid))) 1)]
    {:samples by-phase :limit-kib cap
     :outcome (cond restarted? :process-restarted
                    (and cap (pos-int? after) (> after cap)) :excess-retained-rss
                    (not= 4 (count valid)) :unknown
                    :else :ok)}))

(defn- disk-check [expected {:keys [status offline online unknown unconfirmed]}]
  (cond
    (and status (not= 200 status)) :storage-info-rejected
    (and (number? offline) (pos? offline)) :offline-drive
    (and (= 200 status) (= 0 offline unknown unconfirmed)
         (= expected online)) :ok
    (and (= 0 offline unknown) (number? online) (< online expected)) :drive-count-dropped
    :else :unknown))

(defn- observation [op disks part-size checksum]
  (let [{:keys [f type value]} op
        {:keys [sha256 disk size completed? deleted? aborted? uploads]} value]
    (cond
      (= :fail type) :request-failed
      (not= :ok type) :unknown
      (#{:idle-before :idle-after} f)
      (if (and sha256 (not= sha256 (digest "baseline"))) :marker-mismatch
          (let [result (disk-check disks disk)]
            (if (and (= :ok result) (nil? sha256)) :unknown result)))

      (#{:health-seed :idle-commit :idle-verify} f)
      (cond (nil? sha256) :unknown
            (= sha256 (digest (if (= f :health-seed) "baseline" "committed"))) :ok
            :else :marker-mismatch)

      (#{:rss-during :multipart-cycle} f)
      (cond
        (or (false? deleted?) (false? aborted?) (and uploads (pos? uploads))) :multipart-residue
        (and sha256 (not= checksum sha256)) :multipart-corruption
        (and (= size part-size) sha256 (true? completed?) (true? deleted?) (true? aborted?) (= 0 uploads)
             (not (str/blank? (:key value)))) :ok
        :else :unknown)
      :else :ok)))

(defn- complete-phase? [nodes f ops]
  (cond (once-only f) (= 1 (count ops))
        (= :multipart-cycle f) (seq ops)
        :else (and (= nodes (set (map :node ops))) (= (count nodes) (count ops)))))

(defn- ordered? [phases]
  (and (every? seq phases)
       (every? (fn [[a b]] (< (apply max (map :index a)) (apply min (map :start b))))
               (partition 2 1 phases))))

(defn health-checker [memory? part-size checksum seconds]
  (reify checker/Checker
    (check [_ test history _]
      (let [plan (if memory? memory-plan idle-plan)
            nodes (set (:nodes test))
            disks (* (count nodes) (get-in topo/topologies [(:topology test) :drives-per-node] 0))
            invocations (filter #(= :invoke (:type %)) history)
            ops (for [op history
                      :when (#{:ok :info :fail} (:type op))
                      :let [start (h/invocation history op)]
                      :when (and start (= (:f start) (:f op)))]
                  (assoc op :start (:index start) :start-nanos (:time start)
                         :duration-ms (when (and (:time op) (:time start))
                                        (quot (- (:time op) (:time start)) 1000000))
                         :outcome (observation op disks part-size checksum)))
            by-f (group-by :f ops)
            quiet (first (:quiet-window by-f))
            minimum (* 1000 seconds)
            cycles (:multipart-cycle by-f)
            evidence? (and (seq nodes) (empty? (:faults test)) (= (count invocations) (count ops))
                           (= (count cycles) (count (set (map #(get-in % [:value :key]) cycles))))
                           (every? #(and (:duration-ms %) (not (neg? (:duration-ms %)))) ops)
                           (every? #(nodes (:node %)) ops)
                           (every? #(= :ok (:outcome %)) ops)
                           (= 1 (count (set (keep :fixture ops)))) (every? :fixture ops)
                           (= (set plan) (set (keys by-f)))
                           (every? #(complete-phase? nodes % (by-f %)) plan)
                           (ordered? (map by-f plan))
                           (= seconds (:seconds quiet))
                           (<= minimum (:duration-ms quiet))
                           (<= minimum (get-in quiet [:value :elapsed-ms] 0)))
            rss (when memory?
                  (into {} (for [node nodes]
                             [node (rss-check (filter #(and (= node (:node %))
                                                           (#{:rss-before :rss-during :rss-drained :rss-reclaim} (:f %)))
                                                     ops))])))
            errors (concat (for [op ops :when (not (#{:unknown :ok} (:outcome op)))]
                             (select-keys op [:index :f :node :outcome :error]))
                           (for [[node r] rss :when (not (#{:unknown :ok} (:outcome r)))]
                             {:node node :outcome (:outcome r)}))]
        (cond-> {:valid? (cond (seq errors) false
                               (and evidence? (every? #(= :ok (:outcome %)) (vals rss))) true
                               :else :unknown)
                 :quiet-ms (:duration-ms quiet) :errors (vec (take 10 errors))}
          memory? (assoc :rss rss :part-bytes part-size :load-cycles (count cycles)
                         :workers (count (set (map :process cycles)))
                         :load-ms (when (and (seq cycles) (every? :duration-ms cycles))
                                    (quot (- (apply max (map :time cycles))
                                             (apply min (map :start-nanos cycles))) 1000000)))
          (not memory?) (assoc :commit-ms (:duration-ms (first (:idle-commit by-f)))
                               :disks (mapv #(select-keys % [:node :f :value :outcome])
                                            (concat (:idle-before by-f) (:idle-after by-f)))))))))

(defn workload [memory? {:keys [faults nodes bucket rate time-limit multipart-part-bytes]
                         :or {time-limit 30 rate 1 multipart-part-bytes 5242880}}]
  (when (seq faults)
    (throw (IllegalArgumentException. "Storage health controls require --faults none.")))
  (let [seconds (if memory? 20 (max 20 time-limit))
        part (when memory? (s3/deterministic-payload-bytes 8271 multipart-part-bytes))
        phase (fn [f]
                (let [op {:type :invoke :f f}]
                  (cond
                    (= :quiet-window f) (gen/once (assoc op :seconds seconds))
                    (once-only f) (gen/once op)
                    (= :multipart-cycle f) (gen/time-limit time-limit (gen/stagger (/ 1.0 rate) (repeat op)))
                    :else (gen/on-threads #(and (integer? %) (< % (count nodes)))
                                          (gen/each-thread (gen/once op))))))]
    {:client (->HealthClient bucket (str "health/" (random-uuid)) part nil nil nil nil)
     :phased-generator-fn (fn [_ _ _]
                            (gen/clients (apply gen/phases (map phase (if memory? memory-plan idle-plan)))))
     :checker (health-checker memory? multipart-part-bytes (when part (s3/sha256-hex part)) seconds)}))
