(ns rustfs.jepsen.bootstrap-recovery
  "Fresh 4x1 interrupted-format and blank-member recovery on private tmpfs mounts."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def ^:private drive (topo/data-dir 1))
(def ^:private sys (str drive "/.rustfs.sys"))
(def ^:private source "jepsen-initial-format")
(def ^:private marker "bootstrap/sentinel")

(defn layout [nodes]
  (let [deployment (str (random-uuid))
        drives (mapv (fn [_] (str (random-uuid))) nodes)]
    (zipmap nodes
            (map-indexed
             (fn [i id]
               {:file (if (= 3 i) (str (random-uuid)) "format.json")
                :document (str "{\"version\":\"1\",\"format\":\"xl\",\"id\":\"" deployment
                               "\",\"xl\":{\"version\":\"3\",\"this\":\"" id
                               "\",\"sets\":[[" (str/join "," (map pr-str drives))
                               "]],\"distributionAlgo\":\"SIPMOD+PARITY\"}}")})
             drives))))

(defn- fixture-mounted? []
  (let [id (str/trim (c/exec :stat :-c "%Hd:%Ld" drive))
        rows (str/split-lines (c/exec :findmnt :-nro "MAJ:MIN,SOURCE,FSTYPE" :--target drive))]
    (some #(= [id source "tmpfs"] (str/split (str/trim %) #"\s+")) rows)))

(defn- detach! []
  (when (fixture-mounted?)
    (c/exec :umount drive)
    (when (fixture-mounted?) (throw (ex-info "Unexpected stacked test volumes" {})))))

(defn- stage! [test node {:keys [file document]}]
  (db/kill! (:db test) test node)
  (c/su
   (when (fixture-mounted?) (throw (ex-info "Stale test volume" {:node node})))
   (c/exec :mount :-t :tmpfs :-o "size=256m" source drive)
   (when-not (and (fixture-mounted?) (str/blank? (c/exec :find drive :-mindepth 1 :-print :-quit)))
     (throw (ex-info "Expected a new empty temporary volume" {:node node})))
   (c/exec :chown rdb/daemon-user drive)
   (when file
     (c/sudo rdb/daemon-user
       (doseq [dir ["buckets" "config" "multipart" "tmp/.trash" "datausage/state"]]
         (c/exec :mkdir :-p (str sys "/" dir)))
       (cu/write-file! document (str sys "/" file))
       (when-not (and (= document (str/trim (c/exec :cat (str sys "/" file))))
                      (= file (str/trim (c/exec :find sys :-type :f :-printf "%f"))))
         (throw (ex-info "Incomplete interrupted-format fixture" {:node node})))))
   (or file :blank)))

(defn- start-and-wait! [test members]
  (c/on-nodes test members (fn [t n] (db/start! (:db t) t n)))
  (c/on-nodes test members (fn [t n] (rdb/wait-ready! t n) :ready)))

(defn- with-s3-client! [test node f]
  (let [conn (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                              :access-key (:access-key test) :secret-key (:secret-key test)
                              :timeout-ms (:request-timeout-ms test)})]
    (try (f conn) (finally (s3/close-client! conn)))))

(defn- cluster-with-s3-client! [test digest]
  (let [bucket (:bucket test)]
    (c/on-nodes
     test (:nodes test)
     (fn [t node]
       (let [doc (c/su (admin/parse-json-body (c/exec :cat (str sys "/format.json"))))]
         (with-s3-client! t node
              (fn [conn]
                {:deployment (get doc "id")
                 :drive (get-in doc ["xl" "this"])
                 :sets (get-in doc ["xl" "sets"])
                 :matches? (= digest (:sha256 (s3/get-object! conn bucket marker)))
                 :listed? (= [marker] (mapv :key (s3/list-objects! conn bucket :prefix "bootstrap/")))})))))))

(defn- complete? [nodes snapshots]
  (let [rows (vals snapshots)
        sets (get (first rows) :sets)
        ids (set (map :drive rows))]
    (and (= 4 (count nodes) (count (set nodes)))
         (= (set nodes) (set (keys snapshots)))
         (every? #(and (true? (:matches? %)) (true? (:listed? %))
                       (not (str/blank? (:deployment %))) (not (str/blank? (:drive %)))) rows)
         (= 1 (count (set (map :deployment rows))) (count (set (map :sets rows))) (count sets))
         (= 4 (count ids) (count (first sets)))
         (= ids (set (first sets))))))

(defn- wait-for-members! [test digest]
  ;; A coordinator can serve S3 requests using its peers while its own
  ;; replacement format is still being populated.
  (let [deadline (+ (System/nanoTime) (* 1000000000 (:ready-timeout-sec test 90)))]
    (loop []
      (let [result (try {:after (cluster-io! test digest)}
                        (catch Exception e
                          {:failure (str (class e)) :message (.getMessage e)}))]
        (if (or (complete? (:nodes test) (:after result))
                (>= (System/nanoTime) deadline))
          result
          (do (Thread/sleep 1000) (recur)))))))

(defn- exercise! [{:keys [nodes bucket workload] :as test}]
  (let [fresh? (= :interrupted-first-format workload)
        plan (when fresh? (layout nodes))
        members (if fresh? nodes [(last nodes)])
        seed! #(with-s3-client! test (first nodes)
                    (fn [conn]
                      (s3/ensure-bucket! conn bucket :versioned? false)
                      (:sha256 (s3/put-object! conn bucket marker (str (random-uuid))))))
        prior (when-not fresh? (seed!))
        before (when prior (cluster-with-s3-client! test prior))
        stage (c/on-nodes test members (fn [t n] (stage! t n (get plan n))))
        receipt {:stage stage :before before}]
    (try
      (let [ready (start-and-wait! test members)
            digest (or prior (seed!))]
        (assoc receipt :ready ready :after (cluster-with-s3-client! test digest)))
      (catch Exception e
        (assoc receipt :failure (str (class e)) :message (.getMessage e))))))

(defn verdict [{:keys [nodes workload]} {:keys [stage before after ready failure]}]
  (let [fresh? (= :interrupted-first-format workload)
        members (if fresh? nodes [(last nodes)])
        staged? (and (= (set members) (set (keys stage)))
                     (if fresh?
                       (and (every? #(= "format.json" (get stage %)) (butlast nodes))
                            (some? (parse-uuid (str (get stage (last nodes))))))
                       (and (= :blank (get stage (last nodes))) (complete? nodes before))))
        restored? (and (= (zipmap members (repeat :ready)) ready)
                       (complete? nodes after)
                       (or fresh? (= (:deployment (get before (first nodes)))
                                     (:deployment (get after (first nodes))))))]
    {:valid? (cond (not staged?) :unknown failure false
                   (or (nil? after) (nil? ready)) :unknown :else (boolean restored?))
     :prepared? (boolean staged?) :failure failure :verified-endpoints (count after)}))

(defn workload [{:keys [topology pools faults]}]
  (when-not (and (= :4x1 topology) (= 1 pools) (empty? faults))
    (throw (ex-info "Use --topology 4x1 --pools 1 --faults none on disposable nodes." {})))
  {:db-fixture (reify db/DB
                 (setup! [_ _ _])
                 (teardown! [_ t n] (c/su (rdb/stop-node! t n) (detach!))))
   :client (reify client/Client
             (open! [this _ _] this)
             (setup! [_ _])
             (invoke! [_ t op] (assoc op :type :ok :value (exercise! t)))
             (teardown! [_ _])
             (close! [_ _]))
   :generator (gen/once {:type :invoke :f :bootstrap-recovery})
   :checker (reify checker/Checker
              (check [_ test history _]
                (let [xs (filter #(and (= :ok (:type %)) (= :bootstrap-recovery (:f %))) history)]
                  (if (= 1 (count xs)) (verdict test (:value (first xs))) {:valid? :unknown}))))})
