(ns rustfs.jepsen.scanner-prefix-usage
  "Observe prefix isolation and progress across a cache-invalidating write."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.generator :as gen]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.topology :as topo]))

(defn- sample [request bucket prefix limit]
  (let [r (request (str "/rustfs/admin/v5/buckets/" bucket "/usage?maxEntries="
                        limit "&prefix=" prefix "&view=DETAIL"))
        doc (admin/response-json r)
        detail (get doc "detail")
        rows (get doc "entries")
        reporting (get detail "setsReporting")]
    {:status (:status r)
     :scope? (and (= bucket (get detail "bucket"))
                  (= prefix (get detail "prefix"))
                  (vector? rows) (<= (count rows) limit)
                  (number? reporting) (== (if (seq rows) 1 0) reporting)
                  (or (empty? rows) (= prefix (get (first rows) "prefix")))
                  (every? #(str/starts-with? (str (get % "prefix")) (str prefix "/")) (rest rows)))
     :totals (when (and (vector? rows) (seq rows)) (mapv #(get (first rows) %) ["objects" "sizeBytes"]))}))

(defn- expected [{:keys [phase prefix]}]
  (case prefix
    "hot" (if (#{:before :during} phase) ["1" "7"] ["2" "18"])
    "cold" ["1" "31"]))

(defn- unsettled? [{:keys [phase prefix]} totals]
  ;; Only missing observations or the previous hot snapshot can be transient.
  (or (nil? totals)
      (and (#{:after :verify} phase) (= "hot" prefix) (= ["1" "7"] totals))))

(defn observe! [request bucket test op]
  (let [{:keys [prefix limit phase]} op
        deadline (+ (System/nanoTime) (* 1000000000 (or (:scanner-usage-wait-sec test) 75)))]
    (loop []
      (let [{:keys [status scope? totals] :as result} (sample request bucket prefix limit)]
        ;; Only the two quiet checkpoints wait for asynchronous scanner publication.
        (if (and (#{:before :verify} phase) (= 200 status) scope? (unsettled? op totals)
                 (< (System/nanoTime) deadline))
          (do (Thread/sleep 500) (recur))
          (assoc op :type (if (= 200 status) :ok :fail) :value result))))))

(defn- valid-read? [{:keys [phase value] :as op}]
  (and (:scope? value)
       (or (= (expected op) (:totals value))
           (and (#{:during :after} phase) (unsettled? op (:totals value))))))

(defn usage-checker []
  (reify checker/Checker
    (check [_ _ history _]
      (let [ops (filter #(and (#{:scanner-prefix-read :scanner-put} (:f %))
                              (not= :invoke (:type %))) history)
            reads (filter #(and (= :scanner-prefix-read (:f %)) (= :ok (:type %))) ops)
            writes (filter #(= :scanner-put (:f %)) ops)
            start #(some-> (h/invocation history %) :index)
            change (last writes)
            {:keys [before after verify]} (group-by :phase reads)
            [a b] (filter #(and (= "hot" (:prefix %)) (= 1 (:limit %))) after)
            checkpoint? #(= {"hot" 1 "cold" 1} (frequencies (map :prefix %)))
            errors (remove valid-read? reads)
            complete? (and (every? #(= :ok (:type %)) ops)
                           (= 3 (count writes))
                           (= #{"hot/a" "cold/a"} (set (map #(get-in % [:value :key]) (take 2 writes))))
                           (= "hot/b" (get-in change [:value :key]))
                           (checkpoint? before) (checkpoint? verify)
                           (= {["hot" 1] 2 ["hot" 2] 1 ["cold" 1] 1}
                              (frequencies (map (juxt :prefix :limit) after)))
                           (every? start ops)
                           (every? #(< (:index (second writes)) (start %) (:index %) (start change)) before)
                           (every? #(< (:index change) (start %)) after)
                           (every? #(< (:index (last after)) (start %)) verify)
                           ;; The later completion must have started before the earlier one finished.
                           (< (start b) (:index a)))]
        {:valid? (cond (seq errors) false complete? true :else :unknown)
         :reads (count reads) :errors (vec (take 10 errors))}))))

(defn generators [{:keys [topology pools faults concurrency]}]
  (when-not (and (= 1 pools (get-in topo/topologies [topology :set-count]))
                 (not (topo/dual-site? topology)) (empty? faults) (>= (or concurrency 0) 4))
    (throw (ex-info "Requires one erasure set, --faults none and --concurrency >=4" {})))
  (let [put (fn [key size] {:f :scanner-put :value {:key key :seed size :size size}})
        read-op (fn [phase prefix limit] {:f :scanner-prefix-read :prefix prefix :limit limit :phase phase})
        burst (fn [phase] (mapv #(read-op phase %1 %2) ["hot" "hot" "hot" "cold"] [1 1 2 1]))
        quiet (fn [phase] [(read-op phase "hot" 1) (read-op phase "cold" 1)])]
    {:warmup-generator (gen/phases [(put "hot/a" 7) (put "cold/a" 31)] (quiet :before))
     :generator (cycle (burst :during))
     :final-generator (gen/phases (gen/once (put "hot/b" 11)) (burst :after) (quiet :verify))
     :checker (usage-checker)}))
