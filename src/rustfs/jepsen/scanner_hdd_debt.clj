(ns rustfs.jepsen.scanner-hdd-debt
  "Read the scanner leader's single-set OTLP gauge after post-fault verification."
  (:require [rustfs.jepsen.admin :as admin])
  (:import [java.io IOException RandomAccessFile]
           [java.net InetAddress]
           [java.time Instant]))

(def metric-name "rustfs_scanner_bucket_failure_debt")

(defn supported? [{:keys [topology nodes pools] :or {pools 1}}]
  (and (= :4x1 topology) (= 1 pools) (= 4 (count nodes) (count (set nodes)))))

(defn- now-ns []
  (let [t (Instant/now)]
    (+ (* 1000000000 (.getEpochSecond t)) (.getNano t))))

(defn- exact-long [x]
  (when (number? x)
    (try (.longValueExact (bigdec x))
         (catch ArithmeticException _ nil))))

(defn- valid-point? [{:keys [metric pool set value after-ns point-ns received-ns until-ns]}]
  (and (= metric metric-name)
       (= "0" pool set) (nat-int? value)
       (every? pos-int? [after-ns point-ns received-ns until-ns])
       (< after-ns point-ns) (<= point-ns received-ns until-ns)))

(defn valid-sample?
  "Check recorded provenance without requiring DNS or the log during replay."
  [test {:keys [fence final-leader final-epoch bucket-failure-debt debt-sample]}]
  (or (nil? (:scanner-hdd-debt-log test))
      (and (supported? test) (valid-point? debt-sample)
           (contains? (set (:nodes test)) final-leader)
           (= final-leader (:node fence) (:leader debt-sample))
           (nat-int? final-epoch) (= final-epoch (:epoch fence))
           (string? (:ip debt-sample)) (seq (:ip debt-sample))
           (= bucket-failure-debt (:value debt-sample)))))

(defn- unique-ip [nodes leader]
  (let [ips (into {} (map (fn [n] [n (.getHostAddress (InetAddress/getByName n))]) nodes))]
    (when (= (count nodes) (count (set (vals ips)))) (ips leader))))

(defn- latest [rows leader ip after-ns until-ns]
  ;; Pick by observation time, even if OTLP requests arrived out of order.
  ;; A malformed latest value must not expose an earlier zero.
  (when-let [row (last (sort-by #(exact-long (get % "point_ns"))
                                (filter #(and (= ip (get % "ip"))
                                              (= metric-name (get % "metric"))) rows)))]
    (let [point {:leader leader :ip ip :metric metric-name
                 :pool (get row "pool") :set (get row "set")
                 :value (exact-long (get row "value"))
                 :point-ns (exact-long (get row "point_ns"))
                 :received-ns (exact-long (get row "received_ns"))
                 :after-ns after-ns :until-ns until-ns}]
      (when (valid-point? point) point))))

(defn read-sample!
  "The receiver appends one JSON line per point. Skip everything already in
  the file and require both export and receipt after the final replica checks.
  Missing files, ambiguous leader addresses and stale samples stay unknown."
  [{:keys [nodes scanner-hdd-debt-log] :as test} fence leader]
  (when (and scanner-hdd-debt-log (supported? test)
             (= (:node fence) (:node leader)) (= (:epoch fence) (:epoch leader)))
    (try
      (when-let [ip (unique-ip nodes (:node leader))]
        (with-open [in (RandomAccessFile. ^String scanner-hdd-debt-log "r")]
          (let [offset (.length in)
                after-ns (now-ns)
                deadline (+ (System/nanoTime) 5000000000)]
            (loop []
              (.seek in offset)
              (let [rows (mapv admin/parse-json-body (take-while some? (repeatedly #(.readLine in))))
                    point (when (every? map? rows)
                            (latest rows (:node leader) ip after-ns (now-ns)))]
                (if (or point (>= (System/nanoTime) deadline))
                  point
                  (do (Thread/sleep 200) (recur))))))))
      (catch IOException _ nil))))
