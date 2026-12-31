(ns rustfs.jepsen.mrf-observation
  "The V5 summary and detailed responsibility list have independent cursors.
  A page can be complete without covering the whole cluster."
  (:require [clojure.string :as str]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.topology :as topo])
  (:import [java.net URI URLEncoder]
           [java.nio.charset StandardCharsets]))

(defn- pages [fetch path]
  (loop [cursor nil seen #{} out []]
    (let [resp (fetch (cond-> path cursor (str "&cursor=" (URLEncoder/encode ^String cursor StandardCharsets/UTF_8))))
          doc (admin/response-json resp)
          next-cursor (get doc "nextCursor")
          out (conj out {:status (:status resp) :doc doc
                         :readable? (admin/extract-mrf-checkpoint-readable resp)})]
      (if (and (string? next-cursor) (not (str/blank? next-cursor))
               (not (seen next-cursor)) (< (count seen) 63))
        (recur next-cursor (conj seen next-cursor) out)
        out))))

(defn- node-host [row]
  ;; nodeId is opaque. The grid host can be a URL or a host:port pair.
  (when-let [host (get row "host")]
    (when (string? host)
      (try (.getHost (URI/create (if (str/includes? host "://") host (str "http://" host))))
           (catch IllegalArgumentException _ nil)))))

(defn- identities [rows]
  (into {} (for [r rows :let [id (get r "nodeId") host (node-host r)]
                 :when (and (string? id) (not (str/blank? id)) host)]
             [id host])))

(defn- sum-field [docs k]
  (let [ns (map #(get % k) docs)]
    (when (and (seq ns) (every? #(and (number? %) (<= 0 %) (zero? (rem % 1))) ns))
      (reduce + ns))))

(defn- rows [docs]
  (vec (mapcat #(when (sequential? (get % "nodes")) (get % "nodes")) docs)))

(defn- fetch-observation [test fetch]
  (let [summary (pages fetch (:mrf-status admin/paths))
        listing (pages fetch (:mrf-responsibilities admin/paths))
        reports (concat summary listing)
        docs (map :doc reports)
        sdocs (map :doc summary)
        summaries (rows sdocs)
        lists (rows (map :doc listing))
        hosts (set (topo/site-a-nodes test))
        ids (identities summaries)
        topology (get (first docs) "topologyFingerprint")
        ;; Only the listing can continue within a node. On a continuation,
        ;; the same ID must continue to identify the same host.
        complete? (boolean
                   (and (seq hosts) (string? topology) (not (str/blank? topology))
                        (every? #(and (true? (get % "pageComplete"))
                                      (= topology (get % "topologyFingerprint"))
                                      (number? (get % "expectedNodes"))
                                      (== (count hosts) (get % "expectedNodes"))
                                      (sequential? (get % "nodes")) (seq (get % "nodes"))) docs)
                        (every? #(nil? (get-in (last %) [:doc "nextCursor"])) [summary listing])
                        (= (count summaries) (count hosts) (count ids))
                        (= hosts (set (vals ids)))
                        (= ids (identities lists))
                        (every? #(and (= "ok" (get % "state"))
                                      (= (node-host %) (get ids (get % "nodeId")))
                                      (some? (node-host %))) (concat summaries lists))
                        (every? #(map? (get-in % ["reply" "summary"])) summaries)
                        (every? #(sequential? (get-in % ["reply" "snapshot" "responsibilities"])) lists)))
        observed {"nodes" summaries}
        readable? (cond
                    (some false? (map :readable? reports)) false
                    complete? (admin/extract-mrf-checkpoint-readable observed))
        pending (sum-field sdocs "pending_count")
        admission (keep admin/extract-mrf-durable-admission-failures docs)
        doc (reduce (fn [m field] (if-let [total (sum-field sdocs field)] (assoc m field total) m))
                    observed ["pending_count" "scanner_heal_executed" "read_repair_executed" "recreate_failed_loops"])]
    {:doc doc :status (:status (first summary))
     :coverage {:complete? complete? :hosts (vec (vals ids)) :node-ids (vec (keys ids))
                :topology topology :summary-pages (count summary) :list-pages (count listing)}
     :readable? readable?
     :admission-failures (when (seq admission) (reduce + admission))
     :pending (when complete? pending)}))

(defn await-discharge [test fetch]
  (let [deadline (+ (System/currentTimeMillis) (if (seq (:nodes test)) (:mrf-wait-ms test 45000) 0))]
    (loop [unreadable nil]
      (let [{:keys [pending readable? admission-failures] :as sample} (fetch-observation test fetch)
            unreadable (cond (false? readable?) sample (true? readable?) nil :else unreadable)]
        (cond
          (pos? (or admission-failures 0)) sample
          (and (true? readable?) (some? pending) (zero? pending)) sample
          (>= (System/currentTimeMillis) deadline) (or unreadable sample)
          :else (do (Thread/sleep 1000) (recur unreadable)))))))
