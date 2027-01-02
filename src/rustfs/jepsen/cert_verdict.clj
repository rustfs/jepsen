(ns rustfs.jepsen.cert-verdict
  "Standardized Gate 3 certification verdict exporter (`schema_version: 1`) for
  `rustfs/Jepsen`, matching the shared JSON contract consumed by
  `rustfs/auto-testing/scripts/release_gate/cert_gate.py`.

  Inspects Jepsen `results.edn` files, run directories, or multi-workload store
  directories and emits a fail-closed certification verdict JSON document:
    - Any workload with `:valid? false`, missing `results.edn`, unreadable or
      malformed EDN, empty/vacuous history, or missing expected workload emits
      `\"status\": \"FAIL\"`.
    - Otherwise, any workload with `:valid? :unknown` (in top-level or any
      sub-checker) emits `\"status\": \"INCONCLUSIVE\"` with detailed failures.
    - Only when at least one workload ran with non-vacuous history, zero
      failures, zero inconclusive checks, and all expected workloads present
      does this exporter emit `\"status\": \"PASS\"`."
  (:gen-class)
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.cli :as tools-cli])
  (:import [java.io File]
           [java.time Instant]
           [java.time.format DateTimeFormatter]))

(def ^:const schema-version 1)
(def ^:const gate-id "gate_3_jepsen")
(def ^:const producer "rustfs-jepsen")

;; ---------------------------------------------------------------------------
;; Pure RFC 8259 Pretty JSON Serializer (zero extra dependencies)
;; ---------------------------------------------------------------------------

(defn- escape-json-string
  ^String [^String s]
  (let [sb (StringBuilder. (+ (count s) 8))]
    (.append sb \")
    (dotimes [i (count s)]
      (let [ch (.charAt s i)
            code (int ch)]
        (case ch
          \" (.append sb "\\\"")
          \\ (.append sb "\\\\")
          \backspace (.append sb "\\b")
          \formfeed (.append sb "\\f")
          \newline (.append sb "\\n")
          \return (.append sb "\\r")
          \tab (.append sb "\\t")
          (if (< code 0x20)
            (.append sb (format "\\u%04x" code))
            (.append sb ch)))))
    (.append sb \")
    (.toString sb)))

(defn- json-key-str
  ^String [k]
  (cond
    (string? k) k
    (keyword? k) (if-let [ns-part (namespace k)]
                   (str ns-part "/" (name k))
                   (name k))
    (symbol? k) (str k)
    :else (str k)))

(defn- write-json-indent
  [^StringBuilder sb ^long depth]
  (dotimes [_ (* 2 depth)]
    (.append sb \space)))

(declare append-json!)

(defn- append-json-map!
  [^StringBuilder sb m ^long depth]
  (if (empty? m)
    (.append sb "{}")
    (let [entries (if (sorted? m) (seq m) (seq m))
          n (count entries)]
      (.append sb "{\n")
      (loop [idx 0
             remaining entries]
        (when-let [[k v] (first remaining)]
          (write-json-indent sb (inc depth))
          (.append sb (escape-json-string (json-key-str k)))
          (.append sb ": ")
          (append-json! sb v (inc depth))
          (when (< (inc idx) n)
            (.append sb ","))
          (.append sb "\n")
          (recur (inc idx) (next remaining))))
      (write-json-indent sb depth)
      (.append sb "}"))))

(defn- append-json-seq!
  [^StringBuilder sb xs ^long depth]
  (let [items (vec xs)
        n (count items)]
    (if (zero? n)
      (.append sb "[]")
      (do
        (.append sb "[\n")
        (dotimes [i n]
          (write-json-indent sb (inc depth))
          (append-json! sb (nth items i) (inc depth))
          (when (< (inc i) n)
            (.append sb ","))
          (.append sb "\n"))
        (write-json-indent sb depth)
        (.append sb "]")))))

(defn- append-json!
  [^StringBuilder sb v ^long depth]
  (cond
    (nil? v) (.append sb "null")
    (boolean? v) (.append sb (if v "true" "false"))
    (number? v) (cond
                  (instance? clojure.lang.Ratio v)
                  (let [d (double v)]
                    (if (or (Double/isNaN d) (Double/isInfinite d))
                      (.append sb "null")
                      (.append sb (str d))))

                  (instance? java.math.BigDecimal v)
                  (.append sb (.toString ^java.math.BigDecimal v))

                  (or (integer? v) (instance? clojure.lang.BigInt v))
                  (.append sb (str v))

                  :else
                  (let [d (double v)]
                    (if (or (Double/isNaN d) (Double/isInfinite d))
                      (.append sb "null")
                      (.append sb (str d)))))
    (string? v) (.append sb (escape-json-string v))
    (keyword? v) (.append sb (escape-json-string (json-key-str v)))
    (symbol? v) (.append sb (escape-json-string (str v)))
    (map? v) (append-json-map! sb v depth)
    (or (sequential? v) (set? v)) (append-json-seq! sb v depth)
    :else (.append sb (escape-json-string (str v)))))

(defn to-json
  "Serialize Clojure data `v` to deterministic, pretty-printed RFC 8259 JSON."
  [v]
  (let [sb (StringBuilder.)]
    (append-json! sb v 0)
    (.append sb "\n")
    (.toString sb)))

;; ---------------------------------------------------------------------------
;; Safe EDN Parsing & Run Discovery
;; ---------------------------------------------------------------------------

(defn read-results-edn
  "Safely read and parse a Jepsen `results.edn` file.

  Handles Jepsen/Knossos/Elle tagged literals via a default reader so valid
  results containing `#jepsen.history.Op{...}` or `#knossos...` records parse
  cleanly, while blank, truncated, non-map, or syntactically invalid EDN fails
  closed with `{:ok? false :code \"UNREADABLE_RESULTS_EDN\" ...}`."
  [^File f]
  (if-not (and f (.exists f) (.isFile f))
    {:ok? false
     :code "MISSING_RESULTS_EDN"
     :message (str "Missing results.edn at " (when f (.getPath f)))}
    (try
      (let [raw (slurp f)]
        (if (str/blank? raw)
          {:ok? false
           :code "UNREADABLE_RESULTS_EDN"
           :message (str "Empty results.edn file: " (.getPath f))}
          (let [parsed (edn/read-string
                        {:default (fn [tag val] {:edn-tag (str tag) :value val})}
                        raw)]
            (if (map? parsed)
              {:ok? true :data parsed}
              {:ok? false
               :code "UNREADABLE_RESULTS_EDN"
               :message (str "results.edn did not parse to a Clojure map: " (.getPath f))}))))
      (catch Throwable e
        {:ok? false
         :code "UNREADABLE_RESULTS_EDN"
         :message (str "Failed to parse results.edn (" (.getPath f) "): " (.getMessage e))}))))

(def ^:private known-topology-prefixes
  #{"1x1" "1x2" "1x4" "2x2" "2x4" "3x1" "3x2" "4x1" "4x2" "4x4" "4x8" "8x8" "12x4" "dual-3x2"})

(defn infer-workload-name
  "Infer the canonical workload name (e.g. `\"conditional-cas\"`) from parsed
  `results.edn` metadata or the enclosing Jepsen store directory name."
  [data ^File results-file]
  (let [explicit (or (:workload-name data)
                     (when (or (keyword? (:workload data)) (string? (:workload data)))
                       (:workload data))
                     (:test-name data)
                     (:name data))
        from-dir (when results-file
                   (let [parent (.getParentFile results-file)
                         parent-name (when parent (.getName parent))
                         gp (when parent (.getParentFile parent))
                         gp-name (when gp (.getName gp))
                         ;; Run directories are usually <store>/rustfs-<topo>-<workload>/<timestamp|latest>/results.edn
                         candidate (if (and parent-name
                                            (or (= "latest" parent-name)
                                                (re-matches #"(?:\d{8}T\d{6}|\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}).*" parent-name)))
                                     (or gp-name parent-name)
                                     parent-name)]
                     candidate))
        raw (cond
              (keyword? explicit) (name explicit)
              (and (string? explicit) (not (str/blank? explicit))) explicit
              (and (string? from-dir) (not (str/blank? from-dir))) from-dir
              :else "unknown")
        stripped (if (str/starts-with? raw "rustfs-")
                   (let [after-prefix (subs raw (count "rustfs-"))
                         matched-topo (first (filter #(str/starts-with? after-prefix (str % "-"))
                                                     (sort-by (comp - count) known-topology-prefixes)))]
                     (if matched-topo
                       (subs after-prefix (inc (count matched-topo)))
                       after-prefix))
                   raw)]
    stripped))

(defn- canonical-path
  [^File f]
  (try (.getCanonicalPath f) (catch Throwable _ (.getAbsolutePath f))))

(defn- timestamp-dir?
  [^File d]
  (and (.isDirectory d)
       (not= "latest" (.getName d))
       (boolean (re-matches #"(?:\d{8}T\d{6}|\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}).*" (.getName d)))))

(defn- resolve-workload-dir
  "Given a directory representing a single workload (e.g. `store/rustfs-4x4-register`),
  resolve the target `results.edn` File (preferring `latest/results.edn`, else the
  lexicographically newest timestamped subdirectory's `results.edn`)."
  [^File dir]
  (let [direct (io/file dir "results.edn")
        latest (io/file dir "latest")]
    (cond
      (.isFile direct)
      {:run-dir dir :results-file direct}

      (.isDirectory latest)
      {:run-dir latest :results-file (io/file latest "results.edn")}

      :else
      (let [ts-dirs (->> (.listFiles dir)
                         (filter timestamp-dir?)
                         (sort-by #(.getName ^File %))
                         vec)]
        (if-let [newest (last ts-dirs)]
          {:run-dir newest :results-file (io/file newest "results.edn")}
          {:run-dir dir :results-file direct})))))

(defn- workload-run-dir?
  "True when `sub` inside a `store/` root is an actual Jepsen workload directory
  (containing `results.edn`, a `latest/` dir, or timestamped run subdirectories),
  ignoring auxiliary non-run directories such as `current`, `logs`, or `.tmp`."
  [^File sub]
  (and (.isDirectory sub)
       (not (#{"latest" "current"} (.getName sub)))
       (not (str/starts-with? (.getName sub) "."))
       (not (timestamp-dir? sub))
       (or (.isFile (io/file sub "results.edn"))
           (.isDirectory (io/file sub "latest"))
           (boolean (some timestamp-dir? (or (seq (.listFiles sub)) []))))))

(defn discover-run-inputs
  "Discover all Jepsen run targets from a sequence of input paths (each may be
  a `results.edn` file, a single run directory, a workload directory, or a
  top-level `store/` directory containing multiple `rustfs-*` workload dirs).

  When scanning a `store/` root, ignores auxiliary non-run subdirectories (such
  as `current`, `logs/`, or dotfiles) while deduplicating by canonical path.
  Explicitly provided non-existent or empty run paths are preserved so the
  evaluator fails closed on missing evidence."
  [input-paths]
  (let [seen (atom #{})
        add-entry (fn [acc {:keys [results-file] :as entry}]
                    (let [cp (canonical-path results-file)]
                      (if (contains? @seen cp)
                        acc
                        (do
                          (swap! seen conj cp)
                          (conj acc entry)))))]
    (reduce
     (fn [acc raw-path]
       (let [f (io/file raw-path)]
         (cond
           (not (.exists f))
           (add-entry acc {:run-dir f :results-file (io/file f "results.edn") :input-path raw-path :missing-input? true})

           (.isFile f)
           (add-entry acc {:run-dir (.getParentFile f) :results-file f :input-path raw-path})

           (.isDirectory f)
           (let [direct-res (io/file f "results.edn")
                 latest-dir (io/file f "latest")
                 children (sort-by #(.getName ^File %) (or (seq (.listFiles f)) []))
                 ts-children (filter timestamp-dir? children)
                 run-subdirs (filterv workload-run-dir? children)
                 store-root? (and (not (.isFile direct-res))
                                  (not (.isDirectory latest-dir))
                                  (empty? ts-children)
                                  (seq run-subdirs))]
             (if store-root?
               (reduce (fn [acc' sub]
                         (add-entry acc' (assoc (resolve-workload-dir sub) :input-path (.getPath ^File sub))))
                       acc
                       run-subdirs)
               (add-entry acc (assoc (resolve-workload-dir f) :input-path raw-path))))

           :else
           acc)))
     []
     input-paths)))

;; ---------------------------------------------------------------------------
;; Sub-Checker Inspection & Fail-Closed Evaluation
;; ---------------------------------------------------------------------------

(defn- collect-subchecker-issues
  "Walk nested checker maps inside `results` collecting any sub-checker whose
  `:valid?` is `false` or `:unknown` (or non-true). Ignores top-level `:valid?`."
  [results]
  (let [issues (atom [])]
    (letfn [(walk [path node]
              (when (map? node)
                (when (and (seq path) (contains? node :valid?))
                  (let [v (:valid? node)]
                    (cond
                      (false? v)
                      (swap! issues conj
                             {:path (str/join "." (map name path))
                              :valid? false
                              :cause (:cause node)
                              :reason (:reason node)
                              :error-count (when (sequential? (:errors node)) (count (:errors node)))
                              :sample-error (when (sequential? (:errors node)) (first (:errors node)))})

                      (not (true? v))
                      (swap! issues conj
                             {:path (str/join "." (map name path))
                              :valid? v
                              :cause (:cause node)
                              :reason (:reason node)}))))
                (doseq [[k child] node
                        :when (and (keyword? k) (map? child)
                                   (not (#{:by-f :keys :perf} k)))]
                  (walk (conj path k) child))
                ;; Also inspect Knossos per-key map under `:keys`
                (when (map? (:keys node))
                  (doseq [[k child] (:keys node)
                          :when (and (map? child) (contains? child :valid?) (not (true? (:valid? child))))]
                    (swap! issues conj
                           {:path (str/join "." (concat (map name path) ["keys" (str k)]))
                            :valid? (:valid? child)
                            :cause (:cause child)
                            :reason (:reason child)})))))]
      (walk [] results))
    @issues))

(defn- stats-op-counts
  "Extract `{:total-count n :ok-count m :present? bool}` from `results`'s `:stats`."
  [results]
  (if-let [stats (:stats results)]
    (if (map? stats)
      (let [all-map (if (map? (:all stats)) (:all stats) stats)
            cnt (or (:count all-map) (:count stats))
            ok (or (:ok-count all-map) (:ok-count stats))]
        {:present? true
         :total-count (when (number? cnt) (long cnt))
         :ok-count (when (number? ok) (long ok))})
      {:present? false})
    {:present? false}))

(defn- history-file-empty?
  "Return true if a sibling `history.edn` exists and contains zero operations."
  [^File run-dir]
  (when (and run-dir (.isDirectory run-dir))
    (let [hf (io/file run-dir "history.edn")]
      (when (.isFile hf)
        (try
          (let [content (str/trim (slurp hf))]
            (or (str/blank? content) (= "[]" content) (= "()" content)))
          (catch Throwable _ false))))))

(defn- detect-knossos-outcome
  "Return `nil` (not a Knossos check), `true` (Knossos passed), or `false`
  (Knossos failed or inconclusive)."
  [workload-name results]
  (let [wl (:workload results)
        lin (or (when (map? wl) (:linearizable wl))
                (:linearizable results))
        has-linear-analyzer? (and (map? lin)
                                  (map? (:keys lin))
                                  (some #(#{:linear :wgl} (:analyzer %)) (vals (:keys lin))))
        knossos-workload? (or (some? lin)
                              has-linear-analyzer?
                              (= "register" workload-name)
                              (= "degraded-put-register" workload-name))]
    (when knossos-workload?
      (if (map? lin)
        (true? (:valid? lin))
        (true? (:valid? results))))))

(defn- detect-elle-outcome
  "Return `nil` (not an Elle check), `true` (Elle passed), or `false`
  (Elle failed or inconclusive)."
  [workload-name results]
  (let [wl (:workload results)
        elle (or (when (map? wl) (:elle wl))
                 (:elle results))
        elle-workload? (or (some? elle)
                           (= "append" workload-name))]
    (when elle-workload?
      (if (map? elle)
        (true? (:valid? elle))
        (true? (:valid? results))))))

(defn- detect-clock-faults
  "Detect whether independent-VM `:clock` or `:clock-jump` nemeses executed
  cleanly in this run (via `results.edn` metadata or sibling `history.edn`)."
  [results ^File run-dir]
  (let [nem-ex-ok? (not= :unknown (get-in results [:nemesis-exceptions :valid?]))
        faults-set (set (map #(if (keyword? %) % (keyword (str %)))
                             (or (:faults results) [])))
        perf-nemeses (get-in results [:perf :nemeses])
        perf-has-clock? (boolean
                         (and (coll? perf-nemeses)
                              (some #(and (map? %)
                                          (contains? #{"clock" "clock-jump"} (str (:name %))))
                                    perf-nemeses)))
        history-has-clock? (when (and run-dir (.isDirectory run-dir))
                             (let [hf (io/file run-dir "history.edn")]
                               (when (.isFile hf)
                                 (try
                                   (let [txt (slurp hf)]
                                     (boolean (re-find #":f\s+:(?:bump|strobe|jump-clock|clock)\b" txt)))
                                   (catch Throwable _ false)))))]
    (boolean
     (and nem-ex-ok?
          (or (contains? faults-set :clock)
              (contains? faults-set :clock-jump)
              perf-has-clock?
              history-has-clock?)))))

(defn- collect-evidence-refs
  [^File run-dir ^File results-file]
  (let [candidates (cond-> []
                     (and results-file (.isFile results-file)) (conj (.getPath results-file))
                     (and run-dir (.isFile (io/file run-dir "timeline.html"))) (conj (.getPath (io/file run-dir "timeline.html")))
                     (and run-dir (.isFile (io/file run-dir "history.edn"))) (conj (.getPath (io/file run-dir "history.edn"))))]
    (if (seq candidates)
      candidates
      (when results-file [(.getPath results-file)]))))

(defn evaluate-run
  "Evaluate one Jepsen run entry `{:run-dir :results-file :input-path}` in
  strict fail-closed mode.

  Returns a map describing status (`\"PASS\"`, `\"FAIL\"`, or `\"INCONCLUSIVE\"`),
  inferred `:workload`, `:knossos-outcome`, `:elle-outcome`, `:clock-faults?`,
  `:failures`, and `:evidence-refs`."
  [{:keys [run-dir results-file input-path missing-input?]}]
  (let [path-str (if results-file (.getPath ^File results-file) (str input-path))
        inferred-from-path (infer-workload-name {} results-file)
        inferred-knossos-fail (when (#{"register" "degraded-put-register"} inferred-from-path) false)
        inferred-elle-fail (when (= "append" inferred-from-path) false)
        refs (vec (remove nil? (collect-evidence-refs run-dir results-file)))]
    (if missing-input?
      {:status "FAIL"
       :workload inferred-from-path
       :knossos-outcome inferred-knossos-fail
       :elle-outcome inferred-elle-fail
       :clock-faults? false
       :evidence-refs refs
       :failures [{"workload" inferred-from-path
                   "code" "MISSING_RESULTS_EDN"
                   "severity" "FAIL"
                   "message" (str "Input path does not exist: " input-path)
                   "path" path-str}]}
      (let [parsed (read-results-edn results-file)]
        (if-not (:ok? parsed)
          {:status "FAIL"
           :workload inferred-from-path
           :knossos-outcome inferred-knossos-fail
           :elle-outcome inferred-elle-fail
           :clock-faults? false
           :evidence-refs refs
           :failures [{"workload" inferred-from-path
                       "code" (:code parsed)
                       "severity" "FAIL"
                       "message" (:message parsed)
                       "path" path-str}]}
          (let [data (:data parsed)
                workload (infer-workload-name data results-file)
                valid-val (:valid? data)
                stats-info (stats-op-counts data)
                sub-issues (collect-subchecker-issues data)
                hard-sub-issues (filterv #(false? (:valid? %)) sub-issues)
                unknown-sub-issues (filterv #(not (false? (:valid? %))) sub-issues)
                ;; Fail closed whenever :stats is missing or reports zero/non-positive counts.
                missing-or-empty-stats? (or (not (:present? stats-info))
                                            (nil? (:total-count stats-info))
                                            (<= (:total-count stats-info) 0)
                                            (nil? (:ok-count stats-info))
                                            (<= (:ok-count stats-info) 0))
                empty-history? (or (true? (history-file-empty? run-dir))
                                   missing-or-empty-stats?)
                knossos-out (detect-knossos-outcome workload data)
                elle-out (detect-elle-outcome workload data)
                clock? (detect-clock-faults data run-dir)
                failures
                (cond-> []
                  (not (contains? data :valid?))
                  (conj {"workload" workload
                         "code" "MISSING_VALID_FIELD"
                         "severity" "FAIL"
                         "message" "results.edn is missing top-level :valid? key"
                         "path" path-str})

                  empty-history?
                  (conj {"workload" workload
                         "code" "EMPTY_OR_VACUOUS_HISTORY"
                         "severity" "FAIL"
                         "message" (if (:present? stats-info)
                                     (str "Run produced an empty or vacuous history (count="
                                          (:total-count stats-info) ", ok-count=" (:ok-count stats-info) ")")
                                     "results.edn is missing required :stats operation counts (fail-closed anti-vacuous guard)")
                         "path" path-str})

                  (or (false? valid-val) (seq hard-sub-issues))
                  (conj {"workload" workload
                         "code" "CHECKER_FAILED"
                         "severity" "FAIL"
                         "message" (str "Jepsen consistency/safety checker failed for workload " workload
                                        (when (seq hard-sub-issues)
                                          (str " (" (str/join ", " (map :path hard-sub-issues)) ")")))
                         "path" path-str
                         "details" (mapv (fn [iss]
                                           (cond-> {"checker" (:path iss)
                                                    "valid" (:valid? iss)}
                                             (:cause iss) (assoc "cause" (str (:cause iss)))
                                             (:reason iss) (assoc "reason" (str (:reason iss)))
                                             (:error-count iss) (assoc "error_count" (:error-count iss))
                                             (:sample-error iss) (assoc "sample_error" (pr-str (:sample-error iss)))))
                                         hard-sub-issues)})

                  (and (not (false? valid-val))
                       (empty? hard-sub-issues)
                       (or (= :unknown valid-val)
                           (and (contains? data :valid?) (not (true? valid-val)))
                           (seq unknown-sub-issues)))
                  (conj {"workload" workload
                         "code" "CHECKER_INCONCLUSIVE"
                         "severity" "INCONCLUSIVE"
                         "message" (str "Jepsen checker returned :unknown / inconclusive for workload " workload
                                        (when (seq unknown-sub-issues)
                                          (str " (" (str/join ", " (map :path unknown-sub-issues)) ")")))
                         "path" path-str
                         "details" (mapv (fn [iss]
                                           (cond-> {"checker" (:path iss)
                                                    "valid" (str (:valid? iss))}
                                             (:cause iss) (assoc "cause" (str (:cause iss)))
                                             (:reason iss) (assoc "reason" (str (:reason iss)))))
                                         unknown-sub-issues)}))
                has-fail? (boolean (some #(= "FAIL" (get % "severity")) failures))
                has-inconclusive? (boolean (some #(= "INCONCLUSIVE" (get % "severity")) failures))
                status (cond
                         has-fail? "FAIL"
                         has-inconclusive? "INCONCLUSIVE"
                         (true? valid-val) "PASS"
                         :else "FAIL")]
            {:status status
             :workload workload
             :knossos-outcome (if (and (some? knossos-out) (not= "PASS" status)) false knossos-out)
             :elle-outcome (if (and (some? elle-out) (not= "PASS" status)) false elle-out)
             :clock-faults? clock?
             :evidence-refs refs
             :failures failures}))))))

;; ---------------------------------------------------------------------------
;; Verdict Aggregation (Exact Shared Gate 3 JSON Contract)
;; ---------------------------------------------------------------------------

(defn- parse-failed-workload-spec
  "Parse a `--failed-workload` spec (`\"workload:exit-code\"`, `\"workload\"`, or map)."
  [spec]
  (cond
    (map? spec)
    (let [w (some-> (or (:workload spec) (get spec "workload")) name str/trim)]
      (when-not (str/blank? w)
        {:workload w
         :exit-code (or (:exit-code spec) (get spec "exit_code") "nonzero")
         :reason (or (:reason spec) (get spec "reason"))}))

    (string? spec)
    (let [trimmed (str/trim spec)]
      (when-not (str/blank? trimmed)
        (let [[w code] (str/split trimmed #":" 2)]
          (when-not (str/blank? (str/trim w))
            {:workload (str/trim w)
             :exit-code (if (and code (not (str/blank? code))) (str/trim code) "nonzero")}))))

    (keyword? spec)
    {:workload (name spec) :exit-code "nonzero"}

    :else nil))

(defn build-cert-verdict
  "Evaluate all discovered Jepsen runs from `inputs` and assemble the exact
  Gate 3 certification verdict map (`schema_version: 1`) matching
  `rustfs/auto-testing/scripts/release_gate/cert_gate.py`.

  Options:
    - `:inputs`                      seq of `results.edn` files, run dirs, or store roots
    - `:expected-workloads`          optional seq/set of workload names that MUST be present
    - `:failed-workloads`            optional seq of runner-level workload failures (`\"wl:rc\"` or map)
    - `:version`                     optional candidate version string (or nil)
    - `:source-sha`                  optional candidate git commit SHA (or nil)
    - `:package-sha256`              optional candidate binary/package SHA-256 (or nil)
    - `:independent-vm-clock-faults` optional explicit boolean override (else auto-detected)
    - `:generated-at-utc`            optional ISO-8601 UTC timestamp string (defaults to now)"
  [{:keys [inputs expected-workloads failed-workloads version source-sha package-sha256
           independent-vm-clock-faults generated-at-utc]}]
  (let [discovered (discover-run-inputs (or inputs []))
        raw-evaluations (mapv evaluate-run discovered)
        parsed-runner-failures (vec (keep parse-failed-workload-spec (or failed-workloads [])))
        runner-failed-set (set (map :workload parsed-runner-failures))
        ;; Demote any evaluation whose runner process failed (e.g. post-write crash/teardown failure)
        evaluations (mapv (fn [{:keys [workload status knossos-outcome elle-outcome] :as ev}]
                            (if (contains? runner-failed-set workload)
                              (assoc ev
                                     :status "FAIL"
                                     :knossos-outcome (when (some? knossos-outcome) false)
                                     :elle-outcome (when (some? elle-outcome) false))
                              ev))
                          raw-evaluations)
        executed-set (set (keep (fn [{:keys [workload failures]}]
                                  (when-not (some #(= "MISSING_RESULTS_EDN" (get % "code")) failures)
                                    workload))
                                evaluations))
        runner-failure-entries (mapv (fn [{:keys [workload exit-code reason]}]
                                       (cond-> {"workload" workload
                                                "code" "WORKLOAD_EXECUTION_FAILED"
                                                "severity" "FAIL"
                                                "message" (str "Workload '" workload "' runner failed (exit=" exit-code ")"
                                                               (when reason (str ": " reason)))
                                                "path" nil
                                                "exit_code" exit-code}
                                         reason (assoc "reason" reason)))
                                     parsed-runner-failures)
        expected-names (->> (or expected-workloads [])
                            (map #(if (keyword? %) (name %) (str/trim (str %))))
                            (remove str/blank?)
                            distinct
                            vec)
        missing-expected (vec (remove #(or (contains? executed-set %)
                                           (contains? runner-failed-set %))
                                      expected-names))
        missing-failures (mapv (fn [w]
                                 {"workload" w
                                  "code" "MISSING_EXPECTED_WORKLOAD"
                                  "severity" "FAIL"
                                  "message" (str "Expected workload '" w "' was not executed or has no results.edn")
                                  "path" nil})
                               missing-expected)
        no-runs-failures (when (and (empty? evaluations)
                                    (empty? missing-failures)
                                    (empty? runner-failure-entries))
                           [{"workload" nil
                             "code" "NO_RUNS_FOUND"
                             "severity" "FAIL"
                             "message" "No Jepsen run directories or results.edn files were found in inputs"
                             "path" nil}])
        all-failures (vec (concat (mapcat :failures evaluations)
                                  runner-failure-entries
                                  missing-failures
                                  no-runs-failures))
        ;; Runner-failed workloads that never produced an evaluation still count as failed checks.
        extra-runner-failed (count (remove (set (map :workload evaluations)) runner-failed-set))
        passed-cnt (count (filter #(= "PASS" (:status %)) evaluations))
        failed-run-cnt (count (filter #(not= "PASS" (:status %)) evaluations))
        total-checks (+ (count evaluations) extra-runner-failed (count missing-expected))
        failed-total (+ failed-run-cnt extra-runner-failed (count missing-expected))
        has-hard-fail? (boolean (or (empty? evaluations)
                                    (seq missing-expected)
                                    (seq runner-failure-entries)
                                    (some #(= "FAIL" (:status %)) evaluations)
                                    (some #(= "FAIL" (get % "severity")) all-failures)))
        has-inconclusive? (boolean (or (some #(= "INCONCLUSIVE" (:status %)) evaluations)
                                       (some #(= "INCONCLUSIVE" (get % "severity")) all-failures)))
        overall-status (cond
                         has-hard-fail? "FAIL"
                         has-inconclusive? "INCONCLUSIVE"
                         (pos? passed-cnt) "PASS"
                         :else "FAIL")
        missing-set (set missing-expected)
        knossos-outcomes (keep :knossos-outcome evaluations)
        elle-outcomes (keep :elle-outcome evaluations)
        knossos-missing-or-failed? (or (contains? missing-set "register")
                                       (contains? missing-set "degraded-put-register")
                                       (contains? runner-failed-set "register")
                                       (contains? runner-failed-set "degraded-put-register"))
        elle-missing-or-failed? (or (contains? missing-set "append")
                                    (contains? runner-failed-set "append"))
        ;; Only report true when at least one matching workload actually executed and passed;
        ;; return nil (JSON null) when no matching workload ran or was expected.
        knossos-valid? (cond
                         knossos-missing-or-failed? false
                         (empty? knossos-outcomes) nil
                         (every? true? knossos-outcomes) true
                         :else false)
        elle-valid? (cond
                      elle-missing-or-failed? false
                      (empty? elle-outcomes) nil
                      (every? true? elle-outcomes) true
                      :else false)
        clock-faults? (if (some? independent-vm-clock-faults)
                        (boolean independent-vm-clock-faults)
                        (boolean (some :clock-faults? evaluations)))
        workloads-executed (vec (sort executed-set))
        evidence-refs (vec (distinct (mapcat :evidence-refs evaluations)))
        ts (or generated-at-utc
               (.format DateTimeFormatter/ISO_INSTANT (Instant/now)))]
    (array-map
     "schema_version" schema-version
     "gate_id" gate-id
     "producer" producer
     "status" overall-status
     "generated_at_utc" ts
     "candidate" (array-map
                  "version" (when-not (str/blank? version) version)
                  "source_sha" (when-not (str/blank? source-sha) source-sha)
                  "package_sha256" (when-not (str/blank? package-sha256) package-sha256))
     "summary" (array-map
                "total_checks" total-checks
                "passed" passed-cnt
                "failed" failed-total
                "skipped" 0)
     "metrics" (array-map
                "workloads_executed" workloads-executed
                "knossos_valid" knossos-valid?
                "elle_valid" elle-valid?
                "independent_vm_clock_faults" clock-faults?)
     "failures" all-failures
     "evidence_refs" evidence-refs)))

(defn export-cert-verdict!
  "Build the Gate 3 certification verdict map and serialize it to JSON.
  Writes to `output-path` when provided (and not `\"-\"`), returning
  `{:verdict map :json string :output-path string}`."
  [{:keys [output-path] :as opts}]
  (let [verdict (build-cert-verdict opts)
        json-str (to-json verdict)]
    (when (and (string? output-path) (not (str/blank? output-path)) (not= "-" output-path))
      (let [out-file (io/file output-path)]
        (when-let [parent (.getParentFile out-file)]
          (.mkdirs parent))
        (spit out-file json-str)))
    {:verdict verdict
     :json json-str
     :output-path output-path}))

;; ---------------------------------------------------------------------------
;; CLI Options & `jepsen.cli` Subcommand Integration
;; ---------------------------------------------------------------------------

(defn- parse-csv-strings
  [s]
  (if (or (nil? s) (str/blank? s))
    []
    (->> (str/split s #",")
         (map str/trim)
         (remove str/blank?)
         vec)))

(def cli-opt-spec
  [["-i" "--input PATH" "Jepsen results.edn file, run directory, or store root (repeatable)."
    :default []
    :assoc-fn (fn [m k v] (update m k conj v))]
   ["-o" "--output PATH" "Destination path for jepsen-cert-verdict.json (stdout if omitted or '-')."
    :default "-"]
   [nil "--expected-workloads LIST" "Comma-separated list of workload names required for PASS."
    :default []
    :parse-fn parse-csv-strings]
   [nil "--failed-workload SPEC" "Record a runner-level workload failure as WORKLOAD[:EXIT_CODE] so verdict always fails closed (repeatable)."
    :default []
    :assoc-fn (fn [m k v] (update m k conj v))]
   [nil "--version VER" "Candidate RustFS release version."
    :default nil]
   [nil "--source-sha SHA" "Candidate RustFS Git commit SHA."
    :default nil]
   [nil "--package-sha256 SHA256" "Candidate RustFS binary/package SHA-256 digest."
    :default nil]
   [nil "--[no-]independent-vm-clock-faults" "Explicitly set independent_vm_clock_faults to true or false (auto-detected if omitted)."
    :default nil]
   [nil "--strict-exit" "Exit 1 on FAIL and 2 on INCONCLUSIVE after writing verdict JSON."
    :default false]
   ["-h" "--help" "Print cert-verdict usage and exit."
    :default false]])

(defn run-cli!
  "Execute the `cert-verdict` CLI logic. Returns integer exit code."
  [options arguments]
  (let [inputs (vec (concat (:input options) arguments))
        {:keys [verdict json output-path]}
        (export-cert-verdict!
         {:inputs inputs
          :output-path (:output options)
          :expected-workloads (:expected-workloads options)
          :failed-workloads (:failed-workload options)
          :version (:version options)
          :source-sha (:source-sha options)
          :package-sha256 (:package-sha256 options)
          :independent-vm-clock-faults (:independent-vm-clock-faults options)})
        status (get verdict "status")]
    (when (or (nil? output-path) (= "-" output-path))
      (print json)
      (flush))
    (if (:strict-exit options)
      (case status
        "PASS" 0
        "INCONCLUSIVE" 2
        1)
      0)))

(defn cert-verdict-cmd
  "Return a `jepsen.cli/run!` subcommand map for `lein run cert-verdict ...`."
  []
  {"cert-verdict"
   {:opt-spec cli-opt-spec
    :opt-fn (fn [parsed] parsed)
    :usage (str "Usage: lein run cert-verdict [OPTIONS] [INPUT_PATH ...]\n\n"
                "Export a standardized Gate 3 certification verdict JSON (schema_version: 1)\n"
                "from Jepsen results.edn files, run directories, or a store/ root.\n")
    :run (fn [{:keys [options arguments]}]
           (let [code (run-cli! options arguments)]
             (when-not (zero? code)
               (System/exit code))))}})

(defn -main
  [& args]
  (let [{:keys [options arguments errors summary]} (tools-cli/parse-opts args cli-opt-spec)]
    (cond
      (:help options)
      (do
        (println "Usage: lein run -m rustfs.jepsen.cert-verdict [OPTIONS] [INPUT_PATH ...]")
        (println)
        (println summary)
        (System/exit 0))

      (seq errors)
      (do
        (binding [*out* *err*]
          (doseq [e errors] (println e))
          (println)
          (println summary))
        (System/exit 2))

      :else
      (System/exit (run-cli! options arguments)))))
