(ns rustfs.jepsen.expansion
  "Release gate for the expansion regressions tracked in rustfs/backlog#3412.

  Enforces the RustFS pool expansion product contract:
    - Strict uniform stripe width W and effective EC parity M across all pools
    - Positive 1x1 + 1x1 expansion, multi-set variable-shape same-width pools
      (1x4 + 2x2, 4x4 [1x16] + 4x8 [2x16]), and 4x2 / 4x4 / 4x8 topologies
    - Negative rejection of mixed stripe widths (2x4 + 1x4, 1x1 + 1x4),
      parity-capacity violations, and per-node EC / stripe-width config drift
      even when all nodes share identical RUSTFS_VOLUMES
    - Both file-staged (:append) and direct API volumesSpec (:direct-append)
      hot expansion with pre-restart on-disk config persistence verification
    - Node-by-node rolling restart + simultaneous full restart booting solely
      from RUSTFS_CONFIG_FILE on each node
    - Cross-node cutover canaries across coordinator, retained peers, and
      joining nodes
    - Expansion-window fault injection (peer commit drop/partition, read-only
      config write failure, lost-response retry idempotency)
    - Rebalance (start/status/409 conflicts) and decommission safety checks."
  (:require [clojure.edn :as edn]
            [clojure.set :as set]
            [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.util :as util]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def profiles
  {:1x1 {:width 1 :parity 0 :nodes 1 :drives-per-node 1 :set-count 1}
   :1x2 {:width 2 :parity 1 :nodes 1 :drives-per-node 2 :set-count 1}
   :1x4 {:width 4 :parity 2 :nodes 1 :drives-per-node 4 :set-count 1}
   :2x2 {:width 4 :parity 2 :nodes 2 :drives-per-node 2 :set-count 1}
   :2x4 {:width 8 :parity 4 :nodes 2 :drives-per-node 4 :set-count 1}
   :3x2 {:width 6 :parity 3 :nodes 3 :drives-per-node 2 :set-count 1}
   :4x2 {:width 8 :parity 4 :nodes 4 :drives-per-node 2 :set-count 1}
   :4x4 {:width 16 :parity 4 :nodes 4 :drives-per-node 4 :set-count 1}
   :4x8 {:width 16 :parity 4 :nodes 4 :drives-per-node 8 :set-count 2}
   :8x8 {:width 16 :parity 4 :nodes 8 :drives-per-node 8 :set-count 4}
   :12x4 {:width 16 :parity 4 :nodes 12 :drives-per-node 4 :set-count 3}})

;; Pinned admission-policy revision. Hot and cold evidence must record the same value.
(def admission-policy-commit "7aac2a2c5b7c882e68c1ce017d8256be2feea27f")

(def startup-scenarios
  {:startup-1x2 :1x4
   :startup-1x3 :1x4
   :startup-2x1 :2x2
   :startup-3x1 :3x2
   :startup-low-parity :3x2
   :startup-zero-parity :3x2})

(def multi-shape-scenarios
  "Positive variable-shape same-width multi-pool scenarios."
  {:shape-1x4-2x2 {:baseline :1x4 :joining :2x2}
   :multiset-4x4-4x8 {:baseline :4x4 :joining :4x8}})

(def multi-stage-scenarios
  "Positive heterogeneous multi-stage expansion scenarios (3+ pools with uniform
  stripe width W and effective EC parity M; regression coverage for Bug #16)."
  {:heterogeneous-3pool-4x4-8x8-12x4 {:pools [:4x4 :8x8 :12x4]}})

(def negative-scenario-specs
  "Negative scenarios expecting strict policy rejection in both hot and cold modes."
  {:mixed-width {:baseline :2x4 :joining :1x4}
   :snsd-mixed-width {:baseline :1x1 :joining :1x4}
   :parity-capacity {:baseline :2x4 :joining :1x4}
   :parity-drift {:baseline :3x2 :joining :3x2}
   :retained-ec-drift {:baseline :3x2 :joining :3x2}
   :stripe-width-drift {:baseline :2x4 :joining :2x4}})

(def fault-scenarios
  "Hot expansion-window fault injection scenarios."
  #{:fault-peer-commit-drop
    :fault-config-write-ro
    :fault-retry-idempotency})

(def ^:private append-topologies
  (set (keys profiles)))

(def ^:private fault-peer-topologies
  #{:2x2 :2x4 :3x2 :4x2 :4x4 :4x8 :8x8 :12x4})

(def ^:private fault-general-topologies
  #{:1x2 :1x4 :2x2 :2x4 :3x2 :4x2 :4x4 :4x8 :8x8 :12x4})

(def scenarios
  (-> #{}
      (into [:append :direct-append])
      (into (keys multi-shape-scenarios))
      (into (keys multi-stage-scenarios))
      (into (keys negative-scenario-specs))
      (into fault-scenarios)
      (into (keys startup-scenarios))))

(defn negative-scenario? [scenario]
  (boolean (contains? negative-scenario-specs scenario)))

(defn fault-scenario? [scenario]
  (boolean (contains? fault-scenarios scenario)))

(defn drift-scenario? [scenario]
  (boolean (#{:parity-drift :retained-ec-drift :stripe-width-drift} scenario)))

(defn positive-append-scenario? [scenario]
  (not (or (negative-scenario? scenario) (contains? startup-scenarios scenario))))

(defn scenario-joining-topology
  "Return the topology of Pool 1 (the joining pool) for `topology` and `scenario`."
  [topology scenario]
  (or (second (get-in multi-stage-scenarios [scenario :pools]))
      (get-in multi-shape-scenarios [scenario :joining])
      (get-in negative-scenario-specs [scenario :joining])
      topology))

(defn scenario-pool-topologies
  "Return the ordered vector of pool topologies for `topology` and `scenario`
  (e.g. `[:4x4 :8x8 :12x4]` for `:heterogeneous-3pool-4x4-8x8-12x4`)."
  [topology scenario]
  (when-not (profiles topology)
    (throw (ex-info "Unsupported expansion-gate topology." {:topology topology})))
  (cond
    (contains? startup-scenarios scenario) [topology]
    (contains? multi-stage-scenarios scenario) (vec (get-in multi-stage-scenarios [scenario :pools]))
    :else [topology (scenario-joining-topology topology scenario)]))

(defn scenario-pool-count
  "Expected `--pools` count for `scenario` (3 for heterogeneous 3-pool scenarios,
  2 for standard 2-pool expansion-gate scenarios)."
  [scenario]
  (if-let [pool-topos (get-in multi-stage-scenarios [scenario :pools])]
    (count pool-topos)
    2))

(defn geometry-tuples
  "Extract canonical `[[set-count width parity] ...]` tuples from a pool
  geometry vector (e.g. `[[1 16 4] [4 16 4] [3 16 4]]` for `4x4 + 8x8 + 12x4`)."
  [geometry]
  (mapv (fn [{:keys [set-count width parity] :or {set-count 1}}]
          [set-count width parity])
        geometry))

(defn required-nodes
  "Exact total number of cluster nodes required for `topology` and `scenario`."
  [topology scenario]
  (reduce + 0 (map #(:nodes (profiles %)) (scenario-pool-topologies topology scenario))))

(defn node-drives-map
  "Map each node name in `nodes` to the number of data drives it needs for
  `topology` and `scenario` (supporting variable-shape 2-pool and heterogeneous
  3-pool plans such as 4x4+4x8, 1x4+2x2, and 4x4+8x8+12x4)."
  [nodes topology scenario]
  (let [pool-topos (scenario-pool-topologies topology scenario)
        drives-seq (mapcat (fn [t]
                             (let [{:keys [nodes drives-per-node]} (profiles t)]
                               (repeat nodes drives-per-node)))
                           pool-topos)]
    (zipmap (map topo/node-name nodes) drives-seq)))

(defn scenario-supported? [topology mode scenario]
  (cond
    (= :append scenario)
    (and (contains? append-topologies topology) (contains? #{:hot :cold} mode))

    (= :direct-append scenario)
    (and (contains? append-topologies topology) (= :hot mode))

    (contains? multi-shape-scenarios scenario)
    (and (= topology (get-in multi-shape-scenarios [scenario :baseline]))
         (contains? #{:hot :cold} mode))

    (contains? multi-stage-scenarios scenario)
    (and (= topology (first (get-in multi-stage-scenarios [scenario :pools])))
         (contains? #{:hot :cold} mode))

    (contains? negative-scenario-specs scenario)
    (and (= topology (get-in negative-scenario-specs [scenario :baseline]))
         (contains? #{:hot :cold} mode))

    (contains? startup-scenarios scenario)
    (and (= topology (startup-scenarios scenario)) (= :cold mode))

    (= :fault-peer-commit-drop scenario)
    (and (contains? fault-peer-topologies topology) (= :hot mode))

    (contains? #{:fault-config-write-ro :fault-retry-idempotency} scenario)
    (and (contains? fault-general-topologies topology) (= :hot mode))

    :else false))

(defn policy
  "Fixture environment override. Otherwise exercise CLI topology and RustFS STANDARD parity."
  [topology scenario]
  (when-not (profiles topology)
    (throw (ex-info "Unsupported expansion-gate topology." {:topology topology})))
  (case scenario
    :mixed-width {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
    :parity-capacity {:RUSTFS_STORAGE_CLASS_STANDARD "EC:4"}
    :retained-ec-drift {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"}
    :stripe-width-drift {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"}
    :startup-low-parity {:RUSTFS_STORAGE_CLASS_STANDARD "EC:1"}
    :startup-zero-parity {:RUSTFS_STORAGE_CLASS_STANDARD "EC:0"}
    {}))

(defn node-loss-expectation [{:keys [width parity nodes]}]
  (let [data (- width parity)
        write-quorum (+ data (if (= data parity) 1 0))
        ;; Ceiling division captures worst-case shards per node in an erasure set
        ;; (e.g. 16-drive set across 12 nodes => max 2 shards on one node).
        per-node (max 1 (quot (+ width nodes -1) nodes))
        remaining (- width per-node)]
    {:remaining remaining :read-quorum data :write-quorum write-quorum
     :read-available? (>= remaining data) :write-available? (>= remaining write-quorum)}))

(defn- directed-quorum? [test]
  (and (#{:append :direct-append} (:expansion-scenario test))
       (#{:2x2 :3x2 :4x2 :4x4 :4x8} (:topology test))))

(defn- require! [condition message evidence]
  (when-not condition (throw (ex-info message evidence))))

(defn- json-escape [s]
  (-> (str s)
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")))

(defn direct-volumes-payload
  "Build JSON request body carrying an inline `volumesSpec` for direct API submission."
  ([mode volumes-spec]
   (str "{\"mode\":\"" (json-escape mode) "\",\"volumesSpec\":\"" (json-escape volumes-spec) "\"}"))
  ([mode volumes-spec apply?]
   (str "{\"apply\":" (boolean apply?)
        ",\"mode\":\"" (json-escape mode)
        "\",\"volumesSpec\":\"" (json-escape volumes-spec) "\"}")))

(defn- node-endpoint [test node]
  (topo/endpoint-url node (:s3-port test) test))

(defn- admin-options [test http node]
  (merge (select-keys test [:access-key :secret-key :tls-ca-cert :ca-cert-pem :trust-system-cas?])
         {:http http :endpoint (node-endpoint test node)
          :pool-endpoints (mapv #(node-endpoint test %) (:nodes test))
          :observation-route (admin/observation-route test) :timeout-ms 20000}))

(defn- request! [test http node route & [body]]
  (admin/admin-request!
   (merge (select-keys test [:access-key :secret-key])
          {:http http :endpoint (node-endpoint test node) :path (admin/paths route)
           :observation-route (admin/observation-route test)
           :method (if body "POST" "GET")
           :body body :headers (if body {"content-type" "application/json"} {})
           :timeout-ms (if (#{:pool-maintenance-exit :pool-reload} route) 180000 20000)})))

(defn- raw-post! [test http node path body]
  (admin/admin-request!
   (merge (select-keys test [:access-key :secret-key])
          {:http http :endpoint (node-endpoint test node) :path path
           :observation-route (admin/observation-route test)
           :method "POST"
           :body body :headers (if (seq body) {"content-type" "application/json"} {})
           :timeout-ms 20000})))

(defn- record-response!
  [trace test http node route & [body]]
  (let [response (if (#{:pool-maintenance-status :pool-maintenance-enter :pool-maintenance-exit
                        :pool-config-check :pool-preflight :pool-reload} route)
                   (admin/pool-request! (admin-options test http node) trace route body)
                   (request! test http node route body))]
    (swap! trace conj {:node node :route route :status (:status response) :body (:body response)})
    response))

(defn- require-document! [response predicate message]
  (let [doc (admin/response-json response)]
    (require! (and (= 200 (:status response)) (map? doc) (predicate doc))
              message (select-keys response [:status :body]))
    doc))

(defn- pools [doc]
  (mapv #(select-keys % ["poolIndex" "cmdLine" "setCount" "drivesPerSet"
                        "parityDrives" "dataDrives" "endpointCount" "hosts"])
        (get doc "activePools")))

(defn- volumes-vector [volumes]
  (vec (str/split volumes #"\s+")))

(defn geometry-valid?
  "Validate effective multi-pool geometry, supporting both single-set (setCount=1)
  and multi-set (e.g. 4x8 with setCount=2, drivesPerSet=16, endpointCount=32) pools."
  [doc volumes geometry]
  (let [expected (volumes-vector volumes)
        entries (pools doc)]
    (and (= expected (get doc "activeVolumes"))
         (== (count expected) (get doc "activePoolCount" 0) (count entries) (count geometry))
         (every? true?
                 (map-indexed
                  (fn [index pool]
                    (let [{:keys [width parity set-count] :or {set-count 1}} (nth geometry index)
                          expected-endpoints (* set-count width)]
                      (and (== index (get pool "poolIndex" -1))
                           (= (nth expected index) (get pool "cmdLine"))
                           (== set-count (get pool "setCount" 0))
                           (== width (get pool "drivesPerSet" 0))
                           (== expected-endpoints (get pool "endpointCount" 0))
                           (== parity (get pool "parityDrives" -1))
                           (== (- width parity) (get pool "dataDrives" -1)))))
                  entries)))))

(defn- clean-topology? [doc]
  (and (false? (get doc "active"))
       (nil? (get doc "pendingCommit"))
       (seq (get doc "deploymentId"))))

(defn- snapshot!
  [trace test http nodes volumes geometry]
  (let [observations
        (into {} (for [node nodes]
                   [node (require-document!
                          (record-response! trace test http node :pool-maintenance-status)
                          #(and (clean-topology? %) (geometry-valid? % volumes geometry))
                          "Node has unexpected effective topology or maintenance status.")]))]
    (require! (and (seq observations)
                   (apply = (map #(get % "deploymentId") (vals observations)))
                   (apply = (map pools (vals observations))))
              "The cluster disagrees about the active topology." {:observations observations})
    observations))

(defn- process-snapshot! [test nodes]
  (c/on-nodes test nodes (fn [_ _] (c/su (db/node-process!)))))

(defn- config-snapshot!
  [test nodes volumes policy]
  (let [observations (c/on-nodes test nodes (fn [_ _] (c/su (db/expansion-config!))))
        expected (assoc policy :RUSTFS_VOLUMES volumes)]
    (require! (and (= (set nodes) (set (keys observations)))
                   (every? #(= expected %) (vals observations)))
              "The recorded startup configuration would open a different topology."
              {:nodes nodes :expected expected :observations observations})
    observations))

(defn node-format-expectations
  "Compute per-node expected drive count, stripe width, and set count from `nodes` and `geometry`."
  [nodes geometry]
  (zipmap nodes
          (mapcat (fn [{:keys [nodes width set-count drives-per-node] :or {set-count 1} :as pool}]
                    (let [per-node (or drives-per-node (quot (* set-count width) nodes))]
                      (repeat nodes (assoc pool :set-count set-count :drive-count per-node))))
                  geometry)))

(defn- format-snapshot! [test nodes by-node]
  (c/on-nodes
   test nodes
   (fn [_ node]
     (c/su
      (let [{:keys [drive-count]} (get by-node node)]
        (mapv (fn [i]
                (let [dir (topo/data-dir i)
                      doc (admin/parse-json-body (c/exec :cat (str dir "/.rustfs.sys/format.json")))
                      xl (or (get doc "xl") (get doc "erasure"))
                      disk (get xl "this")
                      sets (get xl "sets")]
                  (require! (and (seq (get doc "id")) (seq disk) (seq sets)
                                 (= 1 (count (filter #{disk} (mapcat identity sets)))))
                            "Invalid on-disk format identity."
                            {:dir dir :id (get doc "id") :disk disk :sets sets})
                  {:id (get doc "id") :disk disk :sets sets}))
              (range 1 (inc drive-count))))))))

(defn formats-valid?
  "Pure validator verifying on-disk format.json membership, deployment ID, and
  multi-set erasure stripe dimensions (supporting setCount >= 1)."
  [formats by-node deployment]
  (let [all-disks (mapcat val formats)]
    (and (= (set (keys formats)) (set (keys by-node)))
         (= (count all-disks) (count (set (map :disk all-disks))))
         (every? (fn [[node disks]]
                   (let [{:keys [width drive-count set-count] :or {set-count 1}} (get by-node node)
                         expected-sets (vec (repeat set-count width))]
                     (and (= drive-count (count disks))
                          (every? #(and (= deployment (:id %))
                                        (= expected-sets (mapv count (:sets %))))
                                  disks))))
                 formats))))

(defn- require-formats! [formats by-node deployment]
  (require! (formats-valid? formats by-node deployment)
            "The retained or added disk format differs from deployed geometry."
            {:formats formats :expected by-node :deployment deployment}))

(defn- boot!
  [test nodes]
  (c/on-nodes test nodes (fn [t n] (c/su (db/start-node! t n)))))

(defn- stop!
  [test nodes]
  (c/on-nodes test nodes (fn [t n] (c/su (db/stop-node! t n)))))

(defn- ready!
  [test nodes]
  (c/on-nodes test nodes (fn [t n] (db/wait-ready! t n))))

(defn- begin! [trace test http coordinator mode]
  (require-document!
   (record-response! trace test http coordinator :pool-maintenance-enter
                     (str "{\"mode\":\"" mode "\"}"))
   #(and (true? (get % "active")) (true? (get % "configLocked")))
   "Failed to enter RustFS pool maintenance."))

;; ---------------------------------------------------------------------------
;; Bug #17: Retryable Standby Candidate Pool Preflight Error Classification
;; ---------------------------------------------------------------------------

(def ^:private terminal-preflight-pattern
  #"(?is)(stripe|set|erasure).{0,100}(width|size|drive.count).{0,100}(mismatch|different|uniform|inconsistent|equal|must match)|(mismatch|different|inconsistent|drift).{0,100}(stripe|set|erasure|parity|storage.class|ec|deployment.id|config)|(parity|storage.class|deployment.id).{0,100}(different|mismatch|inconsistent|drift|exceeds|max(imum)?|less than or equal to)|foreign.{0,60}(deployment|cluster|format)|already formatted.{0,80}(different|other|foreign)|duplicate.{0,40}(endpoint|volume|pool)|invalid.{0,40}(volume|endpoint|syntax|spec)|maintenance.{0,40}(not active|inactive|disabled)")

(def ^:private retryable-bootstrap-preflight-pattern
  #"(?is)(standby|candidate).{0,100}(not.?yet.?ready|not ready|initializing|bootstrapping|bootstrap|starting|format|unformatted|mid-?init|syncing|pending|unavailable|unreachable)|format(\.json)?.{0,100}(not found|missing|not initialized|uninitialized|bootstrapping|initializing|in progress|pending|mid-?init|not ready)|unformatted|mid-?init|waiting for.{0,80}(standby|candidate|format|peer|disk|quorum|bootstrap)|not yet ready|still (starting|initializing|bootstrapping)|connection refused|temporarily unavailable|unreachable|timed?\s*out|dial tcp|broken pipe|eof")

(defn preflight-error-texts
  "Extract all error/diagnostic message strings from a RustFS preflight HTTP
  response independently of HTTP status code (supporting top-level `errors`,
  `error`, `message`, `peerErrors`, `candidatePools`, `checks`, and JSON arrays)."
  [{:keys [body] :as response}]
  (let [doc (admin/parse-json-body response)
        extract-entry (fn extract-entry [x]
                        (cond
                          (string? x) (when-not (str/blank? x) [x])
                          (map? x)
                          (mapcat identity
                                  (keep (fn [k]
                                          (when-let [v (get x k)]
                                            (extract-entry v)))
                                        ["error" "errors" "message" "detail" "reason" "statusMessage"]))
                          (sequential? x) (mapcat extract-entry x)
                          :else nil))]
    (cond
      (map? doc)
      (->> (concat (extract-entry (get doc "errors"))
                   (extract-entry (get doc "error"))
                   (extract-entry (get doc "message"))
                   (extract-entry (get doc "peerErrors"))
                   (extract-entry (get doc "candidatePools"))
                   (extract-entry (get doc "issues"))
                   (extract-entry (get doc "checks")))
           (remove str/blank?)
           distinct
           vec)

      (sequential? doc)
      (->> (extract-entry doc)
           (remove str/blank?)
           distinct
           vec)

      (and (string? body) (not (str/blank? body)))
      [(str/trim body)]

      :else [])))

(def ^:private joining-pool-summary
  #"new pool \d+ \(`[^`]+`\) has only \d+/\d+ reachable drives; all drives must be online before expansion")

(defn classify-preflight-response
  "Classify a `/rustfs/admin/v5/pools:preflightReload` HTTP response during hot
  expansion (Bug #17):
    - `:ready` (`:retryable? false`): preflight converged (`status=200`,
      `readyForHotReload=true`, `maintenanceActive=true`).
    - `:retryable-bootstrap` (`:retryable? true`): transient standby candidate
      pool format bootstrap / mid-init / unreachable / 503 error that should be
      retried until standby initialization settles.
    - `:terminal-error` (`:retryable? false`): hard policy, stripe-width, EC
      parity drift, foreign deployment-ID, mixed non-retryable error, or
      maintenance-inactive error that must fail fast instead of spinning.

  Diagnostic JSON bodies are decoded independently of HTTP status so non-2xx
  responses retain structured flags (`maintenanceActive: false`) and individual
  array entries without collapsing mixed errors into a single raw string."
  [{:keys [status] :as response}]
  (let [doc (admin/parse-json-body response)
        texts (preflight-error-texts response)
        transient-status? (or (nil? status) (contains? #{408 425 502 503 504} status))
        client-error-status? (and (number? status) (<= 400 status 499) (not (#{408 425} status)))
        terminal-texts (filterv #(re-find terminal-preflight-pattern %) texts)
        ;; RustFS reports the pool total alongside unreachable peers during startup.
        joining? (and (= 200 status) (true? (get doc "maintenanceActive"))
                      (false? (get doc "readyForHotReload"))
                      (some #(re-find #"^peer `[^`]+` is unreachable for hot-reload" %) texts))
        bootstrap-texts (filterv #(or (re-find retryable-bootstrap-preflight-pattern %)
                                      (and joining? (re-matches joining-pool-summary %)))
                                 texts)
        mixed-non-retryable? (and (seq bootstrap-texts) (< (count bootstrap-texts) (count texts)))]
    (cond
      (and (= 200 status) (map? doc)
           (true? (get doc "readyForHotReload"))
           (true? (get doc "maintenanceActive")))
      {:state :ready :retryable? false :reason :ready :errors []}

      (and (map? doc) (false? (get doc "maintenanceActive")))
      {:state :terminal-error :retryable? false :reason :maintenance-inactive :errors texts}

      (seq terminal-texts)
      {:state :terminal-error :retryable? false :reason :policy-or-format-conflict :errors texts}

      mixed-non-retryable?
      {:state :terminal-error :retryable? false :reason :mixed-non-retryable-preflight-error :errors texts}

      transient-status?
      {:state :retryable-bootstrap :retryable? true :reason :transient-http :errors texts}

      (and (seq texts) (= (count texts) (count bootstrap-texts)))
      {:state :retryable-bootstrap :retryable? true :reason :standby-format-bootstrap :errors texts}

      (and (= 200 status) (map? doc) (empty? texts)
           (not (false? (get doc "maintenanceActive"))))
      {:state :retryable-bootstrap :retryable? true :reason :standby-converging :errors []}

      client-error-status?
      {:state :terminal-error :retryable? false :reason :client-error :errors texts}

      :else
      {:state :terminal-error :retryable? false :reason :non-retryable-preflight-error :errors texts})))

(defn- await-preflight! [trace test http coordinator body]
  (let [deadline (+ (System/nanoTime) (* 75 1000000000))]
    (loop []
      (let [response (record-response! trace test http coordinator :pool-preflight body)
            classification (classify-preflight-response response)]
        (cond
          (= :ready (:state classification))
          (admin/response-json response)

          (= :terminal-error (:state classification))
          (throw (ex-info "Hot-expansion preflight failed with non-retryable error."
                          {:classification classification
                           :response (select-keys response [:status :body])}))

          (>= (System/nanoTime) deadline)
          (require-document! response
                             #(and (true? (get % "readyForHotReload"))
                                   (true? (get % "maintenanceActive")))
                             (str "Hot-expansion preflight did not converge ("
                                  (name (:reason classification)) ")."))

          :else
          (do (Thread/sleep 1000) (recur)))))))

;; ---------------------------------------------------------------------------
;; Bug #19: Post-Hot-Reload Scanner Leader Rebind & Lock-Client Log Checker
;; ---------------------------------------------------------------------------

(def ^:private no-lock-clients-pattern
  #"(?i)no\s+lock\s+clients?\s+available")

(defn expansion-transition-class
  "Classify a hot-expansion node transition:
    - `:local-to-dist-erasure`: single-node Local -> multi-node DistErasure
    - `:multi-pool-expansion`: multi-node pool -> expanded multi-pool cluster
    - `:single-node-multi-pool`: single-node -> single-node multi-pool"
  [before-nodes after-nodes]
  (let [n-before (count before-nodes)
        n-after (count after-nodes)]
    (cond
      (and (= 1 n-before) (>= n-after 2)) :local-to-dist-erasure
      (and (>= n-before 2) (> n-after n-before)) :multi-pool-expansion
      (and (= 1 n-before) (= 1 n-after)) :single-node-multi-pool
      :else :other)))

(defn- normalize-log-entries
  [node->logs]
  (let [entries (sort-by (comp topo/node-name key) (or node->logs {}))
        valid (vec (for [[node log-text] entries
                         :when (string? log-text)]
                     [(topo/node-name node) log-text]))
        unavailable (vec (for [[node log-val] entries
                               :when (not (string? log-val))]
                           {:node (topo/node-name node)
                            :error (if (map? log-val)
                                     (or (:error log-val) log-val)
                                     (str "non-string log value: " (pr-str log-val)))}))]
    {:valid valid
     :valid-nodes (set (map first valid))
     :unavailable unavailable}))

(defn analyze-scanner-rebind-logs
  "Scan per-node post-hot-reload server logs `{node log-text}` for Bug #19
  (`No lock clients available`). Returns `{:clean? :has-logs? :node-count
  :unavailable-nodes :no-lock-clients-count :anomalies}`. Empty or unavailable
  log maps never report `:clean? true`."
  [node->logs]
  (let [{:keys [valid unavailable]} (normalize-log-entries node->logs)
        anomalies
        (vec
         (for [[node log-text] valid
               line (str/split-lines log-text)
               :when (re-find no-lock-clients-pattern line)]
           {:node node
            :kind :no-lock-clients-available
            :line (str/trim line)}))]
    {:clean? (and (pos? (count valid)) (empty? unavailable) (empty? anomalies))
     :has-logs? (pos? (count valid))
     :node-count (count valid)
     :unavailable-nodes unavailable
     :no-lock-clients-count (count anomalies)
     :anomalies anomalies}))

(defn- extract-scanner-leader
  [doc]
  (when (map? doc)
    (some (fn [k]
            (let [v (get doc k)]
              (when (and (string? v) (not (str/blank? v)))
                (str/trim v))))
          ["leader" "leaderNode" "leader_node" "scannerLeader" "scanner_leader"])))

(defn- extract-scanner-leader-held
  [doc]
  (when (map? doc)
    (let [m (get doc "metrics")
          v (cond
              (and (map? m) (contains? m "leader_lock_held_by_this_process"))
              (get m "leader_lock_held_by_this_process")
              (and (map? m) (contains? m "leaderLockHeldByThisProcess"))
              (get m "leaderLockHeldByThisProcess")
              (contains? doc "leader_lock_held_by_this_process")
              (get doc "leader_lock_held_by_this_process")
              :else nil)]
      (when (boolean? v) v))))

(defn- extract-scanner-leader-epoch
  [doc]
  (when (map? doc)
    (let [v (or (get-in doc ["cycle_recovery" "leader_epoch"])
                (get-in doc ["cycleRecovery" "leaderEpoch"])
                (get-in doc ["metrics" "usage_publication" "scanner_epoch"])
                (get-in doc ["metrics" "usagePublication" "scannerEpoch"]))]
      (when (number? v) (long v)))))

(defn- extract-scanner-current-cycle
  [doc]
  (when (map? doc)
    (let [v (or (get-in doc ["metrics" "current_cycle"])
                (get-in doc ["metrics" "currentCycle"]))]
      (when (number? v) (long v)))))

(defn- leader-matches-node?
  [leader-str node-name]
  (let [l (str/lower-case (str/trim (str leader-str)))
        n (str/lower-case (topo/node-name node-name))]
    (or (= l n)
        (str/starts-with? l (str n ":"))
        (str/includes? l (str "://" n ":"))
        (str/ends-with? l (str "://" n)))))

(defn evaluate-scanner-leader-rebind
  "Pure evaluator for Bug #19 post-hot-reload scanner leader rebind & zero
  `No lock clients available` across `Local -> DistErasure` and multi-pool
  expansion.

  Reads both RustFS live scanner telemetry (`metrics.leader_lock_held_by_this_process`,
  `cycle_recovery.leader_epoch` / `metrics.usage_publication.scanner_epoch`, and
  `metrics.current_cycle`) and explicit `leader` string fields. Empty `{}`
  documents or missing logs NEVER certify `:valid? true`: missing leadership or
  log evidence returns `:valid? :unknown` (or `:valid? false` when
  `:require-leader-field? true`)."
  [{:keys [before-nodes after-nodes before-generation after-generation
           before-leader-epoch scanner-statuses node-logs require-leader-field?]
    :or {require-leader-field? false}}]
  (let [transition (expansion-transition-class before-nodes after-nodes)
        log-analysis (analyze-scanner-rebind-logs node-logs)
        expected-nodes (mapv topo/node-name after-nodes)
        {:keys [valid-nodes]} (normalize-log-entries node-logs)
        missing-log-nodes (vec (remove #(contains? valid-nodes %) expected-nodes))
        norm-statuses (into {} (map (fn [[k v]] [(topo/node-name k) v])) (or scanner-statuses {}))
        missing-status-nodes (vec (remove #(contains? norm-statuses %) expected-nodes))
        parsed-docs (into {}
                          (for [[n resp] norm-statuses]
                            [n (cond
                                 (and (map? resp) (contains? resp :status))
                                 {:status (:status resp)
                                  :doc (admin/parse-json-body resp)
                                  :body (:body resp)}
                                 (map? resp)
                                 {:status 200 :doc resp}
                                 :else {:status 0 :doc nil})]))
        bad-status-nodes (vec (for [[n {:keys [status doc]}] parsed-docs
                                    :when (not (and (= 200 status) (map? doc)))]
                                {:node n :status status}))
        status-error-nodes (vec (for [[n {:keys [doc]}] parsed-docs
                                      :when (map? doc)
                                      :let [err (or (get doc "error") (get doc "lastError") (get doc "last_error"))]
                                      :when (and (string? err) (not (str/blank? err))
                                                 (re-find no-lock-clients-pattern err))]
                                  {:node n :error err}))
        ok-docs (into {} (for [[n {:keys [status doc]}] parsed-docs
                               :when (and (= 200 status) (map? doc))]
                           [n doc]))
        observed-leaders (vec (keep (fn [[n doc]]
                                      (when-let [ldr (extract-scanner-leader doc)]
                                        {:node n :leader ldr}))
                                    ok-docs))
        distinct-leaders (vec (distinct (map :leader observed-leaders)))
        invalid-leaders (vec (remove (fn [ldr]
                                       (some #(leader-matches-node? ldr %) expected-nodes))
                                     distinct-leaders))
        lock-telemetry (vec (keep (fn [[n doc]]
                                    (let [held? (extract-scanner-leader-held doc)]
                                      (when (boolean? held?)
                                        {:node n
                                         :leader-held? held?
                                         :leader-epoch (extract-scanner-leader-epoch doc)
                                         :current-cycle (extract-scanner-current-cycle doc)})))
                                  (sort-by key ok-docs)))
        lock-holders (filterv :leader-held? lock-telemetry)
        lock-holder-nodes (mapv :node lock-holders)
        primary-holder (when (= 1 (count lock-holders)) (first lock-holders))
        holder-epoch (:leader-epoch primary-holder)
        holder-cycle (:current-cycle primary-holder)
        observed-epochs (vec (keep (fn [[n doc]]
                                     (when-let [ep (extract-scanner-leader-epoch doc)]
                                       {:node n :leader-epoch ep}))
                                   (sort-by key ok-docs)))
        effective-leader (cond
                           (= 1 (count lock-holder-nodes)) (first lock-holder-nodes)
                           (= 1 (count distinct-leaders)) (first distinct-leaders)
                           :else nil)
        leader-source-conflict? (and (= 1 (count lock-holder-nodes))
                                     (= 1 (count distinct-leaders))
                                     (not (leader-matches-node? (first distinct-leaders)
                                                                (first lock-holder-nodes))))
        lock-not-held? (and (seq lock-telemetry)
                            (empty? lock-holders)
                            (empty? distinct-leaders))
        no-leader-progress? (and primary-holder
                                 (number? holder-epoch)
                                 (not (pos? holder-epoch))
                                 (not (pos? (long (or holder-cycle 0)))))
        epoch-regressed? (and (number? before-leader-epoch)
                              (number? holder-epoch)
                              (< holder-epoch (long before-leader-epoch)))
        errors (cond-> []
                 (seq (:anomalies log-analysis))
                 (conj {:type :scanner-no-lock-clients-available
                        :count (:no-lock-clients-count log-analysis)
                        :anomalies (vec (take 10 (:anomalies log-analysis)))})

                 (seq (:unavailable-nodes log-analysis))
                 (conj {:type :scanner-logs-unavailable
                        :nodes (:unavailable-nodes log-analysis)})

                 (seq missing-status-nodes)
                 (conj {:type :missing-scanner-status :nodes missing-status-nodes})

                 (seq bad-status-nodes)
                 (conj {:type :scanner-status-unavailable :nodes bad-status-nodes})

                 (seq status-error-nodes)
                 (conj {:type :scanner-status-lock-client-error :nodes status-error-nodes})

                 (and (number? before-generation) (number? after-generation)
                      (<= after-generation before-generation))
                 (conj {:type :topology-generation-did-not-advance
                        :before before-generation :after after-generation})

                 (> (count distinct-leaders) 1)
                 (conj {:type :scanner-leader-disagreement :leaders observed-leaders})

                 (> (count lock-holder-nodes) 1)
                 (conj {:type :scanner-leader-disagreement :lock-holders lock-holder-nodes})

                 leader-source-conflict?
                 (conj {:type :scanner-leader-disagreement
                        :leaders observed-leaders
                        :lock-holders lock-holder-nodes})

                 (seq invalid-leaders)
                 (conj {:type :scanner-leader-not-rebound
                        :invalid-leaders invalid-leaders
                        :active-nodes expected-nodes})

                 lock-not-held?
                 (conj {:type :scanner-leader-not-held
                        :nodes (mapv :node lock-telemetry)})

                 no-leader-progress?
                 (conj {:type :scanner-leader-no-progress
                        :leader (:node primary-holder)
                        :leader-epoch holder-epoch
                        :current-cycle holder-cycle})

                 epoch-regressed?
                 (conj {:type :scanner-leader-epoch-regressed
                        :leader (:node primary-holder)
                        :before-leader-epoch before-leader-epoch
                        :after-leader-epoch holder-epoch})

                 (and require-leader-field? (nil? effective-leader) (not lock-not-held?))
                 (conj {:type :scanner-leader-not-reported :nodes expected-nodes})

                 (and require-leader-field? (seq missing-log-nodes))
                 (conj {:type :missing-node-logs :nodes missing-log-nodes}))
        inconclusive-reason (when (empty? errors)
                              (cond
                                (nil? effective-leader) :missing-scanner-leader-evidence
                                (seq missing-log-nodes) :missing-node-logs
                                :else nil))]
    (cond-> {:valid? (cond
                       (seq errors) false
                       inconclusive-reason :unknown
                       :else true)
             :transition-class transition
             :leader effective-leader
             :leader-lock-holders lock-holder-nodes
             :leader-epoch (or holder-epoch (when (seq observed-epochs)
                                              (apply max (map :leader-epoch observed-epochs))))
             :log-analysis log-analysis
             :checked-nodes expected-nodes
             :errors errors}
      inconclusive-reason (assoc :reason inconclusive-reason)
      (seq missing-log-nodes) (assoc :missing-log-nodes missing-log-nodes))))

;; ---------------------------------------------------------------------------
;; Bug #21: Decommission Watchdog `data_movement_operation_gate` Starvation
;; Log Analyzer & Checker (`rustfs/rustfs` commit `4791d5cbe`)
;; ---------------------------------------------------------------------------

(def default-delete-bucket-stall-threshold-ms
  "DeleteBucket latency threshold (ms) treated as a Bug #21 usage-cleanup stall
  when observed alongside HTTP 503 `ServiceUnavailable` or `ScannerActivity` RPC
  timeouts (Bug #21 stalls hung ~54s under the 60s `scanner_publication_lease`)."
  15000)

(def movement-gate-starvation-log-patterns
  "Server log patterns diagnosing Bug #21 `data_movement_operation_gate`
  writer-starvation regressions (periodic 30s decommission watchdog calling
  blocking `refresh_pool_status_meta()` -> `write_owned().await` on pool leader
  nodes while a 60s `scanner_publication_lease` read guard is held; fixed in
  `rustfs/rustfs` commit `4791d5cbe` via non-blocking `try_refresh_pool_status_meta()`):
    - `:usage-persist-task-timed-out`: `usage_persist_task_timed_out`
    - `:scanner-activity-rpc-timeout`: `ScannerActivity` RPC timeouts / `DeadlineExceeded`
    - `:delete-bucket-service-unavailable`: `DeleteBucket` HTTP 503 / `ServiceUnavailable` / stall timeouts
    - `:movement-gate-starvation`: explicit `data_movement_operation_gate` /
      `refresh_pool_status_meta` / `scanner_publication_lease` blocking or starvation diagnostics."
  [[:usage-persist-task-timed-out
    #"(?i)usage_persist_task_timed_out"]
   [:scanner-activity-rpc-timeout
    #"(?i)(?:scanner_?activity).{0,160}(?:timed?\s*out|timeout|deadline[_ ]?exceeded)|(?:timed?\s*out|timeout|deadline[_ ]?exceeded).{0,120}(?:scanner_?activity)"]
   [:delete-bucket-service-unavailable
    #"(?i)(?:delete[_-]?bucket).{0,160}(?:service\s*unavailable|http[/\s]*503|status[=:\s]+503|timed?\s*out|timeout|stall(?:ed)?)|(?:service\s*unavailable|http[/\s]*503).{0,120}(?:delete[_-]?bucket)"]
   [:movement-gate-starvation
    #"(?i)\b(?:data_movement_operation_gate|refresh_pool_status_meta|scanner_publication_lease)\b.{0,160}(?:starv(?:ed|ing|ation)|timed?\s*out|timeout|deadlock|blocked|hung|stall(?:ed)?|write_owned)"]])

(defn pool-leader-nodes-for-geometry
  "Return the ordered vector of pool leader node names
  (`pool_first_endpoint_is_local == true`) for `nodes` partitioned by `geometry`."
  [nodes geometry]
  (loop [rem (mapv topo/node-name (or nodes []))
         [pool & more] geometry
         leaders []]
    (if (or (nil? pool) (empty? rem))
      leaders
      (let [n (long (:nodes pool 1))]
        (if (or (<= n 0) (< (count rem) n))
          leaders
          (recur (subvec rem n) more (conj leaders (first rem))))))))

(defn pool-leader-nodes
  "Derive the expected pool leader node names (`pool_first_endpoint_is_local == true`)
  from a Jepsen `test` map."
  [test]
  (cond
    (not (map? test)) []

    (seq (:pool-leaders test))
    (mapv topo/node-name (:pool-leaders test))

    (empty? (:nodes test)) []

    :else
    (let [nodes (mapv topo/node-name (:nodes test))
          topology (:topology test)
          scenario (:expansion-scenario test)]
      (cond
        (and scenario (contains? profiles topology))
        (let [pool-specs (mapv profiles (scenario-pool-topologies topology scenario))
              leaders (pool-leader-nodes-for-geometry nodes pool-specs)]
          (if (seq leaders) leaders [(first nodes)]))

        (contains? topo/topologies topology)
        (let [spec (get topo/topologies topology)
              per-pool (long (:nodes-per-site spec (:nodes spec 0)))]
          (if (and (pos? per-pool) (>= (count nodes) per-pool))
            (if (:dual-site? spec)
              (let [sa (topo/site-a-nodes test)
                    sb (topo/site-b-nodes test)]
                (vec (concat (map first (partition per-pool sa))
                             (map first (partition per-pool sb)))))
              (mapv first (partition per-pool nodes)))
            [(first nodes)]))

        :else
        [(first nodes)]))))

(defn- normalize-error-map
  [err]
  (cond
    (map? err) err
    (and (vector? err) (>= (count err) 3))
    {:class (nth err 0 nil)
     :status (nth err 1 nil)
     :code (nth err 2 nil)
     :message (nth err 3 nil)}
    (instance? Throwable err) (s3/classify-exception err)
    (string? err) {:message err}
    :else nil))

(defn service-unavailable-error?
  "True when an S3 error (classified map, `[class status code msg]` vector,
  string, or Throwable) represents HTTP 503 `ServiceUnavailable`."
  [err]
  (boolean (s3/service-unavailable-error? (normalize-error-map err))))

(defn- timeout-like-error?
  [err]
  (let [{:keys [status code message]} (normalize-error-map err)]
    (boolean
     (or (#{408 504} status)
         (and (string? code)
              (re-find #"(?i)timeout|timedout|deadline[_ ]?exceeded" code))
         (and (string? message)
              (re-find #"(?i)timed?\s*out|timeout|deadline[_ ]?exceeded" message))))))

(defn analyze-movement-gate-starvation-logs
  "Scan per-node server log map `{node log-text}` for Bug #21
  `data_movement_operation_gate` writer-starvation markers:
    - `usage_persist_task_timed_out`
    - `ScannerActivity` RPC timeouts / `DeadlineExceeded`
    - `DeleteBucket` HTTP 503 / `ServiceUnavailable` stalls
    - explicit `data_movement_operation_gate` / `refresh_pool_status_meta` starvation

  Optional `opts`:
    - `:pool-leaders`: collection of pool leader node names
      (`pool_first_endpoint_is_local == true`)
    - `:delete-bucket-stalls`: optional vector of client/history DeleteBucket
      stall maps to correlate with `ScannerActivity` RPC timeouts.

  Empty or unavailable log maps never report `:clean? true`."
  ([node->logs]
   (analyze-movement-gate-starvation-logs node->logs nil))
  ([node->logs {:keys [pool-leaders delete-bucket-stalls]}]
   (let [leader-set (set (map topo/node-name (or pool-leaders [])))
         {:keys [valid unavailable]} (normalize-log-entries node->logs)
         anomalies
         (vec
          (for [[n log-text] valid
                line (str/split-lines log-text)
                [kind pat] movement-gate-starvation-log-patterns
                :when (re-find pat line)]
            (cond-> {:node n
                     :kind kind
                     :line (str/trim line)}
              (seq leader-set) (assoc :pool-leader? (contains? leader-set n)))))
         by-kind (merge {:usage-persist-task-timed-out []
                         :scanner-activity-rpc-timeout []
                         :delete-bucket-service-unavailable []
                         :movement-gate-starvation []}
                        (update-vals (group-by :kind anomalies) vec))
         affected-nodes (vec (sort (distinct (map :node anomalies))))
         pool-leader-anomalies (if (seq leader-set)
                                 (filterv #(contains? leader-set (:node %)) anomalies)
                                 [])
         affected-pool-leaders (vec (sort (distinct (map :node pool-leader-anomalies))))
         scanner-rpc-timeouts (:scanner-activity-rpc-timeout by-kind)
         log-delete-stalls (:delete-bucket-service-unavailable by-kind)
         all-delete-stalls (vec (concat log-delete-stalls (or delete-bucket-stalls [])))
         usage-persist-timeouts (:usage-persist-task-timed-out by-kind)
         gate-starvations (:movement-gate-starvation by-kind)
         correlated-starvation?
         (boolean
          (and (seq scanner-rpc-timeouts)
               (or (seq all-delete-stalls)
                   (seq usage-persist-timeouts)
                   (seq gate-starvations))))
         pool-leader-delete-stalls
         (if (seq leader-set)
           (filterv (fn [st]
                      (let [n (some-> (:node st) topo/node-name)]
                        (or (nil? n) (contains? leader-set n))))
                    all-delete-stalls)
           all-delete-stalls)
         pool-leader-correlated?
         (boolean
          (and correlated-starvation?
               (or (empty? leader-set)
                   (seq pool-leader-anomalies)
                   (seq pool-leader-delete-stalls))))]
     {:clean? (and (pos? (count valid)) (empty? unavailable) (empty? anomalies))
      :has-logs? (pos? (count valid))
      :node-count (count valid)
      :unavailable-nodes unavailable
      :anomaly-count (count anomalies)
      :by-kind by-kind
      :affected-nodes affected-nodes
      :pool-leaders (vec (sort leader-set))
      :affected-pool-leaders affected-pool-leaders
      :pool-leader-anomalies pool-leader-anomalies
      :correlated-starvation? correlated-starvation?
      :pool-leader-correlated? pool-leader-correlated?
      :anomalies anomalies})))

(defn- cleanliness->delete-bucket-stall
  [cleanliness delete-bucket-node stall-threshold-ms]
  (when (map? cleanliness)
    (let [err (:delete-error cleanliness)
          su? (or (true? (:service-unavailable? cleanliness))
                  (service-unavailable-error? err))
          timeout? (and (false? (:delete-bucket-ok? cleanliness))
                        (timeout-like-error? err))
          dur (:delete-bucket-duration-ms cleanliness)
          slow? (and (number? dur) (>= dur stall-threshold-ms))
          target-node (some-> (or delete-bucket-node (:node cleanliness)) topo/node-name)]
      (when (or su? timeout? slow?)
        (cond-> {:source :cleanliness
                 :kind (if su? :delete-bucket-service-unavailable :delete-bucket-stall)
                 :bucket (:bucket cleanliness)
                 :service-unavailable? (boolean su?)
                 :timeout? (boolean timeout?)
                 :delete-bucket-ok? (boolean (:delete-bucket-ok? cleanliness))}
          target-node (assoc :node target-node)
          (number? dur) (assoc :duration-ms dur)
          err (assoc :error err))))))

(defn- failed-or-su-delete-stall?
  [st]
  (boolean
   (or (= :delete-bucket-service-unavailable (:kind st))
       (true? (:service-unavailable? st))
       (and (true? (:timeout? st)) (not (true? (:delete-bucket-ok? st)))))))

(defn evaluate-movement-gate-starvation
  "Pure evaluator for Bug #21 (`data_movement_operation_gate` writer starvation
  caused by blocking 30s decommission watchdog `refresh_pool_status_meta()`
  queuing `write_owned().await` on pool leader nodes while a 60s
  `scanner_publication_lease` read guard is held; fixed in `rustfs/rustfs`
  commit `4791d5cbe`).

  Input map keys:
    - `:node-logs`: `{node log-text}` map of server logs to scan (empty `{}` or
      missing logs return `:valid? :unknown`; unavailable entries fail closed)
    - `:pool-leaders`: optional seq of pool leader node names
    - `:cleanliness`: optional `s3/purge-and-delete-bucket!` result map
    - `:delete-bucket-node`: optional node name targeted by `DeleteBucket`
    - `:delete-bucket-stalls`: optional vector of explicit DeleteBucket stall maps
    - `:stall-threshold-ms`: latency threshold (default `default-delete-bucket-stall-threshold-ms`)
    - `:strict-scanner-rpc-timeout?`: when `true`, fail even on uncorrelated
      `ScannerActivity` RPC timeouts (default `false` to avoid partition-nemesis
      false positives; correlated timeouts with `DeleteBucket` 503 stalls or
      `usage_persist_task_timed_out` ALWAYS fail closed)."
  [{:keys [node-logs pool-leaders cleanliness delete-bucket-node
           delete-bucket-stalls stall-threshold-ms strict-scanner-rpc-timeout?]
    :or {stall-threshold-ms default-delete-bucket-stall-threshold-ms
         strict-scanner-rpc-timeout? false}}]
  (let [normalized-stalls (mapv (fn [st]
                                  (if-let [n (:node st)]
                                    (assoc st :node (topo/node-name n))
                                    st))
                                (or delete-bucket-stalls []))
        cleanliness-stall (cleanliness->delete-bucket-stall cleanliness delete-bucket-node stall-threshold-ms)
        client-stalls (cond-> normalized-stalls
                        cleanliness-stall (conj cleanliness-stall))
        log-analysis (analyze-movement-gate-starvation-logs
                      node-logs
                      {:pool-leaders pool-leaders
                       :delete-bucket-stalls client-stalls})
        usage-persist-timeouts (get-in log-analysis [:by-kind :usage-persist-task-timed-out])
        scanner-rpc-timeouts (get-in log-analysis [:by-kind :scanner-activity-rpc-timeout])
        log-delete-stalls (get-in log-analysis [:by-kind :delete-bucket-service-unavailable])
        gate-starvations (get-in log-analysis [:by-kind :movement-gate-starvation])
        all-delete-stalls (vec (concat log-delete-stalls client-stalls))
        failed-or-su-stalls (filterv failed-or-su-delete-stall? all-delete-stalls)
        leader-set (set (:pool-leaders log-analysis))
        pool-leader-stalls (if (seq leader-set)
                             (filterv (fn [st]
                                        (let [n (some-> (:node st) topo/node-name)]
                                          (or (nil? n) (contains? leader-set n))))
                                      all-delete-stalls)
                             all-delete-stalls)
        correlated? (boolean (:correlated-starvation? log-analysis))
        pool-leader-implicated?
        (boolean
         (or (empty? leader-set)
             (seq (:pool-leader-anomalies log-analysis))
             (seq pool-leader-stalls)))
        errors (cond-> []
                 (seq (:unavailable-nodes log-analysis))
                 (conj {:type :movement-gate-logs-unavailable
                        :nodes (:unavailable-nodes log-analysis)})

                 (seq usage-persist-timeouts)
                 (conj {:type :usage-persist-task-timed-out
                        :count (count usage-persist-timeouts)
                        :nodes (vec (sort (distinct (map :node usage-persist-timeouts))))
                        :anomalies (vec (take 10 usage-persist-timeouts))})

                 (seq gate-starvations)
                 (conj {:type :movement-gate-starvation-log
                        :count (count gate-starvations)
                        :nodes (vec (sort (distinct (map :node gate-starvations))))
                        :anomalies (vec (take 10 gate-starvations))})

                 correlated?
                 (conj {:type :movement-gate-correlated-starvation
                        :pool-leaders (:pool-leaders log-analysis)
                        :pool-leader-implicated? pool-leader-implicated?
                        :scanner-activity-rpc-timeout-count (count scanner-rpc-timeouts)
                        :delete-bucket-stall-count (count all-delete-stalls)
                        :usage-persist-timeout-count (count usage-persist-timeouts)
                        :scanner-activity-timeouts (vec (take 6 scanner-rpc-timeouts))
                        :delete-bucket-stalls (vec (take 6 all-delete-stalls))})

                 (and (not correlated?) (seq failed-or-su-stalls))
                 (conj {:type :delete-bucket-service-unavailable-stall
                        :count (count failed-or-su-stalls)
                        :pool-leaders (:pool-leaders log-analysis)
                        :pool-leader-implicated? pool-leader-implicated?
                        :stalls (vec (take 10 failed-or-su-stalls))})

                 (and strict-scanner-rpc-timeout?
                      (not correlated?)
                      (seq scanner-rpc-timeouts))
                 (conj {:type :scanner-activity-rpc-timeout
                        :count (count scanner-rpc-timeouts)
                        :nodes (vec (sort (distinct (map :node scanner-rpc-timeouts))))
                        :anomalies (vec (take 10 scanner-rpc-timeouts))}))
        missing-logs? (and (empty? errors) (not (:has-logs? log-analysis)))]
    (cond-> {:valid? (cond
                       (seq errors) false
                       missing-logs? :unknown
                       :else true)
             :correlated-starvation? correlated?
             :pool-leaders (:pool-leaders log-analysis)
             :pool-leader-implicated? pool-leader-implicated?
             :usage-persist-timeout-count (count usage-persist-timeouts)
             :scanner-activity-rpc-timeout-count (count scanner-rpc-timeouts)
             :uncorrelated-scanner-activity-timeouts (if correlated? 0 (count scanner-rpc-timeouts))
             :delete-bucket-stall-count (count all-delete-stalls)
             :log-analysis log-analysis
             :delete-bucket-stalls all-delete-stalls
             :errors errors}
      missing-logs? (assoc :reason :missing-movement-gate-logs))))

(defn- delete-bucket-history-stalls
  [history stall-threshold-ms]
  (loop [open {}
         stalls []
         [op & more] (filter #(= :delete-bucket (:f %)) history)]
    (if-not op
      stalls
      (case (:type op)
        :invoke
        (recur (assoc open (:process op) op) stalls more)

        (let [inv (get open (:process op))
              v (:value op)
              err (or (:error op) (when (map? v) (:delete-error v)))
              su? (or (and (map? v) (true? (:service-unavailable? v)))
                      (service-unavailable-error? err))
              timeout? (and (not= :ok (:type op)) (timeout-like-error? err))
              dur-ms (or (when (and (map? v) (number? (:duration-ms v))) (:duration-ms v))
                         (when (and (map? v) (number? (:delete-bucket-duration-ms v))) (:delete-bucket-duration-ms v))
                         (when (and (number? (:time inv)) (number? (:time op)) (>= (:time op) (:time inv)))
                           (quot (- (long (:time op)) (long (:time inv))) 1000000)))
              slow? (and (number? dur-ms) (>= dur-ms stall-threshold-ms))
              node (some-> (or (when (map? v) (:node v))
                               (when (map? (:value inv)) (:node (:value inv))))
                           topo/node-name)
              bucket (or (when (map? v) (:bucket v))
                         (when (map? (:value inv)) (:bucket (:value inv))))
              stall (when (or su? timeout? slow?)
                      (cond-> {:source :history
                               :kind (if su? :delete-bucket-service-unavailable :delete-bucket-stall)
                               :service-unavailable? (boolean su?)
                               :timeout? (boolean timeout?)
                               :delete-bucket-ok? (= :ok (:type op))}
                        node (assoc :node node)
                        bucket (assoc :bucket bucket)
                        (number? dur-ms) (assoc :duration-ms dur-ms)
                        err (assoc :error err)))]
          (recur (dissoc open (:process op))
                 (cond-> stalls stall (conj stall))
                 more))))))

(defn movement-gate-starvation-checker
  "Standalone fail-closed Jepsen checker detecting Bug #21
  `data_movement_operation_gate` writer starvation (`usage_persist_task_timed_out`,
  `ScannerActivity` RPC timeouts correlated with pool-leader `DeleteBucket`
  `ServiceUnavailable` stalls, and explicit gate starvation markers; fixed in
  `rustfs/rustfs` commit `4791d5cbe`).

  Accepts:
    - Pre-evaluated `:movement-gate-starvation` reports attached to `:expand`
      (including `:stage-reloads`), `:verify-rebalance`, `:retire`, or
      `:verify-movement-gate-starvation` `:ok` ops.
    - Raw `{:node-logs ... :cleanliness ... :delete-bucket-node ... :pool-leaders ...}`
      evidence on `:verify-movement-gate-starvation`, `:storm-delete-bucket-verify`,
      `:expand`, `:verify-rebalance`, or `:retire` `:ok` ops.
    - Correlated `:delete-bucket` ops in `history` failing with HTTP 503
      `ServiceUnavailable` or stalling `>= :stall-threshold-ms`.

  Anti-vacuous: returns `:valid? :unknown` when no server log or starvation
  verification evidence (or empty `:node-logs {}`) is observed."
  ([]
   (movement-gate-starvation-checker {}))
  ([opts]
   (let [stall-threshold-ms (long (:stall-threshold-ms opts default-delete-bucket-stall-threshold-ms))
         strict-rpc? (boolean (:strict-scanner-rpc-timeout? opts false))]
     (reify checker/Checker
       (check [_ test history _opts]
         (let [default-leaders (or (seq (:pool-leaders opts)) (pool-leader-nodes test))
               history-stalls (delete-bucket-history-stalls history stall-threshold-ms)
               evidence-ops (filterv #(and (#{:verify-movement-gate-starvation
                                              :storm-delete-bucket-verify
                                              :immediate-post-heal-delete-verify
                                              :expand
                                              :verify-rebalance
                                              :retire} (:f %))
                                           (= :ok (:type %)))
                                     history)
               extracted
               (vec
                (mapcat
                 (fn [op]
                   (let [v (:value op)
                         stage-evidences (when (and (= :expand (:f op))
                                                    (sequential? (:stage-reloads v)))
                                           (vec (keep :movement-gate-starvation (:stage-reloads v))))
                         top-ev (or (:movement-gate-starvation v)
                                    (when (map? v)
                                      (get-in v [:retirement :movement-gate-starvation])))]
                     (cond
                       (seq stage-evidences)
                       (mapv (fn [ev] {:kind :report :value ev}) stage-evidences)

                       (map? top-ev)
                       [{:kind :report :value top-ev}]

                       (and (= :verify-movement-gate-starvation (:f op))
                            (map? v)
                            (contains? v :valid?)
                            (contains? v :log-analysis))
                       [{:kind :report :value v}]

                       (and (map? v) (map? (:node-logs v)))
                       [{:kind :raw :value v}]

                       :else [])))
                 evidence-ops))
               evaluated
               (mapv (fn [{:keys [kind value]}]
                       (if (and (= :report kind)
                                (contains? value :valid?)
                                (contains? value :log-analysis))
                         {:report value :merged-history-stalls? false}
                         {:report (evaluate-movement-gate-starvation
                                   {:node-logs (:node-logs value)
                                    :pool-leaders (or (seq (:pool-leaders value)) default-leaders)
                                    :cleanliness (:cleanliness value)
                                    :delete-bucket-node (:delete-bucket-node value)
                                    :delete-bucket-stalls (vec (concat (:delete-bucket-stalls value) history-stalls))
                                    :stall-threshold-ms stall-threshold-ms
                                    :strict-scanner-rpc-timeout? strict-rpc?})
                          :merged-history-stalls? true}))
                     extracted)
               reports (mapv :report evaluated)
               merged-any-history? (boolean (some :merged-history-stalls? evaluated))
               failed-history-stalls (filterv failed-or-su-delete-stall? history-stalls)
               unmerged-scanner-timeouts
               (when (and (seq history-stalls) (not merged-any-history?))
                 (vec (mapcat #(get-in % [:log-analysis :by-kind :scanner-activity-rpc-timeout]) reports)))
               cross-correlated? (boolean (and (seq unmerged-scanner-timeouts) (seq history-stalls)))
               cross-errors
               (cond-> []
                 cross-correlated?
                 (conj {:type :movement-gate-correlated-starvation
                        :pool-leaders (vec (sort (distinct (concat (map topo/node-name default-leaders)
                                                                   (mapcat :pool-leaders reports)))))
                        :pool-leader-implicated?
                        (let [lset (set (map topo/node-name default-leaders))]
                          (boolean (or (empty? lset)
                                       (some #(contains? lset (:node %)) unmerged-scanner-timeouts)
                                       (some #(let [n (:node %)] (or (nil? n) (contains? lset n))) history-stalls))))
                        :scanner-activity-rpc-timeout-count (count unmerged-scanner-timeouts)
                        :delete-bucket-stall-count (count history-stalls)
                        :usage-persist-timeout-count (reduce + 0 (map :usage-persist-timeout-count reports))
                        :scanner-activity-timeouts (vec (take 6 unmerged-scanner-timeouts))
                        :delete-bucket-stalls (vec (take 6 history-stalls))})

                 (and (not merged-any-history?) (not cross-correlated?) (seq failed-history-stalls))
                 (conj {:type :delete-bucket-service-unavailable-stall
                        :count (count failed-history-stalls)
                        :pool-leaders (vec (sort (map topo/node-name default-leaders)))
                        :pool-leader-implicated?
                        (let [lset (set (map topo/node-name default-leaders))]
                          (boolean (or (empty? lset)
                                       (some #(let [n (:node %)] (or (nil? n) (contains? lset n))) failed-history-stalls))))
                        :stalls (vec (take 10 failed-history-stalls))}))]
           (if (and (empty? reports) (empty? cross-errors))
             {:valid? :unknown
              :reason :missing-movement-gate-starvation-evidence
              :errors []}
             (let [errors (into (vec (mapcat :errors reports)) cross-errors)
                   any-false? (boolean (or (seq errors) (some #(false? (:valid? %)) reports)))
                   any-unknown? (boolean (or (empty? reports) (some #(= :unknown (:valid? %)) reports)))
                   correlated? (boolean (or (some :correlated-starvation? reports) cross-correlated?))
                   scanner-timeouts (reduce + 0 (map :scanner-activity-rpc-timeout-count reports))]
               (cond-> {:valid? (cond
                                  any-false? false
                                  any-unknown? :unknown
                                  :else true)
                        :correlated-starvation? correlated?
                        :pool-leaders (vec (sort (distinct (concat (map topo/node-name default-leaders)
                                                                   (mapcat :pool-leaders reports)))))
                        :usage-persist-timeout-count (reduce + 0 (map :usage-persist-timeout-count reports))
                        :scanner-activity-rpc-timeout-count scanner-timeouts
                        :uncorrelated-scanner-activity-timeouts (if correlated? 0 scanner-timeouts)
                        :delete-bucket-stall-count (+ (reduce + 0 (map :delete-bucket-stall-count reports))
                                                      (if merged-any-history? 0 (count history-stalls)))
                        :evaluations reports
                        :errors errors}
                 (and (not any-false?) any-unknown?)
                 (assoc :reason (or (some :reason reports) :missing-movement-gate-logs)))))))))))

;; ---------------------------------------------------------------------------
;; Bug #22: Delete-Recovery Runtime Stale-Bucket Hints, Immediate Post-Heal
;; `MissingQuorum` Wakeup, Non-Destructive `DeleteBucket` Receipt Settlement &
;; `AdoptCommit` Receipt Authority (`rustfs/rustfs#9942` commit `04a97e686`)
;; ---------------------------------------------------------------------------

(def default-delete-recovery-wake-threshold-ms
  "Maximum allowed post-heal `DeleteBucket` / delete-recovery convergence
  latency (ms) before flagging a Bug #22B `MissingQuorum` wakeup stall.
  Bug #22B fixed returning partitioned peers waking `MissingQuorum` waiters
  immediately without waiting on a 30s backoff timer."
  15000)

(defn bucket-not-empty-error?
  "True when an S3 error (classified map, `[class status code msg]` vector,
  string, or Throwable) represents HTTP 409 `BucketNotEmpty`."
  [err]
  (boolean (s3/bucket-not-empty-error? (normalize-error-map err))))

(defn- dr-opt-long
  [v]
  (cond
    (number? v) (long v)
    (string? v) (try (Long/parseLong (str/trim v)) (catch Throwable _ nil))
    (or (sequential? v) (set? v) (map? v)) (long (count v))
    :else nil))

(defn- dr-first-field
  [m ks]
  (some (fn [k]
          (when (contains? m k)
            [k (get m k)]))
        ks))

(defn- extract-bucket-from-hint
  [entry]
  (cond
    (map? entry)
    (let [b (or (get entry "bucket") (get entry :bucket)
                (get entry "bucket_name") (get entry :bucket-name))]
      (when (and (string? b) (not (str/blank? b)))
        (str/trim b)))

    (string? entry)
    (let [s (str/trim entry)
          idx (str/index-of s "/")]
      (when (and idx (pos? idx))
        (subs s 0 idx)))

    :else nil))

(defn- find-delete-recovery-map
  [doc]
  (when (map? doc)
    (let [metrics (or (get doc "metrics") (:metrics doc))
          nested-keys ["delete_recovery_status" "deleteRecoveryStatus"
                       "delete_recovery" "deleteRecovery"
                       :delete-recovery-status :delete_recovery_status
                       :delete-recovery :delete_recovery]
          nested (some (fn [k]
                         (let [v (get doc k)]
                           (when (map? v) v)))
                       nested-keys)
          in-metrics (when (map? metrics)
                       (some (fn [k]
                               (let [v (get metrics k)]
                                 (when (map? v) v)))
                             nested-keys))
          direct-keys #{"pending_keys" "pendingKeys" :pending-keys :pending_keys
                        "pending_count" "pendingCount" :pending-count
                        "failed" :failed "failed_count" "failedCount" :failed-count
                        "failed_keys" "failedKeys" :failed-keys
                        "missing_quorum_waiters" "missingQuorumWaiters" :missing-quorum-waiters
                        "missing_quorum" "missingQuorum" :missing-quorum
                        "waiting_quorum" "waitingQuorum" :waiting-quorum
                        "outdated_xl_meta" "outdatedXlMeta" :outdated-xl-meta
                        "outdated_xl_meta_errors" "outdatedXlMetaErrors"
                        "adopt_commit_failed" "adoptCommitFailed" :adopt-commit-failed
                        "blocked_delete_generation_conflict" "generation_conflicts"
                        "generationConflicts" :generation-conflicts
                        "dropped_bucket_not_found" "droppedBucketNotFound"
                        "bucket_not_found_dropped" :dropped-bucket-not-found}]
      (or nested
          in-metrics
          (when (some #(contains? doc %) direct-keys)
            doc)))))

(defn parse-delete-recovery-status
  "Decode a `delete_recovery_status` snapshot from an admin HTTP response map
  (`{:status 200 :body ...}` from `/rustfs/admin/v5/scanner?view=DETAIL`), a decoded
  JSON document containing `delete_recovery_status` / `delete_recovery`
  (top-level or under `metrics`), or a direct status map.

  Returns `nil` when HTTP status is non-200 or no recognized delete-recovery
  status fields are present."
  [resp-or-doc]
  (let [http-resp? (and (map? resp-or-doc) (contains? resp-or-doc :status))
        doc (cond
              http-resp?
              (when (== 200 (long (:status resp-or-doc -1)))
                (admin/response-json resp-or-doc))
              (map? resp-or-doc) resp-or-doc
              :else nil)
        dr (find-delete-recovery-map doc)]
    (when (map? dr)
      (let [[_ pending-raw] (dr-first-field dr ["pending_keys" "pendingKeys" :pending-keys :pending_keys
                                                "pending_count" "pendingCount" :pending-count
                                                "pending" :pending])
            [_ failed-raw] (dr-first-field dr ["failed" :failed
                                               "failed_count" "failedCount" :failed-count
                                               "failed_keys" "failedKeys" :failed-keys])
            [_ mq-raw] (dr-first-field dr ["missing_quorum_waiters" "missingQuorumWaiters" :missing-quorum-waiters
                                           "missing_quorum" "missingQuorum" :missing-quorum
                                           "waiting_quorum" "waitingQuorum" :waiting-quorum])
            [_ oxl-raw] (dr-first-field dr ["outdated_xl_meta" "outdatedXlMeta" :outdated-xl-meta
                                            "outdated_xl_meta_errors" "outdatedXlMetaErrors"
                                            "adopt_commit_failed" "adoptCommitFailed" :adopt-commit-failed])
            [_ gen-raw] (dr-first-field dr ["blocked_delete_generation_conflict"
                                            "generation_conflicts" "generationConflicts" :generation-conflicts])
            [_ dropped-raw] (dr-first-field dr ["dropped_bucket_not_found" "droppedBucketNotFound"
                                                "bucket_not_found_dropped" :dropped-bucket-not-found])
            pending-entries (cond
                              (or (sequential? pending-raw) (set? pending-raw)) (vec pending-raw)
                              (map? pending-raw) (vec (keys pending-raw))
                              :else
                              (let [[_ hints] (dr-first-field dr ["hints" :hints "entries" :entries "keys" :keys])]
                                (if (or (sequential? hints) (set? hints)) (vec hints) [])))
            explicit-buckets (let [[_ bs] (dr-first-field dr ["pending_buckets" "pendingBuckets" :pending-buckets
                                                              "buckets" :buckets])]
                               (cond
                                 (or (sequential? bs) (set? bs)) (keep #(when (string? %) (str/trim %)) bs)
                                 (map? bs) (keep (fn [[k v]]
                                                   (when (or (not (number? v)) (pos? (long v)))
                                                     (name k)))
                                                 bs)
                                 :else nil))
            pending-buckets (set (concat explicit-buckets
                                         (keep extract-bucket-from-hint pending-entries)))
            pending-count (long (or (dr-opt-long pending-raw)
                                    (when (seq pending-entries) (count pending-entries))
                                    0))
            failed-count (long (or (dr-opt-long failed-raw) 0))
            mq-count (long (or (dr-opt-long mq-raw) 0))
            oxl-count (long (or (dr-opt-long oxl-raw) 0))
            gen-count (long (or (dr-opt-long gen-raw) 0))
            dropped-count (when (some? dropped-raw) (dr-opt-long dropped-raw))]
        (cond-> {:pending-keys pending-count
                 :failed failed-count
                 :missing-quorum-waiters mq-count
                 :outdated-xl-meta oxl-count
                 :generation-conflicts gen-count
                 :pending-key-entries pending-entries
                 :pending-buckets pending-buckets
                 :raw dr}
          (some? dropped-count) (assoc :dropped-bucket-not-found dropped-count))))))

(defn parse-delete-recovery-status-log-line
  "Extract structured `delete_recovery_status` counters (`:pending-keys`,
  `:failed`, `:missing-quorum-waiters`, `:outdated-xl-meta`, `:bucket`) from a
  server log line (supporting tracing `key=val`, `key: val`, and JSON
  `\"key\": val` formats). Returns `nil` when the line does not carry
  delete-recovery status fields."
  [line]
  (when (and (string? line)
             (re-find #"(?i)delete[_-]recovery(?:[_-]status|[_-]runtime)?" line))
    (let [extract-int (fn [pat]
                        (when-let [[_ n] (re-find pat line)]
                          (parse-long n)))
          pending (extract-int #"(?i)\"?(?:pending_keys|pendingKeys)\"?\s*[:=]\s*(\d+)")
          failed (extract-int #"(?i)\"?(?:failed|failed_count|failedCount|failed_keys|failedKeys)\"?\s*[:=]\s*(\d+)")
          mq (extract-int #"(?i)\"?(?:missing_quorum_waiters|missingQuorumWaiters|missing_quorum|missingQuorum)\"?\s*[:=]\s*(\d+)")
          oxl (extract-int #"(?i)\"?(?:outdated_xl_meta|outdatedXlMeta|adopt_commit_failed|adoptCommitFailed)\"?\s*[:=]\s*(\d+)")
          bucket (when-let [[_ b] (re-find #"(?i)\"?bucket(?:_name)?\"?\s*[:=]\s*\"?([A-Za-z0-9._-]+)\"?" line)]
                   b)]
      (when (or (some? pending) (some? failed) (some? mq) (some? oxl))
        (cond-> {}
          (some? pending) (assoc :pending-keys pending)
          (some? failed) (assoc :failed failed)
          (some? mq) (assoc :missing-quorum-waiters mq)
          (some? oxl) (assoc :outdated-xl-meta oxl)
          bucket (assoc :bucket bucket))))))

(defn- extract-log-bucket
  [line]
  (or (when-let [[_ b] (re-find #"(?i)\"?bucket(?:_name)?\"?\s*[:=]\s*\"?([A-Za-z0-9._-]+)\"?" line)]
        b)
      (when-let [[_ b] (re-find #"(?i)\b(?:on|in|for)\s+bucket\s+\"?([A-Za-z0-9._-]+)\"?" line)]
        b)))

(defn- bucket-not-empty-log-anomaly?
  "True only when `line` logs a genuine `BucketNotEmpty` error/rejection
  (excluding negated/avoided/zero-count mentions, expected non-empty live-object
  rejections without orphan/stale-xl.meta markers, informational non-error
  mentions, and errors explicitly naming a bucket outside `deleted-set`)."
  [line deleted-set]
  (let [trimmed (str/trim (str line))]
    (boolean
     (when (re-find #"(?i)\bBucketNotEmpty\b" trimmed)
       (let [has-orphan-or-stale? (boolean (re-find #"(?i)(?:orphan[_ -]?directory|stale[_ -]?xl\.?meta|unsettled.{0,40}receipt)" trimmed))
             benign-negation?
             (boolean
              (or (re-find #"(?i)\b(?:avoid(?:ed|ing)?|prevent(?:ed|ing)?|without|zero|no|not|resolved|cleared|expected|benign|suppressed|ignored)\s+(?:a\s+|any\s+|409\s+)?BucketNotEmpty\b"
                           trimmed)
                  (re-find #"(?i)\bBucketNotEmpty\s*(?:errors?\s*)?(?:count\s*)?[:=]\s*0\b|\b\"?(?:bucket_not_empty|bucketNotEmpty)\"?\s*[:=]\s*0\b"
                           trimmed)
                  (re-find #"(?i)\bBucketNotEmpty\b.{0,60}\b(?:avoided|prevented|resolved|cleared|expected|benign|not\s+triggered|did\s+not\s+occur)\b"
                           trimmed)
                  (and (not has-orphan-or-stale?)
                       (re-find #"(?i)\b(?:non-?empty\s+bucket.{0,60}(?:live\s+objects?|active\s+(?:objects?|keys?)|still\s+has|contains)|(?:live|active)\s+(?:objects?|keys?)\s+remain.{0,60}BucketNotEmpty)\b"
                                trimmed))))
             error-context?
             (boolean
              (re-find #"(?i)\b(?:(?:error|err)(?!\s+code\b)|warn|warning|fail(?:ed|ing|ure)?|409|reject(?:ed|ing)?|refus(?:ed|ing)?|return(?:ed|ing)?|block(?:ed|ing)?|orphan|stale)\b"
                       trimmed))
             bucket (extract-log-bucket trimmed)
             other-bucket? (and (seq deleted-set)
                                (string? bucket)
                                (not (contains? deleted-set bucket)))]
         (and error-context?
              (not benign-negation?)
              (not other-bucket?)))))))

(defn- classify-delete-recovery-log-line
  [node line {:keys [deleted-set post-heal?]}]
  (let [trimmed (str/trim line)
        status-fields (parse-delete-recovery-status-log-line trimmed)
        has-dr? (boolean (re-find #"(?i)delete[_-]recovery" trimmed))
        has-bnf? (boolean (re-find #"(?i)\b(?:BucketNotFound|NoSuchBucket)\b" trimmed))
        clean-drop? (boolean (re-find #"(?i)\b(?:drop(?:ping|ped)?|discard(?:ing|ed)?|evict(?:ing|ed)?|prun(?:e|ing|ed)|clear(?:ing|ed)?|ignor(?:e|ing|ed)|cleanly)\b" trimmed))
        spin-marker? (boolean (re-find #"(?i)\b(?:retry(?:ing)?|re-?queue(?:d|ing)?|spin(?:ning)?|backoff|leaked?|stuck|loop(?:ing)?)\b|\"?(?:pending_keys|pendingKeys|failed|failed_count|failedCount)\"?\s*[:=]\s*[1-9]\d*" trimmed))
        has-mq? (boolean (re-find #"(?i)missing[_ -]?quorum" trimmed))
        clean-mq-wakeup? (and has-mq?
                              (boolean (re-find #"(?i)\b(?:wak(?:e|ing|ened)|woke|notify(?:ing)?|notified|signal(?:ing|ed)?|bypass(?:ing|ed)?|skip(?:ping|ped)?|clear(?:ed|ing)?|resolved)\b" trimmed))
                              (not (re-find #"(?i)\b(?:not\s+woken|failed\s+to\s+wake|timed?\s*out|stuck|stall(?:ed)?|backoff\s+exhausted)\b" trimmed)))
        zero-mq-waiters? (boolean (re-find #"(?i)\"?(?:missing_quorum_waiters|missingQuorumWaiters|missing_quorum|missingQuorum)\"?\s*[:=]\s*0\b" trimmed))
        mq-backoff-stall? (and has-mq?
                               (not clean-mq-wakeup?)
                               (not zero-mq-waiters?)
                               (boolean (re-find #"(?i)(?:missing[_ -]?quorum.{0,160}(?:30\s*s\b|30000\s*ms|backoff|sleep(?:ing)?|timed?\s*out|timeout|stuck|stall(?:ed)?|not\s+woken|retry\s+after\s+(?:[2-9]\d|\d{3,})\s*s)|(?:30\s*s\b|30000\s*ms|backoff|sleep(?:ing)?|timed?\s*out|stuck|stall(?:ed)?).{0,120}missing[_ -]?quorum)" trimmed)))
        post-heal-mq? (and has-mq? post-heal? (not clean-mq-wakeup?) (not zero-mq-waiters?) (not mq-backoff-stall?))
        transient-mq? (and has-mq? (not post-heal?) (not clean-mq-wakeup?) (not zero-mq-waiters?) (not mq-backoff-stall?))
        bne-bad? (bucket-not-empty-log-anomaly? trimmed deleted-set)
        has-orphan-or-stale? (boolean (re-find #"(?i)(?:orphan[_ -]?directory|stale[_ -]?xl\.?meta)" trimmed))
        orphan-failure? (and has-orphan-or-stale?
                             (not (re-find #"(?i)\b(?:settled|cleaned|removed|pruned|resolved)\b.{0,80}\b(?:cleanly|non-?destructively|without\s+BucketNotEmpty|avoid(?:ed|ing)?\s+BucketNotEmpty)\b" trimmed))
                             (boolean (re-find #"(?i)\b(?:bucket[_ -]?not[_ -]?empty|409|fail(?:ed|ing|ure)?|error|block(?:ed|ing)?|unable|cannot|refus(?:ed|ing)|unsettled|leftover|remained?|stuck|not\s+empty)\b" trimmed)))
        outdated-xlmeta-bad? (or (and (boolean (re-find #"(?i)\boutdated[_ -]?xl[_ -]?meta\b" trimmed))
                                      (not (re-find #"(?i)\b(?:avoid(?:ed|ing)?|prevent(?:ed|ing)?|zero\s+outdated|no\s+outdated|0\s+outdated)\b|\"?(?:outdated_xl_meta|outdatedXlMeta)\"?\s*[:=]\s*0\b" trimmed)))
                                 (and (boolean (re-find #"(?i)\badopt[_ -]?commit\b" trimmed))
                                      (boolean (re-find #"(?i)\b(?:fail(?:ed|ing|ure)?|error|loop(?:ing)?|retry(?:ing)?|outdated[_ -]?xl[_ -]?meta|authority\s+mismatch|receipt[_ -]?authority.{0,40}(?:mismatch|missing|invalid|conflict|wrong)|stuck|abort(?:ed)?|blocked)\b" trimmed)))
                                 (pos? (:outdated-xl-meta status-fields 0)))
        witness-conflict-bad? (or (boolean (re-find #"(?i)blocked_delete_generation_conflict|DeleteRecoveryLegacyAmbiguous" trimmed))
                                  (and (boolean (re-find #"(?i)(?:witness.{0,60}null.{0,40}generation|null[_ -]?generation.{0,60}conflict|receipt[_ -]?authority.{0,60}(?:mismatch|conflict))" trimmed))
                                       (boolean (re-find #"(?i)\b(?:fail(?:ed|ing|ure)?|error|warn|blocked|loop(?:ing)?|unclassified|ambiguous|outdated[_ -]?xl[_ -]?meta|stuck|retry(?:ing)?)\b" trimmed))
                                       (not (re-find #"(?i)\b(?:classified|handled|resolved|settled)\b.{0,80}\bcleanly\b" trimmed))))
        explicit-pending-leak? (boolean (re-find #"(?i)(?:delete[_-]recovery.{0,120}leaked.{0,60}pending[_-]?keys|leaked.{0,40}pending[_-]?keys)" trimmed))
        status-leaked-pending? (and (pos? (:pending-keys status-fields 0))
                                    (or post-heal?
                                        (and (seq deleted-set)
                                             (contains? deleted-set (:bucket status-fields)))))
        anomalies (cond-> []
                    (pos? (:failed status-fields 0))
                    (conj (cond-> {:node node
                                   :kind :delete-recovery-status-zombie-failed
                                   :failed (:failed status-fields)
                                   :line trimmed}
                            (some? (:pending-keys status-fields)) (assoc :pending-keys (:pending-keys status-fields))
                            (:bucket status-fields) (assoc :bucket (:bucket status-fields))))

                    (or status-leaked-pending? explicit-pending-leak?)
                    (conj (cond-> {:node node
                                   :kind :delete-recovery-status-leaked-pending-keys
                                   :line trimmed}
                            (some? (:pending-keys status-fields)) (assoc :pending-keys (:pending-keys status-fields))
                            (:bucket status-fields) (assoc :bucket (:bucket status-fields))))

                    (and has-dr? has-bnf? (or spin-marker? (not clean-drop?)))
                    (conj {:node node :kind :stale-bucket-hint-spin :line trimmed})

                    mq-backoff-stall?
                    (conj {:node node :kind :missing-quorum-backoff-stall :line trimmed})

                    (or post-heal-mq? (and post-heal? (pos? (:missing-quorum-waiters status-fields 0))))
                    (conj {:node node :kind :post-heal-missing-quorum :line trimmed})

                    bne-bad?
                    (conj {:node node :kind :bucket-not-empty :line trimmed})

                    orphan-failure?
                    (conj {:node node :kind :unsettled-orphan-directory-or-stale-xlmeta :line trimmed})

                    outdated-xlmeta-bad?
                    (conj {:node node :kind :adopt-commit-outdated-xlmeta-loop :line trimmed})

                    witness-conflict-bad?
                    (conj {:node node :kind :witness-null-generation-conflict :line trimmed}))]
    {:anomalies anomalies
     :status-sample (when status-fields (assoc status-fields :node node :line trimmed))
     :transient-missing-quorum (when transient-mq? {:node node :line trimmed})}))

(defn analyze-delete-recovery-runtime-logs
  "Scan per-node server log map `{node log-text}` for Bug #22A/B/C/D
  delete-recovery regressions (`rustfs/rustfs#9942` commit `04a97e686`):
    - Bug #22A: stale `delete_recovery_runtime` hints spinning on
      `BucketNotFound`, zombie `delete_recovery_status` `failed > 0`, or leaked
      `pending_keys` (benign hint-drop / `pending_keys=0 failed=0` lines pass).
    - Bug #22B: `MissingQuorum` 30s backoff stalls or post-heal `MissingQuorum`
      persistence (benign peer-reconnect wakeup lines and transient partition-era
      `MissingQuorum` waits pass in default mode).
    - Bug #22C: `409 BucketNotEmpty` or unsettled `orphan_directory` / stale
      `xl.meta` blocking `DeleteBucket` (benign non-destructive settlement logs
      and benign `BucketNotEmpty` mentions pass).
    - Bug #22D: `AdoptCommit` receipt-authority failures / `OutdatedXLMeta`
      loops and unclassified witness-only null generation conflicts (benign
      per-copy authority selection and clean conflict classification pass).

  Optional `opts`:
    - `:deleted-buckets`: seq/set of deleted or retired bucket names
    - `:post-heal?`: when `true`, fail closed on any `MissingQuorum` wait or
      `pending_keys > 0` observed after partition heal / bucket deletion.

  Empty or unavailable log maps never report `:clean? true`."
  ([node->logs]
   (analyze-delete-recovery-runtime-logs node->logs nil))
  ([node->logs {:keys [deleted-buckets post-heal?] :or {post-heal? false}}]
   (let [deleted-set (set (keep #(when (and (string? %) (not (str/blank? %))) (str/trim %))
                                (or deleted-buckets [])))
         {:keys [valid unavailable]} (normalize-log-entries node->logs)
         per-node
         (for [[n log-text] valid
               :let [classified (mapv #(classify-delete-recovery-log-line
                                        n % {:deleted-set deleted-set :post-heal? post-heal?})
                                      (str/split-lines log-text))
                     line-anomalies (vec (mapcat :anomalies classified))
                     samples (vec (keep :status-sample classified))
                     transient-mqs (vec (keep :transient-missing-quorum classified))
                     final-sample (last samples)
                     already-flagged-final?
                     (and final-sample
                          (some #(and (= :delete-recovery-status-leaked-pending-keys (:kind %))
                                      (= (:line final-sample) (:line %)))
                                line-anomalies))
                     extra-final (when (and (not post-heal?)
                                            final-sample
                                            (pos? (:pending-keys final-sample 0))
                                            (not already-flagged-final?))
                                   [(cond-> {:node n
                                             :kind :delete-recovery-status-leaked-pending-keys
                                             :pending-keys (:pending-keys final-sample)
                                             :final-status? true
                                             :line (:line final-sample)}
                                      (:bucket final-sample) (assoc :bucket (:bucket final-sample)))])]]
           {:node n
            :anomalies (into line-anomalies extra-final)
            :samples samples
            :final-sample final-sample
            :transient-mqs transient-mqs})
         anomalies (vec (mapcat :anomalies per-node))
         transient-mqs (vec (mapcat :transient-mqs per-node))
         by-kind (merge {:delete-recovery-status-zombie-failed []
                         :delete-recovery-status-leaked-pending-keys []
                         :stale-bucket-hint-spin []
                         :missing-quorum-backoff-stall []
                         :post-heal-missing-quorum []
                         :bucket-not-empty []
                         :unsettled-orphan-directory-or-stale-xlmeta []
                         :adopt-commit-outdated-xlmeta-loop []
                         :witness-null-generation-conflict []}
                        (update-vals (group-by :kind anomalies) vec))
         status-samples-by-node (into {} (for [{:keys [node samples]} per-node :when (seq samples)]
                                           [node samples]))
         final-status-by-node (into {} (for [{:keys [node final-sample]} per-node :when final-sample]
                                         [node final-sample]))]
     {:clean? (and (pos? (count valid)) (empty? unavailable) (empty? anomalies))
      :has-logs? (pos? (count valid))
      :node-count (count valid)
      :unavailable-nodes unavailable
      :anomaly-count (count anomalies)
      :by-kind by-kind
      :status-samples-by-node status-samples-by-node
      :final-status-by-node final-status-by-node
      :transient-partition-missing-quorum-count (count transient-mqs)
      :transient-partition-missing-quorum transient-mqs
      :affected-nodes (vec (sort (distinct (map :node anomalies))))
      :anomalies anomalies})))

(defn- normalize-status-entries
  [raw]
  (cond
    (nil? raw) []
    (and (sequential? raw) (not (map? raw))) (vec raw)
    :else [raw]))

(defn evaluate-delete-recovery-convergence
  "Pure fail-closed evaluator for Bug #22A/B/C/D (`rustfs/rustfs#9942` commit
  `04a97e686`):
    - Bug #22A: stale `delete_recovery_runtime` hints dropped cleanly on
      `BucketNotFound`; zero zombie `delete_recovery_status` `failed > 0` and
      zero leaked `pending_keys` across all nodes.
    - Bug #22B: returning partitioned peers immediately wake `MissingQuorum`
      waiters without waiting on 30s backoff (enforced via latency bound
      `:wake-latency-threshold-ms`, post-heal `MissingQuorum` checks, and
      `missing_quorum_waiters == 0`).
    - Bug #22C: ordinary `DeleteBucket` immediately after partition heal settles
      pending delete-recovery receipts (`orphan_directory` / stale `xl.meta`)
      non-destructively without `409 BucketNotEmpty` and without harming sibling
      live objects (`:control-object-intact?`).
    - Bug #22D: `AdoptCommit` selects per-copy matching receipt authority and
      classifies witness-only null generation conflicts cleanly instead of
      looping on `OutdatedXLMeta`.

  Anti-vacuous: never passes silently on empty `{}` inputs, empty `:node-logs {}`,
  empty `:post-heal-node-logs {}`, or `/scanner/status` responses lacking
  `delete_recovery_status` (returns `:valid? :unknown`, or `:valid? false` when
  `:require-status? true` or `:require-cleanliness? true`)."
  [{:keys [cleanliness cross-node-absent? control-object-intact?
           deleted-buckets delete-recovery-statuses scanner-statuses
           node-logs post-heal-node-logs post-delete-node-logs
           post-heal-convergence-ms wake-latency-threshold-ms
           require-cleanliness? require-status? strict-missing-quorum?]
    :or {wake-latency-threshold-ms default-delete-recovery-wake-threshold-ms
         require-cleanliness? false
         require-status? false
         strict-missing-quorum? false}
    :as input}]
  (let [deleted-set (set (keep #(when (and (string? %) (not (str/blank? %))) (str/trim %))
                               (concat deleted-buckets
                                       (when (and (map? cleanliness) (string? (:bucket cleanliness)))
                                         [(:bucket cleanliness)]))))
        status-supplied? (or (some? delete-recovery-statuses) (some? scanner-statuses))
        raw-statuses (or delete-recovery-statuses scanner-statuses)
        status-audit
        (for [[node raw-val] (sort-by (comp topo/node-name key) (or raw-statuses {}))
              :let [n (topo/node-name node)
                    entries (normalize-status-entries raw-val)
                    http-failures (vec (keep (fn [entry]
                                               (when (and (map? entry)
                                                          (contains? entry :status)
                                                          (not= 200 (long (:status entry -1))))
                                                 {:node n :status (:status entry) :error (:error entry)}))
                                             entries))
                    parsed-entries (vec (keep parse-delete-recovery-status entries))
                    final-parsed (last parsed-entries)
                    missing-block? (and (empty? http-failures) (empty? parsed-entries))
                    max-failed (reduce max 0 (map :failed parsed-entries))
                    max-oxl (reduce max 0 (map :outdated-xl-meta parsed-entries))
                    max-gen (reduce max 0 (map :generation-conflicts parsed-entries))
                    final-pending (long (or (:pending-keys final-parsed) 0))
                    final-mq (long (or (:missing-quorum-waiters final-parsed) 0))
                    leaked-buckets (vec (sort (set/intersection deleted-set (or (:pending-buckets final-parsed) #{}))))]]
          {:node n
           :http-failures http-failures
           :missing-block? missing-block?
           :parsed final-parsed
           :poll-count (count parsed-entries)
           :max-failed max-failed
           :final-pending final-pending
           :final-mq final-mq
           :max-oxl max-oxl
           :max-gen max-gen
           :leaked-buckets leaked-buckets})
        unavailable-status-nodes (vec (mapcat :http-failures status-audit))
        missing-status-nodes (vec (keep #(when (:missing-block? %) (:node %)) status-audit))
        zombie-failed-status (vec (keep (fn [{:keys [node max-failed parsed]}]
                                          (when (pos? max-failed)
                                            {:node node :failed max-failed :pending-keys (:pending-keys parsed 0)}))
                                        status-audit))
        leaked-pending-status (vec (keep (fn [{:keys [node final-pending leaked-buckets parsed]}]
                                           (when (or (pos? final-pending) (seq leaked-buckets))
                                             {:node node
                                              :pending-keys final-pending
                                              :leaked-buckets leaked-buckets
                                              :pending-key-entries (vec (take 10 (:pending-key-entries parsed)))}))
                                         status-audit))
        stalled-mq-status (vec (keep (fn [{:keys [node final-mq]}]
                                       (when (pos? final-mq)
                                         {:node node :missing-quorum-waiters final-mq}))
                                     status-audit))
        oxl-status (vec (keep (fn [{:keys [node max-oxl]}]
                                (when (pos? max-oxl)
                                  {:node node :outdated-xl-meta max-oxl}))
                              status-audit))
        gen-status (vec (keep (fn [{:keys [node max-gen]}]
                                (when (pos? max-gen)
                                  {:node node :generation-conflicts max-gen}))
                              status-audit))
        status-by-node (into {} (for [{:keys [node parsed]} status-audit :when parsed] [node parsed]))
        full-log-analysis (when (map? node-logs)
                            (analyze-delete-recovery-runtime-logs
                             node-logs
                             {:deleted-buckets deleted-set :post-heal? strict-missing-quorum?}))
        merged-post-heal-logs (cond
                                (and (map? post-heal-node-logs) (map? post-delete-node-logs))
                                (merge-with #(str %1 "\n" %2) post-heal-node-logs post-delete-node-logs)
                                (map? post-heal-node-logs) post-heal-node-logs
                                (map? post-delete-node-logs) post-delete-node-logs
                                :else nil)
        post-heal-log-analysis (when (map? merged-post-heal-logs)
                                 (analyze-delete-recovery-runtime-logs
                                  merged-post-heal-logs
                                  {:deleted-buckets deleted-set :post-heal? true}))
        unavailable-logs (vec (concat (:unavailable-nodes full-log-analysis)
                                      (:unavailable-nodes post-heal-log-analysis)))
        combine-kind (fn [k]
                       (vec (concat (get-in full-log-analysis [:by-kind k])
                                    (get-in post-heal-log-analysis [:by-kind k]))))
        log-zombie-failed (combine-kind :delete-recovery-status-zombie-failed)
        log-leaked-pending (combine-kind :delete-recovery-status-leaked-pending-keys)
        log-stale-spin (combine-kind :stale-bucket-hint-spin)
        log-mq-backoff (combine-kind :missing-quorum-backoff-stall)
        log-post-heal-mq (combine-kind :post-heal-missing-quorum)
        log-bne (combine-kind :bucket-not-empty)
        log-orphan (combine-kind :unsettled-orphan-directory-or-stale-xlmeta)
        log-oxl (combine-kind :adopt-commit-outdated-xlmeta-loop)
        log-witness (combine-kind :witness-null-generation-conflict)
        bne-cleanliness? (and (map? cleanliness)
                              (or (true? (:bucket-not-empty? cleanliness))
                                  (bucket-not-empty-error? (:delete-error cleanliness))))
        su-cleanliness? (and (map? cleanliness)
                             (or (true? (:service-unavailable? cleanliness))
                                 (service-unavailable-error? (:delete-error cleanliness))))
        delete-dur-ms (when (and (map? cleanliness) (number? (:delete-bucket-duration-ms cleanliness)))
                        (long (:delete-bucket-duration-ms cleanliness)))
        conv-ms (when (number? post-heal-convergence-ms) (long post-heal-convergence-ms))
        slow-delete-wake-stall? (and (not su-cleanliness?)
                                     (number? delete-dur-ms)
                                     (>= delete-dur-ms wake-latency-threshold-ms))
        slow-conv-wake-stall? (and (not su-cleanliness?)
                                   (number? conv-ms)
                                   (>= conv-ms wake-latency-threshold-ms))
        status-missing? (or (and status-supplied? (empty? raw-statuses))
                            (seq missing-status-nodes))
        errors
        (cond-> []
          ;; Log collection availability errors
          (seq unavailable-logs)
          (conj {:type :delete-recovery-logs-unavailable
                 :nodes unavailable-logs})

          ;; Bug #22C: Immediate post-heal DeleteBucket cleanliness & non-destructive settlement
          (and require-cleanliness? (not (map? cleanliness)))
          (conj {:type :missing-delete-bucket-cleanliness})

          bne-cleanliness?
          (conj {:type :delete-bucket-not-empty
                 :bucket (:bucket cleanliness)
                 :remaining-objects (:remaining-objects cleanliness 0)
                 :remaining-versions (:remaining-versions cleanliness 0)
                 :unsettled-receipts-suspected?
                 (and (zero? (long (:remaining-objects cleanliness 0)))
                      (zero? (long (:remaining-versions cleanliness 0))))
                 :error (:delete-error cleanliness)})

          (and (map? cleanliness)
               (not bne-cleanliness?)
               (not (true? (:delete-bucket-ok? cleanliness))))
          (conj {:type :delete-bucket-failed
                 :bucket (:bucket cleanliness)
                 :error (:delete-error cleanliness)})

          (and (map? cleanliness)
               (or (pos? (long (:remaining-objects cleanliness 0)))
                   (pos? (long (:remaining-versions cleanliness 0)))))
          (conj {:type :phantom-objects-after-purge
                 :bucket (:bucket cleanliness)
                 :remaining-objects (:remaining-objects cleanliness 0)
                 :remaining-versions (:remaining-versions cleanliness 0)})

          (and (map? cleanliness)
               (true? (:delete-bucket-ok? cleanliness))
               (false? (:absent-after-delete? cleanliness)))
          (conj {:type :bucket-present-after-delete :bucket (:bucket cleanliness)})

          (false? cross-node-absent?)
          (conj {:type :bucket-resurrected-on-peer-node :bucket (:bucket cleanliness)})

          (false? control-object-intact?)
          (conj {:type :destructive-delete-recovery-settlement
                 :bucket (:bucket cleanliness)})

          (seq log-bne)
          (conj {:type :bucket-not-empty-log-anomaly
                 :count (count log-bne)
                 :anomalies (vec (take 10 log-bne))})

          (seq log-orphan)
          (conj {:type :unsettled-orphan-directory-or-stale-xlmeta
                 :count (count log-orphan)
                 :anomalies (vec (take 10 log-orphan))})

          ;; Bug #22A: Stale hints dropped on BucketNotFound; zero zombie failed > 0 or leaked pending_keys
          (and require-status? (or (empty? raw-statuses) (seq missing-status-nodes)))
          (conj (cond-> {:type :missing-delete-recovery-status}
                  (seq missing-status-nodes) (assoc :nodes missing-status-nodes)))

          (seq unavailable-status-nodes)
          (conj {:type :delete-recovery-status-unavailable
                 :nodes unavailable-status-nodes})

          (or (seq zombie-failed-status) (seq log-zombie-failed))
          (conj {:type :delete-recovery-status-zombie-failed
                 :status-nodes zombie-failed-status
                 :log-anomalies (vec (take 10 log-zombie-failed))})

          (or (seq leaked-pending-status) (seq log-leaked-pending))
          (conj {:type :delete-recovery-leaked-pending-keys
                 :deleted-buckets (vec (sort deleted-set))
                 :status-nodes leaked-pending-status
                 :log-anomalies (vec (take 10 log-leaked-pending))})

          (seq log-stale-spin)
          (conj {:type :stale-bucket-hint-spin
                 :count (count log-stale-spin)
                 :anomalies (vec (take 10 log-stale-spin))})

          ;; Bug #22B: Returning peers wake MissingQuorum waiters immediately without 30s backoff
          (or slow-delete-wake-stall? slow-conv-wake-stall? (seq stalled-mq-status))
          (conj (cond-> {:type :delete-recovery-missing-quorum-wakeup-stall
                         :threshold-ms wake-latency-threshold-ms}
                  (number? delete-dur-ms) (assoc :delete-bucket-duration-ms delete-dur-ms)
                  (number? conv-ms) (assoc :post-heal-convergence-ms conv-ms)
                  (seq stalled-mq-status) (assoc :status-nodes stalled-mq-status)))

          (seq log-mq-backoff)
          (conj {:type :missing-quorum-backoff-stall
                 :count (count log-mq-backoff)
                 :anomalies (vec (take 10 log-mq-backoff))})

          (seq log-post-heal-mq)
          (conj {:type :post-heal-missing-quorum
                 :count (count log-post-heal-mq)
                 :anomalies (vec (take 10 log-post-heal-mq))})

          ;; Bug #22D: AdoptCommit receipt authority & witness-only null generation conflicts
          (or (seq oxl-status) (seq log-oxl))
          (conj {:type :adopt-commit-outdated-xlmeta-loop
                 :status-nodes oxl-status
                 :log-anomalies (vec (take 10 log-oxl))})

          (or (seq gen-status) (seq log-witness))
          (conj {:type :witness-null-generation-conflict
                 :status-nodes gen-status
                 :log-anomalies (vec (take 10 log-witness))}))
        has-full-logs? (boolean (:has-logs? full-log-analysis))
        has-post-heal-logs? (boolean (:has-logs? post-heal-log-analysis))
        has-any-evidence? (boolean (or (map? cleanliness)
                                       (seq status-by-node)
                                       has-full-logs?
                                       has-post-heal-logs?))
        inconclusive-reason
        (when (empty? errors)
          (cond
            (not has-any-evidence?) :missing-delete-recovery-evidence
            status-missing? :missing-delete-recovery-status
            (and (contains? input :node-logs) (some? node-logs) (not has-full-logs?)) :missing-delete-recovery-logs
            (and (some? merged-post-heal-logs) (not has-post-heal-logs?)) :missing-post-heal-node-logs
            :else nil))]
    (cond-> {:valid? (cond
                       (seq errors) false
                       inconclusive-reason :unknown
                       :else true)
             :deleted-buckets (vec (sort deleted-set))
             :wake-latency-threshold-ms wake-latency-threshold-ms
             :delete-bucket-duration-ms delete-dur-ms
             :post-heal-convergence-ms conv-ms
             :status-by-node status-by-node
             :missing-status-nodes missing-status-nodes
             :zombie-failed-count (+ (reduce + 0 (map :failed zombie-failed-status))
                                     (count log-zombie-failed))
             :leaked-pending-keys-count (+ (reduce + 0 (map :pending-keys leaked-pending-status))
                                           (count log-leaked-pending))
             :missing-quorum-waiter-count (reduce + 0 (map :missing-quorum-waiters stalled-mq-status))
             :outdated-xl-meta-count (+ (reduce + 0 (map :outdated-xl-meta oxl-status))
                                        (count log-oxl))
             :transient-partition-missing-quorum-count (long (or (:transient-partition-missing-quorum-count full-log-analysis) 0))
             :log-analysis full-log-analysis
             :post-heal-log-analysis post-heal-log-analysis
             :errors errors}
      inconclusive-reason (assoc :reason inconclusive-reason))))

(def ^:private nemesis-fault-start->kind
  {:start-partition :partition
   :start-asym-partition :asym-partition
   :start-site-wan-partition :site-wan-partition
   :isolate-stale-node :stale-node
   :fail-drive :drive
   :readonly-drive :drive-ro
   :kill :kill
   :pause :pause
   :crash-all :crash-all
   :start-packet :packet
   :start-slow-disk :slow-disk
   :fill-disk :disk-full
   :start-site-wan-clog :site-wan-clog
   :start-slow-lock-peer :slow-lock-peer})

(def ^:private nemesis-fault-stop->kind
  {:stop-partition :partition
   :stop-asym-partition :asym-partition
   :stop-site-wan-partition :site-wan-partition
   :rejoin-stale-node :stale-node
   :restore-drive :drive
   :restore-readonly-drive :drive-ro
   :start :kill
   :resume :pause
   :restart-all :crash-all
   :stop-packet :packet
   :stop-slow-disk :slow-disk
   :clear-disk-full :disk-full
   :stop-site-wan-clog :site-wan-clog
   :stop-slow-lock-peer :slow-lock-peer})

(def ^:private nemesis-partition-start-fs
  #{:start-partition :start-asym-partition :start-site-wan-partition :isolate-stale-node})

(def ^:private nemesis-partition-stop-fs
  #{:stop-partition :stop-asym-partition :stop-site-wan-partition :rejoin-stale-node})

(defn- nemesis-op-skipped?
  [op]
  (let [v (:value op)]
    (boolean
     (or (:error op)
         (and (map? v) (true? (:skipped? v)))
         (#{:already-partitioned :no-partition :not-partitioned} v)))))

(defn- delete-bucket-history-bug22-errors
  [history wake-latency-threshold-ms]
  (loop [open {}
         active-faults #{}
         post-heal-window? false
         errs []
         [op & more] history]
    (if-not op
      errs
      (if (= :nemesis (:process op))
        (let [f (:f op)
              start-kind (get nemesis-fault-start->kind f)
              stop-kind (get nemesis-fault-stop->kind f)]
          (cond
            (= :wait-cluster-ready f)
            (recur open #{} true errs more)

            (and start-kind (not (nemesis-op-skipped? op)))
            ;; A subsequent partition/outage ends any previous post-heal window
            ;; and taints any in-flight :delete-bucket ops as overlapping a fault.
            (let [open' (update-vals open #(assoc % :overlapped-fault? true))]
              (recur open' (conj active-faults start-kind) false errs more))

            stop-kind
            (let [active' (disj active-faults stop-kind)]
              (recur open active' (empty? active') errs more))

            :else
            (recur open active-faults post-heal-window? errs more)))
        (if (not= :delete-bucket (:f op))
          (recur open active-faults post-heal-window? errs more)
          (case (:type op)
            :invoke
            (recur (assoc open (:process op)
                          {:op op
                           :invoked-post-heal? (and post-heal-window? (empty? active-faults))
                           :overlapped-fault? (boolean (seq active-faults))})
                   active-faults post-heal-window? errs more)

            (let [inv-rec (get open (:process op))
                  inv (:op inv-rec)
                  v (:value op)
                  err (or (:error op) (when (map? v) (:delete-error v)))
                  bne? (or (and (map? v) (true? (:bucket-not-empty? v)))
                           (bucket-not-empty-error? err))
                  su? (or (and (map? v) (true? (:service-unavailable? v)))
                          (service-unavailable-error? err))
                  dur-ms (or (when (and (map? v) (number? (:duration-ms v))) (long (:duration-ms v)))
                             (when (and (map? v) (number? (:delete-bucket-duration-ms v))) (long (:delete-bucket-duration-ms v)))
                             (when (and (number? (:time inv)) (number? (:time op)) (>= (:time op) (:time inv)))
                               (quot (- (long (:time op)) (long (:time inv))) 1000000)))
                  overlapped-fault? (or (true? (:overlapped-fault? inv-rec))
                                        (boolean (seq active-faults)))
                  post-heal? (and (not overlapped-fault?)
                                  (or (true? (:invoked-post-heal? inv-rec))
                                      (and (map? v) (true? (:post-heal? v)))
                                      (and (map? (:value inv)) (true? (:post-heal? (:value inv))))))
                  bucket (or (when (map? v) (:bucket v))
                             (when (map? (:value inv)) (:bucket (:value inv))))
                  node (some-> (or (when (map? v) (:node v))
                                   (when (map? (:value inv)) (:node (:value inv))))
                               topo/node-name)
                  new-errs (cond-> errs
                             bne?
                             (conj (cond-> {:type :delete-bucket-not-empty
                                            :source :history
                                            :error err}
                                     bucket (assoc :bucket bucket)
                                     node (assoc :node node)))

                             (and post-heal? (not su?) (number? dur-ms) (>= dur-ms wake-latency-threshold-ms))
                             (conj (cond-> {:type :delete-recovery-missing-quorum-wakeup-stall
                                            :source :history
                                            :delete-bucket-duration-ms dur-ms
                                            :threshold-ms wake-latency-threshold-ms}
                                     bucket (assoc :bucket bucket)
                                     node (assoc :node node))))]
              (recur (dissoc open (:process op))
                     active-faults post-heal-window? new-errs more))))))))

(defn delete-recovery-convergence-checker
  "Standalone fail-closed Jepsen checker verifying Bug #22A/B/C/D invariants
  (`rustfs/rustfs#9942` commit `04a97e686`):
    - Bug #22A: stale `delete_recovery_runtime` hints dropped cleanly on
      `BucketNotFound`; zero zombie `delete_recovery_status` `failed > 0` and
      zero leaked `pending_keys`.
    - Bug #22B: returning partitioned peers immediately wake `MissingQuorum`
      waiters without waiting 30s backoff.
    - Bug #22C: ordinary `DeleteBucket` immediately after minority partition
      heal settles `orphan_directory` / stale `xl.meta` non-destructively
      without `409 BucketNotEmpty`.
    - Bug #22D: `AdoptCommit` selects per-copy matching receipt authority and
      classifies witness-only null generation conflicts cleanly instead of
      looping on `OutdatedXLMeta`.

  Anti-vacuous: returns `:valid? :unknown` when no delete-recovery evidence,
  empty logs, or missing `delete_recovery_status` is observed."
  ([]
   (delete-recovery-convergence-checker {}))
  ([opts]
   (let [wake-threshold-ms (long (:wake-latency-threshold-ms opts default-delete-recovery-wake-threshold-ms))
         strict-mq? (boolean (:strict-missing-quorum? opts false))
         require-cleanliness? (boolean (:require-cleanliness? opts false))
         require-status? (boolean (:require-status? opts false))
         default-deleted (:deleted-buckets opts)]
     (reify checker/Checker
       (check [_ _test history _opts]
         (let [history-errs (delete-bucket-history-bug22-errors history wake-threshold-ms)
               evidence-ops (filterv #(and (#{:verify-delete-recovery-convergence
                                              :immediate-post-heal-delete-verify
                                              :storm-delete-bucket-verify
                                              :expand
                                              :retire} (:f %))
                                           (= :ok (:type %)))
                                     history)
               extracted
               (vec
                (mapcat
                 (fn [op]
                   (let [v (:value op)
                         stage-evidences (when (and (= :expand (:f op))
                                                    (sequential? (:stage-reloads v)))
                                           (vec (keep :delete-recovery-convergence (:stage-reloads v))))
                         top-ev (or (:delete-recovery-convergence v)
                                    (when (map? v)
                                      (get-in v [:retirement :delete-recovery-convergence])))]
                     (cond
                       (seq stage-evidences)
                       (mapv (fn [ev] {:kind :report :value ev}) stage-evidences)

                       (map? top-ev)
                       [{:kind :report :value top-ev}]

                       (and (= :verify-delete-recovery-convergence (:f op))
                            (map? v)
                            (contains? v :valid?)
                            (contains? v :errors))
                       [{:kind :report :value v}]

                       (and (map? v)
                            (or (map? (:cleanliness v))
                                (map? (:node-logs v))
                                (map? (:post-heal-node-logs v))
                                (map? (:post-delete-node-logs v))
                                (map? (:delete-recovery-statuses v))
                                (map? (:scanner-statuses v))))
                       [{:kind :raw :value v}]

                       :else [])))
                 evidence-ops))
               reports
               (mapv (fn [{:keys [kind value]}]
                       (if (and (= :report kind)
                                (contains? value :valid?)
                                (contains? value :errors))
                         value
                         (evaluate-delete-recovery-convergence
                          (merge {:wake-latency-threshold-ms wake-threshold-ms
                                  :strict-missing-quorum? strict-mq?
                                  :require-cleanliness? require-cleanliness?
                                  :require-status? require-status?
                                  :deleted-buckets default-deleted}
                                 (select-keys value
                                              [:cleanliness :cross-node-absent? :control-object-intact?
                                               :deleted-buckets :delete-recovery-statuses :scanner-statuses
                                               :node-logs :post-heal-node-logs :post-delete-node-logs
                                               :post-heal-convergence-ms :wake-latency-threshold-ms
                                               :require-cleanliness? :require-status? :strict-missing-quorum?])))))
                     extracted)]
           (if (and (empty? reports) (empty? history-errs))
             {:valid? :unknown
              :reason :missing-delete-recovery-convergence-evidence
              :errors []}
             (let [errors (into (vec (mapcat :errors reports)) history-errs)
                   any-false? (boolean (or (seq errors) (some #(false? (:valid? %)) reports)))
                   any-unknown? (boolean (or (empty? reports) (some #(= :unknown (:valid? %)) reports)))
                   durs (keep :delete-bucket-duration-ms reports)]
               (cond-> {:valid? (cond
                                  any-false? false
                                  any-unknown? :unknown
                                  :else true)
                        :zombie-failed-count (reduce + 0 (map :zombie-failed-count reports))
                        :leaked-pending-keys-count (reduce + 0 (map :leaked-pending-keys-count reports))
                        :missing-quorum-waiter-count (reduce + 0 (map :missing-quorum-waiter-count reports))
                        :outdated-xl-meta-count (reduce + 0 (map :outdated-xl-meta-count reports))
                        :max-post-heal-delete-ms (when (seq durs) (apply max durs))
                        :evaluations reports
                        :errors errors}
                 (and (not any-false?) any-unknown?)
                 (assoc :reason (or (some :reason reports) :missing-delete-recovery-evidence)))))))))))

(defn- parse-stat-inode-size
  [node raw]
  (let [trimmed (str/trim (str raw))
        parts (str/split trimmed #"\s+")
        inode (when (= 2 (count parts)) (parse-long (first parts)))
        size (when (= 2 (count parts)) (parse-long (second parts)))]
    (when-not (and inode size (>= size 0))
      (throw (ex-info "Failed to parse server log file stat metadata."
                      {:node node :log-file db/log-file :raw raw})))
    {:inode inode :size size}))

(defn- node-log-offsets!
  "Record per-node `{:inode :offset}` for `db/log-file`. Propagates failures
  immediately rather than swallowing missing or unreadable log files."
  [test nodes]
  (c/on-nodes test nodes
              (fn [_ node]
                (c/su
                 (let [raw (c/exec :stat :-c "%i %s" db/log-file)
                       {:keys [inode size]} (parse-stat-inode-size node raw)]
                   {:inode inode :offset size})))))

(defn- collect-node-logs!
  "Read new bytes appended to `db/log-file` since `offsets` on every node in
  `nodes`. Propagates missing-file, permission, and log-rotation/truncation
  failures instead of returning empty strings."
  [test nodes offsets]
  (c/on-nodes test nodes
              (fn [_ node]
                (c/su
                 (let [entry (get offsets node)
                       saved-inode (when (map? entry) (:inode entry))
                       saved-off (long (cond
                                         (map? entry) (:offset entry 0)
                                         (number? entry) entry
                                         :else 0))
                       raw (c/exec :stat :-c "%i %s" db/log-file)
                       {:keys [inode size]} (parse-stat-inode-size node raw)]
                   (when (or (and saved-inode (not= saved-inode inode))
                             (< size saved-off))
                     (throw (ex-info "Server log file was rotated or truncated during evidence window."
                                     {:node node :log-file db/log-file
                                      :saved entry :current {:inode inode :size size}})))
                   (c/exec :tail :-c (str "+" (inc saved-off)) db/log-file))))))

(defn- collect-delete-recovery-statuses!
  [test http nodes]
  (into {}
        (for [n nodes]
          [(topo/node-name n)
           (try
             (admin/scanner-status! {:http http
                                     :observation-route (admin/observation-route test)
                                     :endpoint (node-endpoint test n)
                                     :access-key (:access-key test)
                                     :secret-key (:secret-key test)
                                     :timeout-ms (:request-timeout-ms test 5000)})
             (catch Throwable e
               {:status 0 :error (.getMessage e)}))])))

(def ^:private fatal-scanner-rebind-errors
  #{:scanner-no-lock-clients-available
    :scanner-logs-unavailable
    :scanner-leader-disagreement
    :scanner-leader-not-rebound
    :scanner-leader-epoch-regressed
    :topology-generation-did-not-advance})

(defn- verify-post-reload-scanner-rebind!
  [trace test http before-nodes after-nodes reload-doc log-offsets & {:keys [before-leader-epoch deadline-ms]
                                                                     :or {deadline-ms 20000}}]
  (let [deadline (+ (System/nanoTime) (* (long deadline-ms) 1000000))]
    (loop []
      (let [node-logs (collect-node-logs! test after-nodes log-offsets)
            scanner-statuses
            (into {}
                  (for [node after-nodes]
                    (let [resp (try
                                 (record-response! trace test http node :scanner-status)
                                 (catch Throwable e
                                   {:status 0 :body (or (.getMessage e) "")}))]
                      [node resp])))
            report (evaluate-scanner-leader-rebind
                    {:before-nodes before-nodes
                     :after-nodes after-nodes
                     :before-generation (get reload-doc "previousGeneration")
                     :after-generation (get reload-doc "newGeneration")
                     :before-leader-epoch before-leader-epoch
                     :scanner-statuses scanner-statuses
                     :node-logs node-logs
                     :require-leader-field? true})
            error-types (set (map :type (:errors report)))]
        (cond
          (true? (:valid? report))
          (assoc report :node-logs node-logs)

          (or (some fatal-scanner-rebind-errors error-types)
              (>= (System/nanoTime) deadline))
          (do
            (require! (true? (:valid? report))
                      "Post-hot-reload scanner leader rebind or lock-client log check failed."
                      report)
            (assoc report :node-logs node-logs))

          :else
          (do (Thread/sleep 1000) (recur)))))))

(defn successful-reload?
  "Reject partial commit even if the coordinator replies HTTP 200/reloaded=true."
  [doc old-count new-count transition]
  (and (map? doc)
       (true? (get doc "reloaded"))
       (true? (get doc "zeroDowntime"))
       (true? (get doc "maintenanceExited"))
       (false? (get doc "aborted"))
       (= transition (get doc "transitionKind"))
       (== old-count (get doc "previousPoolCount" -1))
       (== new-count (get doc "newPoolCount" -1))
       (number? (get doc "previousGeneration"))
       (number? (get doc "newGeneration"))
       (> (get doc "newGeneration") (get doc "previousGeneration"))
       (seq (get doc "peerResults"))
       (every? #(true? (get % "success")) (get doc "peerResults"))))

(defn- reload! [trace test http coordinator body old-count new-count transition]
  (require-document!
   (record-response! trace test http coordinator :pool-maintenance-exit body)
   #(successful-reload? % old-count new-count transition)
   "RustFS did not complete a zero-downtime fleet cutover."))

(defn- start-client [test node]
  (s3/make-client (merge (select-keys test [:access-key :secret-key :tls-ca-cert :ca-cert-pem :trust-system-cas?])
                         {:endpoint (node-endpoint test node)
                          :timeout-ms (:request-timeout-ms test 5000)})))

(defn canary-target-node
  "Deterministically spread canary traffic round-robin across every active node
  (coordinator, non-coordinator retained peers, and joining nodes)."
  [nodes index]
  (when (seq nodes)
    (nth nodes (mod (long (or index 0)) (count nodes)))))

(defn node-role
  "Classify `node` as `:coordinator`, `:retained`, or `:joining`."
  [retained node]
  (cond
    (= node (first retained)) :coordinator
    (some #{node} retained) :retained
    :else :joining))

(defn- observe-write-absence! [conn bucket key]
  (let [read (try
               (select-keys (s3/get-object! conn bucket key) [:status :version-id :sha256])
               (catch Exception error
                 (select-keys (s3/classify-exception error) [:status :code])))
        {:keys [versions delete-markers]} (s3/list-versions! conn bucket :prefix key)
        matches? #(= key (:key %))
        observation {:get read :versions (count (filter matches? versions))
                     :delete-markers (count (filter matches? delete-markers))}]
    (require! (and (= {:status 404 :code "NoSuchKey"} read)
                   (vector? versions) (vector? delete-markers)
                   (zero? (:versions observation)) (zero? (:delete-markers observation)))
              "PUT absence was not proven by GET and ListObjectVersions."
              observation)
    (assoc observation :present? false)))

(defn- read-version! [conn bucket key version-id]
  ;; An omitted version selector reads the latest object, which can have
  ;; exactly the same bytes as the version under test.
  (require! (not (str/blank? version-id)) "Missing version ID for a versioned GET."
            {:corrupt? true :key key})
  (let [object (s3/get-object! conn bucket key :version-id version-id)]
    (require! (= version-id (:version-id object)) "GET returned a different version."
              {:corrupt? true :key key :expected version-id :observed (:version-id object)})
    object))

(defn- observe-recovered-write [conn bucket key]
  ;; Each probe has a unique key and the SDK sends exactly one PUT attempt.
  (let [listed (s3/list-versions! conn bucket :prefix key)
        versions (filterv #(= key (:key %)) (:versions listed))
        markers (filterv #(= key (:key %)) (:delete-markers listed))]
    (require! (and (vector? (:versions listed)) (vector? (:delete-markers listed))
                   (<= (count versions) 1) (empty? markers))
              "Unexpected version history for a single PUT." {:key key :versions versions :markers markers})
    (if-let [version (first versions)]
      (let [id (:version-id version)
            object (read-version! conn bucket key id)]
        {:present? true :version-id id :sha256 (:sha256 object)})
      (observe-write-absence! conn bucket key))))

(defn- cross-node-canary-sweep!
  "Write one versioned canary object to EVERY active node (coordinator, every
  non-coordinator retained node, and every joining node) and read it back both
  from the target node and from the coordinator to detect any cross-node
  generation skew. Retains every acknowledged PUT in `:canaries` immediately
  before readbacks so readback failures never drop durable writes."
  [test nodes coordinator state]
  (let [bucket (:bucket test)
        retained (or (:retained @state) [coordinator])
        coord-conn (start-client test coordinator)]
    (try
      (mapv (fn [target]
              (let [role (node-role retained target)
                    key (str "cutover-sweep-" (topo/node-name target))
                    body (str "cross-node-sweep:" (topo/node-name target))
                    target-conn (start-client test target)]
                (try
                  (let [{:keys [version-id sha256]} (s3/put-object! target-conn bucket key body)
                        record {:key key :version-id version-id :sha256 sha256
                                :target-node target :role role}]
                    (when (seq version-id)
                      (swap! state update :canaries (fnil conj []) record))
                    (let [local-read (read-version! target-conn bucket key version-id)
                          coord-read (read-version! coord-conn bucket key version-id)]
                      (require! (and (seq version-id)
                                     (= sha256 (:sha256 local-read))
                                     (= sha256 (:sha256 coord-read)))
                                "Post-cutover cross-node canary diverged between target node and coordinator."
                                {:target target :role role :key key :expected sha256
                                 :local (:sha256 local-read) :coordinator (:sha256 coord-read)})
                      record))
                  (finally (s3/close-client! target-conn)))))
            nodes)
      (finally (s3/close-client! coord-conn)))))

(defn- assert-maintenance-blocks-movements!
  "Verify that while cluster maintenance is active, rebalance and decommission
  are rejected (409 Conflict on multi-pool; never 2xx)."
  [trace test http coordinator multi-pool?]
  (let [reb (raw-post! test http coordinator (:rebalance-start admin/paths) "{}")
        decomm (admin/try-start-decommission! (admin-options test http coordinator))]
    (swap! trace conj {:node coordinator :route :rebalance-start-during-maintenance
                       :status (:status reb) :body (:body reb)})
    (swap! trace conj {:node coordinator :route :decommission-start-during-maintenance
                       :status (:status decomm) :body (:body decomm)})
    (if multi-pool?
      (require! (and (= 409 (:status reb)) (= 409 (:status decomm)))
                "Active maintenance did not block rebalance/decommission with HTTP 409 Conflict."
                {:rebalance reb :decommission decomm})
      (require! (and (not (<= 200 (:status reb) 299))
                     (not (<= 200 (:status decomm) 299)))
                "Active maintenance allowed rebalance or decommission to start."
                {:rebalance reb :decommission decomm}))
    {:rebalance-status (:status reb) :decommission-status (:status decomm)}))

(def ^:private maintenance-precondition-error
  #"(?:<\?xml [^>]*\?>\s*)?<Error>\s*<Code>PreconditionFailed</Code>\s*<Message>([^<]+)</Message>\s*</Error>")

(defn- preflight-fault! [test fault victim {:keys [status body]}]
  ;; Exit returns the S3 XML error envelope. Match the stage and its first
  ;; cause, never the transport details or the wording of the entire message.
  (let [message (when (and (= 412 status) (string? body))
                  (second (re-matches maintenance-precondition-error (str/trim body))))
        cause (when message
                (second (re-find #"(?is)^(?:[^:;]+:\s*)?hot[- ]reload\s+aborted\b[^:;]*\bpreflight\b[^:;]*\bfailed:\s*(.+)"
                                 message)))
        evidence
        (when cause
          (case fault
            :peer-commit-drop
            (let [endpoint (str (topo/node-name victim) ":" (:s3-port test 9000))]
              (when (= endpoint (second (re-find #"(?i)^peer\s+`([^`]+)`\s+(?:is\s+)?unreachable\b" cause)))
                {:reason :peer-unreachable :endpoint endpoint}))

            :config-write-ro
            (when (= db/expansion-config-file
                     (second (re-find #"(?i)^local\s+(?:startup\s+)?config(?:uration)?\s+file\s+`([^`]+)`[^;:]*\bnot\s+writable\b"
                                      cause)))
              {:reason :config-not-writable :path db/expansion-config-file})))]
    (require! evidence "Maintenance exit did not reject the injected fault at preflight."
              {:fault fault :victim victim :status status :message message})
    (assoc evidence :fault fault :stage :preflight :victim victim :initial-status status)))

(defn- unchanged-before-retry? [entered status]
  (and (nil? (get status "pendingCommit"))
       (number? (get entered "topologyGeneration"))
       (= (get entered "topologyGeneration") (get status "topologyGeneration"))
       (seq (get entered "activeVolumes"))
       (= (get entered "activeVolumes") (get status "activeVolumes"))
       (= (pools entered) (pools status))
       (= (get entered "activePoolCount") (get status "activePoolCount"))))

(defn- unchanged-committed-topology? [committed volumes doc]
  (and (= volumes (get committed "activeVolumes") (get doc "activeVolumes"))
       (= (count volumes) (count (pools committed)))
       (= (pools committed) (pools doc))
       (number? (get committed "processPid"))
       (= (get committed "processPid") (get doc "processPid"))))

(defn- replay-noop? [committed volumes doc]
  (let [generation (get committed "newGeneration")
        peers (get doc "peerResults")]
    (and (= "noop" (get doc "transitionKind"))
         (false? (get doc "reloaded")) (false? (get doc "aborted"))
         (true? (get doc "maintenanceExited")) (true? (get doc "zeroDowntime"))
         (true? (get doc "configPersistedVerified"))
         (number? generation) (= generation (get doc "previousGeneration") (get doc "newGeneration"))
         (== (count volumes) (get doc "previousPoolCount" -1) (get doc "newPoolCount" -1))
         (unchanged-committed-topology? committed volumes doc)
         (vector? peers) (some #(true? (get % "isLocal")) peers)
         (every? #(and (true? (get % "success")) (true? (get % "configPersistedVerified"))
                       (= generation (get % "generation"))) peers))))

(defn- replay-expansion! [trace test http coordinator exit-body after committed]
  (let [volumes (volumes-vector after)
        generation (get committed "newGeneration")
        replay! (fn [route body]
                  (let [response (record-response! trace test http coordinator route body)]
                    (require-document! response #(replay-noop? committed volumes %)
                                       (str "Lost-response retry was not a verified no-op on " (name route) "."))
                    (:status response)))
        exit-status (replay! :pool-maintenance-exit exit-body)
        reload-status (replay! :pool-reload (direct-volumes-payload "expand" after))
        status (require-document!
                (record-response! trace test http coordinator :pool-maintenance-status)
                #(and (clean-topology? %) (unchanged-committed-topology? committed volumes %)
                      (= generation (get % "topologyGeneration"))
                      (== (count volumes) (get % "activePoolCount" -1)))
                "Lost-response retry corrupted topology or appended a duplicate pool.")]
    {:replay-exit-status exit-status :replay-reload-status reload-status
     :transition :noop :generation generation :post-pool-count (get status "activePoolCount")}))

(def ^:private commit-fault-chain "JEPSEN_EXP_COMMIT")

(defn- isolate-commit-peer!
  "Block S3/RPC traffic on `peer` before the maintenance exit preflight."
  [test peer]
  (let [port (str (:s3-port test))]
    (c/on-nodes test [peer]
                (fn [_ _]
                  (c/su
                   (c/exec :iptables :-N commit-fault-chain (c/lit "2>/dev/null || true"))
                   (c/exec :iptables :-F commit-fault-chain)
                   (c/exec :iptables :-A commit-fault-chain :-p :tcp :--dport port :-j :DROP)
                   (c/exec :iptables :-A commit-fault-chain :-p :tcp :--sport port :-j :DROP)
                   (c/exec :iptables :-C :INPUT :-j commit-fault-chain (c/lit "2>/dev/null ||")
                           :iptables :-I :INPUT :1 :-j commit-fault-chain)
                   (c/exec :iptables :-C :OUTPUT :-j commit-fault-chain (c/lit "2>/dev/null ||")
                           :iptables :-I :OUTPUT :1 :-j commit-fault-chain))))))

(defn- heal-commit-peer!
  [test peer]
  (c/on-nodes test [peer]
              (fn [_ _]
                (c/su
                 (try (c/exec :iptables :-D :INPUT :-j commit-fault-chain) (catch Throwable _))
                 (try (c/exec :iptables :-D :OUTPUT :-j commit-fault-chain) (catch Throwable _))
                 (try (c/exec :iptables :-F commit-fault-chain) (catch Throwable _))
                 (try (c/exec :iptables :-X commit-fault-chain) (catch Throwable _))))))

(defn- set-config-readonly!
  [test node]
  (c/on-nodes test [node]
              (fn [_ _]
                (c/su
                 (c/exec :chmod "0444" db/expansion-config-file)
                 (c/exec :chmod "0555" "/var/lib/rustfs")))))

(defn- restore-config-writable!
  [test node]
  (c/on-nodes test [node]
              (fn [_ _]
                (c/su
                 (try (c/exec :chmod "0755" "/var/lib/rustfs") (catch Throwable _))
                 (try (c/exec :chmod "0644" db/expansion-config-file) (catch Throwable _))))))

(defn- reconcile-fault-window-writes!
  "Reconcile any indeterminate canary PUTs that targeted an isolated fault
  victim during `:fault-peer-commit-drop`. Every write that became durable is
  digest-checked and added to `:canaries` so subsequent durability proofs cover it."
  [test coordinator state]
  ;; The fault end is already published. No PUT registered after this
  ;; snapshot can overlap it. Finish the outstanding victim attempts before
  ;; taking their results, including timeouts delivered after the peer healed.
  (let [{:keys [fault-window] :as closed} @state
        pending (get-in closed [::pending-puts (:victim fault-window)])]
    (doseq [[key done] pending]
      (require! (deref done (:request-timeout-ms test 5000) false)
                "A victim PUT did not finish after peer recovery." {:key key :window fault-window})))
  (when-let [indet (seq (:indeterminate-victim-writes @state))]
    (let [coord-conn (start-client test coordinator)]
      (try
        (mapv (fn [{:keys [key sha256 target-node role] :as w}]
                (let [obs (observe-recovered-write coord-conn (:bucket test) key)]
                  (if (:present? obs)
                    (do
                      (require! (= sha256 (:sha256 obs))
                                "Indeterminate fault-window canary write was corrupted after peer heal."
                                {:write w :observed obs})
                      (let [rec {:key key :version-id (:version-id obs) :sha256 sha256
                                 :target-node target-node :role role :reconciled? true}]
                        (swap! state update :canaries (fnil conj []) rec)
                        (assoc rec :reconciled :present)))
                    (assoc w :reconciled :absent :absence obs))))
              indet)
        (finally (s3/close-client! coord-conn))))))

(defn- sample-before-scanner-epoch
  [test http nodes]
  (let [epochs (keep (fn [n]
                       (try
                         (let [resp (request! test http n :scanner-status)]
                           (when (= 200 (:status resp))
                             (extract-scanner-leader-epoch (admin/parse-json-body resp))))
                         (catch Throwable _ nil)))
                     nodes)]
    (when (seq epochs) (apply max epochs))))

(def ^:private direct-append-scenarios
  #{:direct-append :fault-config-write-ro :fault-retry-idempotency})

(defn- expanded-policy [test]
  ;; Inline volumesSpec persists the cluster's locked drives per set alongside
  ;; the volumes. Keep that width when staging the surviving pools for retirement.
  (let [width (:width (profiles (:topology test)))]
    (cond-> (:expansion-policy test)
      (and (= :hot (:expansion-mode test))
           (direct-append-scenarios (:expansion-scenario test))
           (>= width 2))
      (assoc :RUSTFS_ERASURE_SET_DRIVE_COUNT (str width)))))

(defn- await-retained-put!
  "Start the reload alongside a real PUT, even when a fast cutover would fit
  entirely between staggered requests. Never extend the measured interval or
  hold an operation open. The checker still requires a successful overlap."
  [state timeout-ms]
  (let [dispatch (promise)]
    (swap! state assoc ::next-retained-put dispatch)
    (try
      (or (deref dispatch timeout-ms nil)
          (throw (ex-info "No retained-node PUT reached dispatch before cutover."
                          {:timeout-ms timeout-ms})))
      (finally
        (swap! state dissoc ::next-retained-put)))))

(defn- hot-expand!
  [trace test http old-nodes new-nodes before after target-geometry policy state]
  (let [coordinator (first old-nodes)
        target-nodes (into old-nodes new-nodes)
        scenario (:expansion-scenario test)
        direct? (contains? direct-append-scenarios scenario)
        check-body (if direct? (direct-volumes-payload "expand" after) "{}")
        exit-body (if direct? (direct-volumes-payload "expand" after true) "{\"apply\":true}")
        old-count (count (volumes-vector before))
        new-count (count (volumes-vector after))
        _ (swap! state assoc :retained old-nodes :canary-nodes old-nodes :pre-commit-joining #{})
        entered (begin! trace test http coordinator "expand")]
    (assert-maintenance-blocks-movements! trace test http coordinator (> old-count 1))
    (if direct?
      ;; Direct API submit path: retained nodes keep OLD jepsen-expansion.env on disk;
      ;; only newly joining nodes receive the target config before boot.
      (do
        (db/stage-expansion-config! test new-nodes after policy)
        (config-snapshot! test old-nodes before policy))
      (db/stage-expansion-config! test target-nodes after policy))
    (require-document!
     (record-response! trace test http coordinator :pool-config-check check-body)
     #(true? (get % "valid")) "Hot expansion configuration check failed.")
    (boot! test new-nodes)
    (await-preflight! trace test http coordinator check-body)
    (when direct?
      ;; Confirm retained nodes still hold OLD on-disk config immediately prior to cutover.
      (config-snapshot! test old-nodes before policy))
    ;; Spread live cutover canaries across coordinator, retained peers, AND joining nodes.
    ;; Track genuinely pre-commit joining nodes so 503 exemption is strictly scoped.
    (swap! state assoc :canary-nodes target-nodes :pre-commit-joining (set new-nodes))
    (let [fault-evidence
          (case scenario
            :fault-peer-commit-drop
            (let [victim (or (second old-nodes) (first new-nodes))
                  fault-start (util/relative-time-nanos)
                  unaffected-nodes (vec (remove #{victim} target-nodes))]
              ;; Route new canaries through unaffected nodes while victim is isolated,
              ;; and record the exact fault interval so any in-flight victim requests
              ;; are reconciled cleanly instead of failing healthy fault-recovery lanes.
              (swap! state assoc
                     :fault-window {:fault :peer-commit-drop :victim victim :start fault-start}
                     :canary-nodes (if (seq unaffected-nodes) unaffected-nodes target-nodes))
              (let [probe-res
                    (try
                      (isolate-commit-peer! test victim)
                      (assoc (preflight-fault! test :peer-commit-drop victim
                                               (record-response! trace test http coordinator :pool-maintenance-exit exit-body))
                             :start fault-start)
                      (finally
                        (heal-commit-peer! test victim)
                        (ready! test [victim])
                        (let [fault-end (util/relative-time-nanos)]
                          (swap! state (fn [s]
                                         (-> s
                                             (assoc :canary-nodes target-nodes)
                                             (assoc-in [:fault-window :end] fault-end)))))))]
                (let [fault-end (get-in @state [:fault-window :end])
                      reconciled (vec (or (reconcile-fault-window-writes! test coordinator state) []))]
                  (swap! state dissoc :fault-window :indeterminate-victim-writes)
                  (assoc probe-res :end fault-end :reconciled-writes reconciled))))

            :fault-config-write-ro
            (let [victim coordinator
                  fault-start (util/relative-time-nanos)]
              (try
                (set-config-readonly! test victim)
                (let [evidence (preflight-fault! test :config-write-ro victim
                                                 (record-response! trace test http coordinator :pool-maintenance-exit exit-body))]
                  ;; RustFS reports a missing file and an unwritable file together.
                  ;; Prove that the original startup file is still in place.
                  (config-snapshot! test old-nodes before policy)
                  (assoc evidence :start fault-start :end (util/relative-time-nanos)))
                (finally
                  (restore-config-writable! test victim))))

            nil)
          ;; After ANY injected cutover fault (peer-commit-drop or config-write-ro),
          ;; verify maintenance status, re-enter maintenance if aborted, and confirm
          ;; preflight convergence before issuing the retry cutover reload.
          _ (when (#{:fault-peer-commit-drop :fault-config-write-ro} scenario)
              (let [st (require-document!
                        (record-response! trace test http coordinator :pool-maintenance-status)
                        #(unchanged-before-retry? entered %)
                        "Rejected preflight changed the active topology or left a pending commit.")]
                (when-not (true? (get st "active"))
                  (begin! trace test http coordinator "expand"))
                (await-preflight! trace test http coordinator check-body)))
          before-scanner-epoch (sample-before-scanner-epoch test http old-nodes)
          log-offsets (node-log-offsets! test target-nodes)
          _ (await-retained-put! state (max 10000 (:request-timeout-ms test 5000)))
          cutover-start (util/relative-time-nanos)
          result (reload! trace test http coordinator exit-body old-count new-count "expand")
          cutover-end (util/relative-time-nanos)]
      ;; Commit succeeded: clear pre-commit joining exemption immediately.
      (swap! state assoc :pre-commit-joining #{})
      (reset! (:active-pools-atom test) new-count)
      (reset! (:active-expansion-nodes test) target-nodes)
      (ready! test target-nodes)
      (let [rebind-with-logs (verify-post-reload-scanner-rebind!
                              trace test http old-nodes target-nodes result log-offsets
                              :before-leader-epoch before-scanner-epoch)
            post-reload-logs (:node-logs rebind-with-logs)
            scanner-rebind (dissoc rebind-with-logs :node-logs)
            movement-starvation (evaluate-movement-gate-starvation
                                 {:node-logs post-reload-logs
                                  :pool-leaders (pool-leader-nodes-for-geometry target-nodes target-geometry)})
            _ (require! (true? (:valid? movement-starvation))
                        "Post-hot-reload data_movement_operation_gate starvation or missing log evidence."
                        movement-starvation)
            idempotency
            (when (= :fault-retry-idempotency scenario)
              (replay-expansion! trace test http coordinator exit-body after result))
            sweep (cross-node-canary-sweep! test target-nodes coordinator state)]
        (cond-> (assoc result
                       :cutover {:start cutover-start :end cutover-end}
                       :scanner-rebind scanner-rebind
                       :movement-gate-starvation movement-starvation
                       :cross-node-sweep sweep)
          fault-evidence (assoc :fault-evidence fault-evidence)
          idempotency (assoc :idempotency-evidence idempotency))))))

(defn- cold-expand! [test old-nodes target-nodes after policy]
  (stop! test old-nodes)
  (db/stage-expansion-config! test target-nodes after policy)
  (reset! (:active-pools-atom test) (count (volumes-vector after)))
  (reset! (:active-expansion-nodes test) target-nodes)
  (boot! test target-nodes)
  {:readiness (ready! test target-nodes)})

(defn- seeds! [test]
  (let [conn (start-client test (first (:nodes test)))
        bucket (:bucket test)]
    (try
      (s3/ensure-bucket! conn bucket :versioned? true)
      (vec (for [[key body] [["versioned" "initial-object-version"]
                             ["versioned" "updated-object-version"]
                             ["external" (str/join (repeat (* 2 1024 1024) "a"))]
                             ["delete-me" "version-retained-behind-delete-marker"]]]
             (assoc (s3/put-object! conn bucket key body) :key key)))
      (finally (s3/close-client! conn)))))

(defn- versioned-evidence! [test nodes seeds marker]
  (let [bucket (:bucket test)
        expected (into {} (map (juxt (juxt :key :version-id) :sha256)) seeds)]
    (into {}
          (for [node nodes]
            [node
             (let [conn (start-client test node)]
               (try
                 (let [digests (into {} (for [[[key version] _] expected]
                                          [[key version] (:sha256 (read-version! conn bucket key version))]))
                       listed (s3/list-objects! conn bucket :max-keys 2 :paginate? true)
                       versions (s3/list-versions! conn bucket :max-keys 2)
                       listed-keys (mapv :key listed)]
                   (require! (and (= expected digests)
                                  (= (count listed-keys) (count (set listed-keys)))
                                  (every? (set listed-keys) ["versioned" "external"])
                                  (not (some #{"delete-me"} listed-keys))
                                  (some #(and (= "delete-me" (:key %))
                                              (= marker (:version-id %)))
                                        (:delete-markers versions))
                                  (set/subset? (set (keys expected))
                                               (set (map (juxt :key :version-id) (:versions versions)))))
                             "Node lost or corrupted seeded versions or listing state."
                             {:node node :expected expected :observed digests
                              :keys listed-keys :versions versions})
                   {:digests digests :marker marker :listed-count (count listed-keys)})
                 (finally (s3/close-client! conn))))]))))

(defn- delete-seed! [test node]
  (let [conn (start-client test node)]
    (try
      (let [result (s3/delete-object! conn (:bucket test) "delete-me")]
        (require! (and (:delete-marker? result) (seq (:version-id result)))
                  "Versioned delete did not create a delete marker." result)
        (:version-id result))
      (finally (s3/close-client! conn)))))

(defn- different-processes? [before after]
  (every? (fn [[node identity]] (not= identity (get after node))) before))

(defn- evidence! [trace test http nodes volumes geometry config]
  (let [live (snapshot! trace test http nodes volumes geometry)
        deployment (get (first (vals live)) "deploymentId")
        by-node (node-format-expectations nodes geometry)
        formats (format-snapshot! test nodes by-node)]
    (require-formats! formats by-node deployment)
    {:deployment deployment
     :geometry (pools (first (vals live)))
     :topology-generations (into {} (map (fn [[n doc]] [n (get doc "topologyGeneration")]) live))
     :startup (config-snapshot! test nodes volumes config)
     :processes (process-snapshot! test nodes)
     :formats formats}))

(defn- compare-durable!
  [before after]
  (require! (and (= (:deployment before) (:deployment after))
                 (= (:formats before) (select-keys (:formats after) (keys (:formats before)))))
            "Retained disks lost their format or deployment identity."
            {:before before :after after}))

(defn- restart! [test nodes]
  (stop! test nodes)
  (boot! test nodes)
  (ready! test nodes))

(defn- rolling-restart!
  "Restart every active node one-by-one, proving each node reboots cleanly from
  its own on-disk RUSTFS_CONFIG_FILE while the cluster preserves topology
  agreement and seeded/canary data integrity."
  [trace test http nodes after target-geometry config seeds canaries marker]
  (let [before-procs (process-snapshot! test nodes)
        steps (mapv (fn [node]
                      (let [before-proc (get before-procs node)]
                        (stop! test [node])
                        (boot! test [node])
                        (ready! test [node])
                        (let [after-proc (get (process-snapshot! test [node]) node)
                              snap (snapshot! trace test http nodes after target-geometry)]
                          (require! (not= before-proc after-proc)
                                    "Rolling restart did not replace the target node process."
                                    {:node node :before before-proc :after after-proc})
                          {:node node
                           :before before-proc
                           :after after-proc
                           :generations (into {} (map (fn [[n doc]] [n (get doc "topologyGeneration")]) snap))})))
                    nodes)
        after-rolling (evidence! trace test http nodes after target-geometry config)
        objects (versioned-evidence! test nodes (into seeds canaries) marker)]
    (require! (different-processes? before-procs (:processes after-rolling))
              "Rolling restart did not replace every active process."
              {:before before-procs :after (:processes after-rolling)})
    {:steps steps :restarted after-rolling :objects objects}))

(defn classify-rebalance-status
  "Pure classifier for `GET /rustfs/admin/v5/rebalance?view=DETAIL` polling.
  Requires a non-blank `rebalance-id` matching the response document and
  strictly delegates to `admin/movement-state` (requiring positive movement
  counters for `:completed`; stale IDs and zero-movement completed entries
  return `:unknown`)."
  [rebalance-id response]
  (let [doc (if (and (map? response) (contains? response :status))
              (admin/response-json response)
              (when (map? response) response))]
    (if (or (not (string? rebalance-id)) (str/blank? rebalance-id) (not (map? doc)))
      :unknown
      (admin/movement-state :rebalance rebalance-id doc))))

(defn- verify-rebalance!
  "Verify multi-pool rebalance and movement safety invariants on the expanded cluster:
    1. Entering maintenance on a 2-pool cluster blocks both rebalance and
       decommission with HTTP 409 Conflict, then aborts cleanly.
    2. Config check rejects removing an active undrained pool (decommission safety).
    3. Rebalance (`POST /rebalance/start` + `GET /rebalance/status`) completes
       for the started rebalance ID with positive movement counters without
       corrupting or losing any seeded or canary objects."
  [trace test http state]
  (require! (:expanded? @state) "Rebalance verification requires a verified expansion and restart." {})
  (let [{:keys [added]} (:target @state)
        nodes (db/active-cluster-nodes test)
        coordinator (first nodes)
        ;; 1. Verify maintenance-active 409 conflict on 2-pool cluster.
        _ (begin! trace test http coordinator "expand")
        conflict-checks (try
                          (assert-maintenance-blocks-movements! trace test http coordinator true)
                          (finally
                            (require-document!
                             (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":false}")
                             #(and (true? (get % "aborted")) (true? (get % "maintenanceExited")))
                             "Failed to abort maintenance after 409 conflict verification.")))
        ;; 2. Decommission safety: removing undrained Pool 0 must be rejected by config check.
        undrained-check (record-response! trace test http coordinator :pool-config-check
                                          (direct-volumes-payload "decommission" added))
        undrained-doc (admin/parse-json-body undrained-check)
        _ (require! (or (and (= 200 (:status undrained-check))
                             (map? undrained-doc)
                             (false? (get undrained-doc "valid")))
                        (and (#{400 409 422} (:status undrained-check))
                             (not (true? (get undrained-doc "valid")))))
                    "Config check allowed removing an active undrained pool."
                    {:response undrained-check})
        ;; 3. Trigger rebalance and poll status until `:completed` for the exact started ID.
        start-resp (admin/start-pool-rebalance!
                    (merge (select-keys test [:access-key :secret-key])
                           {:http http :endpoint (node-endpoint test coordinator) :budget-ms 45000}))
        _ (swap! trace conj {:node coordinator :route :rebalance-start
                             :status (:status start-resp) :body (:body start-resp)})
        start-doc (admin/response-json start-resp)
        rebalance-id (get start-doc "id")
        _ (require! (and (string? rebalance-id) (not (str/blank? rebalance-id)))
                    "Pool rebalance start did not return a rebalance ID."
                    {:response start-resp})
        deadline (+ (System/nanoTime) (* 120 1000000000))
        final-status (loop []
                       (let [resp (record-response! trace test http coordinator :rebalance-status)
                             doc (admin/response-json resp)
                             movement (classify-rebalance-status rebalance-id resp)]
                         (cond
                           (= :failed movement)
                           (throw (ex-info "Pool rebalance failed." {:response resp :id rebalance-id}))

                           (= :completed movement)
                           doc

                           (>= (System/nanoTime) deadline)
                           (throw (ex-info "Pool rebalance did not prove completion for started ID before deadline."
                                           {:response resp :movement movement :id rebalance-id}))

                           :else
                           (do (Thread/sleep 1000) (recur)))))
        objects (versioned-evidence! test nodes (into (:seeds @state) (:canaries @state)) (:marker @state))]
    (swap! state assoc :rebalanced? true)
    {:conflict-checks conflict-checks
     :undrained-check-rejected? true
     :rebalance-id rebalance-id
     :rebalance-status final-status
     :objects objects}))

(defn classify-decommission-rebalance-probe
  "Decide the outcome of probing `POST /rustfs/admin/v5/cluster:startRebalance` during
  pool decommission:
    - `:skip-already-completed` when pre-probe status is already `:completed`
    - `:decommission-failed` when pre-probe or post-probe status is `:failed`
    - `:conflict-blocked` when `POST /rebalance/start` returned HTTP 400 or 409
    - `:stop-and-settle-race` when `POST /rebalance/start` returned 2xx AND
      post-probe status proves decommission completed during the race (caller
      MUST stop and settle the rebalance and NOT count it as conflict evidence)
    - `:fail-unexpected-status` for any other response (e.g. 2xx while active,
      2xx with unknown decommission state, or unexpected 5xx/4xx status)."
  ([pre-state]
   (case pre-state
     :completed :skip-already-completed
     :failed :decommission-failed
     :probe))
  ([pre-state reb-status post-state]
   (cond
     (= :completed pre-state) :skip-already-completed
     (or (= :failed pre-state) (= :failed post-state)) :decommission-failed
     (#{400 409} reb-status) :conflict-blocked
     (and (number? reb-status) (<= 200 reb-status 299) (= :completed post-state)) :stop-and-settle-race
     :else :fail-unexpected-status)))

(defn- stop-and-settle-rebalance!
  "Stop a rebalance that was legitimately accepted during a decommission
  completion race and poll until no pool remains active before maintenance entry."
  [trace test http coordinator rebalance-id]
  (let [stop-resp (admin/stop-pool-rebalance!
                   (merge (select-keys test [:access-key :secret-key])
                          {:http http :endpoint (node-endpoint test coordinator)}))]
    (swap! trace conj {:node coordinator :route :rebalance-stop-after-race
                       :status (:status stop-resp) :body (:body stop-resp)})
    (let [deadline (+ (System/nanoTime) (* 45 1000000000))]
      (loop []
        (let [st-resp (record-response! trace test http coordinator :rebalance-status)
              st-doc (admin/response-json st-resp)
              entries (or (admin/pool-entries st-doc) [])
              statuses (mapv #(str/lower-case (str (get % "status" ""))) entries)
              still-active? (or (not (map? st-doc))
                                (= :active (when (string? rebalance-id)
                                             (admin/movement-state :rebalance rebalance-id st-doc)))
                                (some #{"running" "started" "inprogress" "in_progress" "queued"} statuses))]
          (cond
            (not still-active?)
            {:stop-status (:status stop-resp) :settled-status (:status st-resp)}

            (>= (System/nanoTime) deadline)
            (throw (ex-info "Failed to stop and settle rebalance accepted during decommission completion race."
                            {:rebalance-id rebalance-id :stop-response stop-resp :status-response st-resp}))

            :else
            (do (Thread/sleep 1000) (recur))))))))

(defn- retirement!
  [trace test http nodes remaining after geometry config]
  (let [retired (filterv (complement (set remaining)) nodes)
        coordinator (first remaining)
        survivors-before (process-snapshot! test remaining)
        log-offsets (node-log-offsets! test remaining)
        started (admin/start-pool-decommission!
                 (merge (select-keys test [:access-key :secret-key])
                        {:http http :endpoint (node-endpoint test coordinator)
                         :pool-id 0 :budget-ms 45000}))
        _ (swap! trace conj {:route :pool-decommission-start :status (:status started) :body (:body started)})
        ;; Sample decommission status BEFORE probing rebalance conflict; stop and
        ;; settle any rebalance accepted during a completion race rather than
        ;; leaving it running or counting it as conflict evidence.
        conflict-probe
        (let [pre-resp (record-response! trace test http coordinator :pool-decommission)
              pre-state (admin/movement-state :decommission 0 (admin/response-json pre-resp))]
          (case (classify-decommission-rebalance-probe pre-state)
            :skip-already-completed
            {:outcome :skipped-decommission-completed
             :conflict-proven? false
             :pre-state pre-state}

            :decommission-failed
            (throw (ex-info "Pool decommission failed before conflict probe." {:response pre-resp}))

            (let [reb (raw-post! test http coordinator (:rebalance-start admin/paths) "{}")
                  reb-doc (admin/parse-json-body reb)
                  reb-id (when (map? reb-doc) (get reb-doc "id"))
                  post-resp (record-response! trace test http coordinator :pool-decommission)
                  post-state (admin/movement-state :decommission 0 (admin/response-json post-resp))
                  decision (classify-decommission-rebalance-probe pre-state (:status reb) post-state)]
              (swap! trace conj {:node coordinator :route :rebalance-start-during-decommission
                                 :status (:status reb) :body (:body reb)
                                 :pre-state pre-state :decommission-state post-state
                                 :decision decision})
              (case decision
                :conflict-blocked
                {:outcome :conflict-blocked
                 :conflict-proven? true
                 :status (:status reb)
                 :pre-state pre-state
                 :decommission-state post-state}

                :stop-and-settle-race
                (let [settled (stop-and-settle-rebalance! trace test http coordinator reb-id)]
                  {:outcome :accepted-after-decommission-race
                   :conflict-proven? false
                   :status (:status reb)
                   :rebalance-id reb-id
                   :settled settled
                   :pre-state pre-state
                   :decommission-state post-state})

                :decommission-failed
                (throw (ex-info "Pool decommission failed during conflict probe."
                                {:rebalance reb :decommission post-resp}))

                (do
                  (when (and (number? (:status reb)) (<= 200 (:status reb) 299))
                    (try (stop-and-settle-rebalance! trace test http coordinator reb-id)
                         (catch Throwable _)))
                  (throw (ex-info "Unexpected response from rebalance conflict probe during decommission."
                                  {:rebalance reb :pre-state pre-state
                                   :decommission-state post-state :decommission post-resp})))))))
        deadline (+ (System/nanoTime) (* 180 1000000000))
        complete (loop []
                   (let [response (record-response! trace test http coordinator :pool-decommission)
                         doc (admin/response-json response)
                         movement (admin/movement-state :decommission 0 doc)]
                     (case movement
                       :completed doc
                       :failed (throw (ex-info "Pool decommission failed." {:response response}))
                       (if (>= (System/nanoTime) deadline)
                         (throw (ex-info "Pool decommission never proved completion." {:response response :state movement}))
                         (do (Thread/sleep 1500) (recur))))))
        entry (some #(when (== 0 (get % "id" -1)) %) (admin/pool-entries complete))
        detail (get entry "decommissionInfo")]
    (require! (and (empty? (get detail "unresolvedEntries"))
                   (zero? (get detail "objectsDecommissionFailed" 0))
                   (or (nil? (get detail "capacityReservation"))
                       (some? (get-in detail ["capacityReservation" "releasedAt"]))))
              "Pool completed with unresolved migration work." {:status complete})
    (let [new-pool-count (count geometry)
          old-pool-count (inc new-pool-count)]
      (if (= :hot (:expansion-mode test))
        (do
          (begin! trace test http coordinator "decommission")
          (db/stage-expansion-config! test remaining after config)
          (require-document!
           (record-response! trace test http coordinator :pool-config-check "{}")
           #(true? (get % "valid")) "Retirement configuration check failed.")
          (await-preflight! trace test http coordinator "{}")
          (reload! trace test http coordinator "{\"apply\":true}" old-pool-count new-pool-count "decommission")
          (require! (= survivors-before (process-snapshot! test remaining))
                    "A survivor restarted during hot retirement." {:before survivors-before})
          (stop! test retired))
        (do
          (stop! test nodes)
          (db/stage-expansion-config! test remaining after config)
          (boot! test remaining)
          (ready! test remaining)))
      ;; Single-pool decommission safety: retiring the last surviving pool must be rejected.
      (when (== 1 new-pool-count)
        (let [last-pool-attempt (admin/try-start-decommission! (admin-options test http coordinator))]
          (swap! trace conj {:node coordinator :route :decommission-last-pool-check
                             :status (:status last-pool-attempt) :body (:body last-pool-attempt)})
          (require! (not (<= 200 (:status last-pool-attempt) 299))
                    "Cluster allowed decommissioning the last remaining pool."
                    {:response last-pool-attempt}))))
    (let [survivor-logs (collect-node-logs! test remaining log-offsets)
          dr-statuses (collect-delete-recovery-statuses! test http remaining)
          movement-starvation (evaluate-movement-gate-starvation
                               {:node-logs survivor-logs
                                :pool-leaders (pool-leader-nodes-for-geometry remaining geometry)})
          _ (require! (true? (:valid? movement-starvation))
                      "Post-retirement data_movement_operation_gate starvation or missing log evidence."
                      movement-starvation)
          delete-recovery-conv (evaluate-delete-recovery-convergence
                                {:node-logs survivor-logs
                                 :delete-recovery-statuses dr-statuses})
          _ (require! (true? (:valid? delete-recovery-conv))
                      "Post-retirement delete-recovery convergence failed or lacked delete_recovery_status."
                      delete-recovery-conv)]
      {:drain complete
       :conflict-probe conflict-probe
       :retired retired
       :surviving (evidence! trace test http remaining after geometry config)
       :movement-gate-starvation movement-starvation
       :delete-recovery-convergence delete-recovery-conv})))

(defn target-config
  "Compute baseline, multi-stage transition plans, and final target topology
  geometry and RUSTFS_VOLUMES for `test` (supporting 2-pool and heterogeneous
  3-pool scenarios such as `4x4 [1x16] -> +8x8 [4x16] -> +12x4 [3x16]`)."
  [test]
  (let [scenario (:expansion-scenario test)
        topology (:topology test)
        port (:s3-port test)
        pool-topos (scenario-pool-topologies topology scenario)
        parity (case scenario
                 :mixed-width 2
                 :retained-ec-drift 3
                 (:parity (profiles topology)))
        pool-specs (vec (map-indexed
                         (fn [idx t]
                           (let [base (profiles t)
                                 p (if (and (= :snsd-mixed-width scenario) (pos? idx))
                                     (:parity base)
                                     parity)]
                             (assoc base :parity p)))
                         pool-topos))
        all-nodes (vec (:nodes test))
        ;; Partition cluster nodes per pool sequentially.
        pool-node-groups
        (loop [rem all-nodes
               [t & more] pool-topos
               groups []]
          (if-not t
            groups
            (let [n (:nodes (profiles t))
                  grp (subvec rem 0 n)]
              (recur (subvec rem n) more (conj groups grp)))))
        pool-volumes (mapv (fn [grp t] (topo/volumes-arg grp t port 1))
                           pool-node-groups pool-topos)
        old (first pool-node-groups)
        joining (vec (mapcat identity (rest pool-node-groups)))
        before (first pool-volumes)
        added (str/join " " (rest pool-volumes))
        after (str/join " " pool-volumes)
        stages (vec
                (for [idx (range 1 (count pool-topos))]
                  (let [stage-retained (vec (mapcat identity (subvec pool-node-groups 0 idx)))
                        stage-joining (nth pool-node-groups idx)
                        stage-before (str/join " " (subvec pool-volumes 0 idx))
                        stage-added (nth pool-volumes idx)
                        stage-after (str/join " " (subvec pool-volumes 0 (inc idx)))]
                    {:stage-index idx
                     :retained stage-retained
                     :joining stage-joining
                     :before stage-before
                     :added stage-added
                     :after stage-after
                     :before-geometry (subvec pool-specs 0 idx)
                     :target-geometry (subvec pool-specs 0 (inc idx))})))]
    {:before before
     :retained old
     :joining joining
     :added added
     :pool-topologies pool-topos
     :baseline-geometry [(first pool-specs)]
     :target-geometry pool-specs
     :target-geometry-tuples (geometry-tuples pool-specs)
     :stages stages
     :after after}))

(defn- append!
  [trace test http state]
  (let [{:keys [before retained joining baseline-geometry stages] :as target} (target-config test)
        all-nodes (into retained joining)
        scenario (:expansion-scenario test)
        config (:expansion-policy test)
        baseline (evidence! trace test http retained before baseline-geometry config)
        seeds (:seeds @state)
        marker (:marker @state)
        mode (:expansion-mode test)]
    (loop [[stage & more] stages
           prev-evidence baseline
           last-reload nil
           stage-reloads []]
      (if-not stage
        (do
          (swap! state assoc :expanded prev-evidence :target target)
          {:scenario scenario :mode mode :baseline baseline :expanded prev-evidence
           :stage-reloads stage-reloads
           :cutover (:cutover last-reload)
           :cutovers (vec (keep :cutover stage-reloads))
           :scanner-rebind (:scanner-rebind last-reload)
           :scanner-rebinds (vec (keep :scanner-rebind stage-reloads))
           :movement-gate-starvation (:movement-gate-starvation last-reload)
           :cross-node-sweep (:cross-node-sweep last-reload)
           :fault-evidence (:fault-evidence last-reload)
           :idempotency-evidence (:idempotency-evidence last-reload)
           :objects (versioned-evidence! test all-nodes (into seeds (:canaries @state)) marker)})
        (let [stage-retained (:retained stage)
              stage-joining (:joining stage)
              stage-nodes (into stage-retained stage-joining)
              reload (if (= :hot mode)
                       (hot-expand! trace test http stage-retained stage-joining
                                    (:before stage) (:after stage) (:target-geometry stage) config state)
                       (cold-expand! test stage-retained stage-nodes (:after stage) config))
              ;; Pre-restart persistent config verification: `evidence!` validates
              ;; `config-snapshot!` on EVERY node (retained + joining) before any restart.
              expanded (evidence! trace test http stage-nodes (:after stage) (:target-geometry stage) (expanded-policy test))
              retained-processes (select-keys (:processes expanded) stage-retained)]
          (compare-durable! prev-evidence expanded)
          (if (= :hot mode)
            (require! (and (= (:processes prev-evidence) retained-processes)
                           (every? #(== % (get reload "newGeneration")) (vals (:topology-generations expanded))))
                      "Hot cutover restarted a retained process or left an old generation." {:expanded expanded})
            (require! (different-processes? (:processes prev-evidence) retained-processes)
                      "Cold expansion did not restart every retained process." {:expanded expanded}))
          (recur more expanded reload (conj stage-reloads reload)))))))

(defn- verify-restart! [trace test http state]
  (let [{:keys [expanded target seeds marker canaries]} @state
        {:keys [after target-geometry]} target
        nodes (db/active-cluster-nodes test)
        config (expanded-policy test)]
    (require! (and expanded after) "Restart requires a verified expansion." {})
    ;; 1. Node-by-node rolling restart (sourcing only RUSTFS_CONFIG_FILE on each node).
    (let [rolling (rolling-restart! trace test http nodes after target-geometry config seeds canaries marker)
          after-rolling (:restarted rolling)]
      (compare-durable! expanded after-rolling)
      ;; 2. Simultaneous full-cluster restart (sourcing only RUSTFS_CONFIG_FILE on each node).
      (restart! test nodes)
      (let [restarted (evidence! trace test http nodes after target-geometry config)
            objects (versioned-evidence! test nodes (into seeds canaries) marker)]
        (compare-durable! after-rolling restarted)
        (require! (and (= (:geometry expanded) (:geometry after-rolling) (:geometry restarted))
                       (different-processes? (:processes after-rolling) (:processes restarted)))
                  "Complete restart changed geometry or did not replace all RustFS processes."
                  {:expanded expanded :after-rolling after-rolling :restarted restarted})
        (swap! state assoc :expanded? true :expanded restarted)
        {:rolling rolling :restarted restarted :objects objects}))))

(defn- rejection-pattern [scenario]
  (case scenario
    :mixed-width
    #"(?is)(stripe|set|erasure).{0,100}(width|size|drive.count).{0,100}(mismatch|different|uniform|inconsistent|equal|must match)|(mismatch|different|inconsistent).{0,100}(stripe|set|erasure).{0,60}(width|size|drive.count)"

    :snsd-mixed-width
    #"(?is)(stripe|set|erasure).{0,100}(width|size|drive.count).{0,100}(mismatch|different|uniform|inconsistent|equal|must match)|(mismatch|different|inconsistent).{0,100}(stripe|set|erasure).{0,60}(width|size|drive.count)|single.drive.{0,100}(unsupported|cannot|not supported|not permitted|mismatch)"

    :parity-capacity
    #"(?is)parity.{0,120}(less than or equal to|exceeds|max(imum)?|greater than.{0,10}half)|(?:exceeds|max(imum)?).{0,80}parity|(stripe|set|erasure).{0,100}(width|size|drive.count).{0,100}(mismatch|different|uniform|inconsistent|must match)"

    (:parity-drift :retained-ec-drift)
    #"(?is)(different|mismatch|inconsistent|drift).{0,100}(parity|storage.class|ec)|(parity|storage.class).{0,100}(different|mismatch|inconsistent|drift)"

    :stripe-width-drift
    #"(?is)(different|mismatch|inconsistent|drift).{0,100}(erasure.set.drive.count|stripe.width|set.size|drive.count|config)|(erasure.set.drive.count|stripe.width|set.size|drive.count).{0,100}(different|mismatch|inconsistent|drift)"))

(defn rejected-by-policy? [scenario text]
  (boolean (and (string? text) (re-find (rejection-pattern scenario) text))))

(defn evaluate-hot-rejection
  "Pure validator for negative hot-expansion policy rejection (`hot-reject!`).
  Decodes diagnostic JSON bodies independently of HTTP status so 400/409/422
  JSON responses from `/pools/config/check`, `/pools/preflight`, and
  `/pools/maintenance/exit` retain structured errors. A 412 on exit must name
  the policy violation in a PreconditionFailed XML message."
  [scenario check preflight apply-response]
  (let [drift? (drift-scenario? scenario)
        check-doc (admin/parse-json-body check)
        preflight-doc (admin/parse-json-body preflight)
        check-text (str/join "\n" (preflight-error-texts check))
        preflight-text (str/join "\n" (preflight-error-texts preflight))
        apply-text (str/join "\n" (preflight-error-texts apply-response))
        check-status (:status check)
        preflight-status (:status preflight)
        apply-status (:status apply-response)
        check-rejected?
        (and (or (and (= 200 check-status) (map? check-doc) (false? (get check-doc "valid")))
                 (and (#{400 409 422} check-status)
                      (not (true? (get check-doc "valid")))))
             (or (rejected-by-policy? scenario check-text)
                 (rejected-by-policy? scenario (:body check))))
        preflight-flags-ok?
        (cond
          (= 200 preflight-status)
          (and (map? preflight-doc)
               (false? (get preflight-doc "ready"))
               (false? (get preflight-doc "readyForHotReload")))

          (#{400 409 422} preflight-status)
          (and (not (true? (get preflight-doc "ready")))
               (not (true? (get preflight-doc "readyForHotReload")))
               (or (not (and (map? preflight-doc) (contains? preflight-doc "ready")))
                   (false? (get preflight-doc "ready")))
               (or (not (and (map? preflight-doc) (contains? preflight-doc "readyForHotReload")))
                   (false? (get preflight-doc "readyForHotReload")))
               (or (rejected-by-policy? scenario preflight-text)
                   (rejected-by-policy? scenario (:body preflight))))

          :else false)
        preflight-rejected?
        (and preflight-flags-ok?
             (or (not drift?)
                 (rejected-by-policy? scenario preflight-text)
                 (rejected-by-policy? scenario (:body preflight))))
        apply-rejected?
        (cond
          (:unplanned-reload-rejected? apply-response)
          (and (= 400 apply-status) (false? (get preflight-doc "valid"))
               (seq (get preflight-doc "issues")) (not (contains? preflight-doc "planId")))
          (= 412 apply-status)
          (and (string? (:body apply-response))
               (rejected-by-policy? scenario
                                    (second (re-matches maintenance-precondition-error (str/trim (:body apply-response))))))
          :else
          (and (#{400 409 422} apply-status)
               (or (rejected-by-policy? scenario apply-text)
                   (rejected-by-policy? scenario (:body apply-response)))))]
    {:valid? (boolean (and (or drift? check-rejected?)
                           preflight-rejected?
                           apply-rejected?))
     :drift? drift?
     :check-rejected? (boolean check-rejected?)
     :preflight-rejected? (boolean preflight-rejected?)
     :apply-rejected? (boolean apply-rejected?)}))

(defn- hot-reject!
  [trace test http coordinator scenario]
  (let [drift? (drift-scenario? scenario)
        check (record-response! trace test http coordinator :pool-config-check "{}")
        deadline (+ (System/nanoTime) (* 45 1000000000))
        preflight (loop []
                    (let [reply (record-response! trace test http coordinator :pool-preflight "{}")
                          document (admin/parse-json-body reply)
                          reply-text (str/join "\n" (preflight-error-texts reply))]
                      (if (or (not drift?)
                              (and (= 200 (:status reply))
                                   (true? (get document "readyForHotReload")))
                              (rejected-by-policy? scenario reply-text)
                              (rejected-by-policy? scenario (:body reply))
                              (>= (System/nanoTime) deadline))
                        reply
                        (do (Thread/sleep 750) (recur)))))
        apply-response (if (and (false? (get (admin/response-json preflight) "valid"))
                                (seq (get (admin/response-json preflight) "issues")))
                         (admin/reject-unplanned-reload! (admin-options test http coordinator) trace)
                         (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":true}"))
        verdict (evaluate-hot-rejection scenario check preflight apply-response)]
    (require! (:valid? verdict)
              "The invalid topology did not produce a concrete RustFS policy rejection."
              {:scenario scenario :verdict verdict
               :check check :preflight preflight :apply apply-response})))

(defn- serves-s3? [test node]
  (let [conn (start-client test node)]
    (try
      (s3/list-buckets! conn)
      true
      (catch Exception _ false)
      (finally (s3/close-client! conn)))))

(defn- boot-expecting-rejection!
  [trace test nodes scenario]
  (let [offsets (c/on-nodes test nodes
                            (fn [_ _] (c/su (str/trim (c/exec :stat :-c "%s" db/log-file
                                                              (c/lit "2>/dev/null || echo 0"))))))
        deadline (+ (System/nanoTime) (* 50 1000000000))]
    (boot! test nodes)
    (loop []
      (let [logs (c/on-nodes test nodes
                             (fn [_ node]
                               (c/su (c/exec :tail :-c (str "+" (inc (parse-long (get offsets node))))
                                             db/log-file))))
            reachable? (some (partial serves-s3? test) nodes)
            diagnostics (update-vals logs #(filterv (partial rejected-by-policy? scenario) (str/split-lines %)))]
        (require! (not reachable?) "Cold startup admitted a forbidden topology." {:scenario scenario})
        (cond
          (some seq (vals diagnostics))
          (if (or (every? seq (vals diagnostics))
                  (and (drift-scenario? scenario) (>= (count (filter seq (vals diagnostics))) 1)))
            (swap! trace conj {:route :cold-startup-rejection :diagnostics diagnostics})
            (if (>= (System/nanoTime) deadline)
              (throw (ex-info "Cold startup never proved a topology policy rejection across nodes."
                              {:scenario scenario :logs (update-vals logs #(subs % 0 (min 2048 (count %))))}))
              (do (Thread/sleep 1000) (recur))))

          (>= (System/nanoTime) deadline)
          (throw (ex-info "Cold startup never proved a topology policy rejection."
                          {:scenario scenario :logs (update-vals logs #(subs % 0 (min 2048 (count %))))}))

          :else (do (Thread/sleep 1000) (recur)))))))

(defn- fresh-start! [trace test http]
  (let [scenario (:expansion-scenario test)
        topology (:topology test)
        {:keys [nodes]} (topo/topologies topology)
        nodes (subvec (:nodes test) 0 nodes)
        volumes (topo/volumes-arg nodes topology (:s3-port test) 1)
        config (:expansion-policy test)
        [volumes width] (case scenario
                          :startup-1x2 [(str/replace volumes "data{1...4}" "data{1...2}") 2]
                          :startup-1x3 [(str/replace volumes "data{1...4}" "data{1...3}") 3]
                          (:startup-2x1 :startup-3x1) [(str/replace volumes "data{1...2}" "data1") (count nodes)]
                          (:startup-low-parity :startup-zero-parity) [volumes 6])
        parity (if (= :startup-zero-parity scenario) 0 1)
        geometry [{:width width :parity parity :nodes (count nodes) :set-count 1}]]
    (db/stage-expansion-config! test nodes volumes config)
    (boot! test nodes)
    (ready! test nodes)
    (let [startup (evidence! trace test http nodes volumes geometry config)
          seeds (seeds! test)
          marker (delete-seed! test (first nodes))]
      (versioned-evidence! test nodes seeds marker)
      (restart! test nodes)
      (let [restarted (evidence! trace test http nodes volumes geometry config)]
        (compare-durable! startup restarted)
        (require! (different-processes? (:processes startup) (:processes restarted))
                  "Fresh-start restart did not replace each process." {:restarted restarted})
        {:baseline startup :restarted restarted
         :objects (versioned-evidence! test nodes seeds marker)}))))

(defn drift-node-configs
  "Return `{:retained-map {node policy} :joining-map {node policy}}` for a negative
  scenario. For drift scenarios, EVERY node receives identical `RUSTFS_VOLUMES`
  while differing specifically in `RUSTFS_STORAGE_CLASS_STANDARD` or
  `RUSTFS_ERASURE_SET_DRIVE_COUNT`."
  [scenario retained joining base-config]
  (case scenario
    :parity-drift
    {:retained-map (zipmap retained (repeat base-config))
     :joining-map (zipmap joining (repeat (assoc base-config :RUSTFS_STORAGE_CLASS_STANDARD "EC:2")))}

    :retained-ec-drift
    (let [drifted-peer (second retained)]
      {:retained-map (assoc (zipmap retained (repeat base-config))
                            drifted-peer (assoc base-config :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"))
       :joining-map (zipmap joining (repeat base-config))})

    :stripe-width-drift
    {:retained-map (zipmap retained (repeat base-config))
     :joining-map (zipmap joining (repeat (assoc base-config :RUSTFS_ERASURE_SET_DRIVE_COUNT "4")))}

    {:retained-map (zipmap retained (repeat base-config))
     :joining-map (zipmap joining (repeat base-config))}))

(defn- stage-per-node-configs!
  [test node->config volumes]
  (doseq [[node cfg] node->config]
    (db/stage-expansion-config! test [node] volumes cfg)))

(defn- reject!
  [trace test http state]
  (let [{:keys [before retained joining after baseline-geometry]} (target-config test)
        nodes (into retained joining)
        coordinator (first retained)
        config (:expansion-policy test)
        scenario (:expansion-scenario test)
        drift? (drift-scenario? scenario)
        {:keys [retained-map joining-map]} (drift-node-configs scenario retained joining config)
        baseline (evidence! trace test http retained before baseline-geometry config)]
    (if (= :hot (:expansion-mode test))
      (do
        (begin! trace test http coordinator "expand")
        ;; Every node receives identical RUSTFS_VOLUMES (`after`); drift scenarios
        ;; inject per-node EC or stripe-width config divergence.
        (stage-per-node-configs! test retained-map after)
        (stage-per-node-configs! test joining-map after)
        (when drift? (boot! test joining))
        (try
          (hot-reject! trace test http coordinator scenario)
          (finally
            (when drift? (stop! test joining))
            (db/stage-expansion-config! test retained before config)
            (require-document!
             (record-response! trace test http coordinator :pool-maintenance-exit "{\"apply\":false}")
             #(and (true? (get % "aborted")) (true? (get % "maintenanceExited")))
             "Rejected hot expansion could not exit maintenance cleanly."))))
      (do
        (stop! test retained)
        (stage-per-node-configs! test retained-map after)
        (stage-per-node-configs! test joining-map after)
        (try
          (boot-expecting-rejection! trace test nodes scenario)
          (finally
            (stop! test nodes)
            (db/stage-expansion-config! test retained before config)
            (boot! test retained)
            (ready! test retained)))))
    (let [restored (evidence! trace test http retained before baseline-geometry config)]
      (compare-durable! baseline restored)
      (when (= :hot (:expansion-mode test))
        (require! (= (:processes baseline) (:processes restored))
                  "Rejected hot expansion restarted a retained process." {:restored restored}))
      (swap! state assoc :rejected? true)
      {:scenario scenario :mode (:expansion-mode test) :baseline baseline :restored restored
       :objects (versioned-evidence! test retained (:seeds @state) (:marker @state))})))

(defn- retire! [trace test http state]
  (require! (:expanded? @state) "Retirement requires a verified expansion and restart." {})
  (let [{:keys [joining added target-geometry]} (:target @state)
        nodes (db/active-cluster-nodes test)
        survivors joining
        volumes added
        config (expanded-policy test)
        geometry (vec (rest target-geometry))
        retired (retirement! trace test http nodes survivors volumes geometry config)
        objects (into (:seeds @state) (:canaries @state))
        preserved (versioned-evidence! test survivors objects (:marker @state))]
    (compare-durable! (update (:expanded @state) :formats select-keys survivors) (:surviving retired))
    (restart! test survivors)
    (let [final (evidence! trace test http survivors volumes geometry config)]
      (compare-durable! (:surviving retired) final)
      (cond-> {:retirement retired :final final :before-restart-objects preserved
               :objects (versioned-evidence! test survivors objects (:marker @state))}
        (:movement-gate-starvation retired)
        (assoc :movement-gate-starvation (:movement-gate-starvation retired))
        (:delete-recovery-convergence retired)
        (assoc :delete-recovery-convergence (:delete-recovery-convergence retired))))))

(defn- victim-put-overlap? [{:keys [fault victim start end]} target put-start put-end]
  (and (= :peer-commit-drop fault) (some? target) (= victim target)
       (every? number? [start put-start put-end])
       (< put-start put-end) (< start put-end)
       (or (nil? end) (< put-start end))))

(defn- canary-put-error [error]
  (let [classified (s3/classify-exception error)
        response (when (instance? software.amazon.awssdk.services.s3.model.S3Exception error)
                   (some-> error .awsErrorDetails .sdkHttpResponse))]
    (cond-> classified
      (and response (= 503 (:status classified)))
      (assoc :subcause (.orElse (.firstMatchingHeader response "x-rustfs-503-subcause") nil)
             :readiness-pending (.orElse (.firstMatchingHeader response "x-rustfs-readiness-pending") nil)))))

(defn- readiness-rejection? [{:keys [status subcause readiness-pending]}]
  (and (= 503 status) (= "readiness_pending" subcause)
       (string? readiness-pending) (not (str/blank? readiness-pending))))

(defn- run-canary! [test state st0 target key]
  (let [retained (:retained st0)
        coordinator (first retained)
        role (node-role retained target)
        body (str "canary-payload:" key)
        expected-sha (s3/sha256-hex body)
        conn (start-client test target)]
    (try
      ;; Step 1: Isolate PUT exception handling so the pre-commit joining 503
      ;; exemption ONLY applies to a rejected PUT on a genuinely pre-commit
      ;; joining node and NEVER swallows post-PUT readback errors.
      (when (not= :joining role)
        (when-let [dispatch (::next-retained-put st0)]
          (deliver dispatch key)))
      (let [pre-commit-joining? (and (= :joining role)
                                     (contains? (:pre-commit-joining st0) target)
                                     (contains? (:pre-commit-joining @state) target))
            done (when (and (= :fault-peer-commit-drop (:expansion-scenario test))
                            (= :retained role))
                   (promise))
            _ (when done (swap! state assoc-in [::pending-puts target key] done))
            put-start (util/relative-time-nanos)
            put-res
            (try
              (let [put (s3/put-object! conn (:bucket test) key body)]
                {:ok? true :put put :put-end (util/relative-time-nanos)})
              (catch Exception error
                (let [put-end (util/relative-time-nanos)
                      classified (canary-put-error error)]
                  (cond
                    (and pre-commit-joining? (readiness-rejection? classified))
                    {:ok? false :pre-commit-503? true
                     :record {:key key :target-node target :role role
                              :put-start put-start :pre-commit-503? true :classified classified}}

                    (and done (= :indeterminate (:class classified))
                         (victim-put-overlap? (:fault-window @state) target put-start put-end))
                    (let [rec {:key key :target-node target :role role
                               :phase :put :put-start put-start :put-end put-end
                               :sha256 expected-sha :fault-window-victim? true
                               :classified classified}]
                      (swap! state update :indeterminate-victim-writes (fnil conj []) rec)
                      {:ok? false :fault-window-victim? true :record rec})

                    :else
                    (throw (ex-info (str "Live cutover canary PUT failed on " target " (" (name role) "): " (.getMessage error))
                                    {:key key :target-node target :role role
                                     :phase :put :classified classified}
                                    error)))))
              (finally
                (when done
                  (swap! state update-in [::pending-puts target] dissoc key)
                  (deliver done true))))]
        (if-not (:ok? put-res)
          put-res
          (let [{:keys [version-id sha256]} (:put put-res)
                record {:key key :version-id version-id :sha256 sha256
                        :target-node target :role role}]
            ;; Step 2: Retain EVERY acknowledged versioned write IMMEDIATELY before
            ;; readbacks so failed readbacks never drop durable writes from `:canaries`.
            (when (seq version-id)
              (swap! state update :canaries (fnil conj []) record))
            (require! (and (seq version-id) (= expected-sha sha256))
                      "Acknowledged live write returned missing version-id or mismatched digest."
                      {:key key :target-node target :role role
                       :version-id version-id :expected-sha expected-sha :sha256 sha256})
            ;; Once acknowledged, even a victim's local versioned GET must succeed.
            (let [local (try
                          (read-version! conn (:bucket test) key version-id)
                          (catch Exception error
                            (throw (ex-info (str "Live cutover canary readback failed on " target
                                                 " (" (name role) ") after acknowledged PUT: " (.getMessage error))
                                            {:key key :target-node target :role role :version-id version-id
                                             :phase :local-readback :acknowledged? true
                                             :classified (s3/classify-exception error)}
                                            error))))]
              (require! (= sha256 (:sha256 local))
                        "Acknowledged live write was not readable by version."
                        {:key key :target-node target :role role :version-id version-id
                         :expected sha256 :observed (:sha256 local)}))
            ;; Step 4: Coordinator cross-node readback for joining-node writes.
            (when (and (not= target coordinator) (= :joining role))
              (let [coord-conn (start-client test coordinator)]
                (try
                  (let [coord-read (try
                                     (read-version! coord-conn (:bucket test) key version-id)
                                     (catch Exception error
                                       (throw (ex-info (str "Live cutover canary coordinator readback failed for "
                                                            target " (" (name role) ") after acknowledged PUT: "
                                                            (.getMessage error))
                                                       {:key key :target-node target :coordinator coordinator
                                                        :role role :version-id version-id
                                                        :phase :coordinator-readback :acknowledged? true
                                                        :classified (s3/classify-exception error)}
                                                       error))))]
                    (require! (= sha256 (:sha256 coord-read))
                              "Joining node acknowledged a conflicting-generation write unreadable on coordinator."
                              {:key key :target-node target :coordinator coordinator
                               :version-id version-id :expected sha256 :observed (:sha256 coord-read)}))
                  (finally (s3/close-client! coord-conn)))))
            {:ok? true :record (assoc record :put-start put-start :put-end (:put-end put-res))})))
      (finally (s3/close-client! conn)))))

(defn- canary! [test state op]
  ;; Rotate by actual invocations. The generator can evaluate and discard indices.
  (let [st (swap! state update ::canary-count (fnil inc 0))
        nodes (or (seq (:canary-nodes st)) (:retained st))
        target (canary-target-node nodes (dec (::canary-count st)))]
    (run-canary! test state st target (str "canary-" (get-in op [:value :index])))))

(def ^:private quorum-rejection-codes
  #{"XMinioWriteQuorum" "XMinioInsufficientWriteQuorum"})

(defn- quorum-rejection-evidence
  "Require a single cause/store/HTTP sequence for the only PUT of this key
  in the coordinator log window. Only the latter two events always carry IDs."
  [log bucket key request-id voter-count expected]
  (let [uri (str "/" bucket "/" key)
        resource (str bucket "/" key "@latest")
        relevant? (fn [entry]
                    (case (get entry "event")
                      "namespace_lock_acquire" (= resource (get entry "resource"))
                      "set_disk_write" (and (= "write_quorum_unavailable" (get entry "state"))
                                            (= bucket (get entry "bucket")) (= key (get entry "object")))
                      "put_object_store_returned" (and (= bucket (get entry "bucket")) (= key (get entry "key")))
                      "http_request_completed" (and (= "PUT" (get entry "method")) (= uri (get entry "uri")))
                      false))
        [cause store http :as events] (->> (str/split-lines log)
                                           (keep admin/parse-json-body)
                                           (filter relevant?)
                                           (take 4)
                                           vec)
        subcause (get http "subcause_503")
        status (get http "status_code")]
    (when (and (not (str/blank? request-id))
               (= 3 (count events))
               (= "put_object_store_returned" (get store "event"))
               (= "http_request_completed" (get http "event"))
               (= request-id (get cause "request_id" request-id) (get store "request_id") (get http "request_id"))
               (= "error" (get store "result"))
               (= "ServiceUnavailable" (get store "error_code"))
               (number? status) (== 503 status))
      (case (get cause "event")
        "namespace_lock_acquire"
        (let [required (get cause "required_quorum")
              achieved (get cause "achieved")]
          (when (and (= "namespace_lock_timeout" subcause)
                     (= "Exclusive" (get cause "mode"))
                     (= "timeout" (get cause "state") (get store "lock_failure_reason"))
                     (number? required) (== required (inc (quot voter-count 2)))
                     (number? achieved) (== achieved (long achieved)) (<= 0 achieved) (< achieved required))
            {:request-id request-id :kind :namespace-lock :resource resource
             :required (long required) :achieved (long achieved)}))

        "set_disk_write"
        (let [required (get cause "write_quorum")
              writers (get cause "available_writers")]
          (when (and (= "storage_write_quorum" subcause)
                     (= "Some(InsufficientWriteQuorum)" (get store "storage_error_code"))
                     (number? required) (== required (:write-quorum expected))
                     (number? writers) (== writers (:remaining expected)) (< writers required))
            {:request-id request-id :kind :disk-write :resource uri
             :required (long required) :achieved (long writers)}))
        nil))))

(defn- structured-quorum-rejection? [{:keys [class status code request-id quorum-evidence]}]
  (and (= :indeterminate class) (= 503 status)
       (or (contains? quorum-rejection-codes code)
           (and (= "ServiceUnavailable" code)
                (not (str/blank? request-id))
                (= request-id (:request-id quorum-evidence))))))

(defn- below-quorum-put! [test nodes conn bucket key body expected]
  ;; The default 5s client timeout expires before the distributed PUT lock's
  ;; 8s deadline. Keep the peer down for a single, definitive server response.
  (let [node (first nodes)
        timeout-ms (max 20000 (:request-timeout-ms test 5000))
        client (start-client (assoc test :request-timeout-ms timeout-ms) node)
        attempt (try
                  (let [offsets (node-log-offsets! test [node])]
                    (try
                      (select-keys (s3/put-object! client bucket key body) [:version-id :sha256])
                      (catch software.amazon.awssdk.services.s3.model.S3Exception error
                        (let [{:keys [status code] :as result} (s3/classify-exception error)]
                          (if (and (= 503 status) (= "ServiceUnavailable" code))
                            (let [request-id (.requestId error)
                                  log (get (collect-node-logs! test [node] offsets) node)]
                              (assoc result :request-id request-id
                                     :quorum-evidence (quorum-rejection-evidence
                                                       log bucket key request-id (count nodes) expected)))
                            result)))
                      (catch Exception error (s3/classify-exception error))))
                  (finally (s3/close-client! client)))]
    (require! (structured-quorum-rejection? attempt)
              "Below-quorum PUT did not produce a proven rejection before recovery."
              {:attempt attempt :timeout-ms timeout-ms})
    (assoc attempt :before-recovery (observe-write-absence! conn bucket key))))

(defn quorum-write-proof
  "Prove a one-node-loss write from its classified attempt and the object state
   observed after the stopped node returns. An indeterminate response stays
   indeterminate until that read."
  [expected attempt recovered body-sha]
  (let [available? (:write-available? expected)
        class (:class attempt)
        acknowledged? (and (seq (:version-id attempt)) (= body-sha (:sha256 attempt)))
        present? (true? (:present? recovered))
        same? (and present? (= body-sha (:sha256 recovered)))
        write (merge (select-keys attempt [:class :status :code :version-id :sha256 :request-id :quorum-evidence :before-recovery])
                     {:reconciled (cond
                                    acknowledged? :acknowledged
                                    present? :present
                                    (false? (:present? recovered)) :absent
                                    :else :unreadable)})
        failure (fn [message] {:proven? false :message message :write write})]
    (cond
      (:read-error recovered)
      (failure "Could not read one-node-down after recovery.")

      available?
      (cond
        acknowledged?
        {:proven? true :write write
         :canary {:key "one-node-down" :version-id (:version-id attempt) :sha256 body-sha}}

        (and (= :indeterminate class) same?)
        {:proven? true
         :write (assoc write :version-id (:version-id recovered) :sha256 body-sha)
         :canary {:key "one-node-down" :version-id (:version-id recovered) :sha256 body-sha}}

        (= :indeterminate class)
        (failure "Indeterminate quorum write was not durable after recovery.")

        :else
        (failure "One-node loss prevented a quorum-backed write."))

      acknowledged?
      (failure "Below-quorum write was acknowledged.")

      (and (structured-quorum-rejection? attempt) (false? (:present? recovered)))
      {:proven? true :write (assoc write :after-recovery recovered)}

      (and (= :indeterminate class) present?)
      (failure "Indeterminate below-quorum write became durable after recovery.")

      :else
      (failure "Below-quorum write did not receive a structured write rejection."))))

(defn- recovery-ms [] (quot (System/nanoTime) 1000000))

(defn- wait-recovery-interval! [ms] (Thread/sleep (long ms)))

(defn- recovery-probe! [http endpoint path deadline]
  (let [remaining (- deadline (recovery-ms))]
    (if (pos? remaining)
      (try
        (let [response (admin/admin-request! {:observation-route (admin/observation-route test) :http http :endpoint endpoint :path path
                                              :timeout-ms (min remaining 2000)})]
          {:status (:status response) :body (admin/parse-json-body response)})
        (catch java.io.IOException _ {:status :unreachable}))
      {:status :deadline})))

(defn- retained-node-health! [test http node deadline]
  (let [endpoint (topo/endpoint-url node (:s3-port test 9000))
        local (recovery-probe! http endpoint "/health/ready" deadline)
        cluster (recovery-probe! http endpoint "/minio/health/cluster" deadline)
        storage (get-in local [:body "details" "storage"])
        metadata (get-in local [:body "details" "poolMetadata" "ready"])
        ready? (fn [response] (and (= 200 (:status response)) (true? (get-in response [:body "ready"]))))]
    {:node node :local-status (:status local) :cluster-status (:status cluster)
     :storage storage :pool-metadata-ready metadata
     :healthy? (and (ready? local) (ready? cluster)
                    (= "local_runtime" (get storage "source"))
                    (true? (get storage "readQuorum")) (true? (get storage "writeQuorum"))
                    (true? metadata)
                    (= [] (get storage "unavailableDrives")) (= [] (get storage "missingDrives")))}))

(defn- await-retained-readmission! [test http nodes started]
  ;; Match the returning-drive probes in docs/operations/rolling-restart.md.
  ;; S3 readiness and even a write quorum can mask a peer's returning drives.
  (let [deadline (+ started (* 1000 (:ready-timeout-sec test 60)))]
    (loop [rounds 0 stable 0 previous nil]
      (require! (< (recovery-ms) deadline)
                "Timed out waiting for all retained drives to return online."
                {:rounds rounds :stable-rounds stable :nodes previous})
      (let [samples (mapv #(retained-node-health! test http % deadline) nodes)
            now (recovery-ms)
            stable (if (and (seq samples) (every? :healthy? samples)) (inc stable) 0)
            evidence {:rounds (inc rounds) :stable-rounds stable :elapsed-ms (- now started) :nodes samples}]
        (require! (< now deadline) "Timed out waiting for all retained drives to return online." evidence)
        (if (= 3 stable)
          evidence
          (do (wait-recovery-interval! (min 2000 (- deadline now)))
              (recur (inc rounds) stable samples)))))))

(defn- survivor-writes! [test state survivors]
  ;; Launch one attempt per survivor before waiting on the restarted listener.
  ;; Collect all outcomes, even if another survivor fails or times out.
  (let [st @state
        requests (mapv (fn [node]
                         (future
                           (let [key (str "recovery-" (topo/node-name node))]
                             (try
                               (run-canary! test state st node key)
                               (catch Exception error
                                 {:ok? false :record {:target-node node :key key
                                                      :error (.getMessage error) :data (ex-data error)}})))))
                       survivors)]
    (mapv deref requests)))

(defn- readmitted-write-absence! [test nodes key]
  ;; A peer may expose an extra version only after its disks have rejoined.
  ;; The later durability sweeps check acknowledged versions, not extra keys.
  (into {}
        (for [node nodes]
          (let [conn (start-client test node)]
            (try
              [node (observe-write-absence! conn (:bucket test) key)]
              (catch Exception error
                (throw (ex-info "Could not prove below-quorum PUT absence after drive readmission."
                                {:node node :key key :observation (ex-data error)} error)))
              (finally (s3/close-client! conn)))))))

(defn- verify-quorum! [test conn http state]
  (let [nodes (db/active-cluster-nodes test)
        stopped (peek nodes)
        bucket (:bucket test)
        {:keys [key version-id sha256]} (first (:seeds @state))
        expected (node-loss-expectation (profiles (:topology test)))
        write-key "one-node-down"
        body "acknowledgment-under-one-node-loss"
        body-sha (s3/sha256-hex body)
        restart! (fn [probe?]
                   (boot! test [stopped])
                   (let [started (recovery-ms)
                         writes (when (and probe? (:write-available? expected))
                                  (survivor-writes! test state (pop nodes)))]
                     (ready! test nodes)
                     {:started started :writes writes}))]
    (stop! test [stopped])
    (let [preliminary
          (try
            (let [observed (:sha256 (read-version! conn bucket key version-id))
                  attempt (if-not (:write-available? expected)
                            (below-quorum-put! test nodes conn bucket write-key body expected)
                            (try
                              (select-keys (s3/put-object! conn bucket write-key body) [:version-id :sha256])
                              (catch Exception error (s3/classify-exception error))))]
              ;; Only an exception from the PUT is indeterminate. Keep the
              ;; acknowledged version even if its immediate readback fails.
              (when (and (:write-available? expected) (nil? (:class attempt)))
                (let [id (:version-id attempt)]
                  (when (seq id)
                    (swap! state update :canaries (fnil conj []) (assoc attempt :key write-key)))
                  (require! (and (not (str/blank? id)) (= body-sha (:sha256 attempt)))
                            "Quorum PUT did not acknowledge the expected versioned payload." {:attempt attempt})
                  (let [read-back (read-version! conn bucket write-key id)]
                    (require! (= body-sha (:sha256 read-back))
                              "Acknowledged quorum write was not readable by version."
                              {:key write-key :version-id id :observed (select-keys read-back [:version-id :sha256])}))))
              (require! (= sha256 observed)
                        "One-node loss changed or lost a readable object."
                        {:stopped stopped :expected expected})
              {:observed observed :attempt attempt})
            (catch Throwable failure
              ;; Always restore the node, without masking the original failed assertion.
              (try (restart! false) (catch Throwable cleanup (.addSuppressed failure cleanup)))
              (throw failure)))
          {:keys [started writes]} (restart! true)
          attempt (:attempt preliminary)
          recovered (cond
                      (not (:write-available? expected)) (observe-write-absence! conn bucket write-key)
                      (seq (:version-id attempt)) {:present? false}
                      :else (try (observe-recovered-write conn bucket write-key)
                                 (catch Exception error
                                   {:read-error (s3/classify-exception error)})))
          proof (quorum-write-proof expected attempt recovered body-sha)]
      (require! (:proven? proof) (:message proof)
                {:stopped stopped :expected expected :attempt attempt :recovered recovered})
      (when-let [canary (and (= :indeterminate (:class attempt)) (:canary proof))]
        (swap! state update :canaries (fnil conj []) canary))
      (require! (every? :ok? writes)
                "A surviving node failed versioned I/O during peer recovery."
                {:stopped stopped :survivor-writes (mapv :record writes)})
      (let [readmission (await-retained-readmission! test http nodes started)
            write (cond-> (:write proof)
                    (not (:write-available? expected))
                    (assoc :after-readmission (readmitted-write-absence! test nodes write-key)))]
        {:stopped stopped :quorum expected :read-hash (:observed preliminary) :write write
         :readmission (assoc readmission :survivor-writes (mapv :record writes))}))))

(defrecord ExpansionClient [conn http node state]
  client/Client
  (open! [this test node]
    (assoc this :node node :conn (start-client test (first (:nodes test))) :http (admin/make-http-client-for-test test 5000)))
  (setup! [_ test]
    (locking state
      (when-not (or (:seeds @state) (startup-scenarios (:expansion-scenario test)))
        (let [seeds (seeds! test)
              marker (delete-seed! test (first (:nodes test)))
              retained (db/active-cluster-nodes test)]
          (swap! state assoc :seeds seeds :marker marker :retained retained :canary-nodes retained)))))
  (invoke! [_ test op]
    (let [trace (atom [])]
      (try
        (case (:f op)
          :expansion-canary
          (let [{:keys [ok? record]} (canary! test state op)]
            (if ok?
              (assoc op :type :ok :value record)
              (assoc op :type :info :value record)))

          (let [value (case (:f op)
                        :verify-expansion-quorum (verify-quorum! test conn http state)
                        :expand (cond
                                  (startup-scenarios (:expansion-scenario test)) (fresh-start! trace test http)
                                  (negative-scenario? (:expansion-scenario test)) (reject! trace test http state)
                                  :else (append! trace test http state))
                        :expansion-probe (let [probe (start-client test node)
                                               {:keys [key version-id sha256]} (first (:seeds @state))]
                                           (try
                                             (let [received (:sha256 (read-version! probe (:bucket test) key version-id))]
                                               (require! (= sha256 received) "Seeded object was corrupted under chaos."
                                                         {:corrupt? true :expected sha256 :received received :node node})
                                               {:node node :sha256 received})
                                             (finally (s3/close-client! probe))))
                        :verify-expansion-restart (verify-restart! trace test http state)
                        :verify-rebalance (verify-rebalance! trace test http state)
                        :retire (retire! trace test http state))]
            (assoc op :type :ok :value (cond-> value (seq @trace) (assoc :admin-trace @trace)))))
        (catch Exception error
          (assoc op :type :fail
                 :error {:message (.getMessage error) :data (ex-data error) :admin-trace @trace})))))
  (teardown! [_ _])
  (close! [_ _]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn- canary-spans [history]
  (loop [open {}
         spans []
         [op & more] (filter #(= :expansion-canary (:f %)) history)]
    (if-not op
      spans
      (case (:type op)
        :invoke (recur (assoc open (:process op) op) spans more)
        (recur (dissoc open (:process op))
               (conj spans {:invoke (get open (:process op)) :complete op})
               more)))))

(defn- span-overlaps-time-window?
  [{:keys [invoke complete]} start end]
  (let [t0 (or (:time invoke) (:time complete))
        t1 (or (:time complete) (:time invoke))]
    (and (number? start) (number? end) (<= start end)
         (number? t0) (number? t1)
         (<= t0 end)
         (>= t1 start))))

(defn- spans-cutover? [{:keys [invoke complete] :as span} start end]
  (and invoke complete
       (= :ok (:type complete))
       (span-overlaps-time-window? span start end)))

(defn- retained-put-spans? [{:keys [invoke complete]} start end]
  ;; The enclosing operation also includes client setup and GETs. Neither a
  ;; readback nor a joining node's write proves retained PUT availability.
  (let [{:keys [role put-start put-end version-id]} (:value complete)]
    (and (#{:coordinator :retained} role) (seq version-id)
         (every? number? [(:time invoke) put-start put-end (:time complete)])
         (<= (:time invoke) put-start put-end (:time complete))
         (< (max start put-start) (min end put-end)))))

(defn- reconciled-victim-put? [window {:keys [key target-node sha256 put-start put-end]}]
  (let [matches (filter #(= key (:key %)) (:reconciled-writes window))
        {:keys [reconciled version-id absence] :as proof} (first matches)]
    (and (number? (:end window)) (number? (:start window)) (< (:start window) (:end window))
         (victim-put-overlap? window target-node put-start put-end)
         (= 1 (count matches)) (= target-node (:target-node proof)) (= sha256 (:sha256 proof))
         (case reconciled
           :present (not (str/blank? version-id))
           :absent (= {:get {:status 404 :code "NoSuchKey"} :versions 0 :delete-markers 0 :present? false}
                      absence)
           false))))

(defn- expected-fault-window-victim-failure?
  [{:keys [invoke complete] :as span} fault-windows cutovers]
  (let [{:keys [key phase role put-start put-end classified] :as v} (:value complete)]
    (boolean
     (and (= :info (:type complete)) (true? (:fault-window-victim? v))
          (= :put phase) (= :retained role) (= :indeterminate (:class classified))
          (not (str/blank? key)) (= (:sha256 v) (s3/sha256-hex (str "canary-payload:" key)))
          (every? number? [(:time invoke) put-start put-end (:time complete)])
          (<= (:time invoke) put-start put-end (:time complete))
          (not-any? #(span-overlaps-time-window? span (:start %) (:end %)) cutovers)
          (some #(reconciled-victim-put? % v) fault-windows)))))

(defn- canary-failure?
  [{:keys [invoke complete] :as span} fault-windows cutovers]
  (let [t (:type complete)
        v (:value complete)
        role (:role v)
        put-start (:put-start v)
        final-cutover-end (last (keep #(when (map? %) (:end %)) cutovers))]
    (cond
      (expected-fault-window-victim-failure? span fault-windows cutovers)
      false

      (= :fail t)
      true

      (= :info t)
      (not (and (= :joining role)
                (true? (:pre-commit-503? v))
                (readiness-rejection? (:classified v))
                (every? number? [(:time invoke) put-start (:time complete) final-cutover-end])
                (<= (:time invoke) put-start (:time complete))
                (< put-start final-cutover-end)))

      :else false)))

(defn expansion-checker
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [spans (canary-spans history)
            by-op (group-by :f (remove #(= :invoke (:type %)) history))
            expand (get by-op :expand)
            expand-val (get (first expand) :value)
            stage-reloads (when (sequential? (:stage-reloads expand-val))
                            (vec (:stage-reloads expand-val)))
            restart (get by-op :verify-expansion-restart)
            rebalance (get by-op :verify-rebalance)
            retire (get by-op :retire)
            canary (get by-op :expansion-canary)
            quorum (get by-op :verify-expansion-quorum)
            scenario (:expansion-scenario test)
            append? (positive-append-scenario? scenario)
            hot? (= :hot (:expansion-mode test))
            expected-stages (when (contains? multi-stage-scenarios scenario)
                              (dec (count (get-in multi-stage-scenarios [scenario :pools]))))
            ;; Multi-stage expansion records per-stage :cutover and :scanner-rebind
            ;; inside :stage-reloads; verify EVERY stage rather than only the last.
            stage-has-cutovers? (and (seq stage-reloads)
                                     (some #(contains? % :cutover) stage-reloads))
            cutovers (cond
                       stage-has-cutovers? (mapv :cutover stage-reloads)
                       (some? (:cutover expand-val)) [(:cutover expand-val)]
                       :else [nil])
            cutover (last cutovers)
            stage-has-rebinds? (and (seq stage-reloads)
                                    (some #(contains? % :scanner-rebind) stage-reloads))
            scanner-rebinds (cond
                              stage-has-rebinds? (mapv :scanner-rebind stage-reloads)
                              (some? (:scanner-rebind expand-val)) [(:scanner-rebind expand-val)]
                              :else [])
            fault-windows (vec (distinct
                                (keep (fn [fe]
                                        (when (and (map? fe) (= :peer-commit-drop (:fault fe)))
                                          fe))
                                      (concat (map :fault-evidence stage-reloads)
                                              [(:fault-evidence expand-val)]))))
            starvation-check (checker/check (movement-gate-starvation-checker) test history opts)
            delete-recovery-check (checker/check (delete-recovery-convergence-checker) test history opts)
            per-stage-spanning (mapv (fn [c]
                                       (if (and (map? c)
                                                (number? (:start c))
                                                (number? (:end c))
                                                (<= (:start c) (:end c)))
                                         (let [spanning (filterv #(spans-cutover? % (:start c) (:end c)) spans)]
                                           {:cutover c
                                            :valid-window? true
                                            :spanning spanning
                                            :retained-puts (filterv #(retained-put-spans? % (:start c) (:end c))
                                                                    spanning)})
                                         {:cutover c
                                          :valid-window? false
                                          :spanning []}))
                                     cutovers)
            missing-stage-cutover? (or (and expected-stages (< (count cutovers) expected-stages))
                                       (some #(or (not (:valid-window? %))
                                                  (empty? (:retained-puts %)))
                                             per-stage-spanning))
            total-spanning (reduce + 0 (map #(count (:spanning %)) per-stage-spanning))
            retained-puts (mapv #(count (:retained-puts %)) per-stage-spanning)
            unexpected-failures (vec (keep (fn [span]
                                             (when (canary-failure? span fault-windows cutovers)
                                               (:complete span)))
                                           spans))
            excluded-victim-failures (vec (keep (fn [span]
                                                  (when (expected-fault-window-victim-failure?
                                                         span fault-windows cutovers)
                                                    (:complete span)))
                                                spans))
            unaffected-ok-missing? (and (seq fault-windows)
                                        (let [victims (set (keep #(some-> (:victim %) topo/node-name) fault-windows))]
                                          (not (some (fn [{:keys [complete]}]
                                                       (and (= :ok (:type complete))
                                                            (let [tn (some-> (get-in complete [:value :target-node])
                                                                             topo/node-name)]
                                                              (and (some? tn) (not (contains? victims tn))))))
                                                     spans))))
            failed-rebinds (vec (remove #(and (map? %) (true? (:valid? %))) scanner-rebinds))
            canary-nodes-hit (set (keep #(get-in % [:value :target-node]) canary))
            errors (cond-> []
                     (and (directed-quorum? test)
                          (not (and (= 1 (count quorum)) (= :ok (:type (first quorum)))
                                    (= (node-loss-expectation (profiles (:topology test)))
                                       (get-in (first quorum) [:value :quorum])))))
                     (conj {:type :one-node-loss-quorum-not-proven :operations (vec quorum)})

                     (not (and (= 1 (count expand)) (= :ok (:type (first expand)))
                               (seq (get-in (first expand) [:value :objects]))))
                     (conj {:type :missing-or-failed-expansion :operations (vec expand)})

                     (seq failed-rebinds)
                     (conj {:type :scanner-leader-rebind-failed
                            :scanner-rebind (first failed-rebinds)
                            :scanner-rebinds scanner-rebinds})

                     (false? (:valid? starvation-check))
                     (conj {:type :movement-gate-starvation-detected
                            :movement-gate-starvation starvation-check})

                     (and (= :unknown (:valid? starvation-check))
                          (seq (:evaluations starvation-check)))
                     (conj {:type :movement-gate-starvation-incomplete
                            :movement-gate-starvation starvation-check})

                     (false? (:valid? delete-recovery-check))
                     (conj {:type :delete-recovery-convergence-failed
                            :delete-recovery-convergence delete-recovery-check})

                     (and (= :unknown (:valid? delete-recovery-check))
                          (seq (:evaluations delete-recovery-check)))
                     (conj {:type :delete-recovery-convergence-incomplete
                            :delete-recovery-convergence delete-recovery-check})

                     (and append?
                          (not (and (= 1 (count restart)) (= :ok (:type (first restart)))
                                    (seq (get-in (first restart) [:value :objects])))))
                     (conj {:type :missing-or-failed-restart :operations (vec restart)})

                     (and append?
                          (not (and (= 1 (count rebalance)) (= :ok (:type (first rebalance)))
                                    (seq (get-in (first rebalance) [:value :objects])))))
                     (conj {:type :missing-or-failed-rebalance :operations (vec rebalance)})

                     (and append?
                          (not (and (= 1 (count retire)) (= :ok (:type (first retire)))
                                    (seq (get-in (first retire) [:value :objects])))))
                     (conj {:type :missing-or-failed-retirement :operations (vec retire)})

                     (some #(true? (get-in % [:error :data :corrupt?])) (get by-op :expansion-probe))
                     (conj {:type :corrupted-object-under-chaos})

                     (and hot? append?
                          (or missing-stage-cutover?
                              (seq unexpected-failures)
                              unaffected-ok-missing?))
                     (conj {:type :live-io-not-proven
                            :cutover cutover
                            :cutovers cutovers
                            :spanning total-spanning
                            :retained-puts-per-cutover retained-puts
                            :unaffected-ok-missing? (boolean unaffected-ok-missing?)
                            :excluded-fault-window-victim-failures (count excluded-victim-failures)
                            :failures unexpected-failures}))]
        {:valid? (empty? errors)
         :admission-policy-commit admission-policy-commit
         :candidate-sha256 (:candidate-sha256 test)
         :evidence-tier (if (:expansion-smoke? test) :smoke :independent-devices)
         :scenario (:expansion-scenario test)
         :mode (:expansion-mode test)
         :node-loss-quorum (get-in (first quorum) [:value :quorum])
         :canary-operations (count canary)
         :canary-target-nodes (vec (sort canary-nodes-hit))
         :concurrent-canary-operations total-spanning
         :concurrent-retained-puts-per-cutover (when (and hot? append?) retained-puts)
         :excluded-fault-window-victim-failures (count excluded-victim-failures)
         :rolling-restart-steps (count (get-in (first restart) [:value :rolling :steps]))
         :movement-gate-starvation (when (not= :unknown (:valid? starvation-check))
                                     starvation-check)
         :delete-recovery-convergence (when (not= :unknown (:valid? delete-recovery-check))
                                        delete-recovery-check)
         :logical-topologies {:baseline (get-in (first expand) [:value :baseline :geometry])
                              :expanded (get-in (first expand) [:value :expanded :geometry])
                              :restored (get-in (first expand) [:value :restored :geometry])
                              :restarted (or (get-in (first restart) [:value :restarted :geometry])
                                             (get-in (first expand) [:value :restarted :geometry]))
                              :survivors (get-in (first retire) [:value :final :geometry])}
         :fixture-digests (when-let [objects (get-in (first expand) [:value :objects])]
                            (let [seed-keys #{"versioned" "external" "delete-me"}]
                              (frequencies
                               (for [[[key _] sha] (:digests (first (vals objects)))
                                     :when (contains? seed-keys key)]
                                 [key sha]))))
         :errors errors}))))

(defn compare-gate-results!
  [candidate scenario hot cold]
  (let [h (:workload hot)
        c (:workload cold)
        negative? (negative-scenario? scenario)
        stages (if negative? [:baseline :restored] [:baseline :expanded :restarted :survivors])]
    (require! (and (every? :valid? [hot cold h c])
                   (every? #(true? (:valid? %)) [hot cold h c])
                   (= :hot (:mode h)) (= :cold (:mode c))
                   (#{:independent-devices :smoke} (:evidence-tier h))
                   (= (:evidence-tier h) (:evidence-tier c))
                   (= admission-policy-commit (:admission-policy-commit h) (:admission-policy-commit c))
                   (= scenario (:scenario h) (:scenario c))
                   (= (:node-loss-quorum h) (:node-loss-quorum c))
                   (= candidate (:candidate-sha256 h) (:candidate-sha256 c))
                   (every? #(seq (get-in h [:logical-topologies %])) stages)
                   (= (:logical-topologies h) (:logical-topologies c))
                   (= 4 (reduce + 0 (vals (:fixture-digests h))))
                   (= (:fixture-digests h) (:fixture-digests c)))
              "Hot and cold expansion did not prove the same logical result for the pinned candidate."
              {:candidate candidate :scenario scenario :hot h :cold c})
    {:valid? true :candidate-sha256 candidate :scenario scenario :admission-policy-commit admission-policy-commit
     :evidence-tier (:evidence-tier h) :logical-topologies (:logical-topologies h)}))

(defn -main [candidate scenario hot-results cold-results]
  (println (pr-str (compare-gate-results! candidate (keyword scenario)
                                          (edn/read-string (slurp hot-results))
                                          (edn/read-string (slurp cold-results))))))

(defn workload [opts]
  (let [state (atom {})
        counter (atom 0)
        scenario (:expansion-scenario opts)
        append? (positive-append-scenario? scenario)
        hot? (= :hot (:expansion-mode opts))]
    {:client (->ExpansionClient nil nil nil state)
     :checker (expansion-checker)
     :generator nil
     :phased-generator-fn
     (fn [test nemesis recovery]
       (let [expand (gen/once {:type :invoke :f :expand})
             canary (fn [_ _] {:type :invoke :f :expansion-canary :value {:index (swap! counter inc)}})
             probe (->> (gen/repeat {:type :invoke :f :expansion-probe})
                        (gen/stagger (/ 1.0 (:rate test)))
                        (gen/time-limit (:time-limit test)))
             chaos (when (and append? (:generator nemesis))
                     (gen/nemesis (gen/time-limit (:time-limit test) (:generator nemesis)) probe))
             ;; Preflight can run much longer than the reload. Canaries stay up
             ;; until :expand itself completes, which is the reload window.
             transition (if (and hot? append?)
                          (gen/until #(and (= :expand (:f %)) (not= :invoke (:type %)))
                                     (gen/reserve 1 expand
                                                  (->> canary (gen/stagger (/ 1.0 (:rate test))))))
                          expand)]
         (gen/phases (when (directed-quorum? test)
                       (gen/clients (gen/once {:type :invoke :f :verify-expansion-quorum})))
                     (gen/clients transition)
                     chaos
                     (when chaos recovery)
                     (when append?
                       (gen/synchronize
                        (gen/clients
                         (gen/phases (gen/once {:type :invoke :f :verify-expansion-restart})
                                     (gen/once {:type :invoke :f :verify-rebalance})
                                     (gen/once {:type :invoke :f :retire}))))))))}))

;; ---------------------------------------------------------------------------
;; Bug #19: Standalone Post-Hot-Reload Scanner Leader Rebind Checker
;; ---------------------------------------------------------------------------

(defn scanner-leader-rebind-checker
  "Standalone fail-closed Jepsen checker verifying post-hot-reload scanner
  leader rebind and zero `No lock clients available` log errors across both
  `Local -> DistErasure` and multi-pool expansion transitions (Bug #19).

  Accepts either pre-evaluated `:scanner-rebind` evidence (including all
  `:stage-reloads` on multi-stage `:expand` ops) or raw
  `{:before-nodes :after-nodes :scanner-statuses :node-logs ...}` maps attached
  to `:verify-scanner-rebind` or `:expand` `:ok` ops. Returns `:valid? :unknown`
  when no rebind evidence or no scanner leadership evidence is observed."
  ([]
   (scanner-leader-rebind-checker {}))
  ([opts]
   (reify checker/Checker
     (check [_ _test history _opts]
       (let [ops (filterv #(and (#{:verify-scanner-rebind :expand} (:f %))
                                (= :ok (:type %)))
                          history)
             evidences
             (vec
              (mapcat
               (fn [op]
                 (let [v (:value op)
                       stage-rebinds (when (and (= :expand (:f op))
                                                (sequential? (:stage-reloads v)))
                                       (vec (keep :scanner-rebind (:stage-reloads v))))]
                   (cond
                     (seq stage-rebinds) stage-rebinds
                     (some? (:scanner-rebind v)) [(:scanner-rebind v)]
                     (= :verify-scanner-rebind (:f op)) [v]
                     :else [])))
               ops))]
         (if (empty? evidences)
           {:valid? :unknown
            :reason :missing-scanner-rebind-evidence
            :errors []}
           (let [evaluated (mapv (fn [ev]
                                   (if (and (map? ev)
                                            (contains? ev :valid?)
                                            (contains? ev :log-analysis))
                                     ev
                                     (evaluate-scanner-leader-rebind (merge opts ev))))
                                 evidences)
                 errors (vec (mapcat :errors evaluated))
                 any-false? (boolean (or (seq errors) (some #(false? (:valid? %)) evaluated)))
                 any-unknown? (boolean (some #(= :unknown (:valid? %)) evaluated))]
             (cond-> {:valid? (cond
                                any-false? false
                                any-unknown? :unknown
                                :else true)
                      :transitions (mapv :transition-class evaluated)
                      :leaders (vec (keep :leader evaluated))
                      :evaluations evaluated
                      :errors errors}
               (and (not any-false?) any-unknown?)
               (assoc :reason (or (some :reason evaluated) :missing-scanner-leader-evidence))))))))))

;; ---------------------------------------------------------------------------
;; Bugs #15 & #18: Partitioned Overwrite-Then-Delete Storm, Mandatory Post-Heal
;; `DeleteBucket` Cleanliness Verification & Delete-Recovery Log Checker
;; ---------------------------------------------------------------------------

(def delete-recovery-log-patterns
  "Server log patterns diagnosing delete-recovery / generation-conflict failures
  discovered during partitioned overwrite-then-delete storms (Bugs #15 & #18)."
  [[:bucket-not-empty #"(?i)BucketNotEmpty"]
   [:blocked-delete-generation-conflict #"(?i)blocked_delete_generation_conflict"]
   [:delete-recovery-legacy-ambiguous #"(?i)DeleteRecoveryLegacyAmbiguous"]])

(defn analyze-delete-recovery-logs
  "Scan per-node server log map `{node log-text}` for Bug #15 & #18 delete
  recovery markers (`BucketNotEmpty` error lines, `blocked_delete_generation_conflict`,
  `DeleteRecoveryLegacyAmbiguous`). Empty or unavailable log maps never report
  `:clean? true`."
  ([node->logs]
   (analyze-delete-recovery-logs node->logs nil))
  ([node->logs {:keys [deleted-buckets]}]
   (let [deleted-set (set (keep #(when (and (string? %) (not (str/blank? %))) (str/trim %))
                                (or deleted-buckets [])))
         {:keys [valid unavailable]} (normalize-log-entries node->logs)
         anomalies
         (vec
          (for [[node log-text] valid
                line (str/split-lines log-text)
                [kind pat] delete-recovery-log-patterns
                :when (if (= :bucket-not-empty kind)
                        (bucket-not-empty-log-anomaly? line deleted-set)
                        (boolean (re-find pat line)))]
            {:node node
             :kind kind
             :line (str/trim line)}))
         by-kind (merge {:bucket-not-empty []
                         :blocked-delete-generation-conflict []
                         :delete-recovery-legacy-ambiguous []}
                        (update-vals (group-by :kind anomalies) vec))]
     {:clean? (and (pos? (count valid)) (empty? unavailable) (empty? anomalies))
      :has-logs? (pos? (count valid))
      :node-count (count valid)
      :unavailable-nodes unavailable
      :anomaly-count (count anomalies)
      :by-kind by-kind
      :anomalies anomalies})))

(defn delete-bucket-cleanliness-errors
  "Pure validator for mandatory post-heal `DeleteBucket` cleanliness & delete
  recovery log verification (Bugs #15 & #18)."
  [{:keys [cleanliness cross-node-absent? node-logs deleted-buckets]}]
  (let [deleted (concat deleted-buckets
                        (when (and (map? cleanliness) (string? (:bucket cleanliness)))
                          [(:bucket cleanliness)]))
        log-report (when (map? node-logs)
                     (analyze-delete-recovery-logs node-logs {:deleted-buckets deleted}))]
    (cond-> []
      (not (map? cleanliness))
      (conj {:type :missing-delete-bucket-cleanliness})

      (and (map? cleanliness) (true? (:bucket-not-empty? cleanliness)))
      (conj {:type :delete-bucket-not-empty
             :bucket (:bucket cleanliness)
             :error (:delete-error cleanliness)})

      (and (map? cleanliness)
           (not (true? (:bucket-not-empty? cleanliness)))
           (not (true? (:delete-bucket-ok? cleanliness))))
      (conj {:type :delete-bucket-failed
             :bucket (:bucket cleanliness)
             :error (:delete-error cleanliness)})

      (and (map? cleanliness)
           (or (pos? (long (:remaining-objects cleanliness 0)))
               (pos? (long (:remaining-versions cleanliness 0)))))
      (conj {:type :phantom-objects-after-purge
             :bucket (:bucket cleanliness)
             :remaining-objects (:remaining-objects cleanliness 0)
             :remaining-versions (:remaining-versions cleanliness 0)})

      (and (map? cleanliness) (true? (:delete-bucket-ok? cleanliness))
           (false? (:absent-after-delete? cleanliness)))
      (conj {:type :bucket-present-after-delete :bucket (:bucket cleanliness)})

      (false? cross-node-absent?)
      (conj {:type :bucket-resurrected-on-peer-node :bucket (:bucket cleanliness)})

      (and log-report (seq (:unavailable-nodes log-report)))
      (conj {:type :delete-recovery-logs-unavailable
             :nodes (:unavailable-nodes log-report)})

      (and log-report (seq (:anomalies log-report)))
      (conj {:type :delete-recovery-log-anomaly
             :anomaly-count (:anomaly-count log-report)
             :by-kind (:by-kind log-report)
             :anomalies (vec (take 12 (:anomalies log-report)))}))))

(defn extract-nemesis-fault-intervals
  "Extract active nemesis fault intervals `[{:kind :start-f :stop-f :start-pos
  :end-pos :start-time :end-time :healed?}]` from `history`. Handles both
  single-event histories and paired invoke/complete Jepsen nemesis ops."
  ([history]
   (extract-nemesis-fault-intervals history nemesis-fault-start->kind nemesis-fault-stop->kind))
  ([history start-map stop-map]
   (loop [open {}
          closed []
          [[pos op] & more] (map-indexed vector history)]
     (if-not op
       (into closed (map #(assoc % :healed? false) (vals open)))
       (if (not= :nemesis (:process op))
         (recur open closed more)
         (let [f (:f op)
               t (:time op)
               start-kind (get start-map f)
               stop-kind (get stop-map f)]
           (cond
             (= :wait-cluster-ready f)
             (let [healed (map #(assoc % :end-pos pos :end-time t :healed? true :stop-f f)
                               (vals open))]
               (recur {} (into closed healed) more))

             start-kind
             (if (nemesis-op-skipped? op)
               (recur (dissoc open start-kind) closed more)
               (if (contains? open start-kind)
                 (recur open closed more)
                 (recur (assoc open start-kind {:kind start-kind
                                                :start-f f
                                                :start-pos pos
                                                :start-time t})
                        closed more)))

             stop-kind
             (if-let [cur (get open stop-kind)]
               (recur (dissoc open stop-kind)
                      (conj closed (assoc cur :end-pos pos :end-time t :healed? true :stop-f f))
                      more)
               (let [last-idx (dec (count closed))
                     last-iv (when (>= last-idx 0) (nth closed last-idx))]
                 (if (and last-iv
                          (= stop-kind (:kind last-iv))
                          (= f (:stop-f last-iv))
                          (not (:stop-extended? last-iv)))
                   (recur open
                          (assoc closed last-idx
                                 (assoc last-iv :end-pos pos :end-time t :stop-extended? true))
                          more)
                   (recur open closed more))))

             :else
             (recur open closed more))))))))

(defn extract-partition-intervals
  "Extract partition fault intervals from `history`."
  [history]
  (let [p-starts (select-keys nemesis-fault-start->kind nemesis-partition-start-fs)
        p-stops (select-keys nemesis-fault-stop->kind nemesis-partition-stop-fs)]
    (extract-nemesis-fault-intervals history p-starts p-stops)))

(defn- op-spans-with-positions
  [history target-fs]
  (loop [open {}
         spans []
         [[pos op] & more] (map-indexed vector history)]
    (if-not op
      spans
      (if-not (contains? target-fs (:f op))
        (recur open spans more)
        (case (:type op)
          :invoke
          (recur (assoc open (:process op) {:pos pos :op op}) spans more)

          (let [inv-rec (get open (:process op))
                inv-pos (or (:pos inv-rec) pos)
                inv-op (:op inv-rec)]
            (recur (dissoc open (:process op))
                   (conj spans {:invoke inv-op
                                :complete op
                                :invoke-pos inv-pos
                                :complete-pos pos})
                   more)))))))

(defn- span-overlaps-pos-intervals?
  [{:keys [invoke-pos complete-pos]} intervals]
  (boolean
   (some (fn [{:keys [start-pos end-pos]}]
           (and (<= invoke-pos (or end-pos Long/MAX_VALUE))
                (>= complete-pos start-pos)))
         intervals)))

(defn partition-delete-storm-checker
  "Fail-closed Jepsen checker for the partitioned overwrite-then-delete storm
  regression workload (Bugs #15, #18, #21 & #22):
    - Anti-vacuous: requires observed partition/heal cycle(s), storm mutations
      overlapping an active partition window, at least one successful
      `:storm-overwrite` and non-`:already-absent?` `:storm-delete`, post-heal
      `DeleteBucket` cleanliness evidence, and non-empty per-node server logs.
    - Fails closed on `BucketNotEmpty`, remaining phantom objects, cross-node
      bucket resurrection, `blocked_delete_generation_conflict`,
      `DeleteRecoveryLegacyAmbiguous`, Bug #21 `data_movement_operation_gate`
      starvation, and Bug #22A/B/C/D delete-recovery convergence regressions."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [completed (remove #(= :invoke (:type %)) history)
            overwrites (filterv #(= :storm-overwrite (:f %)) completed)
            deletes (filterv #(= :storm-delete (:f %)) completed)
            ok-overwrites (count (filter #(= :ok (:type %)) overwrites))
            ok-deletes (count (filter #(= :ok (:type %)) deletes))
            ok-real-deletes (count (filter #(and (= :ok (:type %))
                                                 (not (true? (get-in % [:value :already-absent?]))))
                                           deletes))
            ok-mutations (+ ok-overwrites ok-deletes)
            partition-intervals (extract-partition-intervals history)
            healed-partitions (filterv :healed? partition-intervals)
            storm-spans (op-spans-with-positions history #{:storm-overwrite :storm-delete})
            overlapping-storm-ops (count (filter #(span-overlaps-pos-intervals? % healed-partitions)
                                                 storm-spans))
            verifies (filterv #(= :storm-delete-bucket-verify (:f %)) completed)
            final-verify (last verifies)
            v (:value final-verify)
            has-cleanliness? (and (= :ok (:type final-verify)) (map? (:cleanliness v)))
            log-analysis (when (and (= :ok (:type final-verify)) (map? (:node-logs v)))
                           (analyze-delete-recovery-logs
                            (:node-logs v)
                            {:deleted-buckets (concat (:deleted-buckets v)
                                                      (when (string? (get-in v [:cleanliness :bucket]))
                                                        [(get-in v [:cleanliness :bucket])]))}))
            has-logs? (boolean (:has-logs? log-analysis))
            base-errors (if (= :ok (:type final-verify))
                          (delete-bucket-cleanliness-errors v)
                          (if final-verify
                            [{:type :delete-bucket-verify-failed :error (:error final-verify)}]
                            []))
            base-types (set (map :type base-errors))
            starvation-check (checker/check (movement-gate-starvation-checker) test history opts)
            dr-check (checker/check (delete-recovery-convergence-checker) test history opts)
            dr-extra-errors (when (false? (:valid? dr-check))
                              (vec (remove #(contains? base-types (:type %)) (:errors dr-check))))
            errors (cond-> base-errors
                     (false? (:valid? starvation-check))
                     (into (:errors starvation-check))

                     (seq dr-extra-errors)
                     (into dr-extra-errors))
            inconclusive-reason
            (when (empty? errors)
              (cond
                (zero? ok-overwrites) :missing-successful-storm-overwrite
                (zero? ok-real-deletes) :missing-successful-storm-delete
                (empty? healed-partitions) :missing-partition-heal-evidence
                (zero? overlapping-storm-ops) :missing-partition-overlapping-storm-ops
                (not has-cleanliness?) :missing-delete-bucket-cleanliness
                (not has-logs?) :missing-node-logs
                (not (true? (:valid? starvation-check)))
                (or (:reason starvation-check) :movement-gate-starvation-inconclusive)
                (not (true? (:valid? dr-check)))
                (or (:reason dr-check) :delete-recovery-convergence-inconclusive)
                :else nil))]
        (cond-> {:valid? (cond
                           (seq errors) false
                           inconclusive-reason :unknown
                           :else true)
                 :overwrites (count overwrites)
                 :ok-overwrites ok-overwrites
                 :deletes (count deletes)
                 :ok-deletes ok-deletes
                 :ok-real-deletes ok-real-deletes
                 :ok-mutations ok-mutations
                 :healed-partitions (count healed-partitions)
                 :overlapping-storm-ops overlapping-storm-ops
                 :cleanliness (:cleanliness v)
                 :log-analysis log-analysis
                 :movement-gate-starvation starvation-check
                 :delete-recovery-convergence dr-check
                 :errors errors}
          inconclusive-reason (assoc :reason inconclusive-reason))))))

(defrecord PartitionDeleteStormClient [conn node storm-bucket state]
  client/Client
  (open! [this test n]
    (assoc this :node n :conn (start-client test n)))

  (setup! [_ test]
    (locking state
      (when-not (:setup? @state)
        (let [nodes (db/active-cluster-nodes test)
              c (start-client test (first nodes))]
          (try
            (s3/ensure-bucket! c storm-bucket :versioned? false)
            (let [offsets (node-log-offsets! test nodes)]
              (swap! state assoc :setup? true :log-offsets offsets))
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :storm-overwrite
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn storm-bucket key body)]
            (assoc op :type :ok :value {:key key :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (if (#{:precondition :definite-fail} class)
                (assoc op :type :fail :error [class status code message])
                (assoc op :type :info :error [class status code message]))))))

      :storm-delete
      (let [{:keys [key]} (:value op)]
        (try
          (s3/delete-object! conn storm-bucket key)
          (assoc op :type :ok :value {:key key})
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (if (= :not-found class)
                (assoc op :type :ok :value {:key key :already-absent? true})
                (if (#{:precondition :definite-fail} class)
                  (assoc op :type :fail :error [class status code message])
                  (assoc op :type :info :error [class status code message])))))))

      :storm-delete-bucket-verify
      (try
        (let [nodes (db/active-cluster-nodes test)
              pre-delete-offsets (node-log-offsets! test nodes)
              verify-t0 (System/nanoTime)
              cleanliness (s3/purge-and-delete-bucket! conn storm-bucket :versioned? false)
              convergence-ms (quot (- (System/nanoTime) verify-t0) 1000000)
              peer-checks (into {}
                                (for [n nodes]
                                  [n (let [pc (start-client test n)]
                                       (try
                                         (not (s3/head-bucket! pc storm-bucket))
                                         (catch Throwable _ false)
                                         (finally (s3/close-client! pc))))]))
              probe-ms (long (:post-delete-probe-ms test 1000))
              _ (when (pos? probe-ms) (Thread/sleep probe-ms))
              dr-statuses (let [http (admin/make-http-client 5000)]
                            (try
                              (collect-delete-recovery-statuses! test http nodes)
                              (finally (admin/close-http-client! http))))
              node-logs (collect-node-logs! test nodes (:log-offsets @state))
              post-heal-logs (collect-node-logs! test nodes pre-delete-offsets)]
          (assoc op :type :ok
                 :value {:cleanliness cleanliness
                         :deleted-buckets [storm-bucket]
                         :delete-bucket-node (topo/node-name node)
                         :pool-leaders (pool-leader-nodes test)
                         :post-heal-convergence-ms convergence-ms
                         :cross-node-absent? (every? true? (vals peer-checks))
                         :peer-checks peer-checks
                         :delete-recovery-statuses dr-statuses
                         :node-logs node-logs
                         :post-heal-node-logs post-heal-logs}))
        (catch Throwable e
          (assoc op :type :fail :error {:message (.getMessage e) :data (ex-data e)})))))

  (teardown! [_ _])
  (close! [_ _] (s3/close-client! conn)))

(defn partition-delete-storm-workload
  "Regression workload for Bugs #15, #18, #21 & #22: drives an overwrite-then-delete
  storm against a bounded hot key pool across a partitioned cluster, then runs a
  mandatory post-heal purge + `DeleteBucket` cleanliness verification, cross-node
  `delete_recovery_status` audit, and cluster-wide delete-recovery / movement-gate
  starvation log scan (`BucketNotEmpty`, `blocked_delete_generation_conflict`,
  `DeleteRecoveryLegacyAmbiguous`, `usage_persist_task_timed_out`,
  `ScannerActivity` RPC timeouts correlated with pool-leader `DeleteBucket`
  `ServiceUnavailable` stalls, stale `BucketNotFound` hint spin, zombie
  `failed > 0` / leaked `pending_keys`, 30s `MissingQuorum` backoff stalls, and
  `AdoptCommit` `OutdatedXLMeta` loops)."
  [opts]
  (let [storm-bucket (str (:bucket opts "jepsen") "-delete-storm")
        key-pool (max 4 (long (:key-count opts 4)))
        seq-n (atom 0)
        state (atom {})
        overwrite-gen (fn [_ _]
                        (let [n (swap! seq-n inc)
                              k (str "storm-k-" (mod n key-pool))]
                          {:type :invoke :f :storm-overwrite
                           :value {:key k :body (str "overwrite-" n "-" (apply str (repeat 64 "X")))}}))
        delete-gen (fn [_ _]
                     (let [k (str "storm-k-" (rand-int key-pool))]
                       {:type :invoke :f :storm-delete :value {:key k}}))]
    {:client (->PartitionDeleteStormClient nil nil storm-bucket state)
     :generator (gen/mix [overwrite-gen overwrite-gen delete-gen])
     :final-generator (gen/once {:type :invoke :f :storm-delete-bucket-verify})
     :checker (partition-delete-storm-checker)}))

;; ---------------------------------------------------------------------------
;; Bug #22: Immediate Post-Heal `DeleteBucket` After Minority-Partition
;; Burst Overwrite+Delete Storm Workload & Checker (`rustfs/rustfs#9942`)
;; ---------------------------------------------------------------------------

(defn partition-heal-delete-bucket-checker
  "Fail-closed Jepsen checker for the Bug #22 immediate post-heal `DeleteBucket`
  after minority-partition burst overwrite+delete storm workload:
    - Anti-vacuous: requires observed partition/heal cycle(s), overlapping
      storm/burst activity, successful overwrites & deletes, zero burst errors
      (`:error-count == 0`), immediate post-heal `DeleteBucket` cleanliness
      evidence, non-empty server logs, and `delete_recovery_status` evidence.
    - Fails closed on Bug #22A/B/C/D regressions, burst errors, and Bug #21
      `data_movement_operation_gate` starvation."
  ([]
   (partition-heal-delete-bucket-checker {}))
  ([opts]
   (let [wake-threshold-ms (long (:wake-latency-threshold-ms opts default-delete-recovery-wake-threshold-ms))
         require-status? (if (contains? opts :require-status?)
                           (boolean (:require-status? opts))
                           true)]
     (reify checker/Checker
       (check [_ test history checker-opts]
         (let [completed (remove #(= :invoke (:type %)) history)
               overwrites (filterv #(= :storm-overwrite (:f %)) completed)
               deletes (filterv #(= :storm-delete (:f %)) completed)
               all-bursts (filterv #(= :storm-burst-overwrite-delete (:f %)) completed)
               ok-bursts (filterv #(= :ok (:type %)) all-bursts)
               failed-bursts (filterv #(not= :ok (:type %)) all-bursts)
               burst-with-errors (filterv #(pos? (long (get-in % [:value :error-count] 0))) ok-bursts)
               burst-error-total (reduce + 0 (map #(long (get-in % [:value :error-count] 0)) ok-bursts))
               burst-ok-overwrites (reduce + 0 (map #(long (get-in % [:value :ok-overwrites] 0)) ok-bursts))
               burst-ok-deletes (reduce + 0 (map #(long (get-in % [:value :ok-deletes] 0)) ok-bursts))
               ok-overwrites (+ (count (filter #(= :ok (:type %)) overwrites)) burst-ok-overwrites)
               ok-deletes (+ (count (filter #(and (= :ok (:type %))
                                                  (not (true? (get-in % [:value :already-absent?]))))
                                            deletes))
                             burst-ok-deletes)
               partition-intervals (extract-partition-intervals history)
               healed-partitions (filterv :healed? partition-intervals)
               storm-spans (op-spans-with-positions history #{:storm-overwrite :storm-delete
                                                              :storm-burst-overwrite-delete})
               overlapping-storm-ops (count (filter #(span-overlaps-pos-intervals? % healed-partitions)
                                                    storm-spans))
               verifies (filterv #(= :immediate-post-heal-delete-verify (:f %)) completed)
               final-verify (last verifies)
               v (:value final-verify)
               has-cleanliness? (and (= :ok (:type final-verify)) (map? (:cleanliness v)))
               full-logs-ok? (and (= :ok (:type final-verify))
                                  (:has-logs? (analyze-delete-recovery-runtime-logs (:node-logs v))))
               post-heal-logs-ok? (and (= :ok (:type final-verify))
                                       (:has-logs? (analyze-delete-recovery-runtime-logs
                                                    (or (:post-heal-node-logs v) (:post-delete-node-logs v)))))
               has-logs? (boolean (or full-logs-ok? post-heal-logs-ok?))
               dr-eval (when (= :ok (:type final-verify))
                         (evaluate-delete-recovery-convergence
                          (merge {:require-cleanliness? true
                                  :require-status? require-status?
                                  :wake-latency-threshold-ms wake-threshold-ms}
                                 (select-keys v
                                              [:cleanliness :cross-node-absent? :control-object-intact?
                                               :deleted-buckets :delete-recovery-statuses :scanner-statuses
                                               :node-logs :post-heal-node-logs :post-delete-node-logs
                                               :post-heal-convergence-ms :wake-latency-threshold-ms
                                               :require-status? :strict-missing-quorum?]))))
               history-errs (delete-bucket-history-bug22-errors history wake-threshold-ms)
               starvation-check (checker/check (movement-gate-starvation-checker) test history checker-opts)
               errors (cond-> []
                        (and final-verify (not= :ok (:type final-verify)))
                        (conj {:type :immediate-post-heal-delete-verify-failed
                               :error (:error final-verify)})

                        (seq failed-bursts)
                        (conj {:type :storm-burst-overwrite-delete-failed
                               :count (count failed-bursts)
                               :operations failed-bursts})

                        (pos? burst-error-total)
                        (conj {:type :storm-burst-overwrite-delete-errors
                               :error-count burst-error-total
                               :bursts (mapv (fn [b]
                                               (select-keys (:value b)
                                                            [:node :ok-overwrites :ok-deletes :error-count :errors]))
                                             burst-with-errors)})

                        (and dr-eval (false? (:valid? dr-eval)))
                        (into (:errors dr-eval))

                        (seq history-errs)
                        (into history-errs)

                        (false? (:valid? starvation-check))
                        (into (:errors starvation-check)))
               inconclusive-reason
               (when (empty? errors)
                 (cond
                   (zero? ok-overwrites) :missing-successful-storm-overwrite
                   (zero? ok-deletes) :missing-successful-storm-delete
                   (empty? ok-bursts) :missing-storm-burst-wave
                   (empty? healed-partitions) :missing-partition-heal-evidence
                   (zero? overlapping-storm-ops) :missing-partition-overlapping-storm-ops
                   (not has-cleanliness?) :missing-delete-bucket-cleanliness
                   (not has-logs?) :missing-node-logs
                   (not (true? (:valid? dr-eval)))
                   (or (:reason dr-eval) :delete-recovery-convergence-inconclusive)
                   (not (true? (:valid? starvation-check)))
                   (or (:reason starvation-check) :movement-gate-starvation-inconclusive)
                   :else nil))]
           (cond-> {:valid? (cond
                              (seq errors) false
                              inconclusive-reason :unknown
                              :else true)
                    :ok-overwrites ok-overwrites
                    :ok-deletes ok-deletes
                    :burst-waves (count ok-bursts)
                    :burst-error-count burst-error-total
                    :healed-partitions (count healed-partitions)
                    :overlapping-storm-ops overlapping-storm-ops
                    :cleanliness (:cleanliness v)
                    :post-heal-convergence-ms (:post-heal-convergence-ms v)
                    :delete-recovery-convergence dr-eval
                    :movement-gate-starvation starvation-check
                    :errors errors}
             inconclusive-reason (assoc :reason inconclusive-reason))))))))

(defn- pick-majority-burst-node
  [test preferred-node storm-bucket]
  (let [nodes (db/active-cluster-nodes test)
        candidates (vec (distinct (cons preferred-node nodes)))]
    (or (some (fn [n]
                (let [c (start-client test n)]
                  (try
                    (when (s3/head-bucket! c storm-bucket) n)
                    (catch Throwable _ nil)
                    (finally (s3/close-client! c)))))
              candidates)
        preferred-node)))

(defrecord PartitionHealDeleteBucketClient [conn http node storm-bucket control-bucket key-pool state]
  client/Client
  (open! [this test n]
    (assoc this
           :node n
           :conn (start-client test n)
           :http (admin/make-http-client 5000)))

  (setup! [_ test]
    (locking state
      (when-not (:setup? @state)
        (let [nodes (db/active-cluster-nodes test)
              c (start-client test (first nodes))]
          (try
            (s3/ensure-bucket! c storm-bucket :versioned? false)
            (s3/ensure-bucket! c control-bucket :versioned? false)
            (let [{:keys [sha256]} (s3/put-object! c control-bucket "control-sentinel"
                                                   "bug22-non-destructive-control-payload")
                  offsets (node-log-offsets! test nodes)]
              (swap! state assoc
                     :setup? true
                     :control-sha256 sha256
                     :log-offsets offsets))
            (finally (s3/close-client! c)))))))

  (invoke! [_ test op]
    (case (:f op)
      :storm-seed
      (try
        (let [seeded (mapv (fn [idx]
                             (let [k (str "bug22-k-" idx)
                                   {:keys [sha256]} (s3/put-object! conn storm-bucket k
                                                                    (str "seed-" idx "-" (apply str (repeat 64 "S"))))]
                               {:key k :sha256 sha256}))
                           (range key-pool))]
          (assoc op :type :ok :value {:seeded-keys (count seeded)
                                      :control-sha256 (:control-sha256 @state)}))
        (catch Throwable e
          (let [{:keys [class status code message]} (s3/classify-exception e)]
            (assoc op :type :fail :error [class status code message]))))

      :storm-overwrite
      (let [{:keys [key body]} (:value op)]
        (try
          (let [{:keys [sha256 etag]} (s3/put-object! conn storm-bucket key body)]
            (assoc op :type :ok :value {:key key :sha256 sha256 :etag etag}))
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (if (#{:precondition :definite-fail} class)
                (assoc op :type :fail :error [class status code message])
                (assoc op :type :info :error [class status code message]))))))

      :storm-delete
      (let [{:keys [key]} (:value op)]
        (try
          (s3/delete-object! conn storm-bucket key)
          (assoc op :type :ok :value {:key key})
          (catch Throwable e
            (let [{:keys [class status code message]} (s3/classify-exception e)]
              (if (= :not-found class)
                (assoc op :type :ok :value {:key key :already-absent? true})
                (if (#{:precondition :definite-fail} class)
                  (assoc op :type :fail :error [class status code message])
                  (assoc op :type :info :error [class status code message])))))))

      :storm-burst-overwrite-delete
      (let [target-node (pick-majority-burst-node test node storm-bucket)
            burst-conn (start-client test target-node)
            ok-ow (atom 0)
            ok-del (atom 0)
            errs (atom [])]
        (try
          (doseq [round (range 2)
                  idx (range key-pool)
                  :let [k (str "bug22-k-" idx)
                        body (str "burst-r" round "-k" idx "-" (apply str (repeat 64 "B")))]]
            (try
              (s3/put-object! burst-conn storm-bucket k body)
              (swap! ok-ow inc)
              (catch Throwable e
                (swap! errs conj {:op :overwrite :key k :error (s3/classify-exception e)}))))
          (doseq [idx (range key-pool)
                  :let [k (str "bug22-k-" idx)]]
            (try
              (s3/delete-object! burst-conn storm-bucket k)
              (swap! ok-del inc)
              (catch Throwable e
                (let [cls (s3/classify-exception e)]
                  (if (= :not-found (:class cls))
                    (swap! ok-del inc)
                    (swap! errs conj {:op :delete :key k :error cls}))))))
          (assoc op :type :ok
                 :value (cond-> {:node (topo/node-name target-node)
                                 :hot-keys key-pool
                                 :ok-overwrites @ok-ow
                                 :ok-deletes @ok-del
                                 :error-count (count @errs)}
                          (seq @errs) (assoc :errors (vec (take 10 @errs)))))
          (finally
            (s3/close-client! burst-conn))))

      :immediate-post-heal-delete-verify
      (try
        (let [nodes (db/active-cluster-nodes test)
              pre-delete-offsets (node-log-offsets! test nodes)
              verify-t0 (System/nanoTime)
              cleanliness (s3/purge-and-delete-bucket! conn storm-bucket :versioned? false)
              convergence-ms (quot (- (System/nanoTime) verify-t0) 1000000)
              peer-checks (into {}
                                (for [n nodes]
                                  [n (let [pc (start-client test n)]
                                       (try
                                         (not (s3/head-bucket! pc storm-bucket))
                                         (catch Throwable _ false)
                                         (finally (s3/close-client! pc))))]))
              control-intact? (try
                                (= (:control-sha256 @state)
                                   (:sha256 (s3/get-object! conn control-bucket "control-sentinel")))
                                (catch Throwable _ false))
              immediate-statuses (collect-delete-recovery-statuses! test http nodes)
              probe-ms (long (:post-delete-probe-ms test 2000))
              _ (when (pos? probe-ms) (Thread/sleep probe-ms))
              settled-statuses (collect-delete-recovery-statuses! test http nodes)
              combined-statuses (into {}
                                      (for [n nodes
                                            :let [k (topo/node-name n)]]
                                        [k [(get immediate-statuses k) (get settled-statuses k)]]))
              node-logs (collect-node-logs! test nodes (:log-offsets @state))
              post-heal-logs (collect-node-logs! test nodes pre-delete-offsets)]
          (assoc op :type :ok
                 :value {:bucket storm-bucket
                         :deleted-buckets [storm-bucket]
                         :cleanliness cleanliness
                         :delete-bucket-node (topo/node-name node)
                         :pool-leaders (pool-leader-nodes test)
                         :post-heal-convergence-ms convergence-ms
                         :cross-node-absent? (every? true? (vals peer-checks))
                         :peer-checks peer-checks
                         :control-object-intact? control-intact?
                         :immediate-delete-recovery-statuses immediate-statuses
                         :delete-recovery-statuses combined-statuses
                         :node-logs node-logs
                         :post-heal-node-logs post-heal-logs}))
        (catch Throwable e
          (assoc op :type :fail :error {:message (.getMessage e) :data (ex-data e)})))))

  (teardown! [_ _])
  (close! [_ _]
    (s3/close-client! conn)
    (admin/close-http-client! http)))

(defn partition-heal-delete-bucket-workload
  "Regression workload for Bug #22A/B/C/D (`rustfs/rustfs#9942` commit `04a97e686`):
    1. Seeds a bounded hot key pool and a sibling non-destructive control
       object across all healthy cluster nodes.
    2. Drives concurrent overwrite+delete storms on the same hot keys under
       nemesis partitions.
    3. Isolates a minority node (`:one`), runs a final burst overwrite+delete
       wave on the same hot keys from the majority side so the minority peer
       lags with stale `xl.meta` / `orphan_directory` / witness-only null
       generation conflicts and `MissingQuorum` delete-recovery waiters.
    4. Heals the partition and IMMEDIATELY executes ordinary `DeleteBucket`
       (no 30s backoff wait, no manual heal), verifying fast convergence without
       `409 BucketNotEmpty`, zero zombie `delete_recovery_status` `failed > 0`,
       zero leaked `pending_keys`, intact sibling control object, and clean
       cluster-wide logs."
  [opts]
  (let [storm-bucket (str (:bucket opts "jepsen") "-bug22-delete-storm")
        control-bucket (str (:bucket opts "jepsen") "-bug22-control")
        key-pool (max 2 (long (:key-count opts 4)))
        seq-n (atom 0)
        state (atom {})
        overwrite-gen (fn [_ _]
                        (let [n (swap! seq-n inc)
                              k (str "bug22-k-" (mod n key-pool))]
                          {:type :invoke :f :storm-overwrite
                           :value {:key k :body (str "overwrite-" n "-" (apply str (repeat 64 "X")))}}))
        delete-gen (fn [_ _]
                     (let [k (str "bug22-k-" (rand-int key-pool))]
                       {:type :invoke :f :storm-delete :value {:key k}}))]
    {:client (->PartitionHealDeleteBucketClient nil nil nil storm-bucket control-bucket key-pool state)
     :checker (partition-heal-delete-bucket-checker)
     :generator nil
     :phased-generator-fn
     (fn [test nemesis _recovery]
       (let [storm-gen (->> (gen/mix [overwrite-gen overwrite-gen delete-gen])
                            (gen/stagger (/ 1.0 (:rate test)))
                            (gen/time-limit (:time-limit test)))
             during (if-let [nem-gen (:generator nemesis)]
                      (gen/nemesis (gen/time-limit (:time-limit test) nem-gen) storm-gen)
                      (gen/clients storm-gen))
             has-partition? (boolean
                             (when-let [n (:nemesis nemesis)]
                               (contains? (set (nemesis/fs n)) :start-partition)))
             minority-burst (if has-partition?
                              (gen/phases
                               (gen/log "Isolating single minority node for Bug #22 burst overwrite+delete wave")
                               (gen/nemesis (gen/once {:type :info :f :stop-partition :value nil}))
                               (gen/nemesis (gen/once {:type :info :f :start-partition :value :one}))
                               (gen/clients (gen/once {:type :invoke :f :storm-burst-overwrite-delete})))
                              (gen/clients (gen/once {:type :invoke :f :storm-burst-overwrite-delete})))
             immediate-heal (when-let [final-nem (:final-generator nemesis)]
                              (gen/phases
                               (gen/log "Healing partition immediately before ordinary DeleteBucket")
                               (gen/nemesis final-nem)
                               (gen/nemesis {:type :info :f :wait-cluster-ready})))]
         (gen/phases
          (gen/log "Seeding Bug #22 hot keys across healthy cluster")
          (gen/clients (gen/once {:type :invoke :f :storm-seed}))
          during
          minority-burst
          immediate-heal
          (gen/log "Executing immediate post-heal ordinary DeleteBucket and Bug #22 audit")
          (gen/clients (gen/once {:type :invoke :f :immediate-post-heal-delete-verify})))))}))

;; ---------------------------------------------------------------------------
;; Bug #20: HTTP/1.1 `Expect: 100-continue` 0-Byte + Non-Empty Keep-Alive
;; Interop Checker & Workload
;; ---------------------------------------------------------------------------

(defn- expect-100-protocol-violation-error?
  [error]
  (let [classified (when (map? error) (:classified error))
        status (or (:status classified) (:status error))
        code (str (or (:code classified) (:code error) ""))
        msg (str (or (:message error) (:message classified) ""))]
    (boolean
     (or (= 417 status)
         (= "ExpectationFailed" code)
         (re-find #"(?i)expectation\s*failed|100-continue|100\s+continue|ProtocolException|ClientProtocolException|malformed\s+status|framing\s+desync"
                  msg)))))

(defn- expect-100-transient-transport-error?
  [error value]
  (when-not (expect-100-protocol-violation-error? error)
    (let [classified (when (map? error) (:classified error))
          status (or (:status classified) (:status error))
          cls (:class classified)
          msg (str (or (:message error) (:message classified) ""))]
      (boolean
       (or (true? (:transport-failure? value))
           (= 503 status)
           (= :indeterminate cls)
           (re-find #"(?i)ConnectException|SocketTimeoutException|SocketException|NoRouteToHostException|UnknownHostException|EOFException|NoHttpResponseException|ConnectionClosedException|ClosedChannelException|connection\s+(?:refused|reset|closed)|timed?\s*out|timeout|broken\s+pipe|network\s+is\s+unreachable|service\s+unavailable|unexpected\s+eof"
                    msg))))))

(defn- expect-100-transient-fault-anomaly?
  [anomaly]
  (let [t (:type anomaly)
        detail (:detail anomaly)]
    (boolean
     (cond
       (#{:zero-byte-put-failed :nonempty-put-failed :get-nonempty-failed :get-zero-byte-failed} t)
       (= 503 (:status anomaly))

       (= :keepalive-framing-desync t)
       (and (nil? (:reason anomaly))
            (nil? (:malformed-status-line detail))
            (boolean (or (:io-error detail) (:eof? detail) (:eof-in-headers? detail))))

       (= :missing-100-continue-on-nonempty-put t)
       (and (true? (:expect-timeout? detail))
            (nil? (:pre-body-status detail)))

       :else false))))

(defn expect-100-continue-checker
  "Fail-closed Jepsen checker verifying HTTP/1.1 `Expect: 100-continue` 0-byte
  and non-empty `PutObject` keep-alive interop across cluster nodes (Bug #20).

  Distinguishes expected fault-window transport / HTTP 503 failures during
  active nemesis faults from real Bug #20 protocol/framing/payload violations
  (stray/duplicate `100 Continue`, HTTP 417, malformed status lines, premature
  `Connection: close`, payload truncation/mismatch), which ALWAYS fail closed.
  Outside fault windows (and on `:post-heal` probes), ALL transport/timeout/503
  failures fail closed, and at least one clean post-heal probe is required when
  faults occurred."
  []
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [fault-intervals (extract-nemesis-fault-intervals history)
            last-fault-end (when (seq fault-intervals)
                             (reduce max -1 (map #(or (:end-pos %) Long/MAX_VALUE) fault-intervals)))
            probe-spans (op-spans-with-positions history #{:expect-100-continue-probe})]
        (if (empty? probe-spans)
          {:valid? :unknown
           :reason :no-expect-100-continue-probes
           :errors []}
          (let [classified-probes
                (mapv
                 (fn [{:keys [invoke complete complete-pos] :as span}]
                   (let [v (:value complete)
                         phase (or (:phase v) (get-in invoke [:value :phase]))
                         post-heal? (= :post-heal phase)
                         during-fault? (and (not post-heal?)
                                            (span-overlaps-pos-intervals? span fault-intervals))]
                     (if (not= :ok (:type complete))
                       (if (and during-fault?
                                (expect-100-transient-transport-error? (:error complete) v))
                         {:status :fault-window-transient
                          :complete-pos complete-pos
                          :node (:node v)
                          :errors []}
                         {:status :failed
                          :complete-pos complete-pos
                          :node (:node v)
                          :errors [{:type :expect-100-continue-probe-failed
                                    :node (:node v)
                                    :during-fault? during-fault?
                                    :client-anomaly? (boolean (:client-anomaly? v))
                                    :error (:error complete)}]})
                       (let [anomalies (or (seq (:anomalies v))
                                           (s3/detect-expect-100-continue-anomalies v))
                             all-transient? (and during-fault?
                                                 (seq anomalies)
                                                 (every? expect-100-transient-fault-anomaly? anomalies))]
                         (cond
                           (empty? anomalies)
                           {:status :clean
                            :complete-pos complete-pos
                            :node (:node v)
                            :errors []}

                           all-transient?
                           {:status :fault-window-transient
                            :complete-pos complete-pos
                            :node (:node v)
                            :errors []}

                           :else
                           {:status :failed
                            :complete-pos complete-pos
                            :node (:node v)
                            :errors (mapv #(assoc % :node (:node v) :endpoint (:endpoint v))
                                          (if during-fault?
                                            (remove expect-100-transient-fault-anomaly? anomalies)
                                            anomalies))})))))
                 probe-spans)
                errors (vec (mapcat :errors classified-probes))
                clean-probes (filterv #(= :clean (:status %)) classified-probes)
                transient-count (count (filter #(= :fault-window-transient (:status %)) classified-probes))
                post-heal-clean? (or (nil? last-fault-end)
                                     (boolean (some #(> (:complete-pos %) last-fault-end) clean-probes)))
                inconclusive-reason (when (empty? errors)
                                      (cond
                                        (empty? clean-probes) :no-clean-expect-100-continue-probes
                                        (not post-heal-clean?) :no-post-heal-expect-100-continue-probes
                                        :else nil))]
            (cond-> {:valid? (cond
                               (seq errors) false
                               inconclusive-reason :unknown
                               :else true)
                     :probes (count probe-spans)
                     :clean-probes (count clean-probes)
                     :fault-window-transient-failures transient-count
                     :nodes (vec (distinct (keep :node classified-probes)))
                     :errors errors}
              inconclusive-reason (assoc :reason inconclusive-reason))))))))

(defrecord Expect100ContinueClient [endpoint bucket node counter]
  client/Client
  (open! [this test n]
    (assoc this :node n :endpoint (node-endpoint test n)))

  (setup! [_ test]
    (let [c (start-client test (first (:nodes test)))]
      (try
        (s3/ensure-bucket! c bucket :versioned? false)
        (finally (s3/close-client! c)))))

  (invoke! [_ test op]
    (case (:f op)
      :expect-100-continue-probe
      (let [idx (swap! counter inc)
            phase (get-in op [:value :phase])
            payload (s3/deterministic-payload-bytes idx 4096)]
        (try
          (let [res (s3/probe-expect-100-continue-keepalive!
                     {:endpoint endpoint
                      :bucket bucket
                      :key-prefix (str "expect100-" (topo/node-name node) "-" idx)
                      :payload payload
                      :access-key (:access-key test)
                      :secret-key (:secret-key test)
                      :timeout-ms (:request-timeout-ms test 5000)
                      :expect-timeout-ms 2000})]
            (assoc op :type :ok :value (cond-> (assoc res :node node)
                                         phase (assoc :phase phase))))
          (catch Throwable e
            (let [classified (s3/classify-exception e)
                  err-map {:message (.getMessage e) :classified classified}
                  transport? (boolean (expect-100-transient-transport-error? err-map nil))]
              (assoc op :type :fail
                     :value (cond-> {:node node
                                     :endpoint endpoint
                                     :client-anomaly? (s3/expect-continue-client-anomaly? e)
                                     :transport-failure? transport?}
                              phase (assoc :phase phase))
                     :error err-map)))))))

  (teardown! [_ _])
  (close! [_ _]))

(defn http1-expect-continue-workload
  "Regression workload for Bug #20: probes every cluster node with persistent
  HTTP/1.1 `Expect: 100-continue` 0-byte + non-empty `PutObject` keep-alive
  sequences during nemesis chaos and post-heal recovery, failing closed on any
  framing desync, stray/duplicate `100 Continue`, HTTP 417, premature
  disconnect, payload truncation, or post-heal error."
  [opts]
  (let [counter (atom 0)]
    {:client (->Expect100ContinueClient nil (:bucket opts "jepsen") nil counter)
     :generator (gen/repeat {:type :invoke :f :expect-100-continue-probe})
     :final-generator (gen/each-node (gen/once {:type :invoke
                                                :f :expect-100-continue-probe
                                                :value {:phase :post-heal}}))
     :checker (expect-100-continue-checker)}))
