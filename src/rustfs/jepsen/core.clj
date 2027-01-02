(ns rustfs.jepsen.core
  "CLI entry point for the official RustFS Jepsen verification suite."
  (:gen-class)
  (:require [clojure.string :as str]
            [clojure.java.io :as io]
            [jepsen.checker :as checker]
            [jepsen.checker.timeline :as timeline]
            [jepsen.cli :as cli]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.os :as os]
            [jepsen.os.debian :as debian]
            [jepsen.tests :as tests]
            [rustfs.jepsen.cert-verdict :as cert-verdict]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.ephyra-prop :as eprop]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.temporal-checker :as temporal]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as rwork])
  (:import [java.net URI]
           [java.security MessageDigest]
           [java.time Instant]
           [java.util HexFormat]))

(defn parse-csv-keywords
  [s]
  (if (or (nil? s) (str/blank? s) (= "none" (str/lower-case (str/trim s))))
    #{}
    (->> (str/split s #",")
         (map str/trim)
         (remove str/blank?)
         (map keyword)
         set)))

(defn- s3-endpoint? [endpoint]
  (try
    (let [uri (URI/create endpoint)]
      (and (#{"http" "https"} (.getScheme uri)) (.getHost uri)
           (#{"" "/"} (.getPath uri))
           (not-any? some? [(.getUserInfo uri) (.getQuery uri) (.getFragment uri)])))
    (catch IllegalArgumentException _ false)))

(defn parse-env-kv
  "Parse a `KEY=VALUE` string into `[key value]`, returning `nil` if malformed."
  [s]
  (when (string? s)
    (let [idx (str/index-of s "=")]
      (when (and idx (pos? idx))
        (let [k (str/trim (subs s 0 idx))
              v (subs s (inc idx))]
          (when-not (str/blank? k)
            [k v]))))))

(def ^:private expand-from-single-pool-workloads
  #{:expansion-decommission-all-features
    :expansion-rebalance-all-features
    :expansion-gate
    :express-zone})

(def cli-workloads
  "All workloads accepted by `-w / --workload`, including `:bulk-delete-windowed-s3c1307`
  (`:advanced`) and `:unversioned-overwrite-recovery` (`:storage`)."
  (merge rwork/workloads rwork/explicitly-configured-workloads rwork/enterprise-stubs))

(defn- file-sha256 [path]
  (let [digest (MessageDigest/getInstance "SHA-256")
        buffer (byte-array 65536)]
    (with-open [stream (io/input-stream path)]
      (loop []
        (let [n (.read stream buffer)]
          (when (pos? n)
            (.update digest buffer 0 n)
            (recur)))))
    (.formatHex (HexFormat/of) (.digest digest))))

(defn binary-swap-requested?
  "True when the run would replace the pinned candidate executable."
  [{:keys [faults upgrade-from-binary]}]
  (or (contains? (set faults) :rolling-upgrade)
      (not (str/blank? upgrade-from-binary))))

(defn- expansion-options [opts]
  (let [{:keys [topology expansion-mode expansion-scenario candidate-sha256 local-binary rustfs-env]} opts
        expected-pools (expansion/scenario-pool-count expansion-scenario)]
    (when-not (and (expansion/profiles topology) (#{:hot :cold} expansion-mode)
                   local-binary candidate-sha256 (= expected-pools (:pools opts))
                   (>= (long (:concurrency opts)) 2)
                   (empty? rustfs-env)
                   (expansion/scenario-supported? topology expansion-mode expansion-scenario))
      (throw (ex-info "Expansion gate requires a pinned candidate, matching pool count, at least two client threads and an explicit supported mode/profile. Geometry and environment are owned by the gate fixture."
                      {:topology topology :mode expansion-mode :scenario expansion-scenario
                       :expected-pools expected-pools :actual-pools (:pools opts)
                       :candidate-pinned? (boolean (and local-binary candidate-sha256))})))
    (when (binary-swap-requested? opts)
      (throw (ex-info "Expansion gate evidence must stay on the pinned candidate. Remove rolling-upgrade and upgrade-from-binary."
                      {:faults (:faults opts) :upgrade-from-binary (:upgrade-from-binary opts)})))
    (let [actual (file-sha256 local-binary)]
      (when-not (= candidate-sha256 actual)
        (throw (ex-info "Local RustFS candidate SHA-256 mismatch." {:expected candidate-sha256 :actual actual}))))
    (assoc opts :expansion-gate? true :expansion-policy (expansion/policy topology expansion-scenario))))

(def cli-opts
  [[nil "--topology TOPO" "RustFS cluster topology (1x1, 1x2, 1x4, 2x2, 2x4, 3x2, 3x1, 4x1, 4x2, 4x4, 4x8, 8x8, 12x4, 16x4, 32x2, 32x4, 64x2, 64x4, 128x2, 128x4, 256x2, 256x4, dual-3x2)."
    :default :4x4
    :parse-fn keyword
    :validate [topo/topologies (str "Must be one of: " (str/join ", " (map name (keys topo/topologies))))]]

   ["-w" "--workload NAME" "Named workload to execute."
    :default :register
    :parse-fn keyword
    :validate [cli-workloads (str "Must be one of: " (str/join ", " (sort (map name (keys cli-workloads)))))]]

   [nil "--pools COUNT" "Number of erasure pools in the cluster (e.g. 2 for 3x2->6x2 or 4x4->8x4 expansion)."
    :default 1
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be at least 1."]]

   [nil "--suite SUITE" "Workload suite for test-all (core, storage, enterprise, scanner, scanner-full, composite, upgrade, advanced, identity-encryption, cert, ephyra, s3-express, all)."
    :default :core
    :parse-fn keyword
    :validate [#{:core :storage :enterprise :scanner :scanner-full :composite :upgrade :advanced :identity-encryption :cert :ephyra :s3-express :all}
               "Must be one of: core, storage, enterprise, scanner, scanner-full, composite, upgrade, advanced, identity-encryption, cert, ephyra, s3-express, all."]]

   [nil "--faults LIST" (str "Comma-separated nemesis faults ("
                             (str/join "," (sort (map name rnem/supported-faults)))
                             ",none).")
    :default #{:partition :kill :pause :packet}
    :parse-fn parse-csv-keywords
    :validate [#(every? rnem/supported-faults %)
               (str "Use " (str/join "," (sort (map name rnem/supported-faults))) " or none.")]]

   [nil "--kill-targets LIST" "Comma-separated targets for :kill nemesis (one,minority,majority,all)."
    :default [:one]
    :parse-fn #(vec (parse-csv-keywords %))
    :validate [#(and (seq %) (every? #{:one :minority :majority :all :primaries :random} %))
               "Use one, minority, majority, all, primaries, or random."]]

   [nil "--enospc-max-mb MB" "Safety cap in MiB for the :disk-full ENOSPC balloon file."
    :default 6144
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--slow-disk-mbps MBPS" "Target read bandwidth (MiB/s) for :slow-disk HDD gray-failure throttling (write capped at half)."
    :default 4
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--slow-disk-iops IOPS" "Target read IOPS limit for :slow-disk HDD gray-failure throttling (write capped at half)."
    :default 40
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--clock-jump-days DAYS" "Forward wall-clock jump in days for :clock-jump WORM/ILM compliance attacks (independent VMs only)."
    :default 45
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--clock-jump-scope SCOPE" "Scope for :clock-jump nemesis (single or cluster)."
    :default :single
    :parse-fn keyword
    :validate [#{:single :cluster} "Must be one of: single, cluster."]]

   [nil "--rustfs-env K=V" "Extra RustFS server environment variable (repeatable, e.g. --rustfs-env RUSTFS_SCANNER_SPEED=default)."
    :default {}
    :parse-fn parse-env-kv
    :validate [some? "Use KEY=VALUE format (e.g. RUSTFS_SCANNER_SPEED=default)."]
    :assoc-fn (fn [m k [ek ev]] (update m k (fnil assoc {}) (keyword ek) ev))]

   [nil "--baseline-secs SEC" "Baseline phase duration in seconds for phased SLA workloads (e.g. :scanner-foreground-sla)."
    :default 60
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--sla-p99-ratio RATIO" "Max allowed P99 latency inflation ratio (active / baseline) for foreground SLA checks."
    :default 1.20
    :parse-fn #(Double/parseDouble %)
    :validate [pos? "Must be positive."]]

   [nil "--sla-p99-ms MS" "Optional absolute ceiling in milliseconds on active-phase P99 foreground latency."
    :default nil
    :parse-fn #(Double/parseDouble %)
    :validate [pos? "Must be positive."]]

   [nil "--sla-min-tput-ratio RATIO" "Minimum allowed foreground throughput retention ratio (active / baseline, in (0, 1])."
    :default 0.92
    :parse-fn #(Double/parseDouble %)
    :validate [#(and (pos? %) (<= % 1.0)) "Must be in (0, 1]."]]

   [nil "--metrics-path PATH" "HTTP path for scraping Prometheus metrics from RustFS nodes."
    :default "/metrics"
    :validate [#(and (string? %) (str/starts-with? % "/")) "Must start with '/'."]]

   [nil "--webhook-advertise-host HOST" "Hostname or IP that RustFS nodes use to reach Jepsen's embedded notification webhook sink."
    :default "control"]

   [nil "--replication-target-endpoint URL" "Optional external S3 endpoint for bucket-replication target bucket (defaults to cluster node 1)."
    :validate [s3-endpoint? "Use an HTTP or HTTPS endpoint without credentials, query parameters or a path."]]

   [nil "--replication-target-bucket NAME" "Optional pre-named target bucket for bucket-replication (defaults to <bucket>-replica)."]

   [nil "--knossos-time-limit-ms MS" "Per-key Knossos linearizability search budget in milliseconds."
    :default 30000
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--multipart-part-bytes BYTES" "Minimum non-final part size for multipart uploads (at least 5 MiB)."
    :default 5242880
    :parse-fn #(Long/parseLong %)
    :validate [#(>= % 5242880) "S3/RustFS requires non-final multipart parts >= 5242880 bytes (5 MiB)."]]

   [nil "--verify-http1-etag" "Probe exact HTTP/1.0 UploadPart ETag spelling on every recovered multipart coordinator."
    :default false]

   [nil "--verify-multipart-http-metrics" "Check local completion counters on every recovered Gateway coordinator using the HTTP/1.0 ETag probe."
    :default false]

   [nil "--scanner-usage-wait-sec SEC" "Override the 30-second scanner usage warmup, recovery and final certificate deadlines."
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--mrf-same-set" "Inject #11068 residue during scanner-mrf-discharge on disposable single-pool 4x4 clusters."
    :id :mrf-same-set?
    :default false]

   [nil "--scanner-hdd-control" "Run the #10746 slow disk control without introducing an orphan shard."
    :id :scanner-hdd-control?
    :default false]

   [nil "--scanner-hdd-debt-log PATH" "Read live #10746 OTLP gauge samples from scripts/scanner-hdd-debt.py JSONL on the Jepsen controller (single-pool 4x1)."
    :validate [(complement str/blank?) "Provide the local receiver log path."]]

   [nil "--scanner-account-progress-only" "RustFS 1.1.0 AccountInfo has scan_progress only. Missing observed_usage is inconclusive."
    :id :scanner-account-progress-only?
    :default false]

   [nil "--scanner-append-only" "Exercise #10810 with distinct PUTs, no deletes, lifecycle rules or quota fixture (scanner-usage-convergence)."
    :id :scanner-append-only?
    :default false]

   [nil "--allow-unincarnated-account-info" "Allow AccountInfo?view=snapshot rows that omit bucket_incarnation (numeric + certificate-timestamp convergence mode for RustFS BucketAccessInfo wire schemas without bucket_incarnation; DataUsageInfo bucket_incarnation and populated AccountInfo incarnation equality remain required)."
    :id :allow-unincarnated-account-info?
    :default false]

   [nil "--verify-degraded-empty-list-parts" "Require at least one successful degraded empty ListParts observation under tolerated node or drive faults."
    :default false]

   [nil "--version VER" "RustFS release version to install (when --local-binary is not set)."
    :default "1.0.7"]

   [nil "--local-binary PATH" "Path to a locally built Linux rustfs binary to deploy instead of downloading a release."
    :default nil]

   [nil "--candidate-sha256 SHA" "Pin --local-binary on every node, including bind-mounted binaries. Required for expansion-gate."
    :validate [#(re-matches #"[0-9a-f]{64}" %) "Use a lowercase SHA-256 digest."]]

   [nil "--expansion-mode MODE" "Expansion gate path: hot or cold."
    :parse-fn keyword
    :validate [#{:hot :cold} "Use hot or cold."]]

   [nil "--expansion-scenario SCENARIO" "Expansion or invalid fresh-start fixture identifier."
    :default :append
    :parse-fn keyword
    :validate [expansion/scenarios (str "Use " (str/join ", " (sort (map name expansion/scenarios))) ".")]]

   [nil "--expansion-smoke" "Permit directory-only drives and label the expansion evidence smoke."
    :default false]

   [nil "--upgrade-from-binary PATH" "Second Linux binary for rolling upgrades or rollback, or 1.0.3 source for mixed-version replication."
    :default nil]

   [nil "--replication-same-binary" "Control for mixed-version replication. Run the pinned candidate at both sites."
    :default false]

   [nil "--slow-lock-delay-ms MS" "Target latency in milliseconds for :slow-lock-peer selective S3/RPC netem delay."
    :default 3500
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--host-template FMT" "Hostname template for auto-populated topology nodes."
    :default "n%d"]

   [nil "--s3-port PORT" "RustFS S3 HTTP/HTTPS port."
    :default 9000
    :parse-fn #(Long/parseLong %)]

   [nil "--s3-scheme SCHEME" "Initial S3/Admin endpoint URL scheme (http or https)."
    :default "http"
    :parse-fn topo/normalize-scheme
    :validate [#{"http" "https"} "Must be http or https."]]

   [nil "--tls-ca-cert PATH" "Path to custom PEM CA certificate for HTTPS S3/Admin client verification."
    :default nil
    :validate [(complement str/blank?) "Provide a non-empty PEM CA certificate file path."]]

   [nil "--tls-path DIR" "On-node RustFS TLS certificate directory (RUSTFS_TLS_PATH) for HTTPS and :protocol-switch."
    :default nil
    :validate [(complement str/blank?) "Provide a non-empty TLS certificate directory path."]]

   [nil "--ssh-port PORT" "SSH port for Jepsen control connections."
    :default 22
    :parse-fn #(Long/parseLong %)
    :validate [#(<= 1 % 65535) "Must be between 1 and 65535."]]

   [nil "--access-key KEY" "RustFS root access key."
    :default "rustfsadmin"]

   [nil "--secret-key SECRET" "RustFS root secret key."
    :default "rustfsadmin"]

   [nil "--rpc-secret SECRET" "Shared RUSTFS_RPC_SECRET for internode auth. RustFS cannot derive one from the default rustfsadmin credential pair."
    :default "jepsen-rpc-secret"
    :validate [#(and (string? %) (not (str/blank? %)) (not= "rustfsadmin" %))
               "Must be non-empty and must not be rustfsadmin."]]

   [nil "--bucket NAME" "Target S3 bucket name for this test."
    :default "jepsen"]

   [nil "--express-zone-id ZONE" "Primary Availability Zone ID for S3 Express One Zone directory buckets (e.g. use1-az4)."
    :default "use1-az4"]

   [nil "--express-foreign-zone-id ZONE" "Foreign Availability Zone ID for cross-zone rejection probes (e.g. use1-az5)."
    :default "use1-az5"]

   [nil "--express-region REGION" "AWS region for S3 Express SigV4 signing and virtual-host endpoints."
    :default "us-east-1"]

   [nil "--express-domain DOMAIN" "Domain suffix for S3 Express virtual-host and regional control endpoints."
    :default "amazonaws.com"]

   [nil "--express-account-id ID" "AWS account ID for S3 Express directory bucket ARNs and RUSTFS_ACCOUNT_ID."
    :default "123456789012"]

   [nil "--express-refresh-margin-sec SEC" "Auto-refresh proactive margin in seconds before S3 Express session expiration."
    :default 30
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--express-min-renewals N" "Minimum number of auto-refresh session renewals required by JEP-03 express-session-expiry."
    :default 2
    :parse-fn #(Long/parseLong %)
    :validate [#(>= % 0) "Must be non-negative."]]

   [nil "--express-min-duration-sec SEC" "Optional minimum certification duration in seconds enforced by JEP-03 express-session-expiry."
    :default nil
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--site-peer-endpoint URL" "S3 endpoint of a preconfigured site-replication peer, using the test credentials."
    :validate [s3-endpoint? "Use an HTTP or HTTPS endpoint without credentials, query parameters or a path."]]

   [nil "--site-peer-bucket NAME" "Preconfigured bucket on the site-replication peer."]

   [nil "--migration-fixture-key KEY" "Known source-only object key in a preconfigured migration bucket."]

   [nil "--migration-fixture-sha256 HEX" "Expected SHA-256 of the source-only migration fixture."
    :validate [#(re-matches #"[0-9a-f]{64}" %) "Must be a lowercase SHA-256 digest."]]

   [nil "--oidc-advertise-host HOST" "Hostname of the Jepsen control machine reachable from RustFS nodes for OIDC discovery."
    :default "control"]

   [nil "--cold-tier-endpoint URL" "External RustFS test tier reached by the Jepsen RustFS nodes using the test credentials."
    :validate [s3-endpoint? "Use an HTTP or HTTPS origin without a path or embedded credentials."]]
   [nil "--cold-tier-bucket NAME" "Dedicated bucket on the external RustFS test tier."]

   [nil "--kms-key-id ID" "Configured KMS key ID for the encrypted version history workloads."
    :validate [#(not (str/blank? %)) "Use a nonempty KMS key ID."]]

   [nil "--transition-storage-class CLASS" "Expected storage class of a preconfigured lifecycle transition."]

   ["-r" "--rate HZ" "Target client request rate in operations per second."
    :default 10
    :parse-fn read-string
    :validate [#(and (number? %) (pos? %)) "Must be a positive number."]]

   [nil "--nemesis-interval SEC" "Seconds between nemesis fault injections."
    :default 12
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--list-object-count N" "Seed count for list-pressure. Use 622669 for rustfs/rustfs#9395 scale."
    :default 2000
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--list-object-bytes N" "Bytes per object for list-pressure. Use 66657 to approximate the reported average."
    :default 1
    :parse-fn #(Integer/parseInt %)
    :validate [pos? "Must be positive."]]

   [nil "--key-count N" "Number of distinct object keys for multi-key workloads."
    :default 4
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--ready-timeout-sec SEC" "Override the S3 readiness deadline for this run (default 60 seconds)."
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--request-timeout-ms MS" "Per-request S3 HTTP/socket timeout in milliseconds."
    :default 5000
    :parse-fn #(Long/parseLong %)
    :validate [pos? "Must be positive."]]

   [nil "--skip-os-setup" "Use jepsen.os/noop when target VMs/containers are already provisioned."
    :default false]

   [nil "--ephyra-seed SEED" "Deterministic PRNG seed for Ephyra stateful S3 workloads."
    :default 20261208
    :parse-fn #(Long/parseLong %)]

   [nil "--ephyra-replay SPEC" "Replay an Ephyra seed[:iter] or EDN op-sequence file/vector."
    :default nil
    :validate [#(or (nil? %)
                    (try
                      (boolean (eprop/parse-replay-spec %))
                      (catch Throwable _ false)))
               "Invalid --ephyra-replay spec; expected <seed>[:iter], EDN file, or EDN vector."]]])

(defn rustfs-test
  "Construct a complete Jepsen test map for RustFS (invoking the workload
  constructor exactly once)."
  [opts]
  (let [expansion? (= :expansion-gate (:workload opts))
        opts (cond
               expansion? (expansion-options opts)
               (and (= :mixed-version-replication (:workload opts)) (:replication-same-binary opts))
               (assoc opts :source-sha256 (:candidate-sha256 opts))
               (and (= :mixed-version-replication (:workload opts)) (:upgrade-from-binary opts))
               (assoc opts :source-sha256 (file-sha256 (:upgrade-from-binary opts)))
               :else opts)
        expand-single? (contains? expand-from-single-pool-workloads (:workload opts))
        pools (if expand-single?
                (max 2 (long (:pools opts 2)))
                (long (:pools opts 1)))
        active-pools-atom (atom (cond
                                 (and expansion? (expansion/startup-scenarios (:expansion-scenario opts))) 0
                                 expand-single? 1
                                 :else pools))
        dynamic-env-atom (atom {})
        active-scheme-atom (atom (topo/normalize-scheme opts))
        nodes (if expansion?
                (topo/resolve-node-count (:nodes opts)
                                         (expansion/required-nodes (:topology opts) (:expansion-scenario opts))
                                         (:host-template opts))
                (topo/resolve-nodes (:nodes opts) (:topology opts) (:host-template opts) pools))
        db-impl (rdb/db)
        opts' (cond-> (assoc opts
                             :pools pools
                             :active-pools-atom active-pools-atom
                             :dynamic-env-atom dynamic-env-atom
                             :active-scheme-atom active-scheme-atom
                             :historical-admin-nodes (atom #{})
                             :nodes nodes
                             :db db-impl
                             :test-start-time (or (:test-start-time opts) (Instant/now))
                             :ssh (assoc (or (:ssh opts) {})
                                         :port (long (or (:ssh-port opts)
                                                         (get-in opts [:ssh :port])
                                                         22))))
                expansion?
                (assoc :node-drives (expansion/node-drives-map nodes (:topology opts) (:expansion-scenario opts))
                       :active-expansion-nodes
                       (atom (if (pos? @active-pools-atom)
                               (subvec nodes 0 (:nodes (topo/topologies (:topology opts))))
                               []))))
        workload ((get cli-workloads (:workload opts')) opts')
        nem-pkg (rnem/build-nemesis-package opts')
        full-nemesis (if (:final-generator nem-pkg)
                       (nemesis/compose
                        {(set (nemesis/fs (:nemesis nem-pkg))) (:nemesis nem-pkg)
                         #{:wait-cluster-ready} (rnem/readiness-barrier-nemesis)})
                       (:nemesis nem-pkg))
        client-gen (->> (:generator workload)
                        (gen/stagger (/ 1.0 (:rate opts')))
                        (gen/time-limit (:time-limit opts')))
        ;; A distant scheduled fault must not end the client phase while all
        ;; client threads are waiting for their current requests to complete.
        during-gen (if-let [nem-gen (:generator nem-pkg)]
                     (gen/nemesis (gen/time-limit (:time-limit opts') nem-gen) client-gen)
                     (gen/clients client-gen))
        recovery-gen (gen/phases
                      (gen/log "Healing all nemesis faults")
                      (when-let [final-nem (:final-generator nem-pkg)]
                        (gen/phases
                         (gen/nemesis final-nem)
                         (gen/sleep 5)
                         (gen/log "Verifying post-heal S3 readiness across all cluster nodes")
                         (gen/nemesis {:type :info :f :wait-cluster-ready}))))
        warmup (gen/clients (:warmup-generator workload))
        full-gen (if-let [phased-fn (:phased-generator-fn workload)]
                   (phased-fn opts' nem-pkg recovery-gen)
                   (if-let [fg (:final-generator workload)]
                     (gen/phases warmup during-gen
                                 recovery-gen
                                 (gen/log "Running final post-heal verification")
                                 (gen/clients fg))
                     (gen/phases warmup during-gen recovery-gen)))]
    (merge tests/noop-test
           opts'
           (cond-> {:name (str "rustfs-" (name (:topology opts')) "-" (name (:workload opts'))
                              (when expansion? (str "-" (name (:expansion-mode opts'))
                                                     "-" (name (:expansion-scenario opts')))))
                    :os (if (:skip-os-setup opts') os/noop debian/os)
                    :db db-impl
                    :client (:client workload)
                    :nemesis full-nemesis
                    :pure-generators true
                    :plot {:nemeses (:perf nem-pkg)}
                    :checker (checker/compose
                              (cond-> {:perf (checker/perf {:nemeses (:perf nem-pkg)})
                                       :stats (rcheck/operation-stats-checker)
                                       :exceptions (checker/unhandled-exceptions)
                                       :nemesis-exceptions (rcheck/nemesis-exceptions-checker)
                                       :timeline (timeline/html)
                                       :workload (:checker workload)}
                                (and (= :scanner-usage-convergence (:workload opts'))
                                     (:scanner-append-only? opts'))
                                (assoc :temporal (temporal/non-quiescent-temporal-checker
                                                  {:require-monotonic-evidence? true
                                                   :scanner-nodes (topo/site-a-nodes opts')
                                                   :bucket (:bucket opts' "jepsen")}))))
                    :generator full-gen}
             (:db-fixture workload) (-> (assoc :workload-db-fixture (:db-fixture workload))
                                       (update :nonserializable-keys (fnil conj #{}) :workload-db-fixture))
             (:db-env workload) (assoc :workload-db-env (:db-env workload))
             (:replay-plan workload) (assoc :ephyra-plan (:replay-plan workload))
             (:silent-bitrot-buckets workload) (assoc :silent-bitrot-buckets (:silent-bitrot-buckets workload))))))

(defn suite-workloads
  "Return the ordered collection of workload keywords selected by `--suite`."
  [suite]
  (case (or suite :core)
    :core (keys rwork/core-workloads)
    :storage (sort (keys rwork/storage-workloads))
    :enterprise (sort (keys rwork/enterprise-workloads))
    :scanner (sort (keys rwork/scanner-workloads))
    :scanner-full (sort (keys rwork/scanner-full-workloads))
    :composite (sort (keys rwork/composite-workloads))
    :upgrade (sort (keys rwork/upgrade-workloads))
    :advanced (sort (keys rwork/advanced-workloads))
    :identity-encryption (sort (keys rwork/identity-and-encryption-workloads))
    :cert [:register :append :conditional-cas :repl-delete-marker-chaos :rolling-upgrade-cas]
    :ephyra (sort (keys rwork/ephyra-workloads))
    :s3-express [:express-append
                 :express-rename
                 :express-session-expiry
                 :express-zone
                 :express-rolling
                 :express-mixed]
    :all (sort (keys rwork/workloads))))

(defn all-tests
  "Matrix of workloads for `lein run test-all` selected by `--suite`."
  [opts]
  (for [w (suite-workloads (:suite opts :core))]
    (rustfs-test (assoc opts :workload w))))

(defn -main
  [& args]
  (cli/run!
   (merge (cli/single-test-cmd {:test-fn rustfs-test :opt-spec cli-opts})
          (cli/test-all-cmd {:tests-fn all-tests :opt-spec cli-opts})
          (cli/serve-cmd)
          (cert-verdict/cert-verdict-cmd))
   args))
