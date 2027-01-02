(ns rustfs.jepsen.db
  "Jepsen DB lifecycle for RustFS clusters.

  Supports:
    - Installing official RustFS GitHub release archives (pinned SHA-256 for
      1.0.7 linux x86_64/aarch64 musl & gnu zips)
    - Deploying a prebuilt local RustFS binary (`--local-binary`)
    - Starting/stopping `rustfs server` via `start-stop-daemon` (avoiding
      systemd `ProtectClock=true` and `Restart=always` which interfere with
      Jepsen clock & kill nemeses)
    - Implementing `db/DB`, `db/Kill`, `db/Pause`, and `db/LogFiles`"
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def binary-path "/usr/local/bin/rustfs")
(def daemon-user "rustfs-jepsen")
(def runtime-dir "/run/rustfs-jepsen")
(def pid-file (str runtime-dir "/rustfs.pid"))
(def access-key-file (str runtime-dir "/access-key"))
(def secret-key-file (str runtime-dir "/secret-key"))
(def log-file "/var/log/rustfs/rustfs.log")
(def expansion-config-file "/var/lib/rustfs/jepsen-expansion.env")

(def release-assets
  "Pinned SHA-256 digests from the official RustFS 1.0.7 GitHub release."
  {"1.0.7"
   {"x86_64"
    {:url "https://github.com/rustfs/rustfs/releases/download/1.0.7/rustfs-linux-x86_64-musl-v1.0.7.zip"
     :sha256 "c90a40ba8cdc1468c71029a4d65fdd13449720183d3a8e00bc61ab09fcd448a5"}
    "aarch64"
    {:url "https://github.com/rustfs/rustfs/releases/download/1.0.7/rustfs-linux-aarch64-musl-v1.0.7.zip"
     :sha256 "e2c6d45105dd05df2f35547fbebfacf40dfba6ec4f8c31b86e30934faea79e76"}}})

(defn detect-arch!
  []
  (let [raw (str/trim (c/exec :uname :-m))]
    (case raw
      ("x86_64" "amd64") "x86_64"
      ("aarch64" "arm64") "aarch64"
      (throw (ex-info "Unsupported Linux CPU architecture for RustFS Jepsen node."
                      {:arch raw})))))

(defn install-release!
  [test]
  (if-let [local-bin (:local-binary test)]
    (let [expected (:candidate-sha256 test)
          mounted? (and (seq expected)
                        (= "mounted" (str/trim (c/exec :mountpoint :-q binary-path
                                                      (c/lit "&& echo mounted || echo upload")))))]
      (when-not mounted?
        (info "Uploading local RustFS binary" local-bin)
        (c/upload local-bin binary-path))
      (when expected
        (let [actual (first (str/split (c/exec :sha256sum binary-path) #"\s+"))]
          (when-not (= expected actual)
            (throw (ex-info "Installed RustFS candidate does not match its pinned SHA-256."
                            {:expected expected :actual actual})))))
      (if mounted?
        (do (c/exec :test :-x binary-path)
            (info "Verified mounted RustFS candidate" expected))
        (c/exec :chmod :+x binary-path)))
    (let [version (:version test)
          arch (detect-arch!)
          asset (or (get-in release-assets [version arch])
                    (throw (ex-info "No pinned RustFS release archive for version/arch."
                                    {:version version :arch arch})))
          zip (cu/cached-wget! (:url asset))
          actual-sha (-> (c/exec :sha256sum zip) (str/split #"\s+") first)]
      (when-not (= (:sha256 asset) actual-sha)
        (c/exec :rm :-f zip)
        (throw (ex-info "RustFS release archive SHA-256 mismatch."
                        {:url (:url asset)
                         :expected (:sha256 asset)
                         :actual actual-sha})))
      (let [tmp (cu/tmp-dir!)]
        (try
          (c/exec :unzip :-qo zip :-d tmp)
          (let [paths (cu/ls tmp {:recursive? true :full-path? true})
                bin (or (first (filter #(= "rustfs" (last (str/split % #"/"))) paths))
                        (throw (ex-info "Release archive does not contain rustfs binary."
                                        {:paths paths})))]
            (c/exec :install :-m "0755" bin binary-path))
          (finally
            (c/exec :rm :-rf tmp))))
      (info "Installed RustFS" version arch "to" binary-path))))

(defn node-drives
  "Number of data drives expected on `node`, supporting variable-shape multi-pool
  scenarios (such as 4x4 + 4x8 or 1x4 + 2x2) via `:node-drives`."
  [test node]
  (or (when (some? node)
        (get (:node-drives test) (topo/node-name node)))
      (:drives-per-node (get topo/topologies (:topology test)))))

(defn prepare-drives!
  ([test]
   (prepare-drives! test nil))
  ([test node]
   (let [drives (node-drives test node)]
     (c/exec :id :-u daemon-user (c/lit "||")
             :useradd :--system :--no-create-home :--shell "/usr/sbin/nologin" daemon-user)
     (c/exec :install :-d :-o daemon-user :-m "0755"
             "/var/log/rustfs" "/var/lib/rustfs" runtime-dir)
     (c/exec :rm :-f log-file)
     (doseq [i (range 1 (inc drives))]
       (let [dir (topo/data-dir i)]
         (c/exec :install :-d :-o daemon-user :-m "0755" dir)
         (c/exec :find dir :-mindepth 1 :-delete))))))

(defn write-credentials!
  [test]
  (doseq [[path credential] [[access-key-file (:access-key test)]
                             [secret-key-file (:secret-key test)]]]
    (c/sudo daemon-user
      (c/exec :install :-m "0600" "/dev/null" path)
      (cu/write-file! credential path))))

(def default-rpc-secret
  "Not `rustfsadmin`. RustFS refuses to derive an internode RPC token when
  either half of the credential pair is still the public default, and it also
  rejects an RPC secret equal to that default."
  "jepsen-rpc-secret")

(defn should-bypass-disk-check?
  "RustFS rejects multiple data directories on one physical device unless
  RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true. Docker binds every dataN directory to
  one volume per node, so those device ids match. Distinct device ids (separate
  drives on a VM) keep the check enabled."
  [device-ids]
  (boolean (and (> (count device-ids) 1)
                (every? #(and (string? %) (not (str/blank? %))) device-ids)
                (apply = device-ids))))

(defn data-device-ids!
  "GNU `stat` device id (`st_dev`) for each topology data directory."
  ([test]
   (data-device-ids! test nil))
  ([test node]
   (let [drives (node-drives test node)]
     (mapv (fn [i]
             (str/trim (str (c/exec :stat :-c "%d" (topo/data-dir i)))))
           (range 1 (inc drives))))))

(defn active-pool-count
  [test]
  (if-let [a (:active-pools-atom test)]
    @a
    (long (:pools test 1))))

(defn active-cluster-nodes
  [test]
  (if-let [nodes (:active-expansion-nodes test)]
    @nodes
    (if-let [spec (get topo/topologies (:topology test))]
      (let [cnt (* (:nodes spec) (active-pool-count test))]
        (vec (take cnt (:nodes test))))
      (vec (:nodes test)))))

(defn node-in-active-pools?
  [test node]
  (if (and (:topology test) (seq (:nodes test)))
    (contains? (set (map topo/node-name (active-cluster-nodes test)))
               (topo/node-name node))
    true))

(defn- normalize-env-map
  "Normalize an environment map so keys are keywords and non-nil values are
  strings. Entries with `nil` values are preserved as `:remove` tombstones so
  higher-precedence layers can unset lower-precedence overrides."
  [m]
  (when (map? m)
    (reduce-kv (fn [acc k v]
                 (let [ek (if (keyword? k) k (keyword (str k)))]
                   (assoc acc ek (when (some? v) (str v)))))
               {}
               m)))

(defn- apply-env-layer
  [base layer]
  (reduce-kv (fn [acc k v]
               (if (nil? v)
                 (dissoc acc k)
                 (assoc acc k v)))
             base
             (or (normalize-env-map layer) {})))

(defn node-rpc-secret
  "Derive the internode `RUSTFS_RPC_SECRET` for `node`. In dual-site topologies
  (`:dual-3x2`), Site A and Site B run as independent clusters with distinct
  RPC secrets so they never cross-authenticate as one cluster."
  [test node]
  (let [rpc-secret (:rpc-secret test default-rpc-secret)]
    (when (or (str/blank? rpc-secret)
              (= "rustfsadmin" rpc-secret))
      (throw (ex-info "RUSTFS_RPC_SECRET must be non-empty and must not be the default rustfsadmin credential."
                      {:node node})))
    (if (topo/dual-site? (:topology test))
      (let [site (or (topo/node-site test node) :site-a)]
        (str rpc-secret "-" (name site)))
      rpc-secret)))

(def ^:private express-workload-keys
  #{:express-append :express-rename :express-session-expiry
    :express-zone :express-rolling :express-mixed})

(defn clamp-zones-to-active-pools
  "Filter explicit `zone=p0,p1;...` pool bindings in `zones-spec` to pool
  indices `< active-pools` so pre-expansion nodes never boot with pool indices
  outside the current `RUSTFS_VOLUMES` topology (`RUSTFS_ZONES refers to a
  pool outside the current topology`). Leaves bare zone names untouched."
  [zones-spec active-pools]
  (if (or (str/blank? zones-spec)
          (not (str/includes? zones-spec "="))
          (nil? active-pools)
          (<= (long active-pools) 0))
    zones-spec
    (let [limit (long active-pools)
          kept (keep (fn [clause]
                       (let [trimmed (str/trim clause)]
                         (when-not (str/blank? trimmed)
                           (if-let [[_ zid pools-str] (re-matches #"([^=]+)=(.+)" trimmed)]
                             (let [ps (keep (fn [tok]
                                              (let [t (str/trim tok)]
                                                (when (re-matches #"\d+" t)
                                                  (let [idx (Long/parseLong t)]
                                                    (when (< idx limit) t)))))
                                            (str/split pools-str #","))]
                               (when (seq ps)
                                 (str (str/trim zid) "=" (str/join "," ps))))
                             trimmed))))
                     (str/split zones-spec #";"))]
      (if (seq kept)
        (str/join ";" kept)
        (str/trim (first (str/split (first (str/split zones-spec #";")) #"=")))))))

(defn build-node-env
  "Construct the complete environment map for `rustfs server` on `node`,
  layering in ascending precedence:
    1. Required cluster runtime env (`RUSTFS_VOLUMES`, credentials, address, region,
       plus S3 Express zone/domain/account env when configured for Express runs)
    2. `:workload-db-env` (workload defaults such as `RUSTFS_SCANNER_*`, `RUSTFS_HEAL_*`,
       `RUSTFS_ILM_*`, `RUSTFS_ZONE_ID`, `RUSTFS_ZONES`, `RUSTFS_SERVER_DOMAINS`)
    3. `@(:dynamic-env-atom test)` (phased runtime reconfigurations)
    4. `:rustfs-env` (explicit CLI `--rustfs-env K=V` overrides always take top precedence)"
  [test node volumes bypass?]
  (let [rpc-secret (node-rpc-secret test node)
        region (or (not-empty (:express-region test)) "us-east-1")
        export-express? (or (contains? express-workload-keys (:workload test))
                            (nil? (:workload test))
                            (some? (:express-zones test))
                            (some? (:express-server-domains test)))
        express-domains (or (not-empty (:express-server-domains test))
                            (when export-express? (not-empty (:express-domain test))))
        express-zones (or (not-empty (:express-zones test))
                          (when export-express? (not-empty (:express-zone-id test))))
        base-env (cond-> {:RUSTFS_ACCESS_KEY_FILE access-key-file
                          :RUSTFS_SECRET_KEY_FILE secret-key-file
                          :RUSTFS_RPC_SECRET rpc-secret
                          :RUSTFS_ADDRESS (str "0.0.0.0:" (:s3-port test))
                          :RUSTFS_VOLUMES volumes
                          :RUSTFS_CONSOLE_ENABLE "false"
                          ;; Keep legacy cases available during the migration.
                          :RUSTFS_ADMIN_LEGACY_ON_S3 "true"
                          :RUSTFS_REGION region
                          :RUST_LOG (:rust-log test "info")}
                   bypass? (assoc :RUSTFS_UNSAFE_BYPASS_DISK_CHECK "true")
                   (and (= "https" (topo/normalize-scheme test))
                        (string? (:tls-path test))
                        (not (str/blank? (:tls-path test))))
                   (assoc :RUSTFS_TLS_PATH (:tls-path test))
                   (and export-express? (not-empty (:express-zone-id test)))
                   (assoc :RUSTFS_ZONE_ID (:express-zone-id test))
                   express-zones
                   (assoc :RUSTFS_ZONES express-zones)
                   (and export-express? (not-empty (:express-account-id test)))
                   (assoc :RUSTFS_ACCOUNT_ID (:express-account-id test))
                   express-domains
                   (assoc :RUSTFS_SERVER_DOMAINS express-domains))
        pre-cli-env (-> base-env
                        (apply-env-layer (:workload-db-env test))
                        (apply-env-layer (when-let [a (:dynamic-env-atom test)] @a)))
        clamped-env (if-let [z (:RUSTFS_ZONES pre-cli-env)]
                      (assoc pre-cli-env :RUSTFS_ZONES
                             (clamp-zones-to-active-pools z (active-pool-count test)))
                      pre-cli-env)
        env (apply-env-layer clamped-env (:rustfs-env test))]
    (cond-> env
      (not (:RUSTFS_CONSOLE_ADDRESS env))
      (assoc :RUSTFS_CONSOLE_ADDRESS (str "0.0.0.0:" (admin/management-port (:s3-port test 9000)))))))

(def ^:private topology-env-keys
  #{:RUSTFS_VOLUMES :RUSTFS_ERASURE_SET_DRIVE_COUNT :RUSTFS_STORAGE_CLASS_STANDARD})

(defn parse-expansion-config
  "Read the topology keys from the daemon's startup file without executing it."
  [contents]
  (let [pairs (keep (fn [line]
                      (when-let [[_ key quoted bare]
                                 (re-matches #"(?:export\s+)?([A-Z_]+)\s*=\s*(?:\"([^\"]*)\"|([^\s#]+))\s*" (str/trim line))]
                        (let [key (keyword key)]
                          (when (topology-env-keys key) [key (or quoted bare)]))))
                    (str/split-lines contents))
        values (into {} pairs)]
    (when-not (and (= (count values) (count pairs)) (seq (:RUSTFS_VOLUMES values)))
      (throw (ex-info "Startup configuration is missing volumes or repeats a topology key."
                      {:keys (mapv first pairs)})))
    values))

(defn expansion-config!
  []
  (parse-expansion-config (c/exec :cat expansion-config-file)))

(defn write-expansion-config!
  [volumes policy]
  (let [temporary (str expansion-config-file ".staged")
        topology-env (assoc policy :RUSTFS_VOLUMES volumes)]
    (doseq [[key value] topology-env]
      (when-not (and (topology-env-keys key) (re-matches #"[a-zA-Z0-9:/.,{} _-]+" value))
        (throw (ex-info "Unsupported fixture startup configuration value." {:key key}))))
    (c/sudo daemon-user
      (cu/write-file! (str/join "\n" (for [[key value] (sort-by key topology-env)]
                                       (str (name key) "=\"" value "\""))) temporary)
      (c/exec :sync :-f temporary)
      (c/exec :mv :-f temporary expansion-config-file)
      (c/exec :sync :-f "/var/lib/rustfs"))))

(defn stage-expansion-config!
  [test nodes volumes policy]
  (c/on-nodes test nodes
              (fn [_ _] (c/su (write-expansion-config! volumes policy)))))

(defn node-process!
  []
  (let [pid (str/trim (c/exec :cat pid-file))]
    (when-not (re-matches #"[1-9][0-9]*" pid)
      (throw (ex-info "Invalid RustFS PID file." {:pid pid})))
    {:pid (parse-long pid)
     :start-ticks (str/trim (c/exec :awk "{print $22}" (str "/proc/" pid "/stat")))}))

(defn expansion-start-spec
  "Build the expansion-gate daemon launch specification for `node`.
  Never parses or merges `jepsen-expansion.env` into child environment variables:
  strips every topology key from `:env`, passes only `RUSTFS_CONFIG_FILE`, and
  sources `$RUSTFS_CONFIG_FILE` directly on the node before `exec`ing `rustfs server`
  so every boot/restart genuinely proves RustFS persisted and reloads from disk."
  [test node bypass?]
  (let [env (-> (build-node-env test node "" bypass?)
                (#(apply dissoc % topology-env-keys))
                (assoc :RUSTFS_CONFIG_FILE expansion-config-file))]
    {:env env
     :bin "/bin/sh"
     :args ["-ec" (str "set -a; . \"$RUSTFS_CONFIG_FILE\"; set +a; exec " binary-path " server")]}))

(defn start-node!
  [test node]
  (let [pools (active-pool-count test)
        active-nodes (active-cluster-nodes test)
        expansion-gate? (boolean (:expansion-gate? test))
        device-ids (data-device-ids! test node)
        bypass? (should-bypass-disk-check? device-ids)
        _ (when (and expansion-gate? (not (:expansion-smoke? test))
                     (not= (count device-ids) (count (distinct device-ids))))
            (throw (ex-info "Expansion gate requires independently mounted drives on each node."
                            {:node node :device-ids device-ids})))]
    (when bypass?
      (info node "data directories share one device; enabling RUSTFS_UNSAFE_BYPASS_DISK_CHECK for this local layout"))
    (write-credentials! test)
    (if expansion-gate?
      (let [{:keys [env bin args]} (expansion-start-spec test node bypass?)]
        (info node "starting rustfs server via RUSTFS_CONFIG_FILE=" expansion-config-file)
        (c/sudo daemon-user
          (apply cu/start-daemon!
                 {:env env
                  ;; The shell execs RustFS in place. Match the running executable
                  ;; so a nemesis :start :all leaves healthy peers untouched.
                  :exec binary-path
                  :logfile log-file
                  :pidfile pid-file
                  :chdir "/var/lib/rustfs"
                  :make-pidfile? true}
                 bin
                 args)))
      (let [scheme (topo/normalize-scheme test)
            volumes (topo/site-volumes-arg active-nodes (:topology test) (:s3-port test) node pools scheme)
            final-env (build-node-env test node volumes bypass?)]
        (info node "starting rustfs server with pools=" pools
              (when (topo/dual-site? (:topology test))
                (str "site=" (name (or (topo/node-site test node) :site-a))))
              "RUSTFS_VOLUMES=" volumes)
        (c/sudo daemon-user
          (cu/start-daemon!
           {:env final-env
            :logfile log-file
            :pidfile pid-file
            :chdir "/var/lib/rustfs"
            :make-pidfile? true}
           binary-path
           "server"))))))

(defn- signal-node!
  [& args]
  ;; Match the dedicated harness process and tolerate an already stopped node.
  ;; The service user owns the pidfile, so run the process check as that user.
  (c/sudo daemon-user
    (c/exec :start-stop-daemon :--stop :--oknodo :--pidfile pid-file
            :--exec binary-path args)))

(defn stop-node!
  [_test node]
  (info node "stopping rustfs server")
  ;; Jepsen calls teardown before the service user has necessarily been created.
  (when (cu/exists? pid-file)
    (signal-node! :--retry "KILL/5")
    (c/exec :rm :-f pid-file))
  ;; Guard against orphaned rustfs processes whose pidfile was removed or stale.
  (try
    (c/exec :pkill :-KILL :-u daemon-user :-x "rustfs" (c/lit "||") :true)
    (catch Throwable _)))

(defn wait-ready!
  [test node]
  (let [opts (assoc (s3/client-opts-from-test test node) :timeout-ms 2000)
        endpoint (:endpoint opts)
        client (s3/make-client opts)
        deadline (+ (System/currentTimeMillis) (* 1000 (:ready-timeout-sec test 60)))]
    (try
      (loop []
        (let [ok? (try
                    (s3/list-objects! client (:bucket test))
                    true
                    (catch Throwable e
                      (let [cls (:class (s3/classify-exception e))]
                        ;; 404 NoSuchBucket means S3 API is up and answering!
                        (= cls :not-found))))]
          (cond
            ok?
            (info node "RustFS S3 API ready at" endpoint)

            (> (System/currentTimeMillis) deadline)
            (throw (ex-info "Timed out waiting for RustFS S3 readiness."
                            {:node node :endpoint endpoint}))

            :else
            (do
              (Thread/sleep 500)
              (recur)))))
      (finally
        (s3/close-client! client)))))

(defn reconfigure-and-restart-cluster!
  "Update `:dynamic-env-atom` with `env-updates` (merging by default, or
  replacing when `:replace? true`), cleanly restart active RustFS nodes without
  touching data directories or format.json UUIDs, and wait for S3 readiness
  across every restarted node.

  Used by multi-phase tests such as `:scanner-foreground-sla` to transition
  in-place from Phase 1 (Scanner Off) to Phase 2 (Scanner Active All-6)."
  ([test env-updates]
   (reconfigure-and-restart-cluster! test env-updates {}))
  ([test env-updates {:keys [replace? nodes]}]
   (let [normalized (or (normalize-env-map env-updates) {})
         env-atom (or (:dynamic-env-atom test) (atom {}))
         _ (if replace?
             (reset! env-atom normalized)
             (swap! env-atom merge normalized))
         test' (assoc test :dynamic-env-atom env-atom)
         target-nodes (vec (or (seq nodes) (active-cluster-nodes test')))]
     (info "Reconfiguring RustFS cluster env=" @env-atom "and restarting nodes" target-nodes)
     (c/on-nodes test' target-nodes
                 (fn [t n]
                   (c/su (stop-node! t n))))
     (c/on-nodes test' target-nodes
                 (fn [t n]
                   (c/su (start-node! t n))))
     (c/on-nodes test' target-nodes
                 (fn [t n]
                   (wait-ready! t n)))
     {:reconfigured? true
      :nodes target-nodes
      :env @env-atom})))

(defn switch-protocol-and-restart!
  "Switch the cluster's active endpoint scheme (`\"http\"` <-> `\"https\"`) by
  updating `:active-scheme-atom` and `:dynamic-env-atom`, restarting active
  nodes (simultaneously or rolling node-by-node when `:rolling? true`), and
  optionally verifying S3 readiness over the new protocol (`:wait-ready?`,
  default `true`). When composed with overlapping network partitions or pause
  nemeses, pass `:wait-ready? false` so the single nemesis worker thread stays
  free to heal active partitions before the post-heal readiness barrier runs."
  ([test target-scheme]
   (switch-protocol-and-restart! test target-scheme {}))
  ([test target-scheme {:keys [rolling? tls-path env-updates nodes wait-ready?]
                        :or {wait-ready? true}}]
   (let [next-scheme (topo/normalize-scheme target-scheme)
         prev-scheme (topo/normalize-scheme test)
         scheme-atom (or (:active-scheme-atom test) (atom prev-scheme))
         _ (reset! scheme-atom next-scheme)
         tls-dir (or tls-path (:tls-path test))
         tls-env (cond
                   (and (= "https" next-scheme) (string? tls-dir) (not (str/blank? tls-dir)))
                   {:RUSTFS_TLS_PATH tls-dir}
                   (= "http" next-scheme)
                   {:RUSTFS_TLS_PATH nil}
                   :else {})
         env-atom (or (:dynamic-env-atom test) (atom {}))
         _ (swap! env-atom merge tls-env (or (normalize-env-map env-updates) {}))
         test' (assoc test
                      :active-scheme-atom scheme-atom
                      :s3-scheme next-scheme
                      :dynamic-env-atom env-atom)
         target-nodes (vec (or (seq nodes) (active-cluster-nodes test')))]
     (info "Switching RustFS cluster protocol" prev-scheme "->" next-scheme
           "rolling?" (boolean rolling?) "wait-ready?" (boolean wait-ready?) "nodes" target-nodes)
     (if rolling?
       (doseq [n target-nodes]
         (c/on-nodes test' [n] (fn [t node] (c/su (stop-node! t node))))
         (c/on-nodes test' [n] (fn [t node] (c/su (start-node! t node))))
         (when wait-ready?
           (c/on-nodes test' [n] (fn [t node] (wait-ready! t node)))))
       (do
         (c/on-nodes test' target-nodes (fn [t node] (c/su (stop-node! t node))))
         (c/on-nodes test' target-nodes (fn [t node] (c/su (start-node! t node))))
         (when wait-ready?
           (c/on-nodes test' target-nodes (fn [t node] (wait-ready! t node))))))
     {:from prev-scheme
      :to next-scheme
      :rolling? (boolean rolling?)
      :waited-ready? (boolean wait-ready?)
      :nodes target-nodes
      :env @env-atom})))

(defn expand-cluster-pools!
  "Cold-expand a running single-pool RustFS cluster (`Pool 0`) to `target-pools`
  (`Pool 0 + Pool 1 ...`) by updating `:active-pools-atom`, healing any active
  nemesis iptables drops on `target-nodes`, restarting Pool 0 nodes alongside
  newly added pool nodes with multi-pool `RUSTFS_VOLUMES`, and waiting for S3
  readiness across every node."
  [test target-pools]
  (when-let [a (:active-pools-atom test)]
    (reset! a (long target-pools)))
  (let [target-nodes (active-cluster-nodes test)]
    (info "Expanding RustFS cluster to" target-pools "pools across nodes" target-nodes)
    (c/on-nodes test target-nodes
                (fn [t n]
                  (c/su
                   (try
                     (c/exec :bash :-c
                             "iptables -D INPUT -j JEPSEN_ASYM 2>/dev/null || true; iptables -F JEPSEN_ASYM 2>/dev/null || true; iptables -X JEPSEN_ASYM 2>/dev/null || true; iptables -F 2>/dev/null || true")
                     (catch Throwable _))
                   (stop-node! t n))))
    (c/on-nodes test target-nodes
                (fn [t n] (c/su (start-node! t n))))
    (c/on-nodes test target-nodes
                (fn [t n]
                  (wait-ready! t n)))
    :expanded))

(defn release-for-node [test node]
  (cond
    (and (= :mixed-version-replication (:workload test))
         (not (:replication-same-binary test))
         (= :site-a (topo/node-site test node)))
    (assoc test :local-binary (:upgrade-from-binary test) :candidate-sha256 (:source-sha256 test))

    (and (= :replacement-timeout (:workload test)) (:upgrade-from-binary test))
    (-> test (assoc :local-binary (:upgrade-from-binary test)) (dissoc :candidate-sha256))

    :else test))

(defn db
  "Construct the Jepsen DB implementation for RustFS."
  []
  (reify
    db/DB
    (setup! [_ test node]
      (when-let [fixture (:workload-db-fixture test)]
        (db/setup! fixture test node))
      (c/su
       (install-release! (release-for-node test node))
       (prepare-drives! test node)
       (when (:expansion-gate? test)
         (let [topology (:topology test)
               initial (take (:nodes (topo/topologies topology)) (:nodes test))]
           (write-expansion-config!
            (topo/volumes-arg initial topology (:s3-port test) 1)
            (:expansion-policy test))))
       (when (node-in-active-pools? test node)
         (start-node! test node)))
      (when (node-in-active-pools? test node)
        (wait-ready! test node)))

    (teardown! [_ test node]
      (when-let [fixture (:workload-db-fixture test)]
        (db/teardown! fixture test node))
      (c/su
       (stop-node! test node)
       (try (c/exec :chmod "0755" "/var/lib/rustfs") (catch Throwable _))
       (try (c/exec :chmod "0644" expansion-config-file) (catch Throwable _))
       (try (c/exec :rm :-f expansion-config-file (str expansion-config-file ".staged")) (catch Throwable _))
       (let [drives (node-drives test node)]
         (doseq [i (range 1 (inc drives))]
           (let [dir (topo/data-dir i)]
             (try (c/exec :chmod "0755" dir) (catch Throwable _))
             (try (c/exec :rm :-f (str dir "/.jepsen-enospc-balloon")) (catch Throwable _))
             (try (c/exec :rm :-f (str dir "/.jepsen-slow-disk-load") (str dir "/.jepsen-slow-disk.pid")) (catch Throwable _))
             (try (c/exec :find dir :-mindepth 1 :-delete) (catch Throwable _)))))))

    db/LogFiles
    (log-files [_ _test _node]
      {log-file "rustfs.log"})

    db/Kill
    (start! [_ test node]
      ;; The nemesis worker must remain free to heal overlapping faults.
      ;; Setup and the post-heal readiness barrier verify the S3 API.
      ;; Never start inactive Pool 1 nodes before live pool expansion.
      (if (node-in-active-pools? test node)
        (do
          (c/su (start-node! test node))
          :started)
        :inactive-pool-node))

    (kill! [_ test node]
      (if (node-in-active-pools? test node)
        (do
          (c/su (stop-node! test node))
          :killed)
        :inactive-pool-node))

    db/Pause
    (pause! [_ test node]
      (if (node-in-active-pools? test node)
        (do
          (c/su
           (when (cu/exists? pid-file)
             (signal-node! :--signal :STOP)))
          :paused)
        :inactive-pool-node))

    (resume! [_ test node]
      (if (node-in-active-pools? test node)
        (do
          (c/su
           (when (cu/exists? pid-file)
             (signal-node! :--signal :CONT)))
          :resumed)
        :inactive-pool-node))))
