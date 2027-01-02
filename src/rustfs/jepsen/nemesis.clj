(ns rustfs.jepsen.nemesis
  "Fault-injection nemesis composition for RustFS Jepsen runs.

  Composes standard packages from `jepsen.nemesis.combined`:
    - :partition            -> symmetric network splits (halves, majorities-ring, random node)
    - :kill                 -> SIGKILL + restart of rustfs server processes
    - :pause                -> SIGSTOP / SIGCONT process stalls (GC/IO pause simulation)
    - :packet               -> tc netem delay, loss, reorder, duplicate, and corruption
    - :clock                -> clock skew bumps (VM / bare-metal nodes only)

  Plus 15 RustFS-specific storage, upgrade, lock-RPC & network chaos nemeses:
    - :drive                -> deny drive traversal (`chmod 0000`) and restore original mode
    - :drive-ro             -> read-only drive (`chmod 0555`) inducing write-asymmetry & stale reads
    - :slow-disk            -> HDD / gray-failure single-drive throttle (`cgroup v2 io.max` or direct-IO queue saturation)
    - :bitrot               -> on-disk shard bit-flip, 1-byte tail truncation, & xl.meta corruption + manual deep heal
    - :silent-bitrot        -> on-disk shard bit-flip, 1-byte tail truncation, & xl.meta corruption WITHOUT manual heal (autonomous Scanner deep-scan verification)
    - :disk-full            -> bounded ENOSPC balloon exhaustion on a single drive + cleanup
    - :crash-all            -> simultaneous full-cluster SIGKILL power-loss simulation + restart
    - :asymmetric-partition -> one-way TCP drops & non-transitive bridge partitions on S3/RPC port
    - :site-wan-partition   -> cross-site iptables isolation between Site A and Site B (`:dual-3x2`)
    - :site-wan-clog        -> cross-site WAN netem delay/jitter/loss between Site A and Site B (`:dual-3x2`)
    - :clock-jump           -> large forward wall-clock jump (+45d default, `:single` or `:cluster` scope, VMs only)
    - :rolling-upgrade      -> 1-by-1 rolling binary swap (`--upgrade-from-binary` <-> `--local-binary`) and rollback cycle
    - :donor-shard-swap     -> equal-length intact `part.1` shard substitution from a donor object at the same coding index
    - :slow-lock-peer       -> selective `tc netem` latency on 1 peer's S3/RPC port exceeding the 3s lock RPC deadline
    - :stale-disk-rejoin    -> pause/isolate 1 node while survivors advance metadata, resume stale, with optional double-fault wipe"
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.nemesis :as nemesis]
            [jepsen.nemesis.combined :as nc]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo])
  (:import [java.io IOException]))

(def supported-faults
  #{:partition
    :kill
    :pause
    :packet
    :drive
    :drive-ro
    :slow-disk
    :bitrot
    :silent-bitrot
    :disk-full
    :crash-all
    :asymmetric-partition
    :site-wan-partition
    :site-wan-clog
    :clock
    :clock-jump
    :rolling-upgrade
    :donor-shard-swap
    :slow-lock-peer
    :stale-disk-rejoin
    :protocol-switch})

(def ^:private asym-chain "JEPSEN_ASYM")
(def ^:private site-wan-chain "JEPSEN_SITE_WAN")
(def ^:private site-wan-out-chain "JEPSEN_WAN_OUT")
(def ^:private stale-in-chain "JEPSEN_STALE_IN")
(def ^:private stale-out-chain "JEPSEN_STALE_OUT")
(def ^:private enospc-balloon-name ".jepsen-enospc-balloon")
(def ^:private slow-disk-load-name ".jepsen-slow-disk-load")
(def ^:private slow-disk-pid-name ".jepsen-slow-disk.pid")
(def ^:private slow-disk-cgroup "/sys/fs/cgroup/rustfs-jepsen-slow")
(def ^:private upgrade-old-binary-path "/usr/local/bin/rustfs.jepsen-old")
(def ^:private upgrade-new-binary-path "/usr/local/bin/rustfs.jepsen-new")
(def ^:private donor-backup-dir "/var/lib/rustfs/.jepsen-donor-backups")

(defn- target-active-nodes
  [test]
  (let [active (rdb/active-cluster-nodes test)]
    (if (seq active) active (vec (:nodes test)))))

;; ---------------------------------------------------------------------------
;; 1. Drive Access-Denied Fault (`:drive` -> chmod 0000)
;; ---------------------------------------------------------------------------

(defn- restore-drives!
  [test faulted]
  (let [targets @faulted]
    (doseq [[[node dir :as target] mode] targets]
      (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :chmod mode dir))))
      (swap! faulted dissoc target))
    (vec (keys targets))))

(defn drive-fault-nemesis
  "Denies the RustFS service user access to one drive directory."
  []
  (let [faulted (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:fail-drive :restore-drive})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :fail-drive
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)]
            (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su
                           (let [mode (str/trim (str (c/exec :stat :-c "%a" dir)))]
                             ;; Track the original mode even if chmod succeeds
                             ;; remotely and its SSH response is lost.
                             (swap! faulted update [node dir] #(or % mode))
                             (c/exec :chmod "0000" dir)))
                          (c/sudo rdb/daemon-user (c/exec :test :! :-x dir))))
            (info "Faulted drive" node dir)
            (assoc op :value {:node node :dir dir}))

          :restore-drive
          (let [targets (restore-drives! test faulted)]
            (info "Restored faulted drives" targets)
            (assoc op :value targets))))

      (teardown! [_ test]
        (restore-drives! test faulted)))))

(defn drive-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :drive)
    {:nemesis (drive-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :fail-drive}
                             {:type :info :f :restore-drive}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-drive})
     :perf #{{:name "drive"
              :start #{:fail-drive}
              :stop #{:restore-drive}
              :color "#D97706"}}}))

;; ---------------------------------------------------------------------------
;; 2. Read-Only Drive / Write-Asymmetry Fault (`:drive-ro` -> chmod 0555)
;; ---------------------------------------------------------------------------

(defn readonly-drive-fault-nemesis
  "Switches one drive directory to read-only (`0555`) so RustFS continues reading
  potentially stale shards from that drive while all writes fail with EACCES."
  []
  (let [faulted (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:readonly-drive :restore-readonly-drive})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :readonly-drive
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)]
            (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su
                           (let [mode (str/trim (str (c/exec :stat :-c "%a" dir)))]
                             (swap! faulted update [node dir] #(or % mode))
                             (c/exec :chmod "0555" dir)))
                          (c/sudo rdb/daemon-user (c/exec :test :-x dir))
                          (c/sudo rdb/daemon-user (c/exec :test :! :-w dir))))
            (info "Set drive read-only" node dir)
            (assoc op :value {:node node :dir dir}))

          :restore-readonly-drive
          (let [targets (restore-drives! test faulted)]
            (info "Restored read-only drives" targets)
            (assoc op :value targets))))

      (teardown! [_ test]
        (restore-drives! test faulted)))))

(defn readonly-drive-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :drive-ro)
    {:nemesis (readonly-drive-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :readonly-drive}
                             {:type :info :f :restore-readonly-drive}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-readonly-drive})
     :perf #{{:name "drive-ro"
              :start #{:readonly-drive}
              :stop #{:restore-readonly-drive}
              :color "#B45309"}}}))

;; ---------------------------------------------------------------------------
;; 3. Silent On-Disk Bitrot, Tail Truncation & xl.meta Corruption (`:bitrot`)
;; ---------------------------------------------------------------------------

(defn inject-bitrot-on-node!
  "Corrupt up to 2 object shard files (`part.*`) and 1 `xl.meta` inside `bucket`
  on a single drive of `node` (never touching `.rustfs.sys` or `format.json`).
  Returns `{:node :dir :part-flipped :part-truncated :xl-meta-corrupted :injected?}`."
  [test node drive-idx bucket]
  (let [dir (str (topo/data-dir drive-idx) "/" bucket)
        script (str "set -e; "
                    "if [ ! -d \"" dir "\" ]; then echo '0 0 0'; exit 0; fi; "
                    "parts=($(find \"" dir "\" -type f -name 'part.*' 2>/dev/null | sort | head -n 2)); "
                    "metas=($(find \"" dir "\" -type f -name 'xl.meta' 2>/dev/null | sort | head -n 1)); "
                    "pf=0; pt=0; mc=0; "
                    "if [ ${#parts[@]} -ge 1 ]; then "
                    "  printf '\\xff' | dd of=\"${parts[0]}\" bs=1 count=1 conv=notrunc status=none; pf=1; "
                    "fi; "
                    "if [ ${#parts[@]} -ge 2 ]; then "
                    "  sz=$(stat -c '%s' \"${parts[1]}\"); "
                    "  if [ \"$sz\" -gt 1 ]; then truncate -s $((sz - 1)) \"${parts[1]}\"; pt=1; fi; "
                    "fi; "
                    "if [ ${#metas[@]} -ge 1 ]; then "
                    "  msz=$(stat -c '%s' \"${metas[0]}\"); "
                    "  if [ \"$msz\" -gt 8 ]; then "
                    "    printf '\\xde\\xad\\xbe\\xef' | dd of=\"${metas[0]}\" bs=1 seek=$((msz / 2)) count=4 conv=notrunc status=none; mc=1; "
                    "  fi; "
                    "fi; "
                    "echo \"$pf $pt $mc\"")
        res (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su (c/exec :bash :-c script))))
        raw (str/trim (str (get res node "0 0 0")))
        [pf pt mc] (mapv #(try (Long/parseLong %) (catch Throwable _ 0))
                         (str/split raw #"\s+"))]
    {:node node
     :dir dir
     :part-flipped (or pf 0)
     :part-truncated (or pt 0)
     :xl-meta-corrupted (or mc 0)
     :injected? (pos? (+ (or pf 0) (or pt 0) (or mc 0)))}))

(defn trigger-deep-heal!
  "Trigger RustFS deep bitrot heal (`POST /rustfs/admin/v5/healJobs`, `scanMode: 2`)."
  [test]
  (let [node (first (target-active-nodes test))
        endpoint (topo/endpoint-url node (:s3-port test 9000))
        http (admin/make-http-client (:request-timeout-ms test 10000))]
    (try
      (let [resp (admin/trigger-bucket-heal! {:http http
                                              :endpoint endpoint
                                              :bucket (:bucket test "jepsen")
                                              :scan-mode 2
                                              :recursive? true
                                              :access-key (:access-key test)
                                              :secret-key (:secret-key test)
                                              :timeout-ms 30000})]
        {:node node :status (:status resp) :healed? (<= 200 (:status resp) 299)})
      (catch Throwable e
        {:node node :status 0 :healed? false :error (.getMessage e)})
      (finally
        (admin/close-http-client! http)))))

(defn bitrot-fault-nemesis
  "Injects bounded on-disk bit-flips, 1-byte tail truncation, and `xl.meta`
  corruption on one drive (within EC parity tolerance), then triggers deep heal."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:corrupt-shard :heal-bitrot})

    nemesis/Nemesis
    (setup! [this _test] this)

    (invoke! [_ test op]
      (case (:f op)
        :corrupt-shard
        (let [node (rand-nth (target-active-nodes test))
              drives (:drives-per-node (get topo/topologies (:topology test)))
              idx (inc (rand-int drives))
              result (inject-bitrot-on-node! test node idx (:bucket test "jepsen"))]
          (info "Bitrot injection result" result)
          (assoc op :value result))

        :heal-bitrot
        (let [result (trigger-deep-heal! test)]
          (info "Triggered deep bitrot heal" result)
          (assoc op :value result))))

    (teardown! [_ _test])))

(defn bitrot-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :bitrot)
    {:nemesis (bitrot-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :corrupt-shard}
                             {:type :info :f :heal-bitrot}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :heal-bitrot})
     :perf #{{:name "bitrot"
              :start #{:corrupt-shard}
              :stop #{:heal-bitrot}
              :color "#DC2626"}}}))

;; ---------------------------------------------------------------------------
;; 3b. Autonomous Silent Bitrot Fault (`:silent-bitrot`, NO Manual Heal API)
;; ---------------------------------------------------------------------------

(defn inject-part-only-bitrot-on-node!
  "Corrupt `part.*` shard files inside `bucket` on `node` WITHOUT corrupting
  `xl.meta`, modeling unrecoverable payload shard bitrot across `> parity`
  drives while keeping object metadata readable for namespace census."
  [test node drive-idx bucket]
  (let [dir (str (topo/data-dir drive-idx) "/" bucket)
        script (str "set -e; "
                    "if [ ! -d \"" dir "\" ]; then echo '0 0'; exit 0; fi; "
                    "parts=($(find \"" dir "\" -type f -name 'part.*' 2>/dev/null | sort | head -n 2)); "
                    "pf=0; pt=0; "
                    "if [ ${#parts[@]} -ge 1 ]; then "
                    "  printf '\\xff' | dd of=\"${parts[0]}\" bs=1 count=1 conv=notrunc status=none; pf=1; "
                    "fi; "
                    "if [ ${#parts[@]} -ge 2 ]; then "
                    "  sz=$(stat -c '%s' \"${parts[1]}\"); "
                    "  if [ \"$sz\" -gt 1 ]; then truncate -s $((sz - 1)) \"${parts[1]}\"; pt=1; fi; "
                    "fi; "
                    "echo \"$pf $pt\"")
        res (c/on-nodes test [node]
                        (fn [_ _]
                          (c/su (c/exec :bash :-c script))))
        raw (str/trim (str (get res node "0 0")))
        [pf pt] (mapv #(try (Long/parseLong %) (catch Throwable _ 0))
                      (str/split raw #"\s+"))]
    {:node node
     :dir dir
     :drive-idx drive-idx
     :bucket bucket
     :part-flipped (or pf 0)
     :part-truncated (or pt 0)
     :xl-meta-corrupted 0
     :injected? (pos? (+ (or pf 0) (or pt 0)))
     :manual-heal-called? false}))

(defn- validate-orphan-key!
  [orphan-key]
  (let [k (str orphan-key)]
    (when (or (str/blank? k)
              (str/starts-with? k "/")
              (str/includes? k "..")
              (str/includes? k ".rustfs.sys")
              (str/includes? k "format.json")
              (not (re-matches #"[A-Za-z0-9._/-]+" k)))
      (throw (ex-info "Invalid orphan-key for orphan erasure payload fault."
                      {:orphan-key orphan-key})))
    k))

(defn inject-orphan-erasure-payload-on-node!
  "Inject an unhealable orphan erasure payload (missing `xl.meta` with `part.*`
  residue) inside `bucket` on `node` drive `drive-idx` (rustfs/rustfs#10746).
  Never touches `.rustfs.sys` or `format.json`. If `orphan-key` already has an
  `xl.meta`, deletes `xl.meta*` while keeping `part.*`; otherwise writes an
  orphan `part.1` shard without `xl.meta`."
  ([test node drive-idx bucket]
   (inject-orphan-erasure-payload-on-node! test node drive-idx bucket {}))
  ([test node drive-idx bucket {:keys [orphan-key payload-bytes]
                                :or {orphan-key "orphan-residue/unhealable-0"
                                     payload-bytes 4096}}]
   (let [safe-key (validate-orphan-key! orphan-key)
         bytes-n (max 1 (long payload-bytes))
         dir (str (topo/data-dir drive-idx) "/" bucket)
         orphan-dir (str dir "/" safe-key)
         part-dir (str orphan-dir "/00000000-0000-0000-0000-000000000001")
         part-path (str part-dir "/part.1")
         script (str "set -e; "
                     "rm_meta=0; cr_part=0; target_part=''; "
                     "if [ -d \"" orphan-dir "\" ]; then "
                     "  if find \"" orphan-dir "\" -maxdepth 3 -type f -name 'xl.meta*' 2>/dev/null | grep -q .; then "
                     "    find \"" orphan-dir "\" -maxdepth 3 -type f -name 'xl.meta*' -delete; "
                     "    rm_meta=1; "
                     "  fi; "
                     "  target_part=$(find \"" orphan-dir "\" -type f -name 'part.*' 2>/dev/null | sort | head -n 1 || true); "
                     "fi; "
                     "if [ -z \"$target_part\" ]; then "
                     "  owner=$(stat -c '%u:%g' \"" dir "\" 2>/dev/null || echo 'root:root'); "
                     "  mkdir -p \"" part-dir "\"; "
                     "  dd if=/dev/zero of=\"" part-path "\" bs=1 count=" bytes-n " status=none; "
                     "  chown -R \"$owner\" \"" orphan-dir "\" 2>/dev/null || true; "
                     "  cr_part=1; "
                     "  target_part=\"" part-path "\"; "
                     "fi; "
                     "echo \"$rm_meta|$cr_part|$target_part\"")
         res (c/on-nodes test [node]
                         (fn [_ _]
                           (c/su (c/exec :bash :-c script))))
         raw (str/trim (str (get res node "0|0|")))
         [rm-s cr-s out-path] (str/split raw #"\|" 3)
         rm? (= "1" rm-s)
         cr? (= "1" cr-s)]
     {:node node
      :drive-idx drive-idx
      :bucket bucket
      :dir dir
      :orphan-dir orphan-dir
      :part-path (when-not (str/blank? out-path) out-path)
      :xl-meta-removed? rm?
      :orphan-part-created? cr?
      :injected? (or rm? cr?)})))

(defn cleanup-orphan-erasure-payload-on-node!
  "Remove a previously injected orphan erasure payload directory under `bucket`
  on `node` drive `drive-idx`."
  ([test node drive-idx bucket]
   (cleanup-orphan-erasure-payload-on-node! test node drive-idx bucket {}))
  ([test node drive-idx bucket {:keys [orphan-key]
                                :or {orphan-key "orphan-residue/unhealable-0"}}]
   (let [safe-key (validate-orphan-key! orphan-key)
         orphan-dir (str (topo/data-dir drive-idx) "/" bucket "/" safe-key)]
     (c/on-nodes test [node]
                 (fn [_ _]
                   (c/su (c/exec :rm :-rf "--" orphan-dir))))
     {:node node
      :drive-idx drive-idx
      :bucket bucket
      :orphan-dir orphan-dir
      :cleaned? true})))

(defn snapshot-drive-files!
  "Collect `{path {:size n :sha256 hex :xl-valid? bool}}` for `part.*` and
  `xl.meta` files under `<data<drive-idx>>/<bucket>` on `node` via SSH."
  [test node drive-idx bucket]
  (let [dir (str (topo/data-dir drive-idx) "/" bucket)
        script (str "if [ -d \"" dir "\" ]; then "
                    "find \"" dir "\" -type f \\( -name 'part.*' -o -name 'xl.meta' \\) 2>/dev/null "
                    "| sort | while IFS= read -r f; do "
                    "  sz=$(stat -c '%s' \"$f\" 2>/dev/null || echo 0); "
                    "  sh=$(sha256sum \"$f\" 2>/dev/null | awk '{print $1}'); "
                    "  xv=1; "
                    "  case \"$f\" in */xl.meta) "
                    "    mg=$(head -c 4 \"$f\" 2>/dev/null | od -An -tx1 | tr -d ' \\n'); "
                    "    mid=''; "
                    "    if [ \"$sz\" -gt 8 ]; then mid=$(dd if=\"$f\" bs=1 skip=$((sz / 2)) count=4 status=none 2>/dev/null | od -An -tx1 | tr -d ' \\n'); fi; "
                    "    if [ \"$mg\" != '584c3220' ] || [ \"$mid\" = 'deadbeef' ]; then xv=0; fi ;; "
                    "  esac; "
                    "  printf '%s|%s|%s|%s\\n' \"$f\" \"$sz\" \"$sh\" \"$xv\"; "
                    "done; fi")
        res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
        raw (str (get res node ""))]
    (into {}
          (for [line (str/split-lines raw)
                :when (not (str/blank? line))
                :let [[path sz sh xv] (str/split line #"\|" 4)]
                :when (and (seq path) (seq sh))]
            [path (cond-> {:size (try (Long/parseLong sz) (catch Throwable _ 0))
                           :sha256 sh}
                    (str/ends-with? path "/xl.meta")
                    (assoc :xl-valid? (= "1" (str/trim (str xv)))))]))))

(defn on-disk-file-healed?
  "Return true when `current` on-disk snapshot for `path` shows autonomous repair:
  - `part.*` shards must match `before` byte-for-byte (`:size` and `:sha256`).
  - `xl.meta` is MsgPack re-serialized during `FileMeta` heal (so map key order
    can vary across processes), so it is healed when `:xl-valid?` is true,
    `:size > 0`, and `:sha256` differs from the corrupted `:sha256`."
  [path before corrupted current]
  (cond
    (nil? current) false
    (str/ends-with? (str path) "/xl.meta")
    (and (pos? (long (:size current 0)))
         (true? (:xl-valid? current true))
         (or (nil? corrupted)
             (not= (:sha256 current) (:sha256 corrupted))))
    :else
    (= before current)))

(defn inject-silent-bitrot-on-node!
  "Record pre-corruption on-disk SHA-256/size snapshots, corrupt `part.*`
  (bit-flip + 1-byte tail truncation) and `xl.meta` inside `bucket` on `node`,
  and record post-corruption metadata WITHOUT calling any manual heal endpoint.
  Allows autonomous Data Scanner deep-scan repair verification."
  [test node drive-idx bucket]
  (let [pre (snapshot-drive-files! test node drive-idx bucket)
        corrupt-res (inject-bitrot-on-node! test node drive-idx bucket)
        post (if (:injected? corrupt-res)
               (snapshot-drive-files! test node drive-idx bucket)
               pre)
        mutated (into {}
                      (for [[p before] pre
                            :let [after (get post p)]
                            :when (and after (not= before after))]
                        [p {:before before
                            :after after
                            :kind (if (str/ends-with? p "/xl.meta") :xl-meta :part)}]))]
    (assoc corrupt-res
           :drive-idx drive-idx
           :bucket bucket
           :mutated-files mutated
           :mutated-count (count mutated)
           :manual-heal-called? false)))

(defn silent-bitrot-fault-nemesis
  "Injects bounded silent on-disk bitrot (bit-flip on `part.*`, 1-byte tail
  truncation on `part.*`, and mid-file `xl.meta` corruption) on configurable
  Site A target bucket(s) WITHOUT calling `POST /v3/heal`. Caps concurrent
  corrupted drives per bucket at `(max 1 (dec (:parity spec)))` so injections
  never exceed erasure parity redundancy, and records pre/post corruption
  metadata so autonomous Data Scanner deep-scan repair can be audited."
  []
  (let [records (atom [])]
    (reify
      nemesis/Reflection
      (fs [_] #{:inject-silent-bitrot :check-silent-bitrot})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :inject-silent-bitrot
          (let [active-site-a (topo/site-a-nodes (assoc test :nodes (target-active-nodes test)))
                spec (get topo/topologies (:topology test))
                drives (long (:drives-per-node spec 2))
                max-corrupt (max 1 (dec (long (:parity spec 3))))
                all-slots (vec (for [n active-site-a
                                     d (range 1 (inc drives))]
                                 [n d]))
                buckets (vec (or (seq (:silent-bitrot-buckets test))
                                 [(:bucket test "jepsen")]))
                slots-for-bkt (fn [bkt]
                                (into #{}
                                      (comp (filter #(and (= bkt (:bucket %))
                                                          (not (:healed-for-cap? %))))
                                            (map (fn [r] [(:node r) (:drive-idx r)])))
                                      @records))
                eligible-bkts (vec (filter #(< (count (slots-for-bkt %)) max-corrupt) buckets))]
            (if (or (empty? all-slots) (empty? eligible-bkts))
              (let [bkt (first buckets)
                    res {:bucket bkt
                         :skipped? true
                         :reason :parity-cap-reached
                         :corrupted-drives (count (slots-for-bkt bkt))
                         :max-corrupt-drives max-corrupt
                         :injected? false
                         :manual-heal-called? false}]
                (info "Silent bitrot injection skipped at parity cap" res)
                (assoc op :value res))
              (let [bucket (rand-nth eligible-bkts)
                    used (slots-for-bkt bucket)
                    candidates (vec (remove used all-slots))
                    [node idx] (rand-nth (if (seq candidates) candidates all-slots))
                    result (inject-silent-bitrot-on-node! test node idx bucket)]
                (when (:injected? result)
                  (swap! records conj (assoc result :healed-for-cap? false))
                  (when-let [a (:silent-bitrot-atom test)]
                    (swap! a conj result)))
                (info "Silent bitrot injection result (no manual heal)" (dissoc result :mutated-files))
                (assoc op :value result))))

          :check-silent-bitrot
          (let [entries @records
                evaluated (mapv (fn [{:keys [node drive-idx bucket mutated-files] :as entry}]
                                  (let [current (try
                                                  (snapshot-drive-files! test node drive-idx bucket)
                                                  (catch Throwable _ {}))
                                        healed (count (filter (fn [[p {:keys [before after]}]]
                                                                (on-disk-file-healed? p before after (get current p)))
                                                              mutated-files))
                                        total (count mutated-files)
                                        confirmed-healed? (and (pos? total) (= total healed))]
                                    {:entry (assoc entry :healed-for-cap? confirmed-healed?)
                                     :check {:node node
                                             :drive-idx drive-idx
                                             :bucket bucket
                                             :total-mutated total
                                             :autonomously-healed healed
                                             :all-healed? (= total healed)}}))
                                entries)
                checks (mapv :check evaluated)]
            (reset! records (mapv :entry evaluated))
            (info "Silent bitrot autonomous scan status" checks)
            (assoc op :value {:injections (count entries)
                              :checks checks
                              :manual-heal-called? false}))))

      (teardown! [_ _test]))))

(defn silent-bitrot-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :silent-bitrot)
    {:nemesis (silent-bitrot-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :inject-silent-bitrot}
                             {:type :info :f :check-silent-bitrot}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :check-silent-bitrot})
     :perf #{{:name "silent-bitrot"
              :start #{:inject-silent-bitrot}
              :stop #{:check-silent-bitrot}
              :color "#9F1239"}}}))

;; ---------------------------------------------------------------------------
;; 4. Bounded Disk-Full (`:disk-full` / ENOSPC) Nemesis
;; ---------------------------------------------------------------------------

(defn- clear-balloons!
  [test balloons]
  (let [targets @balloons]
    (doseq [[node path :as target] targets]
      (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :rm :-f path))))
      (swap! balloons disj target))
    (vec targets)))

(defn disk-full-fault-nemesis
  "Exhausts free space on a single dedicated drive mount (or up to `--enospc-max-mb`)
  with a removable balloon file to exercise RustFS `DiskError::DiskFull` and
  ENOSPC `DeleteObject` recovery (`#9461`), then reclaims space cleanly."
  []
  (let [balloons (atom #{})]
    (reify
      nemesis/Reflection
      (fs [_] #{:fill-disk :clear-disk-full})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :fill-disk
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)
                balloon (str dir "/" enospc-balloon-name)
                max-mb (long (:enospc-max-mb test 6144))
                ;; Safety: only fill to true ENOSPC when the drive is a dedicated
                ;; mount (st_dev != '/') or its free space is <= max-mb so we never
                ;; exhaust a shared host root filesystem.
                script (str "set -e; "
                            "root_dev=$(stat -c '%d' /); "
                            "dir_dev=$(stat -c '%d' \"" dir "\"); "
                            "avail_kb=$(df -Pk \"" dir "\" | awk 'NR==2 {print $4}'); "
                            "max_kb=" (* max-mb 1024) "; "
                            "if [ \"$dir_dev\" = \"$root_dev\" ] && [ \"$avail_kb\" -gt \"$max_kb\" ]; then "
                            "  echo \"skipped-shared-root $avail_kb\"; exit 0; "
                            "fi; "
                            "fill_kb=$avail_kb; "
                            "if [ \"$fill_kb\" -gt \"$max_kb\" ]; then fill_kb=$max_kb; fi; "
                            "(fallocate -l $((fill_kb * 1024)) \"" balloon "\" 2>/dev/null "
                            " || dd if=/dev/zero of=\"" balloon "\" bs=1M count=$(( (fill_kb / 1024) + 2 )) status=none 2>/dev/null "
                            " || true); "
                            "echo \"filled $fill_kb\"")]
            (swap! balloons conj [node balloon])
            (let [res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
                  out (str/trim (str (get res node "")))]
              (info "Disk-full fault result" node dir out)
              (assoc op :value {:node node :dir dir :balloon balloon :status out})))

          :clear-disk-full
          (let [cleared (clear-balloons! test balloons)]
            (info "Cleared disk-full balloons" cleared)
            (assoc op :value cleared))))

      (teardown! [_ test]
        (clear-balloons! test balloons)))))

(defn disk-full-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :disk-full)
    {:nemesis (disk-full-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :fill-disk}
                             {:type :info :f :clear-disk-full}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :clear-disk-full})
     :perf #{{:name "disk-full"
              :start #{:fill-disk}
              :stop #{:clear-disk-full}
              :color "#7C3AED"}}}))

;; ---------------------------------------------------------------------------
;; 5. Simultaneous Full-Cluster Crash / Power-Loss Nemesis (`:crash-all`)
;; ---------------------------------------------------------------------------

(defn- probe-restarted-node!
  [test node http started-at]
  (let [endpoint (topo/endpoint-url node (:s3-port test 9000) test)
        client (s3/make-client (merge (select-keys test [:access-key :secret-key :tls-ca-cert :ca-cert-pem :trust-system-cas?])
                                      {:endpoint endpoint
                                       :timeout-ms 2000}))
        budget-ms (* 1000 (:ready-timeout-sec test 60))
        elapsed-ms #(quot (- (System/nanoTime) started-at) 1000000)]
    (try
      (loop [status nil]
        (let [remaining-ms (- budget-ms (elapsed-ms))]
          (if (pos? remaining-ms)
            (let [status (try
                           (:status (admin/admin-request! {:http http :endpoint endpoint
                                                           :path "/health/ready"
                                                           :timeout-ms (min remaining-ms 2000)}))
                           (catch IOException _ :unreachable))]
              (if (= 200 status)
                (let [sample {:ready-ms (elapsed-ms)}]
                  ;; Use a fresh path-style SDK client with retries disabled, and retain
                  ;; the first signed LIST outcome even if subsequent workload traffic succeeds.
                  (try
                    (s3/list-objects! client (:bucket test) :prefix "h2-stream-")
                    (assoc sample :list :ok)
                    (catch Exception e
                      (assoc sample :list :failed
                             :error (select-keys (s3/classify-exception e) [:class :status :code])))))
                (do
                  (Thread/sleep (max 0 (min 250 (- budget-ms (elapsed-ms)))))
                  (recur status))))
            {:ready-status status :timed-out? true})))
      (finally (s3/close-client! client)))))

(defn crash-all-nemesis
  "Simultaneously SIGKILLs every active RustFS node in parallel to simulate total
  datacenter power loss, then restarts all active nodes to test fsync durability
  barriers, atomic `xl.meta` recovery, and post-reboot distributed lock recovery."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:crash-all :restart-all})

    nemesis/Nemesis
    (setup! [this _test] this)

    (invoke! [_ test op]
      (let [nodes (target-active-nodes test)]
        (case (:f op)
          :crash-all
          (let [res (c/on-nodes test nodes (fn [t n] (db/kill! (:db t) t n)))]
            (info "Simultaneously killed all active nodes" nodes)
            (assoc op :value res))

          :restart-all
          (let [res (c/on-nodes test nodes (fn [t n] (db/start! (:db t) t n)))
                restarted (assoc op :value res)]
            (info "Restarted all active nodes after power loss" nodes)
            (if (and (= :slow-lock-rpc-h2-chaos (:workload test))
                     ;; Client-facing network faults can mask the readiness response.
                     (= #{:crash-all} (set (:faults test)))
                     (every? #{:started} (vals res)))
              (let [started-at (System/nanoTime)
                  http (admin/make-http-client-for-test test 2000)]
                (try
                  (assoc restarted :node-readiness
                         (c/on-nodes test nodes (fn [t n] (probe-restarted-node! t n http started-at))))
                  (finally (admin/close-http-client! http))))
              restarted)))))

    (teardown! [_ test]
      (try
        (let [nodes (target-active-nodes test)]
          (c/on-nodes test nodes (fn [t n] (db/start! (:db t) t n))))
        (catch Throwable e
          (warn e "Best-effort restart during crash-all teardown failed"))))))

(defn crash-all-package
  [{:keys [faults interval]}]
  (when (contains? faults :crash-all)
    {:nemesis (crash-all-nemesis)
     :generator (->> (cycle [{:type :info :f :crash-all}
                             {:type :info :f :restart-all}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restart-all})
     :perf #{{:name "crash-all"
              :start #{:crash-all}
              :stop #{:restart-all}
              :color "#991B1B"}}}))

;; ---------------------------------------------------------------------------
;; 6. Asymmetric One-Way & Non-Transitive Bridge Partition (`:asymmetric-partition`)
;; ---------------------------------------------------------------------------

(defn- clear-asymmetric-rules!
  [test touched-nodes]
  (let [nodes (vec @touched-nodes)]
    (when (seq nodes)
      (c/on-nodes test nodes
                  (fn [_ _]
                    (c/su
                     (c/exec :bash :-c
                             (str "iptables -D INPUT -j " asym-chain " 2>/dev/null || true; "
                                  "iptables -F " asym-chain " 2>/dev/null || true; "
                                  "iptables -X " asym-chain " 2>/dev/null || true")))))
      (reset! touched-nodes #{}))
    nodes))

(defn asymmetric-partition-plan
  "Compute an asymmetric iptables drop plan over `nodes`:
    - `:one-way`: drop traffic from `src` -> `dst` on `port` only (`dst` -> `src` stays open)
    - `:bridge`:  cut `first` <-> `last` on `port` while intermediate bridge node(s) talk to both."
  [nodes mode port]
  (let [ns (vec nodes)]
    (when (>= (count ns) 2)
      (case mode
        :one-way
        {:mode :one-way
         :drops [{:on (second ns) :from (first ns) :port port}]}

        :bridge
        (if (>= (count ns) 3)
          {:mode :bridge
           :bridge (second ns)
           :drops [{:on (first ns) :from (last ns) :port port}
                   {:on (last ns) :from (first ns) :port port}]}
          {:mode :one-way
           :drops [{:on (second ns) :from (first ns) :port port}]})))))

(defn asymmetric-partition-nemesis
  "Injects one-way TCP drops and non-transitive bridge partitions on the RustFS
  S3/RPC port using a dedicated `JEPSEN_ASYM` iptables chain (never touching SSH)."
  []
  (let [touched (atom #{})
        toggle (atom 0)]
    (reify
      nemesis/Reflection
      (fs [_] #{:start-asymmetric-partition :stop-asymmetric-partition})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :start-asymmetric-partition
          (let [nodes (shuffle (target-active-nodes test))
                mode (if (even? (swap! toggle inc)) :one-way :bridge)
                port (:s3-port test 9000)
                plan (asymmetric-partition-plan nodes mode port)]
            (clear-asymmetric-rules! test touched)
            (doseq [{:keys [on from]} (:drops plan)]
              (swap! touched conj on)
              (c/on-nodes test [on]
                          (fn [_ _]
                            (c/su
                             (c/exec :bash :-c
                                     (str "iptables -N " asym-chain " 2>/dev/null || true; "
                                          "iptables -C INPUT -j " asym-chain " 2>/dev/null || iptables -I INPUT 1 -j " asym-chain "; "
                                          "iptables -A " asym-chain " -s " (topo/node-name from)
                                          " -p tcp --dport " port " -j DROP"))))))
            (info "Applied asymmetric partition" plan)
            (assoc op :value plan))

          :stop-asymmetric-partition
          (let [healed (clear-asymmetric-rules! test touched)]
            (info "Cleared asymmetric partition on nodes" healed)
            (assoc op :value healed))))

      (teardown! [_ test]
        (clear-asymmetric-rules! test touched)))))

(defn asymmetric-partition-package
  [{:keys [faults interval]}]
  (when (contains? faults :asymmetric-partition)
    {:nemesis (asymmetric-partition-nemesis)
     :generator (->> (cycle [{:type :info :f :start-asymmetric-partition}
                             {:type :info :f :stop-asymmetric-partition}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :stop-asymmetric-partition})
     :perf #{{:name "asym-partition"
              :start #{:start-asymmetric-partition}
              :stop #{:stop-asymmetric-partition}
              :color "#0891B2"}}}))

;; ---------------------------------------------------------------------------
;; 7. HDD Slow-Disk / Gray-Failure Fault (`:slow-disk`)
;; ---------------------------------------------------------------------------

(defn- clear-slow-disks!
  [test active]
  (let [entries @active]
    (doseq [[target info-map] entries]
      (let [[node dir] target
            maj-min (:maj-min info-map)
            script (str "set -e; "
                        (when (and maj-min (not (str/blank? maj-min)))
                          (str "if [ -w \"" slow-disk-cgroup "/io.max\" ]; then "
                               "  echo \"" maj-min " rbps=max wbps=max riops=max wiops=max\" > \"" slow-disk-cgroup "/io.max\" 2>/dev/null || true; "
                               "fi; "))
                        "if [ -f \"" dir "/" slow-disk-pid-name "\" ]; then "
                        "  kill -9 $(cat \"" dir "/" slow-disk-pid-name "\") 2>/dev/null || true; "
                        "  rm -f \"" dir "/" slow-disk-pid-name "\"; "
                        "fi; "
                        "rm -f \"" dir "/" slow-disk-load-name "\"")]
        (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script)))))
      (swap! active dissoc target))
    (vec (keys entries))))

(defn slow-disk-fault-nemesis
  "Simulates a degraded/sub-healthy HDD (gray failure) on a single drive without
  taking the drive offline:
    1. Prefers Linux cgroup v2 `io.max` throttling on the drive's block device
       (`MAJ:MIN`) so ONLY the targeted drive drops to HDD throughput/IOPS while
       sibling drives on the same node stay at full speed.
    2. Falls back cleanly to bounded direct-I/O + fsync queue saturation inside
       the target drive directory when cgroup v2 `io` controller is unavailable."
  []
  (let [active (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:slow-disk :restore-slow-disk})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :slow-disk
          (let [node (rand-nth (target-active-nodes test))
                drives (:drives-per-node (get topo/topologies (:topology test)))
                idx (inc (rand-int drives))
                dir (topo/data-dir idx)
                mbps (max 1 (long (:slow-disk-mbps test 4)))
                iops (max 5 (long (:slow-disk-iops test 40)))
                rbps (* mbps 1024 1024)
                wbps (max 1048576 (quot rbps 2))
                wiops (max 5 (quot iops 2))
                script (str "set -e; "
                            "src=$(findmnt -no SOURCE --target \"" dir "\" 2>/dev/null || true); "
                            "mm=$( [ -n \"$src\" ] && lsblk -no MAJ:MIN \"$src\" 2>/dev/null | head -n 1 || true ); "
                            "if [ -n \"$mm\" ] && [ -f /sys/fs/cgroup/cgroup.controllers ] && grep -qw io /sys/fs/cgroup/cgroup.controllers; then "
                            "  echo '+io' > /sys/fs/cgroup/cgroup.subtree_control 2>/dev/null || true; "
                            "  mkdir -p \"" slow-disk-cgroup "\" 2>/dev/null || true; "
                            "  if [ -w \"" slow-disk-cgroup "/io.max\" ] && [ -f \"" rdb/pid-file "\" ]; then "
                            "    pid=$(cat \"" rdb/pid-file "\" 2>/dev/null || true); "
                            "    [ -n \"$pid\" ] && echo \"$pid\" > \"" slow-disk-cgroup "/cgroup.procs\" 2>/dev/null && "
                            "    grep -qx \"$pid\" \"" slow-disk-cgroup "/cgroup.procs\" && "
                            "    echo \"$mm rbps=" rbps " wbps=" wbps " riops=" iops " wiops=" wiops "\" > \"" slow-disk-cgroup "/io.max\" 2>/dev/null && "
                            "      { echo \"cgroup-v2 $mm\"; exit 0; }; "
                            "  fi; "
                            "fi; "
                            ;; Fallback: bounded direct-IO + fsync loop saturating only this drive
                            "dd if=/dev/zero of=\"" dir "/" slow-disk-load-name "\" bs=64k count=64 conv=fdatasync status=none; "
                            "nohup bash -c 'while true; do dd if=/dev/zero of=\"" dir "/" slow-disk-load-name "\" bs=64k count=64 conv=fdatasync status=none 2>/dev/null || sleep 0.2; done' >/dev/null 2>&1 & "
                            "echo $! > \"" dir "/" slow-disk-pid-name "\"; "
                            "kill -0 $!; echo \"io-stress none\"")
                res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
                raw (str/trim (str (get res node)))
                [mode mm] (str/split raw #"\s+" 2)
                maj-min (when (and mm (not= "none" mm)) mm)
                rec {:node node :dir dir :mode mode :maj-min maj-min
                     :rbps rbps :wbps wbps :riops iops :wiops wiops}]
            (swap! active assoc [node dir] rec)
            (info "Injected HDD slow-disk gray failure" rec)
            (assoc op :value rec))

          :restore-slow-disk
          (let [restored (clear-slow-disks! test active)]
            (info "Restored slow-disk drives" restored)
            (assoc op :value restored))))

      (teardown! [_ test]
        (clear-slow-disks! test active)))))

(defn slow-disk-fault-package
  [{:keys [faults interval]}]
  (when (contains? faults :slow-disk)
    {:nemesis (slow-disk-fault-nemesis)
     :generator (->> (cycle [{:type :info :f :slow-disk}
                             {:type :info :f :restore-slow-disk}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-slow-disk})
     :perf #{{:name "slow-disk"
              :start #{:slow-disk}
              :stop #{:restore-slow-disk}
              :color "#EA580C"}}}))

;; ---------------------------------------------------------------------------
;; 8. Dual-Site WAN Partition & WAN Clog Nemeses (`:site-wan-partition`, `:site-wan-clog`)
;; ---------------------------------------------------------------------------

(defn site-wan-partition-plan
  "Compute a cross-site iptables DROP plan isolating Site A from Site B on the
  RustFS S3/RPC port (never blocking intra-site traffic or SSH). Returns `nil`
  when `test` does not have both Site A and Site B nodes."
  [test]
  (let [site-a (topo/site-a-nodes test)
        site-b (topo/site-b-nodes test)
        port (:s3-port test 9000)]
    (when (and (seq site-a) (seq site-b))
      {:site-a site-a
       :site-b site-b
       :port port
       :drops (vec (concat (for [a site-a b site-b] {:on a :from b :port port})
                           (for [b site-b a site-a] {:on b :from a :port port})))})))

(defn- clear-site-wan-partition!
  [test touched]
  (let [nodes (vec @touched)]
    (when (seq nodes)
      (c/on-nodes test nodes
                  (fn [_ _]
                    (c/su
                     (c/exec :bash :-c
                             (str "iptables -D INPUT -j " site-wan-chain " 2>/dev/null || true; "
                                  "iptables -F " site-wan-chain " 2>/dev/null || true; "
                                  "iptables -X " site-wan-chain " 2>/dev/null || true; "
                                  "iptables -D OUTPUT -j " site-wan-out-chain " 2>/dev/null || true; "
                                  "iptables -F " site-wan-out-chain " 2>/dev/null || true; "
                                  "iptables -X " site-wan-out-chain " 2>/dev/null || true")))))
      (reset! touched #{}))
    nodes))

(defn site-wan-partition-nemesis
  "Partitions Site A from Site B on `:dual-3x2` symmetrically across both
  `--dport` and `--sport` on dedicated `INPUT` (`JEPSEN_SITE_WAN`) and `OUTPUT`
  (`JEPSEN_WAN_OUT`) chains (severing both new connections and ephemeral-port
  return traffic while leaving intra-site quorum and SSH intact), then heals so
  Scanner-driven site & bucket replication backfill can converge."
  []
  (let [touched (atom #{})]
    (reify
      nemesis/Reflection
      (fs [_] #{:start-site-wan-partition :stop-site-wan-partition})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :start-site-wan-partition
          (if-let [plan (site-wan-partition-plan test)]
            (do
              (clear-site-wan-partition! test touched)
              (let [by-node (group-by :on (:drops plan))]
                (doseq [[on drops] by-node]
                  (swap! touched conj on)
                  (let [rules (str/join "; "
                                        (mapcat (fn [{:keys [from port]}]
                                                  (let [peer (topo/node-name from)]
                                                    [(str "iptables -A " site-wan-chain
                                                          " -s " peer " -p tcp --dport " port " -j DROP")
                                                     (str "iptables -A " site-wan-chain
                                                          " -s " peer " -p tcp --sport " port " -j DROP")
                                                     (str "iptables -A " site-wan-out-chain
                                                          " -d " peer " -p tcp --dport " port " -j DROP")
                                                     (str "iptables -A " site-wan-out-chain
                                                          " -d " peer " -p tcp --sport " port " -j DROP")]))
                                                drops))]
                    (c/on-nodes test [on]
                                (fn [_ _]
                                  (c/su
                                   (c/exec :bash :-c
                                           (str "iptables -N " site-wan-chain " 2>/dev/null || true; "
                                                "iptables -C INPUT -j " site-wan-chain " 2>/dev/null || iptables -I INPUT 1 -j " site-wan-chain "; "
                                                "iptables -N " site-wan-out-chain " 2>/dev/null || true; "
                                                "iptables -C OUTPUT -j " site-wan-out-chain " 2>/dev/null || iptables -I OUTPUT 1 -j " site-wan-out-chain "; "
                                                rules))))))))
              (info "Applied cross-site WAN partition between" (:site-a plan) "and" (:site-b plan))
              (assoc op :value plan))
            (assoc op :value {:skipped? true :reason :not-dual-site}))

          :stop-site-wan-partition
          (let [healed (clear-site-wan-partition! test touched)]
            (info "Healed cross-site WAN partition on nodes" healed)
            (assoc op :value healed))))

      (teardown! [_ test]
        (clear-site-wan-partition! test touched)))))

(defn site-wan-partition-package
  [{:keys [faults interval]}]
  (when (contains? faults :site-wan-partition)
    {:nemesis (site-wan-partition-nemesis)
     :generator (->> (cycle [{:type :info :f :start-site-wan-partition}
                             {:type :info :f :stop-site-wan-partition}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :stop-site-wan-partition})
     :perf #{{:name "site-wan-partition"
              :start #{:start-site-wan-partition}
              :stop #{:stop-site-wan-partition}
              :color "#0284C7"}}}))

(defn- clear-site-wan-clog!
  [test touched]
  (let [nodes (vec @touched)]
    (when (seq nodes)
      (c/on-nodes test nodes
                  (fn [_ _]
                    (c/su
                     (c/exec :bash :-c
                             (str "dev=$(ip route show default 2>/dev/null | awk '{print $5; exit}'); "
                                  "dev=${dev:-eth0}; "
                                  "tc filter del dev \"$dev\" parent 77:0 prio 49152 2>/dev/null || true; "
                                  "tc qdisc del dev \"$dev\" parent 77:3 handle 773: 2>/dev/null || true; "
                                  "if tc qdisc show dev \"$dev\" 2>/dev/null | grep -q 'qdisc prio 77:'; then "
                                  "  tc qdisc del dev \"$dev\" root handle 77: 2>/dev/null || true; "
                                  "fi")))))
      (reset! touched #{}))
    nodes))

(defn site-wan-clog-nemesis
  "Injects WAN `tc netem` latency, jitter, and packet loss between Site A and
  Site B on `:dual-3x2` using dedicated prio/netem handles (`77:` / `773:` /
  `prio 49152`), verifying u32 filter installation and cleaning up only its own
  qdisc without clobbering unrelated traffic-control rules."
  []
  (let [touched (atom #{})]
    (reify
      nemesis/Reflection
      (fs [_] #{:start-site-wan-clog :stop-site-wan-clog})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :start-site-wan-clog
          (let [site-a (topo/site-a-nodes test)
                site-b (topo/site-b-nodes test)
                delay-ms (max 1 (long (:wan-delay-ms test 150)))
                jitter-ms (max 0 (long (:wan-jitter-ms test 40)))
                loss-pct (max 0 (long (:wan-loss-pct test 10)))]
            (if (and (seq site-a) (seq site-b))
              (do
                (clear-site-wan-clog! test touched)
                (doseq [[site-nodes peer-nodes] [[site-a site-b] [site-b site-a]]
                        node site-nodes]
                  (swap! touched conj node)
                  (let [peers-str (str/join " " (map topo/node-name peer-nodes))
                        expected-filters (count peer-nodes)
                        script (str "set -e; "
                                    "dev=$(ip route show default 2>/dev/null | awk '{print $5; exit}'); "
                                    "dev=${dev:-eth0}; "
                                    "if tc qdisc show dev \"$dev\" 2>/dev/null | grep -q 'qdisc prio 77:'; then "
                                    "  tc qdisc del dev \"$dev\" root handle 77:; "
                                    "fi; "
                                    "existing_root=$(tc qdisc show dev \"$dev\" 2>/dev/null | awk '$3 == \"root\" && $2 != \"0:\" && $2 != \"77:\" {print $1 \" \" $2; exit}'); "
                                    "if [ -n \"$existing_root\" ]; then "
                                    "  echo \"Refusing to clobber unrelated root qdisc ($existing_root) on $dev\" >&2; exit 1; "
                                    "fi; "
                                    "tc qdisc replace dev \"$dev\" root handle 77: prio; "
                                    "tc qdisc replace dev \"$dev\" parent 77:3 handle 773: netem delay "
                                    delay-ms "ms " jitter-ms "ms loss " loss-pct "%; "
                                    "added=0; "
                                    "for peer in " peers-str "; do "
                                    "  ip=$(getent ahostsv4 \"$peer\" 2>/dev/null | awk '{print $1; exit}'); "
                                    "  if [ -z \"$ip\" ]; then "
                                    "    ip=$(getent hosts \"$peer\" 2>/dev/null | awk '{print $1; exit}'); "
                                    "  fi; "
                                    "  if [ -z \"$ip\" ]; then "
                                    "    echo \"Failed to resolve IPv4 address for WAN peer $peer\" >&2; exit 1; "
                                    "  fi; "
                                    "  tc filter add dev \"$dev\" protocol ip parent 77:0 prio 49152 u32 match ip dst \"$ip/32\" flowid 77:3; "
                                    "  added=$((added + 1)); "
                                    "done; "
                                    "installed=$(tc filter show dev \"$dev\" parent 77:0 prio 49152 | grep -c 'flowid 77:3' || true); "
                                    "if [ \"$installed\" -lt " expected-filters " ]; then "
                                    "  echo \"Expected " expected-filters " WAN u32 filters on $dev, found $installed\" >&2; exit 1; "
                                    "fi")]
                    (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))))
                (let [val {:site-a site-a :site-b site-b
                           :delay-ms delay-ms :jitter-ms jitter-ms :loss-pct loss-pct}]
                  (info "Applied cross-site WAN netem clog" val)
                  (assoc op :value val)))
              (assoc op :value {:skipped? true :reason :not-dual-site})))

          :stop-site-wan-clog
          (let [healed (clear-site-wan-clog! test touched)]
            (info "Cleared cross-site WAN netem clog on nodes" healed)
            (assoc op :value healed))))

      (teardown! [_ test]
        (clear-site-wan-clog! test touched)))))

(defn site-wan-clog-package
  [{:keys [faults interval]}]
  (when (contains? faults :site-wan-clog)
    {:nemesis (site-wan-clog-nemesis)
     :generator (->> (cycle [{:type :info :f :start-site-wan-clog}
                             {:type :info :f :stop-site-wan-clog}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :stop-site-wan-clog})
     :perf #{{:name "site-wan-clog"
              :start #{:start-site-wan-clog}
              :stop #{:stop-site-wan-clog}
              :color "#0369A1"}}}))

;; ---------------------------------------------------------------------------
;; 9. Compliance Clock-Jump Attack Nemesis (`:clock-jump`, Independent VMs Only)
;; ---------------------------------------------------------------------------

(defn- restore-clock-jumps!
  [test jumped]
  (let [entries @jumped]
    (doseq [[node days] entries]
      (c/on-nodes test [node]
                  (fn [_ _]
                    (c/su
                     (c/exec :bash :-c
                             (str "date -s \"-" days " days\" >/dev/null 2>&1 || true; "
                                  "(command -v chronyc >/dev/null && chronyc -a makestep >/dev/null 2>&1) || true")))))
      (swap! jumped dissoc node))
    (vec (keys entries))))

(defn clock-jump-nemesis
  "Jumps independent VM wall clocks forward by `--clock-jump-days` (default 45
  days, exceeding 30-day WORM COMPLIANCE retention and ILM expiry windows) and
  restores them afterward. Only records a node in `jumped` AFTER `date -s`
  succeeds so failed forward jumps never shift a clock backward during restore.
  Respects `(:clock-jump-scope test :single)`:
    - `:single`  -> jump one random active node
    - `:cluster` -> jump all active nodes together for synchronized ILM expiry testing."
  []
  (let [jumped (atom {})]
    (reify
      nemesis/Reflection
      (fs [_] #{:jump-clock :restore-clock-jump})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :jump-clock
          (let [scope (keyword (or (:clock-jump-scope test) :single))
                days (max 1 (long (:clock-jump-days test 45)))]
            (if (= :cluster scope)
              (let [nodes (target-active-nodes test)]
                (doseq [node nodes]
                  (when-not (contains? @jumped node)
                    (c/on-nodes test [node]
                                (fn [_ _]
                                  (c/su (c/exec :date :-s (str "+" days " days")))))
                    (swap! jumped assoc node days)))
                (info "Jumped wall clock forward across cluster" nodes "by +" days "days")
                (assoc op :value {:scope :cluster :nodes nodes :days days}))
              (let [node (rand-nth (target-active-nodes test))]
                (when-not (contains? @jumped node)
                  (c/on-nodes test [node]
                              (fn [_ _]
                                (c/su (c/exec :date :-s (str "+" days " days")))))
                  (swap! jumped assoc node days))
                (info "Jumped wall clock forward on" node "by +" days "days")
                (assoc op :value {:node node :days days}))))

          :restore-clock-jump
          (let [restored (restore-clock-jumps! test jumped)]
            (info "Restored jumped clocks on" restored)
            (assoc op :value restored))))

      (teardown! [_ test]
        (restore-clock-jumps! test jumped)))))

(defn clock-jump-package
  [{:keys [faults interval]}]
  (when (contains? faults :clock-jump)
    {:nemesis (clock-jump-nemesis)
     :generator (->> (cycle [{:type :info :f :jump-clock}
                             {:type :info :f :restore-clock-jump}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-clock-jump})
     :perf #{{:name "clock-jump"
              :start #{:jump-clock}
              :stop #{:restore-clock-jump}
              :color "#BE185D"}}}))

;; ---------------------------------------------------------------------------
;; 10. Rolling Upgrade & Rollback Nemesis (`:rolling-upgrade`)
;; ---------------------------------------------------------------------------

(defn swap-node-binary!
  "Stop `node`, swap `/usr/local/bin/rustfs` to `:new` (`--local-binary` or
  installed release) or `:old` (`--upgrade-from-binary`), start `node`, and
  wait for S3 readiness. When `--upgrade-from-binary` is omitted, executes a
  clean single-node rolling restart so generic fault runs never crash."
  [test node target-version staged-atom]
  (let [upgrade-from (:upgrade-from-binary test)
        local-bin (:local-binary test)
        two-bin? (boolean (and (string? upgrade-from) (not (str/blank? upgrade-from))))]
    (let [sha-holder (atom nil)
          log-start (atom nil)
          capture? (and (= :express-rolling (:workload test)) (= :old target-version) two-bin?)]
      (c/on-nodes
       test [node]
       (fn [t n]
         (c/su
          (when two-bin?
            (when-not (contains? @staged-atom n)
              (if (and (string? local-bin) (not (str/blank? local-bin)))
                (do
                  (c/upload local-bin upgrade-new-binary-path)
                  (c/exec :chmod :+x upgrade-new-binary-path))
                (c/exec :install :-m "0755" rdb/binary-path upgrade-new-binary-path))
              (c/upload upgrade-from upgrade-old-binary-path)
              (c/exec :chmod :+x upgrade-old-binary-path)
              (swap! staged-atom conj n)))
          (rdb/stop-node! t n)
          (when two-bin?
            (let [src-bin (if (= target-version :old)
                            upgrade-old-binary-path
                            upgrade-new-binary-path)]
              (c/exec :install :-m "0755" src-bin rdb/binary-path)))
          (let [raw (str/trim (str (try (c/exec :sha256sum rdb/binary-path) (catch Throwable _ ""))))
                sha (first (str/split raw #"\s+"))]
            (when (seq sha)
              (reset! sha-holder sha)))
          (when capture?
            (reset! log-start (parse-long (str/trim (c/exec :stat :-c "%s" rdb/log-file)))))
          (rdb/start-node! t n))
         (try
           (rdb/wait-ready! t n)
           (catch Exception e
             ;; Only this branch proves the old binary was installed and
             ;; launched. Never infer a format refusal from a failed upload.
             (if (and capture? @log-start (seq @sha-holder))
               (throw (ex-info "Old node did not become ready"
                               {:swap-stage :readiness :binary-sha256 @sha-holder
                                :log-start @log-start} e))
               (throw e))))))
      (when-let [historical (:historical-admin-nodes test)]
        (swap! historical (if (and two-bin? (= target-version :old)) conj disj) (topo/node-name node)))
      {:node node
       :target-version target-version
       :two-binary? two-bin?
       :swapped? two-bin?
       :restarted? true
       :binary-sha256 @sha-holder})))

(defn rolling-upgrade-nemesis
  "Performs 1-by-1 rolling upgrades (`--upgrade-from-binary` -> `--local-binary`)
  and rolling rollbacks (`--local-binary` -> `--upgrade-from-binary`), waiting
  for node readiness after each step."
  []
  (let [versions (atom {})
        staged (atom #{})
        cursor (atom -1)]
    (reify
      nemesis/Reflection
      (fs [_] #{:upgrade-node :rollback-node :restore-rolling-upgrade})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (let [active (target-active-nodes test)]
          (case (:f op)
            :upgrade-node
            (if (empty? active)
              (assoc op :value {:skipped? true :reason :no-active-nodes})
              (let [target (or (first (filter #(not= :new (get @versions %)) active))
                               (nth active (mod (swap! cursor inc) (count active))))
                    res (swap-node-binary! test target :new staged)]
                (swap! versions assoc target :new)
                (info "Rolling upgrade step completed" target res)
                (assoc op :value (assoc res :direction :upgrade :versions @versions))))

            :rollback-node
            (if (empty? active)
              (assoc op :value {:skipped? true :reason :no-active-nodes})
              (let [target (or (first (filter #(= :new (get @versions %)) (reverse active)))
                               (first (filter #(not= :old (get @versions %)) (reverse active)))
                               (nth active (mod (swap! cursor inc) (count active))))
                    res (swap-node-binary! test target :old staged)]
                (swap! versions assoc target :old)
                (info "Rolling rollback step completed" target res)
                (assoc op :value (assoc res :direction :rollback :versions @versions))))

            :restore-rolling-upgrade
            (let [to-restore (vec (filter #(= :old (get @versions %)) active))]
              (doseq [n to-restore]
                (swap-node-binary! test n :new staged)
                (swap! versions assoc n :new))
              (info "Restored rolling-upgrade nodes to target binary" to-restore)
              (assoc op :value {:restored to-restore :versions @versions})))))

      (teardown! [_ test]
        (try
          (let [active (target-active-nodes test)
                to-restore (vec (filter #(= :old (get @versions %)) active))]
            (doseq [n to-restore]
              (swap-node-binary! test n :new staged)
              (swap! versions assoc n :new)))
          (catch Throwable e
            (warn e "Best-effort restore during rolling-upgrade teardown failed")))))))

(defn rolling-upgrade-package
  [{:keys [faults interval nodes]}]
  (when (contains? faults :rolling-upgrade)
    (let [n (max 1 (count (or nodes [1 2 3 4])))
          cycle-ops (concat (repeat n {:type :info :f :upgrade-node})
                            (repeat n {:type :info :f :rollback-node}))]
      {:nemesis (rolling-upgrade-nemesis)
       :generator (->> (cycle cycle-ops)
                       (gen/stagger interval))
       :final-generator (gen/once {:type :info :f :restore-rolling-upgrade})
       :perf #{{:name "rolling-upgrade"
                :start #{:upgrade-node :rollback-node}
                :stop #{:restore-rolling-upgrade}
                :color "#2563EB"}}})))

;; ---------------------------------------------------------------------------
;; 11. Equal-Length Donor Shard Substitution Nemesis (`:donor-shard-swap`)
;; ---------------------------------------------------------------------------

(defn inject-donor-shard-swap!
  "Locate a non-inline target object's `part.1` on `drive-idx` of `node` and
  overwrite it with an equal-length intact `part.1` from a pre-seeded donor
  object at the same coding index, backing up the original shard outside the
  bucket directory for clean teardown/restore."
  [test node drive-idx bucket target-prefix donor-prefix backups-atom]
  (let [dir (str (topo/data-dir drive-idx) "/" bucket)
        ts (System/currentTimeMillis)
        backup-file (str donor-backup-dir "/" (topo/node-name node) "-d" drive-idx "-" ts ".part1")
        script (str "set -e; "
                    "if [ ! -d \"" dir "\" ]; then echo 'SKIPPED|missing-bucket-dir'; exit 0; fi; "
                    "target=$(find \"" dir "\" -type f -name 'part.1' -path '*/" target-prefix "*' 2>/dev/null | sort | head -n 1); "
                    "if [ -z \"$target\" ]; then echo 'SKIPPED|no-target-part1'; exit 0; fi; "
                    "tsz=$(stat -c '%s' \"$target\"); "
                    "donor=''; "
                    "for cand in $(find \"" dir "\" -type f -name 'part.1' -path '*/" donor-prefix "*' 2>/dev/null | sort); do "
                    "  if [ \"$cand\" != \"$target\" ] && [ \"$(stat -c '%s' \"$cand\")\" = \"$tsz\" ]; then "
                    "    donor=\"$cand\"; break; "
                    "  fi; "
                    "done; "
                    "if [ -z \"$donor\" ]; then echo 'SKIPPED|no-equal-length-donor-part1'; exit 0; fi; "
                    "tsha=$(sha256sum \"$target\" 2>/dev/null | awk '{print $1}'); "
                    "dsha=$(sha256sum \"$donor\" 2>/dev/null | awk '{print $1}'); "
                    "if [ -z \"$tsha\" ] || [ -z \"$dsha\" ] || [ \"$tsha\" = \"$dsha\" ]; then echo 'SKIPPED|unproven-substitution'; exit 0; fi; "
                    "mkdir -p \"" donor-backup-dir "\"; "
                    "cp -f \"$target\" \"" backup-file "\"; "
                    "if ! cat \"$donor\" > \"$target\" || ! cmp -s \"$donor\" \"$target\"; then "
                    "cat \"" backup-file "\" > \"$target\"; echo 'SKIPPED|swap-write-failed'; exit 0; fi; "
                    "echo \"SWAPPED|$target|$donor|" backup-file "|$tsz|$tsha|$dsha\"")
        res (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
        raw (str/trim (str (get res node "SKIPPED|no-output")))
        parts (str/split raw #"\|")]
    (if (= "SWAPPED" (first parts))
      (let [[_ target-part donor-part backup-path sz-str target-sha donor-sha] parts
            entry (cond-> {:node node
                           :drive-idx drive-idx
                           :bucket bucket
                           :target-part target-part
                           :donor-part donor-part
                           :backup-part backup-path
                           :size (try (Long/parseLong sz-str) (catch Throwable _ 0))
                           :swapped? true}
                    (not (str/blank? target-sha)) (assoc :target-shard-sha256 (str/trim target-sha))
                    (not (str/blank? donor-sha)) (assoc :donor-shard-sha256 (str/trim donor-sha)))]
        (when backups-atom
          (swap! backups-atom conj entry))
        entry)
      {:node node
       :drive-idx drive-idx
       :bucket bucket
       :swapped? false
       :skipped? true
       :reason (or (second parts) "unknown")})))

(defn restore-donor-shards!
  "Restore all backed-up `part.1` shards replaced by `:donor-shard-swap` and
  remove temporary backup files."
  [test backups-atom]
  (let [entries @backups-atom]
    (doseq [{:keys [node target-part backup-part]} (reverse entries)]
      (let [script (str "if [ -f \"" backup-part "\" ]; then "
                        "  if [ -f \"" target-part "\" ]; then cat \"" backup-part "\" > \"" target-part "\"; fi; "
                        "  rm -f \"" backup-part "\"; "
                        "fi")]
        (try
          (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
          (catch Throwable e
            (warn e "Failed restoring donor-swapped shard on" node target-part)))))
    (reset! backups-atom [])
    (mapv #(select-keys % [:node :drive-idx :target-part]) entries)))

(defn donor-shard-swap-nemesis
  "Replaces a non-inline object's `part.1` shard on one drive with an equal-length
  intact `part.1` from a pre-seeded donor object at the same coding index, and
  restores backups cleanly on heal/teardown."
  []
  (let [backups (atom [])]
    (reify
      nemesis/Reflection
      (fs [_] #{:swap-donor-shard :restore-donor-shard})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :swap-donor-shard
          (let [node (or (get-in op [:value :node]) (rand-nth (target-active-nodes test)))
                drives (:drives-per-node (get topo/topologies (:topology test)) 1)
                idx (or (get-in op [:value :drive-idx]) (inc (rand-int drives)))
                bucket (or (get-in op [:value :bucket]) (:bucket test "jepsen"))
                target-prefix (or (get-in op [:value :target-prefix]) (:donor-target-prefix test "target-"))
                donor-prefix (or (get-in op [:value :donor-prefix]) (:donor-source-prefix test "donor-"))
                res (inject-donor-shard-swap! test node idx bucket target-prefix donor-prefix backups)]
            (info "Donor shard swap result" res)
            (assoc op :value res))

          :restore-donor-shard
          (let [restored (restore-donor-shards! test backups)]
            (info "Restored donor-swapped shards" restored)
            (assoc op :value restored))))

      (teardown! [_ test]
        (restore-donor-shards! test backups)))))

(defn donor-shard-swap-package
  [{:keys [faults interval]}]
  (when (contains? faults :donor-shard-swap)
    {:nemesis (donor-shard-swap-nemesis)
     :generator (->> (cycle [{:type :info :f :swap-donor-shard}
                             {:type :info :f :restore-donor-shard}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-donor-shard})
     :perf #{{:name "donor-shard-swap"
              :start #{:swap-donor-shard}
              :stop #{:restore-donor-shard}
              :color "#E11D48"}}}))

;; ---------------------------------------------------------------------------
;; 12. Selective Slow Lock-RPC Peer Nemesis (`:slow-lock-peer`)
;; ---------------------------------------------------------------------------

(defn- clear-slow-lock-peer!
  [test touched]
  (let [nodes (vec @touched)]
    (when (seq nodes)
      (c/on-nodes test nodes
                  (fn [_ _]
                    (c/su
                     (c/exec :bash :-c
                             (str "dev=$(ip route show default 2>/dev/null | awk '{print $5; exit}'); "
                                  "dev=${dev:-eth0}; "
                                  "tc filter del dev \"$dev\" parent 88:0 prio 49153 2>/dev/null || true; "
                                  "tc qdisc del dev \"$dev\" parent 88:3 handle 883: 2>/dev/null || true; "
                                  "if tc qdisc show dev \"$dev\" 2>/dev/null | grep -q 'qdisc prio 88:'; then "
                                  "  tc qdisc del dev \"$dev\" root handle 88: 2>/dev/null || true; "
                                  "fi")))))
      (reset! touched #{}))
    nodes))

(defn slow-lock-peer-nemesis
  "Applies `tc netem delay <ms>ms 500ms` selectively on 1 peer's S3/RPC port
  (default 9000) using dedicated handles (`88:` / `883:` / `prio 49153`) so lock
  RPCs exceed the 3s lock deadline while SSH remains completely unaffected."
  []
  (let [touched (atom #{})]
    (reify
      nemesis/Reflection
      (fs [_] #{:start-slow-lock-peer :stop-slow-lock-peer})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (case (:f op)
          :start-slow-lock-peer
          (let [active (target-active-nodes test)
                node (or (get-in op [:value :node]) (rand-nth active))
                port (long (:s3-port test 9000))
                delay-ms (max 100 (long (:slow-lock-delay-ms test 3500)))
                jitter-ms 500
                script (str "set -e; "
                            "dev=$(ip route show default 2>/dev/null | awk '{print $5; exit}'); "
                            "dev=${dev:-eth0}; "
                            "if tc qdisc show dev \"$dev\" 2>/dev/null | grep -q 'qdisc prio 88:'; then "
                            "  tc qdisc del dev \"$dev\" root handle 88:; "
                            "fi; "
                            "existing_root=$(tc qdisc show dev \"$dev\" 2>/dev/null | awk '$3 == \"root\" && $2 != \"0:\" && $2 != \"88:\" {print $1 \" \" $2; exit}'); "
                            "if [ -n \"$existing_root\" ]; then "
                            "  echo \"Refusing to clobber unrelated root qdisc ($existing_root) on $dev\" >&2; exit 1; "
                            "fi; "
                            "tc qdisc replace dev \"$dev\" root handle 88: prio; "
                            "tc qdisc replace dev \"$dev\" parent 88:3 handle 883: netem delay " delay-ms "ms " jitter-ms "ms; "
                            "tc filter add dev \"$dev\" protocol ip parent 88:0 prio 49153 u32 "
                            "  match ip protocol 6 0xff match ip dport " port " 0xffff flowid 88:3; "
                            "tc filter add dev \"$dev\" protocol ip parent 88:0 prio 49153 u32 "
                            "  match ip protocol 6 0xff match ip sport " port " 0xffff flowid 88:3")]
            (clear-slow-lock-peer! test touched)
            (swap! touched conj node)
            (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :bash :-c script))))
            (let [val {:node node :port port :delay-ms delay-ms :jitter-ms jitter-ms}]
              (info "Applied slow-lock-peer netem delay" val)
              (assoc op :value val)))

          :stop-slow-lock-peer
          (let [healed (clear-slow-lock-peer! test touched)]
            (info "Cleared slow-lock-peer netem delay on nodes" healed)
            (assoc op :value healed))))

      (teardown! [_ test]
        (clear-slow-lock-peer! test touched)))))

(defn slow-lock-peer-package
  [{:keys [faults interval]}]
  (when (contains? faults :slow-lock-peer)
    {:nemesis (slow-lock-peer-nemesis)
     :generator (->> (cycle [{:type :info :f :start-slow-lock-peer}
                             {:type :info :f :stop-slow-lock-peer}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :stop-slow-lock-peer})
     :perf #{{:name "slow-lock-peer"
              :start #{:start-slow-lock-peer}
              :stop #{:stop-slow-lock-peer}
              :color "#CA8A04"}}}))

;; ---------------------------------------------------------------------------
;; 13. Stale-Disk Rejoin & Optional Double-Fault Wipe Nemesis (`:stale-disk-rejoin`)
;; ---------------------------------------------------------------------------

(defn- clear-stale-isolation!
  [test node]
  (when node
    (c/on-nodes test [node]
                (fn [_ _]
                  (c/su
                   (c/exec :bash :-c
                           (str "iptables -D INPUT -j " stale-in-chain " 2>/dev/null || true; "
                                "iptables -F " stale-in-chain " 2>/dev/null || true; "
                                "iptables -X " stale-in-chain " 2>/dev/null || true; "
                                "iptables -D OUTPUT -j " stale-out-chain " 2>/dev/null || true; "
                                "iptables -F " stale-out-chain " 2>/dev/null || true; "
                                "iptables -X " stale-out-chain " 2>/dev/null || true")))))
    (when-let [d (:db test)]
      (when (satisfies? db/Pause d)
        (c/on-nodes test [node] (fn [t n] (db/resume! d t n)))))))

(defn stale-disk-rejoin-nemesis
  "Pauses (`SIGSTOP`) and isolates 1 node's S3/RPC port (`JEPSEN_STALE_IN` /
  `JEPSEN_STALE_OUT`) while surviving nodes advance `pool.bin` and object
  versions, then resumes it stale and optionally wipes a different drive for
  double-fault rejoin recovery testing (`rustfs#9480`)."
  []
  (let [isolated (atom nil)]
    (reify
      nemesis/Reflection
      (fs [_] #{:isolate-stale-node :rejoin-stale-node})

      nemesis/Nemesis
      (setup! [this _test] this)

      (invoke! [_ test op]
        (let [active (target-active-nodes test)
              port (long (:s3-port test 9000))]
          (case (:f op)
            :isolate-stale-node
            (if (< (count active) 2)
              (assoc op :value {:skipped? true :reason :insufficient-nodes})
              (let [node (or (get-in op [:value :node]) (second active))
                    script (str "set -e; "
                                "iptables -N " stale-in-chain " 2>/dev/null || true; "
                                "iptables -C INPUT -j " stale-in-chain " 2>/dev/null || iptables -I INPUT 1 -j " stale-in-chain "; "
                                "iptables -F " stale-in-chain "; "
                                "iptables -A " stale-in-chain " -p tcp --dport " port " -j DROP; "
                                "iptables -A " stale-in-chain " -p tcp --sport " port " -j DROP; "
                                "iptables -N " stale-out-chain " 2>/dev/null || true; "
                                "iptables -C OUTPUT -j " stale-out-chain " 2>/dev/null || iptables -I OUTPUT 1 -j " stale-out-chain "; "
                                "iptables -F " stale-out-chain "; "
                                "iptables -A " stale-out-chain " -p tcp --dport " port " -j DROP; "
                                "iptables -A " stale-out-chain " -p tcp --sport " port " -j DROP")]
                (when-let [prev @isolated]
                  (clear-stale-isolation! test prev))
                (reset! isolated node)
                (c/on-nodes test [node]
                            (fn [t n]
                              (c/su (c/exec :bash :-c script))
                              (when-let [d (:db t)]
                                (when (satisfies? db/Pause d)
                                  (db/pause! d t n)))))
                (info "Isolated stale node (SIGSTOP + port drop)" node port)
                (assoc op :value {:isolated-node node :port port :phase :isolated})))

            :rejoin-stale-node
            (if-let [node @isolated]
              (let [wipe-other? (boolean (or (:double-fault-wipe-other? test)
                                             (get-in op [:value :wipe-other-drive?])))
                    other-node (when (and wipe-other? (>= (count active) 3))
                                 (first (remove #{node (first active)} active)))
                    sync-ms (long (:stale-rejoin-sync-ms test 2000))]
                (clear-stale-isolation! test node)
                (reset! isolated nil)
                (when other-node
                  (when (pos? sync-ms) (Thread/sleep sync-ms))
                  (let [wipe-dir (topo/data-dir 1)]
                    (c/on-nodes test [other-node]
                                (fn [t n]
                                  (when-let [d (:db t)]
                                    (when (satisfies? db/Kill d)
                                      (db/kill! d t n)))
                                  (c/su
                                   (c/exec :find wipe-dir :-mindepth 1 :-delete))
                                  (when-let [d (:db t)]
                                    (when (satisfies? db/Kill d)
                                      (db/start! d t n)))))))
                (let [val {:rejoined-node node
                           :wiped-node other-node
                           :double-fault? (boolean other-node)
                           :phase :rejoined}]
                  (info "Rejoined stale node" val)
                  (assoc op :value val)))
              (assoc op :value {:rejoined-node nil :phase :already-rejoined})))))

      (teardown! [_ test]
        (when-let [node @isolated]
          (try
            (clear-stale-isolation! test node)
            (finally
              (reset! isolated nil))))))))

(defn stale-disk-rejoin-package
  [{:keys [faults interval]}]
  (when (contains? faults :stale-disk-rejoin)
    {:nemesis (stale-disk-rejoin-nemesis)
     :generator (->> (cycle [{:type :info :f :isolate-stale-node}
                             {:type :info :f :rejoin-stale-node}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :rejoin-stale-node})
     :perf #{{:name "stale-disk-rejoin"
              :start #{:isolate-stale-node}
              :stop #{:rejoin-stale-node}
              :color "#9333EA"}}}))

;; ---------------------------------------------------------------------------
;; 14. Bidirectional HTTP <-> HTTPS Protocol-Switch Restart Nemesis
;; ---------------------------------------------------------------------------

(defn protocol-switch-nemesis
  "Switches cluster endpoints and daemon TLS configuration bidirectionally
  between HTTP (`http://...`) and HTTPS (`https://...`), restarting active
  nodes and waiting for S3 readiness over the target protocol."
  []
  (let [initial-scheme (atom nil)
        history (atom [])]
    (reify
      nemesis/Reflection
      (fs [_] #{:switch-to-https :switch-to-http :switch-protocol :restore-protocol})

      nemesis/Nemesis
      (setup! [this test]
        (reset! initial-scheme (topo/normalize-scheme test))
        this)

      (invoke! [_ test op]
        (let [base-scheme (or @initial-scheme
                                (let [s (topo/normalize-scheme test)]
                                  (reset! initial-scheme s)
                                  s))
              current-scheme (topo/normalize-scheme test)
              target-scheme (case (:f op)
                              :switch-to-https "https"
                              :switch-to-http "http"
                              :switch-protocol (or (some-> (get-in op [:value :scheme]) topo/normalize-scheme)
                                                   (topo/flip-scheme current-scheme))
                              :restore-protocol base-scheme)
              rolling? (boolean (or (get-in op [:value :rolling?])
                                    (:protocol-switch-rolling? test)))
              ;; Client-facing network partitions or process pauses can mask S3
              ;; readiness until the single nemesis worker heals them; rely on the
              ;; post-heal readiness barrier whenever overlapping faults are active.
              wait-ready? (if (contains? (:value op) :wait-ready?)
                            (boolean (get-in op [:value :wait-ready?]))
                            (let [fs (set (:faults test))]
                              (or (empty? fs) (= #{:protocol-switch} fs))))
              res (rdb/switch-protocol-and-restart! test target-scheme
                                                    {:rolling? rolling?
                                                     :wait-ready? wait-ready?})
              record (assoc res
                            :op (:f op)
                            :initial-scheme base-scheme
                            :step (inc (count @history)))]
          (swap! history conj record)
          (info "Protocol switch completed" (:from record) "->" (:to record)
                "rolling?" rolling? "waited-ready?" wait-ready?)
          (assoc op :value (assoc record :transitions (mapv (juxt :from :to) @history)))))

      (teardown! [_ test]
        (try
          (when-let [base @initial-scheme]
            (let [cur (topo/normalize-scheme test)
                  fs (set (:faults test))
                  wait-ready? (or (empty? fs) (= #{:protocol-switch} fs))]
              (when (not= cur base)
                (rdb/switch-protocol-and-restart! test base {:wait-ready? wait-ready?}))))
          (catch Throwable e
            (warn e "Best-effort protocol restore during protocol-switch teardown failed")))))))

(defn protocol-switch-package
  [{:keys [faults interval]}]
  (when (contains? faults :protocol-switch)
    {:nemesis (protocol-switch-nemesis)
     :generator (->> (cycle [{:type :info :f :switch-to-https}
                             {:type :info :f :switch-to-http}
                             {:type :info :f :switch-to-https}])
                     (gen/stagger interval))
     :final-generator (gen/once {:type :info :f :restore-protocol})
     :perf #{{:name "protocol-switch"
              :start #{:switch-to-https :switch-protocol}
              :stop #{:switch-to-http :restore-protocol}
              :color "#0284C7"}}}))

;; ---------------------------------------------------------------------------
;; Post-Heal Readiness Barrier & Package Composition
;; ---------------------------------------------------------------------------

(defn readiness-barrier-nemesis
  "Waits for every active cluster node's S3 API to answer after all faults heal ([J-06])."
  []
  (reify
    nemesis/Reflection
    (fs [_] #{:wait-cluster-ready})

    nemesis/Nemesis
    (setup! [this _test] this)
    (invoke! [_ test op]
      (doseq [node (target-active-nodes test)]
        (rdb/wait-ready! test node))
      (assoc op :value :all-nodes-ready))
    (teardown! [_ _test])))

(defn build-nemesis-package
  "Compose only requested nemeses so disabled faults have no lifecycle hooks."
  [opts]
  (let [faults (set (:faults opts))
        unknown (set/difference faults supported-faults)
        kill-targets (vec (or (:kill-targets opts) [:one]))
        config {:db (:db opts)
                :nodes (:nodes opts)
                :faults faults
                :partition {:targets [:one :majority :majorities-ring]}
                :kill {:targets kill-targets}
                :pause {:targets [:one]}
                :packet {:targets [:one]
                         :behaviors [{:delay {:time :100ms :jitter :40ms}}
                                     {:loss {:percent :15%}}
                                     {:delay {:time :50ms :jitter :20ms}
                                      :reorder {:percent :20% :correlation :50%}}
                                     {:duplicate {:percent :5%}}
                                     {:corrupt {:percent :2%}}]}
                :clock {:targets [:one]}
                :interval (:nemesis-interval opts 12)}]
    (when (seq unknown)
      (throw (ex-info "Unknown RustFS nemesis faults." {:faults unknown})))
    (nc/compose-packages
     (cond-> []
       (:partition faults) (conj (nc/partition-package config))
       (:packet faults) (conj (nc/packet-package config))
       (:drive faults) (conj (drive-fault-package config))
       (:drive-ro faults) (conj (readonly-drive-fault-package config))
       (:slow-disk faults) (conj (slow-disk-fault-package config))
       (:bitrot faults) (conj (bitrot-fault-package config))
       (:silent-bitrot faults) (conj (silent-bitrot-fault-package config))
       (:disk-full faults) (conj (disk-full-fault-package config))
       (:crash-all faults) (conj (crash-all-package config))
       (:asymmetric-partition faults) (conj (asymmetric-partition-package config))
       (:site-wan-partition faults) (conj (site-wan-partition-package config))
       (:site-wan-clog faults) (conj (site-wan-clog-package config))
       (:clock faults) (conj (nc/clock-package config))
       (:clock-jump faults) (conj (clock-jump-package config))
       (:rolling-upgrade faults) (conj (rolling-upgrade-package config))
       (:donor-shard-swap faults) (conj (donor-shard-swap-package config))
       (:slow-lock-peer faults) (conj (slow-lock-peer-package config))
       (:stale-disk-rejoin faults) (conj (stale-disk-rejoin-package config))
       (:protocol-switch faults) (conj (protocol-switch-package config))
       (some faults [:kill :pause]) (conj (nc/db-package config))))))
