(ns rustfs.jepsen.topology
  "Official RustFS distributed erasure-coding topologies, quorum formulas, and
  RUSTFS_VOLUMES ellipsis expansion.

  Matches rustfs/rustfs crates/ecstore:
    - default_parity_count: 1->0, 2..3->1, 4..5->2, 6..7->3, >=8->4
    - read_quorum:  drives - parity
    - write_quorum: data + 1 if data == parity else data

  Supported topologies:
    - :256x4    -> 256 nodes x 4 drives = 1024 drives (64 sets x 16, EC:4, data=12, R=12, W=12)
    - :256x2    -> 256 nodes x 2 drives = 512 drives (32 sets x 16, EC:4, data=12, R=12, W=12)
    - :128x4    -> 128 nodes x 4 drives = 512 drives (32 sets x 16, EC:4, data=12, R=12, W=12)
    - :128x2    -> 128 nodes x 2 drives = 256 drives (16 sets x 16, EC:4, data=12, R=12, W=12)
    - :64x4     -> 64 nodes x 4 drives = 256 drives (16 sets x 16, EC:4, data=12, R=12, W=12)
    - :64x2     -> 64 nodes x 2 drives = 128 drives (8 sets x 16, EC:4, data=12, R=12, W=12)
    - :32x4     -> 32 nodes x 4 drives = 128 drives (8 sets x 16, EC:4, data=12, R=12, W=12)
    - :32x2     -> 32 nodes x 2 drives = 64 drives (4 sets x 16, EC:4, data=12, R=12, W=12)
    - :16x4     -> 16 nodes x 4 drives = 64 drives (4 sets x 16, EC:4, data=12, R=12, W=12)
    - :8x8      -> 8 nodes x 8 drives = 64 drives (4 sets x 16, EC:4, data=12, R=12, W=12)
    - :12x4     -> 12 nodes x 4 drives = 48 drives (3 sets x 16, EC:4, data=12, R=12, W=12)
    - :4x8      -> 4 nodes x 8 drives = 32 drives (2 sets x 16, EC:4, data=12, R=12, W=12)
    - :4x4      -> 4 nodes x 4 drives = 16 drives (1 set  x 16, EC:4, data=12, R=12, W=12)
    - :3x2      -> 3 nodes x 2 drives =  6 drives (1 set  x  6, EC:3, data=3,  R=3,  W=4)
    - :4x2      -> 4 nodes x 2 drives =  8 drives (1 set  x  8, EC:4, data=4,  R=4,  W=5)
    - :3x1      -> 3 nodes x 1 drive  =  3 drives (1 set  x  3, EC:1, data=2,  R=2,  W=2)
    - :4x1      -> 4 nodes x 1 drive  =  4 drives (1 set  x  4, EC:2, data=2,  R=2,  W=3)
    - :dual-3x2 -> 2 independent 3x2 sites (Site A a1..a3 x 2 + Site B b1..b3 x 2,
                   EC:3 per site, R=3, W=4) for self-contained site & bucket replication"
  (:require [clojure.string :as str]))

(def default-jepsen-nodes
  "Default 5-node list injected by Jepsen CLI when -n is omitted."
  ["n1" "n2" "n3" "n4" "n5"])

(def default-inline-block-bytes
  "Default RustFS per-shard inline data budget (`crates/ecstore/src/config/storageclass.rs`).
  Unversioned objects inline up to `128 KiB * data_shards`; versioned objects inline
  up to `(128 KiB / 8) * data_shards` = `16 KiB * data_shards` inside `xl.meta`
  without writing `part.*` shard files on disk."
  (* 128 1024))

(defn default-parity-count
  "Exact RustFS default parity shard count for an erasure set of `drive-count` drives."
  [drive-count]
  (cond
    (<= drive-count 1) 0
    (<= drive-count 3) 1
    (<= drive-count 5) 2
    (<= drive-count 7) 3
    :else 4))

(defn default-set-size
  "Compute RustFS's default erasure-set stripe width `W` for `total` drives.
  Single sets span up to 16 drives; larger pools partition evenly into sets of
  at most 16 drives (e.g., 32 drives -> 2 sets x 16)."
  [total]
  (if (<= total 16)
    total
    (or (first (filter #(zero? (mod total %)) (range 16 3 -1)))
        total)))

(defn topology-spec
  "Compute a complete topology map from node count and drives per node."
  [kw nodes drives-per-node summary]
  (let [total (* nodes drives-per-node)
        set-size (default-set-size total)
        set-count (quot total set-size)
        parity (default-parity-count set-size)
        data (- set-size parity)
        read-q data
        write-q (if (= data parity) (inc data) data)
        ;; Ceiling division computes the exact worst-case shards a single node
        ;; contributes to an erasure set (e.g. 16-drive set across 12 nodes => 2).
        per-node-per-set (max 1 (quot (+ set-size nodes -1) nodes))]
    {:id kw
     :nodes nodes
     :drives-per-node drives-per-node
     :drives total
     :set-count set-count
     :set-size set-size
     :parity parity
     :data-shards data
     :read-quorum read-q
     :write-quorum write-q
     :lock-quorum (inc (quot nodes 2))
     :max-tolerable-drive-faults parity
     :max-tolerable-node-faults (quot (- set-size write-q) per-node-per-set)
     :survives-one-node-loss? (>= (- set-size per-node-per-set) write-q)
     :summary summary}))

(def topologies
  {:1x1 (topology-spec :1x1 1 1 "Single-node single-drive pool (1 drive, W=1, EC:0).")
   :1x2 (topology-spec :1x2 1 2 "Single-node erasure pool (2 drives, EC:1).")
   :1x4 (topology-spec :1x4 1 4 "Single-node erasure pool (4 drives, EC:2).")
   :2x2 (topology-spec :2x2 2 2 "Two-node erasure pool (4 drives, EC:2, R=2, W=3).")
   :2x4 (topology-spec :2x4 2 4 "Two-node erasure pool (8 drives, default EC:4).")
   :4x4 (topology-spec :4x4 4 4
                       "4x4 (16 drives, 1x16, EC:4, R=12, W=12): tolerates 1 full node loss; 2-2 split halts writes safely.")
   :4x8 (topology-spec :4x8 4 8
                       "4x8 (32 drives, 2x16, EC:4, R=12, W=12): two 16-drive erasure sets; matches 4x4 stripe width W=16.")
   :8x8 (topology-spec :8x8 8 8
                       "8x8 (64 drives, 4x16, EC:4, R=12, W=12): four 16-drive erasure sets; matches 4x4 stripe width W=16.")
   :12x4 (topology-spec :12x4 12 4
                        "12x4 (48 drives, 3x16, EC:4, R=12, W=12): three 16-drive erasure sets; matches 4x4 stripe width W=16.")
   :16x4 (topology-spec :16x4 16 4
                        "16x4 (64 drives, 4x16, EC:4, R=12, W=12): four 16-drive erasure sets; tolerates up to 4 full node losses.")
   :32x2 (topology-spec :32x2 32 2
                        "32x2 (64 drives, 4x16, EC:4, R=12, W=12): 32-node 2-drive baseline pool across four 16-drive sets.")
   :32x4 (topology-spec :32x4 32 4
                        "32x4 (128 drives, 8x16, EC:4, R=12, W=12): 32-node 4-drive pool across eight 16-drive sets.")
   :64x2 (topology-spec :64x2 64 2
                        "64x2 (128 drives, 8x16, EC:4, R=12, W=12): 64-node 2-drive pool across eight 16-drive sets.")
   :64x4 (topology-spec :64x4 64 4
                        "64x4 (256 drives, 16x16, EC:4, R=12, W=12): 64-node 4-drive pool across sixteen 16-drive sets.")
   :128x2 (topology-spec :128x2 128 2
                         "128x2 (256 drives, 16x16, EC:4, R=12, W=12): 128-node 2-drive pool across sixteen 16-drive sets.")
   :128x4 (topology-spec :128x4 128 4
                         "128x4 (512 drives, 32x16, EC:4, R=12, W=12): 128-node full-width 512-drive pool across thirty-two 16-drive sets.")
   :256x2 (topology-spec :256x2 256 2
                         "256x2 (512 drives, 32x16, EC:4, R=12, W=12): 256-node 2-drive pool across thirty-two 16-drive sets.")
   :256x4 (topology-spec :256x4 256 4
                         "256x4 (1024 drives, 64x16, EC:4, R=12, W=12): 256-node full-width 1,024-drive pool across sixty-four 16-drive sets.")
   :3x2 (topology-spec :3x2 3 2
                       "3x2 (6 drives, EC:3, R=3, W=4): 2-node majority (4 drives) retains R/W quorum; isolated node cannot read or write.")
   :4x2 (topology-spec :4x2 4 2
                       "4x2 (8 drives, EC:4, R=4, W=5): tolerates 1 full node loss (6 drives >= W=5); 2-2 split (4 drives) rejects writes.")
   :3x1 (topology-spec :3x1 3 1
                       "3x1 (3 drives, EC:1, data=2, R=2, W=2): minimal 3-node single-drive erasure cluster; tolerates 1 node/drive loss.")
   :4x1 (topology-spec :4x1 4 1
                       "4x1 (4 drives, EC:2, data=2, R=2, W=3): 4-node single-drive cluster; tolerates 1 node loss (3 >= W=3) and halts writes on 2-2 split.")
   :dual-3x2 (assoc (topology-spec :dual-3x2 3 2
                                   "dual-3x2 (Site A a1..a3 x 2 + Site B b1..b3 x 2, EC:3 per site, R=3, W=4): self-contained dual-site cluster topology.")
                    :nodes 6
                    :nodes-per-site 3
                    :sites 2
                    :dual-site? true
                    :total-drives 12)})

(defn expected-min-set-concurrency
  "Minimum healthy scanner erasure-set concurrency for `test`. Single-pool
  clusters (`:3x2`, `:4x2`, `:4x4`, `:dual-3x2` with `:pools` = 1) have 1
  erasure set per site, so `scanner_max_concurrent_set_scans(1)` is 1; multi-pool
  clusters and synthetic checker fixtures without `:topology` require `>= 2`."
  [test]
  (if (and (map? test) (contains? topologies (:topology test)))
    (if (>= (long (:pools test 1)) 2) 2 1)
    2))

(defn dual-site?
  "True when `topo-or-test` represents a dual-site topology (such as `:dual-3x2`)."
  [topo-or-test]
  (let [spec (cond
               (keyword? topo-or-test) (get topologies topo-or-test)
               (and (map? topo-or-test) (contains? topo-or-test :dual-site?)) topo-or-test
               (map? topo-or-test) (get topologies (:topology topo-or-test))
               :else nil)]
    (boolean (:dual-site? spec))))

(defn node-name
  [node]
  (cond
    (keyword? node) (name node)
    (symbol? node) (name node)
    :else (str node)))

(defn node-site
  "Identify which site (`:site-a` or `:site-b`) owns `node`.
  Matches `a<digits>...` -> `:site-a` and `b<digits>...` -> `:site-b`.
  With 2 arguments `[nodes-or-test node]`, falls back to positional half-split
  when a dual-site topology uses non-`a`/`b` hostnames."
  ([node]
   (let [s (node-name node)]
     (cond
       (re-matches #"^a\d+.*" s) :site-a
       (re-matches #"^b\d+.*" s) :site-b
       :else nil)))
  ([nodes-or-test node]
   (or (node-site node)
       (let [ns (mapv node-name (if (map? nodes-or-test) (:nodes nodes-or-test) nodes-or-test))
             target (node-name node)
             idx (.indexOf ^java.util.List ns target)
             half (quot (count ns) 2)]
         (when (and (>= idx 0) (pos? half)
                    (or (not (map? nodes-or-test)) (dual-site? nodes-or-test)))
           (if (< idx half) :site-a :site-b))))))

(defn site-a-nodes
  "Return the vector of Site A nodes from a node sequence or test map.
  For single-site topologies returns all nodes."
  [nodes-or-test]
  (let [dual? (and (map? nodes-or-test) (dual-site? nodes-or-test))
        ns (mapv node-name (if (map? nodes-or-test) (:nodes nodes-or-test) nodes-or-test))
        by-prefix (vec (filter #(= :site-a (node-site %)) ns))]
    (cond
      (seq by-prefix) by-prefix
      (or dual? (some #(= :site-b (node-site %)) ns))
      (vec (take (quot (count ns) 2) ns))
      :else ns)))

(defn site-b-nodes
  "Return the vector of Site B nodes from a node sequence or test map.
  For single-site topologies returns an empty vector."
  [nodes-or-test]
  (let [dual? (and (map? nodes-or-test) (dual-site? nodes-or-test))
        ns (mapv node-name (if (map? nodes-or-test) (:nodes nodes-or-test) nodes-or-test))
        by-prefix (vec (filter #(= :site-b (node-site %)) ns))]
    (cond
      (seq by-prefix) by-prefix
      dual? (vec (drop (quot (count ns) 2) ns))
      :else [])))

(defn site-a-peer-for-node
  "Deterministically map any Site B (`b*`) node to a corresponding Site A (`a*`)
  node on dual-site topologies (`:dual-3x2`), while returning `node` unchanged
  when `node` is already in Site A or the topology is single-site."
  [nodes-or-test node]
  (let [target (node-name node)
        dual? (if (map? nodes-or-test)
                (dual-site? nodes-or-test)
                (boolean (some #(= :site-b (node-site %)) (map node-name nodes-or-test))))]
    (if-not dual?
      target
      (let [site-a (site-a-nodes nodes-or-test)
            site-b (site-b-nodes nodes-or-test)]
        (if (or (empty? site-a) (= :site-a (node-site nodes-or-test target)))
          target
          (let [b-idx (.indexOf ^java.util.List site-b target)
                idx (if (>= b-idx 0) b-idx (Math/abs (long (hash target))))]
            (nth site-a (mod idx (count site-a)))))))))

(defn non-inline-object-bytes
  "Minimum object payload size (in bytes) guaranteed to bypass RustFS `xl.meta`
  inline storage and produce physical Reed-Solomon `part.*` shard files on disk
  for `topology` and `versioned?`.

  Matches `StorageClassConfig::should_inline` in `crates/ecstore/src/config/storageclass.rs`."
  ([topology]
   (non-inline-object-bytes topology false))
  ([topology versioned?]
   (let [spec (or (get topologies topology)
                  (throw (ex-info "Unknown RustFS topology."
                                  {:topology topology :known (keys topologies)})))
         per-shard (if versioned?
                     (quot default-inline-block-bytes 8)
                     default-inline-block-bytes)]
     (+ (* (:data-shards spec) per-shard) (* 64 1024)))))

(defn data-dir
  "On-node drive mount directory for 1-based drive index `i`."
  [i]
  (str "/var/lib/rustfs/data" i))

(defn parse-numbered-host
  "Split a numbered hostname such as `n1.jepsen.local` or `n001` into
  {:host :prefix :digits :width :zero-padded? :number :suffix}."
  [host]
  (let [s (node-name host)]
    (if-let [[_ prefix digits suffix] (re-matches #"^(.*?)(\d+)([^\d]*)$" s)]
      {:host s
       :prefix prefix
       :digits digits
       :width (count digits)
       :zero-padded? (and (> (count digits) 1) (str/starts-with? digits "0"))
       :number (Long/parseLong digits)
       :suffix suffix}
      (throw (ex-info "Host must contain a numeric index so RUSTFS_VOLUMES can use {start...end}."
                      {:host s})))))

(defn- format-host-index
  [n pad-width]
  (if (and pad-width (> (long pad-width) 1))
    (format (str "%0" (long pad-width) "d") (long n))
    (str (long n))))

(defn- host-template-suffix
  [host-template]
  (if-let [[_ suffix] (re-matches #"^.*?%(?:0?\d+)?d(.*)$" (str host-template))]
    suffix
    ""))

(defn default-nodes
  ([topology host-template]
   (default-nodes topology host-template 1))
  ([topology host-template pools]
   (let [spec (get topologies topology)
         pools (max 1 (long (or pools 1)))]
     (when-not spec
       (throw (ex-info "Unknown RustFS topology." {:topology topology :known (keys topologies)})))
     (if (:dual-site? spec)
       (let [per-site (* (:nodes-per-site spec) pools)
             suffix (host-template-suffix host-template)]
         (into (mapv #(str "a" % suffix) (range 1 (inc per-site)))
               (mapv #(str "b" % suffix) (range 1 (inc per-site)))))
       (let [total-nodes (* (:nodes spec 0) pools)]
         (mapv #(format host-template %) (range 1 (inc total-nodes))))))))

(defn resolve-node-count
  "Resolve an explicit node count (used by variable-shape multi-pool expansion
  plans such as 1x4 + 2x2 = 3 nodes or 4x4 + 4x8 = 8 nodes)."
  [requested expected host-template]
  (let [names (mapv node-name requested)]
    (cond
      (= names default-jepsen-nodes)
      (mapv #(format host-template %) (range 1 (inc expected)))

      (>= (count names) expected)
      (vec (take expected names))

      :else
      (throw (ex-info "Requested node count is smaller than the scenario requirement."
                      {:expected expected
                       :actual (count names)
                       :nodes names})))))

(defn resolve-nodes
  "Use explicit `-n` nodes when they match `topology * pools`; replace Jepsen's
  untouched default 5-node list with the canonical hostnames."
  ([requested topology host-template]
   (resolve-nodes requested topology host-template 1))
  ([requested topology host-template pools]
   (let [spec (get topologies topology)
         pools (max 1 (long (or pools 1)))
         expected (* (:nodes spec 0) pools)
         names (mapv node-name requested)]
     (when-not spec
       (throw (ex-info "Unknown RustFS topology." {:topology topology :known (keys topologies)})))
     (cond
       (= names default-jepsen-nodes)
       (default-nodes topology host-template pools)

       (= (count names) expected)
       names

       :else
       (throw (ex-info "Requested node count does not match topology * pools."
                       {:topology topology
                        :pools pools
                        :expected expected
                        :actual (count names)
                        :nodes names}))))))

(defn normalize-scheme
  "Normalize an endpoint scheme (`:http`, `:https`, `\"http\"`, `\"https\"`) or
  read the active scheme from a Jepsen `test` map (`:active-scheme-atom` ->
  `:s3-scheme` -> `\"http\"`). Throws `ex-info` for any unsupported scheme."
  [scheme-or-test]
  (let [raw (cond
              (nil? scheme-or-test) "http"
              (map? scheme-or-test)
              (or (when-let [a (:active-scheme-atom scheme-or-test)] @a)
                  (:s3-scheme scheme-or-test)
                  "http")
              (keyword? scheme-or-test) (name scheme-or-test)
              :else (str scheme-or-test))
        s (str/lower-case (str/trim (str raw)))]
    (if (#{"http" "https"} s)
      s
      (throw (ex-info "Unsupported RustFS endpoint scheme; expected http or https."
                      {:scheme scheme-or-test})))))

(defn flip-scheme
  "Toggle between `\"http\"` and `\"https\"`."
  [scheme-or-test]
  (if (= "https" (normalize-scheme scheme-or-test))
    "http"
    "https"))

(defn- single-pool-ellipsis
  ([pool-nodes spec port]
   (single-pool-ellipsis pool-nodes spec port "/var/lib/rustfs/data" "http"))
  ([pool-nodes spec port drive-prefix]
   (single-pool-ellipsis pool-nodes spec port drive-prefix "http"))
  ([pool-nodes spec port drive-prefix scheme]
   (let [scheme (normalize-scheme scheme)
         expected-nodes (:nodes-per-site spec (:nodes spec))
         parsed (sort-by :number (map parse-numbered-host pool-nodes))
         first-h (first parsed)
         last-h (last parsed)
         prefixes (set (map :prefix parsed))
         suffixes (set (map :suffix parsed))
         nums (map :number parsed)
         contiguous? (= nums (range (:number first-h) (inc (:number last-h))))]
     (when-not (= (count pool-nodes) expected-nodes)
       (throw (ex-info "Node count mismatch when building RUSTFS_VOLUMES."
                       {:topology (:id spec) :expected expected-nodes :actual (count pool-nodes)})))
     (when-not (and (= 1 (count prefixes)) (= 1 (count suffixes)) contiguous?)
       (throw (ex-info "Nodes must form a contiguous numbered range for RustFS ellipsis expansion."
                       {:nodes pool-nodes})))
     (let [drives (:drives-per-node spec)
           prefix (or drive-prefix "/var/lib/rustfs/data")
           drive-path (cond
                        (and (= 1 drives) (= 1 expected-nodes)) (str prefix "{1...1}")
                        (= 1 drives) (str prefix "1")
                        :else (format "%s{1...%d}" prefix drives))
           pad-width (when (some :zero-padded? parsed)
                       (apply max (map :width parsed)))]
       (if (= 1 expected-nodes)
         (format "%s://%s:%d%s"
                 scheme (:host first-h) port drive-path)
         (format "%s://%s{%s...%s}%s:%d%s"
                 scheme
                 (:prefix first-h)
                 (format-host-index (:number first-h) pad-width)
                 (format-host-index (:number last-h) pad-width)
                 (:suffix first-h)
                 port
                 drive-path))))))

(defn volumes-arg
  "Build single-pool or multi-pool space-separated RustFS ellipsis volume arguments, e.g.:
  - 1 pool (4x4): `http://n{1...4}:9000/var/lib/rustfs/data{1...4}`
  - 2 pools (3x2): `http://n{1...3}:9000/var/lib/rustfs/data{1...2} http://n{4...6}:9000/var/lib/rustfs/data{1...2}`"
  ([nodes topology port]
   (volumes-arg nodes topology port 1 "/var/lib/rustfs/data" "http"))
  ([nodes topology port pools]
   (volumes-arg nodes topology port pools "/var/lib/rustfs/data" "http"))
  ([nodes topology port pools drive-prefix]
   (volumes-arg nodes topology port pools drive-prefix "http"))
  ([nodes topology port pools drive-prefix scheme]
   (let [spec (get topologies topology)
         pools (max 1 (long (or pools 1)))
         per-pool (:nodes-per-site spec (:nodes spec 0))
         expected (* per-pool pools)
         scheme (normalize-scheme scheme)]
     (when-not spec
       (throw (ex-info "Unknown RustFS topology." {:topology topology})))
     (when-not (= (count nodes) expected)
       (throw (ex-info "Node count mismatch when building RUSTFS_VOLUMES."
                       {:topology topology :pools pools :expected expected :actual (count nodes)})))
     (->> (partition per-pool nodes)
          (map #(single-pool-ellipsis % spec port drive-prefix scheme))
          (str/join " ")))))

(defn site-volumes-arg
  "Build `RUSTFS_VOLUMES` for `node-or-site` (`:site-a`, `:site-b`, or a node name).
  For dual-site topologies (`:dual-3x2`), Site A nodes receive only Site A's
  `RUSTFS_VOLUMES` and Site B nodes receive only Site B's `RUSTFS_VOLUMES`.
  For single-site topologies, delegates directly to `volumes-arg`."
  ([nodes topology port node-or-site]
   (site-volumes-arg nodes topology port node-or-site 1 "http"))
  ([nodes topology port node-or-site pools]
   (site-volumes-arg nodes topology port node-or-site pools "http"))
  ([nodes topology port node-or-site pools scheme]
   (if (dual-site? topology)
     (let [site (cond
                  (#{:site-a :site-b} node-or-site) node-or-site
                  :else (or (node-site nodes node-or-site)
                            (throw (ex-info "Cannot determine site for node in dual-site topology."
                                            {:topology topology :node node-or-site :nodes nodes}))))
           site-nodes (if (= site :site-b)
                        (site-b-nodes {:topology topology :nodes nodes})
                        (site-a-nodes {:topology topology :nodes nodes}))]
       (volumes-arg site-nodes topology port pools "/var/lib/rustfs/data" scheme))
     (volumes-arg nodes topology port pools "/var/lib/rustfs/data" scheme))))

(defn pool-geometry-tuple
  "Return the canonical `[set-count set-size parity]` erasure geometry tuple for
  a topology keyword or spec map (e.g. `:4x4` -> `[1 16 4]`, `:8x8` -> `[4 16 4]`,
  `:12x4` -> `[3 16 4]`)."
  [topo-or-spec]
  (let [spec (cond
               (keyword? topo-or-spec)
               (or (get topologies topo-or-spec)
                   (throw (ex-info "Unknown RustFS topology."
                                   {:topology topo-or-spec :known (keys topologies)})))
               (map? topo-or-spec) topo-or-spec
               :else (throw (ex-info "Expected topology keyword or spec map." {:value topo-or-spec})))]
    [(:set-count spec 1)
     (or (:set-size spec) (:width spec))
     (:parity spec)]))

(defn parse-ellipsis-range
  "Parse an ellipsis numeric range token such as `001...128` or `1...128`
  (also accepting `..` separators) and return expanded strings preserving any
  leading zero-padding."
  [range-expr]
  (if-let [[_ start-s end-s] (re-matches #"^(\d+)\.{2,3}(\d+)$" (str/trim (str range-expr)))]
    (let [start (Long/parseLong start-s)
          end (Long/parseLong end-s)
          pad? (or (and (> (count start-s) 1) (str/starts-with? start-s "0"))
                   (and (> (count end-s) 1) (str/starts-with? end-s "0")))
          pad-width (when pad? (max (count start-s) (count end-s)))]
      (when (> start end)
        (throw (ex-info "Ellipsis range start exceeds end." {:range range-expr})))
      {:start start
       :end end
       :zero-padded? pad?
       :width pad-width
       :values (mapv #(format-host-index % pad-width) (range start (inc end)))})
    (throw (ex-info "Invalid ellipsis range expression." {:range range-expr}))))

(defn expand-ellipsis-segment
  "Expand a single `RUSTFS_VOLUMES` endpoint template such as
  `http://n{001...128}:9000/var/lib/rustfs/data{1...4}` into structured host,
  drive, and concrete volume URLs while preserving zero-padded hostnames."
  [segment]
  (let [s (str/trim (str segment))]
    (if-let [[_ scheme host-part port-s path-part]
             (re-matches #"^(https?)://([^:/]+):(\d+)(/.*)$" s)]
      (let [hosts (if-let [[_ h-pre h-range h-suf] (re-matches #"^(.*?)\{([^}]+)\}(.*)$" host-part)]
                    (mapv #(str h-pre % h-suf) (:values (parse-ellipsis-range h-range)))
                    [host-part])
            paths (if-let [[_ p-pre p-range p-suf] (re-matches #"^(.*?)\{([^}]+)\}(.*)$" path-part)]
                    (mapv #(str p-pre % p-suf) (:values (parse-ellipsis-range p-range)))
                    [path-part])
            port (Long/parseLong port-s)]
        {:scheme scheme
         :port port
         :hosts hosts
         :paths paths
         :urls (vec (for [h hosts p paths] (str scheme "://" h ":" port p)))})
      (throw (ex-info "Invalid RUSTFS_VOLUMES segment." {:segment s})))))

(defn parse-volumes-arg
  "Parse a space-separated `RUSTFS_VOLUMES` string into per-pool expanded
  descriptors (`:hosts`, `:paths`, `:urls`, `:port`)."
  [volumes-str]
  (let [segments (->> (str/split (str/trim (str volumes-str)) #"\s+")
                      (remove str/blank?))]
    (mapv expand-ellipsis-segment segments)))

(defn parse-pool-spec
  "Parse a heterogeneous multi-pool spec such as `\"32x2 + 32x2 + 64x2\"` or
  `[:32x2 :32x2 :64x2]` into a canonical vector of topology keywords."
  [pool-spec]
  (cond
    (string? pool-spec)
    (let [parts (->> (str/split (str/trim pool-spec) #"\s*\+\s*")
                     (remove str/blank?))]
      (when (empty? parts)
        (throw (ex-info "Empty heterogeneous multi-pool spec." {:pool-spec pool-spec})))
      (mapv #(keyword (str/lower-case %)) parts))

    (sequential? pool-spec)
    (mapv (fn [t]
            (cond
              (keyword? t) t
              (string? t) (keyword (str/lower-case (str/trim t)))
              (map? t) t
              :else (throw (ex-info "Invalid pool entry in multi-pool spec." {:entry t}))))
          pool-spec)

    :else
    (throw (ex-info "Expected heterogeneous pool spec string or sequence." {:pool-spec pool-spec}))))

(defn heterogeneous-pool-geometry
  "Compute the vector of pool topology spec maps for a sequence or `+`-delimited
  string of heterogeneous pool topologies (e.g. `[:4x4 :8x8 :12x4]` or
  `\"32x2 + 32x2 + 64x2\"`)."
  [pool-topologies]
  (mapv (fn [t]
          (if (map? t)
            t
            (or (get topologies t)
                (throw (ex-info "Unknown RustFS topology in heterogeneous pool plan."
                                {:topology t :known (keys topologies)})))))
        (parse-pool-spec pool-topologies)))

(defn heterogeneous-geometry-tuples
  "Return canonical `[[set-count set-size parity] ...]` geometry tuples for a
  heterogeneous multi-pool layout (e.g. `[:4x4 :8x8 :12x4]` ->
  `[[1 16 4] [4 16 4] [3 16 4]]`)."
  [pool-topologies]
  (mapv pool-geometry-tuple (heterogeneous-pool-geometry pool-topologies)))

(defn uniform-pool-geometry?
  "True iff every pool in `pool-topologies` shares the exact same erasure stripe
  width `W` (`set-size`) and effective parity `M` (`parity`), satisfying the
  RustFS pool-expansion uniform-geometry product contract."
  [pool-topologies]
  (let [tuples (heterogeneous-geometry-tuples pool-topologies)]
    (boolean
     (and (seq tuples)
          (apply = (map (fn [[_ width parity]] [width parity]) tuples))))))

(defn heterogeneous-multi-pool-spec
  "Compute an aggregate specification map for a heterogeneous multi-pool cluster
  such as `\"32x2 + 32x2 + 64x2\"` or `[:32x2 :32x2 :64x2]`.
  For `32x2 + 32x2 + 64x2`: 3 pools, 128 nodes, 256 drives, 16 sets x 16 EC:4."
  [pool-spec]
  (let [pool-kws (parse-pool-spec pool-spec)
        specs (heterogeneous-pool-geometry pool-kws)
        tuples (mapv pool-geometry-tuple specs)
        first-spec (first specs)
        uniform? (uniform-pool-geometry? specs)]
    {:pool-topologies pool-kws
     :pool-specs specs
     :pools (count specs)
     :nodes (reduce + 0 (map #(:nodes-per-site % (:nodes % 0)) specs))
     :drives (reduce + 0 (map #(:drives % 0) specs))
     :set-count (reduce + 0 (map #(:set-count % 0) specs))
     :set-size (when uniform? (:set-size first-spec))
     :parity (when uniform? (:parity first-spec))
     :read-quorum (when uniform? (:read-quorum first-spec))
     :write-quorum (when uniform? (:write-quorum first-spec))
     :uniform-geometry? uniform?
     :geometry-tuples tuples}))

(defn validate-uniform-multi-pool!
  "Validate that every pool in `pool-topologies` (e.g. `\"3x2 + 3x2\"`,
  `\"4x4 + 4x8\"`, `\"8x8 + 8x8\"`) shares uniform stripe width `W` and parity `M`.
  Returns the aggregate multi-pool spec map or throws `ex-info` on mismatch."
  [pool-topologies]
  (let [spec (heterogeneous-multi-pool-spec pool-topologies)]
    (when-not (:uniform-geometry? spec)
      (throw (ex-info "Multi-pool topology violates uniform erasure stripe-width W / parity M contract."
                      {:reason :mismatched-stripe-width-or-parity
                       :pool-topologies (:pool-topologies spec)
                       :geometry-tuples (:geometry-tuples spec)})))
    spec))

(defn heterogeneous-volumes-arg
  "Build space-separated RustFS ellipsis volume arguments across heterogeneous
  pools (e.g. `[:4x4 :8x8 :12x4]` across `n1..n24` ->
  `http://n{1...4}:9000/var/lib/rustfs/data{1...4} http://n{5...12}:9000/var/lib/rustfs/data{1...8} http://n{13...24}:9000/var/lib/rustfs/data{1...4}`)."
  ([nodes pool-topologies port]
   (heterogeneous-volumes-arg nodes pool-topologies port "/var/lib/rustfs/data" "http"))
  ([nodes pool-topologies port drive-prefix]
   (heterogeneous-volumes-arg nodes pool-topologies port drive-prefix "http"))
  ([nodes pool-topologies port drive-prefix scheme]
   (let [specs (heterogeneous-pool-geometry pool-topologies)
         expected (reduce + 0 (map #(:nodes-per-site % (:nodes % 0)) specs))
         scheme (normalize-scheme scheme)]
     (when-not (= (count nodes) expected)
       (throw (ex-info "Node count mismatch when building heterogeneous RUSTFS_VOLUMES."
                       {:pool-topologies pool-topologies :expected expected :actual (count nodes)})))
     (loop [remaining (vec nodes)
            [spec & more] specs
            segments []]
       (if-not spec
         (str/join " " segments)
         (let [n (:nodes-per-site spec (:nodes spec))
               pool-nodes (subvec remaining 0 n)]
           (recur (subvec remaining n)
                  more
                  (conj segments (single-pool-ellipsis pool-nodes spec port drive-prefix scheme)))))))))

(defn multipool-256-expand-volumes
  "Build the 3-pool `64x2 + 64x2 + 128x2` `RUSTFS_VOLUMES` expression across 256
  zero-padded nodes (`n001`..`n256`), defaulting to port `9000` and `/data/rustfs`:
  `http://n{001...064}:9000/data/rustfs{1...2} http://n{065...128}:9000/data/rustfs{1...2} http://n{129...256}:9000/data/rustfs{1...2}`."
  ([]
   (multipool-256-expand-volumes (default-nodes :256x2 "n%03d") 9000 "/data/rustfs"))
  ([nodes]
   (multipool-256-expand-volumes nodes 9000 "/data/rustfs"))
  ([nodes port]
   (multipool-256-expand-volumes nodes port "/data/rustfs"))
  ([nodes port drive-prefix]
   (heterogeneous-volumes-arg nodes "64x2 + 64x2 + 128x2" port drive-prefix)))

(defn heterogeneous-node-drives
  "Return `{node-name drives-per-node}` across all pools in `pool-topologies`."
  [nodes pool-topologies]
  (let [specs (heterogeneous-pool-geometry pool-topologies)
        expected (reduce + 0 (map #(:nodes-per-site % (:nodes % 0)) specs))]
    (when-not (= (count nodes) expected)
      (throw (ex-info "Node count mismatch when mapping heterogeneous node drives."
                      {:pool-topologies pool-topologies :expected expected :actual (count nodes)})))
    (zipmap (map node-name nodes)
            (mapcat (fn [spec]
                      (repeat (:nodes-per-site spec (:nodes spec)) (:drives-per-node spec)))
                    specs))))

(defn endpoint-url
  "Build a node endpoint URL using `http` by default or `scheme-or-test`
  (`:http`, `:https`, or a test map carrying `:s3-scheme` / `:active-scheme-atom`)."
  ([node port]
   (endpoint-url node port "http"))
  ([node port scheme-or-test]
   (str (normalize-scheme scheme-or-test) "://" (node-name node) ":" port)))

(defn retarget-endpoint-url
  "Rewrite the scheme (`http` <-> `https`) of an existing endpoint or volume URL
  while preserving host, port, and path."
  [url target-scheme]
  (let [scheme (normalize-scheme target-scheme)
        s (str/trim (str url))]
    (if-let [[_ _ rest] (re-matches #"^(?i)(https?)://(.+)$" s)]
      (str scheme "://" rest)
      (throw (ex-info "Cannot retarget non-HTTP/HTTPS endpoint URL."
                      {:url url :target-scheme target-scheme})))))

(defn retarget-volumes-arg
  "Rewrite every segment in a space-separated `RUSTFS_VOLUMES` string to
  `target-scheme` (`http` or `https`), validating ellipsis syntax."
  [volumes-str target-scheme]
  (let [scheme (normalize-scheme target-scheme)
        segments (->> (str/split (str/trim (str volumes-str)) #"\s+")
                      (remove str/blank?))]
    (when (empty? segments)
      (throw (ex-info "Empty RUSTFS_VOLUMES string cannot be retargeted." {:volumes volumes-str})))
    (->> segments
         (map (fn [seg]
                (expand-ellipsis-segment seg)
                (retarget-endpoint-url seg scheme)))
         (str/join " "))))

(defn wildcard-hostname-matches?
  "RFC 6125 single-label wildcard DNS hostname match (e.g. `*.rustfs.com.cn`
  matches `p0-n1.rustfs.com.cn` but not `rustfs.com.cn` or `a.b.rustfs.com.cn`)."
  [pattern host]
  (let [pat (str/lower-case (str/trim (str pattern)))
        h (str/lower-case (str/trim (str host)))]
    (cond
      (or (str/blank? pat) (str/blank? h)) false
      (= pat h) true
      (str/starts-with? pat "*.")
      (let [suffix (subs pat 1)
            dot-idx (str/index-of h ".")]
        (and (some? dot-idx)
             (pos? dot-idx)
             (= suffix (subs h dot-idx))))
      :else false)))
