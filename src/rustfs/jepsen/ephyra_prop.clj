(ns rustfs.jepsen.ephyra-prop
  "Ephyra-inspired deterministic stateful S3 property testing engine for RustFS Jepsen:
    1. Seed-deterministic S3 operation sequence generator & replay parser
       (`--ephyra-seed` / `--ephyra-replay`).
    2. Pure-functional `ddmin` (Delta Debugging) operation-sequence shrinker
       (`shrink-ops`, `shrink-ops-with-stats`).
    3. Pure-functional S3 reference state-machine oracle (`initial-model`,
       `step-model`, `verify-trace`) covering:
       - Version stacks + `DeleteMarker`s & hard-delete non-resurrection
       - 0-byte suffix range `bytes=-N` -> `416 InvalidRange`
       - SSE-C customer-key validation & keyless SSE-C+checksum MPU `400` gate
       - Cross-part Multipart range slices
       - Duplicate / unordered `DeleteObjects` batch idempotence
       - `ListObjectsV2` folded `CommonPrefixes` + `StartAfter` lexical order
         (folding prefixes BEFORE applying `StartAfter`)."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.util Arrays SplittableRandom]))

;; ---------------------------------------------------------------------------
;; 1. Deterministic Payload & Replay Parsing
;; ---------------------------------------------------------------------------

(defn op-payload-bytes
  "Materialize deterministic payload bytes for an operation or part descriptor."
  ^bytes [{:keys [payload-seed size body]}]
  (cond
    (bytes? body) body
    (string? body) (.getBytes ^String body java.nio.charset.StandardCharsets/UTF_8)
    :else
    (let [sz (max 0 (long (or size 0)))]
      (if (zero? sz)
        (byte-array 0)
        (s3/deterministic-payload-bytes (long (or payload-seed 1)) sz)))))

(defn mpu-assembled-bytes
  "Concatenate multipart parts in ascending `:part-number` order."
  ^bytes [parts]
  (let [ordered (sort-by :part-number parts)
        chunks (mapv op-payload-bytes ordered)
        total (long (reduce + 0 (map #(alength ^bytes %) chunks)))
        out (byte-array total)]
    (loop [idx 0
           [c & more] chunks]
      (when c
        (let [^bytes cb c
              len (alength cb)]
          (System/arraycopy cb 0 out idx len)
          (recur (+ idx len) more))))
    out))

(defn parse-replay-spec
  "Parse `--ephyra-replay` value into either:
    - `{:mode :ops :ops [...]}` when given an EDN file path or inline EDN vector
    - `{:mode :seed :seed <long> :iteration <long>}` when given `<seed>` or `<seed>:<iter>`."
  [spec]
  (when (some? spec)
    (let [trimmed (str/trim (str spec))]
      (when-not (str/blank? trimmed)
        (cond
          (str/starts-with? trimmed "[")
          (let [parsed (edn/read-string trimmed)]
            (when-not (vector? parsed)
              (throw (ex-info "Inline --ephyra-replay EDN must be a vector of op maps."
                              {:spec trimmed})))
            {:mode :ops :ops parsed})

          (or (str/ends-with? trimmed ".edn")
              (.exists (io/file trimmed)))
          (let [content (slurp trimmed)
                parsed (edn/read-string content)]
            (cond
              (vector? parsed) {:mode :ops :ops parsed}
              (and (map? parsed) (vector? (:ops parsed)))
              {:mode :ops :ops (:ops parsed) :seed (:seed parsed)}
              :else
              (throw (ex-info "Replay EDN file must contain a vector of ops or {:ops [...]}"
                              {:path trimmed}))))

          :else
          (if-let [[_ seed-s iter-s] (re-matches #"^(-?\d+)(?::(\d+))?$" trimmed)]
            {:mode :seed
             :seed (Long/parseLong seed-s)
             :iteration (if iter-s (Long/parseLong iter-s) 0)}
            (throw (ex-info "Invalid --ephyra-replay format; expected <seed>[:iter], EDN file, or EDN vector."
                            {:spec trimmed}))))))))

;; ---------------------------------------------------------------------------
;; 2. Seed-Deterministic Stateful S3 Operation Generator
;; ---------------------------------------------------------------------------

(def default-ephyra-keys
  ["dir2/a/leaf"
   "dir2/a/b/c/deep1"
   "dir2/a/b/c/deep2"
   "dir2/a/z/item"
   "dir2/b/item"
   "ephyra/zero"
   "ephyra/ssec-1"
   "ephyra/mpu-1"])

(def default-ephyra-prefixes
  ["dir2/" "dir2/a/" "dir2/a/b/" "ephyra/" ""])

(defn- rng-nth
  [^SplittableRandom rng coll]
  (nth coll (.nextInt rng (count coll))))

(defn generate-ops
  "Deterministically generate a vector of stateful S3 operations from `seed`
  (and optional `:iteration`, `:length`, `:keys`, `:prefixes`, `:ssec-keys`,
  `:versioned?`, `:part1-bytes`, `:part2-bytes`)."
  [seed & {:keys [iteration length keys prefixes ssec-keys versioned? part1-bytes part2-bytes]
           :or {iteration 0
                length 24
                keys default-ephyra-keys
                prefixes default-ephyra-prefixes
                ssec-keys [:k1 :k2]
                versioned? true
                part1-bytes 128
                part2-bytes 64}}]
  (let [mixed-seed (unchecked-add (long seed)
                                  (unchecked-multiply (long iteration) -7046029254386353131))
        rng (SplittableRandom. mixed-seed)
        keys-vec (vec keys)
        prefixes-vec (vec prefixes)
        ssec-vec (vec ssec-keys)]
    (loop [i 0
           known-keys []
           known-mpus []
           acc []]
      (if (>= i (long length))
        acc
        (let [choice (.nextInt rng 100)
              k (rng-nth rng keys-vec)
              use-ssec? (< (.nextInt rng 100) 45)
              kid (when use-ssec? (rng-nth rng ssec-vec))
              p-seed (inc (.nextInt rng 100000))
              op (cond
                   (< choice 24)
                   (let [zero? (or (= k "ephyra/zero") (< (.nextInt rng 100) 15))
                         sz (if zero? 0 (+ 32 (.nextInt rng 1024)))]
                     {:op :put
                      :key k
                      :payload-seed p-seed
                      :size sz
                      :ssec-key-id kid})

                   (< choice 38)
                   (let [checksum? (< (.nextInt rng 100) 50)
                         omit-ssec-on-complete? (and use-ssec? checksum? (< (.nextInt rng 100) 40))]
                     {:op :mpu-complete
                      :key k
                      :parts [{:part-number 1 :payload-seed p-seed :size part1-bytes}
                              {:part-number 2 :payload-seed (inc p-seed) :size part2-bytes}]
                      :reverse-order? (zero? (.nextInt rng 2))
                      :ssec-key-id kid
                      :checksum-algorithm (when checksum? "CRC32")
                      :complete-with-ssec? (not omit-ssec-on-complete?)})

                   (< choice 56)
                   (let [target-k (if (seq known-keys) (rng-nth rng known-keys) k)
                         wrong-key? (< (.nextInt rng 100) 15)]
                     {:op :get
                      :key target-k
                      :ssec-key-id (if wrong-key? :wrong-key kid)})

                   (< choice 72)
                   (let [target-k (if (seq known-mpus)
                                    (rng-nth rng known-mpus)
                                    (if (seq known-keys) (rng-nth rng known-keys) k))
                         suffix? (< (.nextInt rng 100) 30)]
                     (if suffix?
                       {:op :get-range
                        :key target-k
                        :suffix-bytes (+ 4 (.nextInt rng 32))
                        :ssec-key-id kid}
                       (let [seam-start (max 0 (- (long part1-bytes) 16))
                             seam-end (+ (long part1-bytes) 15)]
                         {:op :get-range
                          :key target-k
                          :range-spec [seam-start seam-end]
                          :ssec-key-id kid})))

                   (< choice 82)
                   {:op :delete
                    :key (if (seq known-keys) (rng-nth rng known-keys) k)}

                   (< choice 90)
                   (let [k1 (if (seq known-keys) (rng-nth rng known-keys) k)
                         k2 (rng-nth rng keys-vec)
                         absent "ephyra/nonexistent-key"]
                     ;; Intentionally duplicate and unorder keys to exercise BUG-NEW-1 batch locking.
                     {:op :batch-delete
                      :entries [{:key k1} {:key k2} {:key k1} {:key absent} {:key k2}]})

                   (< choice 97)
                   (let [pfx (rng-nth rng prefixes-vec)
                         use-delim? (< (.nextInt rng 100) 75)
                         sa (case pfx
                              "dir2/a/" (if (< (.nextInt rng 100) 50) "dir2/a/b/c/deep" "dir2/a/a")
                              "dir2/" "dir2/a"
                              nil)]
                     {:op :list-v2
                      :prefix pfx
                      :delimiter (when use-delim? "/")
                      :start-after sa
                      :max-keys (+ 1 (.nextInt rng 8))})

                   :else
                   {:op :list-versions
                    :prefix (rng-nth rng prefixes-vec)})
              known-keys' (if (#{:put :mpu-complete} (:op op))
                            (conj known-keys (:key op))
                            known-keys)
              known-mpus' (if (and (= :mpu-complete (:op op))
                                   (:complete-with-ssec? op true))
                            (conj known-mpus (:key op))
                            known-mpus)]
          (recur (inc i) known-keys' known-mpus' (conj acc op)))))))

;; ---------------------------------------------------------------------------
;; 3. Pure Functional `ddmin` Shrinker
;; ---------------------------------------------------------------------------

(defn- split-into-n
  "Partition vector `v` into `n` contiguous subvectors as evenly as possible."
  [v n]
  (let [len (count v)
        n (max 1 (min len (long n)))
        base (quot len n)
        rem-cnt (rem len n)]
    (loop [i 0
           offset 0
           chunks []]
      (if (>= i n)
        chunks
        (let [sz (+ base (if (< i rem-cnt) 1 0))]
          (recur (inc i)
                 (+ offset sz)
                 (conj chunks (subvec v offset (+ offset sz)))))))))

(defn- without-chunk
  [v chunks idx]
  (let [before (apply concat (subvec chunks 0 idx))
        after (apply concat (subvec chunks (inc idx)))]
    (into (vec before) after)))

(defn shrink-ops-with-stats
  "Minimize a failing operation vector `ops` using Delta Debugging (`ddmin`)
  against `(failing-pred candidate-ops)`. Returns
  `{:minimal-ops [...] :initial-count ... :final-count ... :evaluations ... :reduction-ratio ...}`."
  ([ops failing-pred]
   (shrink-ops-with-stats ops failing-pred {}))
  ([ops failing-pred {:keys [max-evals] :or {max-evals 5000}}]
   (let [ops-vec (vec ops)
         initial-count (count ops-vec)
         evals (atom 0)
         test-cand (fn [cand]
                     (when (< @evals (long max-evals))
                       (swap! evals inc)
                       (boolean (failing-pred cand))))]
     (cond
       (not (test-cand ops-vec))
       {:minimal-ops ops-vec
        :initial-count initial-count
        :final-count initial-count
        :evaluations @evals
        :reduction-ratio 0.0
        :precondition-failed? true}

       (test-cand [])
       {:minimal-ops []
        :initial-count initial-count
        :final-count 0
        :evaluations @evals
        :reduction-ratio (if (pos? initial-count) 1.0 0.0)}

       (<= initial-count 1)
       {:minimal-ops ops-vec
        :initial-count initial-count
        :final-count initial-count
        :evaluations @evals
        :reduction-ratio 0.0}

       :else
       (let [minimal
             (loop [cur ops-vec
                    n 2]
               (let [len (count cur)]
                 (if (or (<= len 1) (>= @evals (long max-evals)))
                   cur
                   (let [chunks (split-into-n cur n)
                         chunk-hit (when (> (count chunks) 1)
                                     (some (fn [c]
                                             (when (and (< (count c) len) (test-cand c))
                                               c))
                                           chunks))]
                     (if chunk-hit
                       (recur chunk-hit 2)
                       (let [comp-hit (when (> (count chunks) 1)
                                        (some (fn [idx]
                                                (let [comp-v (without-chunk cur chunks idx)]
                                                  (when (and (seq comp-v)
                                                             (< (count comp-v) len)
                                                             (test-cand comp-v))
                                                    comp-v)))
                                              (range (count chunks))))]
                         (cond
                           comp-hit
                           (recur comp-hit (max 2 (dec n)))

                           (< n len)
                           (recur cur (min len (* 2 n)))

                           :else
                           cur)))))))]
         {:minimal-ops minimal
          :initial-count initial-count
          :final-count (count minimal)
          :evaluations @evals
          :reduction-ratio (if (pos? initial-count)
                             (- 1.0 (/ (double (count minimal)) (double initial-count)))
                             0.0)})))))

(defn shrink-ops
  "Pure-functional `ddmin` operation-sequence shrinker. Minimizes `ops` under
  `failing-pred` and returns the minimal reproducing EDN vector."
  ([ops failing-pred]
   (:minimal-ops (shrink-ops-with-stats ops failing-pred)))
  ([ops failing-pred opts]
   (:minimal-ops (shrink-ops-with-stats ops failing-pred opts))))

;; ---------------------------------------------------------------------------
;; 4. Pure Functional S3 Reference State-Machine Oracle
;; ---------------------------------------------------------------------------

(defn initial-model
  "Create an empty S3 reference state-machine model."
  [& {:keys [versioned?] :or {versioned? true}}]
  {:versioned? (boolean versioned?)
   :next-seq 0
   :objects {}})

(defn- latest-entry
  [model key]
  (peek (get-in model [:objects key])))

(defn- find-version-entry
  [model key version-id]
  (let [stack (get-in model [:objects key])]
    (if version-id
      (first (filter #(= version-id (:version-id %)) (rseq (vec stack))))
      (peek stack))))

(defn- live-object-entries
  "Return sorted `[key entry]` pairs for keys whose latest version is a live `:object`."
  [model]
  (->> (:objects model)
       (keep (fn [[k stack]]
               (let [top (peek stack)]
                 (when (= :object (:kind top))
                   [k top]))))
       (sort-by first)
       vec))

(defn expected-list-v2
  "Pure reference oracle for S3 `ListObjectsV2` with `:prefix`, `:delimiter`,
  `:start-after`, and `:max-keys`.
  Strictly matches AWS S3 & RustFS `crates/ecstore/src/store/list_objects.rs`:
  1. Filter live keys by `:prefix`.
  2. Fold keys containing `:delimiter` after `:prefix` into `CommonPrefixes`.
  3. Filter BOTH direct keys and folded `CommonPrefixes` strictly by `> :start-after`
     in lexicographical UTF-8 order (folding BEFORE `StartAfter`).
  4. Apply `:max-keys` pagination limit across the merged sorted key/prefix stream."
  [model {:keys [prefix delimiter start-after max-keys]}]
  (let [pfx (or prefix "")
        delim (when (and (string? delimiter) (not (str/blank? delimiter))) delimiter)
        sa (when (and (string? start-after) (not (str/blank? start-after))) start-after)
        entries (live-object-entries model)
        matching (filter (fn [[k _]] (str/starts-with? k pfx)) entries)
        {:keys [direct prefixes]}
        (reduce (fn [{:keys [direct prefixes] :as acc} [k obj]]
                  (if delim
                    (let [tail (subs k (count pfx))
                          idx (str/index-of tail delim)]
                      (if (some? idx)
                        (let [cp (str pfx (subs tail 0 (+ idx (count delim))))]
                          (update acc :prefixes conj cp))
                        (update acc :direct conj [k obj])))
                    (update acc :direct conj [k obj])))
                {:direct [] :prefixes (sorted-set)}
                matching)
        filtered-direct (cond->> direct
                          sa (filter (fn [[k _]] (pos? (compare k sa)))))
        filtered-prefixes (cond->> (vec prefixes)
                            sa (filter (fn [cp] (pos? (compare cp sa)))))
        combined (sort-by :sort-key
                          (concat
                           (map (fn [[k obj]] {:kind :key :sort-key k :key k :size (:size obj) :etag (:etag obj)})
                                filtered-direct)
                           (map (fn [cp] {:kind :prefix :sort-key cp :prefix cp})
                                filtered-prefixes)))
        limit (when (and (number? max-keys) (pos? (long max-keys))) (long max-keys))
        truncated? (boolean (and limit (> (count combined) limit)))
        page (if limit (take limit combined) combined)]
    {:status 200
     :keys (mapv :key (filter #(= :key (:kind %)) page))
     :common-prefixes (mapv :prefix (filter #(= :prefix (:kind %)) page))
     :truncated? truncated?}))

(defn expected-list-versions
  "Pure reference oracle for S3 `ListObjectVersions` (optional `:prefix`)."
  [model {:keys [prefix]}]
  (let [pfx (or prefix "")
        stacks (->> (:objects model)
                    (filter (fn [[k _]] (str/starts-with? k pfx)))
                    (sort-by first))
        versions (vec
                  (for [[k stack] stacks
                        :let [top-idx (dec (count stack))]
                        [idx entry] (map-indexed vector stack)
                        :when (= :object (:kind entry))]
                    {:key k
                     :version-id (:version-id entry)
                     :latest? (= idx top-idx)
                     :etag (:etag entry)}))
        markers (vec
                 (for [[k stack] stacks
                       :let [top-idx (dec (count stack))]
                       [idx entry] (map-indexed vector stack)
                       :when (= :delete-marker (:kind entry))]
                   {:key k
                    :version-id (:version-id entry)
                    :latest? (= idx top-idx)}))]
    {:status 200
     :versions versions
     :delete-markers markers}))

(defn- check-ssec-read
  [entry supplied-ssec-key]
  (let [stored (:ssec-key-id entry)]
    (cond
      (and (some? stored) (nil? supplied-ssec-key))
      {:status 400 :code "InvalidRequest"}

      (and (some? stored) (not= stored supplied-ssec-key))
      {:status 400
       :code "InvalidRequest"
       :accepted-statuses #{400 403}
       :accepted-codes #{"InvalidRequest" "AccessDenied"}
       :accepted-outcomes #{{:status 400 :code "InvalidRequest"}
                            {:status 403 :code "AccessDenied"}}}

      (and (nil? stored) (some? supplied-ssec-key))
      {:status 400 :code "InvalidRequest"}

      :else
      nil)))

(defn- apply-put-entry
  [model k ^bytes payload ssec-key-id observed]
  (let [seq-n (inc (long (:next-seq model 0)))
        vid (or (:version-id observed)
                (if (:versioned? model) (str "v-" seq-n) "null"))
        sha (s3/sha256-hex payload)
        etag (or (:etag observed) (subs sha 0 32))
        entry {:kind :object
               :version-id vid
               :bytes payload
               :size (alength payload)
               :sha256 sha
               :etag etag
               :ssec-key-id ssec-key-id}
        model' (assoc model :next-seq seq-n)
        model'' (if (:versioned? model')
                  (update-in model' [:objects k] (fnil conj []) entry)
                  (assoc-in model' [:objects k] [entry]))]
    [model'' {:status 200
              :version-id vid
              :etag etag
              :sha256 sha
              :size (alength payload)
              :ssec-key-id ssec-key-id}]))

(defn- apply-delete-entry
  [model k version-id observed]
  (let [stack (vec (get-in model [:objects k] []))]
    (if (:versioned? model)
      (if version-id
        (let [existed? (boolean (some #(= version-id (:version-id %)) stack))
              new-stack (vec (remove #(= version-id (:version-id %)) stack))
              model' (if (seq new-stack)
                       (assoc-in model [:objects k] new-stack)
                       (update model :objects dissoc k))]
          [model' {:status 204
                   :key k
                   :version-id version-id
                   :deleted? existed?}])
        (let [seq-n (inc (long (:next-seq model 0)))
              dm-vid (or (:version-id observed) (str "dm-" seq-n))
              dm {:kind :delete-marker :version-id dm-vid}
              model' (-> model
                         (assoc :next-seq seq-n)
                         (update-in [:objects k] (fnil conj []) dm))]
          [model' {:status 204
                   :key k
                   :version-id dm-vid
                   :delete-marker? true}]))
      (let [model' (update model :objects dissoc k)]
        [model' {:status 204 :key k :delete-marker? false}]))))

(defn step-model
  "Pure state-machine transition `[next-model expected]` for `op` (with optional
  `observed` map so real server-assigned `:version-id` / `:etag` values can be
  anchored during trace verification)."
  ([model op]
   (step-model model op nil))
  ([model op observed]
   (case (:op op)
     :put
     (let [{:keys [key ssec-key-id if-match if-none-match]} op
           top (latest-entry model key)
           live-top (when (= :object (:kind top)) top)]
       (cond
         (and (= "*" if-none-match) (some? live-top))
         [model {:status 412 :code "PreconditionFailed"}]

         (and (some? if-match) (nil? live-top))
         [model {:status 404 :code "NoSuchKey"}]

         (and (some? if-match) (not= (s3/normalize-etag if-match) (:etag live-top)))
         [model {:status 412 :code "PreconditionFailed"}]

         :else
         (apply-put-entry model key (op-payload-bytes op) ssec-key-id observed)))

     :mpu-complete
     (let [{:keys [key parts ssec-key-id checksum-algorithm complete-with-ssec?]
            :or {complete-with-ssec? true}} op]
       (cond
         ;; AWS S3 & RustFS reject CompleteMultipartUpload without SSE-C customer key
         ;; when the multipart upload combines SSE-C with an additional checksum.
         (and (some? ssec-key-id) (some? checksum-algorithm) (false? complete-with-ssec?))
         [model {:status 400 :code "InvalidRequest"}]

         (and (some? ssec-key-id) (false? complete-with-ssec?))
         [model {:status 400 :code "InvalidRequest"}]

         :else
         (let [assembled (mpu-assembled-bytes parts)]
           (apply-put-entry model key assembled ssec-key-id observed))))

     :get
     (let [{:keys [key version-id ssec-key-id]} op
           entry (find-version-entry model key version-id)]
       (cond
         (nil? entry)
         [model {:status 404 :code (if version-id "NoSuchVersion" "NoSuchKey")}]

         (= :delete-marker (:kind entry))
         [model (if version-id
                  {:status 405 :code "MethodNotAllowed"}
                  {:status 404 :code "NoSuchKey"})]

         :else
         (if-let [ssec-err (check-ssec-read entry ssec-key-id)]
           [model ssec-err]
           [model {:status 200
                   :version-id (:version-id entry)
                   :length (:size entry)
                   :sha256 (:sha256 entry)}])))

     :get-range
     (let [{:keys [key version-id ssec-key-id range-spec suffix-bytes]} op
           entry (find-version-entry model key version-id)]
       (cond
         (nil? entry)
         [model {:status 404 :code (if version-id "NoSuchVersion" "NoSuchKey")}]

         (= :delete-marker (:kind entry))
         [model (if version-id
                  {:status 405 :code "MethodNotAllowed"}
                  {:status 404 :code "NoSuchKey"})]

         :else
         (if-let [ssec-err (check-ssec-read entry ssec-key-id)]
           [model ssec-err]
           (let [n (long (:size entry))
                 ^bytes data (:bytes entry)]
             (cond
               (some? suffix-bytes)
               (let [sb (long suffix-bytes)]
                 (if (or (zero? n) (<= sb 0))
                   [model {:status 416 :code "InvalidRange"}]
                   (let [start (max 0 (- n sb))
                         end (dec n)
                         slice (Arrays/copyOfRange data (int start) (int (inc end)))]
                     [model {:status 206
                             :version-id (:version-id entry)
                             :length (alength slice)
                             :content-range (format "bytes %d-%d/%d" start end n)
                             :sha256 (s3/sha256-hex slice)}])))

               (sequential? range-spec)
               (let [[raw-start raw-end] range-spec
                     start (long raw-start)
                     end (long raw-end)]
                 (if (or (zero? n) (neg? start) (>= start n) (> start end))
                   [model {:status 416 :code "InvalidRange"}]
                   (let [actual-end (min end (dec n))
                         slice (Arrays/copyOfRange data (int start) (int (inc actual-end)))]
                     [model {:status 206
                             :version-id (:version-id entry)
                             :length (alength slice)
                             :content-range (format "bytes %d-%d/%d" start actual-end n)
                             :sha256 (s3/sha256-hex slice)}])))

               :else
               (throw (ex-info "Invalid :get-range op; expected :suffix-bytes or :range-spec."
                               {:op op})))))))

     :delete
     (apply-delete-entry model (:key op) (:version-id op) observed)

     :batch-delete
     ;; Duplicate/unordered entries in a single DeleteObjects batch must never
     ;; self-deadlock. In versioned buckets, each unversioned entry (`version-id`
     ;; nil) pushes its own DeleteMarker, whereas explicit `[key version-id]`
     ;; pairs (and unversioned-bucket deletes) are idempotent and deduplicated.
     (let [entries (:entries op)
           versioned? (boolean (:versioned? model))
           targets (first
                    (reduce (fn [[acc seen] {:keys [key version-id]}]
                              (let [pair [key version-id]]
                                (if (and versioned? (nil? version-id))
                                  [(conj acc pair) seen]
                                  (if (contains? seen pair)
                                    [acc seen]
                                    [(conj acc pair) (conj seen pair)]))))
                            [[] #{}]
                            entries))
           [model' deleted-records]
           (reduce (fn [[m dels] [k vid]]
                     (let [[m' res] (apply-delete-entry m k vid nil)]
                       [m' (conj dels res)]))
                   [model []]
                   targets)]
       [model' {:status 200
                :errors []
                :deleted-keys (set (map :key deleted-records))}])

     :list-v2
     [model (expected-list-v2 model op)]

     :list-versions
     [model (expected-list-versions model op)]

     (throw (ex-info "Unknown Ephyra model operation." {:op op})))))

(defn observed-matches?
  "Compare an `observed` S3 outcome map against `expected` from `step-model`."
  [op expected observed]
  (let [exp-status (:status expected)
        obs-status (:status observed)
        accepted-outcomes (:accepted-outcomes expected)
        accepted-statuses (cond
                            (seq accepted-outcomes) (into #{} (map :status) accepted-outcomes)
                            (seq (:accepted-statuses expected)) (set (:accepted-statuses expected))
                            (some? exp-status) #{exp-status}
                            :else #{})
        status-ok? (contains? accepted-statuses obs-status)
        expected-codes (cond
                         (seq accepted-outcomes)
                         (into #{} (keep #(when (= obs-status (:status %)) (:code %))) accepted-outcomes)

                         (seq (:accepted-codes expected))
                         (set (:accepted-codes expected))

                         (:code expected)
                         #{(:code expected)}

                         :else #{})]
    (cond
      (nil? observed)
      {:ok? false :reason :missing-observed}

      (not status-ok?)
      {:ok? false
       :reason :status-mismatch
       :expected-status (if (> (count accepted-statuses) 1) accepted-statuses exp-status)
       :observed-status obs-status
       :expected expected
       :observed observed}

      (and (number? obs-status)
           (>= (long obs-status) 400)
           (seq expected-codes)
           (some? (:code observed))
           (not (contains? expected-codes (:code observed))))
      {:ok? false
       :reason :error-code-mismatch
       :expected-code (if (> (count expected-codes) 1) expected-codes (first expected-codes))
       :observed-code (:code observed)}

      (and (= :get (:op op)) (= 200 exp-status)
           (not= (:sha256 expected) (:sha256 observed)))
      {:ok? false
       :reason :sha256-mismatch
       :expected-sha256 (:sha256 expected)
       :observed-sha256 (:sha256 observed)}

      (and (= :get-range (:op op)) (= 206 exp-status)
           (or (not= (:sha256 expected) (:sha256 observed))
               (and (:content-range observed)
                    (not= (:content-range expected) (:content-range observed)))))
      {:ok? false
       :reason :range-mismatch
       :expected (select-keys expected [:sha256 :length :content-range])
       :observed (select-keys observed [:sha256 :length :content-range])}

      (and (= :batch-delete (:op op))
           (or (seq (:errors observed))
               (:deadlock-suspected? observed)))
      {:ok? false
       :reason :batch-delete-failure
       :observed observed}

      (and (= :list-v2 (:op op))
           (let [exp-trunc? (boolean (:truncated? expected))
                 obs-trunc-mismatch? (if (contains? observed :truncated?)
                                       (not= exp-trunc? (:truncated? observed))
                                       exp-trunc?)]
             (or (not= (:keys expected) (vec (:keys observed)))
                 (not= (:common-prefixes expected) (vec (:common-prefixes observed)))
                 obs-trunc-mismatch?)))
      {:ok? false
       :reason :list-v2-mismatch
       :expected (select-keys expected [:keys :common-prefixes :truncated?])
       :observed (select-keys observed [:keys :common-prefixes :truncated?])}

      (and (= :list-versions (:op op))
           (let [exp-keys (frequencies (map (juxt :key :latest?) (:versions expected)))
                 obs-keys (frequencies (map (juxt :key :latest?) (:versions observed)))
                 exp-dms (frequencies (map (juxt :key :latest?) (:delete-markers expected)))
                 obs-dms (frequencies (map (juxt :key :latest?) (:delete-markers observed)))]
             (or (not= exp-keys obs-keys)
                 (not= exp-dms obs-dms))))
      {:ok? false
       :reason :list-versions-mismatch
       :expected expected
       :observed observed}

      :else
      {:ok? true})))

(defn verify-trace
  "Verify a trace of `{:op op-map :observed observed-map}` against the pure S3
  reference state-machine starting from `initial-state`.
  Returns `{:valid? bool :steps int :failures [...] :final-model ...}`."
  [initial-state trace]
  (loop [idx 0
         model initial-state
         remaining trace
         failures []]
    (if-let [entry (first remaining)]
      (let [op (or (:op-spec entry) (if (map? (:op entry)) (:op entry) entry))
            observed (:observed entry)
            [model' expected] (step-model model op observed)
            verdict (observed-matches? op expected observed)
            failures' (if (:ok? verdict)
                        failures
                        (conj failures (assoc verdict :step idx :op op)))]
        (recur (inc idx) model' (rest remaining) failures'))
      {:valid? (empty? failures)
       :steps idx
       :failures failures
       :final-model model})))
