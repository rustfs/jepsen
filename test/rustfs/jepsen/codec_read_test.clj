(ns rustfs.jepsen.codec-read-test
  "rustfs/rustfs#11037. Set JEPSEN_CODEC_BINARY to run the same history against an isolated local server."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.io RandomAccessFile]
           [java.net ServerSocket]
           [java.nio.file Files]
           [java.util Arrays Random]
           [org.apache.http ConnectionClosedException]
           [software.amazon.awssdk.services.s3.model GetObjectRequest]))

(def ^:private mib (* 1024 1024))
(def ^:private size (* 64 mib))
(def ^:private bucket "jepsen-codec")

(defn- check-reads [digest healthy during recovered]
  (let [ops (for [[f v] [[:write digest] [:read healthy] [:read during] [:read recovered]]
                  type [:invoke (if (= :interrupted v) :fail :ok)]]
              {:process 0 :type type :f f :value (when (or (= :write f) (= :ok type)) v)})
        history (h/history (map-indexed #(assoc %2 :time %1 :index %1) ops))]
    (:valid? (checker/check (rcheck/linearizable-register-checker) {} history {}))))

(deftest a-good-final-read-cannot-hide-a-stale-success
  (is (true? (check-reads "new" "new" :interrupted "new")))
  (is (true? (check-reads "new" "new" "new" "new")))
  (is (false? (check-reads "new" "new" "mixed" "new"))))

(defn- read-digest [client key prefix ^bytes payload]
  ;; Only a premature EOF after the known-good prefix counts as a failed read.
  ;; Timeouts, missing objects, setup failures and short successful bodies must fail the test.
  (let [request (-> (GetObjectRequest/builder) (.bucket bucket) (.key key) .build)]
    (with-open [in (.getObject client request)]
      (let [head (.readNBytes in prefix)]
        (is (Arrays/equals head (Arrays/copyOf payload (int prefix))))
        (is (= size (.contentLength (.response in))))
        (try
          (s3/sha256-hex-chunks [head (.readAllBytes in)])
          (catch ConnectionClosedException _ :interrupted))))))

(defn- shard-files [root key part ^bytes payload]
  ;; Locate systematic data by payload, never by drive order. A 2+2 legacy
  ;; frame has a 32-byte bitrot digest and half of a 1 MiB stripe.
  (let [frame (+ 32 (quot mib 2))
        start (- size (if (= part 2) (* 4 mib) size))
        files (for [drive (range 4)
                    file (file-seq (io/file root (str "d" drive) bucket key))
                    :when (= (str "part." part) (.getName file))]
                file)
        classify (fn [file]
                   (with-open [f (RandomAccessFile. file "r")]
                     (let [sample (byte-array 64)]
                       (is (= (* frame (quot (- size start) mib)) (.length f)))
                       (.seek f 32)
                       (.readFully f sample)
                       (or (some (fn [offset]
                                   (when (Arrays/equals sample (Arrays/copyOfRange payload offset (+ offset 64)))
                                     offset))
                                 [start (+ start (quot mib 2))])
                           :parity))))
        slots (group-by classify files)]
    (when-not (= {start 1 (+ start (quot mib 2)) 1 :parity 2} (update-vals slots count))
      (throw (ex-info "Expected a complete 2+2 layout" {:key key :part part})))
    [(first (slots start)) (slots :parity)]))

(defn- exercise! [client root multipart?]
  (let [key (if multipart? "multipart" "plain")
        payload (byte-array size)
        split (* 60 mib)
        prefix (if multipart? split (quot size 2))]
    (.nextBytes (Random. 11037) payload)
    (if multipart?
      (let [id (s3/create-multipart! client bucket key)]
        (s3/complete-multipart! client bucket key id
                                [(s3/upload-part! client bucket key id 1 (Arrays/copyOf payload split))
                                 (s3/upload-part! client bucket key id 2 (Arrays/copyOfRange payload split size))]))
      (s3/put-object! client bucket key payload))
    (let [expected (s3/sha256-hex payload)
          read! #(read-digest client key prefix payload)
          healthy (read!)
          [data parity] (shard-files root key (if multipart? 2 1) payload)
          originals (into {} (for [file (cons data parity)] [file (Files/readAllBytes (.toPath file))]))
          half (quot (.length data) 2)]
      (is (= expected healthy))
      ;; Replay complete, checksum-valid frames at the same coding index.
      ;; Lose both reserves at part open for multipart, mid-stream for plain GET.
      (with-open [f (RandomAccessFile. data "rw")]
        (.seek f half)
        (.write f (originals data) 0 half))
      (doseq [file parity]
        (if multipart?
          (Files/delete (.toPath file))
          (with-open [f (RandomAccessFile. file "rw")]
            (.seek f half)
            (.write f (int (bit-xor 1 (aget ^bytes (originals file) half)))))))
      (let [during (read!)]
        (doseq [[file bytes] originals]
          (with-open [out (io/output-stream file)] (.write out ^bytes bytes)))
        (let [recovered (read!)]
          (is (= expected recovered))
          (is (true? (check-reads expected healthy during recovered)) (str key " observed " during)))))))

(defn- run-local-history! [binary rollout]
    (let [root (.toFile (Files/createTempDirectory "jepsen-codec-" (make-array java.nio.file.attribute.FileAttribute 0)))
          port (with-open [socket (ServerSocket. 0)] (.getLocalPort socket))
          addr (str "127.0.0.1:" port)
          opts {:bucket bucket :s3-port port :endpoint (str "http://" addr)
                :access-key "jepsen-test" :secret-key (str (random-uuid)) :timeout-ms 60000}
          drives (mapv #(str root "/d" %) (range 4))
          builder (doto (ProcessBuilder. (into [(.getCanonicalPath (io/file binary)) "server" "--address" addr
                                                 "--console-address" "127.0.0.1:0"] drives))
                    (.directory root)
                    (.inheritIO))]
      (doto (.environment builder)
        (.clear)
        (.putAll {"HOME" (str root) "RUSTFS_CONSOLE_ENABLE" "false" "RUSTFS_CHECK_UPDATE" "false"
                  "RUSTFS_OBS_LOG_DIRECTORY" (str root "/logs") "RUST_LOG" "warn"
                  "RUSTFS_ACCESS_KEY" (:access-key opts) "RUSTFS_SECRET_KEY" (:secret-key opts)
                  "RUSTFS_UNSAFE_BYPASS_DISK_CHECK" "true" "RUSTFS_SHARD_INTEGRITY_WRITE" "false"
                  "RUSTFS_OBJECT_DATA_CACHE_ENABLE" "false"
                  "RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE" "true"}))
      (when rollout (.put (.environment builder) "RUSTFS_GET_CODEC_STREAMING_ROLLOUT" rollout))
      (try
        (doseq [drive drives] (.mkdir (io/file drive)))
        (let [server (.start builder)]
          (try
            (db/wait-ready! opts "127.0.0.1")
            (with-open [client (s3/make-client opts)]
              (s3/ensure-bucket! client bucket)
              (testing "mid-read parity failures" (exercise! client root false))
              (testing "missing parity on part 2 open" (exercise! client root true)))
            (finally (.destroyForcibly server) (.waitFor server))))
        (finally (doseq [file (reverse (file-seq root))] (io/delete-file file))))))

(deftest local-codec-read-history
  (when-let [binary (System/getenv "JEPSEN_CODEC_BINARY")]
    (testing "default rollout" (run-local-history! binary nil))
    (testing "explicit legacy reader" (run-local-history! binary "off"))))
