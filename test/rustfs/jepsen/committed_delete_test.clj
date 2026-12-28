(ns rustfs.jepsen.committed-delete-test
  "Observe restart recovery of a committed delete with one stranded shard (#11012)."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.s3 :as s3])
  (:import [java.nio.file Files LinkOption]
           [java.security MessageDigest]
           [java.util UUID]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(def ^:private object-key "committed-delete-backup")

(defn- absent? [file]
  (Files/notExists (.toPath file) (into-array LinkOption [LinkOption/NOFOLLOW_LINKS])))

(defn- drive-state [root tx]
  (let [dir (io/file root tx)
        prepared (admin/parse-json-body (slurp (io/file dir "delete-prepared")))
        receipt (admin/parse-json-body (slurp (io/file dir "delete-quorum-committed")))
        journal (get receipt "journal" receipt)
        finished (if (contains? receipt "journal") (receipt "finished") false)
        data-id (first (journal "data_dirs"))
        data (io/file root (str (UUID/fromString data-id)))
        marker (io/file dir "delete-commit-finished")]
    (when (and (= prepared journal)
               (= tx (journal "transaction"))
               (= object-key (journal "object"))
               (= (.getName (.getParentFile root)) (journal "volume"))
               (= [data-id] (journal "data_dirs"))
               (not= tx data-id)
               (nil? (get journal "target_digest" :missing))
               (empty? (journal "predecessors"))
               (absent? (io/file root "xl.meta")))
      (cond
        (and (true? finished) (.isFile marker) (absent? data))
        [data-id :finished]

        (and (false? finished) (absent? marker)
             (.isFile (io/file data (str "recovery-delete-data." tx)))
             (every? #(or (= % "xl.meta.bkp") (= % (str "recovery-delete-data." tx))
                          (re-matches #"part\.[1-9][0-9]*" %))
                     (.list data))
             (.isFile (io/file data "part.1"))
             (= 32 (count (journal "original_digest"))))
        (let [backup (Files/readAllBytes (.toPath (io/file data "xl.meta.bkp")))
              digest (.digest (MessageDigest/getInstance "SHA-256") backup)]
          (when (and (pos? (alength backup))
                     (not= (mapv #(bit-and 255 %) digest) (mapv int (journal "original_digest"))))
            [data-id :stranded]))))))

(defn- fixture? [roots tx]
  (let [states (mapv #(drive-state % tx) roots)]
    (and (= 8 (count (distinct roots)))
         (apply = (map first states))
         (= {:finished 7 :stranded 1} (frequencies (map second states))))))

(defn- recovered? [roots]
  ;; An inaccessible mount or unreadable listing cannot establish absence.
  (every? (fn [root]
            (and (.isDirectory (.getParentFile root))
                 (or (absent? root) (= [] (some-> (.list root) vec)))))
          roots))

(defn- await-recovery [roots]
  (loop [remaining 180]
    (cond
      (not-every? #(absent? (io/file % "xl.meta")) roots) false
      (recovered? roots) true
      (zero? remaining) false
      :else (do (Thread/sleep 1000) (recur (dec remaining))))))

(defn- read-error [request]
  (try (request) :visible
       (catch S3Exception e (select-keys (s3/classify-exception e) [:status :code]))))

(deftest committed-delete-cross-peer-test
  (when-let [mounts (System/getenv "JEPSEN_COMMITTED_DELETE_DRIVES")]
    (let [bucket (System/getenv "JEPSEN_COMMITTED_DELETE_BUCKET")
          tx (str (UUID/fromString (System/getenv "JEPSEN_COMMITTED_DELETE_TX")))
          peers (str/split (or (System/getenv "JEPSEN_COMMITTED_DELETE_ENDPOINTS") "") #"," -1)
          opts {:access-key (System/getenv "AWS_ACCESS_KEY_ID")
                :secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")
                :timeout-ms 10000}]
      (when (is (and (= 4 (count peers) (count (distinct peers)))
                     (every? #(re-matches #"https?://[^/?#@\s]+" %) peers)
                     (every? #(not (str/blank? %)) ((juxt :access-key :secret-key) opts))
                     (re-matches #"jepsen-delete-residue-[a-z0-9-]{1,40}" (or bucket ""))))
        (let [roots (mapv #(.getCanonicalFile (io/file % bucket object-key)) (str/split mounts #"," -1))]
          (when (is (fixture? roots tx))
            (println "Fixture verified. Start the four test nodes now.")
            (when (is (await-recovery roots) "Expected physical cleanup on all eight drives")
              (doseq [peer peers]
                (with-open [client (s3/make-client (assoc opts :endpoint peer))]
                  (is (= 404 (:status (read-error #(s3/head-object! client bucket object-key)))))
                  (is (= {:status 404 :code "NoSuchKey"}
                         (read-error #(s3/get-object! client bucket object-key))))))
              (is (recovered? roots)))))))))

(deftest committed-delete-physical-evidence-test
  (let [tmp (.toFile (Files/createTempDirectory "delete-recovery" (make-array java.nio.file.attribute.FileAttribute 0)))
        roots (mapv #(io/file tmp (str %) "bucket" object-key) (range 8))
        tx (str (UUID/randomUUID))
        data-id (str (UUID/randomUUID))
        journal (str "{\"transaction\":\"" tx "\",\"volume\":\"bucket\",\"object\":\"" object-key
                     "\",\"data_dirs\":[\"" data-id "\"],\"target_digest\":null,\"original_digest\":["
                     (str/join "," (repeat 32 0)) "]}")
        data (io/file (first roots) data-id)
        marker (io/file data (str "recovery-delete-data." tx))]
    (try
      (doseq [root roots]
        (.mkdirs (io/file root tx))
        (spit (io/file root tx "delete-prepared") journal)
        (let [finished (not= (first roots) root)]
          (spit (io/file root tx "delete-quorum-committed")
                (str "{\"journal\":" journal ",\"finished\":" finished "}"))
          (when finished (spit (io/file root tx "delete-commit-finished") ""))))
      (.mkdirs data)
      (spit (io/file data "part.1") "shard")
      (spit (io/file data "xl.meta.bkp") "stale")
      (testing "A foreign marker disqualifies a fixture even if the expected marker also exists"
        (let [foreign (io/file data (str "recovery-delete-data." (UUID/randomUUID)))]
          (spit foreign "")
          (is (not (fixture? roots tx)))
          (spit marker "")
          (is (not (fixture? roots tx)))
          (io/delete-file foreign)))
      (is (fixture? roots tx))
      (is (not (fixture? (assoc roots 7 (roots 6)) tx)))
      (is (not (recovered? roots)))
      (testing "Current metadata on any peer invalidates the fixture"
        (let [live (io/file (last roots) "xl.meta")]
          (spit live "live")
          (is (not (fixture? roots tx)))
          (io/delete-file live)))
      (testing "A stale directory alone still fails after all receipts disappear"
        (doseq [root roots file (reverse (file-seq (io/file root tx)))] (io/delete-file file))
        (is (not (recovered? roots)))
        (doseq [file (reverse (file-seq data))] (io/delete-file file))
        (is (await-recovery roots))
        (spit (io/file (last roots) "xl.meta") "resurrected")
        (is (not (await-recovery roots))))
      (finally (doseq [file (reverse (file-seq tmp))] (io/delete-file file))))))
