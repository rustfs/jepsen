(ns rustfs.jepsen.overwrite-fixture-test
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.test :refer [deftest is testing]]
            [jepsen.control :as c]
            [rustfs.jepsen.storage-workloads :as stw])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.security MessageDigest]))

(defn- run-bash [_ _ script]
  (let [{:keys [exit out err]} (shell/sh "bash" "-c" (str "umask 077\n" script))]
    (when-not (zero? exit) (throw (ex-info "Fixture command failed" {:stderr err :exit exit})))
    out))

(defn- local-nodes [test nodes f]
  (into {} (for [node nodes] [node (f test node)])))

(defn- digest [s]
  (seq (.digest (MessageDigest/getInstance "SHA-256") (.getBytes ^String s "UTF-8"))))

(deftest overwrite-split-on-real-files
  (let [root (.toFile (Files/createTempDirectory "overwrite-" (make-array FileAttribute 0)))
        dir #(io/file root (str "data" %))
        obj #(io/file (dir %) "bucket" "key")
        slots (mapv (fn [i] {:node "n1" :drive-idx i :dir (str (dir i))}) [1 2])
        scan #(#'stw/scan-overwrite-residue! {} slots "bucket" "key")
        snapshot! #(#'stw/snapshot-gen-on-slots! {} slots "bucket" "key" %)
        uuid #(format "00000000-0000-0000-0000-%012d" %)
        stage! #(#'stw/stage-overwrite-split! {} [(first slots)] [(last slots)] "bucket" "key"
                                              {:live-gen "v2" :surviving-gen "v1" :backup-gen "v1"
                                               :write-receipt? %})]
    (try
      (with-redefs [c/on-nodes local-nodes c/exec run-bash]
        (testing "missing metadata and absent shards cannot create a usable snapshot"
          (is (thrown? Exception (snapshot! "v1")))
          (doseq [i [1 2]] (.mkdirs (obj i)) (spit (io/file (obj i) "xl.meta") "m1"))
          (is (thrown? Exception (snapshot! "v1"))))
        (doseq [version [1 2]]
          (doseq [i [1 2]]
            (let [part (io/file (obj i) (uuid version) "part.1")]
              (io/make-parents part)
              (spit part (str "shard-" version "-" i))
              (spit (io/file (obj i) "xl.meta") (str "m" version))))
          (when (= 2 version)
            (is (thrown? Exception (snapshot! "v2")) "ambiguous generations")
            (doseq [i [1 2]] (io/delete-file (io/file (obj i) (uuid 1) "part.1"))))
          (snapshot! (str "v" version)))
        (let [backup (io/file (obj 1) (uuid 1))
              receipt (io/file backup "xl.meta.overwrite-aborted")]
          (stage! true)
          (is (= "m2" (slurp (io/file (obj 1) "xl.meta"))))
          (is (= "m1" (slurp (io/file (obj 2) "xl.meta"))))
          (is (= "m1" (slurp (io/file backup "xl.meta.bkp"))))
          (is (= "shard-1-1" (slurp (io/file backup "part.1"))))
          (is (= "shard-1-2" (slurp (io/file (obj 2) (uuid 1) "part.1"))))
          (is (= (concat (digest "m2") (digest "m1")) (seq (Files/readAllBytes (.toPath receipt)))))
          (let [residue (scan)]
            (is (:residue-checked? residue))
            (is (= [(str "n1:" receipt)] (:residual-receipt-files residue)))
            (is (= [(str "n1:" (io/file backup "xl.meta.bkp"))] (:residual-backup-files residue))))
          (stage! false)
          (is (not (.exists receipt)))
          (is (empty? (:residual-receipt-files (scan))))
          (io/delete-file (io/file (obj 2) "xl.meta"))
          (is (false? (:residue-checked? (scan))) "a missing drive cannot pass as clean")
          (io/delete-file (io/file root ".jepsen-ovr-snaps/bucket/key/d1/v1" (uuid 1) "part.1"))
          (is (thrown? Exception (stage! true)))))
      (finally (doseq [file (reverse (file-seq root))] (io/delete-file file))))))

(deftest overwrite-requires-every-node-and-drive
  (let [test {:topology :2x2 :nodes ["n1" "n2"]}
        slots (#'stw/cluster-drive-slots test)
        scan #(#'stw/scan-overwrite-residue! test % "b" "k")]
    (with-redefs [c/on-nodes (constantly {"n1" "" "n2" ""})]
      (is (:residue-checked? (scan slots)))
      (doseq [bad [[] (rest slots) (conj slots (first slots))]]
        (is (false? (:residue-checked? (scan bad))))))
    (doseq [response [(constantly {"n1" ""}) (fn [& _] (throw (ex-info "ssh failed" {})))]]
      (with-redefs [c/on-nodes response]
        (is (thrown? Exception (#'stw/snapshot-gen-on-slots! test slots "b" "k" "v1")))
        (let [result (scan slots)]
          (is (false? (:residue-checked? result)))
          (is (seq (:residue-errors result))))))))
