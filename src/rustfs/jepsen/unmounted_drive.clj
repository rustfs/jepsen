(ns rustfs.jepsen.unmounted-drive
  "Regression for rustfs/rustfs#10047 using a real Linux mount on a test cluster."
  (:require [clojure.string :as str]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]))

(def ^:private guarded-dir (topo/data-dir 1))
(def ^:private other-dir (topo/data-dir 2))
(def ^:private backing-dir "/var/lib/rustfs/.jepsen-unmounted-drive")
(def ^:private fixture-source "jepsen-unmounted-drive")

(defn- mount-source! [dir]
  (str/trim (c/exec :sh :-ec "findmnt -nro SOURCE -M \"$1\" || test $? -eq 1" :sh dir)))

(defn- require-mount-source! [dir expected]
  (let [source (mount-source! dir)]
    (when-not (= expected source)
      (throw (ex-info "Unexpected mount at the Jepsen fixture path."
                      {:path dir :expected expected :actual source})))))

(defn- fixture []
  (reify db/DB
    (setup! [_ _test _node]
      (c/su
       (doseq [dir [backing-dir guarded-dir other-dir]]
         (c/exec :install :-d dir)
         (require-mount-source! dir ""))
       ;; The backing mount preserves the original volume contents while data1
       ;; exposes its writable empty fallback. Keep data2 on a distinct device.
       (c/exec :mount :-t :tmpfs :-o "size=64m" fixture-source backing-dir)
       (c/exec :mount :--bind backing-dir guarded-dir)
       (c/exec :mount :-t :tmpfs :-o "size=64m" fixture-source other-dir)))
    (teardown! [_ test node]
      (c/su
       (rdb/stop-node! test node)
       (doseq [dir [guarded-dir other-dir backing-dir]]
         (when (= fixture-source (mount-source! dir))
           (c/exec :umount dir)))))))

(defn- format-digest! []
  (first (str/split (c/exec :sha256sum (str guarded-dir "/.rustfs.sys/format.json")) #"\s+")))

(defn- fallback-entries! []
  ;; NUL separators preserve whitespace and newlines in Linux filenames.
  (let [paths (c/exec :find guarded-dir :-mindepth 1 :-maxdepth 1 :-print0)]
    (if (empty? paths)
      []
      (str/split paths #"\x00"))))

(defn- restart! [test node phase]
  (let [evidence
        (get (c/on-nodes
              test [node]
              (fn [test node]
                (c/su
                 (rdb/stop-node! test node)
                 (let [result
                       (case phase
                         :detach-restart
                         (do
                           (require-mount-source! guarded-dir fixture-source)
                           (let [sha (format-digest!)]
                             (c/exec :umount guarded-dir)
                             (require-mount-source! guarded-dir "")
                             ;; The fallback must be writable and empty for the fault to test startup.
                             (c/exec :chown rdb/daemon-user guarded-dir)
                             (c/sudo rdb/daemon-user (c/exec :test :-w guarded-dir))
                             (when-not (empty? (fallback-entries!))
                               (throw (ex-info "The drive fallback is not initially empty." {:node node})))
                             {:format-sha sha}))

                         :reattach-restart
                         (do
                           (require-mount-source! guarded-dir "")
                           (let [entries (fallback-entries!)]
                             (c/exec :mount :--bind backing-dir guarded-dir)
                             (require-mount-source! guarded-dir fixture-source)
                             {:format-sha (format-digest!)
                              :fallback-entries entries})))]
                   (rdb/start-node! test node)
                   result))))
             node)]
    (rdb/wait-ready! test node)
    evidence))

(def ^:private payloads
  (let [bytes (topo/non-inline-object-bytes :3x2)]
    {"unmounted-baseline" (s3/deterministic-payload-bytes 10047 bytes)
     "unmounted-degraded" (s3/deterministic-payload-bytes 10048 bytes)}))

(defrecord UnmountedDriveClient []
  client/Client
  (open! [this _test _node] this)
  (setup! [_ _test])
  (invoke! [_ test {:keys [f node object-key] :as op}]
    (if (#{:detach-restart :reattach-restart} f)
      (let [{:keys [fallback-entries] :as evidence} (restart! test node f)]
        (assoc op :type (if (seq fallback-entries) :fail :ok) :value evidence))
      (let [conn (s3/make-client {:endpoint (topo/endpoint-url node (:s3-port test))
                                 :access-key (:access-key test)
                                 :secret-key (:secret-key test)
                                 :timeout-ms (:request-timeout-ms test)})
            bucket (:bucket test)]
        (try
          (case f
            :seed (do (s3/ensure-bucket! conn bucket :versioned? false)
                      (s3/put-object! conn bucket object-key (payloads object-key))
                      (assoc op :type :ok))
            :degraded-write (do (s3/put-object! conn bucket object-key (payloads object-key))
                                (assoc op :type :ok))
            (let [expected (s3/sha256-hex (payloads object-key))
                  actual (:sha256 (s3/get-object! conn bucket object-key))]
              (assoc op :type (if (= expected actual) :ok :fail)
                     :value {:expected-sha expected :actual-sha actual})))
          (finally
            (s3/close-client! conn))))))
  (teardown! [_ _test])
  (close! [_ _test]))

(defn- expected-ops [[target survivor :as nodes]]
  (concat [{:f :seed :node target :object-key "unmounted-baseline"}
           {:f :detach-restart :node target}
           {:f :degraded-read :node target :object-key "unmounted-baseline"}
           {:f :degraded-write :node target :object-key "unmounted-degraded"}
           {:f :degraded-read :node survivor :object-key "unmounted-degraded"}
           {:f :reattach-restart :node target}]
          (for [node nodes
                object-key (sort (keys payloads))]
            {:f :recovered-read :node node :object-key object-key})))

(defn- mount-checker [nodes]
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [events (filterv #(= :ok (:type %)) history)
            actual (mapv #(select-keys % [:f :node :object-key]) events)
            expected (vec (expected-ops nodes))
            format-before (some #(when (= :detach-restart (:f %)) (get-in % [:value :format-sha])) events)
            format-after (some #(when (= :reattach-restart (:f %)) (get-in % [:value :format-sha])) events)
            same-format? (and (string? format-before) (boolean (re-matches #"[0-9a-f]{64}" format-before))
                              (= format-before format-after))]
        {:valid? (and (= expected actual) same-format?)
         :expected expected
         :successful actual
         :same-format? same-format?}))))

(defn workload [{:keys [nodes topology pools faults]}]
  (when-not (and (= :3x2 topology) (= 1 pools) (empty? faults))
    (throw (ex-info "Use --topology 3x2 --pools 1 --faults none for the unmounted drive workload."
                    {:topology topology :pools pools :faults faults})))
  {:client (->UnmountedDriveClient)
   :db-fixture (fixture)
   :db-env {:RUSTFS_HEAL_REPLACEMENT_MOUNT_ROOTS guarded-dir}
   :phased-generator-fn (fn [_test _nemesis _recovery]
                          (gen/clients
                           (apply gen/phases
                                  (map #(gen/once (assoc % :type :invoke)) (expected-ops nodes)))))
   :checker (mount-checker nodes)})
