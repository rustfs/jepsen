(ns rustfs.jepsen.nemesis-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [jepsen.db :as db]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gtest]
            [jepsen.nemesis :as nemesis]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.nemesis :as rnem]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads]))

(deftest restart-all-probes-each-ready-node-once
  (let [events (atom [])
        nodes ["n1" "n2"]
        test {:nodes nodes :topology :3x2 :workload :slow-lock-rpc-h2-chaos
              :faults #{:crash-all} :bucket "test-bucket"
              :db (reify db/Kill
                    (kill! [_ _ _] :killed)
                    (start! [_ _ node] (swap! events conj [:start node]) :started))}]
    (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                  admin/make-http-client (constantly nil)
                  admin/admin-request! (fn [{:keys [endpoint path]}]
                                         (swap! events conj [path endpoint])
                                         {:status 200})
                  s3/make-client :endpoint
                  s3/close-client! (constantly nil)
                  s3/list-objects! (fn [endpoint bucket & _]
                                     (swap! events conj [:list endpoint bucket])
                                     (when (= "http://n2:9000" endpoint)
                                       (throw (ex-info "unavailable" {}))))
                  s3/classify-exception (constantly {:status 503 :code "ServiceUnavailable"})]
      (let [res (nemesis/invoke! (rnem/crash-all-nemesis) test {:f :restart-all})]
        (is (= {"n1" :started "n2" :started} (:value res)))
        (is (= :ok (get-in res [:node-readiness "n1" :list])))
        (is (= {:status 503 :code "ServiceUnavailable"} (get-in res [:node-readiness "n2" :error])))
        (is (= [[:start "n1"] [:start "n2"]
                ["/health/ready" "http://n1:9000"] [:list "http://n1:9000" "test-bucket"]
                ["/health/ready" "http://n2:9000"] [:list "http://n2:9000" "test-bucket"]]
               @events)))
      (reset! events [])
      (let [mixed (update test :faults conj :slow-lock-peer)
            res (nemesis/invoke! (rnem/crash-all-nemesis) mixed {:f :restart-all})]
        (is (nil? (:node-readiness res)))
        (is (= [[:start "n1"] [:start "n2"]] @events))))))

(deftest only-requested-faults-are-installed
  (let [opts {:db (rdb/db) :nodes ["n1" "n2" "n3"]}]
    (testing "none has no nemesis operations or cleanup"
      (let [pkg (rnem/build-nemesis-package (assoc opts :faults #{}))]
        (is (= #{} (nemesis/fs (:nemesis pkg))))
        (is (nil? (:generator pkg)))
        (is (nil? (:final-generator pkg)))))
    (testing "only enabled nemeses get composed"
      (let [pkg (rnem/build-nemesis-package (assoc opts :faults #{:drive :partition :packet}))]
        (is (= #{:fail-drive :restore-drive :start-partition :stop-partition
                 :start-packet :stop-packet}
               (set (nemesis/fs (:nemesis pkg)))))))
    (testing "misspelled faults are rejected"
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown RustFS nemesis faults"
                            (rnem/build-nemesis-package (assoc opts :faults #{:partiton})))))))

(deftest readiness-barrier-dispatches-with-each-single-fault
  (let [opts {:workload :register :topology :3x2 :host-template "n%d" :pools 1
              :nodes ["n1" "n2" "n3"] :rate 10 :time-limit 1}]
    (doseq [fault (sort rnem/supported-faults)]
      (testing (name fault)
        (let [nodes (atom [])
              test (core/rustfs-test (assoc opts :faults #{fault}))]
          (with-redefs [rdb/wait-ready! (fn [_ node] (swap! nodes conj node))]
            (is (= :all-nodes-ready (:value (nemesis/invoke! (:nemesis test) test {:f :wait-cluster-ready}))))
            (is (= (:nodes test) @nodes))))))))

(deftest in-fault-restart-does-not-wait-for-quorum
  (let [started (atom [])]
    (with-redefs [rdb/start-node! (fn [_ node] (swap! started conj node))
                  rdb/wait-ready! (fn [& _] (throw (ex-info "active partition has quorum blocked" {})))]
      (is (= :started (db/start! (rdb/db) {} "n2")))
      (is (= ["n2"] @started)))))

(deftest no-fault-load-only-uses-client-workers
  (let [opts {:workload :register :topology :3x2 :host-template "n%d" :pools 1
              :nodes ["n1" "n2" "n3"] :rate 20 :time-limit 3 :faults #{}}
        complete (fn [_ op] (-> op (assoc :type :ok) (update :time + 1000000000)))]
    (with-redefs [workloads/workloads {:register (constantly {:generator (gen/repeat {:type :invoke :f :read})})}]
      (let [test (core/rustfs-test opts)
            ops (gtest/invocations (gtest/simulate test gtest/default-context (:generator test) complete))]
        (is (< 2 (count ops)))
        (is (every? (comp number? :process) ops))))))

(deftest a-late-fault-does-not-end-the-client-window-early
  (let [opts {:workload :register :topology :3x2 :host-template "n%d" :pools 1
              :nodes ["n1" "n2" "n3"] :rate 20 :time-limit 5 :faults #{:partition}}
        faults [{:type :info :f :start-partition}
                {:type :info :f :late-partition :time 30000000000}]
        clients (gen/repeat {:type :invoke :f :read})
        complete (fn [_ op]
                   (if (= :nemesis (:process op))
                     (update op :time inc)
                     (-> op (assoc :type :ok) (update :time + 1000000000))))]
    (with-redefs [rnem/build-nemesis-package (constantly {:generator faults})
                  workloads/workloads {:register (constantly {:generator clients})}]
      (let [test (core/rustfs-test opts)
            events (gtest/simulate test gtest/default-context (:generator test) complete)
            reads (gtest/invocations events)]
        (is (not-any? #(= :late-partition (:f %)) events))
        (is (< 2 (count reads)))
        (is (some #(< 3000000000 (:time %) 5000000000) reads))))))

(deftest drive-fault-checks-daemon-access-and-restores-original-mode
  (let [test {:nodes ["n1"] :topology :3x2}
        dir "/var/lib/rustfs/data1"
        commands (atom [])
        drive (rnem/drive-fault-nemesis)]
    (with-redefs [rand-int (constantly 0)
                  c/on-nodes (fn [test [node] f] (f test node))
                  c/exec (fn [& args]
                           (swap! commands conj [c/*sudo* (vec args)])
                           (when (= :stat (first args)) "750"))]
      (is (= {:node "n1" :dir dir}
             (:value (nemesis/invoke! drive test {:f :fail-drive}))))
      (is (= [["n1" dir]]
             (:value (nemesis/invoke! drive test {:f :restore-drive}))))
      (nemesis/teardown! drive test)
      (is (= [["root" [:stat :-c "%a" dir]]
              ["root" [:chmod "0000" dir]]
              [rdb/daemon-user [:test :! :-x dir]]
              ["root" [:chmod "750" dir]]]
             @commands)))))

(deftest drive-mode-is-tracked-before-a-remote-change
  (let [test {:nodes ["n1"] :topology :3x2}
        dir "/var/lib/rustfs/data1"
        modes (atom [])
        drive (rnem/drive-fault-nemesis)]
    (with-redefs [rand-int (constantly 0)
                  c/on-nodes (fn [test [node] f] (f test node))
                  c/exec (fn [& [command mode]]
                           (case command
                             :stat "751"
                             :chmod (do (swap! modes conj mode)
                                        (when (= "0000" mode)
                                          (throw (ex-info "SSH response lost" {}))))))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"SSH response lost"
                            (nemesis/invoke! drive test {:f :fail-drive})))
      (is (= [["n1" dir]] (nemesis/teardown! drive test)))
      (is (= ["0000" "751"] @modes)))))

(deftest daemon-runs-as-drive-fault-probe-user
  (let [test {:nodes ["n1" "n2" "n3"] :topology :3x2 :s3-port 9000}
        launch (atom nil)]
    (with-redefs [rdb/write-credentials! (constantly nil)
                  rdb/data-device-ids! (constantly ["1" "2"])
                  cu/start-daemon! (fn [opts & _] (reset! launch [c/*sudo* opts]))]
      (c/su (rdb/start-node! test "n1"))
      (is (= rdb/daemon-user (first @launch)))
      (is (= rdb/pid-file (get-in @launch [1 :pidfile]))))))

(deftest expansion-checks-mounted-candidate-on-every-setup
  (let [calls (atom [])
        mounted (atom true)
        digest (atom "pinned")
        test {:local-binary "/fixture/rustfs" :expansion-gate? true :candidate-sha256 "pinned"}]
    (with-redefs [c/upload (fn [source target] (swap! calls conj [:upload source target]))
                  c/exec (fn [cmd & _]
                           (swap! calls conj cmd)
                           (case cmd
                             :mountpoint (if @mounted "mounted" "upload")
                             :sha256sum (str @digest "  " rdb/binary-path)
                             :test nil
                             :chmod nil))]
      (doseq [opts [test (-> test (dissoc :expansion-gate?) (assoc :workload :list))
                    (assoc test :workload :scanner-usage-convergence :expansion-gate? false)]]
        (rdb/install-release! opts)
        (is (= [:mountpoint :sha256sum :test] @calls))
        (reset! calls []))
      (reset! digest "changed")
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"SHA-256" (rdb/install-release! test)))
      (is (= [:mountpoint :sha256sum] @calls))
      (reset! calls [])
      (reset! digest "pinned")
      (reset! mounted false)
      (rdb/install-release! test)
      (is (= [:mountpoint [:upload "/fixture/rustfs" rdb/binary-path] :sha256sum :chmod] @calls))
      (reset! calls [])
      (rdb/install-release! (dissoc test :candidate-sha256))
      (is (= [[:upload "/fixture/rustfs" rdb/binary-path] :chmod] @calls)))))

(deftest expansion-restart-matches-rustfs-after-shell-exec
  (let [test {:nodes ["n1" "n2"] :topology :2x2 :s3-port 9000 :expansion-gate? true}
        launch (atom nil)]
    ;; Capture the real start-stop-daemon arguments produced by Jepsen.
    (with-redefs [rdb/write-credentials! (constantly nil)
                  rdb/data-device-ids! (constantly ["1" "2"])
                  c/exec (fn [& [_ command args]]
                           (when (= :start-stop-daemon command)
                             (reset! launch args)))]
      (is (= :started (db/start! (rdb/db) test "n1")))
      (let [options (set (partition 2 1 (flatten @launch)))]
        (is (contains? options [:--pidfile rdb/pid-file]))
        (is (contains? options [:--exec rdb/binary-path]))
        (is (contains? options [:--startas "/bin/sh"]))))))

(deftest new-storage-and-network-chaos-nemeses-test
  (testing "supported-faults includes all 21 fault injectors"
    (is (= #{:partition :kill :pause :packet :drive :drive-ro :slow-disk :bitrot :silent-bitrot
             :disk-full :crash-all :asymmetric-partition :site-wan-partition :site-wan-clog
             :clock :clock-jump :rolling-upgrade :donor-shard-swap :slow-lock-peer :stale-disk-rejoin
             :protocol-switch}
           rnem/supported-faults)))

  (testing "readonly-drive nemesis sets chmod 0555, verifies read-only, and restores original mode"
    (let [test {:nodes ["n1"] :topology :3x2}
          dir "/var/lib/rustfs/data1"
          commands (atom [])
          ro (rnem/readonly-drive-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] (f t node))
                    c/exec (fn [& args]
                             (swap! commands conj [c/*sudo* (vec args)])
                             (when (= :stat (first args)) "755"))]
        (is (= {:node "n1" :dir dir}
               (:value (nemesis/invoke! ro test {:f :readonly-drive}))))
        (is (= [["n1" dir]]
               (:value (nemesis/invoke! ro test {:f :restore-readonly-drive}))))
        (is (= [["root" [:stat :-c "%a" dir]]
                ["root" [:chmod "0555" dir]]
                [rdb/daemon-user [:test :-x dir]]
                [rdb/daemon-user [:test :! :-w dir]]
                ["root" [:chmod "755" dir]]]
               @commands)))))

  (testing "crash-all nemesis kills and restarts all active cluster nodes simultaneously"
    (let [events (atom [])
          fake-db (reify db/Kill
                    (kill! [_ _ node] (swap! events conj [:kill node]) :killed)
                    (start! [_ _ node] (swap! events conj [:start node]) :started))
          test {:nodes ["n1" "n2" "n3" "n4" "n5" "n6"]
                :topology :3x2
                :pools 2
                :active-pools-atom (atom 1)
                :db fake-db}
          crash (rnem/crash-all-nemesis)]
      (with-redefs [c/on-nodes (fn [t nodes f] (into {} (map (fn [n] [n (f t n)]) nodes)))]
        (nemesis/invoke! crash test {:f :crash-all})
        (nemesis/invoke! crash test {:f :restart-all})
        ;; Only Pool 0 active nodes (n1..n3) are targeted before expansion!
        (is (= [[:kill "n1"] [:kill "n2"] [:kill "n3"]
                [:start "n1"] [:start "n2"] [:start "n3"]]
               @events)))))

  (testing "db/Kill and db/Pause skip inactive Pool 1 nodes prior to live expansion"
    (let [test {:nodes ["n1" "n2" "n3" "n4" "n5" "n6"]
                :topology :3x2
                :pools 2
                :active-pools-atom (atom 1)}
          d (rdb/db)]
      (is (= :inactive-pool-node (db/start! d test "n4")))
      (is (= :inactive-pool-node (db/kill! d test "n5")))
      (is (= :inactive-pool-node (db/pause! d test "n6")))
      (is (= :inactive-pool-node (db/resume! d test "n6")))))

  (testing "asymmetric-partition-plan builds valid one-way and bridge cuts"
    (let [one-way (rnem/asymmetric-partition-plan ["n1" "n2" "n3"] :one-way 9000)
          bridge (rnem/asymmetric-partition-plan ["n1" "n2" "n3"] :bridge 9000)]
      (is (= :one-way (:mode one-way)))
      (is (= [{:on "n2" :from "n1" :port 9000}] (:drops one-way)))
      (is (= :bridge (:mode bridge)))
      (is (= "n2" (:bridge bridge)))
      (is (= [{:on "n1" :from "n3" :port 9000}
              {:on "n3" :from "n1" :port 9000}]
             (:drops bridge)))))

  (testing "disk-full nemesis creates and cleans up balloon files"
    (let [test {:nodes ["n1"] :topology :3x2 :enospc-max-mb 1024}
          removed (atom [])
          df (rnem/disk-full-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [& args]
                             (if (= :rm (first args))
                               (do (swap! removed conj (last args)) "")
                               "filled 1024"))]
        (let [res (nemesis/invoke! df test {:f :fill-disk})]
          (is (= "filled 1024" (get-in res [:value :status]))))
        (nemesis/invoke! df test {:f :clear-disk-full})
        (is (= ["/var/lib/rustfs/data1/.jepsen-enospc-balloon"] @removed)))))

  (testing "slow-disk HDD nemesis throttles via cgroup-v2 or io-stress and restores cleanly"
    (let [test {:nodes ["n1"] :topology :3x2 :slow-disk-mbps 4 :slow-disk-iops 40}
          scripts (atom [])
          sd (rnem/slow-disk-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [_ _ script]
                             (swap! scripts conj script)
                             (if (= 1 (count @scripts)) "cgroup-v2 7:0" ""))]
        (let [res (nemesis/invoke! sd test {:f :slow-disk})]
          (is (= "cgroup-v2" (get-in res [:value :mode])))
          (is (= "7:0" (get-in res [:value :maj-min]))))
        (is (= [["n1" "/var/lib/rustfs/data1"]]
               (:value (nemesis/invoke! sd test {:f :restore-slow-disk}))))
        (is (clojure.string/includes? (second @scripts) "7:0 rbps=max wbps=max riops=max wiops=max")))))

  (testing "clock-jump nemesis jumps one VM forward by +N days and restores cleanly"
    (let [test {:nodes ["n1"] :topology :3x2 :clock-jump-days 45}
          cmds (atom [])
          cj (rnem/clock-jump-nemesis)]
      (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [& args] (swap! cmds conj (vec args)) "")]
        (is (= {:node "n1" :days 45}
               (:value (nemesis/invoke! cj test {:f :jump-clock}))))
        (is (= ["n1"] (:value (nemesis/invoke! cj test {:f :restore-clock-jump}))))
        (is (= [:date :-s "+45 days"] (first @cmds)))
        (is (clojure.string/includes? (last (second @cmds)) "-45 days")))))

  (testing "clock-jump nemesis supports :clock-jump-scope :cluster across all active nodes"
    (let [test {:nodes ["n1" "n2" "n3"] :topology :3x2 :clock-jump-days 30 :clock-jump-scope :cluster}
          jumped-nodes (atom [])
          cj (rnem/clock-jump-nemesis)]
      (with-redefs [c/on-nodes (fn [t [node] f] (swap! jumped-nodes conj node) {node (f t node)})
                    c/exec (fn [& _] "")]
        (let [res (nemesis/invoke! cj test {:f :jump-clock})]
          (is (= :cluster (get-in res [:value :scope])))
          (is (= ["n1" "n2" "n3"] (get-in res [:value :nodes])))
          (is (= ["n1" "n2" "n3"] @jumped-nodes)))
        (is (= #{"n1" "n2" "n3"} (set (:value (nemesis/invoke! cj test {:f :restore-clock-jump}))))))))

  (testing "silent-bitrot nemesis corrupts shards without calling manual heal API"
    (let [test {:nodes ["n1"] :topology :3x2 :silent-bitrot-buckets ["bkt-bitrot-heal"]}
          heal-called? (atom false)
          sb (rnem/silent-bitrot-fault-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    rnem/trigger-deep-heal! (fn [_] (reset! heal-called? true))
                    rnem/snapshot-drive-files! (fn [_ _ _ _]
                                                 {"/var/lib/rustfs/data1/bkt-bitrot-heal/obj/part.1"
                                                  {:size 100 :sha256 "aaa"}})
                    rnem/inject-bitrot-on-node! (fn [_ node idx bkt]
                                                  {:node node :dir (str "/var/lib/rustfs/data" idx "/" bkt)
                                                   :part-flipped 1 :part-truncated 0 :xl-meta-corrupted 0
                                                   :injected? true})]
        (let [res (nemesis/invoke! sb test {:f :inject-silent-bitrot})]
          (is (true? (get-in res [:value :injected?])))
          (is (false? (get-in res [:value :manual-heal-called?])))
          (is (false? @heal-called?))))))

  (testing "site-wan-partition-plan isolates Site A from Site B on :dual-3x2 and skips single-site"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :s3-port 9000}
          plan (rnem/site-wan-partition-plan dual-test)]
      (is (= ["a1" "a2" "a3"] (:site-a plan)))
      (is (= ["b1" "b2" "b3"] (:site-b plan)))
      (is (= 18 (count (:drops plan))))
      (is (nil? (rnem/site-wan-partition-plan {:topology :3x2 :nodes ["n1" "n2" "n3"] :s3-port 9000})))))

  (testing "silent-bitrot nemesis restricts targets to Site A on :dual-3x2 and caps corrupted drives below parity"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :silent-bitrot-buckets ["bkt-bitrot-heal"]}
          targeted (atom [])
          sb (rnem/silent-bitrot-fault-nemesis)]
      ;; On :dual-3x2, parity = 3 -> max concurrent corrupted drives per bucket = 2
      (with-redefs [rand-int (constantly 0)
                    rnem/snapshot-drive-files! (constantly {})
                    rnem/inject-bitrot-on-node! (fn [_ node idx bkt]
                                                  (swap! targeted conj [node idx])
                                                  {:node node
                                                   :dir (str "/var/lib/rustfs/data" idx "/" bkt)
                                                   :part-flipped 1 :part-truncated 0 :xl-meta-corrupted 0
                                                   :injected? true})]
        (let [r1 (nemesis/invoke! sb dual-test {:f :inject-silent-bitrot})
              r2 (nemesis/invoke! sb dual-test {:f :inject-silent-bitrot})
              r3 (nemesis/invoke! sb dual-test {:f :inject-silent-bitrot})]
          (is (true? (get-in r1 [:value :injected?])))
          (is (true? (get-in r2 [:value :injected?])))
          (is (false? (get-in r3 [:value :injected?])))
          (is (true? (get-in r3 [:value :skipped?])))
          (is (= :parity-cap-reached (get-in r3 [:value :reason])))
          (is (= 2 (count @targeted)))
          (is (every? #(clojure.string/starts-with? (first %) "a") @targeted))))))

  (testing "site-wan-partition-nemesis blocks both --dport and --sport on INPUT and OUTPUT chains"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]
                     :s3-port 9000}
          scripts (atom [])
          wan-p (rnem/site-wan-partition-nemesis)]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    c/exec (fn [_ _ script] (swap! scripts conj script) "")]
        (nemesis/invoke! wan-p dual-test {:f :start-site-wan-partition})
        (is (some #(and (clojure.string/includes? % "JEPSEN_SITE_WAN")
                        (clojure.string/includes? % "JEPSEN_WAN_OUT")
                        (clojure.string/includes? % "--dport 9000")
                        (clojure.string/includes? % "--sport 9000"))
                  @scripts))
        (reset! scripts [])
        (nemesis/invoke! wan-p dual-test {:f :stop-site-wan-partition})
        (is (every? #(and (clojure.string/includes? % "iptables -D INPUT -j JEPSEN_SITE_WAN")
                          (clojure.string/includes? % "iptables -D OUTPUT -j JEPSEN_WAN_OUT"))
                    @scripts)))))

  (testing "site-wan-clog-nemesis uses dedicated 77: handle, verifies filters, and cleans only its own qdisc"
    (let [dual-test {:topology :dual-3x2
                     :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]}
          scripts (atom [])
          clog (rnem/site-wan-clog-nemesis)]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    c/exec (fn [_ _ script] (swap! scripts conj script) "")]
        (nemesis/invoke! clog dual-test {:f :start-site-wan-clog})
        (is (every? #(and (clojure.string/includes? % "handle 77: prio")
                          (clojure.string/includes? % "handle 773: netem")
                          (clojure.string/includes? % "prio 49152")
                          (not (clojure.string/includes? % "2>/dev/null || true;\n")))
                    @scripts))
        (reset! scripts [])
        (nemesis/invoke! clog dual-test {:f :stop-site-wan-clog})
        (is (every? #(and (clojure.string/includes? % "qdisc prio 77:")
                          (clojure.string/includes? % "root handle 77:"))
                    @scripts)))))

  (testing "clock-jump nemesis does not shift clock backward on restore when forward date -s fails"
    (let [test {:nodes ["n1"] :topology :3x2 :clock-jump-days 45}
          restore-called? (atom false)
          cj (rnem/clock-jump-nemesis)]
      (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [& args]
                             (if (= :date (first args))
                               (throw (ex-info "date -s Operation not permitted" {}))
                               (do (reset! restore-called? true) "")))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Operation not permitted"
                              (nemesis/invoke! cj test {:f :jump-clock})))
        (is (= [] (:value (nemesis/invoke! cj test {:f :restore-clock-jump}))))
        (is (false? @restore-called?)))))

  (testing "rolling-upgrade nemesis swaps binary 1-by-1 for upgrade and rollback and restores cleanly"
    (let [test {:nodes ["n1" "n2" "n3"] :topology :3x1
                :upgrade-from-binary "/tmp/rustfs-old"
                :local-binary "/tmp/rustfs-new"}
          events (atom [])
          ru (rnem/rolling-upgrade-nemesis)]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    c/upload (fn [src dst] (swap! events conj [:upload src dst]))
                    c/exec (fn [& args]
                             (swap! events conj [:exec (vec args)])
                             (if (= :sha256sum (first args)) "deadbeef /usr/local/bin/rustfs" ""))
                    rdb/stop-node! (fn [_ n] (swap! events conj [:stop n]))
                    rdb/start-node! (fn [_ n] (swap! events conj [:start n]))
                    rdb/wait-ready! (fn [_ n] (swap! events conj [:ready n]))]
        (let [u1 (nemesis/invoke! ru test {:f :upgrade-node})
              u2 (nemesis/invoke! ru test {:f :upgrade-node})
              rb (nemesis/invoke! ru test {:f :rollback-node})
              rs (nemesis/invoke! ru test {:f :restore-rolling-upgrade})]
          (is (= "n1" (get-in u1 [:value :node])))
          (is (= :upgrade (get-in u1 [:value :direction])))
          (is (true? (get-in u1 [:value :two-binary?])))
          (is (= "deadbeef" (get-in u1 [:value :binary-sha256])))
          (is (= "n2" (get-in u2 [:value :node])))
          (is (= "n2" (get-in rb [:value :node])))
          (is (= :rollback (get-in rb [:value :direction])))
          (is (= ["n2"] (get-in rs [:value :restored])))))))

  (testing "donor-shard-swap nemesis replaces equal-length part.1, tracks backup, and restores cleanly"
    (let [test {:nodes ["n1"] :topology :3x1 :bucket "prov-bkt"}
          scripts (atom [])
          ds (rnem/donor-shard-swap-nemesis)]
      (with-redefs [rand-int (constantly 0)
                    c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [_ _ script]
                             (swap! scripts conj script)
                             (if (= 1 (count @scripts))
                               "SWAPPED|/var/lib/rustfs/data1/prov-bkt/target-0/part.1|/var/lib/rustfs/data1/prov-bkt/donor-0/part.1|/var/lib/rustfs/.jepsen-donor-backups/n1-d1.part1|131072"
                               ""))]
        (let [res (nemesis/invoke! ds test {:f :swap-donor-shard})]
          (is (true? (get-in res [:value :swapped?])))
          (is (= 131072 (get-in res [:value :size]))))
        (let [restored (nemesis/invoke! ds test {:f :restore-donor-shard})]
          (is (= 1 (count (:value restored))))
          (is (clojure.string/includes? (second @scripts) "/var/lib/rustfs/.jepsen-donor-backups/n1-d1.part1"))))))

  (testing "slow-lock-peer nemesis injects selective port-9000 tc netem >= 3500ms without touching SSH and heals cleanly"
    (let [test {:nodes ["n1" "n2" "n3"] :topology :3x1 :s3-port 9000 :slow-lock-delay-ms 3500}
          scripts (atom [])
          slp (rnem/slow-lock-peer-nemesis)]
      (with-redefs [c/on-nodes (fn [t [node] f] {node (f t node)})
                    c/exec (fn [_ _ script] (swap! scripts conj script) "")]
        (let [res (nemesis/invoke! slp test {:f :start-slow-lock-peer :value {:node "n2"}})]
          (is (= "n2" (get-in res [:value :node])))
          (is (= 3500 (get-in res [:value :delay-ms])))
          (is (clojure.string/includes? (first @scripts) "handle 88: prio"))
          (is (clojure.string/includes? (first @scripts) "netem delay 3500ms 500ms"))
          (is (clojure.string/includes? (first @scripts) "match ip dport 9000 0xffff"))
          (is (clojure.string/includes? (first @scripts) "match ip sport 9000 0xffff")))
        (reset! scripts [])
        (is (= ["n2"] (:value (nemesis/invoke! slp test {:f :stop-slow-lock-peer}))))
        (is (clojure.string/includes? (first @scripts) "root handle 88:")))))

  (testing "stale-disk-rejoin nemesis pauses and isolates a node, rejoins stale, and supports optional double-fault wipe"
    (let [events (atom [])
          fake-db (reify
                    db/Pause
                    (pause! [_ _ n] (swap! events conj [:pause n]) :paused)
                    (resume! [_ _ n] (swap! events conj [:resume n]) :resumed)
                    db/Kill
                    (kill! [_ _ n] (swap! events conj [:kill n]) :killed)
                    (start! [_ _ n] (swap! events conj [:start n]) :started))
          test {:nodes ["n1" "n2" "n3"] :topology :3x1 :s3-port 9000
                :db fake-db :double-fault-wipe-other? true :stale-rejoin-sync-ms 0}
          sdr (rnem/stale-disk-rejoin-nemesis)]
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (map (fn [n] [n (f t n)]) ns)))
                    c/exec (fn [& args] (swap! events conj [:exec (vec args)]) "")]
        (let [iso (nemesis/invoke! sdr test {:f :isolate-stale-node})
              rej (nemesis/invoke! sdr test {:f :rejoin-stale-node})]
          (is (= "n2" (get-in iso [:value :isolated-node])))
          (is (= "n2" (get-in rej [:value :rejoined-node])))
          (is (= "n3" (get-in rej [:value :wiped-node])))
          (is (true? (get-in rej [:value :double-fault?])))
          (is (some #(= [:pause "n2"] %) @events))
          (is (some #(= [:resume "n2"] %) @events))
          (is (some #(= [:kill "n3"] %) @events))
          (is (some #(= [:start "n3"] %) @events)))))))
