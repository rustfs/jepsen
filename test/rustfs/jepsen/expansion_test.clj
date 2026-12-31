(ns rustfs.jepsen.expansion-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.control :as c]
            [jepsen.generator :as gen]
            [jepsen.generator.context :as ctx]
            [jepsen.generator.test :as gtest]
            [jepsen.history :as h]
            [jepsen.util :as util]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.expansion :as expansion]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
  (:import [java.net ConnectException SocketTimeoutException]
           [java.security MessageDigest]
           [java.util HexFormat]
           [software.amazon.awssdk.awscore.exception AwsErrorDetails]
           [software.amazon.awssdk.http SdkHttpResponse]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(deftest explicit-expansion-policy-and-product-contract
  (testing "Positive append matrix includes 1x1 + 1x1, 4x2, 4x4, 4x8, direct-append, and variable-shape same-width pools"
    (is (= {} (expansion/policy :1x1 :append)))
    (is (= {} (expansion/policy :2x2 :append) (expansion/policy :3x2 :append)))
    (is (= {} (expansion/policy :4x4 :append) (expansion/policy :4x8 :append)))
    (is (= 1 (get-in expansion/profiles [:1x2 :parity])))
    (is (= 3 (get-in expansion/profiles [:3x2 :parity])))
    (is (= 2 (get-in expansion/profiles [:4x8 :set-count])))
    (is (= 16 (get-in expansion/profiles [:4x8 :width])))
    ;; 1x1 + 1x1 is POSITIVE in both hot and cold modes
    (is (expansion/scenario-supported? :1x1 :hot :append))
    (is (expansion/scenario-supported? :1x1 :cold :append))
    (is (expansion/scenario-supported? :1x1 :hot :direct-append))
    (is (not (expansion/negative-scenario? :append)))
    ;; Large topologies and multi-set variable-shape positive scenarios
    (is (expansion/scenario-supported? :4x2 :hot :append))
    (is (expansion/scenario-supported? :4x4 :hot :append))
    (is (expansion/scenario-supported? :4x8 :hot :append))
    (is (expansion/scenario-supported? :4x8 :cold :append))
    (is (expansion/scenario-supported? :1x4 :hot :shape-1x4-2x2))
    (is (expansion/scenario-supported? :1x4 :cold :shape-1x4-2x2))
    (is (expansion/scenario-supported? :4x4 :hot :multiset-4x4-4x8))
    (is (expansion/scenario-supported? :4x4 :cold :multiset-4x4-4x8))
    (is (expansion/positive-append-scenario? :shape-1x4-2x2))
    (is (expansion/positive-append-scenario? :multiset-4x4-4x8))
    ;; Direct-append is hot-only
    (is (expansion/scenario-supported? :2x2 :hot :direct-append))
    (is (not (expansion/scenario-supported? :2x2 :cold :direct-append))))

  (testing "Negative matrix rejects mixed stripe widths, 1x1+1x4, parity capacity, and per-node EC/W drift"
    (is (expansion/negative-scenario? :mixed-width))
    (is (expansion/negative-scenario? :snsd-mixed-width))
    (is (expansion/negative-scenario? :parity-capacity))
    (is (expansion/negative-scenario? :parity-drift))
    (is (expansion/negative-scenario? :retained-ec-drift))
    (is (expansion/negative-scenario? :stripe-width-drift))
    (is (not (contains? expansion/scenarios :snsd-append)))
    (is (expansion/scenario-supported? :2x4 :hot :mixed-width))
    (is (expansion/scenario-supported? :2x4 :cold :mixed-width))
    (is (expansion/scenario-supported? :1x1 :hot :snsd-mixed-width))
    (is (expansion/scenario-supported? :1x1 :cold :snsd-mixed-width))
    (is (expansion/scenario-supported? :2x4 :hot :stripe-width-drift))
    (is (expansion/scenario-supported? :2x4 :cold :stripe-width-drift))
    (is (expansion/scenario-supported? :3x2 :hot :retained-ec-drift))
    (is (expansion/scenario-supported? :3x2 :cold :retained-ec-drift))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"} (expansion/policy :2x4 :mixed-width)))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:4"} (expansion/policy :2x4 :parity-capacity)))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"} (expansion/policy :3x2 :retained-ec-drift)))
    (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"} (expansion/policy :2x4 :stripe-width-drift)))
    (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:0"} (expansion/policy :3x2 :startup-zero-parity))))

  (testing "1x1 and 1x4 volume strings form valid multi-node ellipsis expressions"
    (is (= "http://n1:9000/var/lib/rustfs/data{1...1}"
           (topo/volumes-arg ["n1"] :1x1 9000)))
    (is (= (str "http://n1:9000/var/lib/rustfs/data{1...4} "
                "http://n2:9000/var/lib/rustfs/data{1...4}")
           (topo/volumes-arg ["n1" "n2"] :1x4 9000 2)))))

(deftest cold-append-keeps-readiness-separate-from-hot-cutovers
  (let [test {:topology :1x2 :s3-port 9000 :nodes ["n1" "n2"]
              :expansion-scenario :append :expansion-mode :cold
              :active-pools-atom (atom 1) :active-expansion-nodes (atom ["n1"])}
        readiness (sorted-map "n1" nil "n2" nil)]
    ;; c/on-nodes returns a sorted map keyed by node names, not reload keywords.
    (with-redefs [expansion/stop! (constantly nil)
                  db/stage-expansion-config! (constantly nil)
                  expansion/boot! (constantly nil)
                  expansion/ready! (constantly readiness)
                  expansion/evidence! (fn [_ _ _ nodes & _]
                                        {:formats {} :processes {"n1" (count nodes)}})
                  expansion/versioned-evidence! (constantly :verified)]
      (let [result (#'expansion/append! (atom []) test nil (atom {}))]
        (is (= [{:readiness readiness}] (:stage-reloads result)))
        (is (empty? (:cutovers result)))
        (is (empty? (:scanner-rebinds result)))
        (is (= :verified (:objects result))))
      (with-redefs [expansion/ready! (fn [& _] (throw (ex-info "node not ready" {})))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"node not ready"
                              (#'expansion/append! (atom []) test nil (atom {}))))))))

(deftest multi-set-and-variable-shape-geometry-and-formats
  (testing "geometry-valid? accepts 4x4 (1x16) + 4x8 (2x16) and rejects setCount/endpointCount mismatches"
    (let [volumes "http://n{1...4}:9000/var/lib/rustfs/data{1...4} http://n{5...8}:9000/var/lib/rustfs/data{1...8}"
          geometry [(expansion/profiles :4x4) (expansion/profiles :4x8)]
          valid-doc {"activeVolumes" ["http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                      "http://n{5...8}:9000/var/lib/rustfs/data{1...8}"]
                     "activePoolCount" 2
                     "activePools" [{"poolIndex" 0
                                     "cmdLine" "http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                     "setCount" 1 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 16}
                                    {"poolIndex" 1
                                     "cmdLine" "http://n{5...8}:9000/var/lib/rustfs/data{1...8}"
                                     "setCount" 2 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 32}]}]
      (is (true? (expansion/geometry-valid? valid-doc volumes geometry)))
      ;; Wrong setCount or endpointCount must be rejected
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 1 "setCount"] 1) volumes geometry)))
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 1 "endpointCount"] 16) volumes geometry)))))

  (testing "formats-valid? validates multi-set 4x4 + 4x8 and variable-shape 1x4 + 2x2 disk layouts"
    (let [nodes ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8"]
          geometry [(expansion/profiles :4x4) (expansion/profiles :4x8)]
          by-node (expansion/node-format-expectations nodes geometry)
          set-16 (vec (repeat 16 "d"))
          formats (merge
                   (into {} (for [n ["n1" "n2" "n3" "n4"]]
                              [n (mapv (fn [i] {:id "dep-1" :disk (str n "-" i) :sets [set-16]}) (range 4))]))
                   (into {} (for [n ["n5" "n6" "n7" "n8"]]
                              [n (mapv (fn [i] {:id "dep-1" :disk (str n "-" i) :sets [set-16 set-16]}) (range 8))])))]
      (is (= 4 (get-in by-node ["n1" :drive-count])))
      (is (= 1 (get-in by-node ["n1" :set-count])))
      (is (= 8 (get-in by-node ["n5" :drive-count])))
      (is (= 2 (get-in by-node ["n5" :set-count])))
      (is (true? (expansion/formats-valid? formats by-node "dep-1")))
      ;; Reject if a 4x8 node only has 1 set instead of 2
      (is (false? (expansion/formats-valid?
                   (assoc-in formats ["n5" 0 :sets] [set-16]) by-node "dep-1"))))

    (let [nodes ["n1" "n2" "n3"]
          geometry [(expansion/profiles :1x4) (expansion/profiles :2x2)]
          by-node (expansion/node-format-expectations nodes geometry)
          set-4 (vec (repeat 4 "d"))
          formats {"n1" (mapv (fn [i] {:id "dep-2" :disk (str "n1-" i) :sets [set-4]}) (range 4))
                   "n2" (mapv (fn [i] {:id "dep-2" :disk (str "n2-" i) :sets [set-4]}) (range 2))
                   "n3" (mapv (fn [i] {:id "dep-2" :disk (str "n3-" i) :sets [set-4]}) (range 2))}]
      (is (= 4 (get-in by-node ["n1" :drive-count])))
      (is (= 2 (get-in by-node ["n2" :drive-count])))
      (is (= 2 (get-in by-node ["n3" :drive-count])))
      (is (true? (expansion/formats-valid? formats by-node "dep-2"))))))

(deftest start-node-sources-only-config-file-on-node
  (testing "expansion-start-spec strips all topology env keys and boots by sourcing ONLY RUSTFS_CONFIG_FILE"
    (let [test-map {:expansion-gate? true
                    :topology :4x4
                    :s3-port 9000
                    :rpc-secret "jepsen-rpc-secret"
                    :workload-db-env {:RUSTFS_VOLUMES "stale-injected-volume"
                                      :RUSTFS_STORAGE_CLASS_STANDARD "EC:9"
                                      :RUSTFS_ERASURE_SET_DRIVE_COUNT "99"}
                    :rustfs-env {:RUSTFS_VOLUMES "cli-override-volume"}}
          {:keys [env bin args]} (db/expansion-start-spec test-map "n1" false)]
      (is (= db/expansion-config-file (:RUSTFS_CONFIG_FILE env)))
      (is (not (contains? env :RUSTFS_VOLUMES)))
      (is (not (contains? env :RUSTFS_STORAGE_CLASS_STANDARD)))
      (is (not (contains? env :RUSTFS_ERASURE_SET_DRIVE_COUNT)))
      (is (= "/bin/sh" bin))
      (is (= "-ec" (first args)))
      (is (re-find #"\. \"\$RUSTFS_CONFIG_FILE\"" (second args)))
      (is (re-find #"exec /usr/local/bin/rustfs server" (second args))))))

(deftest drift-and-rejection-patterns-and-node-configs
  (testing "drift scenarios preserve identical RUSTFS_VOLUMES while diverging only in EC or stripe width"
    (let [{:keys [retained-map joining-map]}
          (expansion/drift-node-configs :stripe-width-drift ["n1" "n2"] ["n3" "n4"] {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"})]
      (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "8"} (get retained-map "n1") (get retained-map "n2")))
      (is (= {:RUSTFS_ERASURE_SET_DRIVE_COUNT "4"} (get joining-map "n3") (get joining-map "n4"))))

    (let [{:keys [retained-map joining-map]}
          (expansion/drift-node-configs :retained-ec-drift ["n1" "n2" "n3"] ["n4" "n5" "n6"] {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"})]
      (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"} (get retained-map "n1") (get retained-map "n3")))
      (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:2"} (get retained-map "n2")))
      (is (= {:RUSTFS_STORAGE_CLASS_STANDARD "EC:3"} (get joining-map "n4")))))

  (testing "rejection patterns match concrete backend errors for mixed-width, 1x1+1x4, EC drift, and W drift"
    (is (expansion/rejected-by-policy? :mixed-width "erasure stripe width mismatch: existing pool W=8, added pool W=4"))
    (is (expansion/rejected-by-policy? :snsd-mixed-width "stripe width mismatch between W=1 and W=4"))
    (is (expansion/rejected-by-policy? :parity-drift "inconsistent storage class parity EC:3 vs EC:2"))
    (is (expansion/rejected-by-policy? :retained-ec-drift "peer node n2 has different storage class EC:2"))
    (is (expansion/rejected-by-policy? :stripe-width-drift "mismatch in RUSTFS_ERASURE_SET_DRIVE_COUNT (8 vs 4)"))))

(deftest live-canaries-rotate-by-invocation-with-the-normal-deadline
  (let [nodes ["n1" "n2" "n3"]
        state (atom {:retained ["n1"] :canary-nodes nodes :pre-commit-joining #{"n2" "n3"}})
        test {:bucket "jepsen" :s3-port 9000 :concurrency 2}
        puts (atom [])
        clock (atom 0)]
    (with-redefs [s3/make-client identity s3/close-client! (constantly nil)
                  util/relative-time-nanos #(swap! clock inc)
                  s3/put-object! (fn [conn _ key body]
                                   (swap! puts conj (:timeout-ms conn))
                                   {:version-id key :sha256 (s3/sha256-hex body)})
                  s3/get-object! (fn [_ _ key & {:keys [version-id]}]
                                   (swap! clock + 100)
                                   {:version-id version-id :sha256 (s3/sha256-hex (str "canary-payload:" key))})]
      (let [run #(-> (#'expansion/canary! test state {:value {:index %}}) :record)
            records (mapv run [3 6 9 12 15 18])]
        (is (= (concat nodes nodes) (map :target-node records)))
        (is (= (repeat 6 5000) @puts))
        (is (= [1 2] ((juxt :put-start :put-end) (first records))))
        (is (= 6 (count (:canaries @state))))))))

(deftest cross-node-canaries-and-direct-payload
  (testing "canary-target-node spreads round-robin across coordinator, retained peers, and joining nodes"
    (let [nodes ["n1" "n2" "n3" "n4"]
          targets (mapv #(expansion/canary-target-node nodes %) (range 1 9))]
      (is (= #{"n1" "n2" "n3" "n4"} (set targets)))
      (is (= :coordinator (expansion/node-role ["n1" "n2"] "n1")))
      (is (= :retained (expansion/node-role ["n1" "n2"] "n2")))
      (is (= :joining (expansion/node-role ["n1" "n2"] "n3")))))

  (testing "direct-volumes-payload encodes inline volumesSpec cleanly"
    (is (= "{\"mode\":\"expand\",\"volumesSpec\":\"http://n1:9000/d1 http://n2:9000/d1\"}"
           (expansion/direct-volumes-payload "expand" "http://n1:9000/d1 http://n2:9000/d1")))
    (is (= "{\"apply\":true,\"mode\":\"expand\",\"volumesSpec\":\"http://n1:9000/d1 http://n2:9000/d1\"}"
           (expansion/direct-volumes-payload "expand" "http://n1:9000/d1 http://n2:9000/d1" true))))

  (testing "admin paths include pool-reload and rebalance routes"
    (is (= "/rustfs/admin/v3/pools/reload" (:pool-reload admin/historical-paths)))
    (is (= "/rustfs/admin/v3/rebalance/start" (:rebalance-start admin/historical-paths)))
    (is (= "/rustfs/admin/v3/rebalance/status" (:rebalance-status admin/historical-paths)))))

(deftest one-node-loss-quorums
  (is (= {:remaining 2 :read-quorum 2 :write-quorum 3 :read-available? true :write-available? false}
         (expansion/node-loss-expectation (expansion/profiles :2x2))))
  (is (= {:remaining 4 :read-quorum 3 :write-quorum 4 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :3x2))))
  (is (= {:remaining 6 :read-quorum 4 :write-quorum 5 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :4x2))))
  (is (= {:remaining 12 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :4x4))))
  (is (= {:remaining 12 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
         (expansion/node-loss-expectation (expansion/profiles :4x8))))
  (is (= {:remaining 0 :read-quorum 1 :write-quorum 2 :read-available? false :write-available? false}
         (expansion/node-loss-expectation (expansion/profiles :1x2)))))

(deftest daemon-startup-config-is-an-actual-file
  (is (= {:RUSTFS_VOLUMES "http://n1:9000/data{1...4} http://n2:9000/data{1...4}"
          :RUSTFS_ERASURE_SET_DRIVE_COUNT "4"
          :RUSTFS_STORAGE_CLASS_STANDARD "EC:2"}
         (db/parse-expansion-config
          (str "# Generated fixture\n"
               "export RUSTFS_VOLUMES=\"http://n1:9000/data{1...4} http://n2:9000/data{1...4}\"\n"
               "RUSTFS_ERASURE_SET_DRIVE_COUNT=4\nRUSTFS_STORAGE_CLASS_STANDARD=\"EC:2\"\n"))))
  (is (thrown? clojure.lang.ExceptionInfo (db/parse-expansion-config "RUSTFS_STORAGE_CLASS_STANDARD=EC:2")))
  (is (thrown? clojure.lang.ExceptionInfo
               (db/parse-expansion-config "RUSTFS_VOLUMES=a\nRUSTFS_VOLUMES=b"))))

(deftest direct-expansion-validates-persisted-stripe-width
  (doseq [[topology scenario width] [[:2x2 :direct-append "4"]
                                     [:3x2 :fault-config-write-ro "6"]
                                     [:3x2 :fault-retry-idempotency "6"]
                                     [:4x8 :direct-append "16"]
                                     [:1x1 :direct-append nil]]]
    (testing (str topology " " scenario)
      (let [nodes (mapv #(str "n" (inc %)) (range (expansion/required-nodes topology scenario)))
            test {:topology topology :nodes nodes :s3-port 9000 :expansion-mode :hot
                  :expansion-scenario scenario :expansion-policy (expansion/policy topology scenario)}
            {:keys [before after retained]} (#'expansion/target-config test)
            original (zipmap retained (repeat {:RUSTFS_VOLUMES before}))
            persisted (cond-> {:RUSTFS_VOLUMES after}
                        width (assoc :RUSTFS_ERASURE_SET_DRIVE_COUNT width))
            expected (zipmap nodes (repeat persisted))
            run (fn [observed]
                  (with-redefs [expansion/hot-expand! (constantly {"newGeneration" 1})
                                expansion/snapshot! (fn [_ _ _ ns _ _]
                                                      (zipmap ns (repeat {"topologyGeneration" 1})))
                                expansion/format-snapshot! (constantly {})
                                expansion/require-formats! (constantly nil)
                                expansion/process-snapshot! (fn [_ ns] (zipmap ns (repeat 1)))
                                expansion/versioned-evidence! (constantly :verified)
                                c/on-nodes (fn [_ ns _] (if (= retained ns) original observed))]
                    (#'expansion/append! (atom []) test nil (atom {}))))]
        (is (= expected (get-in (run expected) [:expanded :startup])))
        (doseq [wrong [(assoc persisted :RUSTFS_ERASURE_SET_DRIVE_COUNT "8")
                       (assoc persisted :RUSTFS_STORAGE_CLASS_STANDARD "EC:1")
                       (assoc persisted :RUSTFS_VOLUMES before)]]
          (is (thrown? clojure.lang.ExceptionInfo (run (assoc expected (last nodes) wrong)))))
        (when width
          (is (thrown? clojure.lang.ExceptionInfo
                       (run (update expected (first nodes) dissoc :RUSTFS_ERASURE_SET_DRIVE_COUNT)))))))))

(deftest direct-expansion-preserves-policy-through-restart-and-retirement
  (let [nodes ["n1" "n2" "n3" "n4"]
        test {:topology :2x2 :nodes nodes :s3-port 9000 :active-expansion-nodes (atom nodes)
              :expansion-mode :hot :expansion-scenario :direct-append :expansion-policy {}}
        {:keys [after joining added] :as target} (expansion/target-config test)
        state (atom {:target target :expanded {:formats {}}})
        expected {:RUSTFS_ERASURE_SET_DRIVE_COUNT "4"}
        events (atom [])
        observe (fn [nodes volumes config]
                  (swap! events conj [nodes volumes config])
                  {:formats {} :processes (zipmap nodes (repeat (count @events)))})]
    (with-redefs [expansion/rolling-restart! (fn [_ _ _ ns volumes _ config & _]
                                              {:restarted (observe ns volumes config)})
                  expansion/restart! (constantly nil)
                  expansion/retirement! (fn [_ _ _ _ ns volumes _ config]
                                          {:surviving (observe ns volumes config)})
                  expansion/evidence! (fn [_ _ _ ns volumes _ config] (observe ns volumes config))
                  expansion/versioned-evidence! (constantly :verified)]
      (#'expansion/verify-restart! (atom []) test nil state)
      (#'expansion/retire! (atom []) test nil state)
      (is (= [[nodes after expected] [nodes after expected]
              [joining added expected] [joining added expected]]
             @events)))))

(deftest partial-reload-does-not-pass
  (let [complete {"reloaded" true "zeroDowntime" true "maintenanceExited" true
                  "aborted" false "transitionKind" "expand" "previousPoolCount" 1M
                  "newPoolCount" 2M "previousGeneration" 0M "newGeneration" 1M
                  "peerResults" [{"success" true} {"success" true}]}]
    (is (expansion/successful-reload? complete 1 2 "expand"))
    (doseq [incomplete [nil
                        (assoc complete "maintenanceExited" false)
                        (assoc complete "zeroDowntime" false)
                        (assoc complete "newGeneration" 0M)
                        (assoc complete "peerResults" [])
                        (assoc-in complete ["peerResults" 1 "success"] false)]]
      (is (not (expansion/successful-reload? incomplete 1 2 "expand"))))))

(deftest injected-fault-must-stop-the-exit-at-the-intended-preflight-check
  (let [peer "peer `n2:9000` is unreachable for hot-reload: transport timeout"
        config (str "local startup configuration file `" db/expansion-config-file
                    "` does not exist or is not writable; cannot persist topology")
        rejection (fn [cause]
                    {:status 412
                     :body (str "<Error><Code>PreconditionFailed</Code><Message>"
                                "Failed to exit pool maintenance: hot-reload aborted because preflight checks failed: "
                                cause "</Message></Error>")})
        check (fn [fault response]
                (#'expansion/preflight-fault! {:s3-port 9000} fault
                                              (if (= :peer-commit-drop fault) "n2" "n1") response))]
    (is (= {:fault :peer-commit-drop :stage :preflight :reason :peer-unreachable :endpoint "n2:9000"
            :initial-status 412 :victim "n2"}
           (check :peer-commit-drop (rejection peer))))
    (is (= {:fault :config-write-ro :stage :preflight :reason :config-not-writable :path db/expansion-config-file
            :initial-status 412 :victim "n1"}
           (check :config-write-ro (rejection config))))
    (doseq [[fault cause] [[:peer-commit-drop peer] [:config-write-ro config]]
            response [(assoc (rejection cause) :status 500)
                      (assoc (rejection cause) :status 403)
                      {:status 200 :body "{}"}
                      (rejection (if (= fault :peer-commit-drop) config peer))
                      (rejection (str "configuration drift; " cause))
                      (update (rejection cause) :body clojure.string/replace "preflight" "commit")
                      (update (rejection cause) :body clojure.string/replace "PreconditionFailed" "InternalError")]]
      (is (thrown? clojure.lang.ExceptionInfo (check fault response)) (pr-str [fault response])))
    (doseq [[fault cause] [[:peer-commit-drop "peer `n3:9000` is unreachable"]
                           [:peer-commit-drop "peer `n2:9001` is unreachable"]
                           [:peer-commit-drop "peer `n2:9000` configuration mismatch"]
                           [:config-write-ro "local startup configuration file `/other` is not writable"]
                           [:config-write-ro (str "local startup configuration file `" db/expansion-config-file "` is writable")]]]
      (is (thrown? clojure.lang.ExceptionInfo (check fault (rejection cause)))))))

(deftest aborted-preflight-cannot-leave-a-partial-cutover
  (let [entered {"activePoolCount" 1M "activeVolumes" ["a"] "activePools" [{"cmdLine" "a"}] "topologyGeneration" 7M}
        check #(#'expansion/unchanged-before-retry? entered %)]
    (is (check entered))
    (doseq [change [{"pendingCommit" {"epoch" 7M}} {"topologyGeneration" 8M}
                    {"activePoolCount" 2M} {"activeVolumes" ["b"]} {"activePools" [{"cmdLine" "b"}]}]]
      (is (not (check (merge entered change)))))))

(deftest both-replays-must-be-verified-noops-at-the-committed-generation
  (let [base {"processPid" 44M "activeVolumes" ["a" "b"] "activePools" [{"cmdLine" "a"} {"cmdLine" "b"}]}
        committed (assoc base "newGeneration" 7M)
        peer {"isLocal" true "success" true "configPersistedVerified" true "generation" 7M}
        noop (assoc base "reloaded" false "aborted" false "maintenanceExited" true "zeroDowntime" true
                    "transitionKind" "noop" "configPersistedVerified" true "peerResults" [peer]
                    "previousGeneration" 7M "newGeneration" 7M "previousPoolCount" 2M "newPoolCount" 2M)
        final (assoc base "active" false "deploymentId" "cluster" "topologyGeneration" 7M "activePoolCount" 2M)
        replay (fn [route code change]
                 (with-redefs [expansion/record-response!
                               (fn [_ _ _ _ op & _]
                                 (let [doc (if (= :pool-maintenance-status op) final noop)]
                                   (if (= route op) {:status code :body (merge doc change)} {:status 200 :body doc})))
                               admin/response-json :body]
                   (#'expansion/replay-expansion! (atom []) {} :http "n1" "exit" "a b" committed)))]
    (is (= {:replay-exit-status 200 :replay-reload-status 200 :transition :noop :generation 7M :post-pool-count 2M}
           (replay nil 200 {})))
    (doseq [route [:pool-maintenance-exit :pool-reload]
            change [{"transitionKind" "expand"} {"reloaded" true} {"aborted" true} {"maintenanceExited" false}
                    {"zeroDowntime" false} {"configPersistedVerified" false}
                    {"previousGeneration" 6M} {"newGeneration" 8M} {"previousPoolCount" 1M} {"newPoolCount" 3M}
                    {"peerResults" []} {"peerResults" [(assoc peer "success" false)]}
                    {"peerResults" [(assoc peer "generation" 8M)]}
                    {"peerResults" [(assoc peer "configPersistedVerified" false)]}]]
      (is (thrown? clojure.lang.ExceptionInfo (replay route 200 change)) (pr-str [route change])))
    (doseq [route [:pool-maintenance-exit :pool-reload :pool-maintenance-status]]
      (is (thrown? clojure.lang.ExceptionInfo (replay route 500 {})))
      (doseq [change [{"activeVolumes" ["b" "a"]} {"activePools" [{"cmdLine" "a"}]} {"processPid" 45M}]]
        (is (thrown? clojure.lang.ExceptionInfo (replay route 200 change)))))
    (doseq [change [{"topologyGeneration" 8M} {"activePoolCount" 3M} {"pendingCommit" {}}]]
      (is (thrown? clojure.lang.ExceptionInfo (replay :pool-maintenance-status 200 change))))))

(defn- live-put [node role start end]
  {:target-node node :role role :version-id "v-live" :put-start start :put-end end})

(def ^:private standby-response
  {:status 503 :subcause "readiness_pending" :readiness-pending "storage_quorum"})

(deftest missing-or-nonoverlapping-live-evidence-fails
  (let [run #(checker/check (expansion/expansion-checker)
                            {:expansion-mode :hot :expansion-scenario :append} % {})
        base [{:f :expand :type :invoke :time 10 :process 0}
              {:f :expand :type :ok :time 30 :process 0
               :value {:objects {:n1 {}} :cutover {:start 18 :end 22}}}
              {:f :verify-expansion-restart :type :ok :time 40 :process 0
               :value {:rolling {:steps [{:node "n1"} {:node "n2"}]} :objects {:n1 {}}}}
              {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
              {:f :retire :type :ok :time 50 :process 0 :value {:objects {:n2 {}}}}]
        span [{:f :expansion-canary :type :invoke :time 16 :process 1}
              {:f :expansion-canary :type :ok :time 24 :process 1
               :value (live-put "n2" :retained 17 21)}]
        joining-precommit-503 [{:f :expansion-canary :type :invoke :time 19 :process 3}
                               {:f :expansion-canary :type :info :time 20 :process 3
                                :value {:target-node "n3" :role :joining :pre-commit-503? true
                                        :put-start 19 :classified standby-response}}]
        preflight [{:f :expansion-canary :type :invoke :time 11 :process 1}
                   {:f :expansion-canary :type :ok :time 14 :process 1}]
        after [{:f :expansion-canary :type :invoke :time 26 :process 1}
               {:f :expansion-canary :type :ok :time 28 :process 1}]
        failed [{:f :expansion-canary :type :invoke :time 16 :process 1}
                {:f :expansion-canary :type :fail :time 24 :process 1}]]
    (is (false? (:valid? (run []))))
    (is (false? (:valid? (run (concat base preflight)))))
    (is (false? (:valid? (run (concat base after)))))
    (is (false? (:valid? (run (concat base failed)))))
    ;; Missing retire or missing rebalance must fail
    (is (false? (:valid? (run (concat (pop base) span)))))
    (is (false? (:valid? (run (concat (remove #(= :verify-rebalance (:f %)) base) span)))))
    ;; Valid with spanning retained canary and optional pre-commit 503 info on joining node
    (is (true? (:valid? (run (concat base span)))))
    (is (true? (:valid? (run (concat base span joining-precommit-503)))))
    (doseq [bad [{:role :joining} {:version-id nil} {:put-start nil} {:put-end 18}
                 {:put-start 22 :put-end 23} {:put-start 15} {:put-end 25}]]
      (let [result (run (concat base (update-in span [1 :value] merge bad)))]
        (is (false? (:valid? result)) (pr-str bad))
        (is (= 1 (:concurrent-canary-operations result)))
        (is (= [0] (:concurrent-retained-puts-per-cutover result)))))
    (doseq [bad [{:pre-commit-503? nil} {:put-start nil} {:classified {:status 503}}
                 {:classified (assoc standby-response :subcause "namespace_lock_timeout")}
                 {:classified (dissoc standby-response :readiness-pending)}]]
      (is (false? (:valid? (run (concat base span (update-in joining-precommit-503 [1 :value] merge bad)))))))
    (is (= [1] (:concurrent-retained-puts-per-cutover (run (concat base span)))))
    (is (= 2 (:rolling-restart-steps (run (concat base span)))))
    (is (true? (:valid? (run (concat base
                                     [{:f :expansion-canary :type :invoke :time 12 :process 2}
                                      {:f :expansion-canary :type :ok :time 17 :process 2
                                       :value {:target-node "n1" :role :coordinator}}]
                                     span)))))))

(deftest hot-canaries-continue-until-expand-completes
  (let [workload (expansion/workload {:expansion-scenario :append :expansion-mode :hot
                                      :rate 8 :time-limit 30})
        test {:concurrency 3 :rate 8 :time-limit 30
              :expansion-scenario :append :expansion-mode :hot :topology :1x4}
        generator ((:phased-generator-fn workload) test {} nil)]
    (loop [generator generator
           context (gen/context test)
           now 0
           seen-canaries 0
           expand-op nil
           expand-thread nil
           steps 0]
      (cond
        (> steps 40)
        (is false "Canaries did not stay active through expand.")

        (and expand-op (>= seen-canaries 2))
        (let [done (assoc expand-op :type :ok :time (+ now 1000000000))
              generator' (gen/update generator test context done)
              context' (ctx/free-thread context (+ now 1000000000) expand-thread)
              [next-op] (gen/op generator' test context')]
          (is (not= :expansion-canary (:f next-op)))
          (is (= :verify-expansion-restart (:f next-op))))

        :else
        (let [[op generator'] (gen/op generator test context)
              thread (ctx/process->thread context (:process op))
              busy (ctx/busy-thread context now thread)]
          (if (= :expand (:f op))
            (recur generator' busy now seen-canaries op thread (inc steps))
            (let [done (assoc op :type :ok :time (+ now 1000000000))]
              (recur (gen/update generator' test busy done)
                     (ctx/free-thread busy (+ now 1000000000) thread)
                     (+ now 1000000000)
                     (if (and expand-op (= :expansion-canary (:f op)))
                       (inc seen-canaries)
                       seen-canaries)
                     expand-op
                     expand-thread
                     (inc steps)))))))))

(deftest indeterminate-quorum-write-is-reconciled-after-recovery
  (let [unavailable {:write-available? false}
        available {:write-available? true}
        quorum {:class :indeterminate :status 503 :code "XMinioWriteQuorum"}
        insufficient {:class :indeterminate :status 503 :code "XMinioInsufficientWriteQuorum"}
        timeout {:class :indeterminate :status nil :code "SdkClientException"}
        absent {:present? false}
        present {:present? true :sha256 "abc" :version-id "v9"}
        proof #(expansion/quorum-write-proof %1 %2 %3 "abc")]
    (is (:proven? (proof unavailable quorum absent)))
    (is (:proven? (proof unavailable insufficient absent)))
    (is (= :indeterminate (:class (:write (proof unavailable quorum absent)))))
    (is (= :absent (:reconciled (:write (proof unavailable timeout absent)))))
    (is (not (:proven? (proof unavailable timeout absent))))
    (is (not (:proven? (proof unavailable quorum present))))
    (is (not (:proven? (proof unavailable timeout present))))
    (is (not (:proven? (proof unavailable {:class :indeterminate :status 503 :code "Other"} absent))))
    (is (not (:proven? (proof unavailable {:class :definite-fail :status 400 :code "InvalidRequest"} absent))))
    (is (not (:proven? (proof unavailable {:version-id "v1" :sha256 "abc"} absent))))
    (is (:proven? (proof available {:version-id "v1" :sha256 "abc"} absent)))
    (is (:proven? (proof available timeout present)))
    (is (= "v9" (:version-id (:canary (proof available timeout present)))))
    (is (not (:proven? (proof available timeout absent))))
    (is (not (:proven? (proof available timeout {:read-error {:class :indeterminate}}))))))

(def ^:private quorum-lock-log
  (clojure.string/join
   "\n"
   ["{\"event\":\"namespace_lock_acquire\",\"resource\":\"jepsen/one-node-down@latest\",\"mode\":\"Exclusive\",\"state\":\"timeout\",\"required_quorum\":2,\"achieved\":1}"
    "{\"event\":\"put_object_store_returned\",\"bucket\":\"jepsen\",\"key\":\"one-node-down\",\"request_id\":\"put-id\",\"result\":\"error\",\"error_code\":\"ServiceUnavailable\",\"lock_failure_reason\":\"timeout\"}"
    "{\"event\":\"http_request_completed\",\"request_id\":\"put-id\",\"method\":\"PUT\",\"uri\":\"/jepsen/one-node-down\",\"status_code\":503,\"subcause_503\":\"namespace_lock_timeout\"}"]))

(def ^:private quorum-disk-log
  (clojure.string/join
   "\n"
   ["{\"event\":\"set_disk_write\",\"bucket\":\"jepsen\",\"object\":\"one-node-down\",\"write_quorum\":3,\"available_writers\":2,\"state\":\"write_quorum_unavailable\"}"
    "{\"event\":\"put_object_store_returned\",\"bucket\":\"jepsen\",\"key\":\"one-node-down\",\"request_id\":\"put-id\",\"result\":\"error\",\"error_code\":\"ServiceUnavailable\",\"storage_error_code\":\"Some(InsufficientWriteQuorum)\"}"
    "{\"event\":\"http_request_completed\",\"request_id\":\"put-id\",\"method\":\"PUT\",\"uri\":\"/jepsen/one-node-down\",\"status_code\":503,\"subcause_503\":\"storage_write_quorum\"}"]))

(def ^:private healthy-local
  {:status 200
   :body (str "{\"ready\":true,\"details\":{\"poolMetadata\":{\"ready\":true},"
              "\"storage\":{\"source\":\"local_runtime\",\"readQuorum\":true,\"writeQuorum\":true,"
              "\"unavailableDrives\":[],\"missingDrives\":[]}}}")})

(def ^:private healthy-cluster {:status 200 :body "{\"ready\":true}"})

(defn- run-below-quorum! [events {:keys [log response visible timeout-ms restart-error]
                                :or {log quorum-lock-log response :unavailable timeout-ms 5000}}]
  (let [online? (atom true)
        clock (atom 0)
        phase #(if @online? :online :offline)
        observation-point (fn [conn] (or (:endpoint conn) (phase)))
        exception (fn [status code]
                    (-> (S3Exception/builder)
                        (.statusCode (int status))
                        (.requestId "put-id")
                        (.awsErrorDetails (-> (AwsErrorDetails/builder) (.errorCode code) (.build)))
                        (.build)))
        test {:topology :2x2 :nodes ["n1" "n2"] :s3-port 9000 :bucket "jepsen" :request-timeout-ms timeout-ms}
        state (atom {:seeds [{:key "seed" :version-id "v0" :sha256 "seed-hash"}]})]
    (with-redefs [expansion/stop! (fn [_ _] (reset! online? false))
                  expansion/boot! (fn [_ _] (swap! events conj :boot) (reset! online? true))
                  expansion/ready! (fn [_ _] (when restart-error (throw restart-error)))
                  expansion/recovery-ms #(deref clock)
                  expansion/wait-recovery-interval! (fn [ms] (swap! clock + ms))
                  admin/admin-request! (fn [{:keys [endpoint path]}]
                                         (swap! events conj [@clock endpoint path])
                                         (case path
                                           "/health/ready" healthy-local
                                           "/minio/health/cluster" healthy-cluster))
                  expansion/node-log-offsets! (fn [_ nodes] (swap! events conj [:offset nodes]) :offsets)
                  expansion/collect-node-logs! (fn [_ nodes offsets]
                                                  (swap! events conj [:logs (phase) nodes offsets])
                                                  {"n1" log})
                  s3/make-client identity
                  s3/close-client! (constantly nil)
                  s3/put-object! (fn [conn _ _ body]
                                   (swap! events conj [:put (phase) (:timeout-ms conn)])
                                   (case response
                                     :ack {:version-id "v" :sha256 (s3/sha256-hex body)}
                                     :timeout (throw (SocketTimeoutException. "timed out"))
                                     :structured (throw (exception 503 "XMinioWriteQuorum"))
                                     (throw (exception 503 "ServiceUnavailable"))))
                  s3/get-object! (fn [conn _ key & {:keys [version-id]}]
                                   (if (= key "seed")
                                     {:version-id version-id :sha256 "seed-hash"}
                                     (let [point (observation-point conn)]
                                       (swap! events conj [:get point])
                                       (cond
                                         (= visible [:object point]) {:version-id "v" :sha256 "bad"}
                                         (= visible [:error point]) (throw (exception 503 "SlowDown"))
                                         :else (throw (exception 404 "NoSuchKey"))))))
                  s3/list-versions! (fn [conn & _]
                                      (let [point (observation-point conn)
                                            entries [{:key "one-node-down" :version-id "v"}]]
                                        (swap! events conj [:list point])
                                        {:versions (if (= visible [:version point]) entries [])
                                         :delete-markers (if (= visible [:marker point]) entries [])}))]
      (#'expansion/verify-quorum! test {:timeout-ms timeout-ms} :http state))))

(deftest below-quorum-put-must-finish-before-recovery
  (let [events (atom [])
        result (run-below-quorum! events {})]
    (is (= :absent (get-in result [:write :reconciled])))
    (is (= "put-id" (get-in result [:write :request-id])))
    (is (= 3 (get-in result [:readmission :stable-rounds])))
    (is (= (zipmap ["n1" "n2"] (repeat {:get {:status 404 :code "NoSuchKey"}
                                         :versions 0 :delete-markers 0 :present? false}))
           (get-in result [:write :after-readmission])))
    (is (= (concat [[:offset ["n1"]] [:put :offline 20000] [:logs :offline ["n1"] :offsets]
                    [:get :offline] [:list :offline] :boot [:get :online] [:list :online]]
                   (for [ms [0 2000 4000] node ["n1" "n2"] path ["/health/ready" "/minio/health/cluster"]]
                     [ms (str "http://" node ":9000") path])
                   (for [node ["n1" "n2"] op [:get :list]]
                     [op (str "http://" node ":9000")]))
           @events)))
  (let [events (atom [])]
    (is (= :absent (get-in (run-below-quorum! events {:response :structured :timeout-ms 30000})
                            [:write :reconciled])))
    (is (some #{[:put :offline 30000]} @events)))
  (doseq [opts (concat [{:response :ack} {:response :timeout}]
                       (for [phase [:offline :online] kind [:object :version :marker :error]]
                         {:response :structured :visible [kind phase]}))]
    (let [events (atom [])]
      (is (thrown? clojure.lang.ExceptionInfo (run-below-quorum! events opts)) (pr-str opts))
      (is (some #{:boot} @events))
      (is (not-any? #(and (vector? %) (number? (first %))) @events))))
  (let [cleanup (ex-info "restart failed" {})
        failure (try (run-below-quorum! (atom []) {:response :ack :restart-error cleanup})
                     (catch clojure.lang.ExceptionInfo e e))]
    (is (re-find #"did not produce a proven rejection" (.getMessage failure)))
    (is (= [cleanup] (vec (.getSuppressed failure))))))

(deftest below-quorum-absence-must-hold-on-each-readmitted-node
  (doseq [node ["n1" "n2"] kind [:object :version :marker :error]]
    (let [events (atom [])
          endpoint (str "http://" node ":9000")
          failure (try (run-below-quorum! events {:visible [kind endpoint]})
                       (catch clojure.lang.ExceptionInfo error error))]
      (is (= node (:node (ex-data failure))) (pr-str [node kind]))
      (is (some #{[4000 "http://n2:9000" "/minio/health/cluster"]} @events))
      (is (= [:list endpoint] (last @events))))))

(deftest acknowledged-quorum-readback-failure-cannot-be-reconciled-as-a-put-timeout
  (doseq [fault [:timeout :corrupt :wrong-version]]
    (let [nodes ["n1" "n2" "n3"]
          test {:nodes nodes :topology :3x2 :bucket "jepsen" :s3-port 9000}
          state (atom {:retained nodes :seeds [{:key "seed" :version-id "v0" :sha256 "seed-hash"}]})
          restarted (atom false)
          digest (s3/sha256-hex "acknowledgment-under-one-node-loss")
          ack {:version-id "v1" :sha256 digest}]
      (with-redefs [expansion/stop! (constantly nil)
                    expansion/boot! (fn [& _] (reset! restarted true))
                    expansion/ready! (constantly nil)
                    expansion/survivor-writes! (constantly [])
                    expansion/await-retained-readmission! (constantly {})
                    s3/put-object! (constantly ack)
                    s3/list-versions! (constantly {:versions [{:key "one-node-down" :version-id "v2"}]
                                                   :delete-markers []})
                    s3/get-object! (fn [_ _ key & {:keys [version-id]}]
                                     (cond
                                       (= key "seed") {:version-id version-id :sha256 "seed-hash"}
                                       @restarted (assoc ack :version-id "v2")
                                       :else (do
                                               (is (= "v1" version-id))
                                               (case fault
                                                 :timeout (throw (SocketTimeoutException. "read timed out"))
                                                 :corrupt (assoc ack :sha256 "wrong")
                                                 :wrong-version (assoc ack :version-id "v2")))))]
        (let [outcome (try (#'expansion/verify-quorum! test {} :http state)
                           (catch Exception e e))]
          (is @restarted)
          (is (= [(assoc ack :key "one-node-down")] (:canaries @state)))
          (if (= :timeout fault)
            (is (instance? SocketTimeoutException outcome))
            (is (instance? clojure.lang.ExceptionInfo outcome))))))))

(deftest recovering-peer-does-not-hide-survivor-write-failures
  (doseq [fault [nil :timeout :corrupt :wrong-version :missing-version]]
    (let [nodes ["n1" "n2" "n3"]
          test {:nodes nodes :topology :3x2 :bucket "jepsen" :s3-port 9000}
          state (atom {:retained nodes :seeds [{:key "seed" :version-id "v0" :sha256 "seed-hash"}]})
          phase (atom :offline)
          events (atom [])
          clock (atom 0)
          versions (atom {})]
      (with-redefs [expansion/stop! (constantly nil)
                    expansion/boot! (fn [_ _] (reset! phase :returning))
                    expansion/ready! (fn [_ _] (reset! phase :ready))
                    expansion/await-retained-readmission! (fn [& _] (reset! phase :admitted) {})
                    util/relative-time-nanos #(swap! clock inc)
                    s3/make-client identity
                    s3/close-client! (constantly nil)
                    s3/put-object! (fn [conn _ key body]
                                     (when-not (= key "one-node-down")
                                       (swap! events conj [@phase key (:endpoint conn) (:timeout-ms conn)]))
                                     (when (and (= key "recovery-n2") (= fault :timeout))
                                       (throw (SocketTimeoutException. "timeout")))
                                     (let [version {:version-id (str "v-" key) :sha256 (s3/sha256-hex body)}]
                                       (swap! versions assoc key version)
                                       version))
                    s3/get-object! (fn [_ _ key & {:keys [version-id]}]
                                     (cond
                                       (= key "seed") {:version-id version-id :sha256 "seed-hash"}
                                       (and (= key "recovery-n2") (= fault :corrupt)) {:version-id version-id :sha256 "wrong"}
                                       (and (= key "recovery-n2") (= fault :wrong-version)) (assoc (get @versions key) :version-id "v2")
                                       (and (= key "recovery-n2") (= fault :missing-version)) (dissoc (get @versions key) :version-id)
                                       (= version-id (get-in @versions [key :version-id])) (get @versions key)))]
        (let [outcome (try (#'expansion/verify-quorum! test {} :http state)
                           (catch clojure.lang.ExceptionInfo e e))]
          (is (= [[:returning "recovery-n1" "http://n1:9000" 5000]
                  [:returning "recovery-n2" "http://n2:9000" 5000]]
                 (sort-by second @events)))
          (is (= (set (keys @versions)) (set (map :key (:canaries @state)))))
          (if fault
            (do (is (instance? clojure.lang.ExceptionInfo outcome))
                (is (= :ready @phase))
                (is (= "n2" (get-in (ex-data outcome) [:survivor-writes 1 :target-node]))))
            (do (is (= :admitted @phase))
                (is (not (contains? (:write outcome) :after-readmission)))
                (is (= ["v-recovery-n1" "v-recovery-n2"]
                       (mapv :version-id (get-in outcome [:readmission :survivor-writes])))))))))))

(deftest retained-drives-must-be-online-for-three-consecutive-rounds
  (let [nodes ["n1" "n2" "n3"]
        returning (update healthy-local :body clojure.string/replace
                          "\"unavailableDrives\":[]" "\"unavailableDrives\":[{\"runtimeState\":\"returning\"}]")
        missing (update healthy-local :body clojure.string/replace
                        "\"missingDrives\":[]" "\"missingDrives\":[{\"diskIndex\":1}]")]
    (doseq [[bad-path bad-response]
            [["/health/ready" returning] ["/health/ready" missing]
             ["/health/ready" healthy-cluster]
             ["/health/ready" (assoc healthy-local :status 503)]
             ["/health/ready" (assoc healthy-local :body "malformed")]
             ["/health/ready" (ConnectException. "unreachable")]
             ["/minio/health/cluster" (assoc healthy-cluster :status 503)]
             ["/minio/health/cluster" {:status 200 :body "{\"ready\":false}"}]]]
      (let [clock (atom 0)]
        (with-redefs [expansion/recovery-ms #(deref clock)
                      expansion/wait-recovery-interval! (fn [ms] (swap! clock + ms))
                      admin/admin-request! (fn [{:keys [endpoint path]}]
                                             (cond
                                               (and (= 4000 @clock) (= "http://n2:9000" endpoint) (= path bad-path))
                                               (if (instance? Exception bad-response) (throw bad-response) bad-response)
                                               (= "/health/ready" path) healthy-local
                                               :else healthy-cluster))]
          (let [proof (#'expansion/await-retained-readmission! {} :http nodes 0)]
            (is (= {:rounds 6 :stable-rounds 3 :elapsed-ms 10000}
                   (select-keys proof [:rounds :stable-rounds :elapsed-ms])))
            (is (= nodes (mapv :node (:nodes proof))))))))))

(deftest retained-drive-readmission-shares-one-budget-across-nodes-and-samples
  (let [clock (atom 500)
        timeouts (atom [])]
    (with-redefs [expansion/recovery-ms #(deref clock)
                  expansion/wait-recovery-interval! (fn [ms] (swap! clock + ms))
                  admin/admin-request! (fn [{:keys [timeout-ms path]}]
                                         (swap! timeouts conj timeout-ms)
                                         (swap! clock + 250)
                                         (if (= path "/health/ready") healthy-local healthy-cluster))]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Timed out"
                            (#'expansion/await-retained-readmission! {:ready-timeout-sec 4} :http ["n1" "n2"] 0)))
      (is (= [2000 2000 2000 2000 500 250] @timeouts))
      (is (= 4000 @clock)))))

(deftest generic-503-needs-correlated-lock-quorum-evidence
  (doseq [[old replacement] [["put-id" "other-id"]
                             ["PUT" "GET"]
                             ["/jepsen/one-node-down" "/jepsen/other"]
                             ["namespace_lock_timeout" "backend_busy"]
                             ["one-node-down@latest" "other@latest"]
                             ["Exclusive" "Shared"]
                             ["\"achieved\":1" "\"achieved\":2"]
                             ["\"required_quorum\":2" "\"required_quorum\":3"]
                             ["lock_failure_reason" "other_reason"]]]
    (let [log (clojure.string/replace quorum-lock-log old replacement)]
      (is (thrown? clojure.lang.ExceptionInfo (run-below-quorum! (atom []) {:log log})) old)))
  (doseq [log ["" (str quorum-lock-log "\n" quorum-lock-log)]]
    (is (thrown? clojure.lang.ExceptionInfo (run-below-quorum! (atom []) {:log log})))))

(deftest generic-503-needs-correlated-disk-quorum-evidence
  (is (= {:kind :disk-write :request-id "put-id" :resource "/jepsen/one-node-down"
          :required 3 :achieved 2}
         (get-in (run-below-quorum! (atom []) {:log quorum-disk-log}) [:write :quorum-evidence])))
  (is (not (:proven? (expansion/quorum-write-proof {:write-available? false}
                                                  {:class :indeterminate :status 503 :code "SlowDown"}
                                                  {:present? false} "abc"))))
  (doseq [[old replacement] [["put-id" "other-id"]
                             ["storage_write_quorum" "storage_read_quorum"]
                             ["InsufficientWriteQuorum" "InsufficientReadQuorum"]
                             ["\"available_writers\":2" "\"available_writers\":1"]
                             ["\"available_writers\":2" "\"available_writers\":3"]
                             ["\"write_quorum\":3" "\"write_quorum\":4"]
                             ["write_quorum_unavailable" "write_quorum_met"]]]
    (let [log (clojure.string/replace quorum-disk-log old replacement)]
      (is (thrown? clojure.lang.ExceptionInfo (run-below-quorum! (atom []) {:log log})) old))))

(defn- sha256-file [path]
  (let [digest (MessageDigest/getInstance "SHA-256")
        buffer (byte-array 65536)]
    (with-open [stream (java.io.FileInputStream. path)]
      (loop []
        (let [n (.read stream buffer)]
          (when (pos? n)
            (.update digest buffer 0 n)
            (recur)))))
    (.formatHex (HexFormat/of) (.digest digest))))

(deftest expansion-gate-rejects-binary-swaps-and-allocates-variable-shape-nodes
  (let [candidate (java.io.File/createTempFile "expansion-candidate" ".bin")
        _ (spit candidate "pinned-candidate")
        sha (sha256-file candidate)
        base {:workload :expansion-gate
              :topology :1x2
              :expansion-mode :hot
              :expansion-scenario :append
              :pools 2
              :concurrency 2
              :nodes topo/default-jepsen-nodes
              :host-template "n%d"
              :rate 1
              :time-limit 5
              :faults #{:partition}
              :local-binary (.getAbsolutePath candidate)
              :candidate-sha256 sha}]
    (try
      (doseq [swap [{:faults #{:rolling-upgrade}}
                    {:faults #{:partition :rolling-upgrade}}
                    {:upgrade-from-binary (.getAbsolutePath candidate)}
                    {:faults #{:rolling-upgrade}
                     :upgrade-from-binary (.getAbsolutePath candidate)}]]
        (is (thrown-with-msg?
             clojure.lang.ExceptionInfo
             #"pinned candidate"
             (core/rustfs-test (merge base swap)))))
      (let [built (core/rustfs-test base)]
        (is (:expansion-gate? built))
        (is (= sha (:candidate-sha256 built)))
        (is (= ["n1" "n2"] (:nodes built)))
        (is (not (core/binary-swap-requested? built))))

      ;; Variable-shape 1x4 + 2x2 allocates 3 nodes with per-node drives {n1: 4, n2: 2, n3: 2}
      (let [built-shape (core/rustfs-test (assoc base :topology :1x4 :expansion-scenario :shape-1x4-2x2))]
        (is (= ["n1" "n2" "n3"] (:nodes built-shape)))
        (is (= {"n1" 4 "n2" 2 "n3" 2} (:node-drives built-shape)))
        (is (= 4 (db/node-drives built-shape "n1")))
        (is (= 2 (db/node-drives built-shape "n2"))))

      ;; Multi-set 4x4 + 4x8 allocates 8 nodes with per-node drives {n1..n4: 4, n5..n8: 8}
      (let [built-multi (core/rustfs-test (assoc base :topology :4x4 :expansion-scenario :multiset-4x4-4x8))]
        (is (= 8 (count (:nodes built-multi))))
        (is (= 4 (db/node-drives built-multi "n1")))
        (is (= 8 (db/node-drives built-multi "n5"))))

      ;; Expansion-window fault scenarios construct cleanly
      (doseq [fault-scen [:fault-peer-commit-drop :fault-config-write-ro :fault-retry-idempotency]]
        (let [built-fault (core/rustfs-test (assoc base :topology :3x2 :expansion-scenario fault-scen))]
          (is (= 6 (count (:nodes built-fault))))
          (is (expansion/fault-scenario? fault-scen))))
      (finally (.delete candidate)))))

(deftest comparison-rejects-unknown-artifacts-and-drift
  (let [policy {"drivesPerSet" 6 "parityDrives" 2}
        result {:valid? true
                :workload {:valid? true :evidence-tier :independent-devices
                           :admission-policy-commit expansion/admission-policy-commit
                           :mode :hot :candidate-sha256 "candidate"
                           :scenario :append
                           :logical-topologies {:baseline [policy] :expanded [policy policy]
                                                :restarted [policy policy] :survivors [policy]}
                           :fixture-digests {["a" "one"] 2 ["b" "two"] 2}}}
        cold (assoc-in result [:workload :mode] :cold)
        compare #(expansion/compare-gate-results! "candidate" :append result %)]
    (is (true? (:valid? (compare cold))))
    (doseq [mismatch [(assoc cold :valid? :unknown)
                      (assoc-in cold [:workload :mode] :hot)
                      (assoc-in cold [:workload :evidence-tier] :smoke)
                      (assoc-in cold [:workload :candidate-sha256] "different")
                      (assoc-in cold [:workload :admission-policy-commit] "different")
                      (assoc-in cold [:workload :logical-topologies :restarted] [policy])
                      (assoc-in cold [:workload :fixture-digests ["b" "two"]] 0)]]
      (is (thrown? clojure.lang.ExceptionInfo (compare mismatch))))))

;; ---------------------------------------------------------------------------
;; RSI Campaign Regression Tests (Bugs #15 - #21)
;; ---------------------------------------------------------------------------

(deftest heterogeneous-three-pool-expansion-regression-bug-16
  (testing "4x4 (1x16) -> +8x8 (4x16) -> +12x4 (3x16) scenario planning, geometry tuples [(1,16,4),(4,16,4),(3,16,4)], and formats"
    (let [nodes (mapv #(str "n" %) (range 1 25))
          scenario :heterogeneous-3pool-4x4-8x8-12x4
          test-map {:topology :4x4
                    :expansion-scenario scenario
                    :expansion-mode :hot
                    :s3-port 9000
                    :nodes nodes}
          cfg (expansion/target-config test-map)
          volumes (:after cfg)
          geometry (:target-geometry cfg)
          valid-doc {"activeVolumes" ["http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                      "http://n{5...12}:9000/var/lib/rustfs/data{1...8}"
                                      "http://n{13...24}:9000/var/lib/rustfs/data{1...4}"]
                     "activePoolCount" 3
                     "activePools" [{"poolIndex" 0
                                     "cmdLine" "http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
                                     "setCount" 1 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 16}
                                    {"poolIndex" 1
                                     "cmdLine" "http://n{5...12}:9000/var/lib/rustfs/data{1...8}"
                                     "setCount" 4 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 64}
                                    {"poolIndex" 2
                                     "cmdLine" "http://n{13...24}:9000/var/lib/rustfs/data{1...4}"
                                     "setCount" 3 "drivesPerSet" 16 "parityDrives" 4 "dataDrives" 12 "endpointCount" 48}]}
          by-node (expansion/node-format-expectations nodes geometry)
          set-16 (vec (repeat 16 "d"))
          formats (merge
                   (into {} (for [n (subvec nodes 0 4)]
                              [n (mapv (fn [i] {:id "dep-3p" :disk (str n "-" i) :sets [set-16]}) (range 4))]))
                   (into {} (for [n (subvec nodes 4 12)]
                              [n (mapv (fn [i] {:id "dep-3p" :disk (str n "-" i) :sets (vec (repeat 4 set-16))}) (range 8))]))
                   (into {} (for [n (subvec nodes 12 24)]
                              [n (mapv (fn [i] {:id "dep-3p" :disk (str n "-" i) :sets (vec (repeat 3 set-16))}) (range 4))])))]
      (is (expansion/scenario-supported? :4x4 :hot scenario))
      (is (expansion/scenario-supported? :4x4 :cold scenario))
      (is (not (expansion/scenario-supported? :3x2 :hot scenario)))
      (is (expansion/positive-append-scenario? scenario))
      (is (= 3 (expansion/scenario-pool-count scenario)))
      (is (= 24 (expansion/required-nodes :4x4 scenario)))
      (is (= [[1 16 4] [4 16 4] [3 16 4]] (expansion/geometry-tuples geometry)))
      (is (= [[1 16 4] [4 16 4] [3 16 4]] (:target-geometry-tuples cfg)))
      (is (= 2 (count (:stages cfg))))
      (is (= [[1 16 4] [4 16 4]] (expansion/geometry-tuples (:target-geometry (first (:stages cfg))))))
      (is (= [[1 16 4] [4 16 4] [3 16 4]] (expansion/geometry-tuples (:target-geometry (second (:stages cfg))))))
      (is (true? (expansion/geometry-valid? valid-doc volumes geometry)))
      ;; Wrong setCount or endpointCount on Pool 1 (8x8) or Pool 2 (12x4) must fail
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 1 "setCount"] 2) volumes geometry)))
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 2 "setCount"] 4) volumes geometry)))
      (is (false? (expansion/geometry-valid?
                   (assoc-in valid-doc ["activePools" 2 "endpointCount"] 64) volumes geometry)))
      ;; Format validation across all 24 nodes and 128 drives
      (is (= 128 (reduce + 0 (map count (vals formats)))))
      (is (true? (expansion/formats-valid? formats by-node "dep-3p")))
      (is (false? (expansion/formats-valid?
                   (assoc-in formats ["n13" 0 :sets] [set-16 set-16]) by-node "dep-3p")))
      ;; One-node loss quorums for 8x8 and 12x4
      (is (= {:remaining 14 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
             (expansion/node-loss-expectation (expansion/profiles :8x8))))
      (is (= {:remaining 14 :read-quorum 12 :write-quorum 12 :read-available? true :write-available? true}
             (expansion/node-loss-expectation (expansion/profiles :12x4))))))

  (testing "core/rustfs-test constructs heterogeneous 3-pool expansion-gate with --pools 3 and rejects --pools 2"
    (let [candidate (java.io.File/createTempFile "expansion-3pool" ".bin")
          _ (spit candidate "pinned-3pool")
          sha (sha256-file candidate)
          base {:workload :expansion-gate
                :topology :4x4
                :expansion-mode :hot
                :expansion-scenario :heterogeneous-3pool-4x4-8x8-12x4
                :pools 3
                :concurrency 4
                :nodes topo/default-jepsen-nodes
                :host-template "n%d"
                :rate 1
                :time-limit 5
                :faults #{:partition}
                :local-binary (.getAbsolutePath candidate)
                :candidate-sha256 sha}]
      (try
        (let [built (core/rustfs-test base)]
          (is (= 24 (count (:nodes built))))
          (is (= 4 (db/node-drives built "n1")))
          (is (= 8 (db/node-drives built "n5")))
          (is (= 4 (db/node-drives built "n13")))
          (is (= 4 (db/node-drives built "n24"))))
        (is (thrown? clojure.lang.ExceptionInfo
                     (core/rustfs-test (assoc base :pools 2))))
        (finally (.delete candidate))))))

(deftest retryable-standby-preflight-classification-bug-17
  (testing "ready preflight converges cleanly"
    (let [resp {:status 200
                :body "{\"readyForHotReload\":true,\"maintenanceActive\":true,\"errors\":[]}"}
          cls (expansion/classify-preflight-response resp)]
      (is (= :ready (:state cls)))
      (is (false? (:retryable? cls)))))

  (testing "the new-pool reachability summary can accompany a transient peer failure"
    (let [summary "new pool 1 (`http://n2:9000/d{1...2}`) has only 0/2 reachable drives; all drives must be online before expansion"
          classify (fn [other]
                     (expansion/classify-preflight-response
                      {:status 200 :body (str "{\"maintenanceActive\":true,\"readyForHotReload\":false,\"errors\":[\""
                                              other "\",\"" summary "\"]}")}))]
      (is (= :retryable-bootstrap (:state (classify "peer `n2:9000` is unreachable for hot-reload"))))
      (is (= :terminal-error (:state (classify summary))))
      (is (= :terminal-error (:state (classify "foreign deployment ID"))))
      (is (= :terminal-error (:state (classify "unrecognized disk error"))))))

  (testing "mid-init standby candidate pool format bootstrap errors classify as retryable"
    (doseq [resp [{:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"standby candidate pool format.json not initialized yet\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"candidate pool 1 disk /var/lib/rustfs/data1 unformatted during mid-init bootstrap\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"candidatePools\":[{\"poolIndex\":1,\"error\":\"waiting for standby peer n5:9000 format bootstrap\"}]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"dial tcp 10.0.0.5:9000: connection refused\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[]}"}
                  {:status 503
                   :body "{\"error\":\"standby peer temporarily unavailable\"}"}
                  {:status 425
                   :body "standby format bootstrap still starting"}]]
      (let [cls (expansion/classify-preflight-response resp)]
        (is (= :retryable-bootstrap (:state cls)) (str "Expected retryable for " resp))
        (is (true? (:retryable? cls)) (str "Expected :retryable? true for " resp)))))

  (testing "hard policy, stripe width, parity drift, foreign deployment, or maintenance-inactive errors fail fast"
    (doseq [resp [{:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"erasure stripe width mismatch: existing W=16 vs candidate W=8\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"inconsistent storage class parity EC:4 vs EC:2\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"disk already formatted with different deployment ID\"]}"}
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":false,\"errors\":[\"maintenance mode not active\"]}"}
                  {:status 400
                   :body "{\"error\":\"invalid volume syntax\"}"}
                  ;; Mixed retryable + terminal error MUST fail fast (never mask terminal conflict!)
                  {:status 200
                   :body "{\"readyForHotReload\":false,\"maintenanceActive\":true,\"errors\":[\"standby format.json initializing\",\"stripe width mismatch: W=16 vs W=8\"]}"}]]
      (let [cls (expansion/classify-preflight-response resp)]
        (is (= :terminal-error (:state cls)) (str "Expected terminal error for " resp))
        (is (false? (:retryable? cls)) (str "Expected :retryable? false for " resp))))))

(deftest partitioned-delete-storm-and-delete-recovery-checker-bugs-15-and-18
  (testing "analyze-delete-recovery-logs catches BucketNotEmpty, blocked_delete_generation_conflict, and DeleteRecoveryLegacyAmbiguous"
    (let [clean (expansion/analyze-delete-recovery-logs
                 {"n1" "INFO server ready\nINFO delete recovery completed cleanly\n"
                  "n2" "INFO bucket deleted"})
          dirty (expansion/analyze-delete-recovery-logs
                 {"n1" "WARN delete_bucket failed: BucketNotEmpty on bucket jepsen-storm\n"
                  "n2" "ERROR scanner delete recovery hit blocked_delete_generation_conflict for key storm-k-1\n"
                  "n3" "WARN DeleteRecoveryLegacyAmbiguous detected on xl.meta during post-partition heal\n"})]
      (is (true? (:clean? clean)))
      (is (zero? (:anomaly-count clean)))
      (is (false? (:clean? dirty)))
      (is (= 3 (:anomaly-count dirty)))
      (is (= 1 (count (get-in dirty [:by-kind :bucket-not-empty]))))
      (is (= 1 (count (get-in dirty [:by-kind :blocked-delete-generation-conflict]))))
      (is (= 1 (count (get-in dirty [:by-kind :delete-recovery-legacy-ambiguous]))))))

  (testing "bucket-not-empty-error? recognizes S3 BucketNotEmpty errors"
    (is (true? (s3/bucket-not-empty-error? {:status 409 :code "BucketNotEmpty" :message "The bucket you tried to delete is not empty"})))
    (is (false? (s3/bucket-not-empty-error? {:status 404 :code "NoSuchBucket" :message "Not found"}))))

  (testing "partition-delete-storm-checker passes clean post-heal DeleteBucket and fails closed on Bug #15/#18 regressions"
    (let [chk (expansion/partition-delete-storm-checker)
          no-partition-ops [{:index 0 :time 1 :process 0 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                            {:index 1 :time 2 :process 0 :type :ok     :f :storm-overwrite :value {:key "storm-k-1" :sha256 "s1"}}
                            {:index 2 :time 3 :process 1 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                            {:index 3 :time 4 :process 1 :type :info   :f :storm-overwrite :value {:key "storm-k-1"}}
                            {:index 4 :time 5 :process 0 :type :invoke :f :storm-delete :value {:key "storm-k-1"}}
                            {:index 5 :time 6 :process 0 :type :ok     :f :storm-delete :value {:key "storm-k-1"}}]
          storm-ops [{:index 0 :time 1 :process :nemesis :type :info :f :start-partition :value :one}
                     {:index 1 :time 2 :process 0 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 2 :time 3 :process 0 :type :ok     :f :storm-overwrite :value {:key "storm-k-1" :sha256 "s1"}}
                     {:index 3 :time 4 :process 1 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 4 :time 5 :process 1 :type :info   :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 5 :time 6 :process 0 :type :invoke :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 6 :time 7 :process 0 :type :ok     :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 7 :time 8 :process :nemesis :type :info :f :stop-partition :value :healed}]
          clean-verify {:index 8 :time 9 :process 0 :type :ok :f :storm-delete-bucket-verify
                        :value {:cleanliness {:bucket "jepsen-delete-storm"
                                              :purged-objects 0
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :absent-after-delete? true}
                                :cross-node-absent? true
                                :node-logs {"n1" "INFO clean\n" "n2" "INFO clean\n"}}}]
      ;; Clean pass with partition/heal and overlapping storm mutations
      (is (true? (:valid? (checker/check chk nil (h/history (conj storm-ops clean-verify)) {}))))
      ;; Anti-vacuous: no partition events (--faults '') -> :unknown
      (is (= :unknown (:valid? (checker/check chk nil (h/history (conj no-partition-ops (assoc clean-verify :index 6 :time 7))) {}))))
      ;; Anti-vacuous: missing storm ops, missing cleanliness, missing logs, or empty :node-logs {} -> :unknown
      (is (= :unknown (:valid? (checker/check chk nil (h/history storm-ops) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (h/history [clean-verify]) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (h/history (conj storm-ops (update clean-verify :value dissoc :node-logs))) {}))))
      (is (= :unknown (:valid? (checker/check chk nil (h/history (conj storm-ops (assoc-in clean-verify [:value :node-logs] {}))) {}))))
      ;; Bug #15 / #18 failure: DeleteBucket returned BucketNotEmpty
      (let [bne (assoc-in clean-verify [:value :cleanliness]
                          {:bucket "jepsen-delete-storm"
                           :remaining-objects 0
                           :remaining-versions 0
                           :delete-bucket-ok? false
                           :bucket-not-empty? true
                           :delete-error {:status 409 :code "BucketNotEmpty"}
                           :absent-after-delete? false})
            res (checker/check chk nil (h/history (conj storm-ops bne)) {})]
        (is (false? (:valid? res)))
        (is (= :delete-bucket-not-empty (:type (first (:errors res))))))
      ;; Bug #15 / #18 failure: blocked_delete_generation_conflict in server logs
      (let [gen-conflict (assoc-in clean-verify [:value :node-logs "n2"]
                                   "WARN blocked_delete_generation_conflict on bucket jepsen-delete-storm")
            res (checker/check chk nil (h/history (conj storm-ops gen-conflict)) {})]
        (is (false? (:valid? res)))
        (is (= :delete-recovery-log-anomaly (:type (first (:errors res))))))
      ;; Bug #18 failure: DeleteRecoveryLegacyAmbiguous in server logs
      (let [legacy-amb (assoc-in clean-verify [:value :node-logs "n1"]
                                 "ERROR DeleteRecoveryLegacyAmbiguous while reconciling storm-k-1")
            res (checker/check chk nil (h/history (conj storm-ops legacy-amb)) {})]
        (is (false? (:valid? res)))
        (is (= :delete-recovery-log-anomaly (:type (first (:errors res))))))
      ;; Bucket resurrection on a peer node
      (let [peer-ghost (assoc-in clean-verify [:value :cross-node-absent?] false)
            res (checker/check chk nil (h/history (conj storm-ops peer-ghost)) {})]
        (is (false? (:valid? res)))
        (is (= :bucket-resurrected-on-peer-node (:type (first (:errors res))))))
      ;; Workload is registered in explicitly-configured-workloads and constructible
      (is (contains? workloads/explicitly-configured-workloads :partition-delete-storm))
      (is (some? (:checker (expansion/partition-delete-storm-workload {:bucket "b"})))))))

(deftest post-hot-reload-scanner-leader-rebind-regression-bug-19
  (testing "expansion-transition-class distinguishes Local -> DistErasure from multi-pool expansion"
    (is (= :local-to-dist-erasure (expansion/expansion-transition-class ["n1"] ["n1" "n2"])))
    (is (= :local-to-dist-erasure (expansion/expansion-transition-class ["n1"] ["n1" "n2" "n3"])))
    (is (= :multi-pool-expansion (expansion/expansion-transition-class ["n1" "n2" "n3" "n4"] (mapv #(str "n" %) (range 1 13))))))

  (testing "evaluate-scanner-leader-rebind passes clean Local->DistErasure and multi-pool transitions and catches Bug #19"
    (let [local->dist-ok
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2" "n3"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\",\"active\":true}"}
                               "n2" {:status 200 :body "{\"leader\":\"n1:9000\",\"active\":true}"}
                               "n3" {:status 200 :body "{\"leader\":\"n1:9000\",\"active\":true}"}}
            :node-logs {"n1" "INFO scanner leader rebound to distributed lock pool\n"
                        "n2" "INFO scanner follower synced\n"
                        "n3" "INFO scanner follower synced\n"}
            :require-leader-field? true})
          multi-pool-ok
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1" "n2" "n3" "n4"]
            :after-nodes ["n1" "n2" "n3" "n4" "n5" "n6" "n7" "n8"]
            :before-generation 1
            :after-generation 2
            :scanner-statuses (into {} (for [i (range 1 9)]
                                         [(str "n" i) {:status 200 :body "{\"leader\":\"n5:9000\",\"active\":true}"}]))
            :node-logs (into {} (for [i (range 1 9)] [(str "n" i) "INFO scanner cycle ok\n"]))
            :require-leader-field? true})
          no-lock-clients
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                               "n2" {:status 200 :body "{\"leader\":\"n1:9000\"}"}}
            :node-logs {"n1" "ERROR scanner: failed to acquire leader lock: No lock clients available\n"
                        "n2" "INFO ready\n"}})
          stale-leader
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"local-stale-node\"}"}
                               "n2" {:status 200 :body "{\"leader\":\"local-stale-node\"}"}}
            :node-logs {"n1" "" "n2" ""}})
          split-leader
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1" "n2"]
            :after-nodes ["n1" "n2" "n3" "n4"]
            :before-generation 1
            :after-generation 2
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                               "n2" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                               "n3" {:status 200 :body "{\"leader\":\"n3:9000\"}"}
                               "n4" {:status 200 :body "{\"leader\":\"n3:9000\"}"}}
            :node-logs {"n1" "" "n2" "" "n3" "" "n4" ""}})]
      (is (true? (:valid? local->dist-ok)))
      (is (= :local-to-dist-erasure (:transition-class local->dist-ok)))
      (is (= "n1:9000" (:leader local->dist-ok)))
      (is (true? (:valid? multi-pool-ok)))
      (is (= :multi-pool-expansion (:transition-class multi-pool-ok)))
      (is (false? (:valid? no-lock-clients)))
      (is (= :scanner-no-lock-clients-available (:type (first (:errors no-lock-clients)))))
      (is (false? (:valid? stale-leader)))
      (is (= :scanner-leader-not-rebound (:type (first (:errors stale-leader)))))
      (is (false? (:valid? split-leader)))
      (is (= :scanner-leader-disagreement (:type (first (:errors split-leader)))))))

  (testing "scanner-leader-rebind-checker and expansion-checker reject Bug #19 failures"
    (let [chk (expansion/scanner-leader-rebind-checker)
          ok-ev {:before-nodes ["n1"] :after-nodes ["n1" "n2"]
                 :before-generation 0 :after-generation 1
                 :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                                    "n2" {:status 200 :body "{\"leader\":\"n1:9000\"}"}}
                 :node-logs {"n1" "INFO ok" "n2" "INFO ok"}}
          bad-ev (assoc-in ok-ev [:node-logs "n2"] "WARN scanner lock error: No lock clients available")]
      (is (= :unknown (:valid? (checker/check chk nil [] {}))))
      (is (true? (:valid? (checker/check chk nil [{:f :verify-scanner-rebind :type :ok :value ok-ev}] {}))))
      (is (false? (:valid? (checker/check chk nil [{:f :verify-scanner-rebind :type :ok :value bad-ev}] {}))))
      ;; expansion-checker also fails closed when :expand carries a failing :scanner-rebind report
      (let [exp-chk (expansion/expansion-checker)
            bad-rebind (expansion/evaluate-scanner-leader-rebind bad-ev)
            hist [{:f :expand :type :invoke :time 10 :process 0}
                  {:f :expand :type :ok :time 30 :process 0
                   :value {:objects {:n1 {}} :cutover {:start 18 :end 22} :scanner-rebind bad-rebind}}
                  {:f :expansion-canary :type :invoke :time 16 :process 1}
                  {:f :expansion-canary :type :ok :time 24 :process 1 :value (live-put "n2" :retained 17 21)}
                  {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
                  {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
                  {:f :retire :type :ok :time 50 :process 0 :value {:objects {:n2 {}}}}]
            res (checker/check exp-chk {:expansion-mode :hot :expansion-scenario :append} hist {})]
        (is (false? (:valid? res)))
        (is (some #(= :scanner-leader-rebind-failed (:type %)) (:errors res)))))))

(deftest http1-expect-100-continue-keepalive-checker-bug-20
  (testing "expect-continue-client-anomaly? detects HTTP 417 and keep-alive framing transport exceptions"
    (is (true? (s3/expect-continue-client-anomaly? {:status 417 :code "ExpectationFailed" :message "Expectation Failed"})))
    (is (true? (s3/expect-continue-client-anomaly? (RuntimeException. "org.apache.http.NoHttpResponseException: target server failed to respond"))))
    (is (true? (s3/expect-continue-client-anomaly? (RuntimeException. "ProtocolException: invalid HTTP/1.1 framing after 100-continue"))))
    (is (false? (s3/expect-continue-client-anomaly? {:status 404 :code "NoSuchKey" :message "Not found"}))))

  (testing "expect-100-continue-checker passes clean keep-alive probe and fails closed on Bug #20 anomalies"
    (let [chk (expansion/expect-100-continue-checker)
          sha (s3/sha256-hex "hello-100-continue")
          clean-probe {:endpoint "http://n1:9000"
                       :node "n1"
                       :reused-connection? true
                       :steps [{:step :zero-byte-put :status 200 :interim-statuses [100] :server-closed? false}
                               {:step :nonempty-put :status 200 :interim-statuses [100] :post-body-interim-statuses [] :server-closed? false}
                               {:step :get-nonempty :status 200 :interim-statuses [] :expected-length 18 :actual-length 18
                                :expected-sha256 sha :actual-sha256 sha :server-closed? false}
                               {:step :get-zero-byte :status 200 :interim-statuses [] :actual-length 0 :server-closed? true}]}
          stray-100 (assoc-in clean-probe [:steps 2 :interim-statuses] [100])
          dup-100 (assoc-in clean-probe [:steps 0 :interim-statuses] [100 100])
          timeout-100 (assoc-in clean-probe [:steps 1] {:step :nonempty-put :expect-timeout? true :missing-100-continue? true})
          truncated (assoc-in clean-probe [:steps 2 :actual-length] 0)]
      (is (= :unknown (:valid? (checker/check chk nil [] {}))))
      (is (true? (:valid? (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value clean-probe}] {}))))
      (is (= :keepalive-framing-desync
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value stray-100}] {}) :errors first :type)))
      (is (= :duplicate-100-continue
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value dup-100}] {}) :errors first :type)))
      (is (= :missing-100-continue-on-nonempty-put
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value timeout-100}] {}) :errors first :type)))
      (is (= :nonempty-payload-mismatch
             (-> (checker/check chk nil [{:f :expect-100-continue-probe :type :ok :value truncated}] {}) :errors first :type)))
      (is (contains? workloads/explicitly-configured-workloads :http1-expect-continue))
      (is (some? (:checker (expansion/http1-expect-continue-workload {:bucket "b"})))))))

(deftest movement-gate-starvation-regression-bug-21
  (testing "pool-leader-nodes identifies pool_first_endpoint_is_local leaders across single-pool, multi-pool, and heterogeneous 3-pool clusters"
    (is (= ["n1"] (expansion/pool-leader-nodes {:topology :3x2 :nodes ["n1" "n2" "n3"]})))
    (is (= ["n1" "n5"] (expansion/pool-leader-nodes {:topology :4x4 :pools 2 :nodes (mapv #(str "n" %) (range 1 9))})))
    (is (= ["n1" "n2"] (expansion/pool-leader-nodes {:topology :1x4 :expansion-scenario :shape-1x4-2x2 :nodes ["n1" "n2" "n3"]})))
    (is (= ["n1" "n5" "n13"]
           (expansion/pool-leader-nodes {:topology :4x4
                                         :expansion-scenario :heterogeneous-3pool-4x4-8x8-12x4
                                         :nodes (mapv #(str "n" %) (range 1 25))})))
    (is (= ["a1" "b1"] (expansion/pool-leader-nodes {:topology :dual-3x2 :nodes ["a1" "a2" "a3" "b1" "b2" "b3"]})))
    (is (= [] (expansion/pool-leader-nodes nil))))

  (testing "service-unavailable-error? recognizes HTTP 503 ServiceUnavailable across maps, vectors, and Throwables"
    (is (true? (s3/service-unavailable-error? {:status 503 :code "ServiceUnavailable" :message "Service Unavailable"})))
    (is (true? (expansion/service-unavailable-error? [:indeterminate 503 "ServiceUnavailable" "503"])))
    (is (true? (expansion/service-unavailable-error? (RuntimeException. "HTTP 503 ServiceUnavailable"))))
    (is (false? (s3/service-unavailable-error? {:status 409 :code "BucketNotEmpty" :message "not empty"})))
    (is (false? (expansion/service-unavailable-error? nil))))

  (testing "analyze-movement-gate-starvation-logs detects Bug #21 markers with zero false positives on benign logs"
    (let [clean (expansion/analyze-movement-gate-starvation-logs
                 {"n1" (str "INFO server ready\n"
                            "DEBUG try_refresh_pool_status_meta skipped: gate busy\n"
                            "INFO acquired scanner_publication_lease ttl=60s\n"
                            "INFO ScannerActivity RPC succeeded elapsed=3ms\n"
                            "INFO DeleteBucket bucket=jepsen-503 status=204 duration=12ms\n")
                  "n2" "WARN delete_bucket failed: BucketNotEmpty on bucket jepsen-storm\n"}
                 {:pool-leaders ["n1"]})
          persist-timeout (expansion/analyze-movement-gate-starvation-logs
                           {"n1" "ERROR rustfs::scanner: usage_persist_task_timed_out after 60s\n"
                            "n2" "INFO ready\n"}
                           {:pool-leaders ["n1"]})
          correlated (expansion/analyze-movement-gate-starvation-logs
                      {"n1" "WARN DeleteBucket bucket=jepsen-storm returned HTTP 503 ServiceUnavailable after 54.2s\n"
                       "n2" "ERROR grpc peer rpc ScannerActivity to n1:9000 timed out (DeadlineExceeded)\n"}
                      {:pool-leaders ["n1" "n5"]})
          explicit-gate (expansion/analyze-movement-gate-starvation-logs
                         {"n1" "WARN refresh_pool_status_meta blocked on data_movement_operation_gate write_owned\n"}
                         {:pool-leaders ["n1"]})
          isolated-rpc (expansion/analyze-movement-gate-starvation-logs
                        {"n2" "WARN ScannerActivity RPC timed out against isolated peer n3:9000\n"}
                        {:pool-leaders ["n1"]})]
      (is (true? (:clean? clean)))
      (is (zero? (:anomaly-count clean)))
      (is (false? (:correlated-starvation? clean)))

      (is (false? (:clean? persist-timeout)))
      (is (= 1 (count (get-in persist-timeout [:by-kind :usage-persist-task-timed-out]))))
      (is (= ["n1"] (:affected-pool-leaders persist-timeout)))
      (is (true? (:pool-leader? (first (:anomalies persist-timeout)))))

      (is (false? (:clean? correlated)))
      (is (true? (:correlated-starvation? correlated)))
      (is (true? (:pool-leader-correlated? correlated)))
      (is (= ["n1"] (:affected-pool-leaders correlated)))
      (is (= 1 (count (get-in correlated [:by-kind :scanner-activity-rpc-timeout]))))
      (is (= 1 (count (get-in correlated [:by-kind :delete-bucket-service-unavailable]))))

      (is (false? (:clean? explicit-gate)))
      (is (= 1 (count (get-in explicit-gate [:by-kind :movement-gate-starvation]))))

      (is (false? (:clean? isolated-rpc)))
      (is (false? (:correlated-starvation? isolated-rpc)))))

  (testing "movement-gate-starvation-checker is anti-vacuous, fails closed on Bug #21 regressions, and avoids partition false positives"
    (let [chk (expansion/movement-gate-starvation-checker)
          strict-chk (expansion/movement-gate-starvation-checker {:strict-scanner-rpc-timeout? true})
          test-map {:topology :4x4 :pools 2 :nodes (mapv #(str "n" %) (range 1 9))}
          clean-op {:f :verify-movement-gate-starvation :type :ok
                    :value {:node-logs {"n1" "DEBUG try_refresh_pool_status_meta ok\n"
                                        "n5" "INFO ScannerActivity completed in 2ms\n"}
                            :cleanliness {:bucket "b" :delete-bucket-ok? true
                                          :service-unavailable? false :delete-bucket-duration-ms 18}
                            :delete-bucket-node "n1"}}
          persist-timeout-op (assoc-in clean-op [:value :node-logs "n1"]
                                       "ERROR usage_persist_task_timed_out while scanner_publication_lease active\n")
          correlated-cleanliness-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n1" "INFO decommission watchdog tick\n"
                               "n2" "WARN peer rpc ScannerActivity to n1:9000 timed out after 30s\n"}
                   :cleanliness {:bucket "b"
                                 :delete-bucket-ok? false
                                 :bucket-not-empty? false
                                 :service-unavailable? true
                                 :delete-bucket-duration-ms 54200
                                 :delete-error {:class :indeterminate :status 503 :code "ServiceUnavailable" :message "503"}}
                   :delete-bucket-node "n1"}}
          correlated-slow-ok-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n2" "ERROR ScannerActivity rpc DeadlineExceeded\n"}
                   :cleanliness {:bucket "b" :delete-bucket-ok? true :delete-bucket-duration-ms 54000}
                   :delete-bucket-node "n1"}}
          standalone-503-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n1" "INFO ok\n"}
                   :cleanliness {:bucket "b"
                                 :delete-bucket-ok? false
                                 :service-unavailable? true
                                 :delete-bucket-duration-ms 54050
                                 :delete-error {:status 503 :code "ServiceUnavailable"}}
                   :delete-bucket-node "n1"}}
          full-bug21-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n1" "ERROR usage_persist_task_timed_out after 60s\n"
                               "n2" "ERROR ScannerActivity RPC timed out\n"}
                   :cleanliness {:bucket "b" :delete-bucket-ok? false :service-unavailable? true
                                 :delete-bucket-duration-ms 54100
                                 :delete-error {:status 503 :code "ServiceUnavailable"}}
                   :delete-bucket-node "n1"}}
          isolated-partition-rpc-op
          {:f :verify-movement-gate-starvation :type :ok
           :value {:node-logs {"n2" "WARN ScannerActivity RPC timed out to partitioned peer n6:9000\n"}
                   :cleanliness {:bucket "b" :delete-bucket-ok? true :service-unavailable? false :delete-bucket-duration-ms 25}
                   :delete-bucket-node "n1"}}
          history-correlated
          [{:f :delete-bucket :type :invoke :process 1 :time 1000000000 :value {:node "n1" :bucket "b"}}
           {:f :delete-bucket :type :fail :process 1 :time 55100000000
            :value {:node "n1" :bucket "b"}
            :error [:indeterminate 503 "ServiceUnavailable" "Service Unavailable"]}
           {:f :verify-movement-gate-starvation :type :ok :process 0 :time 56000000000
            :value {:node-logs {"n2" "ERROR ScannerActivity RPC timed out\n"}}}]]
      ;; Anti-vacuous
      (is (= :unknown (:valid? (checker/check chk test-map [] {}))))
      ;; Clean pass
      (let [res (checker/check chk test-map [clean-op] {})]
        (is (true? (:valid? res)))
        (is (= ["n1" "n5"] (:pool-leaders res))))
      ;; usage_persist_task_timed_out fails closed
      (let [res (checker/check chk test-map [persist-timeout-op] {})]
        (is (false? (:valid? res)))
        (is (= :usage-persist-task-timed-out (-> res :errors first :type))))
      ;; ScannerActivity RPC timeout correlated with pool-leader DeleteBucket 503 fails closed
      (let [res (checker/check chk test-map [correlated-cleanliness-op] {})]
        (is (false? (:valid? res)))
        (is (true? (:correlated-starvation? res)))
        (is (= :movement-gate-correlated-starvation (-> res :errors first :type)))
        (is (true? (-> res :errors first :pool-leader-implicated?))))
      ;; ScannerActivity RPC timeout correlated with 54s DeleteBucket stall fails closed even if DeleteBucket eventually returned 204
      (let [res (checker/check chk test-map [correlated-slow-ok-op] {})]
        (is (false? (:valid? res)))
        (is (true? (:correlated-starvation? res)))
        (is (= :movement-gate-correlated-starvation (-> res :errors first :type))))
      ;; Standalone pool-leader DeleteBucket 503 fails closed
      (let [res (checker/check chk test-map [standalone-503-op] {})]
        (is (false? (:valid? res)))
        (is (= :delete-bucket-service-unavailable-stall (-> res :errors first :type))))
      ;; Full Bug #21 signature emits both usage_persist_task_timed_out and correlated starvation
      (let [res (checker/check chk test-map [full-bug21-op] {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :usage-persist-task-timed-out))
        (is (contains? types :movement-gate-correlated-starvation)))
      ;; Cross-history correlation between :delete-bucket 503 op and ScannerActivity timeout logs
      (let [res (checker/check chk test-map history-correlated {})]
        (is (false? (:valid? res)))
        (is (true? (:correlated-starvation? res)))
        (is (= :movement-gate-correlated-starvation (-> res :errors first :type))))
      ;; Isolated ScannerActivity RPC timeout during partition nemesis with clean DeleteBucket does NOT false-fail by default,
      ;; while strict mode catches it explicitly.
      (let [res (checker/check chk test-map [isolated-partition-rpc-op] {})
            strict-res (checker/check strict-chk test-map [isolated-partition-rpc-op] {})]
        (is (true? (:valid? res)))
        (is (= 1 (:uncorrelated-scanner-activity-timeouts res)))
        (is (false? (:valid? strict-res)))
        (is (= :scanner-activity-rpc-timeout (-> strict-res :errors first :type))))))

  (testing "Bug #21 is wired into partition-delete-storm-checker and expansion-checker"
    (let [storm-chk (expansion/partition-delete-storm-checker)
          storm-test {:topology :4x4 :pools 2 :nodes (mapv #(str "n" %) (range 1 9))}
          storm-ops [{:index 0 :time 1 :process :nemesis :type :info :f :start-partition :value :one}
                     {:index 1 :time 2 :process 0 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 2 :time 3 :process 0 :type :ok     :f :storm-overwrite :value {:key "storm-k-1" :sha256 "s1"}}
                     {:index 3 :time 4 :process 0 :type :invoke :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 4 :time 5 :process 0 :type :ok     :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 5 :time 6 :process :nemesis :type :info :f :stop-partition :value :healed}]
          clean-verify {:index 6 :time 7 :process 0 :type :ok :f :storm-delete-bucket-verify
                        :value {:cleanliness {:bucket "jepsen-delete-storm"
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :service-unavailable? false
                                              :delete-bucket-duration-ms 22
                                              :absent-after-delete? true}
                                :delete-bucket-node "n1"
                                :cross-node-absent? true
                                :node-logs {"n1" "INFO clean\n" "n5" "INFO clean\n"}}}
          ;; Bug #21 usage_persist_task_timed_out fails partition-delete-storm-checker
          persist-fail (assoc-in clean-verify [:value :node-logs "n1"]
                                 "ERROR usage_persist_task_timed_out on pool leader n1\n")
          ;; Bug #21 correlated ScannerActivity RPC timeout + DeleteBucket 503 stall fails partition-delete-storm-checker
          correlated-503 (-> clean-verify
                             (assoc-in [:value :cleanliness]
                                       {:bucket "jepsen-delete-storm"
                                        :remaining-objects 0
                                        :remaining-versions 0
                                        :delete-bucket-ok? false
                                        :bucket-not-empty? false
                                        :service-unavailable? true
                                        :delete-bucket-duration-ms 54300
                                        :delete-error {:class :indeterminate :status 503 :code "ServiceUnavailable"}
                                        :absent-after-delete? false})
                             (assoc-in [:value :node-logs "n2"]
                                       "ERROR ScannerActivity RPC timed out to n1:9000\n"))
          ;; Partition-only ScannerActivity RPC timeout with clean fast DeleteBucket passes cleanly
          partition-rpc-only (assoc-in clean-verify [:value :node-logs "n2"]
                                       "WARN ScannerActivity RPC timed out while n6 partitioned\n")]
      (is (true? (:valid? (checker/check storm-chk storm-test (h/history (conj storm-ops clean-verify)) {}))))
      (is (true? (:valid? (checker/check storm-chk storm-test (h/history (conj storm-ops partition-rpc-only)) {}))))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops persist-fail)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :usage-persist-task-timed-out (:type %)) (:errors res))))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops correlated-503)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :movement-gate-correlated-starvation (:type %)) (:errors res)))))

    (let [exp-chk (expansion/expansion-checker)
          exp-test {:expansion-mode :hot :expansion-scenario :append :topology :4x4
                    :nodes (mapv #(str "n" %) (range 1 9))}
          clean-starv (expansion/evaluate-movement-gate-starvation
                       {:node-logs {"n1" "DEBUG try_refresh_pool_status_meta ok\n" "n5" "INFO ok\n"}
                        :pool-leaders ["n1" "n5"]})
          bad-starv (expansion/evaluate-movement-gate-starvation
                     {:node-logs {"n1" "ERROR usage_persist_task_timed_out after 60s\n"
                                  "n2" "WARN ScannerActivity RPC timed out\n"}
                      :pool-leaders ["n1" "n5"]})
          base-hist [{:f :verify-expansion-quorum :type :ok :time 5 :process 0
                      :value {:quorum (expansion/node-loss-expectation (expansion/profiles :4x4))}}
                     {:f :expand :type :invoke :time 10 :process 0}
                     {:f :expand :type :ok :time 30 :process 0
                      :value {:objects {:n1 {}} :cutover {:start 18 :end 22}
                              :movement-gate-starvation clean-starv}}
                     {:f :expansion-canary :type :invoke :time 16 :process 1}
                     {:f :expansion-canary :type :ok :time 24 :process 1 :value (live-put "n2" :retained 17 21)}
                     {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
                     {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
                     {:f :retire :type :ok :time 50 :process 0
                      :value {:objects {:n2 {}} :movement-gate-starvation clean-starv}}]
          bad-expand-hist (assoc-in base-hist [2 :value :movement-gate-starvation] bad-starv)
          bad-retire-hist (assoc-in base-hist [7 :value :movement-gate-starvation] bad-starv)
          bad-retire-raw-logs-hist (-> base-hist
                                       (update-in [7 :value] dissoc :movement-gate-starvation)
                                       (assoc-in [7 :value :node-logs]
                                                 {"n5" "ERROR usage_persist_task_timed_out during decommission\n"}))
          bad-stage1-hist (assoc-in base-hist [2 :value :stage-reloads]
                                    [{:movement-gate-starvation bad-starv}
                                     {:movement-gate-starvation clean-starv}])]
      (is (true? (:valid? (checker/check exp-chk exp-test base-hist {}))))
      (doseq [h-bad [bad-expand-hist bad-retire-hist bad-retire-raw-logs-hist bad-stage1-hist]]
        (let [res (checker/check exp-chk exp-test h-bad {})]
          (is (false? (:valid? res)))
          (is (some #(= :movement-gate-starvation-detected (:type %)) (:errors res))))))))

(deftest delete-recovery-status-and-log-invariants-bug-22
  (testing "parse-delete-recovery-status normalizes top-level, nested metrics, camelCase, list/map pending_keys, and HTTP responses"
    (let [nested-clean (expansion/parse-delete-recovery-status
                        {:status 200
                         :body "{\"enabled\":true,\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"missing_quorum_waiters\":0,\"dropped_bucket_not_found\":3}}"})
          metrics-dirty (expansion/parse-delete-recovery-status
                         {:status 200
                          :body "{\"metrics\":{\"delete_recovery_status\":{\"pending_keys\":[\"storm-bkt/k-0\",\"storm-bkt/k-1\"],\"failed\":4,\"missing_quorum_waiters\":1,\"outdated_xl_meta\":2,\"blocked_delete_generation_conflict\":1}}}"})
          camel-clean (expansion/parse-delete-recovery-status
                       {"deleteRecoveryStatus" {"pendingKeys" [] "failed" 0 "droppedBucketNotFound" 2}})
          direct-map (expansion/parse-delete-recovery-status
                      {:pending-keys [{:bucket "retired-bkt" :key "k-1"}] :failed 1})
          no-block (expansion/parse-delete-recovery-status {:status 200 :body "{\"enabled\":true,\"metrics\":{}}"})
          http-503 (expansion/parse-delete-recovery-status {:status 503 :body "ServiceUnavailable"})]
      (is (= 0 (:pending-keys nested-clean)))
      (is (= 0 (:failed nested-clean)))
      (is (= 0 (:missing-quorum-waiters nested-clean)))
      (is (= 3 (:dropped-bucket-not-found nested-clean)))
      (is (= 2 (:pending-keys metrics-dirty)))
      (is (= 4 (:failed metrics-dirty)))
      (is (= 1 (:missing-quorum-waiters metrics-dirty)))
      (is (= 2 (:outdated-xl-meta metrics-dirty)))
      (is (= 1 (:generation-conflicts metrics-dirty)))
      (is (= #{"storm-bkt"} (:pending-buckets metrics-dirty)))
      (is (= 0 (:pending-keys camel-clean)))
      (is (= 0 (:failed camel-clean)))
      (is (= 1 (:pending-keys direct-map)))
      (is (= #{"retired-bkt"} (:pending-buckets direct-map)))
      (is (nil? no-block))
      (is (nil? http-503))))

  (testing "parse-delete-recovery-status-log-line extracts tracing key=value and JSON counters without false positives"
    (is (= {:pending-keys 0 :failed 0 :missing-quorum-waiters 0}
           (expansion/parse-delete-recovery-status-log-line
            "INFO rustfs::delete_recovery: delete_recovery_status pending_keys=0 failed=0 missing_quorum_waiters=0")))
    (is (= {:pending-keys 3 :failed 5 :bucket "jepsen-bug22-delete-storm"}
           (expansion/parse-delete-recovery-status-log-line
            "WARN delete_recovery_runtime: delete_recovery_status bucket=\"jepsen-bug22-delete-storm\" pending_keys=3 failed=5")))
    (is (= {:pending-keys 2 :failed 1 :bucket "storm-bkt"}
           (expansion/parse-delete-recovery-status-log-line
            "{\"msg\":\"delete_recovery_status\",\"bucket\":\"storm-bkt\",\"pending_keys\":2,\"failed\":1}")))
    (is (nil? (expansion/parse-delete-recovery-status-log-line
               "INFO delete_recovery_runtime: dropping stale hint for deleted bucket storm-bkt on BucketNotFound")))
    (is (nil? (expansion/parse-delete-recovery-status-log-line "INFO server ready"))))

  (testing "analyze-delete-recovery-runtime-logs passes benign post-fix logs and detects Bug #22A/B/C/D regressions"
    (let [benign-logs
          {"n1" (str "INFO server ready\n"
                     "DEBUG delete_recovery_runtime: peer n3 partitioned (MissingQuorum), awaiting peer return\n"
                     "INFO delete_recovery_status pending_keys=2 failed=0\n"
                     "INFO delete_recovery_runtime: peer n3:9000 returned, waking MissingQuorum waiters immediately\n"
                     "DEBUG delete_recovery_runtime: AdoptCommit selected per-copy matching receipt authority cleanly\n"
                     "INFO delete_recovery_runtime: classified witness-only null generation conflict cleanly\n"
                     "INFO DeleteBucket bucket=jepsen-bug22-delete-storm settled orphan_directory and stale xl.meta non-destructively (status=204 duration=19ms)\n"
                     "INFO delete_recovery_runtime: dropping stale hint for deleted bucket jepsen-bug22-delete-storm on BucketNotFound\n"
                     "DEBUG delete_recovery_runtime: BucketNotFound for retired bucket pool0-bkt; hint discarded cleanly\n"
                     "INFO delete_recovery_status pending_keys=0 failed=0 missing_quorum_waiters=0\n")
           "n2" "INFO delete_recovery_status pending_keys=0 failed=0\n"}
          clean (expansion/analyze-delete-recovery-runtime-logs
                 benign-logs {:deleted-buckets ["jepsen-bug22-delete-storm"]})
          ;; Bug #22A: stale hint spin on BucketNotFound + zombie failed > 0 + leaked pending_keys
          bug22a (expansion/analyze-delete-recovery-runtime-logs
                  {"n1" (str "WARN delete_recovery_runtime: BucketNotFound on deleted bucket jepsen-bug22-delete-storm, retrying hint\n"
                             "ERROR delete_recovery_status bucket=jepsen-bug22-delete-storm pending_keys=4 failed=12\n")}
                  {:deleted-buckets ["jepsen-bug22-delete-storm"]})
          ;; Bug #22B: MissingQuorum 30s backoff stall and post-heal persistence
          bug22b-backoff (expansion/analyze-delete-recovery-runtime-logs
                          {"n1" "WARN delete_recovery_runtime: MissingQuorum waiter sleeping for 30s backoff\n"})
          bug22b-post-heal (expansion/analyze-delete-recovery-runtime-logs
                            {"n2" "WARN delete_recovery_runtime: MissingQuorum still blocking recovery on peer n3\n"}
                            {:post-heal? true})
          ;; Bug #22C: 409 BucketNotEmpty + unsettled orphan_directory / stale xl.meta
          bug22c (expansion/analyze-delete-recovery-runtime-logs
                  {"n1" (str "ERROR DeleteBucket bucket=jepsen-bug22-delete-storm failed with 409 BucketNotEmpty: orphan_directory remained\n"
                             "WARN delete_bucket blocked by stale xl.meta in bucket jepsen-bug22-delete-storm\n")})
          ;; Bug #22D: AdoptCommit OutdatedXLMeta loop + unclassified witness-only null generation conflict
          bug22d (expansion/analyze-delete-recovery-runtime-logs
                  {"n1" (str "ERROR delete_recovery_runtime: AdoptCommit looping on OutdatedXLMeta for key bug22-k-1\n"
                             "ERROR delete_recovery_runtime: unclassified witness-only null generation conflict failed AdoptCommit\n")})]
      (is (true? (:clean? clean)))
      (is (zero? (:anomaly-count clean)))
      (is (= 1 (:transient-partition-missing-quorum-count clean)))

      (is (false? (:clean? bug22a)))
      (is (= 1 (count (get-in bug22a [:by-kind :stale-bucket-hint-spin]))))
      (is (= 1 (count (get-in bug22a [:by-kind :delete-recovery-status-zombie-failed]))))
      (is (= 1 (count (get-in bug22a [:by-kind :delete-recovery-status-leaked-pending-keys]))))

      (is (false? (:clean? bug22b-backoff)))
      (is (= 1 (count (get-in bug22b-backoff [:by-kind :missing-quorum-backoff-stall]))))

      (is (false? (:clean? bug22b-post-heal)))
      (is (= 1 (count (get-in bug22b-post-heal [:by-kind :post-heal-missing-quorum]))))

      (is (false? (:clean? bug22c)))
      (is (= 1 (count (get-in bug22c [:by-kind :bucket-not-empty]))))
      (is (= 2 (count (get-in bug22c [:by-kind :unsettled-orphan-directory-or-stale-xlmeta]))))

      (is (false? (:clean? bug22d)))
      (is (= 2 (count (get-in bug22d [:by-kind :adopt-commit-outdated-xlmeta-loop]))))
      (is (= 1 (count (get-in bug22d [:by-kind :witness-null-generation-conflict]))))))

  (testing "evaluate-delete-recovery-convergence and delete-recovery-convergence-checker enforce Bug #22A/B/C/D invariants"
    (let [chk (expansion/delete-recovery-convergence-checker)
          clean-evidence
          {:bucket "jepsen-bug22-delete-storm"
           :deleted-buckets ["jepsen-bug22-delete-storm"]
           :cleanliness {:bucket "jepsen-bug22-delete-storm"
                         :purged-objects 0
                         :remaining-objects 0
                         :remaining-versions 0
                         :delete-bucket-ok? true
                         :bucket-not-empty? false
                         :service-unavailable? false
                         :delete-bucket-duration-ms 42
                         :absent-after-delete? true}
           :post-heal-convergence-ms 55
           :cross-node-absent? true
           :control-object-intact? true
           :delete-recovery-statuses
           {"n1" [{:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":1,\"failed\":0}}"}
                  {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"dropped_bucket_not_found\":2}}"}]
            "n2" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}
            "n3" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}
           :node-logs {"n1" "INFO delete_recovery_runtime: dropping stale hint for deleted bucket jepsen-bug22-delete-storm on BucketNotFound\n"
                       "n2" "INFO delete_recovery_runtime: peer n3 reconnected, waking MissingQuorum waiters\n"
                       "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}
           :post-heal-node-logs {"n1" "INFO delete_recovery_status pending_keys=0 failed=0\n"
                                 "n2" "INFO DeleteBucket settled orphan_directory non-destructively (status=204)\n"
                                 "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}}
          ;; Bug #22A: zombie failed > 0 and leaked pending_keys in delete_recovery_status
          bug22a-status (assoc-in clean-evidence [:delete-recovery-statuses "n2"]
                                  {:status 200
                                   :body "{\"delete_recovery_status\":{\"pending_keys\":[\"jepsen-bug22-delete-storm/bug22-k-0\"],\"failed\":3}}"})
          ;; Bug #22B: 30s MissingQuorum wakeup stall (slow post-heal DeleteBucket >= 15s + waiter stuck)
          bug22b-stall (-> clean-evidence
                           (assoc-in [:cleanliness :delete-bucket-duration-ms] 30400)
                           (assoc :post-heal-convergence-ms 30450)
                           (assoc-in [:delete-recovery-statuses "n1"]
                                     {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"missing_quorum_waiters\":1}}"}))
          ;; Bug #22C: ordinary DeleteBucket returned 409 BucketNotEmpty despite 0 live objects
          bug22c-bne (assoc clean-evidence
                            :cleanliness {:bucket "jepsen-bug22-delete-storm"
                                          :purged-objects 0
                                          :remaining-objects 0
                                          :remaining-versions 0
                                          :delete-bucket-ok? false
                                          :bucket-not-empty? true
                                          :service-unavailable? false
                                          :delete-bucket-duration-ms 35
                                          :delete-error {:status 409 :code "BucketNotEmpty" :message "The bucket you tried to delete is not empty"}
                                          :absent-after-delete? false})
          ;; Bug #22C non-destructive settlement violated (control object lost/corrupted)
          bug22c-destructive (assoc clean-evidence :control-object-intact? false)
          ;; Bug #22D: AdoptCommit OutdatedXLMeta loop + generation conflict in status & logs
          bug22d-adopt (-> clean-evidence
                           (assoc-in [:delete-recovery-statuses "n3"]
                                     {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0,\"outdated_xl_meta\":2,\"blocked_delete_generation_conflict\":1}}"})
                           (assoc-in [:post-heal-node-logs "n3"]
                                     "ERROR delete_recovery_runtime: AdoptCommit failed with OutdatedXLMeta on bug22-k-2\n"))
          ;; Bug #21 HTTP 503 stall should NOT be misclassified as a Bug #22B MissingQuorum wakeup stall
          bug21-503 (assoc clean-evidence
                           :cleanliness {:bucket "jepsen-bug22-delete-storm"
                                         :remaining-objects 0
                                         :remaining-versions 0
                                         :delete-bucket-ok? false
                                         :bucket-not-empty? false
                                         :service-unavailable? true
                                         :delete-bucket-duration-ms 54100
                                         :delete-error {:status 503 :code "ServiceUnavailable"}
                                         :absent-after-delete? false})
          ;; History-level correlation: :stop-partition followed immediately by slow / 409 :delete-bucket
          history-409-and-stall
          [{:process :nemesis :type :info :f :stop-partition :time 1000000000}
           {:process 0 :type :invoke :f :delete-bucket :time 1100000000 :value {:node "n1" :bucket "b"}}
           {:process 0 :type :fail :f :delete-bucket :time 31500000000
            :value {:node "n1" :bucket "b"}
            :error [:definite-fail 409 "BucketNotEmpty" "The bucket you tried to delete is not empty"]}]]
      ;; Anti-vacuous
      (is (= :unknown (:valid? (checker/check chk nil [] {}))))
      ;; Clean pass
      (let [res (checker/check chk nil [{:f :verify-delete-recovery-convergence :type :ok :value clean-evidence}] {})]
        (is (true? (:valid? res)))
        (is (zero? (:zombie-failed-count res)))
        (is (zero? (:leaked-pending-keys-count res)))
        (is (= 42 (:max-post-heal-delete-ms res))))
      ;; Bug #22A fails closed on zombie failed > 0 and leaked pending_keys
      (let [res (expansion/evaluate-delete-recovery-convergence bug22a-status)
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-recovery-status-zombie-failed))
        (is (contains? types :delete-recovery-leaked-pending-keys))
        (is (= 3 (:zombie-failed-count res)))
        (is (= 1 (:leaked-pending-keys-count res))))
      ;; Bug #22B fails closed on 30s wakeup latency & remaining missing_quorum_waiters
      (let [res (expansion/evaluate-delete-recovery-convergence bug22b-stall)
            err (first (filter #(= :delete-recovery-missing-quorum-wakeup-stall (:type %)) (:errors res)))]
        (is (false? (:valid? res)))
        (is (some? err))
        (is (= 30400 (:delete-bucket-duration-ms err)))
        (is (= 1 (:missing-quorum-waiter-count res))))
      ;; Bug #22C fails closed on 409 BucketNotEmpty and flags unsettled receipts when remaining-objects == 0
      (let [res (expansion/evaluate-delete-recovery-convergence bug22c-bne)
            err (first (filter #(= :delete-bucket-not-empty (:type %)) (:errors res)))]
        (is (false? (:valid? res)))
        (is (some? err))
        (is (true? (:unsettled-receipts-suspected? err))))
      ;; Bug #22C non-destructive settlement breach fails closed
      (let [res (expansion/evaluate-delete-recovery-convergence bug22c-destructive)]
        (is (false? (:valid? res)))
        (is (some #(= :destructive-delete-recovery-settlement (:type %)) (:errors res))))
      ;; Bug #22D fails closed on AdoptCommit OutdatedXLMeta loop & witness generation conflict
      (let [res (expansion/evaluate-delete-recovery-convergence bug22d-adopt)
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :adopt-commit-outdated-xlmeta-loop))
        (is (contains? types :witness-null-generation-conflict)))
      ;; Bug #21 HTTP 503 stall fails with :delete-bucket-failed, NOT misattributed as Bug #22B MissingQuorum stall
      (let [res (expansion/evaluate-delete-recovery-convergence bug21-503)
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-bucket-failed))
        (is (not (contains? types :delete-recovery-missing-quorum-wakeup-stall))))
      ;; History-level :delete-bucket detection
      (let [res (checker/check chk nil history-409-and-stall {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-bucket-not-empty))
        (is (contains? types :delete-recovery-missing-quorum-wakeup-stall))))))

(deftest partition-heal-delete-bucket-workload-and-checkers-bug-22
  (testing "partition-heal-delete-bucket workload is registered and executes seed -> storm -> minority-partition burst -> immediate heal -> DeleteBucket without sleep"
    (is (contains? workloads/explicitly-configured-workloads :partition-heal-delete-bucket))
    (let [opts {:workload :partition-heal-delete-bucket
                :topology :3x2
                :host-template "n%d"
                :pools 1
                :nodes ["n1" "n2" "n3"]
                :faults #{:partition}
                :time-limit 2
                :rate 10
                :nemesis-interval 1
                :key-count 4
                :bucket "jepsen"}
          built (core/rustfs-test opts)
          complete (fn [_ op]
                     (if (= :nemesis (:process op))
                       (-> op (assoc :completed? true) (update :time + 10000000))
                       (-> op (assoc :type :ok :completed? true) (update :time + 100000000))))
          events (gtest/simulate built gtest/default-context (:generator built) complete)
          invokes (vec (remove :completed? events))
          fs (mapv :f invokes)
          idx-seed (.indexOf fs :storm-seed)
          idx-burst (.indexOf fs :storm-burst-overwrite-delete)
          idx-verify (.indexOf fs :immediate-post-heal-delete-verify)
          pre-burst-starts (filterv #(and (= :start-partition (:f %))
                                          (= :one (:value %)))
                                    (subvec invokes 0 idx-burst))
          between-burst-and-verify (subvec invokes (inc idx-burst) idx-verify)
          between-fs (mapv :f between-burst-and-verify)
          burst-done (first (filter #(and (= :storm-burst-overwrite-delete (:f %)) (= :ok (:type %))) events))
          verify-inv (first (filter #(and (= :immediate-post-heal-delete-verify (:f %)) (= :invoke (:type %))) events))]
      (is (some? (:checker built)))
      (is (not (neg? idx-seed)))
      (is (< idx-seed idx-burst idx-verify))
      (is (some #{:storm-overwrite} (subvec fs (inc idx-seed) idx-burst)))
      (is (some #{:storm-delete} (subvec fs (inc idx-seed) idx-burst)))
      ;; Guaranteed minority (:one) partition before burst overwrite+delete wave
      (is (seq pre-burst-starts))
      ;; Immediate heal (:stop-partition + :wait-cluster-ready) right between burst and DeleteBucket
      (is (= [:stop-partition :wait-cluster-ready] between-fs))
      ;; Zero artificial 5s/30s sleep between burst heal and immediate DeleteBucket verification
      (is (< (- (:time verify-inv) (:time burst-done)) 1000000000))))

  (testing "partition-heal-delete-bucket-checker passes clean immediate post-heal convergence and fails closed on Bug #22A/B/C/D & Bug #21"
    (let [chk (expansion/partition-heal-delete-bucket-checker)
          storm-test {:topology :3x2 :nodes ["n1" "n2" "n3"]}
          base-ops [{:index 0 :time 1 :process 0 :type :invoke :f :storm-seed}
                    {:index 1 :time 2 :process 0 :type :ok :f :storm-seed :value {:seeded-keys 4}}
                    {:index 2 :time 3 :process :nemesis :type :info :f :start-partition :value :one}
                    {:index 3 :time 4 :process 0 :type :invoke :f :storm-overwrite :value {:key "bug22-k-0"}}
                    {:index 4 :time 5 :process 0 :type :ok :f :storm-overwrite :value {:key "bug22-k-0"}}
                    {:index 5 :time 6 :process 1 :type :invoke :f :storm-delete :value {:key "bug22-k-0"}}
                    {:index 6 :time 7 :process 1 :type :ok :f :storm-delete :value {:key "bug22-k-0"}}
                    {:index 7 :time 8 :process 0 :type :invoke :f :storm-burst-overwrite-delete}
                    {:index 8 :time 9 :process 0 :type :ok :f :storm-burst-overwrite-delete
                     :value {:node "n1" :hot-keys 4 :ok-overwrites 8 :ok-deletes 4 :error-count 0}}
                    {:index 9 :time 10 :process :nemesis :type :info :f :stop-partition :value :healed}]
          clean-verify {:index 10 :time 11 :process 0 :type :ok :f :immediate-post-heal-delete-verify
                        :value {:bucket "jepsen-bug22-delete-storm"
                                :deleted-buckets ["jepsen-bug22-delete-storm"]
                                :cleanliness {:bucket "jepsen-bug22-delete-storm"
                                              :purged-objects 0
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :service-unavailable? false
                                              :delete-bucket-duration-ms 38
                                              :absent-after-delete? true}
                                :delete-bucket-node "n1"
                                :pool-leaders ["n1"]
                                :post-heal-convergence-ms 45
                                :cross-node-absent? true
                                :control-object-intact? true
                                :delete-recovery-statuses
                                {"n1" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}
                                 "n2" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}
                                 "n3" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}
                                :node-logs {"n1" "INFO delete_recovery_runtime: dropping stale hint for deleted bucket jepsen-bug22-delete-storm on BucketNotFound\n"
                                            "n2" "INFO delete_recovery_runtime: peer n3 reconnected, waking MissingQuorum waiters\n"
                                            "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}
                                :post-heal-node-logs {"n1" "INFO delete_recovery_status pending_keys=0 failed=0\n"
                                                      "n2" "INFO delete_recovery_status pending_keys=0 failed=0\n"
                                                      "n3" "INFO delete_recovery_status pending_keys=0 failed=0\n"}}}]
      ;; Anti-vacuous
      (is (= :unknown (:valid? (checker/check chk storm-test (h/history base-ops) {}))))
      (is (= :unknown (:valid? (checker/check chk storm-test (h/history [clean-verify]) {}))))
      ;; Clean pass
      (let [res (checker/check chk storm-test (h/history (conj base-ops clean-verify)) {})]
        (is (true? (:valid? res)))
        (is (= 9 (:ok-overwrites res)))
        (is (= 5 (:ok-deletes res)))
        (is (= 1 (:burst-waves res))))
      ;; Bug #22A zombie failed > 0 fails closed
      (let [bad (assoc-in clean-verify [:value :delete-recovery-statuses "n3"]
                          {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":2,\"failed\":5}}"})
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-recovery-status-zombie-failed))
        (is (contains? types :delete-recovery-leaked-pending-keys)))
      ;; Bug #22B 30s MissingQuorum wakeup stall fails closed
      (let [bad (-> clean-verify
                    (assoc-in [:value :cleanliness :delete-bucket-duration-ms] 30200)
                    (assoc-in [:value :post-heal-convergence-ms] 30250))
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :delete-recovery-missing-quorum-wakeup-stall (:type %)) (:errors res))))
      ;; Bug #22C 409 BucketNotEmpty fails closed
      (let [bad (assoc-in clean-verify [:value :cleanliness]
                          {:bucket "jepsen-bug22-delete-storm"
                           :remaining-objects 0
                           :remaining-versions 0
                           :delete-bucket-ok? false
                           :bucket-not-empty? true
                           :delete-error {:status 409 :code "BucketNotEmpty"}
                           :absent-after-delete? false})
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :delete-bucket-not-empty (:type %)) (:errors res))))
      ;; Bug #22D AdoptCommit OutdatedXLMeta loop fails closed
      (let [bad (assoc-in clean-verify [:value :post-heal-node-logs "n2"]
                          "ERROR delete_recovery_runtime: AdoptCommit looping on OutdatedXLMeta\n")
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :adopt-commit-outdated-xlmeta-loop (:type %)) (:errors res))))
      ;; Bug #21 usage_persist_task_timed_out also fails closed
      (let [bad (assoc-in clean-verify [:value :node-logs "n1"]
                          "ERROR usage_persist_task_timed_out on pool leader n1\n")
            res (checker/check chk storm-test (h/history (conj base-ops bad)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :usage-persist-task-timed-out (:type %)) (:errors res))))))

  (testing "Bug #22 checks are wired into partition-delete-storm-checker and expansion-checker"
    (let [storm-chk (expansion/partition-delete-storm-checker)
          storm-test {:topology :3x2 :nodes ["n1" "n2" "n3"]}
          storm-ops [{:index 0 :time 1 :process :nemesis :type :info :f :start-partition :value :one}
                     {:index 1 :time 2 :process 0 :type :invoke :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 2 :time 3 :process 0 :type :ok :f :storm-overwrite :value {:key "storm-k-1"}}
                     {:index 3 :time 4 :process 0 :type :invoke :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 4 :time 5 :process 0 :type :ok :f :storm-delete :value {:key "storm-k-1"}}
                     {:index 5 :time 6 :process :nemesis :type :info :f :stop-partition :value :healed}]
          clean-verify {:index 6 :time 7 :process 0 :type :ok :f :storm-delete-bucket-verify
                        :value {:cleanliness {:bucket "jepsen-delete-storm"
                                              :remaining-objects 0
                                              :remaining-versions 0
                                              :delete-bucket-ok? true
                                              :bucket-not-empty? false
                                              :service-unavailable? false
                                              :delete-bucket-duration-ms 25
                                              :absent-after-delete? true}
                                :deleted-buckets ["jepsen-delete-storm"]
                                :delete-bucket-node "n1"
                                :cross-node-absent? true
                                :delete-recovery-statuses
                                {"n1" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}
                                :node-logs {"n1" "INFO clean\n"}}}
          zombie-verify (assoc-in clean-verify [:value :delete-recovery-statuses "n1"]
                                  {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":3,\"failed\":7}}"})
          outdated-verify (assoc-in clean-verify [:value :node-logs "n1"]
                                    "ERROR delete_recovery_runtime: AdoptCommit looping on OutdatedXLMeta\n")]
      (is (true? (:valid? (checker/check storm-chk storm-test (h/history (conj storm-ops clean-verify)) {}))))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops zombie-verify)) {})
            types (set (map :type (:errors res)))]
        (is (false? (:valid? res)))
        (is (contains? types :delete-recovery-status-zombie-failed))
        (is (contains? types :delete-recovery-leaked-pending-keys)))
      (let [res (checker/check storm-chk storm-test (h/history (conj storm-ops outdated-verify)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :adopt-commit-outdated-xlmeta-loop (:type %)) (:errors res)))))

    (let [exp-chk (expansion/expansion-checker)
          exp-test {:expansion-mode :hot :expansion-scenario :append :topology :4x4
                    :nodes (mapv #(str "n" %) (range 1 9))}
          clean-dr (expansion/evaluate-delete-recovery-convergence
                    {:node-logs {"n5" "INFO delete_recovery_runtime: dropping stale hint for retired bucket bkt on BucketNotFound\n"}
                     :delete-recovery-statuses {"n5" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}})
          bad-dr (expansion/evaluate-delete-recovery-convergence
                  {:node-logs {"n5" "ERROR delete_recovery_runtime: BucketNotFound on retired bucket bkt, retrying\n"}
                   :delete-recovery-statuses {"n5" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":2,\"failed\":9}}"}}})
          base-hist [{:f :verify-expansion-quorum :type :ok :time 5 :process 0
                      :value {:quorum (expansion/node-loss-expectation (expansion/profiles :4x4))}}
                     {:f :expand :type :invoke :time 10 :process 0}
                     {:f :expand :type :ok :time 30 :process 0
                      :value {:objects {:n1 {}} :cutover {:start 18 :end 22}
                              :delete-recovery-convergence clean-dr}}
                     {:f :expansion-canary :type :invoke :time 16 :process 1}
                     {:f :expansion-canary :type :ok :time 24 :process 1 :value (live-put "n2" :retained 17 21)}
                     {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
                     {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
                     {:f :retire :type :ok :time 50 :process 0
                      :value {:objects {:n2 {}} :delete-recovery-convergence clean-dr}}]
          bad-retire-report (assoc-in base-hist [7 :value :delete-recovery-convergence] bad-dr)
          bad-retire-raw (-> base-hist
                             (update-in [7 :value] dissoc :delete-recovery-convergence)
                             (assoc-in [7 :value :node-logs]
                                       {"n5" "WARN delete_recovery_status bucket=retired-bkt pending_keys=2 failed=4\n"}))]
      (is (true? (:valid? (checker/check exp-chk exp-test base-hist {}))))
      (doseq [h-bad [bad-retire-report bad-retire-raw]]
        (let [res (checker/check exp-chk exp-test h-bad {})]
          (is (false? (:valid? res)))
          (is (some #(= :delete-recovery-convergence-failed (:type %)) (:errors res))))))))

;; ---------------------------------------------------------------------------
;; PR #29 Review Blocker Regression Tests (Blockers #1-#5 & Copilot Inline #1-#9)
;; ---------------------------------------------------------------------------

(defn- make-s3-exception
  [status code msg]
  (-> (S3Exception/builder)
      (.statusCode (int status))
      (.message msg)
      (.awsErrorDetails (-> (AwsErrorDetails/builder)
                            (.errorCode code)
                            (.errorMessage msg)
                            (.build)))
      (.build)))

(deftest non-2xx-diagnostic-json-decoding-and-hot-rejection-blocker-1
  (testing "admin/parse-json-body decodes non-2xx JSON while admin/response-json stays 2xx-only"
    (let [resp-503 {:status 503 :body "{\"maintenanceActive\":false,\"errors\":[\"standby starting\"]}"}]
      (is (nil? (admin/response-json resp-503)))
      (is (= {"maintenanceActive" false "errors" ["standby starting"]}
             (admin/parse-json-body resp-503)))))

  (testing "classify-preflight-response preserves maintenanceActive=false and structured error arrays on non-2xx"
    ;; 503 with maintenanceActive=false MUST fail fast as :maintenance-inactive (Copilot #4808610360)
    (let [cls (expansion/classify-preflight-response
               {:status 503
                :body "{\"maintenanceActive\":false,\"errors\":[\"standby starting\"]}"})]
      (is (= :terminal-error (:state cls)))
      (is (false? (:retryable? cls)))
      (is (= :maintenance-inactive (:reason cls)))
      (is (= ["standby starting"] (:errors cls))))

    ;; Non-2xx JSON array with mixed retryable + unrecognized error MUST NOT collapse into 1 retryable string
    (doseq [status [400 409 422 500 503]]
      (let [cls (expansion/classify-preflight-response
                 {:status status
                  :body "{\"errors\":[\"standby starting\",\"disk permission denied\"]}"})]
        (is (= :terminal-error (:state cls)) (str "Expected terminal for mixed errors on HTTP " status))
        (is (false? (:retryable? cls)))
        (is (= ["standby starting" "disk permission denied"] (:errors cls)))))

    ;; 503 with mixed standby + policy conflict fails fast as :policy-or-format-conflict
    (let [cls (expansion/classify-preflight-response
               {:status 503
                :body "{\"errors\":[\"standby starting\",\"erasure stripe width mismatch: W=16 vs W=8\"]}"})]
      (is (= :terminal-error (:state cls)))
      (is (= :policy-or-format-conflict (:reason cls))))

    ;; 503 with readyForHotReload=true MUST NOT classify as :ready (retains HTTP status!)
    (let [cls (expansion/classify-preflight-response
               {:status 503
                :body "{\"readyForHotReload\":true,\"maintenanceActive\":true}"})]
      (is (not= :ready (:state cls)))))

  (testing "maintenance exit must reject the selected topology, even on HTTP 412"
    (let [check {:status 200 :body "{\"valid\":false,\"errors\":[\"erasure stripe width mismatch\"]}"}
          preflight {:status 200 :body "{\"ready\":false,\"readyForHotReload\":false}"}
          valid? (fn [body]
                   (:valid? (expansion/evaluate-hot-rejection :mixed-width check preflight {:status 412 :body body})))
          error "<Error><Code>PreconditionFailed</Code><Message>erasure stripe width mismatch</Message></Error>"]
      (is (valid? (str "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n" error)))
      (is (not (valid? "erasure stripe width mismatch")))
      (is (not (valid? (str error "trailing garbage"))))
      (is (not (valid? "<Error><Code>PreconditionFailed</Code><Message>maintenance inactive</Message></Error>")))
      (is (not (valid? "<Error><Code>InternalError</Code><Message>erasure stripe width mismatch</Message></Error>")))))

  (testing "evaluate-hot-rejection validates both HTTP 200 and HTTP 400/409/422 JSON rejection bodies"
    ;; Non-drift (:mixed-width) with HTTP 400/409/422 JSON bodies
    (let [v-409 (expansion/evaluate-hot-rejection
                 :mixed-width
                 {:status 400 :body "{\"valid\":false,\"errors\":[\"erasure stripe width mismatch: W=8 vs W=4\"]}"}
                 {:status 409 :body "{\"ready\":false,\"readyForHotReload\":false,\"errors\":[\"erasure stripe width mismatch: W=8 vs W=4\"]}"}
                 {:status 422 :body "{\"error\":\"erasure stripe width mismatch: W=8 vs W=4\"}"})
          v-200 (expansion/evaluate-hot-rejection
                 :mixed-width
                 {:status 200 :body "{\"valid\":false,\"errors\":[\"erasure stripe width mismatch: W=8 vs W=4\"]}"}
                 {:status 200 :body "{\"ready\":false,\"readyForHotReload\":false,\"errors\":[\"stripe width mismatch\"]}"}
                 {:status 409 :body "stripe width mismatch"})
          v-drift-409 (expansion/evaluate-hot-rejection
                       :parity-drift
                       {:status 200 :body "{\"valid\":true}"}
                       {:status 409 :body "{\"ready\":false,\"readyForHotReload\":false,\"errors\":[\"inconsistent storage class parity EC:3 vs EC:2\"]}"}
                       {:status 409 :body "{\"error\":\"storage class parity mismatch EC:3 vs EC:2\"}"})
          v-bad-500 (expansion/evaluate-hot-rejection
                     :mixed-width
                     {:status 500 :body "{\"error\":\"erasure stripe width mismatch\"}"}
                     {:status 200 :body "{\"ready\":false,\"readyForHotReload\":false}"}
                     {:status 409 :body "stripe width mismatch"})
          v-non-policy-400 (expansion/evaluate-hot-rejection
                            :mixed-width
                            {:status 400 :body "{\"error\":\"malformed json\"}"}
                            {:status 400 :body "{\"error\":\"malformed json\"}"}
                            {:status 400 :body "{\"error\":\"malformed json\"}"})]
      (is (true? (:valid? v-409)))
      (is (true? (:valid? v-200)))
      (is (true? (:valid? v-drift-409)))
      (is (false? (:valid? v-bad-500)))
      (is (false? (:valid? v-non-policy-400))))))

(deftest scanner-rebind-telemetry-and-anti-vacuous-blocker-2a
  (testing "evaluate-scanner-leader-rebind reads real RustFS telemetry and rejects empty {} or zero-leader states"
    ;; Real RustFS telemetry: metrics.leader_lock_held_by_this_process + cycle_recovery.leader_epoch
    (let [ok-telemetry
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :before-leader-epoch 1
            :scanner-statuses
            {"n1" {:status 200
                   :body "{\"enabled\":true,\"metrics\":{\"leader_lock_held_by_this_process\":true,\"current_cycle\":2},\"cycle_recovery\":{\"leader_epoch\":2}}"}
             "n2" {:status 200
                   :body "{\"enabled\":true,\"metrics\":{\"leader_lock_held_by_this_process\":false,\"current_cycle\":2},\"cycle_recovery\":{\"leader_epoch\":2}}"}}
            :node-logs {"n1" "INFO scanner rebound\n" "n2" "INFO follower ready\n"}
            :require-leader-field? true})
          ;; Empty {} documents with default require-leader-field?=false MUST be :unknown (NEVER true!)
          empty-docs-default
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{}"}
                               "n2" {:status 200 :body "{}"}}
            :node-logs {"n1" "INFO ok\n" "n2" "INFO ok\n"}})
          ;; Empty {} documents with require-leader-field?=true MUST fail closed
          empty-docs-strict
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{}"}
                               "n2" {:status 200 :body "{}"}}
            :node-logs {"n1" "INFO ok\n" "n2" "INFO ok\n"}
            :require-leader-field? true})
          ;; Telemetry explicitly shows NO node holds the scanner leader lock -> fails closed
          no-lock-held
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses
            {"n1" {:status 200 :body "{\"metrics\":{\"leader_lock_held_by_this_process\":false}}"}
             "n2" {:status 200 :body "{\"metrics\":{\"leader_lock_held_by_this_process\":false}}"}}
            :node-logs {"n1" "INFO ok\n" "n2" "INFO ok\n"}})
          ;; Split-brain: TWO nodes hold leader_lock_held_by_this_process=true -> fails closed
          split-lock-held
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses
            {"n1" {:status 200 :body "{\"metrics\":{\"leader_lock_held_by_this_process\":true}}"}
             "n2" {:status 200 :body "{\"metrics\":{\"leader_lock_held_by_this_process\":true}}"}}
            :node-logs {"n1" "INFO ok\n" "n2" "INFO ok\n"}})
          ;; Empty :node-logs {} MUST NOT pass
          empty-logs
          (expansion/evaluate-scanner-leader-rebind
           {:before-nodes ["n1"]
            :after-nodes ["n1" "n2"]
            :before-generation 0
            :after-generation 1
            :scanner-statuses {"n1" {:status 200 :body "{\"leader\":\"n1:9000\"}"}
                               "n2" {:status 200 :body "{\"leader\":\"n1:9000\"}"}}
            :node-logs {}})]
      (is (true? (:valid? ok-telemetry)))
      (is (= "n1" (:leader ok-telemetry)))
      (is (= 2 (:leader-epoch ok-telemetry)))

      (is (= :unknown (:valid? empty-docs-default)))
      (is (= :missing-scanner-leader-evidence (:reason empty-docs-default)))

      (is (false? (:valid? empty-docs-strict)))
      (is (= :scanner-leader-not-reported (-> empty-docs-strict :errors first :type)))

      (is (false? (:valid? no-lock-held)))
      (is (= :scanner-leader-not-held (-> no-lock-held :errors first :type)))

      (is (false? (:valid? split-lock-held)))
      (is (= :scanner-leader-disagreement (-> split-lock-held :errors first :type)))

      (is (= :unknown (:valid? empty-logs)))
      (is (= :missing-node-logs (:reason empty-logs)))

      ;; Standalone checker propagates :unknown for empty {} (never converts :unknown to true!)
      (let [chk (expansion/scanner-leader-rebind-checker)
            res (checker/check chk nil [{:f :verify-scanner-rebind :type :ok
                                         :value {:before-nodes ["n1"] :after-nodes ["n1" "n2"]
                                                 :scanner-statuses {"n1" {:status 200 :body "{}"}
                                                                    "n2" {:status 200 :body "{}"}}
                                                 :node-logs {"n1" "INFO ok\n" "n2" "INFO ok\n"}}}] {})]
        (is (= :unknown (:valid? res)))))))

(deftest rebalance-and-decommission-race-safety-blocker-2bc
  (testing "classify-rebalance-status requires exact rebalance-id and positive movement counters (Copilot #4808610420)"
    (let [moved-doc {"id" "reb-42"
                     "pools" [{"id" 0 "status" "completed" "progress" {"objects" 12M "bytes" 4096M}}
                              {"id" 1 "status" "none" "progress" {"objects" 0M "bytes" 0M}}]}
          stale-id-doc (assoc moved-doc "id" "reb-old-99")
          zero-moved-doc {"id" "reb-42"
                          "pools" [{"id" 0 "status" "completed" "progress" {"objects" 0M "versions" 0M "bytes" 0M}}
                                   {"id" 1 "status" "completed" "progress" {"objects" 0M "versions" 0M "bytes" 0M}}]}
          active-doc {"id" "reb-42"
                      "pools" [{"id" 0 "status" "running" "progress" {"objects" 3M}}
                               {"id" 1 "status" "completed" "progress" {"objects" 5M}}]}
          failed-doc {"id" "reb-42"
                      "pools" [{"id" 0 "status" "failed"}]}]
      (is (= :completed (expansion/classify-rebalance-status "reb-42" moved-doc)))
      (is (= :unknown (expansion/classify-rebalance-status "reb-42" stale-id-doc)))
      (is (= :unknown (expansion/classify-rebalance-status "reb-42" zero-moved-doc)))
      (is (= :unknown (expansion/classify-rebalance-status "" moved-doc)))
      (is (= :unknown (expansion/classify-rebalance-status nil moved-doc)))
      (is (= :active (expansion/classify-rebalance-status "reb-42" active-doc)))
      (is (= :failed (expansion/classify-rebalance-status "reb-42" failed-doc)))))

  (testing "classify-decommission-rebalance-probe handles pre-completed, active conflict, completion race, and non-400/409 errors (Copilot #4808610435)"
    (is (= :skip-already-completed (expansion/classify-decommission-rebalance-probe :completed)))
    (is (= :decommission-failed (expansion/classify-decommission-rebalance-probe :failed)))
    (is (= :probe (expansion/classify-decommission-rebalance-probe :active)))
    (is (= :conflict-blocked (expansion/classify-decommission-rebalance-probe :active 409 :active)))
    (is (= :conflict-blocked (expansion/classify-decommission-rebalance-probe :active 400 :completed)))
    ;; Legitimate completion race where decommission finished before POST arrived -> must stop & settle
    (is (= :stop-and-settle-race (expansion/classify-decommission-rebalance-probe :active 200 :completed)))
    ;; 200 while decommission still active MUST fail
    (is (= :fail-unexpected-status (expansion/classify-decommission-rebalance-probe :active 200 :active)))
    ;; Non-400/409 error (e.g. 500/503) MUST NEVER be ignored even if decommission finished before status poll
    (is (= :fail-unexpected-status (expansion/classify-decommission-rebalance-probe :active 500 :completed)))
    (is (= :fail-unexpected-status (expansion/classify-decommission-rebalance-probe :active 503 :completed)))
    (is (= :fail-unexpected-status (expansion/classify-decommission-rebalance-probe :active 200 :unknown)))))

(deftest log-collection-propagation-and-anti-vacuous-node-logs-blocker-3
  (testing "node-log-offsets! and collect-node-logs! propagate stat/tail failures and detect log rotation/truncation (Copilot #4808610396)"
    (let [node-log-offsets! #'expansion/node-log-offsets!
          collect-node-logs! #'expansion/collect-node-logs!]
      ;; Missing log file propagates exception instead of returning 0 or ""
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (for [n ns] [n (f t n)])))
                    c/exec (fn [& _] (throw (ex-info "stat: cannot stat '/var/log/rustfs/rustfs.log': No such file" {})))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"No such file"
                              (node-log-offsets! {} ["n1"])))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"No such file"
                              (collect-node-logs! {} ["n1"] {"n1" {:inode 10 :offset 5}}))))

      ;; Rotated log file (inode changed) throws instead of returning empty tail
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (for [n ns] [n (f t n)])))
                    c/exec (fn [cmd & _]
                             (if (= :stat cmd) "999 500" ""))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"rotated or truncated"
                              (collect-node-logs! {} ["n1"] {"n1" {:inode 100 :offset 200}}))))

      ;; Truncated log file (size < saved offset) throws instead of returning empty tail
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (for [n ns] [n (f t n)])))
                    c/exec (fn [cmd & _]
                             (if (= :stat cmd) "100 50" ""))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"rotated or truncated"
                              (collect-node-logs! {} ["n1"] {"n1" {:inode 100 :offset 200}}))))

      ;; Unchanged inode and size >= offset returns tail cleanly
      (with-redefs [c/on-nodes (fn [t ns f] (into {} (for [n ns] [n (f t n)])))
                    c/exec (fn [cmd & _]
                             (case cmd
                               :stat "100 250"
                               :tail "INFO ok\n"))]
        (is (= {"n1" {:inode 100 :offset 250}} (node-log-offsets! {} ["n1"])))
        (is (= {"n1" "INFO ok\n"} (collect-node-logs! {} ["n1"] {"n1" {:inode 100 :offset 200}}))))))

  (testing "Empty :node-logs {} never passes vacuously across log analyzers, starvation checker, or expansion-checker"
    (is (false? (:clean? (expansion/analyze-scanner-rebind-logs {}))))
    (is (false? (:clean? (expansion/analyze-delete-recovery-logs {}))))
    (is (false? (:clean? (expansion/analyze-movement-gate-starvation-logs {}))))
    (is (false? (:clean? (expansion/analyze-delete-recovery-runtime-logs {}))))

    ;; movement-gate-starvation-checker returns :unknown on {:node-logs {}} (NEVER true!)
    (let [chk (expansion/movement-gate-starvation-checker)
          res (checker/check chk {:nodes ["n1"]}
                             [{:f :verify-movement-gate-starvation :type :ok :value {:node-logs {}}}] {})]
      (is (= :unknown (:valid? res)))
      (is (= :missing-movement-gate-logs (:reason res))))

    ;; Unavailable log entries fail closed
    (let [chk (expansion/movement-gate-starvation-checker)
          res (checker/check chk {:nodes ["n1"]}
                             [{:f :verify-movement-gate-starvation :type :ok
                               :value {:node-logs {"n1" {:unavailable? true :error "SSH failed"}}}}] {})]
      (is (false? (:valid? res)))
      (is (= :movement-gate-logs-unavailable (-> res :errors first :type))))

    ;; expansion-checker fails closed when :retire attaches vacuous :node-logs {}
    (let [exp-chk (expansion/expansion-checker)
          hist [{:f :expand :type :invoke :time 10 :process 0}
                {:f :expand :type :ok :time 30 :process 0 :value {:objects {:n1 {}} :cutover {:start 18 :end 22}}}
                {:f :expansion-canary :type :invoke :time 16 :process 1}
                {:f :expansion-canary :type :ok :time 24 :process 1 :value (live-put "n2" :retained 17 21)}
                {:f :verify-expansion-restart :type :ok :time 40 :process 0 :value {:objects {:n1 {}}}}
                {:f :verify-rebalance :type :ok :time 45 :process 0 :value {:objects {:n1 {}}}}
                {:f :retire :type :ok :time 50 :process 0 :value {:objects {:n2 {}} :node-logs {}}}]
          res (checker/check exp-chk {:expansion-mode :hot :expansion-scenario :append} hist {})
          types (set (map :type (:errors res)))]
      (is (false? (:valid? res)))
      (is (contains? types :movement-gate-starvation-incomplete))
      (is (contains? types :delete-recovery-convergence-incomplete)))))

(defn- standby-503 [subcause]
  (let [response (-> (SdkHttpResponse/builder)
                     (.statusCode (int 503))
                     (.putHeader "x-rustfs-503-subcause" subcause)
                     (.putHeader "x-rustfs-readiness-pending" "storage_quorum")
                     (.build))]
    (-> (S3Exception/builder)
        (.statusCode (int 503))
        (.awsErrorDetails (-> (AwsErrorDetails/builder) (.sdkHttpResponse response) (.build)))
        (.build))))

(deftest cutover-coordinates-with-a-real-retained-put
  (let [state (atom {:retained ["n1"] :canary-nodes ["n2" "n1"]
                     :pre-commit-joining #{"n2"}})
        armed (promise)
        _ (add-watch state :armed (fn [_ _ _ current]
                                    (when (::expansion/next-retained-put current)
                                      (deliver armed true))))
        gate (future (#'expansion/await-retained-put! state 5000))
        test {:bucket "jepsen" :s3-port 9000}
        dispatch (fn [index]
                   (#'expansion/canary! test state {:value {:index index}}))
        rejection (standby-503 "readiness_pending")]
    (is (deref armed 3000 false))
    (with-redefs [s3/make-client identity
                  util/relative-time-nanos (constantly 1)
                  s3/close-client! (constantly nil)
                  s3/put-object! (fn [& _] (throw rejection))]
      ;; Both indices have the same parity. Actual invocations still rotate.
      (is (:pre-commit-503? (dispatch 2)))
      (is (not (realized? gate)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"canary PUT failed" (dispatch 8)))
      (is (= "canary-8" (deref gate 3000 nil))))
    (is (nil? (::expansion/next-retained-put @state)))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"No retained-node PUT"
                          (#'expansion/await-retained-put! state 1)))
    (is (nil? (::expansion/next-retained-put @state)))))

(deftest victim-put-finishing-after-heal-is-reconciled-before-retry
  (let [test {:expansion-scenario :fault-peer-commit-drop :bucket "jepsen" :s3-port 9000}
        state (atom {:retained ["n1" "n2" "n3"]})
        key "canary-7"
        entered (promise)
        release (promise)
        now (atom 12)
        digest (s3/sha256-hex (str "canary-payload:" key))]
    (with-redefs [s3/make-client identity s3/close-client! (constantly nil)
                  util/relative-time-nanos #(deref now)
                  s3/put-object! (fn [& _]
                                   (deliver entered true)
                                   (deref release 5000 false)
                                   (throw (SocketTimeoutException. "late PUT timeout")))
                  s3/list-versions! (constantly {:versions [{:key key :version-id "v1"}] :delete-markers []})
                  s3/get-object! (fn [conn _ k & {:keys [version-id]}]
                                   (is (= ["http://n1:9000" key "v1"] [(:endpoint conn) k version-id]))
                                   {:sha256 digest :version-id version-id})]
      (let [put (future (#'expansion/run-canary! test state @state "n2" key))
            path [::expansion/pending-puts "n2" key]]
        (try
          (is (deref entered 3000 false))
          (swap! state assoc :fault-window {:fault :peer-commit-drop :victim "n2" :start 14 :end 20})
          (reset! now 23)
          ;; Release the blocked client only once reconciliation observes the pending PUT.
          (swap! state update-in path
                 (fn [done]
                   (reify clojure.lang.IBlockingDeref
                     (deref [_ ms fallback]
                       (deliver release true)
                       (deref done ms fallback)))))
          (let [proof (#'expansion/reconcile-fault-window-writes! test "n1" state)
                result (deref put 3000 nil)]
            (is (= [12 23 :put true] ((juxt :put-start :put-end :phase :fault-window-victim?) (:record result))))
            (is (= [(assoc (first (:canaries @state)) :reconciled :present)] proof))
            (is (= [{:key key :target-node "n2" :role :retained :sha256 digest :version-id "v1" :reconciled? true}]
                   (:canaries @state)))
            (is (nil? (get-in @state path))))
          (finally (deliver release true)))))))

(deftest victim-reconciliation-rejects-ambiguous-or-corrupt-versions
  (let [key "canary-8"
        record {:key key :sha256 "expected" :target-node "n2" :role :retained}
        version {:key key :version-id "v1"}]
    (doseq [[versions markers read] [[[version] [] {:version-id "v1" :sha256 "wrong"}]
                                     [[version] [] {:version-id "v2" :sha256 "expected"}]
                                     [[version version] [] {:version-id "v1" :sha256 "expected"}]
                                     [[] [version] nil]
                                     [[] [] {:status 200 :sha256 "expected"}]]]
      (let [state (atom {:indeterminate-victim-writes [record]})]
        (with-redefs [s3/make-client identity s3/close-client! (constantly nil)
                      s3/list-versions! (constantly {:versions versions :delete-markers markers})
                      s3/get-object! (constantly read)]
          (is (thrown? clojure.lang.ExceptionInfo
                       (#'expansion/reconcile-fault-window-writes! {:s3-port 9000} "n1" state)))
          (is (empty? (:canaries @state))))))))

(deftest victim-acknowledged-get-failure-is-never-an-expected-put-timeout
  (doseq [end [nil 20] fault [:timeout :wrong-version]]
    (let [state (atom {:retained ["n1" "n2" "n3"]
                       :fault-window {:fault :peer-commit-drop :victim "n2" :start 14 :end end}})
          test {:expansion-scenario :fault-peer-commit-drop :bucket "jepsen" :s3-port 9000}
          ack {:version-id "v1" :sha256 (s3/sha256-hex "canary-payload:canary-8")}]
      (with-redefs [s3/make-client identity s3/close-client! (constantly nil)
                    util/relative-time-nanos (constantly 16)
                    s3/put-object! (constantly ack)
                    s3/get-object! (fn [conn & _]
                                     (if (= "http://n2:9000" (:endpoint conn))
                                       (case fault
                                         :timeout (throw (SocketTimeoutException. "late GET timeout"))
                                         :wrong-version (assoc ack :version-id "v2"))
                                       ack))]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"readback failed"
                              (#'expansion/run-canary! test state @state "n2" "canary-8")))
        (is (= ["v1"] (mapv :version-id (:canaries @state))))
        (is (empty? (:indeterminate-victim-writes @state)))))))

(deftest versioned-readbacks-reject-identical-bytes-from-another-version
  (let [test {:bucket "jepsen" :s3-port 9000}
        ack {:version-id "v1" :sha256 (s3/sha256-hex "canary-payload:canary-8")}
        seed (assoc ack :key "versioned")]
    (doseq [bad-node ["n1" "n2"]]
      (let [state (atom {:retained ["n1"]})]
        (with-redefs [s3/make-client identity s3/close-client! (constantly nil)
                      util/relative-time-nanos (constantly 16)
                      s3/put-object! (constantly ack)
                      s3/get-object! (fn [conn _ _ & {:keys [version-id]}]
                                       (is (= "v1" version-id))
                                       (if (= (str "http://" bad-node ":9000") (:endpoint conn))
                                         (assoc ack :version-id "v2")
                                         ack))
                      s3/list-objects! (constantly [{:key "versioned"} {:key "external"}])
                      s3/list-versions! (constantly {:versions [seed]
                                                     :delete-markers [{:key "delete-me" :version-id "marker"}]})]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"readback failed"
                                (#'expansion/run-canary! test state @state "n2" "canary-8")))
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"different version"
                                (#'expansion/cross-node-canary-sweep! test ["n2"] "n1" state)))
          (is (= ["v1" "v1"] (mapv :version-id (:canaries @state))))
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"different version"
                                (#'expansion/versioned-evidence! test ["n1" "n2"] [seed] "marker"))))))))

(deftest write-durability-fault-window-and-multistage-blocker-4
  (testing "canary! and cross-node-canary-sweep! retain acknowledged PUTs on readback failure and scope joining 503 strictly to pre-commit PUTs (Copilot #4808610456)"
    (let [canary! #'expansion/canary!
          sweep! #'expansion/cross-node-canary-sweep!
          test-map {:bucket "jepsen" :s3-port 9000 :access-key "k" :secret-key "s"}
          s503 (standby-503 "readiness_pending")]
      ;; 1. Pre-commit joining PUT 503 -> exempted as :info, nothing added to :canaries
      (let [st (atom {:retained ["n1"] :canary-nodes ["n2"] :pre-commit-joining #{"n2"} :canaries []})]
        (with-redefs [s3/make-client (fn [opts] opts)
                      util/relative-time-nanos (constantly 1)
                      s3/close-client! (fn [_] nil)
                      s3/put-object! (fn [_ _ _ _] (throw s503))]
          (let [res (canary! test-map st {:value {:index 0}})]
            (is (false? (:ok? res)))
            (is (true? (:pre-commit-503? res)))
            (is (= standby-response (select-keys (get-in res [:record :classified]) (keys standby-response))))
            (is (empty? (:canaries @st))))))
      (doseq [error [(make-s3-exception 503 "ServiceUnavailable" "generic 503")
                     (standby-503 "storage_write_quorum")
                     (SocketTimeoutException. "timed out")]]
        (let [st (atom {:retained ["n1"] :canary-nodes ["n2"] :pre-commit-joining #{"n2"}})]
          (with-redefs [s3/make-client identity s3/close-client! (constantly nil)
                        util/relative-time-nanos (constantly 1)
                        s3/put-object! (fn [& _] (throw error))]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"canary PUT failed"
                                  (canary! test-map st {:value {:index 0}}))))))

      ;; 2. Post-commit joining PUT 503 (:pre-commit-joining #{}) -> MUST throw (never exempted!)
      (let [st (atom {:retained ["n1"] :canary-nodes ["n2"] :pre-commit-joining #{} :canaries []})]
        (with-redefs [s3/make-client (fn [opts] opts)
                      util/relative-time-nanos (constantly 1)
                      s3/close-client! (fn [_] nil)
                      s3/put-object! (fn [_ _ _ _] (throw s503))]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"canary PUT failed"
                                (canary! test-map st {:value {:index 0}})))))

      ;; 3. Joining PUT succeeds (200), then local GET returns 503 -> MUST retain write in :canaries AND throw!
      (let [st (atom {:retained ["n1"] :canary-nodes ["n2"] :pre-commit-joining #{"n2"} :canaries []})
            expected-sha (s3/sha256-hex "canary-payload:canary-0")]
        (with-redefs [s3/make-client (fn [opts] opts)
                      util/relative-time-nanos (constantly 1)
                      s3/close-client! (fn [_] nil)
                      s3/put-object! (fn [_ _ _ _] {:version-id "v-ack-1" :sha256 expected-sha})
                      s3/get-object! (fn [_ _ _ & _] (throw s503))]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"readback failed.*after acknowledged PUT"
                                (canary! test-map st {:value {:index 0}})))
          (is (= 1 (count (:canaries @st))))
          (is (= "v-ack-1" (:version-id (first (:canaries @st)))))))

      ;; 4. cross-node-canary-sweep! PUT succeeds, then coordinator GET fails -> MUST retain write in :canaries AND throw!
      (let [st (atom {:retained ["n1"] :canaries []})]
        (with-redefs [s3/make-client (fn [opts] opts)
                      s3/close-client! (fn [_] nil)
                      s3/put-object! (fn [_ _ _ body] {:version-id "v-sweep-1" :sha256 (s3/sha256-hex body)})
                      s3/get-object! (fn [_ _ _ & _] (throw s503))]
          (is (thrown? S3Exception
                       (sweep! test-map ["n1" "n2"] "n1" st)))
          (is (= 1 (count (:canaries @st))))
          (is (= "v-sweep-1" (:version-id (first (:canaries @st)))))))))

  (testing "Only a reconciled, in-flight PUT to the actual victim is exempt"
    (let [chk (expansion/expansion-checker)
          test-map {:expansion-mode :hot :expansion-scenario :fault-peer-commit-drop}
          digest (s3/sha256-hex "canary-payload:canary-7")
          victim {:target-node "n2" :role :retained :phase :put :key "canary-7" :sha256 digest
                  :put-start 12 :put-end 23 :classified {:class :indeterminate}
                  :fault-window-victim? true}
          present (assoc victim :reconciled :present :version-id "v1")
          absent (assoc victim :reconciled :absent
                        :absence {:get {:status 404 :code "NoSuchKey"} :versions 0 :delete-markers 0 :present? false})
          base [{:f :expand :type :invoke :time 10 :process 0}
                {:f :expand :type :ok :time 40 :process 0
                 :value {:objects {:n1 {}}
                         :cutover {:start 28 :end 34}
                         :fault-evidence {:fault :peer-commit-drop :victim "n2" :start 14 :end 22}}}
                {:f :verify-expansion-restart :type :ok :time 50 :process 0 :value {:objects {:n1 {}}}}
                {:f :verify-rebalance :type :ok :time 55 :process 0 :value {:objects {:n1 {}}}}
                {:f :retire :type :ok :time 60 :process 0 :value {:objects {:n2 {}}}}
                {:f :expansion-canary :type :invoke :time 26 :process 1}
                {:f :expansion-canary :type :ok :time 35 :process 1
                 :value (live-put "n1" :coordinator 27 31)}]
          info {:f :expansion-canary :type :info :time 25 :process 2 :value victim}
          run (fn [proofs complete]
                (checker/check chk test-map
                               (conj (assoc-in base [1 :value :fault-evidence :reconciled-writes] proofs)
                                     {:f :expansion-canary :type :invoke :time 11 :process 2}
                                     complete) {}))]
      (doseq [proof [present absent]]
        (let [result (run [proof] info)]
          (is (true? (:valid? result)))
          (is (= 1 (:excluded-fault-window-victim-failures result)))))
      (doseq [proofs [[] [present present] [(dissoc present :version-id)]
                      [(assoc present :target-node "n3")] [(assoc present :key "other")]
                      [(assoc present :sha256 "wrong")] [(assoc-in absent [:absence :versions] 1)]]]
        (is (false? (:valid? (run proofs info))) (pr-str proofs)))
      (doseq [bad [{:target-node "n1"} {:phase :local-readback} {:put-start 22} {:put-end 14}
                   {:role :joining} {:put-end nil} {:classified {:class :definite-fail}}]]
        (is (false? (:valid? (run [present] (update info :value merge bad)))) (pr-str bad)))
      (is (false? (:valid? (run [present] (assoc info :time 29)))))
      (is (false? (:valid? (run [present] (assoc info :type :fail :error {:message "timeout" :data victim})))))
      (is (false? (:valid? (run [present] (assoc info :time 37
                                                     :value {:target-node "n3" :role :joining :pre-commit-503? true
                                                             :put-start 36 :classified standby-response})))))))

  (testing "expansion-checker validates BOTH Stage 1 and Stage 2 :cutover and :scanner-rebind on multi-stage append!"
    (let [chk (expansion/expansion-checker)
          test-map {:expansion-mode :hot :expansion-scenario :heterogeneous-3pool-4x4-8x8-12x4}
          ok-rebind {:valid? true :transition-class :multi-pool-expansion :leader "n1" :log-analysis {:clean? true} :errors []}
          bad-rebind {:valid? false :transition-class :multi-pool-expansion :leader nil :log-analysis {:clean? false}
                      :errors [{:type :scanner-no-lock-clients-available}]}
          make-hist (fn [s1-rebind s1-cutover canaries]
                      (concat
                       [{:f :expand :type :invoke :time 10 :process 0}
                        {:f :expand :type :ok :time 50 :process 0
                         :value {:objects {:n1 {}}
                                 :stage-reloads [{:cutover s1-cutover :scanner-rebind s1-rebind}
                                                 {:cutover {:start 36 :end 42} :scanner-rebind ok-rebind}]
                                 :cutover {:start 36 :end 42}
                                 :scanner-rebind ok-rebind}}
                        {:f :verify-expansion-restart :type :ok :time 60 :process 0 :value {:objects {:n1 {}}}}
                        {:f :verify-rebalance :type :ok :time 65 :process 0 :value {:objects {:n1 {}}}}
                        {:f :retire :type :ok :time 70 :process 0 :value {:objects {:n5 {}}}}]
                       canaries))
          span-s1 [{:f :expansion-canary :type :invoke :time 16 :process 1}
                   {:f :expansion-canary :type :ok :time 24 :process 1 :value (live-put "n1" :coordinator 17 21)}]
          span-s2 [{:f :expansion-canary :type :invoke :time 35 :process 1}
                   {:f :expansion-canary :type :ok :time 44 :process 1 :value (live-put "n5" :retained 36 41)}]]
      ;; Both stages spanned + both scanner-rebinds valid -> passes
      (is (true? (:valid? (checker/check chk test-map (make-hist ok-rebind {:start 18 :end 22} (concat span-s1 span-s2)) {}))))
      ;; Stage 1 cutover NOT spanned (only Stage 2 spanned) -> MUST fail
      (is (false? (:valid? (checker/check chk test-map (make-hist ok-rebind {:start 18 :end 22} span-s2) {}))))
      ;; Stage 1 scanner-rebind failed (Stage 2 valid) -> MUST fail in BOTH expansion-checker and standalone checker
      (let [h-s1-bad (make-hist bad-rebind {:start 18 :end 22} (concat span-s1 span-s2))
            res-exp (checker/check chk test-map h-s1-bad {})
            res-sc (checker/check (expansion/scanner-leader-rebind-checker) test-map h-s1-bad {})]
        (is (false? (:valid? res-exp)))
        (is (some #(= :scanner-leader-rebind-failed (:type %)) (:errors res-exp)))
        (is (false? (:valid? res-sc)))))))

(deftest partition-storm-anti-vacuous-and-expect-100-fault-tolerance-blocker-4de
  (testing "partition-delete-storm-checker requires partition+heal, overlapping storm ops, and real overwrite+delete (Copilot #4808610462)"
    (let [chk (expansion/partition-delete-storm-checker)
          clean-verify {:index 9 :time 10 :process 0 :type :ok :f :storm-delete-bucket-verify
                        :value {:cleanliness {:bucket "jepsen-delete-storm"
                                              :remaining-objects 0 :remaining-versions 0
                                              :delete-bucket-ok? true :bucket-not-empty? false
                                              :absent-after-delete? true}
                                :cross-node-absent? true
                                :node-logs {"n1" "INFO ok\n" "n2" "INFO ok\n"}}}
          ;; Partition healed BEFORE any storm op (zero overlapping mutations) -> :unknown
          non-overlapping [{:index 0 :time 1 :process :nemesis :type :info :f :start-partition :value :one}
                           {:index 1 :time 2 :process :nemesis :type :info :f :stop-partition :value :healed}
                           {:index 2 :time 3 :process 0 :type :invoke :f :storm-overwrite :value {:key "k"}}
                           {:index 3 :time 4 :process 0 :type :ok :f :storm-overwrite :value {:key "k"}}
                           {:index 4 :time 5 :process 0 :type :invoke :f :storm-delete :value {:key "k"}}
                           {:index 5 :time 6 :process 0 :type :ok :f :storm-delete :value {:key "k"}}
                           clean-verify]
          ;; Zero successful :storm-overwrite with :storm-delete returning :already-absent? true -> :unknown
          no-ok-overwrite [{:index 0 :time 1 :process :nemesis :type :info :f :start-partition :value :one}
                           {:index 1 :time 2 :process 0 :type :invoke :f :storm-overwrite :value {:key "k"}}
                           {:index 2 :time 3 :process 0 :type :info :f :storm-overwrite :value {:key "k"}}
                           {:index 3 :time 4 :process 0 :type :invoke :f :storm-delete :value {:key "k"}}
                           {:index 4 :time 5 :process 0 :type :ok :f :storm-delete :value {:key "k" :already-absent? true}}
                           {:index 5 :time 6 :process :nemesis :type :info :f :stop-partition :value :healed}
                           clean-verify]]
      (let [res (checker/check chk nil (h/history non-overlapping) {})]
        (is (= :unknown (:valid? res)))
        (is (= :missing-partition-overlapping-storm-ops (:reason res))))
      (let [res (checker/check chk nil (h/history no-ok-overwrite) {})]
        (is (= :unknown (:valid? res)))
        (is (= :missing-successful-storm-overwrite (:reason res))))))

  (testing "expect-100-continue-checker tolerates expected fault-window transport/503 failures while failing closed on protocol violations and post-heal failures (Copilot #4808610475)"
    (let [chk (expansion/expect-100-continue-checker)
          sha (s3/sha256-hex "hello-100-continue")
          clean-probe {:endpoint "http://n1:9000"
                       :node "n1"
                       :reused-connection? true
                       :steps [{:step :zero-byte-put :status 200 :interim-statuses [100] :server-closed? false}
                               {:step :nonempty-put :status 200 :interim-statuses [100] :post-body-interim-statuses [] :server-closed? false}
                               {:step :get-nonempty :status 200 :interim-statuses [] :expected-length 18 :actual-length 18
                                :expected-sha256 sha :actual-sha256 sha :server-closed? false}
                               {:step :get-zero-byte :status 200 :interim-statuses [] :actual-length 0 :server-closed? true}]}
          conn-refused-op {:type :fail :f :expect-100-continue-probe :process 0
                           :value {:node "n2" :endpoint "http://n2:9000" :transport-failure? true :client-anomaly? false}
                           :error {:message "ConnectException: Connection refused"
                                   :classified {:class :indeterminate :message "Connection refused"}}}
          probe-503-op {:type :ok :f :expect-100-continue-probe :process 1
                        :value {:endpoint "http://n2:9000" :node "n2" :reused-connection? false
                                :steps [{:step :zero-byte-put :status 503 :interim-statuses [] :server-closed? false}]}}
          proto-417-op {:type :fail :f :expect-100-continue-probe :process 0
                        :value {:node "n1" :endpoint "http://n1:9000" :client-anomaly? true}
                        :error {:message "HTTP 417 ExpectationFailed"
                                :classified {:class :definite-fail :status 417 :code "ExpectationFailed"}}}
          stray-100-op {:type :ok :f :expect-100-continue-probe :process 0
                        :value (assoc-in clean-probe [:steps 2 :interim-statuses] [100])}
          post-heal-ok {:type :ok :f :expect-100-continue-probe :process 0
                        :value (assoc clean-probe :phase :post-heal)}]
      ;; 1. Expected ConnectException + HTTP 503 during :kill/:start fault window + clean post-heal probe -> PASSES
      (let [hist [{:process :nemesis :type :info :f :kill :time 1}
                  {:process 0 :type :invoke :f :expect-100-continue-probe :time 2}
                  (assoc conn-refused-op :time 3)
                  {:process 1 :type :invoke :f :expect-100-continue-probe :time 4}
                  (assoc probe-503-op :time 5)
                  {:process :nemesis :type :info :f :start :time 6}
                  {:process :nemesis :type :info :f :wait-cluster-ready :time 7}
                  {:process 0 :type :invoke :f :expect-100-continue-probe :time 8 :value {:phase :post-heal}}
                  (assoc post-heal-ok :time 9)]
            res (checker/check chk nil hist {})]
        (is (true? (:valid? res)))
        (is (= 2 (:fault-window-transient-failures res)))
        (is (= 1 (:clean-probes res))))

      ;; 2. Real Bug #20 protocol violations (417 or stray 100-continue) DURING active fault window -> FAIL CLOSED!
      (doseq [bad-op [proto-417-op stray-100-op]]
        (let [hist [{:process :nemesis :type :info :f :kill :time 1}
                    {:process 0 :type :invoke :f :expect-100-continue-probe :time 2}
                    (assoc bad-op :time 3)
                    {:process :nemesis :type :info :f :start :time 4}
                    {:process 0 :type :invoke :f :expect-100-continue-probe :time 5 :value {:phase :post-heal}}
                    (assoc post-heal-ok :time 6)]
              res (checker/check chk nil hist {})]
          (is (false? (:valid? res)))))

      ;; 3. Transport failure AFTER heal (no active fault) -> FAILS CLOSED!
      (let [hist [{:process :nemesis :type :info :f :kill :time 1}
                  {:process :nemesis :type :info :f :start :time 2}
                  {:process :nemesis :type :info :f :wait-cluster-ready :time 3}
                  {:process 0 :type :invoke :f :expect-100-continue-probe :time 4 :value {:phase :post-heal}}
                  (assoc conn-refused-op :time 5)]
            res (checker/check chk nil hist {})]
        (is (false? (:valid? res))))

      ;; 4. Fault-window failures ONLY with zero post-heal clean probes -> :unknown (anti-vacuous!)
      (let [hist [{:process :nemesis :type :info :f :kill :time 1}
                  {:process 0 :type :invoke :f :expect-100-continue-probe :time 2}
                  (assoc conn-refused-op :time 3)
                  {:process :nemesis :type :info :f :start :time 4}]
            res (checker/check chk nil hist {})]
        (is (= :unknown (:valid? res)))))))

(deftest bug22-review-blockers-vacuous-status-burst-errors-repeat-partitions-and-benign-bne
  (testing "evaluate-delete-recovery-convergence never passes silently on {} inputs, empty logs, or /scanner/status lacking delete_recovery_status"
    (is (= :unknown (:valid? (expansion/evaluate-delete-recovery-convergence {}))))
    (is (= :unknown (:valid? (expansion/evaluate-delete-recovery-convergence {:node-logs {} :delete-recovery-statuses {}}))))
    ;; /scanner/status returns 200 OK without delete_recovery_status block
    (let [missing-block-default
          (expansion/evaluate-delete-recovery-convergence
           {:node-logs {"n1" "INFO ok\n"}
            :delete-recovery-statuses {"n1" {:status 200 :body "{\"enabled\":true,\"metrics\":{}}"}}})
          missing-block-strict
          (expansion/evaluate-delete-recovery-convergence
           {:require-status? true
            :node-logs {"n1" "INFO ok\n"}
            :delete-recovery-statuses {"n1" {:status 200 :body "{\"enabled\":true,\"metrics\":{}}"}}})]
      (is (= :unknown (:valid? missing-block-default)))
      (is (= :missing-delete-recovery-status (:reason missing-block-default)))
      (is (= ["n1"] (:missing-status-nodes missing-block-default)))
      (is (false? (:valid? missing-block-strict)))
      (is (= :missing-delete-recovery-status (-> missing-block-strict :errors first :type))))

    ;; Standalone checker preserves :unknown instead of converting empty :errors to true
    (let [chk (expansion/delete-recovery-convergence-checker)
          res (checker/check chk nil [{:f :verify-delete-recovery-convergence :type :ok
                                       :value {:node-logs {} :delete-recovery-statuses {}}}] {})]
      (is (= :unknown (:valid? res)))))

  (testing "partition-heal-delete-bucket-checker fails closed on :storm-burst-overwrite-delete :error-count > 0 or missing delete_recovery_status"
    (let [chk (expansion/partition-heal-delete-bucket-checker)
          storm-test {:topology :3x2 :nodes ["n1" "n2" "n3"]}
          base-ops [{:index 0 :time 1 :process 0 :type :invoke :f :storm-seed}
                    {:index 1 :time 2 :process 0 :type :ok :f :storm-seed :value {:seeded-keys 4}}
                    {:index 2 :time 3 :process :nemesis :type :info :f :start-partition :value :one}
                    {:index 3 :time 4 :process 0 :type :invoke :f :storm-burst-overwrite-delete}
                    {:index 4 :time 5 :process 0 :type :ok :f :storm-burst-overwrite-delete
                     :value {:node "n1" :hot-keys 4 :ok-overwrites 6 :ok-deletes 3 :error-count 2
                             :errors [{:op :overwrite :key "bug22-k-0" :error {:status 503}}]}}
                    {:index 5 :time 6 :process :nemesis :type :info :f :stop-partition :value :healed}]
          clean-verify {:index 6 :time 7 :process 0 :type :ok :f :immediate-post-heal-delete-verify
                        :value {:bucket "jepsen-bug22-delete-storm"
                                :deleted-buckets ["jepsen-bug22-delete-storm"]
                                :cleanliness {:bucket "jepsen-bug22-delete-storm"
                                              :remaining-objects 0 :remaining-versions 0
                                              :delete-bucket-ok? true :bucket-not-empty? false
                                              :service-unavailable? false :delete-bucket-duration-ms 30
                                              :absent-after-delete? true}
                                :delete-bucket-node "n1"
                                :pool-leaders ["n1"]
                                :post-heal-convergence-ms 40
                                :cross-node-absent? true
                                :control-object-intact? true
                                :delete-recovery-statuses
                                {"n1" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}
                                :node-logs {"n1" "INFO ok\n"}
                                :post-heal-node-logs {"n1" "INFO ok\n"}}}]
      ;; Non-zero :error-count on :storm-burst-overwrite-delete MUST fail closed
      (let [res (checker/check chk storm-test (h/history (conj base-ops clean-verify)) {})]
        (is (false? (:valid? res)))
        (is (= 2 (:burst-error-count res)))
        (is (some #(= :storm-burst-overwrite-delete-errors (:type %)) (:errors res))))

      ;; /scanner/status lacking delete_recovery_status MUST fail closed
      (let [ok-burst-ops (assoc-in base-ops [4 :value :error-count] 0)
            missing-dr-verify (assoc-in clean-verify [:value :delete-recovery-statuses "n1"]
                                        {:status 200 :body "{\"enabled\":true,\"metrics\":{}}"})
            res (checker/check chk storm-test (h/history (conj ok-burst-ops missing-dr-verify)) {})]
        (is (false? (:valid? res)))
        (is (some #(= :missing-delete-recovery-status (:type %)) (:errors res))))))

  (testing "delete-bucket-history-bug22-errors resets post-heal state across subsequent partitions instead of latching monotonically"
    (let [chk (expansion/delete-recovery-convergence-checker)
          clean-ev {:f :verify-delete-recovery-convergence :type :ok
                    :value {:node-logs {"n1" "INFO ok\n"}
                            :delete-recovery-statuses {"n1" {:status 200 :body "{\"delete_recovery_status\":{\"pending_keys\":0,\"failed\":0}}"}}}}
          ;; Partition 1 heals -> Partition 2 starts -> slow :delete-bucket DURING Partition 2 -> NOT a post-heal wakeup stall!
          slow-during-second-partition
          [{:process :nemesis :type :info :f :start-partition :time 1000000000}
           {:process :nemesis :type :info :f :stop-partition :time 2000000000}
           {:process :nemesis :type :info :f :start-partition :time 3000000000}
           {:process 0 :type :invoke :f :delete-bucket :time 4000000000 :value {:node "n1" :bucket "b"}}
           {:process 0 :type :ok :f :delete-bucket :time 35000000000 :value {:node "n1" :bucket "b"}}
           {:process :nemesis :type :info :f :stop-partition :time 36000000000}
           clean-ev]
          ;; Partition 2 heals -> slow :delete-bucket AFTER Partition 2 heals -> CAUGHT as post-heal wakeup stall!
          slow-after-second-heal
          [{:process :nemesis :type :info :f :start-partition :time 1000000000}
           {:process :nemesis :type :info :f :stop-partition :time 2000000000}
           {:process :nemesis :type :info :f :start-partition :time 3000000000}
           {:process :nemesis :type :info :f :stop-partition :time 4000000000}
           {:process 0 :type :invoke :f :delete-bucket :time 5000000000 :value {:node "n1" :bucket "b"}}
           {:process 0 :type :ok :f :delete-bucket :time 36000000000 :value {:node "n1" :bucket "b"}}
           clean-ev]]
      (is (true? (:valid? (checker/check chk nil slow-during-second-partition {}))))
      (let [res (checker/check chk nil slow-after-second-heal {})]
        (is (false? (:valid? res)))
        (is (some #(= :delete-recovery-missing-quorum-wakeup-stall (:type %)) (:errors res))))))

  (testing "classify-delete-recovery-log-line ignores benign BucketNotEmpty mentions while still catching real failures"
    (let [benign-logs
          {"n1" (str "INFO delete_recovery: settled orphan_directory cleanly, avoided BucketNotEmpty\n"
                     "INFO delete_bucket: completed without BucketNotEmpty\n"
                     "DEBUG delete_bucket: BucketNotEmpty count=0\n"
                     "INFO s3: registered error code BucketNotEmpty\n"
                     "DEBUG s3: expected BucketNotEmpty because non-empty bucket still has live objects\n"
                     "WARN DeleteBucket bucket=jepsen-bug22-control failed with 409 BucketNotEmpty\n")}
          real-failure-logs
          {"n1" "ERROR DeleteBucket bucket=jepsen-bug22-delete-storm failed with 409 BucketNotEmpty: orphan_directory remained\n"}
          res-rt-benign (expansion/analyze-delete-recovery-runtime-logs
                         benign-logs {:deleted-buckets ["jepsen-bug22-delete-storm"]})
          res-legacy-benign (expansion/analyze-delete-recovery-logs
                             benign-logs {:deleted-buckets ["jepsen-bug22-delete-storm"]})
          res-rt-fail (expansion/analyze-delete-recovery-runtime-logs
                       real-failure-logs {:deleted-buckets ["jepsen-bug22-delete-storm"]})]
      (is (true? (:clean? res-rt-benign)))
      (is (zero? (:anomaly-count res-rt-benign)))
      (is (true? (:clean? res-legacy-benign)))
      (is (zero? (:anomaly-count res-legacy-benign)))
      (is (false? (:clean? res-rt-fail)))
      (is (= 1 (count (get-in res-rt-fail [:by-kind :bucket-not-empty])))))))
