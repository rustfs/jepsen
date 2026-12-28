(ns rustfs.jepsen.replacement-timeout-test
  (:require [clojure.java.shell :as shell]
            [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [jepsen.db :as db]
            [jepsen.generator.test :as gtest]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.replacement-timeout :as replacement]))

(def ^:private opts
  {:workload :replacement-timeout :topology :4x1 :pools 1 :faults #{}
   :nodes ["n1" "n2" "n3" "n4"] :s3-port 9000 :rate 10 :time-limit 2})

(deftest proof-must-be-definitive-and-match-the-replaced-slot
  (let [slot "http://n1:9000/var/lib/rustfs/data1"
        record (admin/parse-json-body
                (str "{\"targetSlots\":[\"" slot "\"],\"taskId\":\"task\","
                     "\"state\":\"completed\",\"verifiedAt\":1796083200}"))
        records #'replacement/target-records]
    (is (= [record] (records {"definitive" true "records" [record]} slot)))
    (is (empty? (records {"definitive" true "records" [record]} "other")))
    (is (nil? (records {"definitive" false "records" [record]} slot)))
    (is (#'replacement/completed-record? record))
    (is (not (#'replacement/completed-record? (assoc record "state" "cleanup_pending"))))
    (is (not (#'replacement/completed-record? (dissoc record "verifiedAt"))))
    (is (not (#'replacement/completed-record? (dissoc record "taskId"))))
    (is (not (#'replacement/completed-record? (assoc record "verifiedAt" 0))))))

(deftest checker-requires-the-replacement-proof-and-restored-shards
  (let [test (core/rustfs-test opts)
        workload (replacement/workload opts)
        hashes {"replacement/a" "shard-a" "replacement/nested/b" "shard-b"}
        complete (fn [_ op]
                   (-> op
                       (assoc :type :ok :value (case (:f op)
                                                (:before-shards :replacement-shards) hashes
                                                (:degraded-read :recovered-read) @#'replacement/expected-hashes
                                                nil))
                       (update :time inc)))
        events (gtest/simulate test gtest/default-context (:generator test) complete)
        check #(checker/check (:checker workload) test % {})]
    (is (= "0" (get-in test [:workload-db-env :RUSTFS_HEAL_TASK_TIMEOUT_SECS])))
    (is (= 11 (count (gtest/invocations events))))
    (is (true? (:valid? (check events))))
    (is (false? (:valid? (check (remove #(= :replacement-proof (:f %)) events)))))
    (is (false? (:valid? (check (remove #(and (= :recovered-read (:f %)) (= "n4" (:node %))) events)))))
    (is (false? (:valid? (check (map #(if (and (= :ok (:type %)) (= :recovered-read (:f %)) (= "n4" (:node %)))
                                      (assoc-in % [:value "replacement/a"] "wrong-digest")
                                      %)
                                    events)))))
    (is (false? (:valid? (check (map #(if (and (= :ok (:type %)) (= :replacement-shards (:f %)))
                                      (assoc-in % [:value "replacement/nested/b"] "corrupt")
                                      %)
                                    events)))))))

(deftest remount-requires-the-original-timeout-and-its-verified-successor
  (let [upgrade (assoc opts :upgrade-from-binary "pre-deadline-fix" :local-binary "candidate")
        test (core/rustfs-test upgrade)
        workload (replacement/workload upgrade)
        slot "http://n1:9000/var/lib/rustfs/data1"
        old {"targetSlots" [slot] "setDiskId" "pool_0_set_0" "taskId" "old" "generation" "old"}
        expired (assoc old "state" "unrecoverable" "reason" "Heal task timeout")
        prior (assoc old "state" "transferred" "successorTaskId" "new")
        proof (assoc old "state" "completed" "taskId" "new" "generation" "new" "verifiedAt" 1796083200)
        root {:root "64770:2" :marker "pool_0_set_0:old" :mount 9090}
        hashes {"bulk/0" "bulk-shard" "replacement/a" "shard-a" "replacement/nested/b" "shard-b"}
        snapshot {:slot slot :cluster-definitive? true}
        binaries #(zipmap (:nodes test) (repeat %))
        values {:before-shards hashes
                :degraded-read @#'replacement/remount-hashes
                :recovered-read @#'replacement/remount-hashes
                :legacy-timeout (assoc snapshot :timeout expired :binaries (binaries "old-binary"))
                :remount {:before root :after (assoc root :mount 8469) :forward "bulk/201" :missing "bulk/0"}
                :upgrade (binaries "candidate-binary")
                :replacement-proof (assoc snapshot :records [prior proof] :proof proof)
                :replacement-shards {:hashes hashes :marker-cleared? true}}
        events (gtest/simulate test gtest/default-context (:generator test)
                               (fn [_ op] (-> op (assoc :type :ok) (update :time inc))))
        valid? (fn [evidence]
                 (let [history (map #(if (= :ok (:type %)) (assoc % :value (evidence (:f %))) %) events)]
                   (:valid? (checker/check (:checker workload) test history {}))))]
    (is (thrown? clojure.lang.ExceptionInfo (replacement/workload (dissoc upgrade :local-binary))))
    (is (= "1" (get-in test [:workload-db-env :RUSTFS_HEAL_TASK_TIMEOUT_SECS])))
    (is (= 13 (count (gtest/invocations events))))
    (is (true? (valid? values)))
    (doseq [[path invalid] [[[:legacy-timeout :timeout "reason"] "other failure"]
                            [[:legacy-timeout :timeout "verifiedAt"] 1796083200]
                            [[:legacy-timeout :timeout "successorTaskId"] "new"]
                            [[:legacy-timeout :cluster-definitive?] false]
                            [[:degraded-read "replacement/a"] "wrong-digest"]
                            [[:recovered-read "replacement/nested/b"] "wrong-digest"]
                            [[:remount :after :mount] 9090]
                            [[:remount :after :root] "64771:2"]
                            [[:remount :after :marker] "pool_0_set_0:alien"]
                            [[:legacy-timeout :binaries "n2"] "candidate-binary"]
                            [[:upgrade] (binaries "old-binary")]
                            [[:upgrade "n4"] "old-binary"]
                            [[:upgrade] (dissoc (binaries "candidate-binary") "n4")]
                            [[:remount :forward] "bulk/0"]
                            [[:remount :missing] nil]
                            [[:replacement-shards :hashes "bulk/0"] "skipped"]
                            [[:replacement-shards :marker-cleared?] false]
                            [[:recovered-read "bulk/0"] "corrupt"]
                            [[:replacement-proof :records] [proof]]
                            [[:replacement-proof :records 0 "taskId"] "unrelated"]
                            [[:replacement-proof :records 0 "verifiedAt"] 1796083200]
                            [[:replacement-proof :records 0 "successorTaskId"] "other"]
                            [[:replacement-proof :records 0 "successorTaskId"] nil]
                            [[:replacement-proof :records 0 "successorTaskId"] "old"]
                            [[:replacement-proof :cluster-definitive?] false]
                            [[:replacement-proof :proof "verifiedAt"] nil]
                            [[:replacement-shards :hashes "replacement/a"] "corrupt"]]]
      (is (false? (valid? (assoc-in values path invalid))) (str path)))))

(def ^:private remnant-opts
  (assoc opts :workload :replacement-delete-remnant :topology :3x1 :nodes ["n1" "n2" "n3"]))

(deftest replacement-after-delete-requires-a-witnessed-remnant-and-all-endpoints
  (let [test (core/rustfs-test remnant-opts)
        workload (replacement/workload remnant-opts)
        hashes {"replacement/a" "shard-a" "replacement/nested/b" "shard-b"}
        complete (fn [_ op]
                   (cond-> (-> op (assoc :type :ok) (update :time inc))
                     (#{:before-shards :replacement-shards} (:f op)) (assoc :value hashes)
                     (#{:degraded-read :recovered-read} (:f op)) (assoc :value @#'replacement/expected-hashes)))
        events (gtest/simulate test gtest/default-context (:generator test) complete)
        check #(:valid? (checker/check (:checker workload) test % {}))]
    (is (= "EC:1" (get-in test [:workload-db-env :RUSTFS_STORAGE_CLASS_STANDARD])))
    (is (= [[:seed "n2"] [:before-shards "n1"]
            [:create-bucket "n2"] [:stop "n3"] [:delete-bucket "n2"] [:restart "n3"]
            [:check-absence "n3"] [:check-remnant "n3"]
            [:swap-drive "n1"] [:degraded-read "n2"] [:restart "n1"]
            [:replacement-proof "n2"] [:replacement-shards "n1"]
            [:recovered-read "n1"] [:recovered-read "n2"] [:recovered-read "n3"]
            [:check-absence "n1"] [:check-absence "n2"] [:check-absence "n3"]]
           (mapv (juxt :f :node) (gtest/invocations events))))
    (is (true? (check events)))
    (doseq [i (keep-indexed #(when (= :ok (:type %2)) %1) events)]
      (is (false? (check (assoc-in (vec events) [i :type] :fail))) (str "failed step " i)))
    (is (thrown? clojure.lang.ExceptionInfo (replacement/workload (assoc remnant-opts :topology :4x1))))))

(deftest remnant-client-rejects-unexercised-fixtures-and-resurrection
  (let [client (:client (replacement/workload remnant-opts))
        dirs {"n1" :absent "n2" :absent "n3" :empty}
        absent {:exists? false :listed? false :control-listed? true}
        invoke (fn [f value]
                 (with-redefs-fn {#'replacement/bucket-directories! (constantly value)
                                  #'replacement/observe-s3! (constantly value)}
                   #(:type (client/invoke! client remnant-opts {:f f :node "n3"}))))]
    (is (= :ok (invoke :check-remnant dirs)))
    (is (= :fail (invoke :check-remnant (assoc dirs "n3" :absent))))
    (is (= :fail (invoke :check-remnant (assoc dirs "n3" :nonempty))))
    (is (= :fail (invoke :check-remnant (assoc dirs "n2" :empty))))
    (is (= :fail (invoke :delete-bucket nil)))
    (is (= :ok (invoke :check-absence absent)))
    (is (= :fail (invoke :check-absence (assoc absent :exists? true))))
    (is (= :fail (invoke :check-absence (assoc absent :listed? true))))
    (is (= :fail (invoke :check-absence (assoc absent :control-listed? false))))))

(deftest rebind-isolates-staging-and-preserves-the-primary-failure
  (let [mock "mount() {
  case \"$1\" in
    --bind) if [ \"$2\" = \"$stage\" ] && [ \"$3\" = \"$stage\" ]; then echo stage; else echo hold; fi ;;
    --make-private) [ \"$2\" = \"$stage\" ] && [ -d \"$stage\" ] && echo private ;;
    --move) echo move; return \"$move_rc\" ;;
  esac
}
umount() {
  if [ \"$1\" = \"$hold\" ]; then echo cleanup-hold; return 33; fi
  if [ \"$1\" = \"$stage\" ]; then echo cleanup-stage; else echo unmount-drive; fi
}
"
        run #(shell/sh "sh" "-ec" (str "move_rc=" % "\n" mock @#'replacement/rebind-script) "sh" "fixture")
        ok (run 0)
        failed (run 22)]
    (is (zero? (:exit ok)))
    (is (= "stage\nprivate\nhold\nunmount-drive\nmove\ncleanup-stage\n" (:out ok)))
    (is (= 22 (:exit failed)))
    (is (= "stage\nprivate\nhold\nunmount-drive\nmove\ncleanup-hold\ncleanup-stage\n" (:out failed)))))

(deftest legacy-cursor-must-belong-to-the-exhausted-bucket
  (let [intent {"task_id" "old" "replacement_generation" "old" "set_disk_id" "pool_0_set_0"
                "current_bucket" "bucket" "replacement_phase" "rebuilding" "error_message" "Heal task timeout"
                "resume_cursor" "dw1:YnVsay8x"}
        forward #(#'replacement/legacy-forward-key % "bucket" "old")]
    (is (= "bulk/1" (forward intent)))
    (is (nil? (forward (assoc intent "current_bucket" "other"))))
    (is (nil? (forward (assoc intent "replacement_generation" "other"))))
    (is (nil? (forward (dissoc intent "resume_cursor"))))))

(deftest remount-boots-legacy-and-stages-the-entire-upgrade-before-start
  (let [test (assoc opts :upgrade-from-binary "old" :local-binary "new" :candidate-sha256 "pinned")
        events (atom [])
        nodes (:nodes test)]
    (with-redefs [c/on-nodes (fn [t ns f] (into {} (for [n ns] [n (f t n)])))
                  c/exec (fn [& args]
                           (case (first args)
                             :test (swap! events conj :stopped-check)
                             :sha256sum "new-hash  rustfs"))
                  rdb/install-release! #(swap! events conj [:install (:local-binary %) (:candidate-sha256 %)])
                  rdb/prepare-drives! (constantly nil)
                  rdb/start-node! (fn [_ n] (swap! events conj [:start n]))
                  rdb/wait-ready! (fn [_ n] (swap! events conj [:ready n]))
                  rdb/node-process! (constantly {:pid 17})]
      (doseq [node nodes] (db/setup! (rdb/db) test node))
      (is (= (repeat 4 [:install "old" nil]) (filter #(= :install (first %)) @events)))
      (reset! events [])
      (let [op (client/invoke! (:client (replacement/workload test)) test {:f :upgrade :node "n1"})]
        (is (= (zipmap nodes (repeat "new-hash")) (:value op)))
        (is (= (concat (repeat 4 :stopped-check)
                       (repeat 4 [:install "new" "pinned"])
                       (map #(vector :start %) nodes)
                       (map #(vector :ready %) nodes))
               @events))))))

(deftest remount-requires-a-real-shard-gap-and-marker-cleanup
  (let [events (atom [])
        id "11111111-2222-3333-4444-555555555555"
        intent (str "{\"task_id\":\"" id "\",\"replacement_generation\":\"" id "\","
                    "\"current_bucket\":\"bucket\",\"set_disk_id\":\"pool_0_set_0\","
                    "\"replacement_phase\":\"rebuilding\",\"error_message\":\"Heal task timeout\","
                    "\"resume_cursor\":\"dw1:YnVsay8x\"}")
        test (assoc opts :upgrade-from-binary "legacy" :bucket "bucket")
        source @#'replacement/replacement-mount
        key (str @#'replacement/drive "/bucket/bulk/0")]
    (with-redefs [c/on-nodes (fn [t ns f] (into {} (for [n ns] [n (f t n)])))
                  rdb/stop-node! (fn [_ n] (swap! events conj [:stop n]))
                  c/exec (fn [cmd & args]
                           (case cmd
                             :findmnt "123"
                             :stat "123:2"
                             :cat (str "pool_0_set_0:" id)
                             :mv (swap! events conj [:move (second args)])
                             :test (when (= "!" (first args))
                                     (if (= (last args) @#'replacement/marker)
                                       (throw (ex-info "healing marker still present" {}))
                                       (swap! events conj [:missing (last args)])))
                             :sh (cond
                                   (= @#'replacement/rebind-script (second args)) (swap! events conj :rebind)
                                   (= @#'replacement/drive (last args)) source
                                   :else (if (some #{:intent} @events) "" (do (swap! events conj :intent) intent)))))]
      (is (= "bulk/0" (:missing (#'replacement/remount! test "n1"))))
      (is (= [[:stop "n1"] [:stop "n2"] [:stop "n3"] [:stop "n4"]
              :intent [:move key] [:missing key] :rebind] @events))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"healing marker still present"
                            (#'replacement/shard-digests! test "n1" source))))))
