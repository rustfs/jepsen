(ns rustfs.jepsen.usage-recovery-test
  "Run the real scanner client and both Jepsen checkers with controlled S3 and Admin responses."
  (:require [clojure.test :refer [deftest is]]
         [clojure.string :as str] [jepsen.history :as h]
         [jepsen.checker :as chk] [jepsen.client :as cli]
         [rustfs.jepsen.core :as core] [rustfs.jepsen.s3 :as s3]
         [rustfs.jepsen.admin :as admin])
  (:import [com.fasterxml.jackson.databind ObjectMapper]))
(def json (ObjectMapper.))
(def nodes ["n1" "n2" "n3" "n4"])
(def bucket "usage-hot")
(def t (with-redefs [chk/compose identity]
         (core/rustfs-test {:nodes nodes :topology :4x1 :workload :scanner-usage-convergence
           :faults #{:kill} :bucket bucket :s3-port 9000 :concurrency 8 :pools 1
           :rate 40 :time-limit 100 :request-timeout-ms 15000 :scanner-usage-wait-sec 0
           :quiet-triad-wait-sec 0 :scanner-append-only? true :allow-unincarnated-account-info? true})))
(defn wire [stage n bytes cycle]
  (let [cert? (#{:certified :stale} stage)
        instant {"secs_since_epoch" (+ 1798420783 cycle) "nanos_since_epoch" 839000000}
        ms (+ 1798420783839 (* 1000 cycle))
        obs {"objects" n "size" bytes "completed_at" instant}
        ac (case stage
             (:certified :stale) {"name" bucket "initial_scan" false "usage_value_state" "certified"
                                  "usage_updated_at" ms "objects" n "size" bytes}
             :regressed {"name" bucket "initial_scan" true "scan_progress" {"objects" 0}}
             {"name" bucket "initial_scan" true "observed_usage" (assoc obs "completed_at" ms)})
        certified {"objects_count" n "size" bytes "usage_value_state" "certified"
                   "bucket_incarnation" "inc-1"
                   "usage_certification" {"epoch" 2 "cycle" (if (= :stale stage) 1 2) "certified_at" instant}}]
    {"datausageinfo" {"buckets_usage" (if cert? {bucket certified} {})
                      "observed_buckets" (if cert? {} {bucket obs})
                      "usage_snapshot_converged" (boolean cert?) "usage_snapshot_complete" (boolean cert?)
                      "snapshot_view" true "buckets_count" 1 "scanner_epoch" (if cert? 2 1)
                      "scanner_cycle" cycle "objects_total_count" n "objects_total_size" bytes}
     "accountinfo" {"buckets" [ac] "usage_snapshot_converged" (boolean cert?)}
     "info" (if cert? {"objects" {"count" n} "usage" {"size" bytes}}
                {"objects" {"error" "data usage snapshot unavailable"}
                 "usage" {"error" "data usage snapshot unavailable"}})
     "scanner/status" {"metrics" {"usage_publication" {"scanner_epoch" 2} "current_cycle" 1
                                   "leader_lock_held_by_this_process" true
                                   "usage_freshness" {"dirty_pending_buckets" 0 "last_usage_save_result" "saved"}}}}))
(defn build [scenario]
  (let [inventory (atom []) events (atom []) resp (atom {}) state (atom {:written {} :deleted #{}})
        select! (fn [stage cycle] (let [listed (if (= stage :down) [] @inventory)]
                                   (reset! resp (wire stage (count listed) (reduce + 0 (map :size listed)) cycle))))
        invoke! (fn [node f val]
                  (let [op {:type :invoke :f f :process (.indexOf nodes node) :value val}
                        result (cli/invoke! (assoc (:client t) :node node :state state :bucket bucket) t op)]
                    (assert (= :ok (:type result)) (str result))
                    (swap! events conj op result)))
        put! (fn [i node] (invoke! node :scanner-put {:key (str "usage/p-" (mod i 4) "/k-" i)}))
        nem! (fn [f x y]
               (doseq [val [x y]] (swap! events conj {:type :info :process :nemesis :f f :value val})))]
    (with-redefs [admin/admin-request!
                  (fn [{:keys [path]}]
                    (let [route (-> path (str/replace "/rustfs/admin/v3/" "") (str/replace "?view=snapshot" ""))]
                      (assert (get @resp route) path)
                      {:status 200 :body (.writeValueAsString json (get @resp route))}))
                  s3/list-objects! (fn [_ _] @inventory)
                  s3/put-object! (fn [_ _ k body] (swap! inventory conj {:key k :size (count body)}) {})]
      (doseq [i [1 2]]
        (put! i (nth nodes (dec i)))
        (doseq [node nodes :when (not (and (= node "n4") (= 2 i) (#{:missing-live :missing-node} scenario)))]
          (select! (if (and (= :counter-backwards scenario) (= 2 i) (= node "n4")) :down :live) i)
          (invoke! node :scanner-usage-poll nil)))
      (put! 3 "n4")
      (nem! :kill :one {"n4" :killed})
      (put! 4 "n3")
      (when-not (= :no-restart scenario) (nem! :start :all (zipmap nodes (repeat :started))))
      (nem! :wait-cluster-ready nil :all-nodes-ready)
      (select! :certified 3)
      (when-not (= :no-fence scenario) (invoke! "n1" :scanner-usage-fence nil))
      (invoke! "n1" :scanner-usage-poll nil)
      (when (= :initial-scan-backwards scenario)
        (select! :regressed 4)
        (invoke! "n1" :scanner-usage-poll nil))
      (doseq [node nodes :when (not (and (= node "n4") (#{:missing-final :missing-node} scenario)))]
        (select! (if (and (= :stale-cert scenario) (= node "n4")) :stale :certified) 3)
        (when (= node "n4")
          (let [path ["scanner/status" "metrics" "usage_freshness"]]
            (case scenario
              :pending (swap! resp assoc-in (conj path "dirty_pending_buckets") 1)
              :no-counter (swap! resp update-in path dissoc "dirty_pending_buckets")
              :bad-counter (swap! resp assoc-in (conj path "dirty_pending_buckets") -1)
              :bad-debt (swap! resp assoc-in (conj path "bucket_failure_debt") -1)
              :real-debt (swap! resp assoc-in (conj path "bucket_failure_debt") 1)
              nil)))
        (invoke! node :scanner-usage-verify {:node node})))
    (mapv (fn [i op] (assoc op :index i :time (* i 1000000000))) (range) @events)))

(deftest append-only-recovery-requires-both-checkers
  (doseq [[scenario expected]
          [[:complete [true true]]
           [:pending [:unknown true]]
           [:bad-counter [:unknown true]]
           [:no-counter [:unknown true]]
           [:bad-debt [:unknown true]]
           [:real-debt [false true]]
           [:missing-node [:unknown :unknown]]
           [:missing-final [:unknown true]]
           [:missing-live [true :unknown]]
           [:initial-scan-backwards [false true]]
           [:no-restart [:unknown true]]
           [:counter-backwards [true false]]
           [:stale-cert [:unknown true]]
           [:no-fence [:unknown true]]]]
    (let [hist (h/history (build scenario))
          verdicts (mapv #(:valid? (chk/check (get-in t [:checker %]) t hist {}))
                         [:workload :temporal])]
      (is (= expected verdicts) (name scenario))
      (is (= (= :complete scenario) (every? true? verdicts)) (name scenario)))))
