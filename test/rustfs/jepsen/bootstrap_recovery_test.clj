(ns rustfs.jepsen.bootstrap-recovery-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.control :as c]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.bootstrap-recovery :as b]))

(deftest initial-format-requires-a-real-partial-format-and-coherent-members
  (let [nodes ["n1" "n2" "n3" "n4"]
        plan (b/layout nodes)
        obj (fn [node] (admin/parse-json-body (:document (get plan node))))
        rows (zipmap nodes (for [node nodes :let [doc (obj node)]]
                             {:deployment (get doc "id") :drive (get-in doc ["xl" "this"])
                              :sets (get-in doc ["xl" "sets"]) :listed? true :matches? true}))
        fresh {:nodes nodes :workload :interrupted-first-format}
        rebuild {:nodes nodes :workload :blank-member-rebuild}
        sample {:stage (zipmap nodes (map #(:file (plan %)) nodes))
                :ready (zipmap nodes (repeat :ready)) :after rows}
        other {:stage {"n4" :blank} :ready {"n4" :ready} :before rows :after rows}
        check (fn [t v] (:valid? (b/verdict t v)))]
    (is (true? (check fresh sample)))
    (is (true? (check rebuild other)))
    (is (= :unknown (check fresh (assoc-in sample [:stage "n4"] "format.json"))))
    (is (= :unknown (check rebuild (dissoc other :before))))
    (is (false? (check fresh (assoc sample :failure :timeout))))
    (let [failed (b/verdict fresh (assoc (select-keys sample [:stage])
                                         :failure :s3-readiness-timeout :failed-node "n1"))]
      (is (false? (:valid? failed)))
      (is (= :s3-readiness-timeout (:failure failed)))
      (is (= "n1" (:failed-node failed))))
    (doseq [node nodes]
      (is (false? (check fresh (assoc-in sample [:after node :matches?] false))))
      (is (false? (check rebuild (update other :after dissoc node))))
      (is (false? (check fresh (assoc-in sample [:after node :drive] "unknown")))))
    (is (false? (check rebuild (assoc-in other [:after "n3" :deployment] "unrelated"))))
    (is (thrown? Exception (b/workload {:topology :3x1 :pools 1 :faults #{}})))))

(deftest recovery-waits-only-for-missing-local-formats
  (let [nodes ["n1" "n2" "n3" "n4"]
        snapshot (zipmap nodes (for [n nodes] {:drive n :deployment "cluster" :sets [nodes]}))
        ok (zipmap nodes (repeat {:matches? true :listed? true}))
        run (fn [workload problem]
              (let [io-count (atom 0)
                    calls (atom [])
                    rebuild? (= :blank-member-rebuild workload)
                    test {:nodes nodes :workload workload
                          :ready-timeout-sec (if (= :timeout problem) 0 5)}
                    verdict (with-redefs-fn
                              {#'c/on-nodes (fn [t members f]
                                              (into {} (map (fn [n] [n (f t n)]) members)))
                               #'b/stage! (fn [_ _ row] (or (:file row) :blank))
                               #'b/start-and-wait! (fn [_ members] (zipmap members (repeat :ready)))
                               #'b/with-s3-client! (fn [& _] "digest")
                               #'b/cluster-io! (fn [_ _]
                                                 (if (and (= (swap! io-count inc) (if rebuild? 2 1))
                                                          (= problem :stale))
                                                   (assoc-in ok ["n2" :matches?] false)
                                                   ok))
                               #'b/local-formats! (fn [_ members]
                                                    (let [i (count (swap! calls conj members))
                                                          current? (= i (if rebuild? 2 1))]
                                                      (cond
                                                        (and current? (= problem :malformed))
                                                        (assoc-in snapshot ["n4" :drive] nil)
                                                        current? (assoc snapshot "n4" nil)
                                                        :else (select-keys snapshot members))))}
                              #(b/verdict test (#'b/exercise! test)))]
                (is (= (if rebuild? 2 1) @io-count))
                (when (#{:delay :stale} problem) (is (= ["n4"] (last @calls))))
                verdict))]
    (doseq [workload [:interrupted-first-format :blank-member-rebuild]]
      (let [result (run workload :delay)
            timeout (run workload :timeout)
            malformed (run workload :malformed)]
        (is (true? (:valid? result)) result)
        (is (= 2 (:format-polls result)))
        (is (false? (:valid? timeout)))
        (is (= :local-format-timeout (:failure timeout)))
        (is (= ["n4"] (:missing-formats timeout)))
        (is (= 3 (:verified-endpoints timeout)))
        (is (false? (:valid? malformed)))
        (is (= 1 (:format-polls malformed)))))
    (is (false? (:valid? (run :blank-member-rebuild :stale))))))
