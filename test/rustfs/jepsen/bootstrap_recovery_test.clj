(ns rustfs.jepsen.bootstrap-recovery-test
  (:require [clojure.test :refer [deftest is]]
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
    (doseq [node nodes]
      (is (false? (check fresh (assoc-in sample [:after node :matches?] false))))
      (is (false? (check rebuild (update other :after dissoc node))))
      (is (false? (check fresh (assoc-in sample [:after node :drive] "unknown")))))
    (is (false? (check rebuild (assoc-in other [:after "n3" :deployment] "unrelated"))))
    (is (thrown? Exception (b/workload {:topology :3x1 :pools 1 :faults #{}})))))
