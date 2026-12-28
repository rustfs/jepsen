(ns rustfs.jepsen.unmounted-drive-test
  (:require [clojure.test :refer [deftest is]]
            [jepsen.checker :as checker]
            [jepsen.control :as c]
            [jepsen.generator.test :as gtest]
            [jepsen.store :as store]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.unmounted-drive :as unmounted-drive]))

(deftest fallback-listing-distinguishes-an-empty-directory-from-odd-names
  (with-redefs [c/exec (constantly "")]
    (is (= [] (#'unmounted-drive/fallback-entries!))))
  (with-redefs [c/exec (constantly "/data/ \u0000/data/line\nbreak\u0000")]
    (is (= ["/data/ " "/data/line\nbreak"] (#'unmounted-drive/fallback-entries!)))))

(deftest requires-all-degraded-and-recovered-observations
  (let [opts {:workload :unmounted-drive-restart :topology :3x2 :pools 1 :faults #{}
              :nodes ["n1" "n2" "n3"] :rate 10 :time-limit 2}
        test (core/rustfs-test opts)
        workload (unmounted-drive/workload opts)
        format-sha (apply str (repeat 64 "a"))
        different-format-sha (apply str (repeat 64 "b"))
        complete (fn [_ op]
                   (cond-> (-> op (assoc :type :ok) (update :time inc))
                     (#{:detach-restart :reattach-restart} (:f op))
                     (assoc :value {:format-sha format-sha})))
        events (gtest/simulate test gtest/default-context (:generator test) complete)
        mutate-reattach (fn [f]
                          (map #(if (and (= :ok (:type %)) (= :reattach-restart (:f %)))
                                  (f %)
                                  %)
                               events))
        check #(checker/check (:checker workload) test % {})]
    (is (some? (:workload-db-fixture test)))
    (is (not (contains? (store/serializable-test test) :workload-db-fixture)))
    (is (= 12 (count (gtest/invocations events))))
    (is (true? (:valid? (check events))))
    (is (false? (:valid? (check []))))
    (is (false? (:valid? (check (remove #(= :degraded-write (:f %)) events)))))
    (is (false? (:valid? (check (remove #(and (= :recovered-read (:f %)) (= "n3" (:node %))) events)))))
    (is (false? (:valid? (check (mutate-reattach #(assoc % :type :fail))))))
    (is (false? (:same-format? (check (mutate-reattach #(assoc-in % [:value :format-sha] different-format-sha))))))))
