(ns rustfs.jepsen.list-version-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.workloads :as workloads]))

(def nodes ["n1" "n2" "n3" "n4"])

(defn- history [ops]
  (h/history (map-indexed #(assoc %2 :index %1 :time (* 1000 %1)) ops)))

(deftest list-schedules-one-read-per-reachable-node
  (doseq [workers [2 4 7]]
    (let [test {:nodes nodes :concurrency workers :s3-port 9100 :bucket "b"}
          wl (workloads/list-workload test)
          key "list-d1/k-1"
          put {:process 0 :type :ok :f :put :value {:key key}}
          run (fn [unavailable]
                (with-redefs [s3/make-client :endpoint
                              s3/list-objects! (fn [conn & _]
                                                 (when (= conn unavailable)
                                                   (throw (ex-info "Unavailable" {})))
                                                 [{:key key}])]
                  (let [clients (mapv #(client/open! (:client wl) test %) nodes)
                        complete (fn [ctx op]
                                   (let [thread (gen/process->thread ctx (:process op))]
                                     (-> (client/invoke! (clients (mod thread 4)) test op)
                                         (update :time + 1000))))
                        ops (gt/simulate test (gen/context test) (gen/clients (:final-generator wl)) complete)]
                    (is (= (min workers 4) (count (gt/invocations ops))))
                    (checker/check (:checker wl) test (history (cons put ops)) {}))))]
      (is (= (if (< workers 4) :unknown true) (:valid? (run nil))))
      (let [missing (run "http://n2:9100")]
        (is (= :unknown (:valid? missing)))
        (is (contains? (:missing-final-list-nodes missing) "n2"))))))

(defn- pair [process f input type value]
  [{:process process :type :invoke :f f :value input}
   {:process process :type type :f f :value value}])

;; The live generator samples older versions only once four puts have completed.
(def versions
  (mapv (fn [n] {:key (str "ver-" (mod n 4)) :version-id (str "v" n) :sha256 (str "sha" n)})
        [1 2 3 4]))
(def target (select-keys (first versions) [:key :version-id]))
(def uncertain (pair 1 :delete-version target :info target))
(def retry-delete (pair 2 :delete-version target :ok target))
(def absent (pair 3 :get-version nil :ok (assoc (first versions) :found? false)))

(defn- check-deletes [ops listed present?]
  (let [writes (mapcat #(pair 0 :put-version (select-keys % [:key]) :ok %) versions)
        ;; Process 1 was replaced after the timeout.
        readers [0 5 2 3]
        lists (mapcat #(pair % :final-list-versions nil :ok
                              {:versions (mapv (fn [v] (assoc v :latest? true)) listed)
                               :delete-markers []}) readers)
        currents (for [v (sort-by :key versions)
                       p readers
                       op (pair p :final-get-current (select-keys v [:key]) :ok
                                (if (and (= v (first versions)) (not present?))
                                  {:key (:key v) :found? false}
                                  (assoc v :found? true)))]
                   op)]
    (checker/check (rcheck/versioned-checker) {:nodes nodes}
                   (history (concat writes ops lists currents)) {})))

(deftest version-read-between-timeout-and-retry
  (let [check #(check-deletes % (rest versions) false)]
    (testing "the timed-out request may already have deleted the version"
      (is (true? (:valid? (check (concat uncertain absent retry-delete))))))
    (testing "a later request, a failed request or a different target cannot explain a 404"
      (doseq [before [[] (assoc-in uncertain [1 :type] :fail)
                      (map #(assoc-in % [:value :version-id] "other") uncertain)]]
        (is (= :lost-acknowledged-version
               (get-in (check (concat before absent retry-delete)) [:errors 0 :type])))))))

(deftest timed-out-delete-has-one-outcome-across-four-readers
  (let [remaining (rest versions)
        found (pair 2 :get-version nil :ok (assoc (first versions) :found? true))
        check #(check-deletes (concat uncertain %1) %2 %3)]
    (testing "both commit and non-commit are possible before observing the outcome"
      (is (true? (:valid? (check [] remaining false))))
      (is (true? (:valid? (check found versions true))))
      (is (true? (:valid? (check absent remaining false)))))
    (testing "an omitted version cannot come back as the current version"
      (is (= :resurrected-deleted-version
             (get-in (check [] remaining true) [:errors 0 :type]))))
    (testing "a 404 excludes later GET and LIST results for the exact same version"
      (is (= :resurrected-deleted-version
             (get-in (check (concat absent found) remaining false) [:errors 0 :type])))
      (is (some #(= :deleted-version-in-final-listing (:type %))
                (:errors (check absent versions true)))))
    (testing "a GET already in progress when absence is observed may still return bytes"
      (is (true? (:valid? (check [(first found) (first absent) (second absent) (second found)]
                                 remaining false)))))))
