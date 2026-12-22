(ns rustfs.jepsen.corrupt-predecessor-test
  "rustfs/rustfs#10820. For the live test, seed a disposable versioned single-drive bucket with key 'key' containing 50000 zero bytes. Record the VersionId, empty its xl.meta offline and restart. Set JEPSEN_EMPTY_META_ENDPOINT, JEPSEN_EMPTY_META_BUCKET (jepsen-empty-meta-*), JEPSEN_EMPTY_META_VERSION and AWS test credentials."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [rustfs.jepsen.checker :as rcheck]
            [rustfs.jepsen.s3 :as s3])
  (:import [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- recovered? [old-id {:keys [put current by-id listing]}]
  (let [id (:version-id put)]
    (and (not (str/blank? id))
         (not= "null" id)
         (not= old-id id)
         (= put current by-id {:version-id id :sha256 (s3/sha256-hex (byte-array 50000))})
         (empty? (:delete-markers listing))
         (= [["key" id true]] (mapv (juxt :key :version-id :latest?) (:versions listing))))))

(deftest single-drive-recovery-checker
  (let [v {:version-id "new" :sha256 (s3/sha256-hex (byte-array 50000))}
        good {:put v :current v :by-id v
              :listing {:versions [{:key "key" :version-id "new" :latest? true}]}}]
    (is (recovered? "old" good))
    (is (not (recovered? "new" good)))
    (doseq [bad [(assoc good :put {:status 500})
                 (assoc-in good [:current :version-id] "old")
                 (assoc-in good [:by-id :sha256] "damaged")
                 (assoc-in good [:listing :versions 0 :latest?] false)
                 (update-in good [:listing :versions] conj {:key "key" :version-id "old"})]]
      (is (not (recovered? "old" bad))))))

(deftest replicated-history-must-survive-predecessor-errors
  (testing "A failed PUT during metadata damage cannot excuse losing an acknowledged version after heal and retry"
    (let [old {:key "ver-0" :version-id "old" :sha256 "same"}
          new (assoc old :version-id "new")
          check (fn [entries]
                  (let [ops [{:process 0 :type :ok :f :put-version :value old}
                             {:process :nemesis :type :info :f :corrupt-shard :value {:xl-meta-corrupted 1}}
                             {:process 1 :type :fail :f :put-version :value {:key "ver-0"} :error :file-corrupted}
                             {:process :nemesis :type :info :f :heal-bitrot}
                             {:process 1 :type :ok :f :put-version :value new}
                             {:process 0 :type :ok :f :final-get-current :value (assoc new :found? true)}
                             {:process 0 :type :ok :f :final-list-versions :value {:versions entries}}]
                        history (h/history (map-indexed #(assoc %2 :index %1 :time %1) ops))]
                    (checker/check (rcheck/versioned-checker) nil history {})))
          latest (assoc new :latest? true)]
      (is (true? (:valid? (check [latest (assoc old :latest? false)]))))
      (is (= [{:type :version-missing-from-final-listing :key "ver-0" :version-id "old"}]
             (:errors (check [latest])))))))

(deftest single-drive-empty-metadata-replay
  (when-let [endpoint (System/getenv "JEPSEN_EMPTY_META_ENDPOINT")]
    (let [bucket (System/getenv "JEPSEN_EMPTY_META_BUCKET")
          old-id (System/getenv "JEPSEN_EMPTY_META_VERSION")
          opts {:endpoint endpoint :access-key (System/getenv "AWS_ACCESS_KEY_ID")
                :secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")}]
      (if (and (re-matches #"https?://[^/?#@\s]+" endpoint)
               (re-matches #"jepsen-empty-meta-[a-z0-9-]{1,40}" (or bucket ""))
               (not= "null" old-id)
               (not-any? str/blank? [old-id (:access-key opts) (:secret-key opts)]))
        (with-open [client (s3/make-client opts)]
          (let [read-version (fn [id]
                               (select-keys (s3/get-object! client bucket "key" :version-id id)
                                            [:version-id :sha256]))
                before (try (read-version nil)
                            (catch S3Exception e
                              (select-keys (s3/classify-exception e) [:status :code])))]
            (if (= {:status 500 :code "InternalError"} before)
              (let [put (s3/put-object! client bucket "key" (byte-array 50000))]
                (is (recovered? old-id {:put (select-keys put [:version-id :sha256])
                                        :current (read-version nil)
                                        :by-id (read-version (:version-id put))
                                        :listing (s3/list-versions! client bucket)})))
              (is false "Expected a corrupt head before attempting recovery"))))
        (is false "Supply the disposable fixture, original version ID and test credentials")))))
