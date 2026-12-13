(ns rustfs.jepsen.historical-delete-metadata-test
  "Check that every peer refuses ambiguous historical deletes consistently."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.s3 :as s3])
  (:import [software.amazon.awssdk.services.s3.model S3Exception]))

(def ^:private fixtures
  {"split-live-marker" 503
   "inline-legacy-backups" 404})

(defn- check-peer [observations]
  (vec
   (for [[key expected-head] fixtures
         :let [{:keys [before deletes after]} (get observations key)]
         :when (or (not= expected-head before after)
                   (not= [{:status 503 :code "ServiceUnavailable"}
                          {:status 503 :code "ServiceUnavailable"}]
                         deletes))]
     {:key key :expected-head expected-head :before before :deletes deletes :after after})))

(deftest historical-delete-metadata-checker-test
  (let [refusal {:status 503 :code "ServiceUnavailable"}
        split {:before 503 :deletes [refusal refusal] :after 503}
        inline {:before 404 :deletes [refusal refusal] :after 404}
        good {"split-live-marker" split "inline-legacy-backups" inline}]
    (is (empty? (check-peer good)))
    (testing "Reject a generic 500, an acknowledged delete, or missing coverage"
      (is (seq (check-peer (assoc-in good ["split-live-marker" :before] 500))))
      (is (seq (check-peer (assoc-in good ["inline-legacy-backups" :deletes 1] {:status 204}))))
      (is (seq (check-peer (assoc-in good ["inline-legacy-backups" :deletes 1 :code] "SlowDown"))))
      (is (seq (check-peer (assoc-in good ["split-live-marker" :after] 404))))
      (is (seq (check-peer (dissoc good "inline-legacy-backups")))))))

(defn- response [success-status request]
  (try
    (request)
    {:status success-status}
    (catch S3Exception e
      (select-keys (s3/classify-exception e) [:status :code]))))

(defn- exercise-peer [opts bucket]
  (with-open [client (s3/make-client opts)]
    (into {}
          (for [key (keys fixtures)
                :let [head #(-> (response 200 (fn [] (s3/head-object! client bucket key))) :status)
                      delete #(response 204 (fn [] (s3/delete-object! client bucket key)))]]
            [key {:before (head) :deletes [(delete) (delete)] :after (head)}]))))

(deftest historical-delete-metadata-cross-peer-test
  (when-let [raw (System/getenv "JEPSEN_DELETE_METADATA_ENDPOINTS")]
    (let [endpoints (mapv str/trim (str/split raw #"," -1))
          bucket (System/getenv "JEPSEN_DELETE_METADATA_BUCKET")
          opts {:access-key (System/getenv "AWS_ACCESS_KEY_ID")
                :secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")
                :timeout-ms 10000}]
      (if (and (= 4 (count endpoints) (count (distinct endpoints)))
               (every? #(re-matches #"https?://[^/?#@\s]+/?" %) endpoints)
               (re-matches #"jepsen-delete-residue-[a-z0-9-]{1,40}" (or bucket ""))
               (every? #(not (str/blank? %)) ((juxt :access-key :secret-key) opts)))
        (doseq [endpoint endpoints]
          (let [errors (check-peer (exercise-peer (assoc opts :endpoint endpoint) bucket))]
            (is (empty? errors) (pr-str errors))))
        (is false "Supply four distinct test peers, a disposable fixture bucket, and test credentials")))))
