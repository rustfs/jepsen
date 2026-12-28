(ns rustfs.jepsen.historical-delete-metadata-test
  "Check delete recovery and refusals across four peers sharing one EC set."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.s3 :as s3])
  (:import [software.amazon.awssdk.services.s3 S3Client]
           [software.amazon.awssdk.services.s3.model DeleteObjectRequest S3Exception]))

(def ^:private fixtures
  {"split-live-marker"       {:head 503 :delete {:status 204}}
   "inline-no-backups"       {:head 404 :delete {:status 204}}
   "inline-matching-backups" {:head 404 :delete {:status 204}}
   "inline-legacy-backups"   {:head 404 :delete {:status 503 :code "ServiceUnavailable"}}})

(defn- valid-history? [key {:keys [before rounds]}]
  (let [{:keys [head delete]} (fixtures key)
        absent {:head 404 :get {:status 404 :code "NoSuchKey"}}]
    (and (= (repeat 4 head) before)
         (= (concat (range 4) (range 4)) (map :writer rounds))
         (every? #(and (= delete (:delete %))
                       (= (repeat 4 absent) (:reads %)))
                 rounds))))

(deftest historical-delete-metadata-checker-test
  (let [refusal {:status 503 :code "ServiceUnavailable"}
        history (fn [head delete]
                  {:before (vec (repeat 4 head))
                   :rounds (mapv (fn [writer]
                                   {:writer writer :delete delete
                                    :reads (vec (repeat 4 {:head 404 :get {:status 404 :code "NoSuchKey"}}))})
                                 [0 1 2 3 0 1 2 3])})
        split (history 503 {:status 204})
        inline (history 404 {:status 204})
        protected (history 404 refusal)]
    (is (valid-history? "split-live-marker" split))
    (doseq [key ["inline-no-backups" "inline-matching-backups"]]
      (is (valid-history? key inline))
      (is (not (valid-history? key protected))))
    (testing "Reject the old failure, a missing peer, and a stale read even if the next retry repairs it"
      (doseq [bad [(assoc-in split [:before 1] 500)
                   (assoc-in split [:rounds 0 :delete] refusal)
                   (assoc-in split [:rounds 0 :delete :status] 200)
                   (assoc-in split [:rounds 0 :reads 3 :head] 503)
                   (assoc-in split [:rounds 2 :reads 0 :get] {:status 200})
                   (assoc-in split [:rounds 6 :reads 0 :get :code] "NoSuchBucket")
                   (update-in split [:rounds 0 :reads] pop)
                   (update split :rounds pop)]]
        (is (not (valid-history? "split-live-marker" bad)))))
    (testing "A protected backup must still block every attempt"
      (is (valid-history? "inline-legacy-backups" protected))
      (is (not (valid-history? "inline-legacy-backups" inline)))
      (is (not (valid-history? "inline-legacy-backups" (assoc-in protected [:rounds 7 :delete :code] "SlowDown")))))))

(defn- response [request]
  (try
    (request)
    (catch S3Exception e
      (select-keys (s3/classify-exception e) [:status :code]))))

(defn- exercise-key [clients bucket key]
  (let [head (fn [client] (:status (response #(do (s3/head-object! client bucket key) {:status 200}))))
        before (mapv head clients)
        request (-> (DeleteObjectRequest/builder) (.bucket bucket) (.key key) (.build))
        observe (fn [client]
                  {:head (head client)
                   :get (response #(select-keys (s3/get-object! client bucket key) [:status]))})]
    ;; Capture every peer's initial view before the first write changes the shared fixture.
    {:before before
     :rounds (when (= before (repeat 4 (get-in fixtures [key :head])))
               (mapv (fn [writer]
                       (let [^S3Client client (clients writer)
                             result (response #(let [resp (.deleteObject client request)]
                                                 {:status (.statusCode (.sdkHttpResponse resp))}))]
                         {:writer writer :delete result :reads (mapv observe clients)}))
                     (concat (range 4) (range 4))))}))

(deftest historical-delete-metadata-cross-peer-test
  (when-let [raw (System/getenv "JEPSEN_DELETE_METADATA_ENDPOINTS")]
    (let [endpoints (mapv #(str/replace (str/trim %) #"/$" "") (str/split raw #"," -1))
          bucket (System/getenv "JEPSEN_DELETE_METADATA_BUCKET")
          opts {:access-key (System/getenv "AWS_ACCESS_KEY_ID")
                :secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")
                :timeout-ms 10000}]
      (if (and (= 4 (count endpoints) (count (distinct endpoints)))
               (every? #(re-matches #"https?://[^/?#@\s]+" %) endpoints)
               (re-matches #"jepsen-delete-residue-[a-z0-9-]{1,40}" (or bucket ""))
               (every? #(not (str/blank? %)) ((juxt :access-key :secret-key) opts)))
        (let [open #(s3/make-client (assoc opts :endpoint (endpoints %)))]
          (with-open [a (open 0) b (open 1) c (open 2) d (open 3)]
            (doseq [key (keys fixtures)]
              (let [history (exercise-key [a b c d] bucket key)]
                (is (valid-history? key history) (pr-str [key history]))))))
        (is false "Supply four distinct test peers, a disposable fixture bucket, and test credentials")))))
