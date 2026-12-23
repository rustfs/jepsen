(ns rustfs.jepsen.workloads-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.tools.cli :as tools-cli]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.history :as h]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.topology :as topo]
            [rustfs.jepsen.workloads :as workloads])
  (:import [java.nio.charset StandardCharsets]
           [software.amazon.awssdk.awscore.exception AwsErrorDetails]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defrecord ProbePeer [endpoint]
  java.io.Closeable
  (close [_]))

(def ^:private probe-options {:nodes [:n1 :n3 :n2 :n4] :s3-port 9000})

(defn- invoke-etag-probe
  [node]
  (client/invoke! (workloads/->MultipartClient :reader "bucket" node)
                  probe-options
                  {:f :verify-http1-etag :type :invoke}))

(defn- read-probe-object
  [& _]
  {:status 200
   :sha256 (s3/sha256-hex (.getBytes "rustfs HTTP/1.0 UploadPart ETag" StandardCharsets/UTF_8))})

(deftest multipart-etag-probe-rotates-peer-in-topology-order
  (let [coordinators (:nodes probe-options)
        peers [:n3 :n2 :n4 :n1]
        completions (atom [])
        deletions (atom [])]
    (with-redefs [s3/make-client map->ProbePeer
                  s3/close-client! (constantly nil)
                  s3/create-multipart! (constantly "upload")
                  s3/upload-part-http10! (constantly {:part-number 1 :etag "\"tag\""})
                  s3/complete-multipart! (fn [peer & _] (swap! completions conj (:endpoint peer)))
                  s3/get-object! read-probe-object
                  s3/delete-object! (fn [peer & _] (swap! deletions conj (:endpoint peer)))]
      (let [results (mapv invoke-etag-probe coordinators)
            endpoints (mapv #(topo/endpoint-url % (:s3-port probe-options)) peers)]
        (is (every? #(= :ok (:type %)) results))
        (is (= (mapv vector coordinators peers)
               (mapv (juxt :node :peer) (map :value results))))
        (is (= endpoints @completions @deletions))))))

(deftest multipart-etag-probe-keeps-primary-failure-during-cleanup
  (doseq [[stage cleanup] [[:upload :abort] [:complete :abort] [:read :delete] [nil :delete]]]
    (testing (str "probe stage " stage " and cleanup " cleanup)
      (let [primary (ex-info "probe failure" {:stage stage})
            secondary (ex-info (if (= :abort cleanup) "NoSuchUpload" "delete timed out")
                               {:cleanup cleanup})
            cleanups (atom [])
            advance (fn [current value] (if (= stage current) (throw primary) value))
            cleanup! (fn [current]
                       (swap! cleanups conj current)
                       (throw secondary))]
        (with-redefs [s3/make-client map->ProbePeer
                      s3/close-client! (constantly nil)
                      s3/create-multipart! (constantly "upload")
                      s3/upload-part-http10! (fn [& _]
                                                (advance :upload {:part-number 1 :etag "\"tag\""}))
                      s3/complete-multipart! (fn [& _] (advance :complete nil))
                      s3/get-object! (fn [& _] (advance :read (read-probe-object)))
                      s3/abort-multipart! (fn [& _] (cleanup! :abort))
                      s3/delete-object! (fn [& _] (cleanup! :delete))]
          (let [{:keys [type value]} (invoke-etag-probe :n1)]
            (is (= [cleanup] @cleanups))
            (is (= :fail type))
            (if stage
              (do
                (is (= (ex-message primary) (:message value)))
                (is (= (ex-data primary) (:detail value)))
                (is (= [(ex-message secondary)] (:suppressed-errors value))))
              (do
                (is (= (ex-message secondary) (:message value)))
                (is (= (ex-data secondary) (:detail value)))
                (is (nil? (:suppressed-errors value)))))))))))

(deftest multipart-etag-probe-checks-successful-completion-attribution-on-peer
  (doseq [[operation total expected] [["s3:CompleteMultipartUpload" 1M :ok]
                                      ["unknown" 1M :fail]
                                      ["s3:CompleteMultipartUpload" 2M :fail]]]
    (let [events (atom [])]
      (with-redefs [s3/make-client map->ProbePeer
                    s3/close-client! (constantly nil)
                    s3/create-multipart! (constantly "upload")
                    s3/upload-part-http10! (constantly {:part-number 1 :etag "\"tag\""})
                    s3/complete-multipart! (fn [& _] (swap! events conj :complete))
                    s3/get-object! read-probe-object
                    s3/delete-object! (fn [& _] (swap! events conj :delete))
                    admin/make-http-client (constantly nil)
                    admin/admin-request! (fn [{:keys [endpoint]}]
                                           (is (= (topo/endpoint-url :n3 9000) endpoint))
                                           (swap! events conj :metrics)
                                           {:status 200})
                    admin/response-json (fn [_]
                                          {"errors" []
                                           "aggregated"
                                           {"http" {"requests" (if (some #{:complete} @events)
                                                                [{"method" "POST" "outcome" "2xx"
                                                                  "operation" operation "total" total}]
                                                                [])}}})]
        (let [result (client/invoke! (workloads/->MultipartClient :reader "bucket" :n1)
                                     (assoc probe-options :verify-multipart-http-metrics true)
                                     {:f :verify-http1-etag :type :invoke})]
          (is (= expected (:type result))))
        (is (= [:metrics :complete :metrics :delete] @events))))))

(defn- s3-503-exception
  []
  (-> (S3Exception/builder)
      (.statusCode 503)
      (.message "Service Unavailable")
      (.awsErrorDetails (-> (AwsErrorDetails/builder)
                            (.errorCode "ServiceUnavailable")
                            (.errorMessage "Service Unavailable")
                            (.build)))
      (.build)))

(deftest multipart-client-exercises-empty-and-single-part-list-parts
  (doseq [[f reverse-order? expected-first] [[:complete-multipart false 1]
                                             [:complete-multipart true 2]
                                             [:abort-multipart false 1]]]
    (testing (str f " reverse=" reverse-order?)
      (let [events (atom [])
            listed-calls (atom 0)
            client (workloads/->MultipartClient :conn "bucket" :n1)
            op {:type :invoke
                :f f
                :value {:key "mp-0"
                        :seed 3
                        :part1-size 64
                        :part2-size 32
                        :reverse-order? reverse-order?
                        :expected-sha256 "expected"}}]
        (with-redefs [s3/create-multipart-upload! (fn [_ _ k]
                                                    (swap! events conj [:create k])
                                                    "uid-1")
                      s3/upload-part! (fn [_ _ _ uid part-num data]
                                        (swap! events conj [:upload uid part-num (alength ^bytes data)])
                                        {:part-number part-num
                                         :etag (str "\"etag-" part-num "\"")})
                      s3/list-parts! (fn [_ _ _ uid]
                                       (let [n (swap! listed-calls inc)
                                             parts (if (= 1 n)
                                                     []
                                                     [{:part-number expected-first
                                                       :etag (str "etag-" expected-first)
                                                       :size (if (= 1 expected-first) 64 32)}])]
                                         (swap! events conj [:list-parts uid (count parts)])
                                         parts))
                      s3/complete-multipart! (fn [_ _ _ uid parts]
                                               (swap! events conj [:complete uid (mapv :part-number parts)])
                                               {:etag "final-etag" :version-id nil})
                      s3/abort-multipart! (fn [_ _ _ uid]
                                            (swap! events conj [:abort uid])
                                            :aborted)]
          (let [res (client/invoke! client {} op)]
            (is (= :ok (:type res)))
            (is (= :n1 (:coordinator res)))
            (is (= 0 (get-in res [:value :empty-parts-count])))
            (is (= 1 (get-in res [:value :first-part-list-count])))
            (let [empty-s (get-in res [:value :empty-list-parts-start-nanos])
                  empty-e (get-in res [:value :empty-list-parts-end-nanos])
                  first-s (get-in res [:value :first-part-list-parts-start-nanos])
                  first-e (get-in res [:value :first-part-list-parts-end-nanos])]
              (is (number? empty-s))
              (is (number? empty-e))
              (is (<= empty-s empty-e))
              (is (number? first-s))
              (is (number? first-e))
              (is (<= first-s first-e))
              (is (<= empty-e first-s)))
            (let [expected-second (if reverse-order? 1 2)
                  expected-first-len (if reverse-order? 32 64)
                  expected-second-len (if reverse-order? 64 32)
                  finish (if (= :complete-multipart f)
                           [:complete "uid-1" [1 2]]
                           [:abort "uid-1"])]
              (is (= [[:create "mp-0"]
                      [:list-parts "uid-1" 0]
                      [:upload "uid-1" expected-first expected-first-len]
                      [:list-parts "uid-1" 1]
                      [:upload "uid-1" expected-second expected-second-len]
                      finish]
                     @events)))))))))

(deftest multipart-client-reports-empty-and-single-part-list-parts-failures
  (let [client (workloads/->MultipartClient :conn "bucket" :n2)
        base-op {:type :invoke
                 :value {:key "mp-0" :seed 1 :part1-size 64 :part2-size 32 :reverse-order? false}}]
    (doseq [f [:complete-multipart :abort-multipart]]
      (testing (str f " fails with :empty-list-parts on 503 ServiceUnavailable and aborts")
        (let [aborted (atom [])
              uploaded? (atom false)]
          (with-redefs [s3/create-multipart-upload! (constantly "uid-503")
                        s3/list-parts! (fn [& _] (throw (s3-503-exception)))
                        s3/upload-part! (fn [& _] (reset! uploaded? true))
                        s3/abort-multipart! (fn [_ _ _ uid] (swap! aborted conj uid))]
            (let [res (client/invoke! client {} (assoc base-op :f f))]
              (is (= :fail (:type res)))
              (is (= :n2 (:coordinator res)))
              (is (= :empty-list-parts (:stage res)))
              (is (= [:multipart-before-complete :indeterminate 503 "ServiceUnavailable"]
                     (subvec (:error res) 0 4)))
              (is (str/starts-with? (nth (:error res) 4) "Service Unavailable"))
              (is (= ["uid-503"] @aborted))
              (is (false? @uploaded?)))))))

    (testing "unexpected non-empty parts on empty upload fails at :empty-list-parts"
      (let [aborted (atom [])]
        (with-redefs [s3/create-multipart-upload! (constantly "uid-nonempty")
                      s3/list-parts! (constantly [{:part-number 1 :etag "ghost" :size 10}])
                      s3/abort-multipart! (fn [_ _ _ uid] (swap! aborted conj uid))]
          (let [res (client/invoke! client {} (assoc base-op :f :complete-multipart))]
            (is (= :fail (:type res)))
            (is (= :empty-list-parts (:stage res)))
            (is (= "ExceptionInfo" (nth (:error res) 3)))
            (is (= ["uid-nonempty"] @aborted))))))

    (testing "missing or mismatched part after first UploadPart fails at :first-part-list-parts"
      (let [aborted (atom [])
            calls (atom 0)]
        (with-redefs [s3/create-multipart-upload! (constantly "uid-mismatch")
                      s3/upload-part! (constantly {:part-number 1 :etag "\"etag-1\""})
                      s3/list-parts! (fn [& _]
                                       (if (= 1 (swap! calls inc))
                                         []
                                         [{:part-number 1 :etag "wrong-etag" :size 64}]))
                      s3/abort-multipart! (fn [_ _ _ uid] (swap! aborted conj uid))]
          (let [res (client/invoke! client {} (assoc base-op :f :complete-multipart))]
            (is (= :fail (:type res)))
            (is (= :first-part-list-parts (:stage res)))
            (is (= "ExceptionInfo" (nth (:error res) 3)))
            (is (= ["uid-mismatch"] @aborted))))))

    (testing "nil or mismatched part :size after first UploadPart fails at :first-part-list-parts"
      (doseq [bad-size [nil 63]]
        (let [aborted (atom [])
              calls (atom 0)]
          (with-redefs [s3/create-multipart-upload! (constantly "uid-bad-size")
                        s3/upload-part! (constantly {:part-number 1 :etag "\"etag-1\""})
                        s3/list-parts! (fn [& _]
                                         (if (= 1 (swap! calls inc))
                                           []
                                           [{:part-number 1 :etag "etag-1" :size bad-size}]))
                        s3/abort-multipart! (fn [_ _ _ uid] (swap! aborted conj uid))]
            (let [res (client/invoke! client {} (assoc base-op :f :complete-multipart))]
              (is (= :fail (:type res)))
              (is (= :first-part-list-parts (:stage res)))
              (is (= "ExceptionInfo" (nth (:error res) 3)))
              (is (<= (get-in res [:value :first-part-list-parts-start-nanos])
                      (get-in res [:value :first-part-list-parts-end-nanos])))
              (is (= ["uid-bad-size"] @aborted)))))))))

(deftest verify-degraded-empty-list-parts-cli-option-test
  (let [default-parsed (tools-cli/parse-opts [] core/cli-opts)
        flag-parsed (tools-cli/parse-opts ["--verify-degraded-empty-list-parts" "--faults" "none"] core/cli-opts)
        healthy-history (h/history
                         [{:index 0 :time 0 :process 0 :type :invoke :f :complete-multipart
                           :value {:key "mp-0" :expected-sha256 "h"}}
                          {:index 1 :time 1000000 :process 0 :type :ok :f :complete-multipart
                           :coordinator "n1"
                           :value {:key "mp-0" :expected-sha256 "h"
                                   :empty-parts-count 0 :first-part-list-count 1
                                   :empty-list-parts-start-nanos 200000
                                   :empty-list-parts-end-nanos 800000}}
                          {:index 2 :time 2000000 :process 1 :type :invoke :f :final-get :value {:key "mp-0"}}
                          {:index 3 :time 3000000 :process 1 :type :ok :f :final-get
                           :value {:key "mp-0" :found? true :sha256 "h"}}])]
    (is (empty? (:errors default-parsed)))
    (is (false? (get-in default-parsed [:options :verify-degraded-empty-list-parts])))
    (is (empty? (:errors flag-parsed)))
    (is (true? (get-in flag-parsed [:options :verify-degraded-empty-list-parts])))
    (let [w (workloads/multipart-workload (assoc (:options flag-parsed) :nodes ["n1" "n2" "n3" "n4"] :bucket "b"))]
      (is (= :unknown (:valid? (checker/check (:checker w) nil healthy-history {})))))))
