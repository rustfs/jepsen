(ns rustfs.jepsen.api-compat-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.history :as h]
            [rustfs.jepsen.api-compat :as api]
            [rustfs.jepsen.core :as core]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.s3-wire-test :as wire])
  (:import [com.sun.net.httpserver HttpExchange]))

(defn- respond [^HttpExchange ex {:keys [method headers query body]} _]
  (let [path (.getPath (.getRequestURI ex))
        header #(first (get headers %))
        send! (fn [status xml] (#'wire/xml-response! ex status xml))
        set-header! (fn [k v] (.set (.getResponseHeaders ex) k v))
        tag (if (or (str/ends-with? path "/source") (str/ends-with? path "/part")
                    (str/ends-with? path "/quoted") (str/ends-with? path "/bare"))
              "\"2f4c3c1992f3016909827d43b8267ae4\"" "\"a3590bfe3dfe013f26f8db84263722ed\"")]
    (cond
      (= method "HEAD") (.sendResponseHeaders ex (if (str/includes? path "-invalid-east") 404 200) -1)
      (str/includes? body "<LocationConstraint>us-east-1</LocationConstraint>")
      (send! 400 "<Error><Code>InvalidLocationConstraint</Code></Error>")
      (or (= "deadbeef" (header "if-match")) (= "deadbeef" (header "x-amz-copy-source-if-match")))
      (send! 412 "<Error><Code>PreconditionFailed</Code></Error>")
      (header "if-none-match") (.sendResponseHeaders ex 304 -1)
      (and (= method "POST") (str/includes? (str query) "uploads"))
      (send! 200 "<InitiateMultipartUploadResult><UploadId>uid</UploadId></InitiateMultipartUploadResult>")
      (= method "POST")
      (send! 200 "<CompleteMultipartUploadResult><ETag>\"2f4c3c1992f3016909827d43b8267ae4\"</ETag></CompleteMultipartUploadResult>")
      (and (= method "PUT") (str/includes? (str query) "partNumber"))
      (send! 200 "<CopyPartResult><ETag>\"2f4c3c1992f3016909827d43b8267ae4\"</ETag></CopyPartResult>")
      (header "x-amz-copy-source")
      (send! 200 "<CopyObjectResult><ETag>\"2f4c3c1992f3016909827d43b8267ae4\"</ETag></CopyObjectResult>")
      (= method "PUT") (do (set-header! "ETag" tag) (.sendResponseHeaders ex 200 -1))
      (str/ends-with? path "/rejected") (send! 404 "<Error><Code>NoSuchKey</Code></Error>")
      (= "bytes=0-3" (header "range"))
      (do (set-header! "Content-Range" "bytes 0-3/10") (send! 206 "copy"))
      :else
      (let [dest? (or (str/ends-with? path "/quoted") (str/ends-with? path "/bare"))
            copy? (or dest? (str/ends-with? path "/source") (str/ends-with? path "/part"))]
        (set-header! "ETag" tag)
        (set-header! "x-amz-meta-color" (if dest? "green" "blue"))
        (send! 200 (if copy? "copy-bytes" "inline-meta"))))))

(defn- simulate [kind]
  (#'wire/with-s3-server
   respond
   (fn [sdk requests]
     (let [nodes ["n1" "n2" "n3" "n4"]
           test (core/rustfs-test {:topology :4x1 :pools 1 :nodes nodes :bucket "test-bucket"
                                   :workload kind :concurrency 4 :rate 4 :time-limit 3
                                   :faults #{:kill} :nemesis-interval 1})
           clients (with-redefs [s3/make-client (constantly sdk)]
                     (mapv #(client/open! (:client test) test %) nodes))
           complete (fn [ctx op]
                      (let [t (gen/process->thread ctx (:process op))]
                        (update (if (integer? t)
                                  (client/invoke! (clients (mod t 4)) test op)
                                  (assoc op :value (case (:f op)
                                                     :kill {"n4" :killed} :start {"n4" :started}
                                                     :wait-cluster-ready :all-nodes-ready)))
                                :time + 10000000)))
           ops (gt/simulate test (gen/context test) (:generator test) complete)]
       [test ops @requests]))))

(defn- audit [test ops]
  (checker/check (api/api-checker (:workload test)) test
                 (h/history (map-indexed #(assoc %2 :index %1) ops)) {}))

(defn- change [phase f ops]
  (map #(if (and (= phase (:phase %)) (= :ok (:type %))
                 (or (= :seed phase) (= "n2" (:node %))))
          (f %) %) ops))

(deftest api-compatibility-across-nodes
  (doseq [kind [:conditional-get :copy-object :create-bucket-compat]]
    (let [[test ops requests] (simulate kind)
          result (audit test ops)
          headers (fn [k] (set (keep #(first (get-in % [:headers k])) requests)))
          mutate (fn [phase f] (:valid? (audit test (change phase f ops))))]
      (is (true? (:valid? result)) [kind result (take 2 ops)])
      (is (= :unknown (:valid? (audit test (remove #(= :wait-cluster-ready (:f %)) ops)))))
      (testing "a readiness completion after final invocations cannot certify those reads"
        (let [ready? #(= :all-nodes-ready (:value %))
              premature (concat (remove ready? ops) (filter ready? ops))]
          (is (= :unknown (:valid? (audit test premature))))))
      (doseq [phase [:baseline :final]]
        (is (= 4 (count (filter #(= phase (:phase %)) (gt/invocations ops)))))
        (is (= :unknown (mutate phase #(assoc % :node "n1"))))
        (is (= :unknown (mutate phase #(assoc % :node "unknown"))))
        (is (= :unknown (mutate phase #(assoc % :type :info))))
        (is (= :unknown (mutate phase #(assoc % :value {})))))
      (case kind
        :conditional-get
        (testing "both quoted and unquoted conditional headers reach the server"
          (is (= #{"a3590bfe3dfe013f26f8db84263722ed" "\"a3590bfe3dfe013f26f8db84263722ed\"" "deadbeef"} (headers "if-match")))
          (is (= #{"a3590bfe3dfe013f26f8db84263722ed" "\"a3590bfe3dfe013f26f8db84263722ed\""} (headers "if-none-match")))
          (is (= #{"blue"} (headers "x-amz-meta-color")))
          (doseq [[k field value] [[:unquoted :metadata {}] [:quoted :sha256 "stale"]
                                  [:unquoted-none :status 200] [:quoted-none :status 200]
                                  [:conflict :status 409]]]
            (is (false? (mutate :final #(assoc-in % [:value k field] value))))))

        :copy-object
        (testing "copy-source-if-match follows #1458, the denied destination must stay absent"
          (is (= #{"2f4c3c1992f3016909827d43b8267ae4" "\"2f4c3c1992f3016909827d43b8267ae4\"" "deadbeef"} (headers "x-amz-copy-source-if-match")))
          (is (= #{"REPLACE"} (headers "x-amz-metadata-directive")))
          (is (= #{"blue" "green"} (headers "x-amz-meta-color")))
          (is (some #(str/includes? (str (:query %)) "partNumber=1") requests))
          (is (false? (mutate :seed #(assoc-in % [:value :conflict :status] 409))))
          (is (false? (mutate :seed #(assoc-in % [:value :unquoted] {:status 400}))))
          (doseq [[k field value] [[:unquoted :metadata {}] [:quoted :sha256 "old"]
                                  [:conflict :status 200] [:part :sha256 "partial"]
                                  [:range :status 200]]]
            (is (false? (mutate :final #(assoc-in % [:value k field] value))))))

        :create-bucket-compat
        (testing "fresh SDK creates require separate successes and durable visibility"
          (is (= 4 (count (filter #(= "PUT" (:method %)) requests))))
          (is (= "us-east-1,us-west-2" (get-in test [:workload-db-env :RUSTFS_REGION])))
          (is (some #(str/includes? (:body %) "<LocationConstraint>us-west-2</LocationConstraint>") requests))
          (is (some #(str/includes? (:body %) "<LocationConstraint>us-east-1</LocationConstraint>") requests))
          (is (= #{"private"} (headers "x-amz-acl")))
          (is (= #{"BucketOwnerEnforced"} (headers "x-amz-object-ownership")))
          (is (true? (mutate :seed #(assoc-in % [:value :plain] {:status 201 :location "/bucket"}))))
          (doseq [status [201 409 501]]
            (is (false? (mutate :seed #(assoc-in % [:value :plain :status] status)))))
          (is (= :unknown (mutate :seed #(update % :value dissoc :location))))
          (is (false? (mutate :seed #(assoc-in % [:value :location] {:status 400 :code "InvalidLocationConstraint"}))))
          (is (false? (mutate :seed #(assoc-in % [:value :invalid-east :status] 501))))
          (is (false? (mutate :seed #(assoc-in % [:value :invalid-east :code] "InvalidArgument"))))
          (is (false? (mutate :final #(assoc-in % [:value :invalid-east :exists?] true))))
          (is (false? (mutate :final #(assoc-in % [:value :ownership :exists?] false)))))))))
