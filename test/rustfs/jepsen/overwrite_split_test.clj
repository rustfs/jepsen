(ns rustfs.jepsen.overwrite-split-test
  (:require [clojure.test :refer [deftest is testing]]
            [jepsen.client :as client]
            [jepsen.control :as c]
            [rustfs.jepsen.db :as db]
            [rustfs.jepsen.s3 :as s3]
            [rustfs.jepsen.storage-workloads :as storage]
            [rustfs.jepsen.topology :as topo])
  (:import [java.net SocketTimeoutException]
           [software.amazon.awssdk.awscore.exception AwsErrorDetails]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(defn- refusal [status code]
  (-> (S3Exception/builder)
      (.statusCode (int status))
      (.awsErrorDetails (-> (AwsErrorDetails/builder) (.errorCode code) (.build)))
      (.build)))

(defn- run-split
  "Exercise the actual client with a drive mode table and a single scripted sub-W PUT."
  [topology {:keys [nodes fault response] :or {response (refusal 503 "ServiceUnavailable")}}]
  (let [nodes (or nodes (topo/default-nodes topology "n%d"))
        test {:nodes nodes :topology topology}
        slots (vec (for [n nodes d (range 1 (inc (:drives-per-node (topo/topologies topology))))]
                     [n (topo/data-dir d)]))
        original (zipmap slots (cycle ["750" "710" "2750"]))
        modes (atom original)
        node (atom nil)
        denied (atom [])
        puts (atom [])
        cl (storage/->UnversionedOverwriteRecoveryClient :conn :http (first nodes) nil "bkt" (atom {}))]
    (with-redefs [c/on-nodes (fn [t [n] f]
                               (reset! node n)
                               (let [result (f t n)]
                                 (when-not (and (= fault :lost-confirmation) (= :denied result))
                                   {n result})))
                  c/exec (fn [cmd & args]
                           (let [slot [@node (last args)]
                                 mode (@modes slot)]
                             (case cmd
                               :stat mode
                               :chmod
                               (let [new-mode (first args)]
                                 (is (= "root" c/*sudo*))
                                 (swap! modes assoc slot new-mode)
                                 (when (and (= :lost-chmod fault) (= "0000" new-mode) (= slot (second slots)))
                                   (throw (ex-info "lost chmod response" {})))
                                 (when (and (= :bad-restore fault) (= slot (first slots)) (not= "0000" new-mode))
                                   (swap! modes assoc slot "755")))
                               :test
                               (do
                                 (is (= db/daemon-user c/*sudo*))
                                 (if (= :! (first args))
                                   (do
                                     (is (= [:! :-x] (butlast args)))
                                     (when (or (not= "0000" mode) (= :still-accessible fault))
                                       (throw (ex-info "drive still accessible" {})))
                                     (swap! denied conj slot))
                                   (is (and (= :-x (first args)) (not= "0000" mode))))))))
                  s3/deterministic-payload-bytes (fn [seed _] seed)
                  s3/put-object! (fn [_ _ _ seed]
                                   (swap! puts conj {:seed seed :modes @modes :verified @denied})
                                   (if (and (= 2 (count @puts)) (instance? Exception response))
                                     (throw response)
                                     {:sha256 (str seed)}))
                  s3/make-client :endpoint
                  s3/close-client! (constantly nil)
                  s3/get-object! (fn [& _] {:sha256 "513" :bytes (byte-array 1)})
                  storage/serialized-wait-bucket-heal! (constantly {:status 200})]
      (let [op (client/invoke! cl test {:type :invoke :f :ec2-split-slowtail-probe :value {:probe-id 1}})]
        {:op op :v (:value op) :puts @puts :original original :modes @modes :slots slots}))))

(deftest verify-sub-w-boundary-and-restore-original-modes
  (doseq [[topology offline] [[:1x4 2] [:2x2 2] [:4x1 2] [:3x2 3]]]
    (testing (name topology)
      (let [{:keys [op v puts slots original modes]} (run-split topology {})
            targets (vec (take offline slots))
            during (second puts)]
        (is (= :ok (:type op)))
        (is (= offline (:required-offline v) (inc (- (:drives v) (:wq v)))))
        (is (= targets (:target-slots v) (:faulted-slots v) (:verified during)))
        (is (= (merge original (zipmap targets (repeat "0000"))) (:modes during)))
        (is (= (set targets) (set (:restored-slots v))))
        (is (= 3 (count puts)))
        (is (= original modes (:modes (first puts)) (:modes (last puts))))
        (is (= :http-rejected (get-in v [:sub-w-attempt :outcome])))
        (is (= 503 (get-in v [:sub-w-attempt :status])))
        (is (false? (:sub-w-write-acknowledged? v)))
        (is (true? (:converged? v)))
        (is (= (count (distinct (map first slots))) (count (:endpoint-shas v))))))))

(deftest incomplete-drive-faults-cannot-certify-a-refusal
  (doseq [nodes [["n1" "n2"] ["n1" "n1" "n2" "n3"]]]
    (let [{:keys [op puts]} (run-split :4x1 {:nodes nodes})]
      (is (= :invalid-drive-geometry (:error op)))
      (is (empty? puts))))
  (doseq [fault [:lost-chmod :still-accessible :lost-confirmation]]
    (let [{:keys [op v puts original modes]} (run-split :2x2 {:fault fault})]
      (is (= :info (:type op)))
      (is (= :not-attempted (get-in v [:sub-w-attempt :outcome])))
      (is (= 1 (count puts)))
      (is (= original modes)))))

(deftest no-reply-and-unrelated-http-errors-are-not-sub-w-refusals
  (doseq [response [(SocketTimeoutException. "timeout") (refusal 403 "AccessDenied")
                    (refusal 500 "InternalError") (refusal 503 "SlowDown")]]
    (let [{:keys [op v puts original modes]} (run-split :1x4 {:response response})]
      (is (= :info (:type op)))
      (is (= :indeterminate (get-in v [:sub-w-attempt :outcome])))
      (is (not (contains? v :sub-w-write-acknowledged?)))
      (is (= 2 (count puts)))
      (is (= original modes)))))

(deftest restoration-failure-cannot-hide-an-acknowledged-sub-w-write
  (doseq [response [:ack (refusal 503 "XMinioWriteQuorum")]]
    (let [{:keys [op v slots puts modes original]} (run-split :4x1 {:response response :fault :bad-restore})]
      (is (= [(first slots)] (keys (:restore-errors v))))
      (is (= [(second slots)] (:restored-slots v)))
      (is (= (original (second slots)) (modes (second slots))))
      (is (= 2 (count puts)))
      (if (= :ack response)
        (do (is (= :ok (:type op))) (is (true? (:sub-w-write-acknowledged? v))))
        (do (is (= :info (:type op))) (is (= :drive-restore-failed (:error op))))))))

(deftest skewed-generations-do-not-give-v1-a-read-quorum
  (doseq [topology [:3x1 :4x1 :2x2 :1x4 :3x2 :4x2 :4x4]]
    (let [{:keys [drives wq rq] :as geom} (storage/overwrite-split-geometry {:topology topology})
          slots (mapv #(hash-map :index %) (range drives))
          [backed stale] (#'storage/clock-skew-slots slots geom)
          groups (frequencies (map (juxt :live :backup) backed))]
      (is (= (range drives) (map :index (concat backed stale))))
      (is (< 0 (count stale) rq))
      (is (<= wq (count backed)))
      (is (< 0 (groups ["skew" "v2"]) wq))
      (is (< 0 (groups ["v2" "v1"]) wq))
      (when (= :3x2 topology)
        (is (= [2 2 2] [(count stale) (groups ["skew" "v2"]) (groups ["v2" "v1"])]))))))

(deftest lost-replies-do-not-prove-a-quorum-refusal
  (let [observe (fn [e]
                  (with-redefs [s3/get-object! (fn [& _] (throw e))]
                    (#'storage/read-after-split! nil "bucket" "key")))]
    (is (true? (:failed-closed? (observe (refusal 503 "ServiceUnavailable")))))
    (doseq [e [(SocketTimeoutException.) (refusal 404 "NoSuchKey")
               (refusal 403 "AccessDenied") (refusal 503 "Unknown")]]
      (is (thrown? Exception (observe e))))))
