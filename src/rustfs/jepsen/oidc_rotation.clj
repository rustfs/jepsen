(ns rustfs.jepsen.oidc-rotation
  (:require [clojure.string :as str]
            [clojure.xml :as xml]
            [jepsen.checker :as checker]
            [jepsen.client :as client]
            [jepsen.generator :as gen]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.oidc-issuer :as issuer])
  (:import [java.io ByteArrayInputStream]
           [java.net URI URLEncoder]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers HttpResponse$BodyHandlers]
           [java.nio.charset StandardCharsets]
           [java.time Duration Instant]))

(defn- request! [^HttpClient http url form]
  (let [builder (doto (HttpRequest/newBuilder (URI/create url))
                  (.timeout (Duration/ofSeconds 12)))
        req (if form
              (-> builder
                  (.header "Content-Type" "application/x-www-form-urlencoded")
                  (.POST (HttpRequest$BodyPublishers/ofString form)))
              (.GET builder))
        resp (.send http (.build req) (HttpResponse$BodyHandlers/ofString))]
    {:status (.statusCode resp) :body (.body resp)}))

(defn sts-result
  "Only authenticated identity and status enter history. Discard credential
  contents immediately. Unexpected XML and generic HTTP errors stay distinct
  from the STS decision for a retired identity."
  [{:keys [status body]} subject]
  (try
    (let [root (xml/parse (ByteArrayInputStream. (.getBytes ^String body StandardCharsets/UTF_8)))
          child (fn [elem tag] (first (filter #(and (map? %) (= tag (:tag %))) (:content elem))))
          value (fn [elem tag] (some-> (child elem tag) :content first))
          result (child root :AssumeRoleWithWebIdentityResult)
          creds (child result :Credentials)
          error (if (= :Error (:tag root)) root (child root :Error))]
      (cond
        (and (= 200 status) (= :AssumeRoleWithWebIdentityResponse (:tag root))
             (= subject (value result :SubjectFromWebIdentityToken))
             (every? #(not (str/blank? (value creds %))) [:AccessKeyId :SecretAccessKey :SessionToken])
             (.isAfter (Instant/parse (value creds :Expiration)) (Instant/now))) :accepted
        (and (#{400 401 403} status)
             (#{"AccessDenied" "InvalidIdentityToken"} (value error :Code))) :denied
        :else :unexpected))
    (catch Exception _ :unexpected)))

(defn- assume! [http test node token subject]
  (let [form (str "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&DurationSeconds=900&WebIdentityToken="
                  (URLEncoder/encode ^String token StandardCharsets/UTF_8))]
    (sts-result (request! http (str "http://" node ":" (:s3-port test) "/") form) subject)))

(defn- phase-key [http provider mode]
  (reset! (:mode provider) mode)
  (let [resp (request! http (str (:url provider) "/jwks") nil)
        kids (mapv #(get % "kid") (get (admin/response-json resp) "keys"))]
    (cond (and (= mode :offline) (= 503 (:status resp))) :offline
          (and (= 200 (:status resp)) (= [(name mode)] kids)) mode
          :else :unexpected)))

(defn plan [nodes]
  (let [auth (fn [phase node key decision]
               {:phase phase :node node :key key :expect decision})
        control (fn [mode] {:phase :provider :mode mode :expect mode})]
    (vec (concat (map #(auth :prime % :old :accepted) nodes)
                 [(control :new) (auth :leader (first nodes) :new :accepted) (control :offline)]
                 (map-indexed #(auth :outage %2 (if (zero? %1) :new :old) :accepted) nodes)
                 [(control :new)]
                 (mapcat #(vector (auth :recover % :new :accepted)
                                  (auth :retired % :old :denied)) nodes)))))

(defn history-result [nodes history & [require-recovery?]]
  (let [before-checks (take-while #(not= :oidc-check (:f %)) history)
        healed? (boolean (some #(and (= :nemesis (:process %)) (= :info (:type %))
                                     (= :wait-cluster-ready (:f %)) (= :all-nodes-ready (:value %))
                                     (nil? (:exception %))) before-checks))
        ops (filter #(and (= :oidc-check (:f %)) (not= :invoke (:type %))) history)
        expected (plan nodes)
        observed (mapv #(assoc (dissoc (:value %) :result) :expect (get-in % [:value :result])) ops)]
    {:valid? (and (or (not require-recovery?) healed?) (<= 2 (count (distinct nodes))) (= (count nodes) (count (distinct nodes)))
                  (every? #(= :ok (:type %)) ops) (= expected observed))
     :cluster-readiness-observed? healed? :expected expected :observed observed}))

(defn- observe! [http test state {:keys [phase key node mode]}]
  (let [{:keys [issuer tokens]} @state]
    (if mode
      (phase-key http issuer mode)
      (let [{:keys [token expires-at]} (if (= phase :traffic) (issuer/issue issuer key) (get tokens key))
            ;; Successful metadata refreshes can be reused briefly. Only retry
            ;; an authentication denial while learning a newly published key.
            learn? (#{:leader :recover} phase)
            deadline (+ (System/nanoTime) (* 90 1000000000))]
        (loop []
          (let [result (assume! http test node token (:subject issuer))]
            (cond
              (not (.isBefore (Instant/now) expires-at)) :expired-fixture-token
              (and learn? (= :denied result) (< (System/nanoTime) deadline))
              (do (Thread/sleep 1000) (recur))
              :else result)))))))

(defrecord RotationClient [state http]
  client/Client
  (open! [this _ _] (assoc this :http (admin/make-http-client 5000)))
  (setup! [this _] this)
  (invoke! [_ test op]
    (try
      (let [value (:value op)
            ;; Mint once, after healing, so every node sees the same two valid
            ;; identities throughout the bounded verification window.
            _ (locking state
                (when (and (= :oidc-check (:f op)) (nil? (:tokens @state)))
                  (swap! state assoc :tokens
                         (into {} (for [kid [:old :new]] [kid (issuer/issue (:issuer @state) kid)])))))
            result (observe! http test state value)]
        (assoc op :type :ok :value (assoc value :result result)))
      (catch Exception e
        (assoc op :type :fail :error (.getSimpleName (class e))))))
  (teardown! [this _] this)
  (close! [_ _] (admin/close-http-client! http)))

(defn workload [opts]
  (let [state (atom {})
        nodes (:nodes opts)
        check-op (fn [step] {:type :invoke :f :oidc-check :value (dissoc step :expect)})]
    {:db-fixture (issuer/fixture state)
     :client (->RotationClient state nil)
     :generator (gen/repeat (gen/mix (mapv (fn [node] {:type :invoke :f :oidc-traffic
                                           :value {:phase :traffic :node node :key :old}}) nodes)))
     :final-generator (apply gen/phases (map check-op (plan nodes)))
     :checker (reify checker/Checker
                (check [_ test history _] (history-result nodes history (seq (:faults test)))))}))
