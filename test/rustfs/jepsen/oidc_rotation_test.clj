(ns rustfs.jepsen.oidc-rotation-test
  (:require [clojure.test :refer :all]
            [jepsen.db :as db]
            [jepsen.client :as client]
            [rustfs.jepsen.admin :as admin]
            [rustfs.jepsen.oidc-issuer :as issuer]
            [rustfs.jepsen.oidc-rotation :as rotation])
  (:import [java.time Instant]))

(deftest requires-the-complete-ordered-per-endpoint-history
  (let [nodes ["n1" "n2" "n3"]
        good (mapv #(hash-map :f :oidc-check :type :ok
                              :value (assoc (dissoc % :expect) :result (:expect %))) (rotation/plan nodes))
        valid? #(:valid? (rotation/history-result nodes %))]
    (is (valid? good))
    (let [ready {:process :nemesis :type :info :f :wait-cluster-ready :value :all-nodes-ready}]
      (is (not (:valid? (rotation/history-result nodes good true))))
      (is (not (:valid? (rotation/history-result nodes (conj good ready) true))))
      (is (:valid? (rotation/history-result nodes (cons ready good) true))))
    (is (not (valid? [])))
    (is (not (valid? (pop good))))
    (is (not (valid? (assoc-in good [0 :value :node] "n2"))))
    (is (not (valid? (assoc-in good [4 :type] :fail))))
    (is (not (valid? (assoc-in good [(dec (count good)) :value :result] :accepted))))
    (is (not (:valid? (rotation/history-result ["n1"] []))))))

(deftest sts-outcomes-require-complete-credentials-or-an-explicit-denial
  (let [success (str "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult>"
                     "<Credentials><AccessKeyId>access</AccessKeyId><SecretAccessKey>secret</SecretAccessKey>"
                     "<SessionToken>session</SessionToken><Expiration>" (.plusSeconds (Instant/now) 900)
                     "</Expiration></Credentials><SubjectFromWebIdentityToken>user</SubjectFromWebIdentityToken>"
                     "</AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>")
        body "<Error><Code>AccessDenied</Code></Error>"]
    (is (= :accepted (rotation/sts-result {:status 200 :body success} "user")))
    (is (= :unexpected (rotation/sts-result {:status 200 :body success} "other")))
    (is (= :unexpected (rotation/sts-result {:status 200 :body "<ok/>"} "user")))
    (is (= :denied (rotation/sts-result {:status 403 :body body} "user")))
    (is (= :unexpected (rotation/sts-result {:status 503 :body body} "user")))
    (is (= :unexpected (rotation/sts-result {:status 403 :body "<Error><Code>Other</Code></Error>"} "user")))))

(deftest nodes-share-one-test-issuer-and-release-it-on-final-teardown
  (let [state (atom {})
        fixture (issuer/fixture state)
        env (atom {})
        test {:oidc-advertise-host "127.0.0.1" :dynamic-env-atom env}]
    (try
      (db/teardown! fixture test "n1") ; Jepsen's initial cleanup
      (db/setup! fixture test "n1")
      (let [initial (:issuer @state)
            jwks #(get (admin/response-json {:status 200 :body (slurp (str (:url initial) "/jwks"))}) "keys")]
        (db/setup! fixture test "n2")
        (is (identical? initial (:issuer @state)))
        (is (= (:url initial) (:RUSTFS_IDENTITY_OPENID_ISSUER @env)))
        (is (= ["old"] (mapv #(get % "kid") (jwks))))
        (reset! (:mode initial) :offline)
        (is (thrown? java.io.IOException (slurp (str (:url initial) "/jwks"))))
        (reset! (:mode initial) :new)
        (is (= ["new"] (mapv #(get % "kid") (jwks))))
        (db/teardown! fixture test "n1")
        (is (some? (:issuer @state))))
      (finally (db/teardown! fixture test "n1") (db/teardown! fixture test "n2")))
    (is (empty? @env))
    (is (nil? (:issuer @state)))))

(deftest expired-token-cannot-prove-retirement
  (let [state (atom {:issuer {:subject "user"}
                     :tokens {:old {:token "fixture" :expires-at Instant/EPOCH}}})
        op {:type :invoke :f :oidc-check :value {:phase :retired :node "n1" :key :old}}
        observed (with-redefs-fn {#'rotation/assume! (constantly :denied)}
                   #(client/invoke! (rotation/->RotationClient state nil) {} op))]
    (is (= :expired-fixture-token (get-in observed [:value :result])))))
