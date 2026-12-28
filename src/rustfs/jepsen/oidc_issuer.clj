(ns rustfs.jepsen.oidc-issuer
  "A per-run OpenID fixture. Only discovery and the current public JWKS are
  exposed over HTTP. The controller changes the phase and issues both test
  tokens in-process."
  (:require [jepsen.db :as db])
  (:import [com.fasterxml.jackson.databind ObjectMapper]
           [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net InetSocketAddress]
           [java.nio.charset StandardCharsets]
           [java.security KeyPair KeyPairGenerator Signature]
           [java.security.interfaces RSAPublicKey]
           [java.time Instant]
           [java.util Base64 UUID]))

(def ^:private mapper (ObjectMapper.))
(def audience "rustfs-jepsen")
(defn- as-json [v] (.writeValueAsBytes mapper v))
(defn- b64 [^bytes b] (.encodeToString (.withoutPadding (Base64/getUrlEncoder)) b))

(defn- uint64url [^java.math.BigInteger n]
  (let [bs (.toByteArray n)]
    (b64 (if (zero? (aget bs 0)) (java.util.Arrays/copyOfRange bs 1 (alength bs)) bs))))

(defn- public-key [^KeyPair key kid]
  (let [^RSAPublicKey pub (.getPublic key)]
    {"kty" "RSA" "use" "sig" "alg" "RS256" "kid" (name kid)
     "n" (uint64url (.getModulus pub)) "e" (uint64url (.getPublicExponent pub))}))

(defn issue [issuer kid]
  (let [now (.getEpochSecond (Instant/now))
        claims {"iss" (:url issuer) "aud" audience "sub" (:subject issuer)
                "preferred_username" (:subject issuer) "iat" now "exp" (+ now 3600)}
        unsigned (str (b64 (as-json {"typ" "JWT" "alg" "RS256" "kid" (name kid)}))
                      "." (b64 (as-json claims)))
        signer (doto (Signature/getInstance "SHA256withRSA")
                 (.initSign (.getPrivate ^KeyPair (get (:pairs issuer) kid)))
                 (.update (.getBytes unsigned StandardCharsets/US_ASCII)))]
    {:token (str unsigned "." (b64 (.sign signer))) :expires-at (Instant/ofEpochSecond (get claims "exp"))}))

(defn start! [advertise-host]
  (let [keys (doto (KeyPairGenerator/getInstance "RSA") (.initialize 2048))
        pairs {:old (.generateKeyPair keys) :new (.generateKeyPair keys)}
        mode (atom :old)
        server (HttpServer/create (InetSocketAddress. 0) 0)
        url (str "http://" advertise-host ":" (.getPort (.getAddress server)))
        discovery {"issuer" url "jwks_uri" (str url "/jwks")
                   "authorization_endpoint" (str url "/authorize") "token_endpoint" (str url "/token")
                   "response_types_supported" ["code"] "subject_types_supported" ["public"]
                   "id_token_signing_alg_values_supported" ["RS256"]}
        public (into {} (for [[kid k] pairs] [kid {"keys" [(public-key k kid)]}]))]
    (.createContext server "/"
      (reify HttpHandler
        (handle [_ exchange]
          (with-open [^HttpExchange response exchange]
            (let [phase @mode
                  path (.getPath (.getRequestURI response))
                  [status doc] (cond (= phase :offline) [503 {}]
                                     (= path "/.well-known/openid-configuration") [200 discovery]
                                     (= path "/jwks") [200 (public phase)]
                                     :else [404 {}])
                  bytes (as-json doc)]
              (.set (.getResponseHeaders response) "Content-Type" "application/json")
              (.sendResponseHeaders response status (alength bytes))
              (with-open [out (.getResponseBody response)] (.write out bytes)))))))
    (.start server)
    {:url url :mode mode :pairs pairs :server server :subject (str "jepsen-" (UUID/randomUUID))}))

(defn db-env [{:keys [url]}]
  {:RUSTFS_OUTBOUND_ALLOW_ORIGINS url
   :RUSTFS_IDENTITY_OPENID_ALLOW_INSECURE_TRANSPORT "true"
   :RUSTFS_IDENTITY_OPENID_ENABLE "on"
   :RUSTFS_IDENTITY_OPENID_CONFIG_URL (str url "/.well-known/openid-configuration")
   :RUSTFS_IDENTITY_OPENID_ISSUER url
   :RUSTFS_IDENTITY_OPENID_CLIENT_ID audience
   :RUSTFS_IDENTITY_OPENID_ROLE_POLICY "readonly"})

(defn stop! [issuer]
  (.stop ^HttpServer (:server issuer) 0))

(defn fixture [state]
  (reify db/DB
    (setup! [_ test node]
      (locking state
        (when-not (:issuer @state)
          (let [issuer (start! (:oidc-advertise-host test "control"))]
            (swap! state assoc :issuer issuer)
            (swap! (:dynamic-env-atom test) merge (db-env issuer))))
        (swap! state update :owners (fnil conj #{}) node)))
    (teardown! [_ test node]
      (locking state
        (let [{:keys [owners issuer]} (swap! state update :owners disj node)]
          (when (and issuer (empty? owners))
            (stop! issuer)
            (swap! (:dynamic-env-atom test) #(apply dissoc % (keys (db-env issuer))))
            (reset! state {})))))))
