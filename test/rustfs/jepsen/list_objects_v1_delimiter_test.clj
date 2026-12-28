(ns rustfs.jepsen.list-objects-v1-delimiter-test
  "Regression test for rustfs/rustfs#10053: ListObjects (V1) with delimiter=/
  and many delete markers inside a common prefix must advance cleanly without
  re-wrapping `[rustfs_cache:...]` NextMarker cursors."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.s3 :as s3])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [java.net InetSocketAddress URLDecoder]
           [java.nio.charset StandardCharsets]
           [java.util Base64 UUID]
           [java.util.concurrent Callable Executors TimeUnit]))

(def ^:private cache-tag-re
  #"\[rustfs_cache:[^\]]*\]")

(def ^:private cache-payload-re
  #"\[rustfs_cache:[^\]]*?payload:([A-Za-z0-9+/=_-]+)")

(defn extract-cache-tags
  "Return all `[rustfs_cache:...]` cursor tags present in `marker`."
  [marker]
  (if (string? marker)
    (vec (re-seq cache-tag-re marker))
    []))

(defn decode-cache-payload
  "Decode a standard or URL-safe Base64 `payload:` segment into UTF-8 text."
  [b64]
  (when (and (string? b64) (not (str/blank? b64)))
    (let [padded (let [rem-len (mod (count b64) 4)]
                   (if (zero? rem-len)
                     b64
                     (str b64 (apply str (repeat (- 4 rem-len) "=")))))]
      (or (try
            (String. (.decode (Base64/getDecoder) padded) StandardCharsets/UTF_8)
            (catch IllegalArgumentException _ nil))
          (try
            (String. (.decode (Base64/getUrlDecoder) padded) StandardCharsets/UTF_8)
            (catch IllegalArgumentException _ nil))))))

(defn nested-cache-tag?
  "True when any `[rustfs_cache:...,payload:...]` segment in `marker` decodes
  to a payload that itself embeds another `[rustfs_cache:` cursor tag."
  [marker]
  (boolean
   (when (string? marker)
     (some (fn [[_ b64]]
             (when-let [decoded (decode-cache-payload b64)]
               (str/includes? decoded "[rustfs_cache:")))
           (re-seq cache-payload-re marker)))))

(defn verify-list-objects-v1-delimiter!
  "Walk paginated ListObjects (V1) responses for `bucket` and reject cursor
  rewrapping, growing marker length, non-terminating loops, or missing common
  prefixes."
  [client bucket & {:keys [prefix delimiter max-keys max-pages max-marker-length
                           expected-common-prefixes expected-keys]
                    :or {prefix "p/"
                         delimiter "/"
                         max-keys 10
                         max-pages 64
                         max-marker-length 2048}}]
  (loop [marker nil
         seen-markers #{}
         prev-cache-marker-len nil
         growing-cache-steps 0
         pages []
         all-keys []
         all-prefixes []]
    (if (>= (count pages) max-pages)
      {:ok? false
       :reason :non-terminating-loop
       :detail (str "Exceeded max-pages (" max-pages ") while IsTruncated remained true")
       :pages pages
       :keys (vec (distinct all-keys))
       :common-prefixes (vec (distinct all-prefixes))}
      (let [page (s3/list-objects-v1! client bucket
                                      :prefix prefix
                                      :delimiter delimiter
                                      :marker marker
                                      :max-keys max-keys)
            pages' (conj pages (assoc page :request-marker marker))
            all-keys' (into all-keys (:keys page))
            all-prefixes' (into all-prefixes (:common-prefixes page))]
        (if (:truncated? page)
          (let [next-marker (:next-marker page)
                cache-tags (extract-cache-tags next-marker)
                has-cache? (boolean (seq cache-tags))
                prev-had-cache? (some? prev-cache-marker-len)
                grew? (and has-cache? prev-had-cache? (> (count next-marker) prev-cache-marker-len))
                growing-steps' (if grew? (inc growing-cache-steps) 0)
                jump-grew? (and has-cache? prev-had-cache?
                                (>= (- (count next-marker) prev-cache-marker-len) 40))]
            (cond
              (str/blank? next-marker)
              {:ok? false
               :reason :missing-next-marker
               :detail "Truncated V1 response omitted NextMarker"
               :pages pages'
               :keys (vec (distinct all-keys'))
               :common-prefixes (vec (distinct all-prefixes'))}

              (or (= next-marker marker) (contains? seen-markers next-marker))
              {:ok? false
               :reason :repeated-next-marker
               :detail (str "ListObjects V1 repeated NextMarker: " next-marker)
               :pages pages'
               :keys (vec (distinct all-keys'))
               :common-prefixes (vec (distinct all-prefixes'))}

              (> (count cache-tags) 1)
              {:ok? false
               :reason :repeated-cache-tag
               :detail (str "NextMarker contains multiple [rustfs_cache:...] tags: " next-marker)
               :pages pages'
               :keys (vec (distinct all-keys'))
               :common-prefixes (vec (distinct all-prefixes'))}

              (nested-cache-tag? next-marker)
              {:ok? false
               :reason :nested-cache-tag
               :detail "NextMarker payload embeds a nested [rustfs_cache:...] cursor"
               :pages pages'
               :keys (vec (distinct all-keys'))
               :common-prefixes (vec (distinct all-prefixes'))}

              (and (string? marker)
                   (str/includes? marker "[rustfs_cache:")
                   (str/includes? next-marker marker))
              {:ok? false
               :reason :rewrapped-cache-marker
               :detail "NextMarker re-wrapped the previous cursor marker"
               :pages pages'
               :keys (vec (distinct all-keys'))
               :common-prefixes (vec (distinct all-prefixes'))}

              (or (> (count next-marker) max-marker-length)
                  jump-grew?
                  (>= growing-steps' 2))
              {:ok? false
               :reason :growing-marker-length
               :detail (str "NextMarker length grew abnormally across pages (len=" (count next-marker) ")")
               :pages pages'
               :keys (vec (distinct all-keys'))
               :common-prefixes (vec (distinct all-prefixes'))}

              :else
              (recur next-marker
                     (conj seen-markers next-marker)
                     (when has-cache? (count next-marker))
                     growing-steps'
                     pages'
                     all-keys'
                     all-prefixes')))
          (let [distinct-keys (vec (distinct all-keys'))
                distinct-prefixes (vec (distinct all-prefixes'))
                missing-prefixes (when expected-common-prefixes
                                   (vec (remove (set distinct-prefixes) expected-common-prefixes)))]
            (cond
              (seq missing-prefixes)
              {:ok? false
               :reason :missing-common-prefixes
               :detail {:expected (vec expected-common-prefixes)
                        :observed distinct-prefixes
                        :missing missing-prefixes}
               :pages pages'
               :keys distinct-keys
               :common-prefixes distinct-prefixes}

              (and expected-common-prefixes
                   (not= (vec expected-common-prefixes) distinct-prefixes))
              {:ok? false
               :reason :unexpected-common-prefixes
               :detail {:expected (vec expected-common-prefixes)
                        :observed distinct-prefixes}
               :pages pages'
               :keys distinct-keys
               :common-prefixes distinct-prefixes}

              (and expected-keys
                   (not= (vec expected-keys) distinct-keys))
              {:ok? false
               :reason :unexpected-keys
               :detail {:expected (vec expected-keys)
                        :observed distinct-keys}
               :pages pages'
               :keys distinct-keys
               :common-prefixes distinct-prefixes}

              :else
              {:ok? true
               :pages pages'
               :keys distinct-keys
               :common-prefixes distinct-prefixes})))))))

(defn- xml-escape
  [s]
  (-> (str s)
      (str/replace "&" "&amp;")
      (str/replace "<" "&lt;")
      (str/replace ">" "&gt;")))

(defn- list-v1-xml
  [{:keys [prefix delimiter max-keys truncated? next-marker keys common-prefixes]
    :or {prefix "p/" delimiter "/" max-keys 10 truncated? false keys [] common-prefixes []}}]
  (str "<ListBucketResult>"
       "<Name>bucket</Name>"
       "<Prefix>" (xml-escape prefix) "</Prefix>"
       "<Delimiter>" (xml-escape delimiter) "</Delimiter>"
       "<MaxKeys>" max-keys "</MaxKeys>"
       "<IsTruncated>" (boolean truncated?) "</IsTruncated>"
       (when next-marker
         (str "<NextMarker>" (xml-escape next-marker) "</NextMarker>"))
       (apply str (map (fn [k] (str "<Contents><Key>" (xml-escape k) "</Key><Size>1</Size></Contents>"))
                       keys))
       (apply str (map (fn [cp] (str "<CommonPrefixes><Prefix>" (xml-escape cp) "</Prefix></CommonPrefixes>"))
                       common-prefixes))
       "</ListBucketResult>"))

(defn- parse-raw-query
  [raw-query]
  (if (str/blank? raw-query)
    {}
    (into {}
          (map (fn [pair]
                 (let [[k v] (str/split pair #"=" 2)]
                   [(URLDecoder/decode (or k "") StandardCharsets/UTF_8)
                    (URLDecoder/decode (or v "") StandardCharsets/UTF_8)])))
          (str/split raw-query #"&"))))

(defn- with-list-v1-server
  [respond! run-test!]
  (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
        requests (atom [])]
    (.createContext server "/"
                    (reify HttpHandler
                      (handle [_ exchange]
                        (with-open [^HttpExchange exchange exchange]
                          (let [uri (.getRequestURI exchange)
                                query (parse-raw-query (.getRawQuery uri))
                                req {:method (.getRequestMethod exchange)
                                     :path (.getPath uri)
                                     :query query}
                                attempt (count (swap! requests conj req))
                                {:keys [status xml]} (respond! req attempt)
                                body (.getBytes ^String xml StandardCharsets/UTF_8)]
                            (.set (.getResponseHeaders exchange) "Content-Type" "application/xml")
                            (.sendResponseHeaders exchange status (alength body))
                            (with-open [out (.getResponseBody exchange)]
                              (.write out body)))))))
    (.start server)
    (try
      (with-open [client (s3/make-client {:endpoint (str "http://127.0.0.1:" (.getPort (.getAddress server)))
                                          :access-key "test-access-key"
                                          :secret-key "test-secret-key"
                                          :timeout-ms 2000})]
        (run-test! client requests))
      (finally
        (.stop server 0)))))

(defn- encode-cache-tag
  [payload-json]
  (let [b64 (.encodeToString (Base64/getEncoder)
                             (.getBytes ^String payload-json StandardCharsets/UTF_8))]
    (str "[rustfs_cache:v2,scan:1,payload:" b64 "]")))

(deftest list-objects-v1-valid-bounded-progression-test
  (testing "accepts plain NextMarker progression to [p/A/ p/C/ p/G/]"
    (with-list-v1-server
      (fn [{:keys [query]} attempt]
        (case attempt
          1 (do (is (nil? (get query "marker")))
                {:status 200
                 :xml (list-v1-xml {:truncated? true
                                    :next-marker "p/A/"
                                    :common-prefixes ["p/A/"]})})
          2 (do (is (= "p/A/" (get query "marker")))
                {:status 200
                 :xml (list-v1-xml {:truncated? true
                                    :next-marker "p/C/"
                                    :common-prefixes ["p/C/"]})})
          3 (do (is (= "p/C/" (get query "marker")))
                {:status 200
                 :xml (list-v1-xml {:truncated? false
                                    :common-prefixes ["p/G/"]})})
          {:status 400 :xml "<Error><Code>InvalidArgument</Code></Error>"}))
      (fn [client requests]
        (let [res (verify-list-objects-v1-delimiter!
                   client "bucket"
                   :prefix "p/"
                   :delimiter "/"
                   :max-keys 10
                   :expected-common-prefixes ["p/A/" "p/C/" "p/G/"]
                   :expected-keys [])]
          (is (:ok? res))
          (is (= ["p/A/" "p/C/" "p/G/"] (:common-prefixes res)))
          (is (= [] (:keys res)))
          (is (= 3 (count @requests)))
          (is (every? #(= {"prefix" "p/" "delimiter" "/" "max-keys" "10"}
                          (select-keys (:query %) ["prefix" "delimiter" "max-keys"]))
                      @requests))))))

  (testing "returns both :keys and :common-prefixes from a single V1 page"
    (with-list-v1-server
      (fn [_ _]
        {:status 200
         :xml (list-v1-xml {:truncated? false
                            :keys ["p/top-file"]
                            :common-prefixes ["p/A/" "p/C/" "p/G/"]})})
      (fn [client _]
        (is (= {:keys ["p/top-file"]
                :common-prefixes ["p/A/" "p/C/" "p/G/"]
                :truncated? false
                :next-marker nil}
               (s3/list-objects-v1! client "bucket" :prefix "p/" :delimiter "/" :max-keys 10))))))

  (testing "accepts a single non-nested rustfs_cache cursor that advances and terminates"
    (let [cursor-1 (str "p/C/" (encode-cache-tag "{\"version\":1,\"after\":\"p/C/dm-0999\",\"pending_prefix\":\"p/C/\",\"fallback\":\"p/A/\"}"))]
      (with-list-v1-server
        (fn [{:keys [query]} attempt]
          (case attempt
            1 {:status 200
               :xml (list-v1-xml {:truncated? true
                                  :next-marker cursor-1
                                  :common-prefixes ["p/A/" "p/C/"]})}
            2 (do (is (= cursor-1 (get query "marker")))
                  {:status 200
                   :xml (list-v1-xml {:truncated? false
                                      :common-prefixes ["p/G/"]})})
            {:status 400 :xml "<Error><Code>InvalidArgument</Code></Error>"}))
        (fn [client _]
          (let [res (verify-list-objects-v1-delimiter!
                     client "bucket"
                     :expected-common-prefixes ["p/A/" "p/C/" "p/G/"]
                     :expected-keys [])]
            (is (:ok? res))
            (is (= ["p/A/" "p/C/" "p/G/"] (:common-prefixes res)))))))))

(deftest list-objects-v1-cursor-rewrap-detection-test
  (testing "rejects repeated [rustfs_cache:...] tags concatenated in NextMarker"
    (let [tag (encode-cache-tag "{\"version\":1,\"after\":\"p/C/dm-0001\",\"fallback\":\"p/A/\"}")
          repeated-marker (str "p/A/" tag tag)]
      (with-list-v1-server
        (fn [_ _]
          {:status 200
           :xml (list-v1-xml {:truncated? true
                              :next-marker repeated-marker
                              :common-prefixes ["p/A/"]})})
        (fn [client requests]
          (let [res (verify-list-objects-v1-delimiter!
                     client "bucket"
                     :expected-common-prefixes ["p/A/" "p/C/" "p/G/"])]
            (is (false? (:ok? res)))
            (is (= :repeated-cache-tag (:reason res)))
            (is (= 1 (count @requests))))))))

  (testing "rejects nested [rustfs_cache:...] tags inside decoded fallback payload"
    (let [inner (str "p/A/" (encode-cache-tag "{\"version\":1,\"after\":\"p/C/dm-0001\",\"pending_prefix\":\"p/C/\",\"fallback\":\"p/A/\"}"))
          outer (str "p/A/" (encode-cache-tag (str "{\"version\":1,\"after\":\"p/C/dm-0001\",\"pending_prefix\":\"p/C/\",\"fallback\":\"" inner "\"}")))]
      (with-list-v1-server
        (fn [_ _]
          {:status 200
           :xml (list-v1-xml {:truncated? true
                              :next-marker outer
                              :common-prefixes ["p/A/"]})})
        (fn [client requests]
          (let [res (verify-list-objects-v1-delimiter!
                     client "bucket"
                     :expected-common-prefixes ["p/A/" "p/C/" "p/G/"])]
            (is (false? (:ok? res)))
            (is (= :nested-cache-tag (:reason res)))
            (is (= 1 (count @requests))))))))

  (testing "rejects NextMarker re-wrapping the previous page's cursor marker"
    (let [m1 (str "p/C/" (encode-cache-tag "{\"version\":1,\"after\":\"p/C/dm-0001\",\"fallback\":\"p/A/\"}"))
          m2 (str "p/C/wrap-" m1)]
      (with-list-v1-server
        (fn [_ attempt]
          {:status 200
           :xml (list-v1-xml {:truncated? true
                              :next-marker (if (= 1 attempt) m1 m2)
                              :common-prefixes ["p/C/"]})})
        (fn [client requests]
          (let [res (verify-list-objects-v1-delimiter!
                     client "bucket"
                     :expected-common-prefixes ["p/A/" "p/C/" "p/G/"])]
            (is (false? (:ok? res)))
            (is (= :rewrapped-cache-marker (:reason res)))
            (is (= 2 (count @requests))))))))

  (testing "rejects growing marker length across truncated pages"
    (with-list-v1-server
      (fn [_ attempt]
        (let [pad (apply str (repeat (* attempt 80) "A"))
              marker (str "p/C/[rustfs_cache:v2,scan:1,payload:" pad "]")]
          {:status 200
           :xml (list-v1-xml {:truncated? true
                              :next-marker marker
                              :common-prefixes ["p/C/"]})}))
      (fn [client requests]
        (let [res (verify-list-objects-v1-delimiter!
                   client "bucket"
                   :expected-common-prefixes ["p/A/" "p/C/" "p/G/"])]
          (is (false? (:ok? res)))
          (is (= :growing-marker-length (:reason res)))
          (is (= 2 (count @requests)))))))

  (testing "rejects non-terminating loops via repeated NextMarker or max-pages bound"
    (with-list-v1-server
      (fn [_ attempt]
        {:status 200
         :xml (list-v1-xml {:truncated? true
                            :next-marker (if (= 1 attempt) "p/A/" "p/A/")
                            :common-prefixes ["p/A/"]})})
      (fn [client _]
        (let [res (verify-list-objects-v1-delimiter!
                   client "bucket"
                   :expected-common-prefixes ["p/A/" "p/C/" "p/G/"])]
          (is (false? (:ok? res)))
          (is (= :repeated-next-marker (:reason res))))))

    (with-list-v1-server
      (fn [_ attempt]
        {:status 200
         :xml (list-v1-xml {:truncated? true
                            :next-marker (format "p/C/dm-%04d" attempt)
                            :common-prefixes ["p/C/"]})})
      (fn [client requests]
        (let [res (verify-list-objects-v1-delimiter!
                   client "bucket"
                   :max-pages 4
                   :expected-common-prefixes ["p/A/" "p/C/" "p/G/"])]
          (is (false? (:ok? res)))
          (is (= :non-terminating-loop (:reason res)))
          (is (= 4 (count @requests)))))))

  (testing "rejects incomplete listing missing expected common prefixes such as p/G/"
    (with-list-v1-server
      (fn [_ attempt]
        (case attempt
          1 {:status 200
             :xml (list-v1-xml {:truncated? true
                                :next-marker "p/A/"
                                :common-prefixes ["p/A/"]})}
          2 {:status 200
             :xml (list-v1-xml {:truncated? false
                                :common-prefixes ["p/C/"]})}
          {:status 400 :xml "<Error><Code>InvalidArgument</Code></Error>"}))
      (fn [client _]
        (let [res (verify-list-objects-v1-delimiter!
                   client "bucket"
                   :expected-common-prefixes ["p/A/" "p/C/" "p/G/"])]
          (is (false? (:ok? res)))
          (is (= :missing-common-prefixes (:reason res))))))))

(defn- delete-all-versions-batched!
  [client bucket]
  (let [{:keys [versions delete-markers]} (s3/list-versions! client bucket)
        entries (concat (map (fn [{:keys [key version-id]}] {:key key :version-id version-id}) versions)
                        (map (fn [{:keys [key version-id]}] {:key key :version-id version-id}) delete-markers))]
    (doseq [chunk (partition-all 1000 entries)]
      (let [{:keys [errors]} (s3/delete-objects! client bucket chunk)]
        (when (seq errors)
          (throw (ex-info "Failed to purge versioned fixture objects" {:bucket bucket :errors errors})))))))

(defn- run-issue-10053-live-scenario
  [endpoint opts]
  (let [bucket (str "jepsen-list-v1-10053-" (UUID/randomUUID))
        client (s3/make-client (assoc opts :endpoint endpoint))
        pool (Executors/newFixedThreadPool 16)
        created? (atom false)
        marker-keys (mapv #(format "p/C/dm-%04d" %) (range 2000))
        live-keys ["p/A/x" "p/C/live1" "p/C/live2" "p/G/y"]]
    (try
      (s3/ensure-bucket! client bucket :versioned? true)
      (reset! created? true)
      (doseq [k live-keys]
        (s3/put-object! client bucket k (str "live-" k)))
      (let [puts (mapv (fn [k]
                         (.submit pool ^Callable
                                  (fn []
                                    (s3/put-object! client bucket k "marker-seed"))))
                       marker-keys)]
        (doseq [f puts]
          (.get f 30 TimeUnit/SECONDS)))
      (doseq [chunk (partition-all 1000 marker-keys)]
        (let [objects (mapv (fn [k] {:key k}) chunk)
              {:keys [deleted errors]} (s3/delete-objects! client bucket objects)]
          (is (empty? errors) (pr-str errors))
          (is (= (count chunk) (count deleted)))
          (is (every? :delete-marker? deleted))))
      (let [res (verify-list-objects-v1-delimiter!
                 client bucket
                 :prefix "p/"
                 :delimiter "/"
                 :max-keys 10
                 :max-pages 64
                 :expected-common-prefixes ["p/A/" "p/C/" "p/G/"]
                 :expected-keys [])]
        (is (:ok? res) (pr-str res))
        (is (= ["p/A/" "p/C/" "p/G/"] (:common-prefixes res)))
        (is (= [] (:keys res))))
      (finally
        (.shutdownNow pool)
        (try
          (when @created?
            (delete-all-versions-batched! client bucket)
            (s3/delete-bucket! client bucket))
          (finally
            (s3/close-client! client)))))))

(deftest list-objects-v1-delimiter-delete-markers-live-test
  (when-let [endpoint (or (some-> (System/getenv "JEPSEN_LIST_V1_ENDPOINT") str/trim not-empty)
                          (some-> (System/getenv "JEPSEN_LIST_V1_ENDPOINTS")
                                  str/trim not-empty (str/split #"," -1) first str/trim not-empty))]
    (let [access-key (System/getenv "AWS_ACCESS_KEY_ID")
          secret-key (System/getenv "AWS_SECRET_ACCESS_KEY")]
      (if (and (not (str/blank? access-key)) (not (str/blank? secret-key)))
        (run-issue-10053-live-scenario endpoint {:access-key access-key
                                                 :secret-key secret-key
                                                 :timeout-ms 15000})
        (is false "Supply endpoint and test credentials")))))
