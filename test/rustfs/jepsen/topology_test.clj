(ns rustfs.jepsen.topology-test
  (:require [clojure.test :refer [deftest is testing]]
            [rustfs.jepsen.db :as rdb]
            [rustfs.jepsen.topology :as topo]))

(deftest official-quorum-math-test
  (testing "4x4 topology matches RustFS 16-drive EC:4 quorums"
    (let [s (:4x4 topo/topologies)]
      (is (= 4 (:nodes s)))
      (is (= 4 (:drives-per-node s)))
      (is (= 16 (:drives s)))
      (is (= 1 (:set-count s)))
      (is (= 16 (:set-size s)))
      (is (= 4 (:parity s)))
      (is (= 12 (:read-quorum s)))
      (is (= 12 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s)))))

  (testing "4x8 multi-set topology matches RustFS 32-drive 2x16 EC:4 quorums"
    (let [s (:4x8 topo/topologies)]
      (is (= 4 (:nodes s)))
      (is (= 8 (:drives-per-node s)))
      (is (= 32 (:drives s)))
      (is (= 2 (:set-count s)))
      (is (= 16 (:set-size s)))
      (is (= 4 (:parity s)))
      (is (= 12 (:read-quorum s)))
      (is (= 12 (:write-quorum s)))
      (is (= 1 (:max-tolerable-node-faults s)))
      (is (true? (:survives-one-node-loss? s)))))

  (testing "3x2 topology matches RustFS 6-drive EC:3 quorums (W=4 prevents split-brain)"
    (let [s (:3x2 topo/topologies)]
      (is (= 3 (:nodes s)))
      (is (= 2 (:drives-per-node s)))
      (is (= 6 (:drives s)))
      (is (= 3 (:parity s)))
      (is (= 3 (:read-quorum s)))
      (is (= 4 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s)))))

  (testing "4x2 topology matches RustFS 8-drive EC:4 quorums (W=5 prevents 2-2 split-brain)"
    (let [s (:4x2 topo/topologies)]
      (is (= 8 (:drives s)))
      (is (= 4 (:parity s)))
      (is (= 4 (:read-quorum s)))
      (is (= 5 (:write-quorum s)))))

  (testing "3x1 topology matches RustFS 3-drive EC:1 quorums (data=2, R=2, W=2)"
    (let [s (:3x1 topo/topologies)]
      (is (= 3 (:nodes s)))
      (is (= 1 (:drives-per-node s)))
      (is (= 3 (:drives s)))
      (is (= 1 (:parity s)))
      (is (= 2 (:data-shards s)))
      (is (= 2 (:read-quorum s)))
      (is (= 2 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s)))))

  (testing "4x1 topology matches RustFS 4-drive EC:2 quorums (data=2, R=2, W=3)"
    (let [s (:4x1 topo/topologies)]
      (is (= 4 (:nodes s)))
      (is (= 1 (:drives-per-node s)))
      (is (= 4 (:drives s)))
      (is (= 2 (:parity s)))
      (is (= 2 (:data-shards s)))
      (is (= 2 (:read-quorum s)))
      (is (= 3 (:write-quorum s)))
      (is (true? (:survives-one-node-loss? s))))))

(deftest volumes-ellipsis-expansion-test
  (is (= "http://n1:9000/var/lib/rustfs/data{1...1}"
         (topo/volumes-arg ["n1"] :1x1 9000)))
  (is (= "http://n1:9000/var/lib/rustfs/data{1...1} http://n2:9000/var/lib/rustfs/data{1...1}"
         (topo/volumes-arg ["n1" "n2"] :1x1 9000 2)))
  (is (= "http://n{1...4}:9000/var/lib/rustfs/data{1...4}"
         (topo/volumes-arg ["n1" "n2" "n3" "n4"] :4x4 9000)))
  (is (= "http://n{1...4}:9000/var/lib/rustfs/data{1...8}"
         (topo/volumes-arg ["n1" "n2" "n3" "n4"] :4x8 9000)))
  (is (= ["n1" "n2" "n3"]
         (topo/resolve-node-count topo/default-jepsen-nodes 3 "n%d")))
  (is (= "http://n{1...3}.jepsen.local:9000/var/lib/rustfs/data{1...2}"
         (topo/volumes-arg ["n1.jepsen.local" "n2.jepsen.local" "n3.jepsen.local"] :3x2 9000)))
  (is (= "http://n{1...3}:9000/var/lib/rustfs/data1"
         (topo/volumes-arg ["n1" "n2" "n3"] :3x1 9000)))
  (is (= "http://n{1...4}:9000/var/lib/rustfs/data1"
         (topo/volumes-arg ["n1" "n2" "n3" "n4"] :4x1 9000)))
  (is (= ["n1" "n2" "n3"]
         (topo/resolve-nodes topo/default-jepsen-nodes :3x1 "n%d")))
  (is (= ["n1" "n2" "n3" "n4"]
         (topo/resolve-nodes topo/default-jepsen-nodes :4x1 "n%d")))
  (is (= ["n1" "n2" "n3"]
         (topo/resolve-nodes topo/default-jepsen-nodes :3x2 "n%d")))
  (is (thrown? clojure.lang.ExceptionInfo
               (topo/volumes-arg ["n1" "n2" "n4" "n5"] :4x4 9000))))

(deftest same-device-bypass-test
  (testing "one shared device matches the Docker data-directory layout"
    (is (true? (rdb/should-bypass-disk-check? ["2049" "2049" "2049" "2049"]))))
  (testing "distinct devices keep RustFS physical-disk independence check"
    (is (false? (rdb/should-bypass-disk-check? ["2049" "2050"])))
    (is (false? (rdb/should-bypass-disk-check? ["2049"])))
    (is (false? (rdb/should-bypass-disk-check? [])))))

(deftest non-inline-object-threshold-matches-ecstore-storageclass-test
  ;; Matches crates/ecstore/src/config/storageclass.rs:
  ;; unversioned = 128 KiB/shard * data_shards; versioned = 16 KiB/shard * data_shards.
  (is (> (topo/non-inline-object-bytes :4x4 false) (* 12 128 1024)))
  (is (> (topo/non-inline-object-bytes :4x4 true) (* 12 16 1024)))
  (is (> (topo/non-inline-object-bytes :3x2 false) (* 3 128 1024)))
  (is (> (topo/non-inline-object-bytes :3x2 true) (* 3 16 1024)))
  (is (> (topo/non-inline-object-bytes :4x2 false) (* 4 128 1024)))
  (is (> (topo/non-inline-object-bytes :4x2 true) (* 4 16 1024)))
  (is (> (topo/non-inline-object-bytes :3x1 false) (* 2 128 1024)))
  (is (> (topo/non-inline-object-bytes :3x1 true) (* 2 16 1024)))
  (is (> (topo/non-inline-object-bytes :4x1 false) (* 2 128 1024)))
  (is (> (topo/non-inline-object-bytes :4x1 true) (* 2 16 1024)))
  (is (> (topo/non-inline-object-bytes :dual-3x2 false) (* 3 128 1024)))
  (is (> (topo/non-inline-object-bytes :dual-3x2 true) (* 3 16 1024))))

(deftest dual-3x2-topology-test
  (let [s (:dual-3x2 topo/topologies)
        nodes (topo/resolve-nodes topo/default-jepsen-nodes :dual-3x2 "n%d")]
    (is (true? (topo/dual-site? :dual-3x2)))
    (is (false? (topo/dual-site? :3x2)))
    (is (= 6 (:nodes s)))
    (is (= 3 (:nodes-per-site s)))
    (is (= 2 (:drives-per-node s)))
    (is (= 3 (:parity s)))
    (is (= 3 (:read-quorum s)))
    (is (= 4 (:write-quorum s)))
    (is (= ["a1" "a2" "a3" "b1" "b2" "b3"] nodes))
    (is (= ["a1" "a2" "a3"] (topo/site-a-nodes nodes)))
    (is (= ["b1" "b2" "b3"] (topo/site-b-nodes nodes)))
    (is (= :site-a (topo/node-site "a1")))
    (is (= :site-b (topo/node-site "b2")))
    (is (= "http://a{1...3}:9000/var/lib/rustfs/data{1...2}"
           (topo/site-volumes-arg nodes :dual-3x2 9000 "a1")))
    (is (= "http://b{1...3}:9000/var/lib/rustfs/data{1...2}"
           (topo/site-volumes-arg nodes :dual-3x2 9000 "b1")))))

(deftest heterogeneous-three-pool-expansion-geometry-test
  (testing "8x8 (4x16) and 12x4 (3x16) topologies match RustFS EC:4 W=16 quorum math (Bug #16)"
    (let [s8 (:8x8 topo/topologies)
          s12 (:12x4 topo/topologies)]
      (is (= 8 (:nodes s8)))
      (is (= 8 (:drives-per-node s8)))
      (is (= 64 (:drives s8)))
      (is (= 4 (:set-count s8)))
      (is (= 16 (:set-size s8)))
      (is (= 4 (:parity s8)))
      (is (= 12 (:read-quorum s8)))
      (is (= 12 (:write-quorum s8)))
      (is (= 2 (:max-tolerable-node-faults s8)))
      (is (true? (:survives-one-node-loss? s8)))

      (is (= 12 (:nodes s12)))
      (is (= 4 (:drives-per-node s12)))
      (is (= 48 (:drives s12)))
      (is (= 3 (:set-count s12)))
      (is (= 16 (:set-size s12)))
      (is (= 4 (:parity s12)))
      (is (= 12 (:read-quorum s12)))
      (is (= 12 (:write-quorum s12)))
      ;; Worst-case 12x4 node holds ceil(16/12) = 2 shards in a 16-drive set,
      ;; so 4 parity shards tolerate 2 full node losses while preserving W=12.
      (is (= 2 (:max-tolerable-node-faults s12)))
      (is (true? (:survives-one-node-loss? s12)))))

  (testing "Heterogeneous 3-pool expansion 4x4 (1x16) -> +8x8 (4x16) -> +12x4 (3x16) matches [(1,16,4), (4,16,4), (3,16,4)]"
    (let [pools [:4x4 :8x8 :12x4]
          nodes (mapv #(str "n" %) (range 1 25))
          drives (topo/heterogeneous-node-drives nodes pools)]
      (is (= [[1 16 4]] (topo/heterogeneous-geometry-tuples [:4x4])))
      (is (= [[1 16 4] [4 16 4]] (topo/heterogeneous-geometry-tuples [:4x4 :8x8])))
      (is (= [[1 16 4] [4 16 4] [3 16 4]] (topo/heterogeneous-geometry-tuples pools)))
      (is (true? (topo/uniform-pool-geometry? pools)))
      (is (false? (topo/uniform-pool-geometry? [:4x4 :2x4])))
      (is (false? (topo/uniform-pool-geometry? [:1x1 :1x4])))
      (is (= (str "http://n{1...4}:9000/var/lib/rustfs/data{1...4} "
                  "http://n{5...12}:9000/var/lib/rustfs/data{1...8} "
                  "http://n{13...24}:9000/var/lib/rustfs/data{1...4}")
             (topo/heterogeneous-volumes-arg nodes pools 9000)))
      (is (= 24 (count drives)))
      (is (every? #(= 4 (get drives (str "n" %))) (range 1 5)))
      (is (every? #(= 8 (get drives (str "n" %))) (range 5 13)))
      (is (every? #(= 4 (get drives (str "n" %))) (range 13 25)))
      (is (thrown? clojure.lang.ExceptionInfo
                   (topo/heterogeneous-volumes-arg (subvec nodes 0 20) pools 9000))))))

(deftest large-scale-128node-topologies-and-ellipsis-test
  (testing "16x4, 32x2, 32x4, 64x2, 64x4, 128x2, and 128x4 match RustFS 16-drive EC:4 quorums"
    (doseq [[kw nodes drives-per sets] [[:16x4 16 4 4]
                                        [:32x2 32 2 4]
                                        [:32x4 32 4 8]
                                        [:64x2 64 2 8]
                                        [:64x4 64 4 16]
                                        [:128x2 128 2 16]
                                        [:128x4 128 4 32]]]
      (let [s (get topo/topologies kw)]
        (is (some? s) (str "Missing topology " kw))
        (is (= nodes (:nodes s)))
        (is (= drives-per (:drives-per-node s)))
        (is (= (* nodes drives-per) (:drives s)))
        (is (= sets (:set-count s)))
        (is (= 16 (:set-size s)))
        (is (= 4 (:parity s)))
        (is (= 12 (:read-quorum s)))
        (is (= 12 (:write-quorum s)))
        (is (= (inc (quot nodes 2)) (:lock-quorum s)))
        (is (= 4 (:max-tolerable-node-faults s)))
        (is (true? (:survives-one-node-loss? s))))))

  (testing "zero-padded n001..n128 and unpadded n1..n128 RUSTFS_VOLUMES formatting and parsing"
    (let [padded-32 (topo/default-nodes :32x2 "n%03d")
          padded-128 (topo/default-nodes :128x4 "n%03d")
          unpadded-128 (topo/default-nodes :128x4 "n%d")
          vol-32 (topo/volumes-arg padded-32 :32x2 9000)
          vol-128-padded (topo/volumes-arg padded-128 :128x4 9000)
          vol-128-unpadded (topo/volumes-arg unpadded-128 :128x4 9000)
          vol-128x2-padded (topo/volumes-arg padded-128 :128x2 9000)]
      (is (= "n001" (first padded-128)))
      (is (= "n128" (last padded-128)))
      (is (= "http://n{001...032}:9000/var/lib/rustfs/data{1...2}" vol-32))
      (is (= "http://n{001...128}:9000/var/lib/rustfs/data{1...4}" vol-128-padded))
      (is (= "http://n{1...128}:9000/var/lib/rustfs/data{1...4}" vol-128-unpadded))
      (is (= "http://n{001...128}:9000/var/lib/rustfs/data{1...2}" vol-128x2-padded))
      (let [parsed-padded (first (topo/parse-volumes-arg vol-128-padded))
            parsed-unpadded (first (topo/parse-volumes-arg vol-128-unpadded))]
        (is (= padded-128 (:hosts parsed-padded)))
        (is (= unpadded-128 (:hosts parsed-unpadded)))
        (is (= 512 (count (:urls parsed-padded)))))))

  (testing "heterogeneous 32x2 + 32x2 + 64x2 (128 nodes, 256 drives, 16 sets x 16) spec and volumes"
    (let [agg (topo/heterogeneous-multi-pool-spec "32x2 + 32x2 + 64x2")
          nodes-128 (topo/resolve-nodes topo/default-jepsen-nodes :128x2 "n%03d")
          vols (topo/heterogeneous-volumes-arg nodes-128 "32x2 + 32x2 + 64x2" 9000)
          drives (topo/heterogeneous-node-drives nodes-128 "32x2 + 32x2 + 64x2")]
      (is (= [:32x2 :32x2 :64x2] (:pool-topologies agg)))
      (is (= 3 (:pools agg)))
      (is (= 128 (:nodes agg)))
      (is (= 256 (:drives agg)))
      (is (= 16 (:set-count agg)))
      (is (= 16 (:set-size agg)))
      (is (= 4 (:parity agg)))
      (is (true? (:uniform-geometry? agg)))
      (is (= [[4 16 4] [4 16 4] [8 16 4]] (:geometry-tuples agg)))
      (is (= (str "http://n{001...032}:9000/var/lib/rustfs/data{1...2} "
                  "http://n{033...064}:9000/var/lib/rustfs/data{1...2} "
                  "http://n{065...128}:9000/var/lib/rustfs/data{1...2}")
             vols))
      (is (= 128 (count drives)))
      (is (every? #(= 2 %) (vals drives)))
      (is (= 3 (count (topo/parse-volumes-arg vols)))))))

(deftest large-scale-256node-topologies-and-ellipsis-test
  (testing "256x2 and 256x4 match RustFS 16-drive EC:4 quorums"
    (doseq [[kw nodes drives-per total-drives sets] [[:256x2 256 2 512 32]
                                                     [:256x4 256 4 1024 64]]]
      (let [s (get topo/topologies kw)]
        (is (some? s) (str "Missing topology " kw))
        (is (= nodes (:nodes s)))
        (is (= drives-per (:drives-per-node s)))
        (is (= total-drives (:drives s)))
        (is (= sets (:set-count s)))
        (is (= 16 (:set-size s)))
        (is (= 4 (:parity s)))
        (is (= 12 (:read-quorum s)))
        (is (= 12 (:write-quorum s)))
        (is (= 129 (:lock-quorum s)))
        (is (= 4 (:max-tolerable-node-faults s)))
        (is (true? (:survives-one-node-loss? s))))))

  (testing "3-digit zero-padded n001..n256 RUSTFS_VOLUMES formatting and parsing for 256x2 and 256x4"
    (let [nodes-256 (topo/default-nodes :256x2 "n%03d")
          vol-256x2-rustfs (topo/volumes-arg nodes-256 :256x2 9000 1 "/data/rustfs")
          vol-256x4-rustfs (topo/volumes-arg nodes-256 :256x4 9000 1 "/data/rustfs")
          vol-256x2-default (topo/volumes-arg nodes-256 :256x2 9000)
          parsed-256x2 (first (topo/parse-volumes-arg vol-256x2-rustfs))
          parsed-256x4 (first (topo/parse-volumes-arg vol-256x4-rustfs))]
      (is (= 256 (count nodes-256)))
      (is (= "n001" (first nodes-256)))
      (is (= "n256" (last nodes-256)))
      (is (= "http://n{001...256}:9000/data/rustfs{1...2}" vol-256x2-rustfs))
      (is (= "http://n{001...256}:9000/data/rustfs{1...4}" vol-256x4-rustfs))
      (is (= "http://n{001...256}:9000/var/lib/rustfs/data{1...2}" vol-256x2-default))
      (is (= nodes-256 (:hosts parsed-256x2)))
      (is (= 512 (count (:urls parsed-256x2))))
      (is (= nodes-256 (:hosts parsed-256x4)))
      (is (= 1024 (count (:urls parsed-256x4))))))

  (testing "multipool-256-expand-volumes generates 64x2+64x2+128x2 (256 nodes, 512 drives, 32 sets x 16)"
    (let [agg (topo/heterogeneous-multi-pool-spec "64x2 + 64x2 + 128x2")
          expected-vols (str "http://n{001...064}:9000/data/rustfs{1...2} "
                             "http://n{065...128}:9000/data/rustfs{1...2} "
                             "http://n{129...256}:9000/data/rustfs{1...2}")
          vols-default (topo/multipool-256-expand-volumes)
          nodes-256 (topo/resolve-nodes topo/default-jepsen-nodes :256x2 "n%03d")
          vols-explicit (topo/multipool-256-expand-volumes nodes-256)
          parsed (topo/parse-volumes-arg vols-default)]
      (is (= [:64x2 :64x2 :128x2] (:pool-topologies agg)))
      (is (= 3 (:pools agg)))
      (is (= 256 (:nodes agg)))
      (is (= 512 (:drives agg)))
      (is (= 32 (:set-count agg)))
      (is (= 16 (:set-size agg)))
      (is (= 4 (:parity agg)))
      (is (true? (:uniform-geometry? agg)))
      (is (= [[8 16 4] [8 16 4] [16 16 4]] (:geometry-tuples agg)))
      (is (= expected-vols vols-default))
      (is (= expected-vols vols-explicit))
      (is (= 3 (count parsed)))
      (is (= 64 (count (:hosts (nth parsed 0)))))
      (is (= 64 (count (:hosts (nth parsed 1)))))
      (is (= 128 (count (:hosts (nth parsed 2)))))
      (is (= 512 (reduce + (map #(count (:urls %)) parsed)))))))
