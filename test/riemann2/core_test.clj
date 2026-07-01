(ns riemann2.core-test
  (:require [clojure.test :refer [deftest testing is are use-fixtures]]
            [clojure.core.async :as a :refer [chan <!! >!! go timeout]]
            [riemann2.core :as r2]))

;; ═══════════════════════════════════════════════════════════════════════
;; Test fixtures
;; ═══════════════════════════════════════════════════════════════════════

(defn reset-fixture
  "Reset the index before each test."
  [f]
  (r2/reset-index!)
  (f))

(use-fixtures :each reset-fixture)

;; ═══════════════════════════════════════════════════════════════════════
;; Event tests
;; ═══════════════════════════════════════════════════════════════════════

(deftest test-event-creation
  (testing "Creating a basic event"
    (let [e (r2/event :host "web01" :service "cpu" :state "ok" :metric 0.3)]
      (is (instance? riemann2.core.Event e))
      (is (= "web01" (:host e)))
      (is (= "cpu" (:service e)))
      (is (= "ok" (:state e)))
      (is (= 0.3 (:metric e)))))

  (testing "Event default values"
    (let [e (r2/event :host "h" :service "s")]
      (is (nil? (:state e)))
      (is (nil? (:description e)))
      (is (nil? (:metric e)))
      (is (nil? (:ttl e)))
      (is (= [] (:tags e)))
      (is (integer? (:time e)))))

  (testing "Event requires :host and :service"
    (is (thrown? clojure.lang.ExceptionInfo (r2/event :host "h")))
    (is (thrown? clojure.lang.ExceptionInfo (r2/event :service "s")))
    (is (thrown? clojure.lang.ExceptionInfo (r2/event :time 12345)))))

(deftest test-event->map
  (let [now (System/currentTimeMillis)
        e   (r2/event :host "web01" :service "cpu" :state "warning"
                      :time now :description "high load"
                      :tags ["alert"] :metric 0.85 :ttl 60)
        m   (r2/event->map e)]
    (is (= "web01" (:host m)))
    (is (= "cpu" (:service m)))
    (is (= "warning" (:state m)))
    (is (= now (:time m)))
    (is (= "high load" (:description m)))
    (is (= ["alert"] (:tags m)))
    (is (= 0.85 (:metric m)))
    (is (= 60 (:ttl m)))))

(deftest test-expired?
  (testing "Event with past time and short TTL is expired"
    (let [past (r2/event :host "a" :service "b" :state "ok"
                         :time (- (System/currentTimeMillis) 120000) :ttl 30)]
      (is (true? (r2/expired? past)))))

  (testing "Event with future TTL is not expired"
    (let [fresh (r2/event :host "a" :service "b" :state "ok" :ttl 3600)]
      (is (false? (r2/expired? fresh)))))

  (testing "Event with no TTL is never expired"
    (let [no-ttl (r2/event :host "a" :service "b" :state "ok"
                           :time (- (System/currentTimeMillis) 1000000))]
      (is (nil? (r2/expired? no-ttl))))))

;; ═══════════════════════════════════════════════════════════════════════
;; Index tests
;; ═══════════════════════════════════════════════════════════════════════

(deftest test-index-and-query
  (testing "Storing and querying events"
    (r2/index-event (r2/event :host "web01" :service "cpu" :state "ok" :metric 0.3))
    (r2/index-event (r2/event :host "web01" :service "mem" :state "warn" :metric 0.8))
    (r2/index-event (r2/event :host "db01" :service "pg" :state "critical" :metric 99))

    (is (= 3 (count (r2/query))))

    (testing "Query by state"
      (is (= 1 (count (r2/query :state "critical"))))
      (is (= 1 (count (r2/query :state "warn"))))
      (is (= 1 (count (r2/query :state "ok")))))

    (testing "Query by host"
      (is (= 2 (count (r2/query :host "web01"))))
      (is (= 1 (count (r2/query :host "db01")))))

    (testing "Query by service"
      (is (= 1 (count (r2/query :service "cpu"))))
      (is (= 1 (count (r2/query :service "mem"))))
      (is (= 1 (count (r2/query :service "pg")))))

    (testing "Query with multiple filters"
      (is (= 1 (count (r2/query :host "web01" :service "cpu" :state "ok"))))
      (is (= 0 (count (r2/query :host "web01" :service "cpu" :state "critical")))))))

(deftest test-index-with-tags
  (r2/index-event (r2/event :host "web01" :service "cpu" :state "ok" :tags ["prod"]))
  (r2/index-event (r2/event :host "web02" :service "cpu" :state "ok" :tags ["prod" "web"]))
  (r2/index-event (r2/event :host "db01" :service "pg" :state "ok" :tags ["prod" "db"]))

  (testing "Query by tag"
    (is (= 3 (count (r2/query :tag "prod"))))
    (is (= 1 (count (r2/query :tag "web"))))
    (is (= 1 (count (r2/query :tag "db"))))
    (is (= 0 (count (r2/query :tag "nonexistent"))))))

(deftest test-index-delete
  (let [e (r2/event :host "web01" :service "cpu" :state "ok")]
    (r2/index-event e)
    (is (= 1 (count (r2/query))))
    (r2/index-delete e)
    (is (= 0 (count (r2/query))))))

(deftest test-index-expire
  (testing "Expiry sweep removes expired events"
    (let [expired (r2/event :host "a" :service "b" :state "ok"
                             :time (- (System/currentTimeMillis) 120000) :ttl 30)
          fresh   (r2/event :host "x" :service "y" :state "ok" :ttl 3600)]
      (r2/index-event expired)
      (r2/index-event fresh)
      (is (= 2 (count (r2/query))))
      (r2/index-expire!)
      (is (= 1 (count (r2/query))))
      (let [remaining (first (r2/query))]
        (is (= "x" (:host remaining)) "Fresh event should remain after expiry sweep")))))

(deftest test-reset-index
  (dotimes [i 5]
    (r2/index-event (r2/event :host (str "host" i) :service "s" :state "ok")))
  (is (= 5 (count (r2/query))))
  (r2/reset-index!)
  (is (= 0 (count (r2/query)))))

;; ═══════════════════════════════════════════════════════════════════════
;; Stream transducer tests
;; ═══════════════════════════════════════════════════════════════════════

(deftest test-where
  (let [events [(r2/event :host "a" :service "s" :state "ok" :metric 0.1)
                (r2/event :host "a" :service "s" :state "critical" :metric 0.9)
                (r2/event :host "b" :service "s" :state "ok" :metric 0.2)]
        xf     (r2/where #(= (:state %) "critical"))
        result (into [] (comp xf (map r2/event->map)) events)]
    (is (= 1 (count result)))
    (is (= "critical" (:state (first result))))))

(deftest test-where*
  (let [events [(r2/event :host "a" :service "cpu" :state "ok" :metric 0.1)
                (r2/event :host "a" :service "mem" :state "warn" :metric 0.8)
                (r2/event :host "b" :service "cpu" :state "ok" :metric 0.2)]
        xf     (r2/where* {:service "cpu" :state "ok"})
        result (into [] (comp xf (map r2/event->map)) events)]
    (is (= 2 (count result)))
    (is (every? #(= "cpu" (:service %)) result))
    (is (every? #(= "ok" (:state %)) result))))

(deftest test-tagged
  (let [events [(r2/event :host "a" :service "s" :state "ok")]
        xf     (r2/tagged "alert" "pagerduty")
        result (into [] (comp xf (map r2/event->map)) events)]
    (is (= 1 (count result)))
    (is (= ["alert" "pagerduty"] (:tags (first result))))))

(deftest test-changed-state
  (let [events [(r2/event :host "a" :service "cpu" :state "ok" :metric 0.1)
                (r2/event :host "a" :service "cpu" :state "ok" :metric 0.5)
                (r2/event :host "a" :service "cpu" :state "critical" :metric 0.9)
                (r2/event :host "a" :service "cpu" :state "critical" :metric 0.95)
                (r2/event :host "a" :service "cpu" :state "ok" :metric 0.2)
                (r2/event :host "b" :service "mem" :state "warn" :metric 0.6)
                (r2/event :host "b" :service "mem" :state "ok" :metric 0.3)]
        xf     (r2/changed-state {})
        result (into [] (comp xf (map r2/event->map)) events)]
    (is (= 5 (count result)))
    (is (= ["ok" "critical" "ok" "warn" "ok"] (map :state result)))))

(deftest test-throttle
  (testing "Allows n events within dt-ms per key"
    (let [events (repeatedly 10 #(r2/event :host "a" :service "cpu" :state "ok" :metric 0.5))
          xf     (r2/throttle 3 1000)
          result (into [] (comp xf (map r2/event->map)) events)]
      (is (<= (count result) 3))
      (is (pos? (count result))))))

(deftest test-coalesce
  (let [events [(r2/event :host "a" :service "cpu" :state "ok" :metric 1.0)
                (r2/event :host "a" :service "cpu" :state "ok" :metric 2.0)
                (r2/event :host "b" :service "cpu" :state "warn" :metric 3.0)
                (r2/event :host "a" :service "cpu" :state "ok" :metric 4.0)]
        xf     (r2/coalesce (fn [prev curr]
                              (merge curr {:metric (+ (:metric prev) (:metric curr))})))
        result (into [] (comp xf (map r2/event->map)) events)]
    (is (= 4 (count result)))
    (is (= [1.0 3.0 3.0 7.0] (map :metric result)))))

(deftest test-rollup
  (let [events [(r2/event :host "a" :service "cpu" :state "ok" :metric 1.0)
                (r2/event :host "a" :service "cpu" :state "ok" :metric 2.0)
                (r2/event :host "a" :service "cpu" :state "ok" :metric 3.0)
                (r2/event :host "a" :service "cpu" :state "ok" :metric 4.0)
                (r2/event :host "b" :service "mem" :state "warn" :metric 5.0)
                (r2/event :host "b" :service "mem" :state "warn" :metric 6.0)]
        xf     (r2/rollup 2 (fn [batch]
                              (r2/event :host (:host (first batch))
                                        :service (:service (first batch))
                                        :state (:state (first batch))
                                        :metric (apply + (map :metric batch)))))
        result (into [] (comp xf (map r2/event->map)) events)]
    (is (= 3 (count result)))
    (is (= 3.0 (:metric (first result))))
    (is (= 7.0 (:metric (second result))))
    (is (= 11.0 (:metric (last result))))))

(deftest test-smap
  (let [side-effects (atom [])
        events       [(r2/event :host "a" :service "s" :state "ok" :metric 1.0)
                       (r2/event :host "b" :service "s" :state "ok" :metric 2.0)]
        xf           (r2/smap #(swap! side-effects conj (:metric %)))
        result       (into [] (comp xf (map r2/event->map)) events)]
    (is (= 2 (count result)))
    (is (= [1.0 2.0] @side-effects))))

(deftest test-composed-transducers
  (testing "Composing where + tagged + with*"
    (let [events [(r2/event :host "a" :service "cpu" :state "critical" :metric 0.9)
                  (r2/event :host "a" :service "cpu" :state "ok" :metric 0.1)
                  (r2/event :host "b" :service "mem" :state "critical" :metric 0.95)]
          xf     (comp (r2/where #(= (:state %) "critical"))
                       (r2/tagged "alert")
                       (r2/with* {:severity "high"}))
          result (into [] (comp xf (map r2/event->map)) events)]
      (is (= 2 (count result)))
      (is (every? #(contains? (set (:tags %)) "alert") result))
      (is (every? #(= "critical" (:state %)) result)))))

;; ═══════════════════════════════════════════════════════════════════════
;; Pipeline tests (async)
;; ═══════════════════════════════════════════════════════════════════════

(deftest test-pipeline-async
  (testing "Pipeline filters and transforms events"
    (let [out (r2/pipeline
                (r2/where #(= (:state %) "critical"))
                (r2/tagged "alert"))]

      ;; Inject events
      (r2/inject {:host "web01" :service "cpu" :state "ok" :metric 0.3})
      (r2/inject {:host "db01" :service "pg" :state "critical" :metric 99})

      ;; Read from pipeline
      (let [result (map r2/event->map [(a/<!! out)])]
        (is (= 1 (count result)))
        (is (= "db01" (:host (first result))))
        (is (= "critical" (:state (first result))))
        (is (contains? (set (:tags (first result))) "alert"))))))

(deftest test-pipeline-multiple-events
  (testing "Pipeline receives multiple events"
    (let [out (r2/pipeline (r2/where* {:state "ok"}))]

      (r2/inject {:host "web01" :service "cpu" :state "ok" :metric 0.1})
      (r2/inject {:host "web02" :service "cpu" :state "ok" :metric 0.2})
      (r2/inject {:host "db01" :service "pg" :state "critical" :metric 0.3})

      (let [results [(a/<!! out) (a/<!! out)]]
        (is (= 2 (count results)))
        (is (every? #(= "cpu" (:service %)) results))))))

(deftest test-branch
  (testing "Named branch processes events"
    (let [out (r2/branch "test-branch"
                (r2/where #(> (:metric %) 0.5))
                (r2/tagged "high"))]

      (r2/inject {:host "web01" :service "cpu" :state "ok" :metric 0.3})
      (r2/inject {:host "web01" :service "cpu" :state "ok" :metric 0.9})

      (let [result (a/<!! out)]
        (is (= 0.9 (:metric result)))
        (is (contains? (set (:tags result)) "high"))))))

(deftest test-inject-indexes-events
  (testing "Injected events appear in the index"
    (r2/inject {:host "web01" :service "cpu" :state "ok" :metric 0.3})
    (r2/inject {:host "db01" :service "pg" :state "critical" :metric 99})

    ;; Allow async processing
    (a/<!! (a/timeout 50))

    (is (= 2 (count (r2/query))))
    (is (= 1 (count (r2/query :state "critical"))))))

;; ═══════════════════════════════════════════════════════════════════════
;; Edge cases / robustness
;; ═══════════════════════════════════════════════════════════════════════

(deftest test-empty-query
  (testing "Query on empty index returns empty"
    (is (empty? (r2/query)))
    (is (empty? (r2/query :state "critical")))
    (is (empty? (r2/query :host "nonexistent")))))

(deftest test-where-no-match
  (let [events [(r2/event :host "a" :service "s" :state "ok" :metric 0.1)]
        xf     (r2/where #(= (:state %) "nonexistent"))
        result (into [] (comp xf (map r2/event->map)) events)]
    (is (empty? result))))

(deftest test-tag-persistence
  (testing "Tags accumulate when stored in index"
    (r2/index-event (r2/event :host "a" :service "s" :state "ok" :tags ["prod"]))
    (r2/index-event (r2/event :host "a" :service "s" :state "warn" :tags ["prod" "alert"]))
    (is (= 1 (count (r2/query :host "a")))) ; Only latest kept
    (is (= 1 (count (r2/query :tag "alert"))))))

(deftest test-multiple-services-same-host
  (r2/index-event (r2/event :host "web01" :service "cpu" :state "ok"))
  (r2/index-event (r2/event :host "web01" :service "mem" :state "ok"))
  (r2/index-event (r2/event :host "web01" :service "disk" :state "ok"))
  (is (= 3 (count (r2/query :host "web01"))))
  (is (= 3 (count (r2/query)))))

(deftest test-event-fields-immutable-by-transducer
  (testing "Original event fields preserved after transducer chain"
    (let [e    (r2/event :host "h" :service "s" :state "ok" :metric 0.42 :ttl 60)
          xf   (comp (r2/where identity)
                     (r2/tagged "extra")
                     (r2/with* {:extra "field"}))
          [result] (into [] (comp xf (map #(dissoc (r2/event->map %) :tags))) [e])]
      (is (= "h" (:host result)))
      (is (= "s" (:service result)))
      (is (= 0.42 (:metric result)))
      (is (= 60 (:ttl result))))))
