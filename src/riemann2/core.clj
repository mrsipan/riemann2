(ns riemann2.core
  "Riemann-inspired event stream processor for monitoring.

   Events are EDN maps received over TCP (default port 5555).
   Events flow through async pipelines built from transducers.

   Usage:
     (require '[riemann2.core :as r2])
     (r2/start-server! :port 5555)

     ;; Send a test event over TCP (from shell):
     ;; echo '{:host \"web01\" :service \"cpu\" :state \"ok\" :metric 0.8}' | nc localhost 5555

     ;; Or inject directly:
     (r2/inject {:host \"db01\" :service \"pg\" :state \"critical\" :metric 99})
     (r2/query)"
  (:require [clojure.core.async :as a :refer [go go-loop chan <! >! mult tap]]
            [clojure.edn :as edn]
            [clojure.string :as str])
  (:import [java.net ServerSocket Socket SocketException]
           [java.io PushbackReader InputStreamReader Writer]
           [java.util.concurrent Executors ScheduledExecutorService TimeUnit]))

;; ═══════════════════════════════════════════════════════════════════════
;; Event
;; ═══════════════════════════════════════════════════════════════════════

(defrecord Event [host service state time description tags metric ttl])

(defn event->map
  "Deref an Event to a plain map."
  [^Event e]
  {:host        (.host e)
   :service     (.service e)
   :state       (.state e)
   :time        (.time e)
   :description (.description e)
   :tags        (.tags e)
   :metric      (.metric e)
   :ttl         (.ttl e)})

(defn event
  "Create a new Event.  Required: :host, :service.
   Optional: :state, :time (default now), :description, :tags, :metric, :ttl."
  [& {:keys [host service state time description tags metric ttl]
      :or   {time (long (System/currentTimeMillis))
             tags []}}]
  (when (or (nil? host) (nil? service))
    (throw (ex-info "event requires :host and :service" {:host host :service service})))
  (->Event host service state time description (vec tags) metric ttl))

(defn expired?
  "True when the event's :ttl (seconds) has elapsed since :time."
  [^Event e]
  (when-let [t (:ttl e)]
    (< (+ (:time e) (* t 1000)) (System/currentTimeMillis))))

;; ═══════════════════════════════════════════════════════════════════════
;; Index  –  atom of {[host service] -> Event}
;; ═══════════════════════════════════════════════════════════════════════

(defonce index
  (atom {} :validator (fn [m] (every? #(instance? Event %) (vals m)))))

(defn- idx-key
  "Lookup key for an event."
  [^Event e]
  [(.host e) (.service e)])

(defn index-event
  "Store event in the index."
  [event]
  (swap! index assoc (idx-key event) event)
  event)

(defn index-delete
  "Remove an event from the index."
  [event]
  (swap! index dissoc (idx-key event))
  event)

(defn index-expire!
  "Sweep expired events from the index."
  []
  (swap! index (fn [m]
                 (reduce-kv (fn [acc k v]
                              (if (expired? v) acc (assoc acc k v)))
                            {} m))))

(defn query
  "Query the index.  Optional filters: :host, :service, :state, :tag."
  [& {:keys [host service state tag]}]
  (let [preds (cond-> []
                host    (conj #(= (:host %) host))
                service (conj #(= (:service %) service))
                state   (conj #(= (:state %) state))
                tag     (conj #(some #{tag} (:tags %))))]
    (filter (apply every-pred (or (seq preds) [identity])) (vals @index))))

(defn reset-index!
  "Clear the index entirely."
  []
  (reset! index {}))

;; ═══════════════════════════════════════════════════════════════════════
;; Stream transducers
;; ═══════════════════════════════════════════════════════════════════════

(defn where
  "Filter events matching (pred event)."
  [pred]
  (filter pred))

(defn where*
  "Filter events whose fields equal the given map values."
  [m]
  (filter (fn [e] (every? (fn [[k v]] (= (get e k) v)) m))))

(defn with*
  "Merge the given map into every event."
  [m]
  (map #(merge % m)))

(defn tagged
  "Add tags to every event."
  [tag & tags]
  (let [ts (cons tag tags)]
    (map #(update % :tags into ts))))

(defn prn-stream
  "Print every event (deref'd) to *out* or given writer."
  ([]
   (prn-stream *out*))
  ([^Writer w]
   (map (fn [e]
          (.write w (str (pr-str (event->map e)) "\n"))
          (.flush w)
          e))))

(defn changed-state
  "Stateful transducer: only emit when :state differs from the previous
   event for the same host+service."
  [init]
  (let [prev (atom init)]
    (filter (fn [e]
              (let [k  (idx-key e)
                    p  (get @prev k)]
                (if (not= (:state e) (:state p))
                  (do (swap! prev assoc k e) true)
                  false))))))

(defn throttle
  "Stateful transducer: allow at most n events per dt-ms for each host+service."
  [n dt-ms]
  (let [buckets (atom {})]
    (filter (fn [e]
              (let [k     (idx-key e)
                    now   (System/currentTimeMillis)
                    win   (- now dt-ms)
                    times (filter #(> % win) (conj (get @buckets k ()) now))]
                (swap! buckets assoc k times)
                (<= (count times) n))))))

(defn rollup
  "Stateful transducer: when n events arrive for the same key, emit a single
   aggregate event.  aggregator: (fn [events] -> event)."
  [n aggregator]
  (let [bufs (atom {})]
    (fn [rf]
      (fn
        ([] (rf))
        ([result] (rf result))
        ([result input]
         (let [k (idx-key input)]
           (swap! bufs update k (fn [v] (conj (or v []) input)))
           (if (>= (count (get @bufs k)) n)
             (let [batch (get @bufs k)
                   agg   (aggregator batch)]
               (swap! bufs dissoc k)
               (rf result agg))
             result)))))))

(defn coalesce
  "Stateful transducer: fold successive events for the same key through f.
   f: (fn [previous-event current-event] -> new-event)."
  [f]
  (let [latest (atom {})]
    (map (fn [e]
           (let [k (idx-key e)
                 r (if-let [p (get @latest k)]
                     (f p e)
                     e)]
             (swap! latest assoc k r)
             r)))))

(defn smap
  "Apply side-effecting fn to each event, pass-through."
  [f]
  (map (fn [e] (f e) e)))

(defn call-stream
  "Forward each event to sink-chan (asynchronously), pass-through."
  [sink-chan]
  (map (fn [e]
         (go (>! sink-chan e))
         e)))

;; ═══════════════════════════════════════════════════════════════════════
;; Default stream  –  input-ch ⟶ mult ⟶ taps
;; ═══════════════════════════════════════════════════════════════════════

(defonce input-ch
  (chan 1024))

(defonce input-mult
  (mult input-ch))

;; Indexer: tap that stores every event
(tap input-mult
     (let [out (chan 1024)]
       (go-loop []
         (when-let [ev (<! out)]
           (index-event ev)
           (recur)))
       out))

(defn inject
  "Inject an event map directly into the default stream (bypasses TCP)."
  [m]
  (let [ev (apply event (mapcat identity m))]
    (go (>! input-ch ev))
    ev))

;; ═══════════════════════════════════════════════════════════════════════
;; Pipeline builder
;; ═══════════════════════════════════════════════════════════════════════

(defn pipeline
  "Build a new processing branch from the default input, applying xforms.
   Returns the output channel."
  [& xforms]
  (let [out (chan 1024 (apply comp xforms))]
    (tap input-mult out)
    out))

(defn branch
  "Create a named branch with xforms, printing results to stdout.
   Sugar for quick debugging."
  [name & xforms]
  (let [out (chan 1024 (comp (apply comp xforms)
                             (map (fn [e]
                                    (println (str "[" name "]") (pr-str (event->map e)))
                                    e))))]
    (tap input-mult out)
    out))

;; ═══════════════════════════════════════════════════════════════════════
;; TCP server
;; ═══════════════════════════════════════════════════════════════════════

(defonce ^:private server-socket (atom nil))
(defonce ^:private running (atom false))
(defonce ^:private sweeper (atom nil))

(defn- read-events
  "Lazy-ish seq of EDN forms from a PushbackReader.  Returns ::eof on EOF/error."
  [rdr]
  (try (edn/read {:eof ::eof} rdr)
       (catch Exception _ ::eof)))

(defn- handle-client
  "Read EDN events from a socket and push onto in-chan."
  [^Socket sock in-chan]
  (go
    (try
      (with-open [rdr (PushbackReader. (InputStreamReader. (.getInputStream sock)))]
        (loop []
          (let [form (read-events rdr)
                cont? (not= ::eof form)]
            (when cont?
              (try
                (cond
                  (map? form)
                  (>! in-chan (apply event (mapcat identity form)))

                  (and (sequential? form) (every? map? form))
                  (doseq [m form]
                    (>! in-chan (apply event (mapcat identity form))))

                  :else nil)
                (catch Exception e
                  (println "Bad event:" (.getMessage e))))
              (recur))))) ; recur now in tail position
      (catch java.io.EOFException _)
      (catch SocketException _)
      (catch Exception e
        (println "Client handler error:" (.getMessage e)))
      (finally
        (try (.close sock) (catch Exception _))))))

(defn start-server!
  "Start the TCP server.

   Options:
     :port               – TCP port (default 5555)
     :expire-interval-ms – index expiration sweep interval (default 10000)

   Events are read as EDN and pushed onto `input-ch`.
   Returns the server socket."
  [& {:keys [port expire-interval-ms]
      :or   {port 5555 expire-interval-ms 10000}}]
  (when @running
    (throw (ex-info "Server already running – call stop-server! first" {})))
  (reset! running true)

  (let [sock  (ServerSocket. (int port))
        sweep ^ScheduledExecutorService (Executors/newSingleThreadScheduledExecutor)]

    (reset! server-socket sock)
    (reset! sweeper sweep)

    (.scheduleAtFixedRate sweep
                          ^Runnable (fn [] (index-expire!))
                          expire-interval-ms expire-interval-ms TimeUnit/MILLISECONDS)

    (go-loop []
      (when @running
        (let [client (try (.accept sock)
                          (catch SocketException _ nil)
                          (catch Exception e
                            (println "Accept error:" (.getMessage e))
                            nil))]
          (when client
            (handle-client client input-ch))
          (recur))))

    (println "riemann2 listening on TCP port" port)
    sock))

(defn stop-server!
  "Stop the TCP server and release resources."
  []
  (reset! running false)
  (when-let [sock @server-socket]
    (try (.close sock) (catch Exception _))
    (reset! server-socket nil))
  (when-let [s @sweeper]
    (try (.shutdownNow s) (catch Exception _))
    (reset! sweeper nil))
  (println "riemann2 server stopped."))
