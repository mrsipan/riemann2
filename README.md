# Riemann2

A minimal monitoring event stream processor inspired by [Riemann](http://riemann.io), implemented in Clojure.

Riemann2 accepts structured monitoring events over TCP, processes them through composable asynchronous pipelines, and maintains an in-memory index for querying. Stream processing is built from Clojure transducers and `core.async` channels, making pipelines both expressive and efficient.

## Architecture

```
TCP clients ──EDN──▶ input-ch ──▶ mult ──▶ tap ──▶ indexer ──▶ index (atom)
                                  │
                                  ├──▶ pipeline A (where, throttle, rollup, …) ──▶ out-ch
                                  ├──▶ pipeline B (where, changed-state, …)     ──▶ out-ch
                                  └──▶ branch "alerts" ──▶ stdout
```

- **Events** are Clojure records with the fields `:host`, `:service`, `:state`, `:time`, `:description`, `:tags`, `:metric`, and `:ttl`.
- **Events arrive** over TCP as EDN maps (single maps or vectors of maps) on port 5555 by default, or are injected directly through the API.
- **Pipelines** are built from `core.async` channels composed with transducers. Each pipeline taps the input multiplexer and operates independently.
- **The index** is an in-memory `atom` mapping `[host service]` pairs to the most recent event. An optional sweeper thread removes expired events at a configurable interval.

## Installation

Riemann2 requires Clojure 1.12.5 or later and `core.async` 1.9.865. Dependencies are managed through `deps.edn`.

```bash
git clone <repository-url>
cd riemann2
```

No additional build steps are required; `deps.edn` resolves all dependencies automatically.

## Quick Start

### Start the Server

```clojure
(require '[riemann2.core :as r2])

;; Start the TCP listener on the default port (5555)
(r2/start-server! :port 5555)
```

### Send Events from the Shell

```bash
# Single event
echo '{:host "web01" :service "cpu" :state "ok" :metric 0.4}' | nc localhost 5555

# Batch of events
echo '({:host "a" :service "b" :state "ok"}
       {:host "c" :service "d" :state "warn"})' | nc localhost 5555
```

### Inject Events Programmatically

```clojure
(r2/inject {:host "web01" :service "cpu" :state "ok" :metric 0.3})
(r2/inject {:host "db01"  :service "pg"  :state "critical" :metric 99 :ttl 60})
```

### Query the Index

```clojure
;; All events
(r2/query)

;; Filtered queries
(r2/query :state "critical")
(r2/query :host "web01" :service "cpu")
(r2/query :tag "production")
```

### Build a Processing Pipeline

```clojure
(def alerts
  (r2/pipeline
    (r2/where  #(= (:state %) "critical"))
    (r2/with*  {:tags ["pagerduty"]})
    r2/prn-stream))
```

Every event with state `"critical"` will be printed to standard output with a `"pagerduty"` tag appended.

### Stop the Server

```clojure
(r2/stop-server!)
```

## Event Model

Each event is a record with the following fields:

| Field         | Required | Type     | Description                                      |
|---------------|----------|----------|--------------------------------------------------|
| `:host`       | Yes      | String   | Host originating the event                       |
| `:service`    | Yes      | String   | Service or metric name (e.g., `"cpu"`, `"pg"`)  |
| `:state`      | No       | String   | Current state: `"ok"`, `"warning"`, `"critical"` |
| `:time`       | No       | Long     | Unix timestamp in milliseconds (default: now)     |
| `:description`| No       | String   | Free-form description                            |
| `:tags`       | No       | Vector   | List of tags (default: `[]`)                     |
| `:metric`     | No       | Number   | Numeric measurement value                        |
| `:ttl`        | No       | Number   | Time-to-live in seconds                          |

### Creating Events

```clojure
;; Minimal event
(r2/event :host "web01" :service "cpu")

;; Full event
(r2/event :host "db01" :service "pg" :state "critical"
          :description "Connection pool exhausted"
          :tags ["database" "production"]
          :metric 0 :ttl 120)
```

### Expiry

When an event carries a `:ttl` field, the index sweeper will remove it once its elapsed time exceeds the TTL. Events without a TTL never expire.

```clojure
(r2/expired? some-event)  ;; → true, false, or nil (no TTL)
```

## Index

The index is a global `atom` that stores the most recent event for each `[host service]` pair. It supports:

- **index-event** — Store an event in the index.
- **index-delete** — Remove an event from the index.
- **index-expire!** — Sweep events whose TTL has elapsed.
- **reset-index!** — Clear the entire index.

### Querying

The `query` function accepts optional keyword filters:

```clojure
(r2/query)                                  ;; all events
(r2/query :state "critical")                ;; by state
(r2/query :host "web01")                    ;; by host
(r2/query :service "cpu")                   ;; by service
(r2/query :tag "production")                ;; by tag
(r2/query :host "web01" :state "critical")  ;; multiple filters (AND)
```

Filters are combined with logical AND.

## Stream Transducers

Pipelines are composed from transducer functions. Each function returns a transducer compatible with Clojure's sequence and `core.async` channel operations.

| Function                                | Kind       | Description                                                        |
|-----------------------------------------|------------|--------------------------------------------------------------------|
| `(where pred)`                          | Stateless  | Keep events for which `(pred event)` returns truthy.               |
| `(where* {:state "critical"})`          | Stateless  | Keep events whose fields match the given map values exactly.       |
| `(with* {:region "us-east"})`           | Stateless  | Merge the given map into every event.                              |
| `(tagged "alert" "pagerduty")`          | Stateless  | Append one or more tags to every event.                            |
| `(prn-stream)`                          | Stateless  | Print events (as EDN maps) to `*out*` or a given `java.io.Writer`. |
| `(changed-state init)`                  | Stateful   | Emit an event only when its `:state` differs from the previous event for the same `[host service]`. |
| `(throttle n dt-ms)`                    | Stateful   | Allow at most `n` events per `dt-ms` milliseconds for each `[host service]`. |
| `(rollup n aggregator)`                 | Stateful   | Accumulate `n` events per key, then emit a single aggregate computed by `(aggregator batch)`. |
| `(coalesce f)`                          | Stateful   | Fold successive events for the same key through `(f previous current)`. |
| `(smap f)`                              | Stateless  | Apply side-effecting function `f` to each event; pass the event through unchanged. |
| `(call-stream channel)`                 | Stateless  | Forward each event into the given `core.async` channel; pass through. |

### Composing Transducers

Transducers compose with `comp`, in standard left-to-right order:

```clojure
(def xf
  (comp
    (r2/where  #(> (:metric %) 0.9))
    (r2/with*  {:severity "high"})
    (r2/tagged "alert")))
```

### Usage in Sequences

```clojure
(into [] (comp (r2/where* {:state "ok"}) (map r2/event->map)) events)
```

## Pipeline Builder

Pipelines are asynchronous branches that tap the shared input multiplexer.

### `pipeline`

Creates a new processing branch. Returns a `core.async` channel from which processed events can be read.

```clojure
(def output
  (r2/pipeline
    (r2/where #(= (:state %) "critical"))
    (r2/tagged "pagerduty")))

;; Read events from the pipeline
(require '[clojure.core.async :refer [<! go]])
(go (loop []
      (when-let [ev (<! output)]
        (println "Alert:" ev)
        (recur))))
```

### `branch`

A convenience wrapper around `pipeline` that prints each event to standard output prefixed with a name. Useful for debugging and quick inspection.

```clojure
(r2/branch "warnings"
  (r2/where #(= (:state %) "warn")))
```

When a `"warn"` event arrives, it prints:

```
[warnings] {:host "web01" :service "disk" :state "warn" ...}
```

## TCP Server

The TCP server listens for EDN-encoded events. It accepts two formats:

- **Single event** — a plain EDN map.
- **Batch of events** — a vector of EDN maps.

```bash
echo '{:host "web01" :service "cpu" :state "ok" :metric 0.4}' | nc localhost 5555

echo '({:host "a" :service "b"} {:host "c" :service "d"})' | nc localhost 5555
```

### Configuration

```clojure
(r2/start-server!
  :port 5555                ;; TCP port (default: 5555)
  :expire-interval-ms 10000 ;; Index expiry sweep interval in milliseconds (default: 10000)
  )
```

The server can only be started once. Call `(r2/stop-server!)` before starting again on a different port.

## Development

### REPL

Start an nREPL server with:

```bash
clojure -M:nrepl
```

Connect your editor to `localhost` on the port printed to standard output (or read from `.nrepl-port`).

### Running Tests

The test suite uses [Kaocha](https://github.com/lambdaisland/kaocha) and `clojure.test`. Execute all tests with:

```bash
clojure -M:test
```

Test files reside under `test/riemann2/`. The suite covers:

- Event creation, validation, and serialization
- Expiry logic
- Index operations (store, query, delete, sweep, reset)
- Every stream transducer, in isolation and composed
- Asynchronous pipeline and branch construction
- Edge cases (empty queries, no-match filters, tag accumulation)

### Project Structure

```
riemann2/
├── deps.edn              # Dependencies and aliases
├── tests.edn             # Kaocha configuration
├── src/
│   └── riemann2/
│       └── core.clj      # All source code
└── test/
    └── riemann2/
        └── core_test.clj # Test suite
```

## Dependencies

| Library                  | Version   | Purpose                |
|--------------------------|-----------|------------------------|
| `org.clojure/clojure`    | 1.12.5    | Language runtime       |
| `org.clojure/core.async` | 1.9.865   | Async channels and go blocks |
| `nrepl/nrepl`            | 1.1.0     | Network REPL (dev)     |
| `lambdaisland/kaocha`    | 1.91.1392 | Test runner (dev)      |
| `org.clojure/test.check` | 1.1.1     | Property-based testing (dev) |

## License

Copyright © 2026

This program and the accompanying materials are made available under the terms of the MIT License.
