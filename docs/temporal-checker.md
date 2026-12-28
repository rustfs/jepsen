# Replaying temporal checks

Call the checker with a Jepsen history in event order, including invocations
and completions. Keep the original process IDs and nanosecond timestamps.

```clojure
(require '[rustfs.jepsen.temporal-checker :as tc])

;; Append-only scanner workload for rustfs/rustfs#10810
(tc/evaluate-sliding-windows history
  {:scanner-append-only? true :require-monotonic-evidence? true})

;; Overwrite or delete while testing access to a degraded pool
(tc/evaluate-sliding-windows history
  {:target-pool :pool-1 :require-multipool-evidence? true})
```

For use in a Jepsen test, `(tc/non-quiescent-temporal-checker opts)` takes
the same options. Check `(true? (:valid? result))` explicitly. In Clojure,
`:unknown` is truthy and means that the required evidence is missing.
A violation always takes precedence over missing evidence.

## Scanner observations

With the scanner convergence workload from [#73](https://github.com/rustfs/jepsen/pull/73),
`--workload scanner-usage-convergence --scanner-append-only` runs both
checks. Inspect `:workload` for dual-API coverage and final certification,
and `:temporal` for monotonicity of comparable samples. Both must pass.
The integrated check requires two non-overlapping successful polls per Site A
coordinator between acknowledged PUTs. It compares objects and bytes on each
API separately. Missing pairs appear in `[:monotonic :missing-live-scopes]`.
Use at least as many clients as nodes. Quiet recovery polls can still reveal
regressions, but do not establish coverage under writes.
The temporal checker alone cannot establish that AccountInfo returned an
estimate when DataUsageInfo did.

Use append-only mode only for runs with new keys and no deletes or expiry.
The checker reads `:scanner-usage-poll` results for the target bucket. It
tracks each node, API, bucket and metric independently. Completed estimates
take precedence over coexisting measured values for the observation check.
When a new certificate replaces the estimate, the new counts must preserve
the prior high-water mark. The separate measurement check compares certified
and carried values, so a low carried baseline cannot mask a newer estimate.
In-progress scan counters are excluded.

When any API fails, a valid HTTP 2xx response from another API still counts
for that API's regression checks. A partial response cannot satisfy the
scanner workload's three-API coverage requirement.
A sample is compared with observations completed before that sample began.
Overlapping requests can return in either order. Check
`[:monotonic :compared-samples]` for the number of comparable completions.

Generic telemetry can also carry `:healed_items` or `:observed_usage`.
For a full usage map, a previously seen bucket disappearing is a violation.
Set `:append-only-usage? false` to disable usage comparisons.

## Multi-pool reads

For strict coverage, record the following events for the same bucket and key.

1. A successful PUT, then an acknowledged replacement with a different
   version ID or digest, or a delete marker. Record the replacement's
   `:pool` on the invocation or response. If both sides supply a bucket
   or key, they must agree for the operation to count as evidence.
2. A confirmed fault, for example
   `{:process :nemesis :type :info :f :pool-fault :value {:pool :pool-1 :success? true}}`.
   Jepsen can emit both the command and its result as `:info`. A command
   carrying only the pool cannot establish the fault. Record the affected
   pool on the verified result with `:success? true`, `:injected? true` or
   `:type :ok`. Errors, skipped injections and explicit failures never
   establish coverage.
3. An unversioned GET invoked and completed during that fault. A matching
   200, a service-unavailable response, or a 404 after deletion supplies
   evidence. Use `:pool-fault-end` to end the interval.

The checker counts qualifying reads under
`[:multipool-degraded-reads :evidence-reads]`. One qualifies for the run.
Check each object separately when a workload must cover multiple objects.
Reads of superseded data also fail outside the fault interval.

## Windows

Windows default to ten seconds with five-second steps. For histories without
advancing timestamps use `:window-ops` and `:slide-ops`. Steps are capped at
the window size to avoid gaps. Each completion contributes to every window
that contains it, even when the preceding observation was in another window.
A window without enough evidence can be `:unknown` in an otherwise valid run.

Run the regression tests with `lein test rustfs.jepsen.temporal-checker-test`.
