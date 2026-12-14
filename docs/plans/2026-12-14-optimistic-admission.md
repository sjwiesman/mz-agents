# Optimistic admission on Materialize

## Contract

Several runtimes on distinct connections can read the same dispatch hint. A worker may evaluate a pure function speculatively. Only a successful, durable reservation authorizes its submitting executor to send one attempt. A later contender can never retract the reservation. Replies and recovery keep the existing operation ID. Uncertainty never authorizes another operation on that resource.

[McSherry's transaction resolver](https://github.com/frankmcsherry/blog/blob/master/posts/2025-04-27.md) separates ordering from validation. An epoch resolver requires proof that no earlier proposal can arrive after dispatch. On v26.47.0, writes using mz_now() fail. [SUBSCRIBE progress](https://materialize.com/docs/sql/subscribe/) closes native timestamps, while a new snapshot advances older updates to the snapshot time. It cannot close an arbitrary client epoch. [INSERT from a query](https://materialize.com/docs/sql/insert/) can stall unrelated writes.

Use strict serializable cuts and explicit conflict keys. Announce an immutable intent in one blind insert. At an indexed read after that insert, certify only if no overlapping intent is outstanding. On overlap abort and retry with jitter. Recheck the exact read set before finalizing. A successful writer keeps its announcement visible through the durable write. Close with an append. Only the originating invocation can act on that certification. A later contender either observes the outstanding announcement or validates after its effects. There is no tentative winner chosen by minimum UUID. The cost is potential starvation and a stranded announcement on process death. Never time out an announcement while a delayed writer can still use it.

## Delivery and acceptance tests

1. Model certification, closed proposals, uncertain attempts and losing writers in TLC and Lean. Demonstrate failures without exclusion, validation and finality.
2. Prototype indexed, insert-only conflict detection for sets of keys. Exercise independent proposals and same-key collisions with separate strict sessions. Measure latency and plans.
3. Validate the owner, resource and charged buckets before reservation. Persist the immutable operation before dispatch. Keep sequence ordering inside SQL. Remove it from handlers and the wire.
4. Hold the resource through settlement, release capacity keys after the reservation. Recheck eligibility after network loss. Test the last business unit and shared commit identity across runtimes.
5. Evaluate private proofs before certifying publication. Reject concurrent successors. Preserve maintenance safety across processes. Provide an explicit recovery path for abandoned proposals.
6. Exercise real sockets, competing runtimes, interrupted writes, loops and agents. Measure independent and contended workloads separately. Document any remaining bottlenecks before claiming scaling.

A batch resolver with a recoverable upper frontier remains a separate experiment. Compare it against keyed certification before relying on a global epoch barrier.
