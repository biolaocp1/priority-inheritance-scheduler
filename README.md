# Priority-Inheritance Shared-Cluster Scheduler

Implements:
- per-tenant base priorities
- transitive priority inheritance for resource holders
- tenant virtual-runtime fair share at equal effective priority
- checkpoint-before-preempt
- partial-progress resume
- bounded priority aging for starvation freedom
- deterministic tie-breaking
- adversarial queue-flood tests

Priority inversion: a high-priority waiter donates its effective priority to the low-priority resource holder, allowing that holder to finish and release the resource ahead of unrelated medium-priority work.

Fair share: equal-priority jobs are chosen by tenant virtual runtime, so flooding the queue with many jobs does not buy more service.

Safe preemption: urgent unrelated work can interrupt a running checkpointable job only after its current progress is checkpointed. The regression test verifies saved progress equals pre-preemption progress and final work completes without replay/loss.

Starvation freedom: waiting jobs gain age priority at a bounded interval. In production, combine this with tenant admission limits, weighted quotas, priority ceilings, preemption budgets, minimum run quanta, durable checkpoint state, and multi-resource vectors.
