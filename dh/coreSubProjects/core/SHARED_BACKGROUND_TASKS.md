# Shared dimension background tasks

GTNH loads many dimensions at startup. The request tickers, propagation scans,
regeneration queueing, world generation queueing, and progress reporting previously
used dedicated executors for individual levels or generation states. Reducing the
configured generation worker count did not limit these background threads.

`SharedBackgroundTask` replaces those executors with one dispatch timer and four
background workers per active service. The timer never runs database queries,
generation hooks, or shutdown waits. The worker queue has 256 slots. Each
registration has at most one scheduled or queued invocation; rejection delays that
invocation instead of dropping it or creating another copy. Registrations run with
a delay after completion, so scans for one level cannot overlap. Delayed state
still scales with the number of registered tasks; the worker queue and thread count
do not. The existing compute, generation, network, and file-handler pools remain
separate and retain their existing configuration.

Regeneration runs one bounded query batch per propagation tick, with at most 32
candidate positions. World generation submission runs a finite batch bounded by
`numberOfThreads`. The generation hook continues to be polled even when no requests
are waiting because it also completes existing generation events. Large or slow
queries/hooks can still delay background work; this change does not add database
timeouts or guarantee fairness against indefinitely blocking third-party code.

## Lifecycle

Levels start their registrations after the concrete level and provider fields are
initialized. This replaces the request ticker's constructor delay. Closing a task
cancels its timer, removes queued work, and waits for an active callback to finish
before the owner disposes its resources. Interruption of the closing thread does
not allow disposal to race that callback; the interrupt flag is restored afterward.
Do not hold owner locks while closing a registration. Callbacks must be finite and
must not wait for queued work on the background pool.

Closing the last registration shuts down that service's executors. A later world
creates a new service. Closing one level does not shut down other levels' tasks.
Propagation callbacks use a lifecycle lock so queued updates skip the repo after
close, while active updates finish before disposal. Generation queue shutdown no
longer clears the shared world-generation executor, which would discard other
dimensions' work. Generator-specific cancellation remains the responsibility of
the existing generator/queue lifecycle.

## Automated validation

From the wrapper root, using its required JDK 25 plus JDK 17 for the wrapper's
Minecraft decompilation:

```text
./gradlew :dh:core:test -Pmod_version=3.4.1.1-GTNH
./gradlew build :dh:core:test -Pmod_version=3.4.1.1-GTNH
```

The wrapper's `check` task also depends on `:core:test`, so its regular CI build
runs the regression tests.

`SharedBackgroundTaskTest` uses five independent task registrations per simulated
level. This is a scheduler test, not a loaded Minecraft world. It measures live
threads by their `DH-Shared Background` name and checks that every registration
makes progress. It also checks non-overlap, recovery after callback exceptions,
retry after saturation, cancellation of queued work, drain on close, interruption,
isolation between registrations, SQLite persistence after draining, and restart.

Observed scheduler thread counts in the initial run:

| Simulated levels | Registrations | Shared threads measured |
| --- | --- | --- |
| 1 | 5 | 5 |
| 10 | 50 | 5 |
| 50 | 250 | 5 |
| 100 | 500 | 5 |

For comparison, the old source creates three continuously polling threads per
loaded dedicated-server level, plus queueing/progress threads when generation is
started and a regeneration thread when needed. Those are source-derived counts,
not measurements of a complete GTNH server. Actual JVM thread counts also include
unmodified DH pools, other mods, GC, networking, and JVM service threads.

## Required server review

A real GTNH server and restrictive Linux PID limit have not been tested here.
Before treating the change as production-ready, test startup with the full
Galacticraft dimension set, generation with `numberOfThreads=1`, multiplayer LOD
sync, incremental updates, database reopen, dimension unload/reload, config
changes, integrated-server world changes, and shutdown during active generation.
Record thread counts and queue progress before/after on the same pack and JVM.
Check custom generators too, especially hooks that block or depend on a specific
thread. Keep the upstream PR as a draft until that review is complete.
