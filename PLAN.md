# raftsim plan (week of 2026-11-30)

Raft consensus in TypeScript, verified by a deterministic fault-injection
simulator. Goal for Sunday 2026-12-06: a Raft implementation with the
features a production system needs beyond the core paper (exactly-once
client semantics, linearizable reads, log compaction, membership changes),
each one checked by the simulator, with measured results in the README.

## Design

- `RaftNode` is a pure state machine; time, randomness and I/O come through a
  `Host`. The simulator (`Simulator`, `Cluster`) supplies a seeded clock and a
  lossy, reordering, duplicating, partitionable network.
- `SafetyChecker` checks the figure-3 invariants online; `runChaos` adds
  end-of-run liveness and convergence checks. New features get new invariants
  in the same style: they throw at the event that breaks them.
- The replicated state machine is a separate module (`src/kv.ts`) so that
  snapshots can serialise it and client sessions live inside it (sessions must
  be part of replicated state, or dedup breaks after a leader change).

## Milestones

- [x] Thu 12-03 core: simulator, PRNG, election, replication, commit rule,
      crash recovery, safety checker, chaos scenario, fuzz CLI, CI, README
- [x] Thu 12-03: client sessions for exactly-once writes
  - [x] state machine in its own module, `append` command whose duplicates are observable
  - [x] per-client sessions (client id + sequence number) deduplicated at apply time
  - [x] chaos clients retry with sessions; end-of-run exactly-once check
- [x] Fri 12-04: linearizable reads
  - [x] ReadIndex (section 6.4 of the Raft thesis): leader confirms leadership with a heartbeat round before serving
  - [x] client history recording and a linearizability checker for the KV register model
  - [x] chaos runs reads; checker validates the whole history per seed
- [x] Sat 12-05: log compaction and snapshots
  - [x] log with an offset (`snapshotIndex`/`snapshotTerm`), all index math through it
  - [x] state-machine snapshot including the session table
  - [x] InstallSnapshot RPC (single message; the simulator has no MTU), one in flight per follower
  - [x] invariants and Log Matching that understand compacted prefixes; snapshot integrity check
  - [x] chaos with aggressive compaction thresholds; restart from snapshot
  - [x] unit tests: lagging follower caught up by snapshot, crash during catch-up
- [x] Sat 12-05, pulled from Stretch: read batching, PreVote, CheckQuorum, leadership
      transfer, property tests (log, event queue, snapshots), coverage gate in CI
- [x] Sun 12-06: membership changes, benchmarks, docs
  - [x] single-server membership changes (thesis section 4.1), one change in flight at a time
  - [x] chaos adds/removes nodes; configuration safety checked per change and per election
  - [x] benchmark script: commit latency and throughput vs cluster size, drop rate and batch size
  - [x] README: results table, design notes for each feature, limitations
- [x] Sun 12-06, pulled from Stretch: proposal batching (`batchDelay`), burst benchmark, examples/, two liveness bugs found and fixed by the membership fuzzer

## Stretch

Sunday needs at least 20 commits, so these follow the milestone above:

- Learners (non-voting members) that catch up before they are given a vote
- Session expiry, so the session table stays bounded (needs a deterministic
  expiry rule driven by log entries, not local clocks)
- Leader leases for reads without a round trip (with a bounded clock-drift model)
- Test-case minimisation: shrink a failing seed's fault schedule to the fewest events
- Chunked snapshot transfer
- Asymmetric (one-way) partitions and per-link delays in the simulator
- Clock skew: per-node timer rate in the simulator
- Fsync model: crash between persisting and replying loses unflushed writes
- Find out why CheckQuorum commits fewer entries in the chaos scenario
- Metrics: elections, leaderless time and commit latency distribution per run
- `examples/` scripts: partition walkthrough, snapshot catch-up, leadership transfer
