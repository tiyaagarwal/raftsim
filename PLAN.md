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
- [ ] Sat 12-05: log compaction and snapshots
  - [ ] log with an offset (`snapshotIndex`/`snapshotTerm`), all index math through it
  - [ ] state-machine snapshot including the session table
  - [ ] InstallSnapshot RPC (single message; the simulator has no MTU)
  - [ ] invariants and Log Matching that understand compacted prefixes
  - [ ] chaos with aggressive compaction thresholds; restart from snapshot
  - [ ] unit tests: lagging follower caught up by snapshot, crash during catch-up
- [ ] Sun 12-06: membership changes, benchmarks, docs
  - [ ] single-server membership changes (thesis section 4.1), one change in flight at a time
  - [ ] chaos adds/removes nodes; Election Safety checked per configuration
  - [ ] benchmark script: commit latency and throughput vs cluster size, drop rate and batch size
  - [ ] README: results table, design notes for each feature, limitations

## Stretch

- Batch concurrent reads into one heartbeat round
- Session expiry, so the session table stays bounded (needs a deterministic
  expiry rule driven by log entries, not local clocks)
- Leader leases for reads without a round trip (with a bounded clock-drift model)
- PreVote and CheckQuorum to stop a partitioned node disrupting the cluster
- Leadership transfer (TimeoutNow)
- Test-case minimisation: shrink a failing seed's fault schedule to the fewest events
- Property tests for the PRNG, heap and log-offset arithmetic
- Coverage report in CI
