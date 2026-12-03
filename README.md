# raftsim

[![CI](https://github.com/tiyaagarwal/raftsim/actions/workflows/ci.yml/badge.svg)](https://github.com/tiyaagarwal/raftsim/actions/workflows/ci.yml)

An implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf) in TypeScript, tested by a **deterministic fault-injection simulator** in the style of FoundationDB's and TigerBeetle's simulation testing.

Every run is driven by one seed. The simulator controls the clock, the network and the timers, so a failure found on seed `1141` replays exactly, event for event, with `--seed 1141 --trace`.

```
$ npm run fuzz -- --seeds 10000
10000 seeds in 13.9s: 10000 passed, 0 failed
  totals: 77735 leader terms, 600414 committed entries, 62180 crashes, 57785 partitions, 31808901 messages
```

There are no runtime dependencies. It runs on Node's built-in TypeScript type stripping and its test runner.

## What it does

**Raft** ([`src/raft.ts`](src/raft.ts))
- Leader election with randomised timeouts and the log up-to-date check on votes
- Log replication with the consistency check, conflict truncation, and fast backtracking (a follower reports where the conflicting term starts, so the leader skips the whole term in one round trip)
- The commit rule from section 5.4.2: a leader only counts replicas of entries from its *current* term. It appends a no-op on election so that entries left over from earlier terms still commit.
- Crash recovery: `currentTerm`, `votedFor` and the log are persistent, and everything else is rebuilt
- A key-value state machine applied strictly in log order

**Simulator** ([`src/sim.ts`](src/sim.ts), [`src/cluster.ts`](src/cluster.ts))
- A discrete-event scheduler on a binary heap, with FIFO tie-breaking for determinism
- A network that delays, reorders, drops and duplicates messages, and supports partitions that also cut off messages already in flight
- Node crashes and restarts, where a restarted node gets its persistent state back and nothing else

**Safety checker** ([`src/invariants.ts`](src/invariants.ts)). It checks the properties from figure 3 of the paper *as events happen*:

| Invariant | Checked when |
|---|---|
| Election Safety: at most one leader per term | every election |
| Leader Completeness: a new leader holds every committed entry | every election |
| State Machine Safety: one entry per committed index, ever | every commit and apply |
| Log Matching: same index and term means an identical prefix | every 50 messages, plus each step |
| Applied in order: no gaps, no repeats per node incarnation | every apply |

**Chaos scenario** ([`src/chaos.ts`](src/chaos.ts)). This mixes client writes, crashes (biased toward the leader), restarts, random partitions and healing over a lossy network. After the faulty phase it heals everything, then checks **liveness**: a leader is elected, a final write commits, every node converges on an identical state machine, and no committed entry is missing from any log.

## It catches real bugs

`RaftConfig.unsafeCommitPreviousTerms` reintroduces the classic bug from figure 8 of the Raft paper: a leader commits an old-term entry because it sees it on a majority of nodes. The fuzzer finds it:

```
$ node bin/fuzz.ts --seeds 3000 --unsafe
seed 1141: FAIL LeaderCompleteness violated: node 5 won term 17 without committed index 1
           (has set(k0=w6)@t6, committed set(k6=w1)@t1)
seed 1613: FAIL LeaderCompleteness violated: node 1 won term 17 without committed index 23
           (has set(k0=w30)@t4, committed set(k2=w26)@t2)
```

An entry from term 1 was treated as committed. A node that never had it, but whose last log term (6) was newer, then won an election, so the "committed" write would have been overwritten. With the correct rule, the same seed passes. Both outcomes are covered in [`test/chaos.test.ts`](test/chaos.test.ts).

Building the simulator also caught two subtle issues during development. Both were in client code, not the protocol:
- A write accepted by a leader that has been deposed, but doesn't know it yet, is legitimately discarded. Clients must retry against the new leader instead of assuming acceptance means durability.
- Test helpers that share global state across runs break determinism checks. The determinism test compares full traces and logs, so it flags this.

## Usage

Requires Node.js 22.18 or newer.

```bash
npm install          # dev dependencies only: typescript, @types/node
npm test             # unit, integration and 300+ seed chaos tests
npm run typecheck
npm run fuzz -- --seeds 5000 --from 1          # broad search
npm run fuzz -- --seed 1141 --unsafe --trace   # replay one run with an event trace
npm run fuzz -- --size 7 --ticks 50000         # bigger cluster, longer runs
```

Using the cluster directly:

```ts
import { Cluster } from "./src/cluster.ts";

const c = new Cluster({ size: 5, seed: 42, network: { dropRate: 0.1 } });
c.runUntil(() => c.leader() !== null, 5_000);
c.propose({ kind: "set", key: "x", value: "1", id: "req-1" });
c.partition([1, 2], [3, 4, 5]);
c.runFor(2_000);
c.heal();
```

## Design notes

- **The node is a pure state machine.** `RaftNode` never reads a clock or touches the network. Time, randomness, sending and timers all come through a `Host` interface. That's the only reason deterministic simulation is possible, and the same node could be wired to real sockets behind a different `Host`.
- **Persistence is modelled, not mocked.** A node's `PersistentState` object outlives the node. Because the simulator is single-threaded, every write happens before the node can send its reply. That matches the paper's requirement to persist before responding to RPCs.
- **Fault schedule and protocol randomness use separate PRNG streams.** Changing an election timeout therefore doesn't reshuffle which faults a given seed injects.
- **Invariants throw at the event that breaks them**, not at the end of a run, so the trace ends right where things went wrong.

## Not implemented (yet)

Log compaction and snapshots, membership changes (joint consensus), linearizable reads (ReadIndex or leases), and client session deduplication.

## License

MIT
