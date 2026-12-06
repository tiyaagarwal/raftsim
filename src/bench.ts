/**
 * Micro-benchmarks on the simulated network. Time is in simulator ticks (read
 * them as milliseconds: the default one-way delay is 1-20 ticks and the
 * heartbeat 50). Everything is deterministic given the seed, so a table of
 * results can be reproduced exactly.
 */
import { Cluster, type NetworkConfig } from "./cluster.ts";
import type { RaftConfig, RaftNode } from "./raft.ts";

export interface BenchOptions {
  readonly size: number;
  readonly seed: number;
  readonly network?: Partial<NetworkConfig>;
  readonly raft?: Partial<RaftConfig>;
}

export interface LatencyResult {
  readonly samples: number;
  readonly mean: number;
  readonly p50: number;
  readonly p99: number;
  readonly max: number;
}

export interface ThroughputResult {
  /** Entries committed per 1000 ticks, in the steady state. */
  readonly perThousandTicks: number;
  readonly committed: number;
  readonly messagesPerEntry: number;
}

function stableCluster(opts: BenchOptions): { cluster: Cluster; leader: RaftNode } {
  const cluster = new Cluster({
    size: opts.size,
    seed: opts.seed,
    ...(opts.network !== undefined && { network: opts.network }),
    ...(opts.raft !== undefined && { raft: opts.raft }),
    // The O(n^2) log-matching check would dominate the measurement.
    checkEvery: Number.MAX_SAFE_INTEGER,
  });
  if (!cluster.runUntil(() => cluster.leader() !== null, 60_000)) throw new Error("no leader elected");
  const leader = cluster.leader() as RaftNode;
  // Let the election no-op commit so the first measurement is not an outlier.
  if (!cluster.runUntil(() => leader.commitIndex === leader.lastLogIndex, 60_000)) throw new Error("cluster never settled");
  return { cluster, leader };
}

export function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) return NaN;
  const rank = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[rank] as number;
}

/**
 * Time from proposing one entry on an idle leader to the leader committing it,
 * repeated `samples` times, one request at a time.
 */
export function measureCommitLatency(opts: BenchOptions, samples = 200): LatencyResult {
  const { cluster, leader } = stableCluster(opts);
  const times: number[] = [];
  let guard = 0;
  while (times.length < samples) {
    const current = cluster.leader();
    if (current === null || ++guard > samples * 50) {
      // Loss can cost a leader its term; wait for a new one rather than skewing the numbers.
      if (!cluster.runUntil(() => cluster.leader() !== null, 60_000) || guard > samples * 50) {
        throw new Error("could not collect enough latency samples");
      }
      continue;
    }
    const start = cluster.now;
    const r = current.propose({ kind: "set", key: "k", value: String(guard), id: `b${guard}` });
    if (!r.ok) continue;
    const done = cluster.runUntil(() => current.commitIndex >= r.index, 5_000, 1);
    if (done) times.push(cluster.now - start);
    cluster.runFor(10);
  }
  void leader;
  const sorted = [...times].sort((a, b) => a - b);
  return {
    samples: sorted.length,
    mean: sorted.reduce((a, b) => a + b, 0) / sorted.length,
    p50: percentile(sorted, 50),
    p99: percentile(sorted, 99),
    max: sorted.at(-1) as number,
  };
}

/**
 * Closed-loop load: keep `window` entries in flight and count how many commit
 * in `duration` ticks.
 */
export function measureThroughput(opts: BenchOptions, window = 32, duration = 5_000): ThroughputResult {
  const { cluster, leader: first } = stableCluster(opts);
  const startMessages = cluster.messagesSent;
  const startCommit = first.commitIndex;
  const end = cluster.now + duration;
  let id = 0;
  let lastLeader: RaftNode = first;
  while (cluster.now < end) {
    const leader = cluster.leader();
    if (leader !== null) {
      lastLeader = leader;
      while (leader.lastLogIndex - leader.commitIndex < window) {
        if (!leader.propose({ kind: "set", key: "k", value: "v", id: `t${++id}` }).ok) break;
      }
    }
    cluster.sim.runUntil(cluster.now + 5); // not runFor: its log-matching check is O(log length)
  }
  const committed = lastLeader.commitIndex - startCommit;
  return {
    perThousandTicks: (committed / duration) * 1000,
    committed,
    messagesPerEntry: committed === 0 ? NaN : (cluster.messagesSent - startMessages) / committed,
  };
}

export interface BurstResult {
  /** Ticks from the first proposal until the leader has committed all of them. */
  readonly ticks: number;
  /** Messages sent cluster-wide over that time, divided by entries. */
  readonly messagesPerEntry: number;
}

/** Propose `count` writes back to back on an idle leader and wait for the last to commit. */
export function measureBurst(opts: BenchOptions, count = 100): BurstResult {
  const { cluster, leader } = stableCluster(opts);
  const startMessages = cluster.messagesSent;
  const start = cluster.now;
  let last = 0;
  for (let i = 0; i < count; i++) {
    const r = leader.propose({ kind: "set", key: "k", value: "v", id: `burst${i}` });
    if (!r.ok) throw new Error("leader refused a proposal");
    last = r.index;
  }
  if (!cluster.runUntil(() => leader.commitIndex >= last, 60_000, 1)) throw new Error("burst never committed");
  const ticks = cluster.now - start;
  return { ticks, messagesPerEntry: (cluster.messagesSent - startMessages) / count };
}
