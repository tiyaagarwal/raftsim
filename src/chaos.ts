/**
 * Randomised fault-injection scenario. One seed fully determines a run:
 * client load, crashes, restarts, partitions, and network misbehaviour.
 *
 * Safety is checked continuously while faults are active. Liveness is checked
 * at the end: once every node is back and the network is healed, the cluster
 * must elect a leader, commit a final write, and converge on one state.
 */
import { Cluster, type NetworkConfig } from "./cluster.ts";
import { sameEntry } from "./invariants.ts";
import type { NodeId, RaftConfig } from "./raft.ts";
import { Rng } from "./rng.ts";

export interface ChaosOptions {
  readonly seed: number;
  readonly size?: number;
  /** Length of the faulty phase, in ticks. */
  readonly ticks?: number;
  readonly network?: Partial<NetworkConfig>;
  readonly raft?: Partial<RaftConfig>;
  readonly trace?: (line: string) => void;
}

export interface ChaosReport {
  readonly seed: number;
  readonly ticks: number;
  readonly terms: number;
  readonly committed: number;
  readonly proposals: number;
  readonly crashes: number;
  readonly partitions: number;
  readonly messages: number;
}

export class LivenessFailure extends Error {
  constructor(detail: string) {
    super(`liveness failure: ${detail}`);
    this.name = "LivenessFailure";
  }
}

export const DEFAULT_CHAOS_NETWORK: Partial<NetworkConfig> = Object.freeze({
  minDelay: 1,
  maxDelay: 40,
  dropRate: 0.05,
  duplicateRate: 0.02,
});

export function runChaos(opts: ChaosOptions): ChaosReport {
  const size = opts.size ?? 5;
  const ticks = opts.ticks ?? 20_000;
  const cluster = new Cluster({
    size,
    seed: opts.seed,
    network: { ...DEFAULT_CHAOS_NETWORK, ...opts.network },
    ...(opts.raft !== undefined && { raft: opts.raft }),
    ...(opts.trace !== undefined && { trace: opts.trace }),
  });
  // Separate stream so the fault schedule doesn't shift when protocol internals change.
  const rng = new Rng(opts.seed * 7919 + 17);
  const maxDown = Math.floor((size - 1) / 2);
  let proposals = 0;
  let crashes = 0;
  let partitions = 0;
  let writeId = 0;

  const propose = (): void => {
    const id = `w${++writeId}`;
    const r = cluster.propose({ kind: "set", key: `k${rng.int(0, 8)}`, value: id, id });
    if (r.ok) proposals++;
  };

  while (cluster.now < ticks) {
    cluster.runFor(rng.int(100, 600));
    const down = cluster.ids.filter((id) => !cluster.isUp(id));
    const roll = rng.next();
    if (roll < 0.35) {
      for (let i = rng.int(1, 6); i > 0; i--) propose();
    } else if (roll < 0.5) {
      if (down.length < maxDown) {
        // Bias towards killing the leader: that is where the interesting bugs live.
        const leader = cluster.leader();
        const victim: NodeId =
          leader !== null && rng.chance(0.5) ? leader.id : rng.pick(cluster.ids.filter((id) => cluster.isUp(id)));
        cluster.crash(victim);
        crashes++;
      }
    } else if (roll < 0.65) {
      if (down.length > 0) cluster.restart(rng.pick(down));
    } else if (roll < 0.75) {
      const shuffled = rng.shuffle(cluster.ids);
      const cut = rng.int(1, Math.floor(size / 2) + 1);
      cluster.partition(shuffled.slice(0, cut), shuffled.slice(cut));
      partitions++;
    } else if (roll < 0.85) {
      cluster.heal();
    }
  }

  // ---- recovery & liveness -------------------------------------------------
  cluster.heal();
  for (const id of cluster.ids) if (!cluster.isUp(id)) cluster.restart(id);

  const finalId = `final-${opts.seed}`;
  const converged = (): boolean => {
    const leader = cluster.leader();
    if (leader === null) return false;
    // A write accepted by a leader that is then deposed may be discarded
    // (it was never committed), so a client must retry against the new leader.
    const inLog = leader.log.some((e) => e.command.kind === "set" && e.command.id === finalId);
    if (!inLog) {
      leader.propose({ kind: "set", key: "final", value: finalId, id: finalId });
      return false;
    }
    if (leader.kv.get("final") !== finalId) return false;
    return cluster.upNodes().every((n) => n.lastApplied === leader.commitIndex && n.term === leader.term);
  };
  if (!cluster.runUntil(converged, 20_000)) {
    const state = cluster
      .upNodes()
      .map((n) => `n${n.id}:${n.role}/t${n.term}/c${n.commitIndex}/a${n.lastApplied}/len${n.lastLogIndex}`)
      .join(" ");
    throw new LivenessFailure(`cluster did not converge within 20000 ticks after healing (${state})`);
  }

  // Every node must have reached an identical state machine...
  const nodes = cluster.upNodes();
  const reference = JSON.stringify([...(nodes[0]?.kv ?? new Map())].sort());
  for (const n of nodes) {
    if (JSON.stringify([...n.kv].sort()) !== reference) {
      throw new LivenessFailure(`node ${n.id} state machine diverged after convergence`);
    }
  }
  // ...and no committed entry may have been lost anywhere.
  for (const [index, entry] of cluster.checker.committed) {
    for (const id of cluster.ids) {
      const mine = cluster.logOf(id)[index - 1];
      if (mine === undefined || !sameEntry(mine, entry)) {
        throw new LivenessFailure(`node ${id} lost committed index ${index}`);
      }
    }
  }

  return {
    seed: opts.seed,
    ticks: cluster.now,
    terms: cluster.checker.leaders.size,
    committed: cluster.checker.committed.size,
    proposals,
    crashes,
    partitions,
    messages: cluster.messagesSent,
  };
}
