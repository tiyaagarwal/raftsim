/**
 * Randomised fault-injection scenario. One seed fully determines a run:
 * client load, crashes, restarts, partitions, and network misbehaviour.
 *
 * Safety is checked continuously while faults are active. At the end, once
 * every node is back and the network is healed, the cluster must elect a
 * leader, commit a final write, and converge on one state, and everything the
 * clients observed along the way must be linearizable.
 */
import { AppendClient, RegisterClient } from "./clients.ts";
import { Cluster, type NetworkConfig } from "./cluster.ts";
import { History } from "./history.ts";
import { InvariantViolation, sameEntry } from "./invariants.ts";
import { checkLinearizable } from "./linearizability.ts";
import type { NodeId, RaftConfig, RaftNode } from "./raft.ts";
import { Rng } from "./rng.ts";

export interface ChaosOptions {
  readonly seed: number;
  readonly size?: number;
  /** Length of the faulty phase, in ticks. */
  readonly ticks?: number;
  readonly network?: Partial<NetworkConfig>;
  readonly raft?: Partial<RaftConfig>;
  /** Clients issuing session-tagged appends, one outstanding request each. */
  readonly clients?: number;
  /** Clients reading (via ReadIndex) and overwriting shared keys. */
  readonly readers?: number;
  /**
   * DELIBERATELY UNSAFE. Clients still retry but send no session, so the
   * state machine cannot recognise duplicates. Exists so tests can show the
   * exactly-once check catches double-applied retries.
   */
  readonly unsafeNoSessions?: boolean;
  /** Also ask the leader to hand over to a random node now and then. */
  readonly transfers?: boolean;
  /**
   * Also change the membership now and then: add a fresh or previously removed
   * server, or remove a current one (possibly the leader), one at a time.
   */
  readonly membership?: boolean;
  readonly trace?: (line: string) => void;
}

export interface ChaosReport {
  readonly seed: number;
  readonly ticks: number;
  readonly terms: number;
  readonly committed: number;
  readonly proposals: number;
  /** Session requests acknowledged, and re-proposals the clients made for them. */
  readonly requests: number;
  readonly retries: number;
  /** Reads answered, and operations in the history checked for linearizability. */
  readonly reads: number;
  readonly operations: number;
  /** Highest compacted index, and InstallSnapshot messages delivered; 0 without compaction. */
  readonly compacted: number;
  readonly installs: number;
  readonly crashes: number;
  readonly partitions: number;
  /** Leadership transfers a leader agreed to start. */
  readonly transfers: number;
  /** Membership changes a leader accepted, and the voters at the end. */
  readonly configChanges: number;
  readonly finalMembers: readonly NodeId[];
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

/**
 * Every acknowledged request must be in the final state exactly once, and
 * each client's requests must appear in the order it issued them.
 */
function checkExactlyOnce(value: string, clients: readonly AppendClient[]): void {
  const tokens = value.split(";").filter((t) => t !== "").map((t) => `${t};`);
  const seen = new Map<string, number>();
  for (const t of tokens) seen.set(t, (seen.get(t) ?? 0) + 1);
  for (const [t, n] of seen) {
    if (n > 1) throw new InvariantViolation("ExactlyOnce", `request ${t} was applied ${n} times`);
  }
  for (const c of clients) {
    for (const t of c.acked) {
      if (!seen.has(t)) throw new InvariantViolation("ExactlyOnce", `acknowledged request ${t} is missing`);
    }
    const order = tokens.filter((t) => t.startsWith(`${c.name}.`));
    if (order.join("") !== c.acked.join("")) {
      throw new InvariantViolation("ExactlyOnce", `client ${c.name} requests applied out of order`);
    }
  }
}

function checkHistory(history: History): void {
  const result = checkLinearizable(history.records);
  if (result.ok) return;
  const { client, op, output } = result.stuckOn;
  const what = op.kind === "get" ? `get(${op.key}) -> ${output ?? "<absent>"}` : `${op.kind}(${op.key}, ${op.value})`;
  throw new InvariantViolation(
    "Linearizability",
    `key ${result.key}: no valid order includes ${what} by ${client} ` +
      `after ${result.longestPrefix.length} linearized operations`,
  );
}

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
  let proposals = 0;
  let crashes = 0;
  let partitions = 0;
  let transfers = 0;
  let configChanges = 0;
  let writeId = 0;
  const memberRng = new Rng(opts.seed * 15_485_863 + 5);
  const clientRng = new Rng(opts.seed * 104_729 + 3);
  const history = new History();
  const withSession = opts.unsafeNoSessions !== true;
  const appenders = Array.from({ length: opts.clients ?? 3 }, (_, i) => new AppendClient(`c${i + 1}`, history, withSession));
  const readers = Array.from(
    { length: opts.readers ?? 3 },
    (_, i) => new RegisterClient(`q${i + 1}`, history, withSession, clientRng),
  );
  const clients = [...appenders, ...readers];
  const pollClients = (): void => {
    for (const c of clients) {
      c.poll(cluster);
      if (c.idle && clientRng.chance(0.5)) c.issue();
    }
  };

  /** Crash budget: a majority of every configuration that may be in force must stay up. */
  const maxDown = (): number => {
    const view = cluster.leader()?.members ?? cluster.checker.committedConfig;
    return Math.floor((Math.min(view.length, cluster.checker.committedConfig.length) - 1) / 2);
  };

  const changeMembership = (): void => {
    const leader = cluster.leader();
    if (leader === null) return;
    const members = leader.members;
    const outside = cluster.ids.filter((id) => !members.includes(id));
    const add = members.length <= 3 || (members.length < 7 && memberRng.chance(0.5));
    let result;
    if (add && opts.raft?.unsafeMultiServerChanges === true) {
      // The unsafe mode jumps by two servers at once, which the checker must report.
      result = leader.proposeConfig([...members, cluster.spawn(), cluster.spawn()]);
    } else if (add) {
      // A server that was removed earlier comes back with its old state; otherwise a brand new one joins.
      const returning = outside.length > 0 && (memberRng.chance(0.6) || cluster.ids.length >= size + 5);
      const id = returning ? memberRng.pick(outside) : cluster.spawn();
      result = leader.addServer(id);
      if (!result.ok && !returning) cluster.crash(id);
    } else {
      result = leader.removeServer(memberRng.pick(members));
    }
    if (result.ok) configChanges++;
  };

  const propose = (): void => {
    const id = `w${++writeId}`;
    const r = cluster.propose({ kind: "set", key: `k${rng.int(0, 8)}`, value: id, id });
    if (r.ok) proposals++;
  };

  while (cluster.now < ticks) {
    cluster.runFor(rng.int(100, 600));
    pollClients();
    if (opts.membership === true && memberRng.chance(0.15)) changeMembership();
    const down = cluster.ids.filter((id) => !cluster.isUp(id));
    const roll = rng.next();
    if (roll < 0.35) {
      for (let i = rng.int(1, 6); i > 0; i--) propose();
    } else if (roll < 0.5) {
      if (down.length < maxDown()) {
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
    } else if (opts.transfers === true) {
      if (cluster.leader()?.transferLeadership(rng.pick(cluster.ids)) === true) transfers++;
    }
  }

  // ---- recovery & liveness -------------------------------------------------
  cluster.heal();
  for (const id of cluster.ids) if (!cluster.isUp(id)) cluster.restart(id);

  const finalId = `final-${opts.seed}`;
  const converged = (): boolean => {
    const leader = cluster.leader();
    if (leader === null) return false;
    // Wait for the last membership change to finish: every voter must be up and caught up.
    const voters = leader.members.map((id) => cluster.node(id));
    if (leader.members.join() !== cluster.checker.committedConfig.join()) return false;
    // A write accepted by a leader that is then deposed may be discarded
    // (it was never committed), so a client must retry against the new leader.
    // Once applied it may be compacted out of the log, so ask the state first.
    const applied = leader.kv.get("final") === finalId;
    const inLog = leader.log.entries().some((e) => e.command.kind === "set" && e.command.id === finalId);
    // A leader also needs an entry of its own term before it can commit or
    // serve reads; the unsafe commit mode appends no no-op, so write again.
    if ((!applied && !inLog) || leader.log.lastTerm !== leader.term) {
      leader.propose({ kind: "set", key: "final", value: finalId, id: finalId });
      return false;
    }
    if (!applied) return false;
    for (const c of clients) c.poll(cluster);
    if (!clients.every((c) => c.idle)) return false;
    return voters.every((n) => n !== null && n.lastApplied === leader.commitIndex && n.term === leader.term);
  };
  if (!cluster.runUntil(converged, 20_000)) {
    const state = cluster
      .upNodes()
      .map((n) => `n${n.id}:${n.role}/t${n.term}/c${n.commitIndex}/a${n.lastApplied}/len${n.lastLogIndex}/m[${n.members}]`)
      .join(" ");
    throw new LivenessFailure(`cluster did not converge within 20000 ticks after healing (${state})`);
  }

  // Every node must have reached an identical state machine...
  const finalMembers = (cluster.leader() as RaftNode).members;
  const nodes = finalMembers.map((id) => cluster.node(id) as RaftNode);
  const reference = JSON.stringify(nodes[0]?.kv.entries() ?? []);
  for (const n of nodes) {
    if (JSON.stringify(n.kv.entries()) !== reference) {
      throw new LivenessFailure(`node ${n.id} state machine diverged after convergence`);
    }
  }
  // ...every client request took effect exactly once...
  checkExactlyOnce(nodes[0]?.kv.get("log") ?? "", appenders);
  // ...everything clients saw has a consistent real-time order...
  checkHistory(history);
  // ...and no committed entry may have been lost anywhere. Compacted ones
  // live on in snapshots, which were checked against a replay when loaded.
  for (const [index, entry] of cluster.checker.committed) {
    for (const id of finalMembers) {
      const log = cluster.logOf(id);
      if (index <= log.snapshotIndex) continue;
      const mine = log.get(index);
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
    requests: appenders.reduce((a, c) => a + c.acked.length, 0),
    retries: clients.reduce((a, c) => a + c.retries, 0),
    reads: readers.reduce((a, c) => a + c.reads, 0),
    operations: history.records.length,
    compacted: cluster.compactedIndex,
    installs: cluster.installsDelivered,
    crashes,
    partitions,
    transfers,
    configChanges,
    finalMembers,
    messages: cluster.messagesSent,
  };
}
