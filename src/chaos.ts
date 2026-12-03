/**
 * Randomised fault-injection scenario. One seed fully determines a run:
 * client load, crashes, restarts, partitions, and network misbehaviour.
 *
 * Safety is checked continuously while faults are active. Liveness is checked
 * at the end: once every node is back and the network is healed, the cluster
 * must elect a leader, commit a final write, and converge on one state.
 */
import { Cluster, type NetworkConfig } from "./cluster.ts";
import { InvariantViolation, sameEntry } from "./invariants.ts";
import type { Command, NodeId, RaftConfig } from "./raft.ts";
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
  /**
   * DELIBERATELY UNSAFE. Clients still retry but send no session, so the
   * state machine cannot recognise duplicates. Exists so tests can show the
   * exactly-once check catches double-applied retries.
   */
  readonly unsafeNoSessions?: boolean;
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

/**
 * A client with at most one outstanding request. It re-proposes the request
 * every time it is polled until the current leader has applied it, which is
 * how a real client behaves when it cannot tell a lost write from a slow one.
 */
class SessionClient {
  readonly name: string;
  readonly #withSession: boolean;
  #seq = 0;
  #pending: Exclude<Command, { kind: "noop" }> | null = null;
  #proposed = false;
  /** Every token this client was told succeeded, in order. */
  readonly acked: string[] = [];
  retries = 0;

  constructor(name: string, withSession: boolean) {
    this.name = name;
    this.#withSession = withSession;
  }

  get idle(): boolean {
    return this.#pending === null;
  }

  issue(): void {
    if (this.#pending !== null) throw new Error("client already has a request outstanding");
    const seq = ++this.#seq;
    const token = `${this.name}.${seq};`;
    this.#pending = {
      kind: "append",
      key: "log",
      value: token,
      id: `${this.name}-${seq}`,
      ...(this.#withSession && { session: { client: this.name, seq } }),
    };
    this.#proposed = false;
  }

  poll(cluster: Cluster): void {
    const cmd = this.#pending;
    if (cmd === null) return;
    const leader = cluster.leader();
    if (leader === null) return;
    // Acknowledge once the request is applied on the leader the client reached.
    const applied = leader.log.findIndex((e) => e.command.kind !== "noop" && e.command.id === cmd.id);
    if (applied >= 0 && applied < leader.lastApplied) {
      this.acked.push(cmd.value);
      this.#pending = null;
      return;
    }
    if (leader.propose(cmd).ok) {
      if (this.#proposed) this.retries++;
      this.#proposed = true;
    }
  }
}

/**
 * Every acknowledged request must be in the final state exactly once, and
 * each client's requests must appear in the order it issued them.
 */
function checkExactlyOnce(value: string, clients: readonly SessionClient[]): void {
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
  const clientRng = new Rng(opts.seed * 104_729 + 3);
  const clients = Array.from(
    { length: opts.clients ?? 3 },
    (_, i) => new SessionClient(`c${i + 1}`, opts.unsafeNoSessions !== true),
  );
  const pollClients = (): void => {
    for (const c of clients) {
      c.poll(cluster);
      if (c.idle && clientRng.chance(0.5)) c.issue();
    }
  };

  const propose = (): void => {
    const id = `w${++writeId}`;
    const r = cluster.propose({ kind: "set", key: `k${rng.int(0, 8)}`, value: id, id });
    if (r.ok) proposals++;
  };

  while (cluster.now < ticks) {
    cluster.runFor(rng.int(100, 600));
    pollClients();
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
    for (const c of clients) c.poll(cluster);
    if (!clients.every((c) => c.idle)) return false;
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
  const reference = JSON.stringify(nodes[0]?.kv.entries() ?? []);
  for (const n of nodes) {
    if (JSON.stringify(n.kv.entries()) !== reference) {
      throw new LivenessFailure(`node ${n.id} state machine diverged after convergence`);
    }
  }
  // ...every client request took effect exactly once...
  checkExactlyOnce(nodes[0]?.kv.get("log") ?? "", clients);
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
    requests: clients.reduce((a, c) => a + c.acked.length, 0),
    retries: clients.reduce((a, c) => a + c.retries, 0),
    crashes,
    partitions,
    messages: cluster.messagesSent,
  };
}
