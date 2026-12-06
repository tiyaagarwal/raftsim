/**
 * Simulated clients. Like real ones they only learn what happened from
 * responses, and cannot tell a lost request from a slow one, so they retry.
 * Each has at most one operation outstanding and is driven by `poll`.
 */
import type { Cluster } from "./cluster.ts";
import type { History, Operation } from "./history.ts";
import type { Command, RaftNode } from "./raft.ts";
import type { Rng } from "./rng.ts";

type Write = Extract<Command, { kind: "set" | "append" }>;

/** A write that is re-proposed on every attempt until the current leader has applied it. */
class RetriedWrite {
  readonly command: Write;
  #proposed = false;
  retries = 0;

  constructor(command: Write) {
    this.command = command;
  }

  /** Returns true once the write is acknowledged. */
  attempt(cluster: Cluster): boolean {
    const leader = cluster.leader();
    if (leader === null) return false;
    if (this.#appliedOn(leader)) return true;
    if (leader.propose(this.command).ok) {
      if (this.#proposed) this.retries++;
      this.#proposed = true;
    }
    return false;
  }

  /** Whether the leader the client reached has applied the request. */
  #appliedOn(leader: RaftNode): boolean {
    const { session } = this.command;
    // The session table survives compaction; the log entry may not.
    if (session !== undefined) return leader.kv.lastSeq(session.client) >= session.seq;
    const at = leader.log.entries().findIndex((e) => (e.command.kind === "set" || e.command.kind === "append") && e.command.id === this.command.id);
    return at >= 0 && leader.log.firstIndex + at <= leader.lastApplied;
  }
}

abstract class Client {
  readonly name: string;
  readonly #history: History;
  readonly #withSession: boolean;
  #seq = 0;
  #retries = 0;
  protected write: { readonly request: RetriedWrite; readonly done: () => void } | null = null;

  constructor(name: string, history: History, withSession: boolean) {
    this.name = name;
    this.#history = history;
    this.#withSession = withSession;
  }

  get retries(): number {
    return this.#retries + (this.write?.request.retries ?? 0);
  }

  abstract get idle(): boolean;
  abstract issue(): void;
  abstract poll(cluster: Cluster): void;

  protected invoke(op: Operation): (output?: string) => void {
    return this.#history.invoke(this.name, op);
  }

  protected startWrite(kind: Write["kind"], key: string, value: (seq: number) => string): void {
    const seq = ++this.#seq;
    const command: Write = {
      kind,
      key,
      value: value(seq),
      id: `${this.name}-${seq}`,
      ...(this.#withSession && { session: { client: this.name, seq } }),
    };
    this.write = { request: new RetriedWrite(command), done: this.invoke({ kind, key, value: command.value }) };
  }

  /** Make progress on the outstanding write, returning its command if it was just acknowledged. */
  protected pollWrite(cluster: Cluster): Write | null {
    const w = this.write;
    if (w === null || !w.request.attempt(cluster)) return null;
    w.done();
    this.#retries += w.request.retries;
    this.write = null;
    return w.request.command;
  }
}

/** Appends unique tokens to one shared key, so a lost or doubled write stays visible. */
export class AppendClient extends Client {
  /** Every token this client was told succeeded, in order. */
  readonly acked: string[] = [];

  get idle(): boolean {
    return this.write === null;
  }

  issue(): void {
    if (!this.idle) throw new Error("client already has a request outstanding");
    this.startWrite("append", "log", (seq) => `${this.name}.${seq};`);
  }

  poll(cluster: Cluster): void {
    const acked = this.pollWrite(cluster);
    if (acked !== null) this.acked.push(acked.value);
  }
}

/**
 * Reads and overwrites a few shared keys, feeding the linearizability check.
 * It leaves the append key alone: checking reads of a value that records the
 * whole order of concurrent appends makes the search exponential, and the
 * exactly-once check already covers that key.
 */
export class RegisterClient extends Client {
  static readonly KEYS: readonly string[] = ["r0", "r1"];
  readonly #rng: Rng;
  #read: { readonly key: string; readonly done: (output?: string) => void } | null = null;
  /** Reads that were answered. */
  reads = 0;

  constructor(name: string, history: History, withSession: boolean, rng: Rng) {
    super(name, history, withSession);
    this.#rng = rng;
  }

  get idle(): boolean {
    return this.write === null && this.#read === null;
  }

  issue(): void {
    if (!this.idle) throw new Error("client already has a request outstanding");
    if (this.#rng.chance(0.6)) {
      const key = this.#rng.pick(RegisterClient.KEYS);
      this.#read = { key, done: this.invoke({ kind: "get", key }) };
    } else {
      this.startWrite("set", this.#rng.pick(RegisterClient.KEYS), (seq) => `${this.name}=${seq}`);
    }
  }

  poll(cluster: Cluster): void {
    this.pollWrite(cluster);
    const read = this.#read;
    if (read === null) return;
    // A client may have a stale idea of who leads, so it can reach any node
    // that still believes it is the leader, including a deposed one.
    const claimants = cluster.upNodes().filter((n) => n.role === "leader");
    if (claimants.length === 0) return;
    const node = this.#rng.pick(claimants);
    node.read((result) => {
      // An earlier attempt may already have been answered.
      if (!result.ok || this.#read !== read) return;
      this.#read = null;
      this.reads++;
      read.done(node.kv.get(read.key));
    });
  }
}
