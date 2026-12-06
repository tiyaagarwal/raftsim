/**
 * A simulated Raft cluster: nodes, a lossy/reordering/duplicating network,
 * crashes with persistent storage, partitions, and an online safety checker.
 */
import { SafetyChecker } from "./invariants.ts";
import { RaftLog } from "./log.ts";
import {
  DEFAULT_RAFT_CONFIG,
  RaftNode,
  type Command,
  type Entry,
  type Host,
  type Message,
  type NodeId,
  type PersistentState,
  type ProposeResult,
  type RaftConfig,
} from "./raft.ts";
import { Rng } from "./rng.ts";
import { Simulator } from "./sim.ts";

export interface NetworkConfig {
  /** Inclusive bounds on one-way message delay, in ticks. */
  readonly minDelay: number;
  readonly maxDelay: number;
  readonly dropRate: number;
  readonly duplicateRate: number;
}

export const DEFAULT_NETWORK: NetworkConfig = Object.freeze({
  minDelay: 1,
  maxDelay: 20,
  dropRate: 0,
  duplicateRate: 0,
});

export interface ClusterOptions {
  readonly size: number;
  readonly seed: number;
  readonly network?: Partial<NetworkConfig>;
  readonly raft?: Partial<RaftConfig>;
  /** Run the O(n²) log-matching check every this many delivered messages. */
  readonly checkEvery?: number;
  readonly trace?: (line: string) => void;
}

export class Cluster {
  readonly sim = new Simulator();
  readonly rng: Rng;
  /** Every node that has ever been part of the cluster, including removed ones, in creation order. */
  readonly ids: NodeId[];
  readonly checker: SafetyChecker;
  readonly network: NetworkConfig;
  readonly raftConfig: RaftConfig;

  readonly #storage = new Map<NodeId, PersistentState>();
  readonly #nodes = new Map<NodeId, RaftNode | null>();
  readonly #group = new Map<NodeId, number>();
  readonly #checkEvery: number;
  readonly #trace: ((line: string) => void) | undefined;
  #delivered = 0;
  #messagesSent = 0;
  #installsDelivered = 0;
  #compactedIndex = 0;

  constructor(opts: ClusterOptions) {
    if (!Number.isInteger(opts.size) || opts.size < 1) throw new RangeError("cluster size must be >= 1");
    this.rng = new Rng(opts.seed);
    this.network = { ...DEFAULT_NETWORK, ...opts.network };
    this.raftConfig = { ...DEFAULT_RAFT_CONFIG, ...opts.raft };
    this.#checkEvery = opts.checkEvery ?? 50;
    this.#trace = opts.trace;
    this.ids = Array.from({ length: opts.size }, (_, i) => i + 1);
    this.checker = new SafetyChecker(this.ids);
    for (const id of this.ids) {
      this.#storage.set(id, {
        currentTerm: 0,
        votedFor: null,
        log: new RaftLog(),
        snapshot: null,
        initialMembers: [...this.ids],
        snapshotMembers: null,
      });
      this.#startNode(id);
    }
  }

  // ---- observers -----------------------------------------------------------

  get now(): number {
    return this.sim.now;
  }

  get messagesSent(): number {
    return this.#messagesSent;
  }

  /** InstallSnapshot messages that reached a live node. */
  get installsDelivered(): number {
    return this.#installsDelivered;
  }

  /** Highest index any node has folded into a snapshot. */
  get compactedIndex(): number {
    return this.#compactedIndex;
  }

  node(id: NodeId): RaftNode | null {
    return this.#nodes.get(id) ?? null;
  }

  isUp(id: NodeId): boolean {
    return this.node(id) !== null;
  }

  upNodes(): RaftNode[] {
    return this.ids.map((id) => this.node(id)).filter((n): n is RaftNode => n !== null);
  }

  /** The live leader with the highest term, if any. */
  leader(): RaftNode | null {
    let best: RaftNode | null = null;
    for (const n of this.upNodes()) {
      if (n.role === "leader" && (best === null || n.term > best.term)) best = n;
    }
    return best;
  }

  /** Persistent log of a node, readable even while it is down. */
  logOf(id: NodeId): RaftLog {
    return (this.#storage.get(id) as PersistentState).log;
  }

  // ---- control -------------------------------------------------------------

  propose(command: Command): ProposeResult & { readonly node: NodeId | null } {
    const leader = this.leader();
    if (leader === null) return { ok: false, leaderHint: null, node: null };
    return { ...leader.propose(command), node: leader.id };
  }

  /**
   * Bring up a new, empty node that knows nobody and cannot campaign. It joins
   * the voting membership only when a leader commits a configuration naming it
   * (`leader.addServer(id)`); until then it just receives replication.
   */
  spawn(): NodeId {
    const id = Math.max(...this.ids) + 1;
    this.ids.push(id);
    this.#storage.set(id, {
      currentTerm: 0,
      votedFor: null,
      log: new RaftLog(),
      snapshot: null,
      initialMembers: [],
      snapshotMembers: null,
    });
    this.#startNode(id);
    this.#log(`n${id} spawned`);
    return id;
  }

  /** The membership according to the live leader, or null if there is none. */
  members(): readonly NodeId[] | null {
    return this.leader()?.members ?? null;
  }

  crash(id: NodeId): void {
    const node = this.node(id);
    if (node === null) throw new Error(`node ${id} is already down`);
    node.stop();
    this.#nodes.set(id, null);
    this.#log(`n${id} crashed`);
  }

  restart(id: NodeId): void {
    if (this.isUp(id)) throw new Error(`node ${id} is already up`);
    this.#startNode(id);
    this.#log(`n${id} restarted`);
  }

  /** Split the network; nodes left out of every group are isolated. */
  partition(...groups: readonly (readonly NodeId[])[]): void {
    this.#group.clear();
    groups.forEach((g, i) => g.forEach((id) => this.#group.set(id, i)));
    let next = groups.length;
    for (const id of this.ids) if (!this.#group.has(id)) this.#group.set(id, next++);
    this.#log(`partition ${groups.map((g) => `[${g.join(",")}]`).join(" ")}`);
  }

  heal(): void {
    this.#group.clear();
    this.#log("network healed");
  }

  runFor(ticks: number): void {
    this.sim.runUntil(this.sim.now + ticks);
    this.checkLogs();
  }

  /** Advance in small steps until `pred` holds; returns false on timeout. */
  runUntil(pred: () => boolean, maxTicks: number, step = 10): boolean {
    const deadline = this.sim.now + maxTicks;
    while (!pred()) {
      if (this.sim.now >= deadline) return false;
      this.sim.runUntil(Math.min(deadline, this.sim.now + step));
    }
    this.checkLogs();
    return true;
  }

  checkLogs(): void {
    const logs = new Map<NodeId, RaftLog>();
    for (const id of this.ids) logs.set(id, this.logOf(id));
    this.checker.checkLogs(logs);
  }

  // ---- internals -----------------------------------------------------------

  #startNode(id: NodeId): void {
    const peers = ((this.#storage.get(id) as PersistentState).initialMembers ?? []).filter((p) => p !== id);
    const node = new RaftNode(id, peers, this.#storage.get(id) as PersistentState, this.#host(id), this.raftConfig);
    this.#nodes.set(id, node);
    this.checker.nodeStarted(id);
    node.start();
  }

  #host(id: NodeId): Host {
    return {
      random: () => this.rng.next(),
      send: (to, msg) => this.#send(id, to, msg),
      setTimer: (delay, fn) => this.sim.schedule(delay, fn),
      onLeader: (node, term, log, election) => {
        this.#log(`n${node} became leader of term ${term}`);
        this.checker.leaderElected(node, term, log, election);
      },
      onCommit: (node, index, entry) => this.checker.entryCommitted(node, index, entry),
      onApply: (node, index, entry) => this.checker.entryApplied(node, index, entry),
      onSnapshot: (node, index, snapshot) => {
        this.#log(`n${node} snapshot at index ${index}`);
        this.#compactedIndex = Math.max(this.#compactedIndex, index);
        this.checker.snapshotLoaded(node, index, snapshot);
      },
    };
  }

  #connected(a: NodeId, b: NodeId): boolean {
    return this.#group.size === 0 || this.#group.get(a) === this.#group.get(b);
  }

  #send(from: NodeId, to: NodeId, msg: Message): void {
    this.#messagesSent++;
    const net = this.network;
    if (!this.#connected(from, to) || this.rng.chance(net.dropRate)) return;
    const copies = this.rng.chance(net.duplicateRate) ? 2 : 1;
    for (let c = 0; c < copies; c++) {
      const delay = this.rng.int(net.minDelay, net.maxDelay + 1);
      this.sim.schedule(delay, () => this.#deliver(from, to, msg));
    }
  }

  #deliver(from: NodeId, to: NodeId, msg: Message): void {
    // A partition that forms while a message is in flight also cuts it off.
    if (!this.#connected(from, to)) return;
    const node = this.node(to);
    if (node === null) return;
    if (msg.type === "InstallSnapshot") this.#installsDelivered++;
    node.receive(msg);
    if (++this.#delivered % this.#checkEvery === 0) this.checkLogs();
  }

  #log(line: string): void {
    this.#trace?.(`[t=${String(this.sim.now).padStart(6)}] ${line}`);
  }
}
