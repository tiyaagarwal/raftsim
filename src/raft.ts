/**
 * A Raft node: leader election, log replication and commitment, as described
 * in "In Search of an Understandable Consensus Algorithm" (Ongaro & Ousterhout).
 *
 * The node is a pure state machine driven by its Host: it never reads a clock,
 * touches the network or draws randomness except through the Host interface.
 * That is what lets the simulator run it deterministically.
 */
import { InvariantViolation } from "./invariants.ts";
import { KvStore } from "./kv.ts";
import type { Cancel } from "./sim.ts";

export type NodeId = number;

/**
 * Identifies a client request for exactly-once execution: a client numbers its
 * requests 1, 2, 3, ... and has at most one outstanding at a time, retrying it
 * (with the same number) until it sees the result.
 */
export interface Session {
  readonly client: string;
  readonly seq: number;
}

export type Command =
  | { readonly kind: "noop" }
  | {
      readonly kind: "set" | "append";
      readonly key: string;
      readonly value: string;
      readonly id: string;
      readonly session?: Session;
    };

export interface Entry {
  readonly term: number;
  readonly command: Command;
}

/**
 * State that must survive a crash. The simulator hands the same object to a
 * restarted node, which models a synchronous write to stable storage before the
 * node replies to any RPC.
 */
export interface PersistentState {
  currentTerm: number;
  votedFor: NodeId | null;
  log: Entry[];
}

export interface RequestVote {
  readonly type: "RequestVote";
  readonly term: number;
  readonly candidate: NodeId;
  readonly lastLogIndex: number;
  readonly lastLogTerm: number;
}

export interface RequestVoteReply {
  readonly type: "RequestVoteReply";
  readonly term: number;
  readonly from: NodeId;
  readonly granted: boolean;
}

export interface AppendEntries {
  readonly type: "AppendEntries";
  readonly term: number;
  readonly leader: NodeId;
  readonly prevLogIndex: number;
  readonly prevLogTerm: number;
  readonly entries: readonly Entry[];
  readonly leaderCommit: number;
}

export interface AppendEntriesReply {
  readonly type: "AppendEntriesReply";
  readonly term: number;
  readonly from: NodeId;
  readonly success: boolean;
  /** On success: highest index known to match the leader's log. */
  readonly matchIndex: number;
  /** On failure: index the leader should retry from (fast log backtracking). */
  readonly hint: number;
}

export type Message = RequestVote | RequestVoteReply | AppendEntries | AppendEntriesReply;

export interface Host {
  random(): number;
  send(to: NodeId, msg: Message): void;
  setTimer(delay: number, fn: () => void): Cancel;
  onLeader?(node: NodeId, term: number, log: readonly Entry[]): void;
  onCommit?(node: NodeId, index: number, entry: Entry): void;
  onApply?(node: NodeId, index: number, entry: Entry): void;
}

export interface RaftConfig {
  readonly electionTimeoutMin: number;
  readonly electionTimeoutMax: number;
  readonly heartbeatInterval: number;
  /** Maximum entries per AppendEntries message. */
  readonly maxBatch: number;
  /**
   * DELIBERATELY UNSAFE. Lets a leader commit entries from earlier terms by
   * counting replicas (and drops the election no-op that would otherwise mask
   * it), which the Raft paper (section 5.4.2, figure 8) shows can lose
   * committed data. Exists only so the fuzzer can demonstrate that it
   * catches this class of bug.
   */
  readonly unsafeCommitPreviousTerms: boolean;
}

export const DEFAULT_RAFT_CONFIG: RaftConfig = Object.freeze({
  electionTimeoutMin: 150,
  electionTimeoutMax: 300,
  heartbeatInterval: 50,
  maxBatch: 64,
  unsafeCommitPreviousTerms: false,
});

export type Role = "follower" | "candidate" | "leader";

export type ProposeResult =
  | { readonly ok: true; readonly index: number; readonly term: number }
  | { readonly ok: false; readonly leaderHint: NodeId | null };

export class RaftNode {
  readonly id: NodeId;
  readonly kv = new KvStore();

  readonly #peers: readonly NodeId[];
  readonly #state: PersistentState;
  readonly #host: Host;
  readonly #config: RaftConfig;

  #role: Role = "follower";
  #leaderId: NodeId | null = null;
  #commitIndex = 0;
  #lastApplied = 0;
  #votes = new Set<NodeId>();
  readonly #nextIndex = new Map<NodeId, number>();
  readonly #matchIndex = new Map<NodeId, number>();
  #electionTimer: Cancel | null = null;
  #heartbeatTimer: Cancel | null = null;
  #stopped = false;

  constructor(id: NodeId, peers: readonly NodeId[], state: PersistentState, host: Host, config: RaftConfig) {
    if (peers.includes(id)) throw new Error("peers must not include the node itself");
    if (config.electionTimeoutMin <= config.heartbeatInterval) {
      throw new Error("election timeout must exceed the heartbeat interval");
    }
    this.id = id;
    this.#peers = [...peers];
    this.#state = state;
    this.#host = host;
    this.#config = config;
  }

  // ---- observers -----------------------------------------------------------

  get role(): Role {
    return this.#role;
  }
  get term(): number {
    return this.#state.currentTerm;
  }
  get leaderId(): NodeId | null {
    return this.#leaderId;
  }
  get commitIndex(): number {
    return this.#commitIndex;
  }
  get lastApplied(): number {
    return this.#lastApplied;
  }
  get log(): readonly Entry[] {
    return this.#state.log;
  }
  get lastLogIndex(): number {
    return this.#state.log.length;
  }

  // ---- lifecycle -----------------------------------------------------------

  start(): void {
    this.#resetElectionTimer();
  }

  /** Crash: drop all volatile state and never act again. */
  stop(): void {
    this.#stopped = true;
    this.#electionTimer?.();
    this.#heartbeatTimer?.();
    this.#electionTimer = null;
    this.#heartbeatTimer = null;
  }

  // ---- client interface ----------------------------------------------------

  propose(command: Command): ProposeResult {
    if (this.#stopped || this.#role !== "leader") return { ok: false, leaderHint: this.#leaderId };
    const term = this.#state.currentTerm;
    this.#state.log.push(Object.freeze({ term, command }));
    const index = this.lastLogIndex;
    for (const peer of this.#peers) this.#sendAppend(peer);
    this.#advanceCommit();
    return { ok: true, index, term };
  }

  // ---- message handling ----------------------------------------------------

  receive(msg: Message): void {
    if (this.#stopped) return;
    if (msg.term > this.#state.currentTerm) this.#becomeFollower(msg.term);
    switch (msg.type) {
      case "RequestVote":
        return this.#onRequestVote(msg);
      case "RequestVoteReply":
        return this.#onRequestVoteReply(msg);
      case "AppendEntries":
        return this.#onAppendEntries(msg);
      case "AppendEntriesReply":
        return this.#onAppendEntriesReply(msg);
    }
  }

  #onRequestVote(m: RequestVote): void {
    const s = this.#state;
    let granted = false;
    if (m.term === s.currentTerm && (s.votedFor === null || s.votedFor === m.candidate)) {
      const myLastTerm = this.#termAt(this.lastLogIndex);
      const upToDate =
        m.lastLogTerm > myLastTerm || (m.lastLogTerm === myLastTerm && m.lastLogIndex >= this.lastLogIndex);
      if (upToDate) {
        s.votedFor = m.candidate;
        granted = true;
        this.#resetElectionTimer();
      }
    }
    this.#host.send(m.candidate, { type: "RequestVoteReply", term: s.currentTerm, from: this.id, granted });
  }

  #onRequestVoteReply(m: RequestVoteReply): void {
    if (this.#role !== "candidate" || m.term !== this.#state.currentTerm || !m.granted) return;
    this.#votes.add(m.from);
    if (this.#votes.size >= this.#majority()) this.#becomeLeader();
  }

  #onAppendEntries(m: AppendEntries): void {
    const s = this.#state;
    const reject = (hint: number): void =>
      this.#host.send(m.leader, {
        type: "AppendEntriesReply",
        term: s.currentTerm,
        from: this.id,
        success: false,
        matchIndex: 0,
        hint,
      });

    if (m.term < s.currentTerm) return reject(0);

    // m.term === currentTerm: m.leader is the legitimate leader of this term.
    if (this.#role !== "follower") this.#becomeFollower(m.term);
    this.#leaderId = m.leader;
    this.#resetElectionTimer();

    if (m.prevLogIndex > this.lastLogIndex) return reject(this.lastLogIndex + 1);

    const localPrevTerm = this.#termAt(m.prevLogIndex);
    if (localPrevTerm !== m.prevLogTerm) {
      // Skip back over the whole conflicting term in one round trip.
      let i = m.prevLogIndex;
      while (i > this.#commitIndex + 1 && this.#termAt(i - 1) === localPrevTerm) i--;
      return reject(i);
    }

    for (let k = 0; k < m.entries.length; k++) {
      const index = m.prevLogIndex + 1 + k;
      const entry = m.entries[k] as Entry;
      if (index <= this.lastLogIndex) {
        if (this.#termAt(index) === entry.term) continue; // already have it (duplicate / reordered RPC)
        if (index <= this.#commitIndex) {
          throw new InvariantViolation(
            "StateMachineSafety",
            `node ${this.id} was asked to overwrite its committed index ${index}`,
          );
        }
        s.log.length = index - 1; // truncate the conflicting suffix
      }
      s.log.push(entry);
    }

    const matchIndex = m.prevLogIndex + m.entries.length;
    if (m.leaderCommit > this.#commitIndex) {
      this.#setCommitIndex(Math.min(m.leaderCommit, matchIndex));
    }
    this.#host.send(m.leader, {
      type: "AppendEntriesReply",
      term: s.currentTerm,
      from: this.id,
      success: true,
      matchIndex,
      hint: 0,
    });
  }

  #onAppendEntriesReply(m: AppendEntriesReply): void {
    if (this.#role !== "leader" || m.term !== this.#state.currentTerm) return;
    const match = this.#matchIndex.get(m.from) ?? 0;
    const next = this.#nextIndex.get(m.from) ?? this.lastLogIndex + 1;
    if (m.success) {
      if (m.matchIndex > match) {
        this.#matchIndex.set(m.from, m.matchIndex);
        this.#nextIndex.set(m.from, Math.max(next, m.matchIndex + 1));
        this.#advanceCommit();
      }
      if ((this.#nextIndex.get(m.from) ?? 0) <= this.lastLogIndex) this.#sendAppend(m.from);
      return;
    }
    // Rejected: back off, but never below what the follower is known to hold.
    const backedOff = Math.max(match + 1, Math.min(next - 1, m.hint > 0 ? m.hint : next - 1), 1);
    this.#nextIndex.set(m.from, backedOff);
    this.#sendAppend(m.from);
  }

  // ---- role transitions ----------------------------------------------------

  #startElection(): void {
    this.#electionTimer = null;
    if (this.#role === "leader") return;
    const s = this.#state;
    s.currentTerm++;
    s.votedFor = this.id;
    this.#role = "candidate";
    this.#leaderId = null;
    this.#votes = new Set([this.id]);
    this.#resetElectionTimer();
    if (this.#votes.size >= this.#majority()) return this.#becomeLeader();
    const lastLogIndex = this.lastLogIndex;
    const lastLogTerm = this.#termAt(lastLogIndex);
    for (const peer of this.#peers) {
      this.#host.send(peer, { type: "RequestVote", term: s.currentTerm, candidate: this.id, lastLogIndex, lastLogTerm });
    }
  }

  #becomeFollower(term: number): void {
    const s = this.#state;
    if (term > s.currentTerm) {
      s.currentTerm = term;
      s.votedFor = null;
    }
    const wasLeader = this.#role === "leader";
    this.#role = "follower";
    if (wasLeader) {
      this.#leaderId = null;
      this.#heartbeatTimer?.();
      this.#heartbeatTimer = null;
    }
    if (this.#electionTimer === null) this.#resetElectionTimer();
  }

  #becomeLeader(): void {
    this.#role = "leader";
    this.#leaderId = this.id;
    this.#electionTimer?.();
    this.#electionTimer = null;
    for (const peer of this.#peers) {
      this.#nextIndex.set(peer, this.lastLogIndex + 1);
      this.#matchIndex.set(peer, 0);
    }
    // A no-op in the new term lets the leader commit entries left over from
    // earlier terms (it may only count replicas of current-term entries).
    // The unsafe mode skips it to reproduce the paper's figure-8 setup.
    if (!this.#config.unsafeCommitPreviousTerms) {
      this.#state.log.push(Object.freeze({ term: this.#state.currentTerm, command: { kind: "noop" } as const }));
    }
    this.#host.onLeader?.(this.id, this.#state.currentTerm, this.#state.log);
    this.#broadcastAppend();
    this.#advanceCommit();
  }

  // ---- replication ---------------------------------------------------------

  #broadcastAppend(): void {
    for (const peer of this.#peers) this.#sendAppend(peer);
    this.#heartbeatTimer?.();
    this.#heartbeatTimer = this.#setTimer(this.#config.heartbeatInterval, () => {
      this.#heartbeatTimer = null;
      if (this.#role === "leader") this.#broadcastAppend();
    });
  }

  #sendAppend(peer: NodeId): void {
    const next = this.#nextIndex.get(peer) ?? this.lastLogIndex + 1;
    const prevLogIndex = next - 1;
    this.#host.send(peer, {
      type: "AppendEntries",
      term: this.#state.currentTerm,
      leader: this.id,
      prevLogIndex,
      prevLogTerm: this.#termAt(prevLogIndex),
      entries: this.#state.log.slice(prevLogIndex, prevLogIndex + this.#config.maxBatch),
      leaderCommit: this.#commitIndex,
    });
  }

  #advanceCommit(): void {
    const term = this.#state.currentTerm;
    for (let n = this.lastLogIndex; n > this.#commitIndex; n--) {
      if (this.#termAt(n) !== term && !this.#config.unsafeCommitPreviousTerms) break;
      let replicas = 1; // self
      for (const peer of this.#peers) if ((this.#matchIndex.get(peer) ?? 0) >= n) replicas++;
      if (replicas >= this.#majority()) {
        this.#setCommitIndex(n);
        return;
      }
    }
  }

  #setCommitIndex(index: number): void {
    if (index <= this.#commitIndex) return;
    for (let i = this.#commitIndex + 1; i <= index; i++) {
      this.#host.onCommit?.(this.id, i, this.#state.log[i - 1] as Entry);
    }
    this.#commitIndex = index;
    while (this.#lastApplied < this.#commitIndex) {
      this.#lastApplied++;
      const entry = this.#state.log[this.#lastApplied - 1] as Entry;
      this.kv.apply(entry.command);
      this.#host.onApply?.(this.id, this.#lastApplied, entry);
    }
  }

  // ---- helpers -------------------------------------------------------------

  #termAt(index: number): number {
    return index === 0 ? 0 : (this.#state.log[index - 1]?.term ?? -1);
  }

  #majority(): number {
    return Math.floor((this.#peers.length + 1) / 2) + 1;
  }

  #setTimer(delay: number, fn: () => void): Cancel {
    return this.#host.setTimer(delay, () => {
      if (!this.#stopped) fn();
    });
  }

  #resetElectionTimer(): void {
    this.#electionTimer?.();
    const { electionTimeoutMin: min, electionTimeoutMax: max } = this.#config;
    const delay = min + Math.floor(this.#host.random() * (max - min + 1));
    this.#electionTimer = this.#setTimer(delay, () => this.#startElection());
  }
}
