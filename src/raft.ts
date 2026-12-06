/**
 * A Raft node: leader election, log replication and commitment, as described
 * in "In Search of an Understandable Consensus Algorithm" (Ongaro & Ousterhout).
 *
 * The node is a pure state machine driven by its Host: it never reads a clock,
 * touches the network or draws randomness except through the Host interface.
 * That is what lets the simulator run it deterministically.
 */
import { InvariantViolation, type Election } from "./invariants.ts";
import { KvStore, type KvSnapshot } from "./kv.ts";
import type { RaftLog } from "./log.ts";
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
  /**
   * Replaces the cluster's voting membership (Raft thesis, chapter 4). Takes
   * effect on every node as soon as the entry is in its log, committed or not.
   * It may add or remove at most one voter relative to the configuration it
   * follows, which is what keeps any two consecutive majorities overlapping.
   */
  | { readonly kind: "config"; readonly members: readonly NodeId[] }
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
  log: RaftLog;
  /** The state machine as of `log.snapshotIndex`; null until the first compaction. */
  snapshot: KvSnapshot | null;
  /**
   * The voting members before any configuration entry: the cluster the node
   * was created in, or none at all for a node that joins later and learns the
   * membership from its leader. Defaults to the node and its constructor peers.
   */
  initialMembers?: readonly NodeId[];
  /** The membership as of `log.snapshotIndex`; null until the first compaction. */
  snapshotMembers?: readonly NodeId[] | null;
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
  /** Latest read round the leader has started; the follower echoes it back. */
  readonly readRound: number;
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
  /** Copied from the request, so the leader knows which reads this reply confirms. */
  readonly readRound: number;
}

/**
 * Sent instead of AppendEntries to a follower that needs entries the leader has
 * compacted away. The whole snapshot travels in one message. The follower
 * answers with an ordinary AppendEntriesReply.
 */
export interface InstallSnapshot {
  readonly type: "InstallSnapshot";
  readonly term: number;
  readonly leader: NodeId;
  readonly lastIncludedIndex: number;
  readonly lastIncludedTerm: number;
  readonly snapshot: KvSnapshot;
  /** The membership as of `lastIncludedIndex`. */
  readonly members: readonly NodeId[];
  readonly readRound: number;
}

/**
 * Asks whether the receiver would vote for the sender in term `term`, without
 * either side changing any state (Raft thesis, section 9.6).
 */
export interface PreVote {
  readonly type: "PreVote";
  /** The term the sender would campaign in: one past its current term. */
  readonly term: number;
  readonly candidate: NodeId;
  readonly lastLogIndex: number;
  readonly lastLogTerm: number;
}

export interface PreVoteReply {
  readonly type: "PreVoteReply";
  /** The responder's current term. */
  readonly term: number;
  readonly forTerm: number;
  readonly from: NodeId;
  readonly granted: boolean;
}

/**
 * Tells an up-to-date follower to campaign at once, handing it leadership
 * (Raft thesis, section 3.10).
 */
export interface TimeoutNow {
  readonly type: "TimeoutNow";
  readonly term: number;
  readonly leader: NodeId;
}

export type Message =
  | RequestVote
  | RequestVoteReply
  | AppendEntries
  | AppendEntriesReply
  | InstallSnapshot
  | PreVote
  | PreVoteReply
  | TimeoutNow;

export interface Host {
  random(): number;
  send(to: NodeId, msg: Message): void;
  setTimer(delay: number, fn: () => void): Cancel;
  onLeader?(node: NodeId, term: number, log: RaftLog, election?: Election): void;
  onCommit?(node: NodeId, index: number, entry: Entry): void;
  onApply?(node: NodeId, index: number, entry: Entry): void;
  /** The node's state machine was snapshotted, or replaced by a snapshot. */
  onSnapshot?(node: NodeId, index: number, snapshot: KvSnapshot): void;
}

export interface RaftConfig {
  readonly electionTimeoutMin: number;
  readonly electionTimeoutMax: number;
  readonly heartbeatInterval: number;
  /** Maximum entries per AppendEntries message. */
  readonly maxBatch: number;
  /**
   * How long a leader holds new entries to send them together, in ticks. 0 sends
   * every proposal at once, which is the lowest latency and the most messages.
   */
  readonly batchDelay: number;
  /** Snapshot and compact once this many applied entries are held in the log; 0 never compacts. */
  readonly snapshotThreshold: number;
  /**
   * Only start an election after a majority says it would vote for us, so a
   * node that was cut off cannot depose a working leader with its high term.
   */
  readonly preVote: boolean;
  /**
   * Make a leader step down when a majority has stopped answering it, so it
   * does not go on accepting requests that can never commit.
   */
  readonly checkQuorum: boolean;
  /**
   * DELIBERATELY UNSAFE. Lets a leader commit entries from earlier terms by
   * counting replicas (and drops the election no-op that would otherwise mask
   * it), which the Raft paper (section 5.4.2, figure 8) shows can lose
   * committed data. Exists only so the fuzzer can demonstrate that it
   * catches this class of bug.
   */
  readonly unsafeCommitPreviousTerms: boolean;
  /**
   * DELIBERATELY UNSAFE. Lets a leader answer reads from its local state
   * without confirming that it still leads, so a deposed leader that has not
   * heard the news returns stale data. Exists only so the linearizability
   * checker can be shown to catch it.
   */
  readonly unsafeLocalReads: boolean;
  /**
   * DELIBERATELY UNSAFE. Accepts a membership change of any size, and while
   * another is still uncommitted. Two majorities from successive configurations
   * can then be disjoint. Exists so the configuration checker can be shown to
   * catch it.
   */
  readonly unsafeMultiServerChanges: boolean;
  /**
   * DELIBERATELY UNSAFE. Leaves the session table out of snapshots, so a
   * replica rebuilt from one would apply retried requests again. Exists only
   * so the snapshot integrity check can be shown to catch it.
   */
  readonly unsafeSnapshotWithoutSessions: boolean;
}

/** How long a leader waits for a snapshot to be acknowledged before sending it again. */
const SNAPSHOT_RETRY_HEARTBEATS = 4;

export const DEFAULT_RAFT_CONFIG: RaftConfig = Object.freeze({
  electionTimeoutMin: 150,
  electionTimeoutMax: 300,
  heartbeatInterval: 50,
  maxBatch: 64,
  batchDelay: 0,
  snapshotThreshold: 0,
  preVote: false,
  checkQuorum: false,
  unsafeCommitPreviousTerms: false,
  unsafeLocalReads: false,
  unsafeSnapshotWithoutSessions: false,
  unsafeMultiServerChanges: false,
});

export type Role = "follower" | "candidate" | "leader";

export type ProposeResult =
  | { readonly ok: true; readonly index: number; readonly term: number }
  | { readonly ok: false; readonly leaderHint: NodeId | null };

/**
 * Outcome of a read request. On success the node's state machine may be read
 * synchronously, inside the callback, and the result is linearizable.
 */
export type ReadResult =
  | { readonly ok: true; readonly readIndex: number }
  | { readonly ok: false; readonly leaderHint: NodeId | null };

/**
 * Outcome of a membership change request. A change is only accepted by a
 * leader that has committed an entry of its own term and has no other change
 * outstanding, and only if it adds or removes exactly one voter.
 */
export type ChangeResult =
  | { readonly ok: true; readonly index: number; readonly term: number }
  | {
      readonly ok: false;
      readonly reason: "not-leader" | "in-progress" | "not-ready" | "transferring" | "invalid";
      readonly leaderHint: NodeId | null;
    };

export type ReadCallback = (result: ReadResult) => void;

interface PendingRead {
  /** Leadership is confirmed once a majority has echoed this round or a later one. */
  readonly round: number;
  readonly done: ReadCallback;
}

export class RaftNode {
  readonly id: NodeId;
  readonly kv = new KvStore();

  /** Voting members in force, sorted: the latest configuration entry in the log, committed or not. */
  #members: readonly NodeId[] = [];
  #peers: readonly NodeId[] = [];
  /** Log index of the configuration entry in force, or 0 if it came from the snapshot or the start. */
  #configIndex = 0;
  readonly #initialMembers: readonly NodeId[];
  readonly #state: PersistentState;
  readonly #host: Host;
  readonly #config: RaftConfig;

  #role: Role = "follower";
  #leaderId: NodeId | null = null;
  #commitIndex = 0;
  #lastApplied = 0;
  #votes = new Set<NodeId>();
  /** Pre-votes collected for the next term, or null when not canvassing. */
  #preVotes: Set<NodeId> | null = null;
  /** Running while a leader has been heard from within the minimum election timeout. */
  #leaderLease: Cancel | null = null;
  /** As leader: peers that have answered since the last quorum check. */
  readonly #responsive = new Set<NodeId>();
  #quorumTimer: Cancel | null = null;
  /** As leader: the follower we are handing over to, and the timer that gives up on it. */
  #transfer: { readonly target: NodeId; readonly cancel: Cancel } | null = null;
  #readRound = 0;
  /** peers with a snapshot on the way -> heartbeats left before it is presumed lost */
  readonly #snapshotInFlight = new Map<NodeId, number>();
  #pendingReads: PendingRead[] = [];
  /** peer -> highest read round it has echoed in the current term */
  readonly #ackedRound = new Map<NodeId, number>();
  readonly #nextIndex = new Map<NodeId, number>();
  readonly #matchIndex = new Map<NodeId, number>();
  #electionTimer: Cancel | null = null;
  #heartbeatTimer: Cancel | null = null;
  /** Pending flush of entries proposed since the last send, when `batchDelay` is set. */
  #flushTimer: Cancel | null = null;
  #stopped = false;

  constructor(id: NodeId, peers: readonly NodeId[], state: PersistentState, host: Host, config: RaftConfig) {
    if (peers.includes(id)) throw new Error("peers must not include the node itself");
    if (config.electionTimeoutMin <= config.heartbeatInterval) {
      throw new Error("election timeout must exceed the heartbeat interval");
    }
    if (config.batchDelay < 0) throw new Error("batch delay must not be negative");
    this.id = id;
    this.#initialMembers = [...(state.initialMembers ?? [id, ...peers])].sort((a, b) => a - b);
    this.#state = state;
    this.#host = host;
    this.#config = config;
    this.#recomputeConfig();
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
  get log(): RaftLog {
    return this.#state.log;
  }
  get lastLogIndex(): number {
    return this.#state.log.lastIndex;
  }
  /** The voting members this node currently believes in, in id order. */
  get members(): readonly NodeId[] {
    return this.#members;
  }

  // ---- lifecycle -----------------------------------------------------------

  start(): void {
    const { snapshot, log } = this.#state;
    if (snapshot !== null) this.#loadSnapshot(log.snapshotIndex, snapshot);
    this.#resetElectionTimer();
  }

  /** Crash: drop all volatile state and never act again. */
  stop(): void {
    this.#stopped = true;
    this.#electionTimer?.();
    this.#heartbeatTimer?.();
    this.#electionTimer = null;
    this.#heartbeatTimer = null;
    this.#leaderLease?.();
    this.#quorumTimer?.();
    this.#cancelFlush();
    this.#endTransfer();
    // A crashed node answers nobody: its clients are left to time out.
    this.#pendingReads = [];
  }

  // ---- client interface ----------------------------------------------------

  propose(command: Command): ProposeResult {
    if (this.#stopped || this.#role !== "leader") return { ok: false, leaderHint: this.#leaderId };
    // New entries would keep the successor from ever catching up.
    if (this.#transfer !== null) return { ok: false, leaderHint: this.#transfer.target };
    const term = this.#state.currentTerm;
    const index = this.#state.log.append(Object.freeze({ term, command }));
    this.#replicate();
    this.#advanceCommit();
    return { ok: true, index, term };
  }

  /**
   * Linearizable read without writing to the log: ReadIndex, section 6.4 of
   * the Raft thesis. The leader notes its commit index, proves with a round of
   * heartbeats that no newer leader had replaced it when the read arrived, and
   * answers once that index is applied. `done` is called exactly once, unless
   * the node crashes first.
   */
  read(done: ReadCallback): void {
    if (this.#stopped || this.#role !== "leader") return done({ ok: false, leaderHint: this.#leaderId });
    if (this.#config.unsafeLocalReads) return done({ ok: true, readIndex: this.#commitIndex });
    // A read must be confirmed by a round that starts after it arrives. While
    // one is outstanding, later reads wait and share the next.
    this.#pendingReads.push({ round: this.#readRound + 1, done });
    this.#serveReads();
  }

  /**
   * Hand leadership to `target`: stop accepting writes, bring it up to date,
   * then tell it to campaign. Gives up, and resumes accepting writes, if that
   * has not worked within an election timeout. Returns false if this node
   * cannot start the transfer.
   */
  transferLeadership(target: NodeId): boolean {
    if (this.#stopped || this.#role !== "leader" || this.#transfer !== null) return false;
    if (!this.#peers.includes(target)) return false;
    const cancel = this.#setTimer(this.#config.electionTimeoutMax, () => {
      this.#transfer = null;
    });
    this.#transfer = { target, cancel };
    if (this.#matchIndex.get(target) === this.lastLogIndex) this.#sendTimeoutNow(target);
    else this.#sendAppend(target);
    return true;
  }

  // ---- message handling ----------------------------------------------------

  receive(msg: Message): void {
    if (this.#stopped) return;
    // A server that is not in our configuration (one that was removed and does
    // not know it yet) must not be able to disturb the cluster, not even by
    // bumping our term with a vote request (Raft thesis, section 4.2.3). A node
    // that has not learned any configuration yet cannot tell, and does vote:
    // otherwise a cluster whose quorum includes brand-new servers could not
    // elect a leader to bring them up to date.
    if (
      (msg.type === "RequestVote" || msg.type === "PreVote") &&
      this.#members.length > 0 &&
      !this.#members.includes(msg.candidate)
    ) {
      return;
    }
    // A PreVote and a grant of one name a term nobody has entered yet.
    const prospective = msg.type === "PreVote" || (msg.type === "PreVoteReply" && msg.granted);
    if (!prospective && msg.term > this.#state.currentTerm) this.#becomeFollower(msg.term);
    switch (msg.type) {
      case "RequestVote":
        return this.#onRequestVote(msg);
      case "RequestVoteReply":
        return this.#onRequestVoteReply(msg);
      case "AppendEntries":
        return this.#onAppendEntries(msg);
      case "AppendEntriesReply":
        return this.#onAppendEntriesReply(msg);
      case "InstallSnapshot":
        return this.#onInstallSnapshot(msg);
      case "PreVote":
        return this.#onPreVote(msg);
      case "PreVoteReply":
        return this.#onPreVoteReply(msg);
      case "TimeoutNow":
        return this.#onTimeoutNow(msg);
    }
  }

  #onRequestVote(m: RequestVote): void {
    const s = this.#state;
    let granted = false;
    if (m.term === s.currentTerm && (s.votedFor === null || s.votedFor === m.candidate)) {
      if (this.#isUpToDate(m.lastLogIndex, m.lastLogTerm)) {
        s.votedFor = m.candidate;
        granted = true;
        this.#resetElectionTimer();
      }
    }
    this.#host.send(m.candidate, { type: "RequestVoteReply", term: s.currentTerm, from: this.id, granted });
  }

  #onRequestVoteReply(m: RequestVoteReply): void {
    if (this.#role !== "candidate" || m.term !== this.#state.currentTerm || !m.granted) return;
    if (!this.#members.includes(m.from)) return;
    this.#votes.add(m.from);
    if (this.#votes.size >= this.#majority()) this.#becomeLeader();
  }

  /** The election restriction of section 5.4.1: never vote for a log behind ours. */
  #isUpToDate(lastLogIndex: number, lastLogTerm: number): boolean {
    const mine = this.#state.log.lastTerm;
    return lastLogTerm > mine || (lastLogTerm === mine && lastLogIndex >= this.lastLogIndex);
  }

  #onPreVote(m: PreVote): void {
    const term = this.#state.currentTerm;
    const granted =
      m.term > term &&
      this.#role !== "leader" &&
      this.#leaderLease === null &&
      this.#isUpToDate(m.lastLogIndex, m.lastLogTerm);
    this.#host.send(m.candidate, { type: "PreVoteReply", term, forTerm: m.term, from: this.id, granted });
  }

  #onPreVoteReply(m: PreVoteReply): void {
    if (this.#preVotes === null || m.forTerm !== this.#state.currentTerm + 1 || !m.granted) return;
    if (!this.#members.includes(m.from)) return;
    this.#preVotes.add(m.from);
    if (this.#preVotes.size >= this.#majority()) this.#startElection();
  }

  #onTimeoutNow(m: TimeoutNow): void {
    // The term check discards a delayed or duplicated copy once any election has happened.
    if (m.term !== this.#state.currentTerm || this.#role === "leader") return;
    this.#startElection();
  }

  #sendTimeoutNow(target: NodeId): void {
    this.#host.send(target, { type: "TimeoutNow", term: this.#state.currentTerm, leader: this.id });
  }

  #endTransfer(): void {
    this.#transfer?.cancel();
    this.#transfer = null;
  }

  #onAppendEntries(m: AppendEntries): void {
    if (m.term < this.#state.currentTerm) return this.#replyToLeader(m, false, 0, 0);
    this.#acceptLeader(m.term, m.leader);

    const log = this.#state.log;
    let { prevLogIndex, prevLogTerm, entries } = m;
    if (prevLogIndex < log.snapshotIndex) {
      // A delayed message that starts inside our snapshot. Those entries are
      // committed, so they already match; check only what follows.
      entries = entries.slice(log.snapshotIndex - prevLogIndex);
      prevLogIndex = log.snapshotIndex;
      prevLogTerm = log.snapshotTerm;
    }
    if (prevLogIndex > log.lastIndex) return this.#replyToLeader(m, false, 0, log.lastIndex + 1);

    const localPrevTerm = this.#termAt(prevLogIndex);
    if (localPrevTerm !== prevLogTerm) {
      // Skip back over the whole conflicting term in one round trip.
      let i = prevLogIndex;
      while (i > this.#commitIndex + 1 && this.#termAt(i - 1) === localPrevTerm) i--;
      return this.#replyToLeader(m, false, 0, i);
    }

    let configTouched = false;
    for (let k = 0; k < entries.length; k++) {
      const index = prevLogIndex + 1 + k;
      const entry = entries[k] as Entry;
      if (index <= log.lastIndex) {
        if (this.#termAt(index) === entry.term) continue; // already have it (duplicate / reordered RPC)
        if (index <= this.#commitIndex) {
          throw new InvariantViolation(
            "StateMachineSafety",
            `node ${this.id} was asked to overwrite its committed index ${index}`,
          );
        }
        log.truncateFrom(index); // drop the conflicting suffix
        configTouched ||= index <= this.#configIndex;
      }
      log.append(entry);
      configTouched ||= entry.command.kind === "config";
    }
    // A configuration is in force from the moment it is in the log, and goes
    // back to the previous one if its entry is discarded.
    if (configTouched) this.#recomputeConfig();

    const matchIndex = prevLogIndex + entries.length;
    if (m.leaderCommit > this.#commitIndex) {
      this.#setCommitIndex(Math.min(m.leaderCommit, matchIndex));
    }
    this.#replyToLeader(m, true, matchIndex, 0);
  }

  #onInstallSnapshot(m: InstallSnapshot): void {
    if (m.term < this.#state.currentTerm) return this.#replyToLeader(m, false, 0, 0);
    this.#acceptLeader(m.term, m.leader);
    // A stale snapshot must not rewind the state machine. What it covers is
    // committed here too, so the leader can still count it as matched.
    if (m.lastIncludedIndex > this.#commitIndex) {
      this.#state.log.installSnapshot(m.lastIncludedIndex, m.lastIncludedTerm);
      this.#state.snapshot = m.snapshot;
      this.#state.snapshotMembers = [...m.members];
      this.#recomputeConfig();
      this.#loadSnapshot(m.lastIncludedIndex, m.snapshot);
    }
    this.#replyToLeader(m, true, m.lastIncludedIndex, 0);
  }

  /** The sender is the legitimate leader of the current term. */
  #acceptLeader(term: number, leader: NodeId): void {
    if (this.#role !== "follower") this.#becomeFollower(term);
    this.#leaderId = leader;
    this.#preVotes = null;
    this.#leaderLease?.();
    this.#leaderLease = this.#setTimer(this.#config.electionTimeoutMin, () => {
      this.#leaderLease = null;
    });
    this.#resetElectionTimer();
  }

  #replyToLeader(m: AppendEntries | InstallSnapshot, success: boolean, matchIndex: number, hint: number): void {
    this.#host.send(m.leader, {
      type: "AppendEntriesReply",
      term: this.#state.currentTerm,
      from: this.id,
      success,
      matchIndex,
      hint,
      readRound: m.readRound,
    });
  }

  #onAppendEntriesReply(m: AppendEntriesReply): void {
    if (this.#role !== "leader" || m.term !== this.#state.currentTerm) return;
    // Any reply in this term, even a log mismatch, accepts us as leader.
    this.#responsive.add(m.from);
    this.#ackedRound.set(m.from, Math.max(m.readRound, this.#ackedRound.get(m.from) ?? 0));
    const match = this.#matchIndex.get(m.from) ?? 0;
    const next = this.#nextIndex.get(m.from) ?? this.lastLogIndex + 1;
    if (m.success) {
      if (m.matchIndex >= this.#state.log.snapshotIndex) this.#snapshotInFlight.delete(m.from);
      if (m.matchIndex > match) {
        this.#matchIndex.set(m.from, m.matchIndex);
        this.#nextIndex.set(m.from, Math.max(next, m.matchIndex + 1));
        this.#advanceCommit();
      }
      if ((this.#nextIndex.get(m.from) ?? 0) <= this.lastLogIndex) this.#sendAppend(m.from);
      else if (this.#transfer?.target === m.from && this.#matchIndex.get(m.from) === this.lastLogIndex) {
        this.#sendTimeoutNow(m.from);
      }
      return this.#serveReads();
    }
    // Rejected: back off, but never below what the follower is known to hold.
    const backedOff = Math.max(match + 1, Math.min(next - 1, m.hint > 0 ? m.hint : next - 1), 1);
    this.#nextIndex.set(m.from, backedOff);
    // Answering a rejection while a snapshot is on its way would only ping-pong.
    const awaitingSnapshot = backedOff < this.#state.log.firstIndex && this.#snapshotInFlight.has(m.from);
    if (!awaitingSnapshot) this.#sendAppend(m.from);
    this.#serveReads();
  }

  // ---- role transitions ----------------------------------------------------

  #onElectionTimeout(): void {
    this.#electionTimer = null;
    if (this.#role === "leader") return;
    // Not (or not yet) a voter: wait to be told what the configuration is. The
    // exception is a server whose removal is still uncommitted. It may hold the
    // most up-to-date log, which nobody else can win without; its votes are
    // counted under the configuration that excludes it.
    if (!this.#members.includes(this.id) && !(this.#members.length > 0 && this.#configIndex > this.#commitIndex)) {
      return this.#resetElectionTimer();
    }
    if (this.#config.preVote) this.#startPreVote();
    else this.#startElection();
  }

  #startPreVote(): void {
    // Our term, vote and role stay as they are until a majority is on side.
    this.#leaderId = null;
    this.#preVotes = new Set(this.#members.includes(this.id) ? [this.id] : []);
    this.#resetElectionTimer();
    if (this.#preVotes.size >= this.#majority()) return this.#startElection();
    const term = this.#state.currentTerm + 1;
    const { lastIndex: lastLogIndex, lastTerm: lastLogTerm } = this.#state.log;
    for (const peer of this.#peers) {
      this.#host.send(peer, { type: "PreVote", term, candidate: this.id, lastLogIndex, lastLogTerm });
    }
  }

  #startElection(): void {
    this.#preVotes = null;
    const s = this.#state;
    s.currentTerm++;
    s.votedFor = this.id;
    this.#role = "candidate";
    this.#leaderId = null;
    this.#votes = new Set(this.#members.includes(this.id) ? [this.id] : []);
    this.#resetElectionTimer();
    if (this.#votes.size >= this.#majority()) return this.#becomeLeader();
    const { lastIndex: lastLogIndex, lastTerm: lastLogTerm } = s.log;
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
    this.#preVotes = null;
    this.#role = "follower";
    if (wasLeader) {
      this.#leaderId = null;
      this.#heartbeatTimer?.();
      this.#heartbeatTimer = null;
      this.#quorumTimer?.();
      this.#quorumTimer = null;
      this.#cancelFlush();
      this.#endTransfer();
    }
    if (this.#electionTimer === null) this.#resetElectionTimer();
    if (wasLeader) this.#failReads();
  }

  #becomeLeader(): void {
    this.#role = "leader";
    this.#leaderId = this.id;
    this.#electionTimer?.();
    this.#electionTimer = null;
    this.#nextIndex.clear();
    this.#matchIndex.clear();
    this.#ackedRound.clear();
    for (const peer of this.#peers) this.#trackPeer(peer);
    this.#snapshotInFlight.clear();
    // A no-op in the new term lets the leader commit entries left over from
    // earlier terms (it may only count replicas of current-term entries).
    // The unsafe mode skips it to reproduce the paper's figure-8 setup.
    if (!this.#config.unsafeCommitPreviousTerms) {
      this.#state.log.append(Object.freeze({ term: this.#state.currentTerm, command: { kind: "noop" } as const }));
    }
    this.#host.onLeader?.(this.id, this.#state.currentTerm, this.#state.log, {
      members: this.#members,
      votes: this.#votes,
    });
    this.#broadcastAppend();
    if (this.#config.checkQuorum) this.#scheduleQuorumCheck();
    this.#advanceCommit();
  }

  #scheduleQuorumCheck(): void {
    this.#responsive.clear();
    // The longest election timeout leaves room for several heartbeat round trips.
    this.#quorumTimer = this.#setTimer(this.#config.electionTimeoutMax, () => {
      if (this.#role !== "leader") return;
      if (this.#countSelf() + this.#responsive.size >= this.#majority()) return this.#scheduleQuorumCheck();
      this.#leaderId = null;
      this.#becomeFollower(this.#state.currentTerm);
    });
  }

  // ---- replication ---------------------------------------------------------

  /** Send what a client just proposed: now, or with whatever else arrives within `batchDelay`. */
  #replicate(): void {
    if (this.#config.batchDelay <= 0) {
      for (const peer of this.#peers) this.#sendAppend(peer);
      return;
    }
    this.#flushTimer ??= this.#setTimer(this.#config.batchDelay, () => {
      this.#flushTimer = null;
      if (this.#role === "leader") for (const peer of this.#peers) this.#sendAppend(peer);
    });
  }

  #cancelFlush(): void {
    this.#flushTimer?.();
    this.#flushTimer = null;
  }

  #broadcastAppend(): void {
    this.#cancelFlush(); // the broadcast carries everything the flush would have
    for (const peer of this.#peers) this.#sendAppend(peer);
    this.#heartbeatTimer?.();
    this.#heartbeatTimer = this.#setTimer(this.#config.heartbeatInterval, () => {
      this.#heartbeatTimer = null;
      if (this.#role !== "leader") return;
      this.#expireSnapshots();
      this.#broadcastAppend();
    });
  }

  #sendAppend(peer: NodeId): void {
    const next = this.#nextIndex.get(peer) ?? this.lastLogIndex + 1;
    const { log, snapshot } = this.#state;
    if (next < log.firstIndex && snapshot !== null) {
      // Snapshots are large: don't send another while one may still arrive.
      // An empty append keeps the follower from timing out in the meantime.
      if (this.#snapshotInFlight.has(peer)) return this.#sendEntries(peer, log.firstIndex, 0);
      this.#snapshotInFlight.set(peer, SNAPSHOT_RETRY_HEARTBEATS);
      this.#host.send(peer, {
        type: "InstallSnapshot",
        term: this.#state.currentTerm,
        leader: this.id,
        lastIncludedIndex: log.snapshotIndex,
        lastIncludedTerm: log.snapshotTerm,
        snapshot,
        members: this.#configAt(log.snapshotIndex),
        readRound: this.#readRound,
      });
      return;
    }
    this.#sendEntries(peer, next, this.#config.maxBatch);
  }

  #sendEntries(peer: NodeId, next: number, limit: number): void {
    const prevLogIndex = next - 1;
    this.#host.send(peer, {
      type: "AppendEntries",
      term: this.#state.currentTerm,
      leader: this.id,
      prevLogIndex,
      prevLogTerm: this.#termAt(prevLogIndex),
      entries: this.#state.log.slice(next, limit),
      leaderCommit: this.#commitIndex,
      readRound: this.#readRound,
    });
  }

  #expireSnapshots(): void {
    for (const [peer, left] of this.#snapshotInFlight) {
      if (left > 1) this.#snapshotInFlight.set(peer, left - 1);
      else this.#snapshotInFlight.delete(peer);
    }
  }

  #advanceCommit(): void {
    const term = this.#state.currentTerm;
    for (let n = this.lastLogIndex; n > this.#commitIndex; n--) {
      if (this.#termAt(n) !== term && !this.#config.unsafeCommitPreviousTerms) break;
      let replicas = this.#countSelf();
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
      this.#host.onCommit?.(this.id, i, this.#state.log.get(i) as Entry);
    }
    this.#commitIndex = index;
    while (this.#lastApplied < this.#commitIndex) {
      this.#lastApplied++;
      const entry = this.#state.log.get(this.#lastApplied) as Entry;
      this.kv.apply(entry.command);
      this.#host.onApply?.(this.id, this.#lastApplied, entry);
    }
    this.#maybeCompact();
    this.#stepDownIfRemoved();
  }

  // ---- membership ----------------------------------------------------------

  /**
   * Ask this node, as leader, to add or remove one voter. `members` is the
   * complete new membership; it must differ from the current one by exactly
   * one server. The change is in force on the leader at once, and finished when
   * the returned index commits.
   */
  proposeConfig(members: readonly NodeId[]): ChangeResult {
    const refuse = (reason: "not-leader" | "in-progress" | "not-ready" | "transferring" | "invalid"): ChangeResult => ({
      ok: false,
      reason,
      leaderHint: this.#leaderId,
    });
    if (this.#stopped || this.#role !== "leader") return refuse("not-leader");
    if (this.#transfer !== null) return refuse("transferring");
    // Two changes at once could be decided by disjoint majorities.
    const unsafe = this.#config.unsafeMultiServerChanges;
    if (this.#configIndex > this.#commitIndex && !unsafe) return refuse("in-progress");
    // Until this term has committed something, the leader cannot know which
    // earlier configuration entry is really committed (thesis, section 4.1).
    if (this.#termAt(this.#commitIndex) !== this.#state.currentTerm) return refuse("not-ready");
    const next = [...new Set(members)].sort((a, b) => a - b);
    const added = next.filter((m) => !this.#members.includes(m));
    const removed = this.#members.filter((m) => !next.includes(m));
    if (next.length === 0 || (added.length + removed.length !== 1 && !unsafe)) return refuse("invalid");
    const term = this.#state.currentTerm;
    const index = this.#state.log.append(Object.freeze({ term, command: { kind: "config", members: next } as const }));
    this.#recomputeConfig();
    for (const peer of this.#peers) this.#sendAppend(peer);
    this.#advanceCommit();
    return { ok: true, index, term };
  }

  addServer(server: NodeId): ChangeResult {
    return this.proposeConfig([...this.#members, server]);
  }

  removeServer(server: NodeId): ChangeResult {
    return this.proposeConfig(this.#members.filter((m) => m !== server));
  }

  /** The membership in force after applying every configuration entry up to `index`. */
  #configAt(index: number): readonly NodeId[] {
    const { log } = this.#state;
    for (let i = Math.min(index, log.lastIndex); i >= log.firstIndex; i--) {
      const command = (log.get(i) as Entry).command;
      if (command.kind === "config") return command.members;
    }
    return this.#state.snapshotMembers ?? this.#initialMembers;
  }

  /** Re-derive the configuration from the log; call after anything that may have changed it. */
  #recomputeConfig(): void {
    const { log } = this.#state;
    this.#configIndex = 0;
    for (let i = log.lastIndex; i >= log.firstIndex; i--) {
      if ((log.get(i) as Entry).command.kind === "config") {
        this.#configIndex = i;
        break;
      }
    }
    this.#members = this.#configAt(log.lastIndex);
    this.#peers = this.#members.filter((m) => m !== this.id);
    if (this.#role !== "leader") return;
    for (const peer of [...this.#nextIndex.keys()]) {
      if (this.#peers.includes(peer)) continue;
      this.#nextIndex.delete(peer);
      this.#matchIndex.delete(peer);
      this.#ackedRound.delete(peer);
      this.#snapshotInFlight.delete(peer);
      this.#responsive.delete(peer);
    }
    for (const peer of this.#peers) if (!this.#nextIndex.has(peer)) this.#trackPeer(peer);
  }

  #trackPeer(peer: NodeId): void {
    this.#nextIndex.set(peer, this.lastLogIndex + 1);
    this.#matchIndex.set(peer, 0);
    this.#ackedRound.set(peer, 0);
  }

  /** Once the entry that removes this leader has committed, the leader's job is done. */
  #stepDownIfRemoved(): void {
    if (this.#role !== "leader" || this.#members.includes(this.id) || this.#configIndex > this.#commitIndex) return;
    this.#leaderId = null;
    this.#becomeFollower(this.#state.currentTerm);
  }

  // ---- snapshots -----------------------------------------------------------

  /** Fold the applied prefix of the log into a snapshot once it grows past the threshold. */
  #maybeCompact(): void {
    const threshold = this.#config.snapshotThreshold;
    const { log } = this.#state;
    if (threshold <= 0 || this.#lastApplied - log.snapshotIndex < threshold) return;
    const full = this.kv.snapshot();
    const snapshot = this.#config.unsafeSnapshotWithoutSessions ? { ...full, sessions: [] } : full;
    // Persisted together: a crash must never leave a compacted log without its snapshot.
    this.#state.snapshot = snapshot;
    this.#state.snapshotMembers = this.#configAt(this.#lastApplied);
    log.compactTo(this.#lastApplied);
    this.#host.onSnapshot?.(this.id, this.#lastApplied, snapshot);
  }

  #loadSnapshot(index: number, snapshot: KvSnapshot): void {
    this.kv.restore(snapshot);
    this.#commitIndex = index;
    this.#lastApplied = index;
    this.#host.onSnapshot?.(this.id, index, snapshot);
  }

  // ---- linearizable reads --------------------------------------------------

  /**
   * Answer every pending read whose leadership round a majority has confirmed,
   * and start the next round once nothing is outstanding and reads are waiting.
   */
  #serveReads(): void {
    if (this.#role !== "leader" || this.#pendingReads.length === 0) return;
    const newest = (this.#pendingReads.at(-1) as PendingRead).round;
    if (newest > this.#readRound && this.#roundConfirmed(this.#readRound)) {
      this.#readRound++;
      this.#broadcastAppend();
    }
    // Until something from this term commits, the commit index may lag behind
    // writes that a previous leader already acknowledged.
    if (this.#termAt(this.#commitIndex) !== this.#state.currentTerm) return;
    const ready: PendingRead[] = [];
    // Rounds only grow along the queue, so confirmed reads form a prefix.
    while (this.#pendingReads.length > 0 && this.#roundConfirmed((this.#pendingReads[0] as PendingRead).round)) {
      ready.push(this.#pendingReads.shift() as PendingRead);
    }
    // Commit and apply happen together, so the state machine is already at the read index.
    const readIndex = this.#commitIndex;
    for (const r of ready) r.done({ ok: true, readIndex });
  }

  #roundConfirmed(round: number): boolean {
    if (round > this.#readRound) return false; // not started yet
    let acks = this.#countSelf();
    for (const peer of this.#peers) if ((this.#ackedRound.get(peer) ?? 0) >= round) acks++;
    return acks >= this.#majority();
  }

  #failReads(): void {
    const failed = this.#pendingReads;
    this.#pendingReads = [];
    for (const r of failed) r.done({ ok: false, leaderHint: this.#leaderId });
  }

  // ---- helpers -------------------------------------------------------------

  #termAt(index: number): number {
    return this.#state.log.termAt(index) ?? -1;
  }

  #majority(): number {
    return Math.floor(this.#members.length / 2) + 1;
  }

  /** A leader that has been removed from the cluster manages it without counting itself. */
  #countSelf(): number {
    return this.#members.includes(this.id) ? 1 : 0;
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
    this.#electionTimer = this.#setTimer(delay, () => this.#onElectionTimeout());
  }
}
