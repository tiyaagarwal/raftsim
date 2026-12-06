/**
 * Online checker for the safety properties in figure 3 of the Raft paper.
 *
 * The cluster feeds it every leader election, commit and apply as they happen,
 * and periodically hands it every node's log. Any violation throws
 * InvariantViolation immediately, so the failing seed points at the exact event.
 */
import { KvStore, type KvSnapshot } from "./kv.ts";
import type { RaftLog } from "./log.ts";
import type { Entry, NodeId } from "./raft.ts";

export type Invariant =
  | "ElectionSafety"
  | "LogMatching"
  | "LeaderCompleteness"
  | "StateMachineSafety"
  | "AppliedInOrder"
  | "SnapshotIntegrity"
  | "ConfigSafety"
  | "ExactlyOnce"
  | "Linearizability";

export class InvariantViolation extends Error {
  readonly invariant: Invariant;

  constructor(invariant: Invariant, detail: string) {
    super(`${invariant} violated: ${detail}`);
    this.name = "InvariantViolation";
    this.invariant = invariant;
  }
}

export function sameEntry(a: Entry, b: Entry): boolean {
  if (a.term !== b.term || a.command.kind !== b.command.kind) return false;
  if (a.command.kind === "noop" || b.command.kind === "noop") return true;
  if (a.command.kind === "config" || b.command.kind === "config") {
    return a.command.kind === "config" && b.command.kind === "config" && a.command.members.join() === b.command.members.join();
  }
  return a.command.id === b.command.id && a.command.key === b.command.key && a.command.value === b.command.value;
}

function describe(e: Entry | undefined): string {
  if (e === undefined) return "<missing>";
  const c = e.command;
  if (c.kind === "noop") return `noop@t${e.term}`;
  if (c.kind === "config") return `config[${c.members.join(",")}]@t${e.term}`;
  return `${c.kind}(${c.key}${c.kind === "set" ? "=" : "+="}${c.value})@t${e.term}`;
}

/** How a node won: the configuration it counted under and who voted for it. */
export interface Election {
  readonly members: readonly NodeId[];
  readonly votes: ReadonlySet<NodeId>;
}

export class SafetyChecker {
  /** term -> the one node that won it */
  readonly leaders = new Map<number, NodeId>();
  /** index -> the entry committed there (by anyone, ever) */
  readonly committed = new Map<number, Entry>();
  readonly #lastApplied = new Map<NodeId, number>();
  /** The committed configurations in order, starting from the cluster's initial membership. */
  readonly #configs: (readonly NodeId[])[];

  constructor(initialMembers: readonly NodeId[] = []) {
    this.#configs = [[...initialMembers].sort((a, b) => a - b)];
  }

  /** The latest configuration anyone has committed. */
  get committedConfig(): readonly NodeId[] {
    return this.#configs.at(-1) as readonly NodeId[];
  }

  /** The state after applying committed entries 1..#referenceIndex, for checking snapshots. */
  #reference = new KvStore();
  #referenceIndex = 0;

  /** A node (re)started with empty volatile state; it re-applies from index 1 unless it loads a snapshot. */
  nodeStarted(node: NodeId): void {
    this.#lastApplied.set(node, 0);
  }

  /**
   * A node won the election of `term` with the votes in `election`. A majority
   * of the configuration it counted under must have voted for it.
   */
  leaderElected(node: NodeId, term: number, log: RaftLog, election?: Election): void {
    if (election !== undefined) {
      const { members, votes } = election;
      const counted = [...votes].filter((v) => members.includes(v));
      // The winner need not be a member: a leader whose own removal is not yet committed may be re-elected.
      if (counted.length < Math.floor(members.length / 2) + 1) {
        throw new InvariantViolation(
          "ConfigSafety",
          `node ${node} won term ${term} with votes from [${[...votes].join(",")}] under configuration [${members.join(",")}]`,
        );
      }
    }
    const existing = this.leaders.get(term);
    if (existing !== undefined && existing !== node) {
      throw new InvariantViolation("ElectionSafety", `nodes ${existing} and ${node} both won term ${term}`);
    }
    this.leaders.set(term, node);
    for (const [index, entry] of this.committed) {
      if (index <= log.snapshotIndex) continue; // compacted: only committed entries are ever folded away
      const mine = log.get(index);
      if (mine === undefined || !sameEntry(mine, entry)) {
        throw new InvariantViolation(
          "LeaderCompleteness",
          `node ${node} won term ${term} without committed index ${index} ` +
            `(has ${describe(mine)}, committed ${describe(entry)})`,
        );
      }
    }
  }

  entryCommitted(node: NodeId, index: number, entry: Entry): void {
    const prior = this.committed.get(index);
    if (prior === undefined) {
      this.committed.set(index, entry);
      if (entry.command.kind === "config") this.#configCommitted(index, entry.command.members);
    } else if (!sameEntry(prior, entry)) {
      throw new InvariantViolation(
        "StateMachineSafety",
        `node ${node} committed ${describe(entry)} at index ${index}, but ${describe(prior)} was already committed there`,
      );
    }
  }

  /**
   * Single-server changes are only safe because any majority of one
   * configuration intersects any majority of the next one. That needs each
   * committed configuration to differ from its predecessor by exactly one server.
   */
  #configCommitted(index: number, members: readonly NodeId[]): void {
    const before = this.committedConfig;
    const added = members.filter((m) => !before.includes(m));
    const removed = before.filter((m) => !members.includes(m));
    if (added.length + removed.length !== 1 || members.length === 0) {
      throw new InvariantViolation(
        "ConfigSafety",
        `configuration [${members.join(",")}] committed at index ${index} follows [${before.join(",")}]: ` +
          `+${added.length}/-${removed.length} servers instead of exactly one`,
      );
    }
    this.#configs.push([...members]);
  }

  entryApplied(node: NodeId, index: number, entry: Entry): void {
    const last = this.#lastApplied.get(node) ?? 0;
    if (index !== last + 1) {
      throw new InvariantViolation("AppliedInOrder", `node ${node} applied index ${index} after ${last}`);
    }
    this.#lastApplied.set(node, index);
    const committed = this.committed.get(index);
    if (committed === undefined || !sameEntry(committed, entry)) {
      throw new InvariantViolation(
        "StateMachineSafety",
        `node ${node} applied ${describe(entry)} at index ${index}; committed entry is ${describe(committed)}`,
      );
    }
  }

  /**
   * A node took, received or reloaded a snapshot that claims to be the state
   * after applying entries 1..index. It must equal what replaying the
   * committed entries gives, sessions included, and must not move the node's
   * state machine backwards.
   */
  snapshotLoaded(node: NodeId, index: number, snapshot: KvSnapshot): void {
    const last = this.#lastApplied.get(node) ?? 0;
    if (index < last) {
      throw new InvariantViolation("AppliedInOrder", `node ${node} loaded a snapshot at ${index} after applying ${last}`);
    }
    if (JSON.stringify(snapshot) !== JSON.stringify(this.#replayTo(index).snapshot())) {
      throw new InvariantViolation(
        "SnapshotIntegrity",
        `node ${node} loaded a snapshot at index ${index} that differs from replaying the committed log`,
      );
    }
    this.#lastApplied.set(node, index);
  }

  #replayTo(index: number): KvStore {
    if (index < this.#referenceIndex) {
      this.#reference = new KvStore();
      this.#referenceIndex = 0;
    }
    while (this.#referenceIndex < index) {
      const entry = this.committed.get(++this.#referenceIndex);
      if (entry === undefined) {
        throw new InvariantViolation("SnapshotIntegrity", `snapshot covers index ${this.#referenceIndex}, never committed`);
      }
      this.#reference.apply(entry.command);
    }
    return this.#reference;
  }

  /**
   * Log Matching: if two logs hold an entry with the same index and term, the
   * logs are identical up to and including that index. Only the range both
   * logs still retain can be compared.
   */
  checkLogs(logs: ReadonlyMap<NodeId, RaftLog>): void {
    const ids = [...logs.keys()];
    for (let x = 0; x < ids.length; x++) {
      for (let y = x + 1; y < ids.length; y++) {
        const a = logs.get(ids[x] as NodeId) as RaftLog;
        const b = logs.get(ids[y] as NodeId) as RaftLog;
        const bottom = Math.max(a.snapshotIndex, b.snapshotIndex);
        // Find the highest index where the terms agree; everything at or below
        // it must then be identical (that also covers every lower agreeing index).
        let top = Math.min(a.lastIndex, b.lastIndex);
        while (top > bottom && a.termAt(top) !== b.termAt(top)) top--;
        for (let i = bottom + 1; i <= top; i++) {
          if (!sameEntry(a.get(i) as Entry, b.get(i) as Entry)) {
            throw new InvariantViolation(
              "LogMatching",
              `nodes ${ids[x]} and ${ids[y]} agree on term at index ${top} but differ at index ${i} ` +
                `(${describe(a.get(i))} vs ${describe(b.get(i))})`,
            );
          }
        }
      }
    }
  }
}
