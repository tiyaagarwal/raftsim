/**
 * The replicated state machine: a string key-value store with client sessions.
 *
 * Every node applies committed commands to its own KvStore strictly in log
 * order, so two nodes that applied the same prefix hold identical stores.
 * Keeping it out of RaftNode means the protocol code never depends on what
 * the commands mean.
 *
 * Sessions give exactly-once semantics (Raft thesis, section 6.3). A client
 * that times out cannot tell whether its write was lost or merely slow, so it
 * retries, and both copies may end up committed. The store remembers the
 * highest sequence number it has applied for each client and skips anything
 * at or below it. The session table is part of the replicated state, so every
 * replica, including a future leader, skips the same duplicates.
 */
import type { Command } from "./raft.ts";

export type ApplyOutcome = "applied" | "duplicate" | "noop";

/**
 * Everything a KvStore holds, in canonical (sorted) order, so equal stores
 * give equal snapshots. The session table is included: a replica built from a
 * snapshot without it would apply a retried request a second time.
 */
export interface KvSnapshot {
  readonly data: readonly (readonly [string, string])[];
  readonly sessions: readonly (readonly [string, number])[];
}

function sortedByKey<V>(map: ReadonlyMap<string, V>): [string, V][] {
  return [...map].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
}

export class KvStore {
  readonly #data = new Map<string, string>();
  /** client id -> highest sequence number applied */
  readonly #sessions = new Map<string, number>();

  get(key: string): string | undefined {
    return this.#data.get(key);
  }

  has(key: string): boolean {
    return this.#data.has(key);
  }

  get size(): number {
    return this.#data.size;
  }

  /** Highest sequence number applied for `client`, or 0 if none. */
  lastSeq(client: string): number {
    return this.#sessions.get(client) ?? 0;
  }

  apply(command: Command): ApplyOutcome {
    if (command.kind === "noop" || command.kind === "config") return "noop";
    const { session } = command;
    if (session !== undefined) {
      if (session.seq <= this.lastSeq(session.client)) return "duplicate";
      this.#sessions.set(session.client, session.seq);
    }
    if (command.kind === "set") {
      this.#data.set(command.key, command.value);
    } else {
      this.#data.set(command.key, (this.#data.get(command.key) ?? "") + command.value);
    }
    return "applied";
  }

  /** Canonical, order-independent view of the contents, for comparing replicas. */
  entries(): [string, string][] {
    return sortedByKey(this.#data);
  }

  snapshot(): KvSnapshot {
    return { data: this.entries(), sessions: sortedByKey(this.#sessions) };
  }

  /** Replace the whole store with the contents of a snapshot. */
  restore(snapshot: KvSnapshot): void {
    this.#data.clear();
    this.#sessions.clear();
    for (const [key, value] of snapshot.data) this.#data.set(key, value);
    for (const [client, seq] of snapshot.sessions) this.#sessions.set(client, seq);
  }
}
