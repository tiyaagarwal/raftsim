/**
 * The replicated state machine: a string key-value store.
 *
 * Every node applies committed commands to its own KvStore strictly in log
 * order, so two nodes that applied the same prefix hold identical stores.
 * Keeping it out of RaftNode means the protocol code never depends on what
 * the commands mean.
 */
import type { Command } from "./raft.ts";

export class KvStore {
  readonly #data = new Map<string, string>();

  get(key: string): string | undefined {
    return this.#data.get(key);
  }

  has(key: string): boolean {
    return this.#data.has(key);
  }

  get size(): number {
    return this.#data.size;
  }

  apply(command: Command): void {
    if (command.kind === "set") this.#data.set(command.key, command.value);
  }

  /** Canonical, order-independent view of the contents, for comparing replicas. */
  entries(): [string, string][] {
    return [...this.#data].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  }
}
