/**
 * A replicated log whose prefix may have been compacted away.
 *
 * Indices are 1-based and never change: after compaction the log still ends
 * where it did, but entries at or below `snapshotIndex` are gone and only the
 * term of the last of them is remembered, which is all the consistency check
 * needs. All offset arithmetic lives here so the protocol code deals purely in
 * log indices.
 */
import type { Entry } from "./raft.ts";

export class RaftLog {
  #snapshotIndex: number;
  #snapshotTerm: number;
  #entries: Entry[];

  constructor(entries: readonly Entry[] = [], snapshotIndex = 0, snapshotTerm = 0) {
    this.#entries = [...entries];
    this.#snapshotIndex = snapshotIndex;
    this.#snapshotTerm = snapshotTerm;
  }

  /** Index of the last compacted entry, 0 if nothing has been compacted. */
  get snapshotIndex(): number {
    return this.#snapshotIndex;
  }

  get snapshotTerm(): number {
    return this.#snapshotTerm;
  }

  /** Index of the oldest entry still held. */
  get firstIndex(): number {
    return this.#snapshotIndex + 1;
  }

  get lastIndex(): number {
    return this.#snapshotIndex + this.#entries.length;
  }

  get lastTerm(): number {
    return this.#entries.at(-1)?.term ?? this.#snapshotTerm;
  }

  /** The retained entries, oldest first: `entries()[0]` is at `firstIndex`. */
  entries(): readonly Entry[] {
    return this.#entries;
  }

  /** The entry at `index`, or undefined if it is compacted or past the end. */
  get(index: number): Entry | undefined {
    return index <= this.#snapshotIndex ? undefined : this.#entries[index - this.#snapshotIndex - 1];
  }

  /** Term at `index`, or undefined if the log can no longer (or cannot yet) tell. */
  termAt(index: number): number | undefined {
    if (index === this.#snapshotIndex) return this.#snapshotTerm;
    return this.get(index)?.term;
  }

  /** Up to `limit` entries starting at `from`, which must not be compacted. */
  slice(from: number, limit: number): Entry[] {
    if (from < this.firstIndex) throw new RangeError(`index ${from} is compacted (first is ${this.firstIndex})`);
    const start = from - this.firstIndex;
    return this.#entries.slice(start, start + limit);
  }

  append(entry: Entry): number {
    this.#entries.push(entry);
    return this.lastIndex;
  }

  /** Drop the entry at `index` and everything after it. */
  truncateFrom(index: number): void {
    if (index < this.firstIndex) throw new RangeError(`cannot truncate into the snapshot at ${this.#snapshotIndex}`);
    if (index <= this.lastIndex) this.#entries.length = index - this.firstIndex;
  }

  /** Discard entries up to and including `index`, which must be present. */
  compactTo(index: number): void {
    if (index <= this.#snapshotIndex) return;
    const term = this.termAt(index);
    if (term === undefined) throw new RangeError(`cannot compact to ${index}: log ends at ${this.lastIndex}`);
    this.#entries = this.#entries.slice(index - this.#snapshotIndex);
    this.#snapshotIndex = index;
    this.#snapshotTerm = term;
  }

  /**
   * Adopt a snapshot ending at (`index`, `term`) that came from elsewhere. If
   * this log holds that very entry, the entries after it agree with the
   * snapshot and are kept; otherwise the whole log is replaced.
   */
  installSnapshot(index: number, term: number): void {
    if (index <= this.#snapshotIndex) return;
    if (this.termAt(index) === term) return this.compactTo(index);
    this.#entries = [];
    this.#snapshotIndex = index;
    this.#snapshotTerm = term;
  }
}
