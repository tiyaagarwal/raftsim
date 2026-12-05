import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { RaftLog } from "../src/log.ts";
import type { Entry } from "../src/raft.ts";

const e = (term: number): Entry => ({ term, command: { kind: "noop" } });
const terms = (log: RaftLog): number[] => log.entries().map((x) => x.term);

describe("RaftLog", () => {
  it("starts empty with index 0 at term 0", () => {
    const log = new RaftLog();
    assert.equal(log.lastIndex, 0);
    assert.equal(log.lastTerm, 0);
    assert.equal(log.termAt(0), 0);
    assert.equal(log.termAt(1), undefined);
  });

  it("keeps indices stable across compaction", () => {
    const log = new RaftLog([e(1), e(1), e(2), e(3)]);
    log.compactTo(2);
    assert.equal(log.snapshotIndex, 2);
    assert.equal(log.snapshotTerm, 1);
    assert.equal(log.firstIndex, 3);
    assert.equal(log.lastIndex, 4);
    assert.equal(log.get(3)?.term, 2);
    assert.equal(log.get(2), undefined);
    assert.equal(log.termAt(2), 1, "the snapshot's own term is remembered");
    assert.equal(log.termAt(1), undefined, "older terms are gone");
    assert.equal(log.append(e(4)), 5);
  });

  it("compacts the whole log and still knows its last term", () => {
    const log = new RaftLog([e(1), e(2)]);
    log.compactTo(2);
    assert.deepEqual(terms(log), []);
    assert.equal(log.lastIndex, 2);
    assert.equal(log.lastTerm, 2);
  });

  it("ignores compaction behind the snapshot and refuses it past the end", () => {
    const log = new RaftLog([e(1), e(1), e(1)]);
    log.compactTo(2);
    log.compactTo(1);
    assert.equal(log.snapshotIndex, 2);
    assert.throws(() => log.compactTo(4), RangeError);
  });

  it("slices and truncates by log index", () => {
    const log = new RaftLog([e(1), e(2), e(3), e(4), e(5)]);
    log.compactTo(2);
    assert.deepEqual(log.slice(4, 10).map((x) => x.term), [4, 5]);
    assert.deepEqual(log.slice(3, 1).map((x) => x.term), [3]);
    assert.deepEqual(log.slice(6, 10), []);
    assert.throws(() => log.slice(2, 1), RangeError);
    log.truncateFrom(4);
    assert.deepEqual(terms(log), [3]);
    log.truncateFrom(9);
    assert.deepEqual(terms(log), [3]);
    assert.throws(() => log.truncateFrom(2), RangeError);
  });

  it("keeps the suffix when an installed snapshot matches an entry it holds", () => {
    const log = new RaftLog([e(1), e(2), e(3)]);
    log.installSnapshot(2, 2);
    assert.deepEqual(terms(log), [3]);
    assert.equal(log.snapshotIndex, 2);
  });

  it("replaces the log when an installed snapshot conflicts or is ahead", () => {
    for (const [index, term] of [
      [2, 9],
      [10, 9],
    ] as const) {
      const log = new RaftLog([e(1), e(2), e(3)]);
      log.installSnapshot(index, term);
      assert.deepEqual(terms(log), []);
      assert.equal(log.lastIndex, index);
      assert.equal(log.lastTerm, term);
    }
  });
});
