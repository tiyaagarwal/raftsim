import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { RaftLog } from "../src/log.ts";
import type { Entry } from "../src/raft.ts";
import { Rng } from "../src/rng.ts";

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

/** The obvious implementation: keep every entry and remember where the cut is. */
class ModelLog {
  readonly all: Entry[] = [];
  cut = 0;
}

describe("RaftLog against an uncompacted model", () => {
  it("agrees after 2000 random operation sequences", () => {
    let compactions = 0;
    let installs = 0;
    for (let seed = 1; seed <= 2_000; seed++) {
      const rng = new Rng(seed);
      const log = new RaftLog();
      const model = new ModelLog();
      for (let step = 0; step < 60; step++) {
        const roll = rng.next();
        const last = model.all.length;
        if (roll < 0.5) {
          const entry = e(rng.int(1, 6));
          model.all.push(entry);
          assert.equal(log.append(entry), model.all.length);
        } else if (roll < 0.65) {
          const from = rng.int(model.cut + 1, last + 3);
          log.truncateFrom(from);
          if (from <= last) model.all.length = from - 1;
        } else if (roll < 0.85) {
          const to = rng.int(0, last + 1);
          log.compactTo(to);
          model.cut = Math.max(model.cut, to);
          compactions++;
        } else {
          const index = rng.int(1, last + 5);
          const term = rng.chance(0.5) ? (model.all[index - 1]?.term ?? 3) : rng.int(1, 6);
          log.installSnapshot(index, term);
          if (index > model.cut) {
            if (model.all[index - 1]?.term !== term) {
              // Conflict or gap: nothing but the snapshot survives. Entries below it are
              // placeholders that no query can reach.
              model.all.length = Math.min(model.all.length, index - 1);
              while (model.all.length < index - 1) model.all.push(e(0));
              model.all.push(e(term));
            }
            model.cut = index;
            installs++;
          }
        }
        const where = `seed ${seed} step ${step}`;
        assert.equal(log.snapshotIndex, model.cut, where);
        assert.equal(log.lastIndex, model.all.length, where);
        assert.equal(log.lastTerm, model.all.at(-1)?.term ?? 0, where);
        for (let i = 0; i <= model.all.length + 1; i++) {
          assert.equal(log.get(i)?.term, i > model.cut ? model.all[i - 1]?.term : undefined, `${where} get(${i})`);
          const expected = i === 0 && model.cut === 0 ? 0 : i >= model.cut ? model.all[i - 1]?.term : undefined;
          assert.equal(log.termAt(i), expected, `${where} termAt(${i})`);
        }
      }
    }
    assert.ok(compactions > 1_000 && installs > 1_000);
  });
});
