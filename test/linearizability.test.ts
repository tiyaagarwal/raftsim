import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { History, type HistoryRecord, type Operation } from "../src/history.ts";
import { checkLinearizable, SearchBudgetExceeded } from "../src/linearizability.ts";
import { Rng } from "../src/rng.ts";

const set = (value: string, key = "x"): Operation => ({ kind: "set", key, value });
const append = (value: string): Operation => ({ kind: "append", key: "x", value });
const get: Operation = { kind: "get", key: "x" };

describe("checkLinearizable", () => {
  it("accepts an empty history", () => {
    assert.deepEqual(checkLinearizable([]), { ok: true });
  });

  it("accepts a sequential history", () => {
    const h = new History();
    h.invoke("a", get)(undefined);
    h.invoke("a", set("1"))();
    h.invoke("b", append("2"))();
    h.invoke("a", get)("12");
    assert.ok(checkLinearizable(h.records).ok);
  });

  it("rejects a stale read and says where it got stuck", () => {
    const h = new History();
    h.invoke("a", set("1"))();
    h.invoke("a", set("2"))();
    h.invoke("b", get)("1");
    const r = checkLinearizable(h.records);
    assert.ok(!r.ok);
    assert.equal(r.key, "x");
    assert.equal(r.longestPrefix.length, 2);
    assert.equal(r.stuckOn, h.records[2]);
  });

  it("lets a read concurrent with a write see either value", () => {
    for (const seen of ["old", "new"]) {
      const h = new History();
      h.invoke("a", set("old"))();
      const written = h.invoke("a", set("new"));
      h.invoke("b", get)(seen);
      written();
      assert.ok(checkLinearizable(h.records).ok, `read of ${seen}`);
    }
  });

  it("rejects reads that go back in time", () => {
    const h = new History();
    h.invoke("a", set("old"))();
    const written = h.invoke("a", set("new"));
    h.invoke("b", get)("new");
    h.invoke("c", get)("old");
    written();
    assert.ok(!checkLinearizable(h.records).ok);
  });

  it("allows a write without a response to take effect late or never", () => {
    const never = new History();
    never.invoke("a", set("lost"));
    never.invoke("b", get)(undefined);
    assert.ok(checkLinearizable(never.records).ok);

    const late = new History();
    late.invoke("a", set("late"));
    late.invoke("b", get)(undefined);
    late.invoke("b", get)("late");
    assert.ok(checkLinearizable(late.records).ok);

    late.invoke("b", get)(undefined); // but it cannot un-happen
    assert.ok(!checkLinearizable(late.records).ok);
  });

  it("rejects a value nobody wrote and a doubly applied append", () => {
    const ghost = new History();
    ghost.invoke("a", get)("?");
    assert.ok(!checkLinearizable(ghost.records).ok);

    const twice = new History();
    twice.invoke("a", append("t;"))();
    twice.invoke("a", get)("t;t;");
    assert.ok(!checkLinearizable(twice.records).ok);
  });

  it("checks keys independently", () => {
    const h = new History();
    h.invoke("a", set("1", "x"))();
    h.invoke("a", set("2", "y"))();
    h.invoke("a", { kind: "get", key: "y" })(undefined);
    const r = checkLinearizable(h.records);
    assert.ok(!r.ok);
    assert.equal(r.key, "y");
  });

  it("refuses to complete an operation twice", () => {
    const done = new History().invoke("a", get);
    done("1");
    assert.throws(() => done("2"), /twice/);
  });

  it("gives up loudly instead of guessing when the search budget runs out", () => {
    const h = new History();
    // Concurrent appends that no read pins down until the very end, where nothing fits.
    const open = Array.from({ length: 8 }, (_, i) => h.invoke(`c${i}`, append(`${i}`)));
    for (const done of open) done();
    h.invoke("r", get)("?");
    assert.throws(() => checkLinearizable(h.records, 1_000), SearchBudgetExceeded);
    assert.equal(checkLinearizable(h.records).ok, false);
  });

  it("handles a long concurrent history", () => {
    const h = new History();
    let value = "";
    for (let i = 0; i < 400; i++) {
      const a = h.invoke("a", append("a"));
      const b = h.invoke("b", append("b"));
      value += "ba"; // b linearizes first, so the search has to backtrack
      b();
      a();
      h.invoke("c", get)(value);
    }
    assert.ok(checkLinearizable(h.records).ok);
  });
});

/** The definition, applied literally: try every legal ordering. Exponential, so only for tiny histories. */
function bruteForce(records: readonly HistoryRecord[]): boolean {
  const go = (left: readonly HistoryRecord[], state: string | undefined): boolean => {
    if (left.every((r) => r.returned === null)) return true;
    return left.some((r) => {
      if (left.some((other) => other.returned !== null && other.returned < r.invoked)) return false;
      if (r.op.kind === "get" && r.returned !== null && r.output !== state) return false;
      const next = r.op.kind === "get" ? state : r.op.kind === "set" ? r.op.value : (state ?? "") + r.op.value;
      return go(left.filter((o) => o !== r), next);
    });
  };
  return go(records.filter((r) => r.op.kind !== "get" || r.returned !== null), undefined);
}

/** A random single-key history with overlapping operations and arbitrary read results. */
function randomHistory(seed: number): HistoryRecord[] {
  const rng = new Rng(seed);
  const h = new History();
  const open: { done: (output?: string) => void; isRead: boolean }[] = [];
  const outputs = [undefined, "a", "b", "ab", "ba"];
  let started = 0;
  const total = rng.int(1, 7);
  while (started < total || (open.length > 0 && rng.chance(0.85))) {
    if (started < total && (open.length === 0 || rng.chance(0.5))) {
      const op = rng.pick<Operation>([get, set("a"), set("b"), append("a"), append("b")]);
      open.push({ done: h.invoke(`c${started++}`, op), isRead: op.kind === "get" });
    } else {
      const [finished] = open.splice(rng.int(0, open.length), 1);
      finished?.done(finished.isRead ? rng.pick(outputs) : undefined);
    }
  }
  return h.records;
}

describe("checkLinearizable against brute force", () => {
  it("agrees on 20000 random histories", () => {
    let accepted = 0;
    const cases = 20_000;
    for (let seed = 1; seed <= cases; seed++) {
      const records = randomHistory(seed);
      const expected = bruteForce(records);
      assert.equal(checkLinearizable(records).ok, expected, `seed ${seed}: ${JSON.stringify(records)}`);
      if (expected) accepted++;
    }
    // Guard against a generator that only produces one kind of answer.
    assert.ok(accepted > cases / 5 && accepted < (cases * 4) / 5, `${accepted} of ${cases} linearizable`);
  });
});
