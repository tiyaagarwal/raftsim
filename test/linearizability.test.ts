import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { History, type Operation } from "../src/history.ts";
import { checkLinearizable } from "../src/linearizability.ts";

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
