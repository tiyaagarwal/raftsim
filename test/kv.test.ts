import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { KvStore } from "../src/kv.ts";
import type { Command } from "../src/raft.ts";

const append = (key: string, value: string, client?: string, seq?: number): Command => ({
  kind: "append",
  key,
  value,
  id: `${client ?? "anon"}-${seq ?? value}`,
  ...(client !== undefined && seq !== undefined && { session: { client, seq } }),
});

describe("KvStore", () => {
  it("applies set and append", () => {
    const kv = new KvStore();
    assert.equal(kv.apply({ kind: "set", key: "a", value: "x", id: "1" }), "applied");
    kv.apply(append("a", "y"));
    kv.apply(append("b", "z"));
    assert.equal(kv.get("a"), "xy");
    assert.equal(kv.get("b"), "z");
    assert.equal(kv.apply({ kind: "noop" }), "noop");
    assert.deepEqual(kv.entries(), [
      ["a", "xy"],
      ["b", "z"],
    ]);
  });

  it("applies a command without a session every time", () => {
    const kv = new KvStore();
    kv.apply(append("a", "1"));
    kv.apply(append("a", "1"));
    assert.equal(kv.get("a"), "11");
  });

  it("skips a retried request from the same session", () => {
    const kv = new KvStore();
    assert.equal(kv.apply(append("a", "1", "c1", 1)), "applied");
    assert.equal(kv.apply(append("a", "1", "c1", 1)), "duplicate");
    assert.equal(kv.apply(append("a", "2", "c1", 2)), "applied");
    assert.equal(kv.apply(append("a", "1", "c1", 1)), "duplicate", "stale retry after a newer request");
    assert.equal(kv.get("a"), "12");
    assert.equal(kv.lastSeq("c1"), 2);
  });

  it("tracks sessions per client", () => {
    const kv = new KvStore();
    kv.apply(append("a", "x", "c1", 1));
    assert.equal(kv.apply(append("a", "y", "c2", 1)), "applied");
    assert.equal(kv.get("a"), "xy");
    assert.equal(kv.lastSeq("c3"), 0);
  });

  it("gives identical stores for identical command sequences, whatever the duplicates", () => {
    const cmds = [append("k", "a", "c", 1), append("k", "b", "c", 2), append("k", "c", "d", 1)];
    const once = new KvStore();
    for (const c of cmds) once.apply(c);
    const withRetries = new KvStore();
    for (const c of [cmds[0], cmds[0], cmds[1], cmds[0], cmds[2], cmds[2], cmds[1]]) {
      withRetries.apply(c as Command);
    }
    assert.deepEqual(withRetries.entries(), once.entries());
  });

  it("round-trips through a snapshot, replacing whatever was there", () => {
    const source = new KvStore();
    source.apply(append("b", "2", "c1", 1));
    source.apply(append("a", "1", "c2", 4));
    const copy = new KvStore();
    copy.apply(append("stale", "x", "c9", 9));
    copy.restore(source.snapshot());
    assert.deepEqual(copy.snapshot(), source.snapshot());
    assert.equal(copy.has("stale"), false);
    assert.equal(copy.lastSeq("c9"), 0);
  });

  it("keeps deduplicating after a restore, because sessions travel with the data", () => {
    const source = new KvStore();
    source.apply(append("a", "1", "c1", 1));
    const copy = new KvStore();
    copy.restore(source.snapshot());
    assert.equal(copy.apply(append("a", "1", "c1", 1)), "duplicate");
    assert.equal(copy.get("a"), "1");
  });

  it("takes snapshots that later writes do not change", () => {
    const kv = new KvStore();
    kv.apply(append("a", "1", "c1", 1));
    const before = JSON.stringify(kv.snapshot());
    const snapshot = kv.snapshot();
    kv.apply(append("a", "2", "c1", 2));
    assert.equal(JSON.stringify(snapshot), before);
  });
});
