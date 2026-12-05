import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Cluster, type ClusterOptions } from "../src/cluster.ts";
import type { RaftNode, ReadResult } from "../src/raft.ts";

function setup(opts: Partial<ClusterOptions> = {}): { c: Cluster; leader: RaftNode } {
  const c = new Cluster({ size: 5, seed: 11, ...opts });
  assert.ok(c.runUntil(() => c.leader() !== null, 5_000), "no leader elected");
  c.runFor(500);
  return { c, leader: c.leader() as RaftNode };
}

function write(c: Cluster, value: string): void {
  assert.ok(c.propose({ kind: "set", key: "x", value, id: value }).ok);
  assert.ok(c.runUntil(() => c.leader()?.kv.get("x") === value, 5_000), `${value} never committed`);
}

/** Issue a read and record every callback, with the value visible at that moment. */
function read(node: RaftNode): { result: ReadResult; value: string | undefined }[] {
  const calls: { result: ReadResult; value: string | undefined }[] = [];
  node.read((result) => calls.push({ result, value: node.kv.get("x") }));
  return calls;
}

/** Cut the leader and one follower off from the other three, and wait for a new leader. */
function isolate(c: Cluster, old: RaftNode): RaftNode {
  const others = c.ids.filter((id) => id !== old.id);
  c.partition([old.id, others[0] as number], others.slice(1));
  assert.ok(c.runUntil(() => c.leader() !== null && c.leader()?.id !== old.id, 5_000), "majority elected nobody");
  return c.leader() as RaftNode;
}

describe("ReadIndex reads", () => {
  it("answers only after a heartbeat round, with the committed value", () => {
    const { c, leader } = setup();
    write(c, "a");
    const calls = read(leader);
    assert.equal(calls.length, 0, "answered before any follower confirmed leadership");
    c.runFor(200);
    assert.equal(calls.length, 1);
    assert.deepEqual(calls[0], { result: { ok: true, readIndex: leader.commitIndex }, value: "a" });
  });

  it("adds nothing to the log", () => {
    const { c, leader } = setup();
    write(c, "a");
    const length = leader.lastLogIndex;
    for (let i = 0; i < 20; i++) read(leader);
    c.runFor(500);
    assert.equal(leader.lastLogIndex, length);
  });

  it("batches reads that arrive while a round is outstanding", () => {
    const { c, leader } = setup();
    write(c, "a");
    const before = c.messagesSent;
    const calls = Array.from({ length: 100 }, () => read(leader));
    assert.equal(c.messagesSent - before, 4, "only the first read may start a round straight away");
    c.runFor(200);
    assert.ok(calls.every((x) => x.length === 1 && x[0]?.value === "a"));
    assert.ok(c.messagesSent - before < 80, `${c.messagesSent - before} messages for 100 reads`);
  });

  it("does not let a read ride on a round that started before it arrived", () => {
    const { c, leader: old } = setup();
    write(c, "a");
    const early = read(old); // starts a round
    isolate(c, old);
    const late = read(old);
    c.runFor(2_000);
    assert.equal(late.length, 0);
    assert.equal(early.length, 0);
  });

  it("is refused by a follower, which names the leader", () => {
    const { c, leader } = setup();
    const follower = c.upNodes().find((n) => n.id !== leader.id) as RaftNode;
    assert.deepEqual(read(follower)[0]?.result, { ok: false, leaderHint: leader.id });
  });

  it("never succeeds on a leader cut off from the majority, and fails once it is deposed", () => {
    const { c, leader: old } = setup();
    write(c, "a");
    const next = isolate(c, old);
    write(c, "b");
    assert.equal(old.role, "leader", "the isolated node should still believe it leads");
    const calls = read(old);
    c.runFor(2_000);
    assert.equal(calls.length, 0, "a minority must not be able to confirm a read");
    c.heal();
    c.runFor(500);
    assert.equal(calls.length, 1);
    assert.equal(calls[0]?.result.ok, false);
    assert.equal(next.kv.get("x"), "b");
  });

  it("unsafe local reads return stale data from a deposed leader", () => {
    const { c, leader: old } = setup({ raft: { unsafeLocalReads: true } });
    write(c, "a");
    isolate(c, old);
    write(c, "b");
    assert.equal(read(old)[0]?.value, "a");
  });

  it("waits for the new leader to commit an entry of its own term", () => {
    // Elect a leader, then read the instant it takes office, before its no-op can commit.
    const c = new Cluster({ size: 5, seed: 11 });
    assert.ok(c.runUntil(() => c.leader() !== null, 5_000, 1));
    const leader = c.leader() as RaftNode;
    assert.ok(leader.commitIndex < leader.lastLogIndex);
    const calls = read(leader);
    c.runFor(500);
    assert.equal(calls.length, 1);
    const result = calls[0]?.result;
    assert.ok(result?.ok && result.readIndex >= 1);
  });

  it("drops pending reads without answering when the node crashes", () => {
    const { c, leader } = setup();
    const calls = read(leader);
    c.crash(leader.id);
    c.runFor(2_000);
    assert.equal(calls.length, 0);
  });

  it("answers immediately in a single-node cluster", () => {
    const { leader } = setup({ size: 1 });
    assert.equal(read(leader)[0]?.result.ok, true);
  });

  it("confirms every read despite drops, duplicates and reordering", () => {
    const { c, leader } = setup({ network: { dropRate: 0.2, duplicateRate: 0.1, maxDelay: 40 } });
    const all = Array.from({ length: 30 }, () => {
      const calls = read(leader);
      c.runFor(10);
      return calls;
    });
    c.runFor(3_000);
    for (const calls of all) assert.equal(calls.length, 1, "each read is answered exactly once");
  });
});
