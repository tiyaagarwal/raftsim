import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { measureBurst, measureCommitLatency } from "../src/bench.ts";
import { runChaos } from "../src/chaos.ts";
import { Cluster } from "../src/cluster.ts";
import type { Command, RaftNode } from "../src/raft.ts";

const set = (i: number): Command => ({ kind: "set", key: "x", value: String(i), id: `v${i}` });

function leaderOf(batchDelay: number): { c: Cluster; leader: RaftNode } {
  const c = new Cluster({ size: 3, seed: 5, raft: { batchDelay } });
  assert.ok(c.runUntil(() => c.leader() !== null, 5_000));
  c.runFor(500);
  return { c, leader: c.leader() as RaftNode };
}

describe("batching proposals", () => {
  it("sends one message per follower for a burst, instead of one per proposal", () => {
    const sentFor = (batchDelay: number): number => {
      const { c, leader } = leaderOf(batchDelay);
      const before = c.messagesSent;
      for (let i = 0; i < 20; i++) assert.ok(leader.propose(set(i)).ok);
      c.runFor(30);
      assert.equal(leader.kv.get("x"), "19");
      return c.messagesSent - before;
    };
    const unbatched = sentFor(0);
    const batched = sentFor(5);
    assert.ok(batched * 3 < unbatched, `${batched} messages batched vs ${unbatched} unbatched`);
  });

  it("holds an entry back for at most the batch delay", () => {
    const { c, leader } = leaderOf(10);
    const follower = c.upNodes().find((n) => n.id !== leader.id) as RaftNode;
    const index = leader.propose(set(1));
    assert.ok(index.ok);
    c.runFor(9);
    assert.equal(follower.lastLogIndex < index.index, true, "not sent yet");
    assert.ok(c.runUntil(() => follower.lastLogIndex >= index.index, 100));
  });

  it("drops a pending flush when the leader is deposed, and still replicates after re-election", () => {
    const { c, leader } = leaderOf(10);
    assert.ok(leader.propose(set(1)).ok);
    c.partition([leader.id], c.ids.filter((id) => id !== leader.id));
    c.runFor(3_000);
    c.heal();
    assert.ok(c.runUntil(() => c.upNodes().every((n) => n.term === (c.leader()?.term ?? -1)), 5_000));
    const next = c.leader() as RaftNode;
    assert.ok(next.propose(set(2)).ok);
    assert.ok(c.runUntil(() => c.upNodes().every((n) => n.kv.get("x") === "2"), 2_000));
  });

  it("trades latency for messages in the benchmarks", () => {
    const base = measureCommitLatency({ size: 5, seed: 2 }, 40);
    const held = measureCommitLatency({ size: 5, seed: 2, raft: { batchDelay: 8 } }, 40);
    assert.ok(held.p50 >= base.p50 + 3, `${held.p50} vs ${base.p50}`);
    const a = measureBurst({ size: 5, seed: 2 }, 50);
    const b = measureBurst({ size: 5, seed: 2, raft: { batchDelay: 8 } }, 50);
    assert.ok(b.messagesPerEntry * 3 < a.messagesPerEntry, `${b.messagesPerEntry} vs ${a.messagesPerEntry}`);
  });

  it("rejects a negative delay", () => {
    assert.throws(() => new Cluster({ size: 3, seed: 1, raft: { batchDelay: -1 } }), /batch delay/);
  });

  it("keeps every property under chaos, with and without membership changes", () => {
    for (let seed = 1; seed <= 30; seed++) {
      runChaos({ seed, raft: { batchDelay: 10 } });
      runChaos({ seed, membership: true, raft: { batchDelay: 10, snapshotThreshold: 10 } });
    }
  });
});
