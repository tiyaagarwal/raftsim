import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Cluster, type ClusterOptions } from "../src/cluster.ts";
import type { Command, RaftNode } from "../src/raft.ts";

const THRESHOLD = 10;

function setup(opts: Partial<ClusterOptions> = {}): { c: Cluster; leader: RaftNode } {
  const c = new Cluster({ size: 3, seed: 21, raft: { snapshotThreshold: THRESHOLD }, ...opts });
  assert.ok(c.runUntil(() => c.leader() !== null, 5_000), "no leader elected");
  return { c, leader: c.leader() as RaftNode };
}

const append = (i: number): Command => ({ kind: "append", key: "log", value: `${i};`, id: `w${i}`, session: { client: "c", seq: i } });
const expected = (n: number): string => Array.from({ length: n }, (_, i) => `${i + 1};`).join("");

/** Append 1..n one at a time, waiting for the leader to apply each. */
function writeUpTo(c: Cluster, from: number, to: number): void {
  for (let i = from; i <= to; i++) {
    assert.ok(c.propose(append(i)).ok);
    assert.ok(c.runUntil(() => c.leader()?.kv.lastSeq("c") === i, 5_000), `write ${i} never applied`);
  }
}

function converge(c: Cluster, n: number): void {
  assert.ok(
    c.runUntil(() => c.upNodes().every((node) => node.kv.get("log") === expected(n)), 10_000),
    "replicas did not converge",
  );
}

describe("log compaction", () => {
  it("keeps every node's log shorter than the threshold", () => {
    const { c } = setup();
    writeUpTo(c, 1, 100);
    converge(c, 100);
    for (const node of c.upNodes()) {
      assert.ok(node.log.snapshotIndex >= 100 - THRESHOLD, `node ${node.id} snapshot at ${node.log.snapshotIndex}`);
      assert.ok(node.log.entries().length < THRESHOLD);
    }
  });

  it("never compacts when the threshold is 0", () => {
    const { c } = setup({ raft: { snapshotThreshold: 0 } });
    writeUpTo(c, 1, 30);
    assert.ok(c.upNodes().every((n) => n.log.snapshotIndex === 0));
  });

  it("restores the state machine from the snapshot on restart", () => {
    const { c } = setup();
    writeUpTo(c, 1, 25);
    converge(c, 25);
    for (const id of c.ids) c.crash(id);
    for (const id of c.ids) c.restart(id);
    for (const node of c.upNodes()) {
      assert.ok(node.lastApplied > 0, "state is available before any message arrives");
      assert.equal(node.lastApplied, node.log.snapshotIndex);
      assert.ok(expected(25).startsWith(node.kv.get("log") ?? "?"));
    }
    converge(c, 25);
  });

  it("catches up a follower that is behind the leader's snapshot", () => {
    const { c, leader } = setup();
    const lagging = c.ids.find((id) => id !== leader.id) as number;
    writeUpTo(c, 1, 3);
    c.crash(lagging);
    writeUpTo(c, 4, 60);
    assert.ok((c.leader() as RaftNode).log.snapshotIndex > c.logOf(lagging).lastIndex, "entries must be gone");
    c.restart(lagging);
    converge(c, 60);
    assert.ok((c.node(lagging) as RaftNode).log.snapshotIndex >= 50);
  });

  it("does not resend a snapshot on every heartbeat while one is in flight", () => {
    const { c, leader } = setup({ network: { minDelay: 90, maxDelay: 90 }, raft: { snapshotThreshold: THRESHOLD, electionTimeoutMin: 600, electionTimeoutMax: 900 } });
    const lagging = c.ids.find((id) => id !== leader.id) as number;
    c.crash(lagging);
    writeUpTo(c, 1, 20);
    c.restart(lagging);
    converge(c, 20);
    c.runFor(1_000);
    assert.ok(c.installsDelivered >= 1 && c.installsDelivered <= 2, `${c.installsDelivered} snapshots delivered`);
  });

  it("survives crashes during catch-up on a lossy, duplicating, reordering network", () => {
    const { c, leader } = setup({ network: { dropRate: 0.2, duplicateRate: 0.2, maxDelay: 60 } });
    const lagging = c.ids.find((id) => id !== leader.id) as number;
    c.crash(lagging);
    writeUpTo(c, 1, 40);
    for (let i = 0; i < 8; i++) {
      c.restart(lagging);
      c.runFor(20 + i * 15);
      c.crash(lagging);
    }
    c.restart(lagging);
    converge(c, 40);
  });

  it("rejects retries of requests that were folded into a snapshot", () => {
    const { c } = setup();
    writeUpTo(c, 1, 30);
    assert.ok(c.propose(append(30)).ok);
    c.runFor(1_000);
    converge(c, 30);
  });
});
