import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { runChaos } from "../src/chaos.ts";
import { Cluster, type ClusterOptions } from "../src/cluster.ts";
import type { Command, RaftNode } from "../src/raft.ts";

function setup(opts: Partial<ClusterOptions> = {}): { c: Cluster; leader: RaftNode; target: RaftNode } {
  const c = new Cluster({ size: 5, seed: 41, ...opts });
  assert.ok(c.runUntil(() => c.leader() !== null, 5_000), "no leader elected");
  c.runFor(500);
  const leader = c.leader() as RaftNode;
  const target = c.upNodes().find((n) => n.id !== leader.id) as RaftNode;
  return { c, leader, target };
}

const set = (value: string): Command => ({ kind: "set", key: "x", value, id: value });

describe("leadership transfer", () => {
  it("hands over to the chosen node within a couple of round trips, in one term", () => {
    const { c, leader, target } = setup();
    const term = leader.term;
    assert.ok(leader.transferLeadership(target.id));
    c.runFor(100);
    assert.equal(c.leader()?.id, target.id);
    assert.equal(target.term, term + 1);
    assert.equal(leader.role, "follower");
  });

  it("is not blocked by PreVote or CheckQuorum", () => {
    const { c, leader, target } = setup({ raft: { preVote: true, checkQuorum: true } });
    assert.ok(leader.transferLeadership(target.id));
    c.runFor(100);
    assert.equal(c.leader()?.id, target.id);
  });

  it("first brings a lagging successor up to date", () => {
    const { c, leader, target } = setup();
    c.crash(target.id);
    for (let i = 0; i < 200; i++) assert.ok(leader.propose(set(String(i))).ok);
    c.restart(target.id);
    assert.ok(leader.transferLeadership(target.id));
    assert.ok(c.runUntil(() => c.leader()?.id === target.id, 1_000));
    assert.ok(c.runUntil(() => c.leader()?.kv.get("x") === "199", 1_000));
  });

  it("refuses writes while handing over, and points at the successor", () => {
    const { leader, target } = setup();
    assert.ok(leader.transferLeadership(target.id));
    assert.deepEqual(leader.propose(set("late")), { ok: false, leaderHint: target.id });
    assert.equal(leader.transferLeadership(target.id), false, "one transfer at a time");
  });

  it("gives up on an unreachable successor and accepts writes again", () => {
    const { c, leader, target } = setup();
    c.crash(target.id);
    assert.ok(leader.transferLeadership(target.id));
    assert.equal(leader.propose(set("during")).ok, false);
    c.runFor(500);
    assert.equal(leader.role, "leader");
    assert.ok(leader.propose(set("after")).ok);
  });

  it("is refused by followers and for unknown targets", () => {
    const { leader, target } = setup();
    assert.equal(target.transferLeadership(leader.id), false);
    assert.equal(leader.transferLeadership(leader.id), false);
    assert.equal(leader.transferLeadership(99), false);
  });
});

describe("leadership transfer under chaos", () => {
  it("keeps every invariant, alone and combined with the other options", () => {
    let transfers = 0;
    for (let seed = 1; seed <= 100; seed++) {
      transfers += runChaos({ seed, transfers: true }).transfers;
      runChaos({ seed, transfers: true, raft: { preVote: true, checkQuorum: true, snapshotThreshold: 10 } });
    }
    assert.ok(transfers > 100, `only ${transfers} transfers were started`);
  });
});
