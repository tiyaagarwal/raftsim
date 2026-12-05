import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { runChaos } from "../src/chaos.ts";
import { Cluster } from "../src/cluster.ts";
import type { RaftConfig, RaftNode } from "../src/raft.ts";

function setup(raft: Partial<RaftConfig>, size = 5): { c: Cluster; leader: RaftNode } {
  const c = new Cluster({ size, seed: 31, raft });
  assert.ok(c.runUntil(() => c.leader() !== null, 5_000), "no leader elected");
  c.runFor(500);
  return { c, leader: c.leader() as RaftNode };
}

/** Cut one follower off for a long while, then reconnect it. */
function isolateFollower(c: Cluster, leader: RaftNode): { loner: RaftNode; term: number } {
  const loner = c.upNodes().find((n) => n.id !== leader.id) as RaftNode;
  const term = leader.term;
  c.partition(c.ids.filter((id) => id !== loner.id), [loner.id]);
  c.runFor(5_000);
  return { loner, term };
}

describe("PreVote", () => {
  it("without it, a rejoining node's inflated term deposes a working leader", () => {
    const { c, leader } = setup({ preVote: false });
    const { loner, term } = isolateFollower(c, leader);
    assert.ok(loner.term > term + 5);
    c.heal();
    c.runFor(2_000);
    assert.ok((c.leader() as RaftNode).term >= loner.term);
  });

  it("with it, the isolated node's term never moves and the leader keeps its job", () => {
    const { c, leader } = setup({ preVote: true });
    const { loner, term } = isolateFollower(c, leader);
    assert.equal(loner.term, term);
    c.heal();
    c.runFor(2_000);
    assert.equal(c.leader()?.id, leader.id);
    assert.equal(leader.term, term);
    assert.equal(loner.leaderId, leader.id);
  });

  it("still elects a replacement when the leader crashes", () => {
    const { c, leader } = setup({ preVote: true });
    c.crash(leader.id);
    assert.ok(c.runUntil(() => c.leader() !== null, 5_000));
    assert.equal(c.leader()?.term, leader.term + 1);
  });

  it("works for a single node", () => {
    const { leader } = setup({ preVote: true }, 1);
    assert.equal(leader.role, "leader");
  });

  it("keeps every invariant and recovers under chaos, with fewer elections", () => {
    let plain = 0;
    let pre = 0;
    for (let seed = 1; seed <= 150; seed++) {
      plain += runChaos({ seed }).terms;
      pre += runChaos({ seed, raft: { preVote: true } }).terms;
      runChaos({ seed, raft: { preVote: true, snapshotThreshold: 5 } });
    }
    assert.ok(pre < plain, `${pre} terms with PreVote, ${plain} without`);
  });
});

describe("CheckQuorum", () => {
  /** Leave the leader with a single follower. */
  function strand(c: Cluster, leader: RaftNode): void {
    const friend = c.ids.find((id) => id !== leader.id) as number;
    c.partition([leader.id, friend], c.ids.filter((id) => id !== leader.id && id !== friend));
  }

  it("makes a leader that lost its majority step down", () => {
    const { c, leader } = setup({ checkQuorum: true });
    strand(c, leader);
    c.runFor(1_000);
    assert.notEqual(leader.role, "leader");
    assert.equal(leader.propose({ kind: "noop" }).ok, false);
  });

  it("without it, the stranded leader keeps believing it leads", () => {
    const { c, leader } = setup({ checkQuorum: false });
    strand(c, leader);
    c.runFor(1_000);
    assert.equal(leader.role, "leader");
  });

  it("fails reads waiting on a leader that steps down", () => {
    const { c, leader } = setup({ checkQuorum: true });
    strand(c, leader);
    const results: boolean[] = [];
    leader.read((r) => results.push(r.ok));
    c.runFor(1_000);
    assert.deepEqual(results, [false]);
  });

  it("leaves a healthy leader alone", () => {
    const { c, leader } = setup({ checkQuorum: true });
    c.runFor(20_000);
    assert.equal(c.leader()?.id, leader.id);
    assert.equal(leader.role, "leader");
  });

  it("keeps every invariant and recovers under chaos together with PreVote", () => {
    for (let seed = 1; seed <= 150; seed++) {
      runChaos({ seed, raft: { checkQuorum: true, preVote: true } });
      runChaos({ seed, size: 3, raft: { checkQuorum: true, preVote: true, snapshotThreshold: 5 } });
    }
  });
});
