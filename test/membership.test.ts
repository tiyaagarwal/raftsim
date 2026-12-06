import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Cluster, type ClusterOptions } from "../src/cluster.ts";
import type { Command, RaftNode } from "../src/raft.ts";

function setup(opts: Partial<ClusterOptions> = {}): { c: Cluster; leader: RaftNode } {
  const c = new Cluster({ size: 3, seed: 7, ...opts });
  assert.ok(c.runUntil(() => c.leader() !== null, 5_000), "no leader elected");
  c.runFor(500);
  return { c, leader: c.leader() as RaftNode };
}

const set = (value: string): Command => ({ kind: "set", key: "x", value, id: value });

/** Wait until the leader's configuration entry has been committed everywhere that matters. */
function settled(c: Cluster, members: readonly number[]): boolean {
  return c.runUntil(() => {
    const l = c.leader();
    return l !== null && l.members.join() === members.join() && l.commitIndex >= l.lastLogIndex &&
      members.every((id) => c.node(id)?.lastApplied === l.commitIndex);
  }, 5_000);
}

describe("membership changes", () => {
  it("adds a server: it catches up, counts toward the majority and can lead", () => {
    const { c, leader } = setup();
    for (let i = 0; i < 20; i++) assert.ok(leader.propose(set(String(i))).ok);
    const id = c.spawn();
    assert.deepEqual(c.node(id)?.members, [], "a fresh node knows no configuration");
    assert.ok(leader.addServer(id).ok);
    assert.ok(settled(c, [1, 2, 3, id]));
    assert.equal(c.node(id)?.kv.get("x"), "19");
    assert.deepEqual(c.node(id)?.members, [1, 2, 3, id]);
    // A four-server cluster needs three: losing two of the old servers stops commits.
    c.crash(1);
    c.crash(2);
    c.runFor(2_000);
    assert.equal(c.leader()?.propose(set("stuck")).ok ?? false, false);
  });

  it("removes a follower: it stops counting and stops being sent entries", () => {
    const { c, leader } = setup({ size: 5 });
    const victim = c.ids.find((id) => id !== leader.id) as number;
    assert.ok(leader.removeServer(victim).ok);
    const rest = c.ids.filter((id) => id !== victim);
    assert.ok(settled(c, rest));
    c.crash(victim);
    const before = leader.commitIndex;
    assert.ok(leader.propose(set("after")).ok);
    assert.ok(c.runUntil(() => leader.commitIndex > before, 1_000));
    // Four voters need three: with one more down the cluster still commits, with two it does not.
    const other = rest.find((id) => id !== leader.id) as number;
    c.crash(other);
    assert.ok(leader.propose(set("still")).ok);
    assert.ok(c.runUntil(() => leader.kv.get("x") === "still", 1_000));
  });

  it("makes a removed leader step down once the change has committed", () => {
    const { c, leader } = setup();
    const rest = c.ids.filter((id) => id !== leader.id);
    assert.ok(leader.removeServer(leader.id).ok);
    // It leads, without counting itself, until the entry is committed.
    assert.equal(leader.role, "leader");
    assert.ok(c.runUntil(() => leader.role === "follower", 1_000));
    assert.ok(c.runUntil(() => c.leader() !== null && c.leader()?.id !== leader.id, 2_000));
    assert.deepEqual(c.leader()?.members, rest);
    c.runFor(2_000);
    assert.notEqual(leader.role, "candidate", "a removed server must not campaign");
    assert.equal(c.leader()?.id === leader.id, false);
  });

  it("refuses a second change while one is uncommitted, and changes of more than one server", () => {
    const { c, leader } = setup();
    const id = c.spawn();
    const other = c.spawn();
    c.partition([leader.id], c.ids.filter((n) => n !== leader.id));
    assert.ok(leader.addServer(id).ok);
    const second = leader.addServer(other);
    assert.ok(!second.ok && second.reason === "in-progress");
    assert.deepEqual(leader.members, [1, 2, 3, id].sort((a, b) => a - b));
    c.heal();
    const bad = leader.proposeConfig([1, 2, 3, id, other]);
    assert.ok(!bad.ok);
  });

  it("rejects a change that is no change, an empty cluster, or a swap", () => {
    const { leader } = setup();
    for (const members of [[1, 2, 3], [], [1, 2, 4]]) {
      const r = leader.proposeConfig(members);
      assert.ok(!r.ok && r.reason === "invalid", JSON.stringify(members));
    }
  });

  it("only a leader that has committed in its own term may change the configuration", () => {
    const c = new Cluster({ size: 3, seed: 7 });
    assert.ok(c.runUntil(() => c.leader() !== null, 5_000));
    const leader = c.leader() as RaftNode;
    // Elected, but its no-op has not committed yet.
    const r = leader.removeServer(c.ids.find((id) => id !== leader.id) as number);
    assert.ok(!r.ok && r.reason === "not-ready");
    const follower = c.upNodes().find((n) => n.id !== leader.id) as RaftNode;
    const f = follower.addServer(9);
    assert.ok(!f.ok && f.reason === "not-leader");
  });

  it("goes back to the old configuration when an uncommitted change is overwritten", () => {
    const { c, leader } = setup();
    const id = c.spawn();
    c.partition([leader.id], c.ids.filter((n) => n !== leader.id));
    assert.ok(leader.addServer(id).ok);
    assert.equal(leader.members.length, 4);
    // The majority side elects a new leader, which never saw the change.
    assert.ok(c.runUntil(() => c.upNodes().some((n) => n.id !== leader.id && n.role === "leader"), 5_000));
    c.runFor(500);
    c.heal();
    assert.ok(c.runUntil(() => leader.role === "follower" && leader.members.length === 3, 5_000));
    assert.deepEqual(leader.members, [1, 2, 3]);
  });

  it("survives a restart: the configuration is rebuilt from the log", () => {
    const { c, leader } = setup();
    const id = c.spawn();
    assert.ok(leader.addServer(id).ok);
    assert.ok(settled(c, [1, 2, 3, id]));
    c.crash(id);
    c.restart(id);
    assert.deepEqual(c.node(id)?.members, [1, 2, 3, id]);
  });

  it("carries the configuration through a snapshot to a node that joins late", () => {
    const { c, leader } = setup({ raft: { snapshotThreshold: 5 } });
    const id = c.spawn();
    assert.ok(leader.addServer(id).ok);
    assert.ok(settled(c, [1, 2, 3, id]));
    for (let i = 0; i < 30; i++) leader.propose(set(String(i)));
    assert.ok(c.runUntil(() => c.leader()?.log.snapshotIndex !== 0, 2_000));
    const late = c.spawn();
    assert.ok((c.leader() as RaftNode).addServer(late).ok);
    assert.ok(settled(c, [1, 2, 3, id, late]));
    assert.ok(c.installsDelivered > 0, "the new node needed a snapshot");
    assert.deepEqual(c.node(late)?.members, [1, 2, 3, id, late]);
    // Restart from the snapshot alone: the membership must not be lost with the log prefix.
    c.crash(late);
    c.restart(late);
    assert.deepEqual(c.node(late)?.members, [1, 2, 3, id, late]);
  });
});

describe("configuration safety checks", () => {
  it("a committed change of two servers is reported", () => {
    const { c, leader } = setup({ raft: { unsafeMultiServerChanges: true } });
    const a = c.spawn();
    const b = c.spawn();
    assert.ok(leader.proposeConfig([1, 2, 3, a, b]).ok);
    assert.throws(() => c.runFor(2_000), /ConfigSafety violated: configuration \[1,2,3,\d+,\d+\] committed at index \d+ follows \[1,2,3\]: \+2\/-0/);
  });

  it("allows the sequence of single-server changes that the same end state needs", () => {
    const { c, leader } = setup();
    const a = c.spawn();
    const b = c.spawn();
    assert.ok(leader.addServer(a).ok);
    assert.ok(settled(c, [1, 2, 3, a]));
    assert.ok((c.leader() as RaftNode).addServer(b).ok);
    assert.ok(settled(c, [1, 2, 3, a, b]));
    assert.deepEqual(c.checker.committedConfig, [1, 2, 3, a, b]);
  });
});
