/**
 * Grow a three-server cluster to five, then replace its leader, while it keeps
 * serving writes. Run with: node examples/membership.ts
 */
import { Cluster } from "../src/cluster.ts";
import type { Command, RaftNode } from "../src/raft.ts";

const write = (n: number): Command => ({ kind: "set", key: "counter", value: String(n), id: `w${n}` });
const c = new Cluster({ size: 3, seed: 11 });
const leaderNow = (): RaftNode => c.leader() as RaftNode;

c.runUntil(() => c.leader() !== null, 5_000);
c.runFor(500);
console.log(`leader n${leaderNow().id}, members [${leaderNow().members}]`);

for (let i = 1; i <= 10; i++) leaderNow().propose(write(i));

for (let step = 0; step < 2; step++) {
  const id = c.spawn();
  const r = leaderNow().addServer(id);
  console.log(`n${id} spawned empty; addServer -> ${r.ok ? `entry ${r.index} in term ${r.term}` : r.reason}`);
  c.runUntil(() => c.checker.committedConfig.includes(id) && c.node(id)?.lastApplied === leaderNow().commitIndex, 5_000);
  console.log(`  committed; n${id} has counter=${c.node(id)?.kv.get("counter")}, members [${c.node(id)?.members}]`);
}

const old = leaderNow();
console.log(`removing the leader, n${old.id}`);
old.removeServer(old.id);
c.runUntil(() => old.role === "follower" && c.leader() !== null && c.leader() !== old, 5_000);
console.log(`n${old.id} stepped down; n${leaderNow().id} leads with members [${leaderNow().members}]`);
leaderNow().propose(write(11));
c.runFor(500);
console.log(`counter=${leaderNow().kv.get("counter")} on the new leader; removed n${old.id} stays at counter=${old.kv.get("counter")}`);
