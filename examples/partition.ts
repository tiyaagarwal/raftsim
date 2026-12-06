/**
 * A leader is cut off from the majority. Shows what each side can and cannot do,
 * and how a stale leader's reads and writes are handled. Run: node examples/partition.ts
 */
import { Cluster } from "../src/cluster.ts";
import type { RaftNode } from "../src/raft.ts";

const c = new Cluster({ size: 5, seed: 3, raft: { checkQuorum: true, preVote: true } });
c.runUntil(() => c.leader() !== null, 5_000);
c.runFor(500);
const old = c.leader() as RaftNode;
console.log(`n${old.id} leads term ${old.term}`);
old.propose({ kind: "set", key: "x", value: "before", id: "a" });
c.runFor(200);

const others = c.ids.filter((id) => id !== old.id);
c.partition([old.id], others);
console.log(`partitioned n${old.id} away from [${others}]`);
const doomed = old.propose({ kind: "set", key: "x", value: "doomed", id: "b" });
console.log(`the isolated leader still accepts a write: ${doomed.ok}`);
old.read((r) => console.log(`its read request: ${r.ok ? "answered" : "refused"}`));
c.runFor(3_000);
console.log(`after 3000 ticks n${old.id} is a ${old.role}; reads are refused: ${(() => {
  let refused = false;
  old.read((r) => (refused = !r.ok));
  return refused;
})()}`);
const fresh = c.leader() as RaftNode;
console.log(`majority side elected n${fresh.id} in term ${fresh.term}`);
fresh.propose({ kind: "set", key: "x", value: "after", id: "c" });
c.runFor(300);

c.heal();
c.runUntil(() => c.upNodes().every((n) => n.kv.get("x") === "after"), 5_000);
console.log(`healed: every node has x=${old.kv.get("x")}; the doomed write was discarded: ${!old.log.entries().some((e) => e.command.kind === "set" && e.command.id === "b")}`);
