import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Rng } from "../src/rng.ts";
import { Simulator } from "../src/sim.ts";

describe("Rng", () => {
  it("is deterministic per seed and differs across seeds", () => {
    const draw = (seed: number): number[] => {
      const r = new Rng(seed);
      return Array.from({ length: 8 }, () => r.next());
    };
    assert.deepEqual(draw(42), draw(42));
    assert.notDeepEqual(draw(1), draw(2));
  });

  it("keeps int() inside its half-open range", () => {
    const r = new Rng(7);
    for (let i = 0; i < 10_000; i++) {
      const v = r.int(3, 9);
      assert.ok(v >= 3 && v < 9 && Number.isInteger(v));
    }
    assert.throws(() => r.int(5, 5), RangeError);
  });

  it("shuffles into a permutation", () => {
    const out = new Rng(3).shuffle([1, 2, 3, 4, 5, 6]);
    assert.deepEqual([...out].sort(), [1, 2, 3, 4, 5, 6]);
  });
});

describe("Simulator", () => {
  it("runs events in time order, FIFO within a tick", () => {
    const sim = new Simulator();
    const seen: string[] = [];
    sim.schedule(5, () => seen.push("b"));
    sim.schedule(1, () => seen.push("a"));
    sim.schedule(5, () => seen.push("c"));
    sim.runUntil(10);
    assert.deepEqual(seen, ["a", "b", "c"]);
    assert.equal(sim.now, 10);
  });

  it("does not run cancelled events or events past the horizon", () => {
    const sim = new Simulator();
    const seen: number[] = [];
    const cancel = sim.schedule(2, () => seen.push(2));
    sim.schedule(3, () => seen.push(3));
    sim.schedule(20, () => seen.push(20));
    cancel();
    sim.runUntil(10);
    assert.deepEqual(seen, [3]);
    assert.equal(sim.processed, 1);
  });

  it("lets events schedule further events", () => {
    const sim = new Simulator();
    let ticks = 0;
    const tick = (): void => {
      ticks++;
      sim.schedule(10, tick);
    };
    sim.schedule(0, tick);
    sim.runUntil(95);
    assert.equal(ticks, 10); // t = 0, 10, ..., 90
  });

  it("rejects negative delays", () => {
    assert.throws(() => new Simulator().schedule(-1, () => {}), RangeError);
  });
});

describe("Simulator against a sorted list", () => {
  it("runs random schedules, with cancellations and nested events, in (time, insertion) order", () => {
    for (let seed = 1; seed <= 500; seed++) {
      const rng = new Rng(seed);
      const sim = new Simulator();
      const scheduled: { id: number; time: number; cancel: () => void; cancelled: boolean }[] = [];
      const ran: number[] = [];
      const add = (depth: number): void => {
        const id = scheduled.length;
        const delay = rng.int(0, 20);
        const cancel = sim.schedule(delay, () => {
          ran.push(id);
          if (depth < 2 && rng.chance(0.3)) add(depth + 1);
          if (rng.chance(0.2)) kill();
        });
        scheduled.push({ id, time: sim.now + delay, cancel, cancelled: false });
      };
      const kill = (): void => {
        const victim = rng.pick(scheduled);
        if (!ran.includes(victim.id)) victim.cancelled = true;
        victim.cancel();
      };
      for (let i = rng.int(1, 60); i > 0; i--) add(0);
      for (let i = rng.int(0, 10); i > 0; i--) kill();
      for (let t = 0; t <= 100; t += rng.int(1, 15)) sim.runUntil(t);
      sim.runUntil(200);
      // Sorting by time is stable and ids are handed out in insertion order.
      const expected = scheduled
        .filter((e) => !e.cancelled)
        .sort((a, b) => a.time - b.time)
        .map((e) => e.id);
      assert.deepEqual(ran, expected, `seed ${seed}`);
      assert.equal(sim.processed, ran.length);
      assert.equal(sim.pending, 0);
    }
  });
});
