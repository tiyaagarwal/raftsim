/**
 * Single-threaded discrete-event simulator.
 *
 * Time is an abstract integer tick. Events scheduled for the same tick run in
 * the order they were scheduled (FIFO by sequence number), which keeps runs
 * deterministic.
 */

interface ScheduledEvent {
  readonly time: number;
  readonly seq: number;
  readonly fn: () => void;
  cancelled: boolean;
}

export type Cancel = () => void;

function before(a: ScheduledEvent, b: ScheduledEvent): boolean {
  return a.time < b.time || (a.time === b.time && a.seq < b.seq);
}

export class Simulator {
  #now = 0;
  #seq = 0;
  #processed = 0;
  readonly #heap: ScheduledEvent[] = [];

  get now(): number {
    return this.#now;
  }

  /** Number of (non-cancelled) events executed so far. */
  get processed(): number {
    return this.#processed;
  }

  /** Number of events still queued, including cancelled ones not yet popped. */
  get pending(): number {
    return this.#heap.length;
  }

  schedule(delay: number, fn: () => void): Cancel {
    if (!Number.isFinite(delay) || delay < 0) throw new RangeError(`invalid delay ${delay}`);
    const ev: ScheduledEvent = { time: this.#now + delay, seq: this.#seq++, fn, cancelled: false };
    this.#push(ev);
    return () => {
      ev.cancelled = true;
    };
  }

  /** Run every event due at or before `time`, then advance the clock to `time`. */
  runUntil(time: number): void {
    for (;;) {
      const top = this.#heap[0];
      if (top === undefined || top.time > time) break;
      this.#pop();
      if (top.cancelled) continue;
      this.#now = top.time;
      this.#processed++;
      top.fn();
    }
    if (time > this.#now) this.#now = time;
  }

  #push(ev: ScheduledEvent): void {
    const h = this.#heap;
    h.push(ev);
    let i = h.length - 1;
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (!before(h[i] as ScheduledEvent, h[parent] as ScheduledEvent)) break;
      [h[i], h[parent]] = [h[parent] as ScheduledEvent, h[i] as ScheduledEvent];
      i = parent;
    }
  }

  #pop(): void {
    const h = this.#heap;
    const last = h.pop();
    if (last === undefined || h.length === 0) return;
    h[0] = last;
    let i = 0;
    for (;;) {
      const l = 2 * i + 1;
      const r = l + 1;
      let m = i;
      if (l < h.length && before(h[l] as ScheduledEvent, h[m] as ScheduledEvent)) m = l;
      if (r < h.length && before(h[r] as ScheduledEvent, h[m] as ScheduledEvent)) m = r;
      if (m === i) break;
      [h[i], h[m]] = [h[m] as ScheduledEvent, h[i] as ScheduledEvent];
      i = m;
    }
  }
}
