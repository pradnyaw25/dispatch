/**
 * Clock abstraction.
 *
 * Every time-dependent decision in the scheduler goes through a Clock. In
 * production that is RealClock; in tests and the simulator it is
 * VirtualClock, which lets us drive time deterministically with no real
 * timers.
 *
 * `setTimer` takes an absolute epoch-ms timestamp, not a delay: the scheduler
 * computes "the next interesting moment" and the clock decides how to wait.
 * It returns a cancel function because the scheduler keeps exactly one timer
 * armed and must cancel the previous one on every re-arm.
 */
export interface Clock {
  /** Current time in epoch milliseconds. */
  now(): number;
  /** Run `fn` once at (or as soon as possible after) `at`. Returns a cancel function. */
  setTimer(at: number, fn: () => void): () => void;
}

/** Largest delay setTimeout accepts; larger values overflow and fire immediately. */
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

export class RealClock implements Clock {
  now(): number {
    return Date.now();
  }

  setTimer(at: number, fn: () => void): () => void {
    // Clamp so a far-future timer waits instead of firing at once. Firing
    // early is harmless: tick() re-checks state and re-arms.
    const delay = Math.min(Math.max(0, at - Date.now()), MAX_TIMEOUT_MS);
    const handle = setTimeout(fn, delay);
    return () => clearTimeout(handle);
  }
}

interface PendingTimer {
  at: number;
  /** Insertion counter so timers with equal `at` fire in insertion order. */
  seq: number;
  fn: () => void;
}

export class VirtualClock implements Clock {
  private current: number;
  private seq = 0;
  private pending: PendingTimer[] = [];

  constructor(start = 0) {
    this.current = start;
  }

  now(): number {
    return this.current;
  }

  setTimer(at: number, fn: () => void): () => void {
    const timer: PendingTimer = { at, seq: this.seq++, fn };
    this.pending.push(timer);
    return () => {
      const i = this.pending.indexOf(timer);
      if (i !== -1) this.pending.splice(i, 1);
    };
  }

  /** Number of timers not yet fired or cancelled. */
  pendingCount(): number {
    return this.pending.length;
  }

  /** Earliest pending timer time, or undefined if none. */
  nextTimerAt(): number | undefined {
    const next = this.earliest();
    return next?.at;
  }

  /**
   * Move time forward to `t`, firing every timer due on the way, in order.
   *
   * The pending list is re-scanned on every iteration rather than snapshotted,
   * because a callback commonly arms a new timer that is also due before `t`
   * and must fire within this same advance. `now()` is set to each timer's
   * `at` before its callback runs, so code inside sees the correct time.
   */
  advanceTo(t: number): void {
    if (t < this.current) {
      throw new Error(`VirtualClock cannot go backwards (now=${this.current}, target=${t})`);
    }
    for (;;) {
      const next = this.earliest();
      if (!next || next.at > t) break;
      this.pending.splice(this.pending.indexOf(next), 1);
      // A timer armed "in the past" (at < now) fires at the current time.
      this.current = Math.max(this.current, next.at);
      next.fn();
    }
    this.current = t;
  }

  /** Move time forward by `ms`. */
  advance(ms: number): void {
    this.advanceTo(this.current + ms);
  }

  private earliest(): PendingTimer | undefined {
    let best: PendingTimer | undefined;
    for (const timer of this.pending) {
      if (!best || timer.at < best.at || (timer.at === best.at && timer.seq < best.seq)) {
        best = timer;
      }
    }
    return best;
  }
}
