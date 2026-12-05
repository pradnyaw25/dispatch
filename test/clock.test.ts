import { describe, expect, test } from "bun:test";
import { VirtualClock } from "../src/scheduler/clock";

describe("VirtualClock", () => {
  test("starts at the given time and advanceTo with no timers just moves now", () => {
    const clock = new VirtualClock(1000);
    expect(clock.now()).toBe(1000);
    clock.advanceTo(5000);
    expect(clock.now()).toBe(5000);
    clock.advance(250);
    expect(clock.now()).toBe(5250);
  });

  test("timers fire in `at` order regardless of insertion order", () => {
    const clock = new VirtualClock(0);
    const fired: string[] = [];
    clock.setTimer(300, () => fired.push("c"));
    clock.setTimer(100, () => fired.push("a"));
    clock.setTimer(200, () => fired.push("b"));
    clock.advanceTo(1000);
    expect(fired).toEqual(["a", "b", "c"]);
  });

  test("timers with the same `at` fire in insertion order", () => {
    const clock = new VirtualClock(0);
    const fired: string[] = [];
    clock.setTimer(100, () => fired.push("first"));
    clock.setTimer(100, () => fired.push("second"));
    clock.setTimer(100, () => fired.push("third"));
    clock.advanceTo(100);
    expect(fired).toEqual(["first", "second", "third"]);
  });

  test("timers due after the target do not fire and remain pending", () => {
    const clock = new VirtualClock(0);
    const fired: number[] = [];
    clock.setTimer(100, () => fired.push(100));
    clock.setTimer(500, () => fired.push(500));
    clock.advanceTo(250);
    expect(fired).toEqual([100]);
    expect(clock.pendingCount()).toBe(1);
    expect(clock.nextTimerAt()).toBe(500);
    clock.advanceTo(500);
    expect(fired).toEqual([100, 500]);
    expect(clock.pendingCount()).toBe(0);
  });

  test("a timer armed inside a callback, due before the target, fires in the same advance", () => {
    const clock = new VirtualClock(0);
    const fired: string[] = [];
    clock.setTimer(100, () => {
      fired.push("outer");
      clock.setTimer(150, () => fired.push("inner"));
    });
    clock.advanceTo(1000);
    expect(fired).toEqual(["outer", "inner"]);
  });

  test("a chain of re-arming timers runs to completion within one advance", () => {
    // Models the scheduler's single re-armed timer.
    const clock = new VirtualClock(0);
    const ticks: number[] = [];
    const tick = () => {
      ticks.push(clock.now());
      if (clock.now() < 500) clock.setTimer(clock.now() + 100, tick);
    };
    clock.setTimer(100, tick);
    clock.advanceTo(10_000);
    expect(ticks).toEqual([100, 200, 300, 400, 500]);
  });

  test("now() inside a callback equals that timer's `at`", () => {
    const clock = new VirtualClock(0);
    const seen: number[] = [];
    clock.setTimer(100, () => seen.push(clock.now()));
    clock.setTimer(400, () => seen.push(clock.now()));
    clock.advanceTo(1000);
    expect(seen).toEqual([100, 400]);
    expect(clock.now()).toBe(1000);
  });

  test("a cancelled timer never fires", () => {
    const clock = new VirtualClock(0);
    const fired: string[] = [];
    const cancel = clock.setTimer(100, () => fired.push("cancelled"));
    clock.setTimer(200, () => fired.push("kept"));
    cancel();
    clock.advanceTo(1000);
    expect(fired).toEqual(["kept"]);
  });

  test("cancelling twice or after firing is a no-op", () => {
    const clock = new VirtualClock(0);
    let count = 0;
    const cancel = clock.setTimer(100, () => count++);
    clock.advanceTo(100);
    expect(count).toBe(1);
    cancel();
    cancel();
    expect(clock.pendingCount()).toBe(0);
  });

  test("a timer armed in the past fires at the current time, not earlier", () => {
    const clock = new VirtualClock(1000);
    const seen: number[] = [];
    clock.setTimer(500, () => seen.push(clock.now()));
    clock.advanceTo(1000);
    expect(seen).toEqual([1000]);
  });

  test("cannot move backwards", () => {
    const clock = new VirtualClock(1000);
    expect(() => clock.advanceTo(999)).toThrow();
  });
});
