import assert from "node:assert/strict";
import { test } from "node:test";
import { barsOf, courseOf } from "../src/course.ts";
import { activity, duration, position, positionInWords, stepState } from "../src/format.ts";
import type { Run, RunRow, Step, Tenure } from "../src/types.ts";

const at = (seconds: number): string => new Date(Date.UTC(2026, 0, 1, 12, 0, seconds)).toISOString();
const ms = (seconds: number): number => Date.parse(at(seconds));

function tenure(fence: number, worker: string, from: number, to: number | null, ended: Tenure["ended"], seen = from): Tenure {
  return { fence, worker, name: worker, started_at: at(from), ended_at: to === null ? null : at(to), ended, refused: 0, seen_at: at(seen) };
}

const step: Step = {
  path: [1], kind: "step", name: "pay", status: "completed", input: null, output: null, error: null, attempt: 2,
  past: [{ attempt: 1, worker: "a", started_at: at(2), finished_at: null, outcome: "interrupted", error: null }],
  worker: "b", child_id: null, wake_at: null, created_at: at(2), started_at: at(9), finished_at: at(11),
}; // prettier-ignore

const run: Run = {
  id: "x", workflow: "flow", version: 1, queue: "default", key: null, priority: 0, status: "completed", cancel_requested: false,
  retries: 0, parent_id: null, created_at: at(0), started_at: at(1), finished_at: at(12), available_at: null, now: at(12),
  input: null, output: null, error: null, workers_for_queue: 1, steps: [step], actions: [], signals: [],
  tenures: [tenure(1, "a", 1, 8, "lost", 4), tenure(2, "b", 8, 12, "completed")],
}; // prettier-ignore

test("a lost worker is silent from its last sign of life on", () => {
  const course = courseOf(run, ms(99));
  assert.deepEqual(course.lanes.map((lane) => lane.name), ["a", "b"]);
  assert.equal(course.end, ms(12));
  assert.deepEqual(course.legs.map((leg) => [leg.lane, leg.silentFrom]), [[0, ms(4)], [1, null]]);
});

test("an interrupted attempt is drawn until its worker was given up", () => {
  assert.deepEqual(barsOf(step, run, courseOf(run, 0)), [
    { from: ms(2), to: ms(8), state: "interrupted" },
    { from: ms(9), to: ms(11), state: "done" },
  ]);
});

test("a step can only be running while somebody holds the run", () => {
  const running: Step = { ...step, status: "running", past: [], worker: "a", started_at: at(2), finished_at: null };
  const orphaned: Run = { ...run, status: "queued", finished_at: null };
  assert.equal(stepState(running, orphaned), "Interrupted, will run again");
  assert.equal(barsOf(running, orphaned, courseOf(orphaned, ms(20)))[0]?.state, "interrupted");
  const held: Run = { ...run, status: "running", finished_at: null };
  assert.equal(barsOf(running, held, courseOf(held, ms(20)))[0]?.to, ms(20));
});

test("durations have two units at most", () => {
  const texts = [0, 12, 1500, 59_999, 61_000, 3_600_000, 86_400_000 * 3 + 3_600_000 * 4 + 5000].map(duration);
  assert.deepEqual(texts, ["0 ms", "12 ms", "1.5 s", "1 min", "1 min 1 s", "1 h", "3 d 4 h"]);
});

test("positions are short and can be read out", () => {
  assert.equal(position([3, 0, 1]), "3a1");
  assert.equal(position([3, 27, 2]), "3ab2");
  assert.equal(positionInWords([3, 0, 1]), "step 3, branch a, step 1");
});

test("the list says what a run is doing", () => {
  const row: RunRow = {
    id: "x", workflow: "flow", version: 1, key: null, queue: "default", status: "waiting", cancel_requested: false,
    created_at: at(0), started_at: at(0), finished_at: null, available_at: null, error: null, now_kind: "approval",
    now_name: "refund", now_wake_at: null, losses: 0, steps: 2,
  }; // prettier-ignore
  assert.equal(activity(row, ms(0)), "Needs your decision: refund");
  assert.equal(activity({ ...row, now_kind: "step", now_wake_at: at(30) }, ms(0)), "Tries refund again in 30 s");
  assert.equal(activity({ ...row, status: "queued", losses: 1 }, ms(0)), "Waits for a worker to continue it");
  assert.equal(activity({ ...row, status: "failed", error: "ValueError" }, ms(0)), "ValueError");
});
