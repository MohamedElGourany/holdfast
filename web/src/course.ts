// What the chart of a run shows, worked out from its history.

import type { Run, Step, Tenure } from "./types.ts";
import type { Span } from "./scale.ts";

export interface Leg extends Span {
  lane: number;
  tenure: Tenure;
  /** The last sign of life of a worker that was lost. After that nobody knows what it did. */
  silentFrom: number | null;
}

export interface Course {
  start: number;
  end: number;
  lanes: { worker: string; name: string }[];
  legs: Leg[];
}

export interface Bar extends Span {
  state: "done" | "failed" | "interrupted" | "running" | "waiting";
}

export function courseOf(run: Run, now: number): Course {
  const start = Date.parse(run.created_at);
  const end = Math.max(start + 1, run.finished_at ? Date.parse(run.finished_at) : now);
  const lanes: Course["lanes"] = [];
  const legs = run.tenures.map((tenure): Leg => {
    let lane = lanes.findIndex((each) => each.worker === tenure.worker);
    if (lane < 0) {
      lane = lanes.length;
      lanes.push({ worker: tenure.worker, name: tenure.name ?? tenure.worker.slice(0, 8) });
    }
    const from = Date.parse(tenure.started_at);
    const to = tenure.ended_at ? Date.parse(tenure.ended_at) : end;
    const seen = lastSign(run, tenure, from, to);
    return { lane, tenure, from, to, silentFrom: tenure.ended === "lost" ? Math.min(to, Math.max(from, seen)) : null };
  });
  return { start, end, lanes, legs };
}

/** The last extension of the lease, or the last thing the worker wrote down, whichever came later. */
function lastSign(run: Run, tenure: Tenure, from: number, to: number): number {
  const attempts = run.steps.flatMap((step) => [...step.past, step]).filter((attempt) => attempt.worker === tenure.worker);
  const times = attempts.flatMap((attempt) => [attempt.started_at, attempt.finished_at]).concat(tenure.seen_at);
  return Math.max(from, ...times.map((time) => (time ? Date.parse(time) : 0)).filter((time) => time <= to));
}

/** One bar for each attempt. How long an interrupted one really ran is not known. It is drawn until its worker was
 * given up. */
export function barsOf(step: Step, run: Run, course: Course): Bar[] {
  const bars: Bar[] = step.past.map((attempt) => ({
    from: Date.parse(attempt.started_at),
    to: attempt.finished_at ? Date.parse(attempt.finished_at) : lostAt(attempt.worker, Date.parse(attempt.started_at), course),
    state: attempt.outcome,
  }));
  const working = step.kind === "step" || step.kind === "transaction";
  const from = Date.parse(working ? step.started_at : step.created_at);
  if (step.finished_at) {
    const failed = step.status === "failed" || step.status === "backoff";
    bars.push({ from, to: Date.parse(step.finished_at), state: failed ? "failed" : working ? "done" : "waiting" });
  } else if (step.status === "running" && run.status === "running") {
    bars.push({ from, to: course.end, state: "running" });
  } else if (step.status === "running" || (step.status === "interrupted" && working)) {
    bars.push({ from, to: lostAt(step.worker, from, course), state: "interrupted" });
  } else {
    bars.push({ from, to: course.end, state: "waiting" });
  }
  return bars;
}

function lostAt(worker: string | null, from: number, course: Course): number {
  const leg = course.legs.find((each) => each.tenure.worker === worker && each.from <= from && from <= each.to);
  return leg ? leg.to : from;
}
