import type { Run, RunRow, Step } from "./types.ts";

const UNITS: [string, number][] = [
  ["d", 86_400_000],
  ["h", 3_600_000],
  ["min", 60_000],
  ["s", 1000],
];

/** The two largest units, such as "3 d 4 h", and more detail for short times. */
export function duration(ms: number): string {
  if (ms < 1) return "0 ms";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 10_000) return `${(ms / 1000).toFixed(1)} s`;
  let rest = Math.round(ms / 1000) * 1000;
  const parts: string[] = [];
  for (const [name, size] of UNITS) {
    const count = Math.floor(rest / size);
    if (count > 0) parts.push(`${count} ${name}`);
    else if (parts.length > 0) break;
    rest -= count * size;
    if (parts.length === 2) break;
  }
  return parts.join(" ");
}

export function clock(iso: string, now = Date.now()): string {
  const date = new Date(iso);
  const time = date.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
  const sameDay = date.toDateString() === new Date(now).toDateString();
  return sameDay ? time : `${date.toLocaleDateString(undefined, { day: "numeric", month: "short" })}, ${time}`;
}

export function ago(iso: string, now = Date.now()): string {
  const ms = now - Date.parse(iso);
  if (ms < 0) return `in ${duration(-ms)}`;
  return ms < 5000 ? "just now" : `${duration(ms).split(" ").slice(0, 2).join(" ")} ago`;
}

/** [3, 0, 1] is step 1 in branch a of the parallel work at 3, and is written 3a1. */
export function position(path: number[]): string {
  return path.map((part, index) => (index % 2 === 0 ? String(part) : letters(part))).join("");
}

export function positionInWords(path: number[]): string {
  const words = path.map((part, index) => (index % 2 === 0 ? `step ${part}` : `branch ${letters(part)}`));
  return words.join(", ");
}

function letters(index: number): string {
  const rest = Math.floor(index / 26);
  return (rest > 0 ? letters(rest - 1) : "") + String.fromCharCode(97 + (index % 26));
}

/** What the run does right now, for the list. */
export function activity(run: RunRow, now: number): string {
  const name = run.now_name ?? "";
  switch (run.status) {
    case "completed":
      return "";
    case "cancelled":
      return "Stopped by a person";
    case "failed":
      return run.error ?? "Failed";
    case "queued":
      return run.losses > 0 && run.steps > 0 ? "Waits for a worker to continue it" : "Waits for a worker";
    default:
  }
  if (run.cancel_requested) return "Is being stopped";
  switch (run.now_kind) {
    case "approval":
      return `Needs your decision: ${name}`;
    case "signal":
      return `Waits for the signal ${name}`;
    case "sleep":
      return `Sleeps, goes on ${run.now_wake_at ? ago(run.now_wake_at, now) : "later"}`;
    case "child":
      return `Waits for ${name}`;
    case "step":
    case "transaction":
      return run.now_wake_at ? `Tries ${name} again ${ago(run.now_wake_at, now)}` : `Runs ${name}`;
    default:
      return run.status === "waiting" && run.available_at ? `Starts ${ago(run.available_at, now)}` : "Runs";
  }
}

/** The state of a step in words. A step can only be running while somebody holds the run. */
export function stepState(step: Step, run: Run): string {
  switch (step.status) {
    case "completed":
      return "Completed";
    case "failed":
      return "Failed";
    case "backoff":
      return step.wake_at && run.finished_at === null ? `Tries again at ${clock(step.wake_at)}` : "Will be tried again";
    case "interrupted":
      return "Interrupted";
    case "running":
      return run.status === "running" ? "Running" : "Interrupted, will run again";
    case "waiting":
      return step.kind === "approval" ? "Needs a decision" : "Waiting";
  }
}

export const KINDS: Record<Step["kind"], string> = {
  step: "step",
  transaction: "transaction",
  sleep: "",
  signal: "waits for a signal",
  approval: "asks a person",
  child: "child run",
  now: "reads the time",
  patch: "version mark",
};
