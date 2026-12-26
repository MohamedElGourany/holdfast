export type Status = "queued" | "running" | "waiting" | "completed" | "failed" | "cancelled";

export interface RunRow {
  id: string;
  workflow: string;
  version: number;
  key: string | null;
  queue: string;
  status: Status;
  cancel_requested: boolean;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  available_at: string | null;
  error: string | null;
  now_kind: Step["kind"] | null;
  now_name: string | null;
  now_wake_at: string | null;
  losses: number;
  steps: number;
}

export interface RunPage {
  runs: RunRow[];
  next: string | null;
}

export interface Overview {
  counts: Record<Status, number>;
  /** Counting stops here. */
  most: number;
  approvals: number;
  workers: { id: string; name: string; slots: number; busy: number; queues: string[]; started_at: string }[];
  schedules: { name: string; workflow: string; cron: string; timezone: string; next_at: string; last_run: string | null }[];
  workflows: string[];
}

export interface Payload {
  text: string;
  cut: number;
}

export interface Problem {
  type: string;
  message: string;
  trace: string | null;
}

export interface Attempt {
  attempt: number;
  worker: string;
  started_at: string;
  finished_at: string | null;
  outcome: "failed" | "interrupted";
  error: Problem | null;
}

export interface Step {
  path: number[];
  kind: "step" | "transaction" | "sleep" | "signal" | "approval" | "child" | "now" | "patch";
  name: string;
  status: "running" | "backoff" | "waiting" | "completed" | "failed" | "interrupted";
  input: Payload | null;
  output: Payload | null;
  error: Problem | null;
  attempt: number;
  past: Attempt[];
  worker: string | null;
  child_id: string | null;
  wake_at: string | null;
  created_at: string;
  started_at: string;
  finished_at: string | null;
}

export interface Tenure {
  fence: number;
  worker: string;
  name: string | null;
  started_at: string;
  ended_at: string | null;
  ended: "parked" | "completed" | "failed" | "cancelled" | "released" | "lost" | null;
  refused: number;
  seen_at: string | null;
}

export interface Action {
  kind: "cancel" | "retry" | "approve" | "reject";
  actor: string | null;
  detail: { note?: string | null; dropped?: string[]; path?: number[] };
  created_at: string;
}

export interface Run {
  id: string;
  workflow: string;
  version: number;
  queue: string;
  key: string | null;
  priority: number;
  status: Status;
  cancel_requested: boolean;
  retries: number;
  parent_id: string | null;
  created_at: string;
  started_at: string | null;
  finished_at: string | null;
  available_at: string | null;
  now: string;
  input: Payload | null;
  output: Payload | null;
  error: Problem | null;
  workers_for_queue: number;
  steps: Step[];
  tenures: Tenure[];
  actions: Action[];
  signals: { name: string; created_at: string }[];
}
