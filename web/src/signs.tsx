import type { ReactNode } from "react";
import type { Status, Step } from "./types.ts";

type Sign = Status | Step["status"];

const WORDS: Record<Status, string> = {
  queued: "Queued",
  running: "Running",
  waiting: "Waiting",
  completed: "Completed",
  failed: "Failed",
  cancelled: "Cancelled",
};

/** A shape for each state, so that it can be told apart without its color. */
export function Mark({ of }: { of: Sign }): ReactNode {
  return (
    <svg className={`mark ${of}`} viewBox="0 0 16 16" aria-hidden="true">
      {shape(of)}
    </svg>
  );
}

function shape(of: Sign): ReactNode {
  switch (of) {
    case "completed":
      return <path d="M3 8.5l3.5 3.5L13 4.5" />;
    case "running":
      return <path className="solid" d="M4 2.5l9 5.5-9 5.5z" />;
    case "waiting":
    case "backoff":
      return <path d="M3.5 2.5h9M3.5 13.5h9M4.5 2.5c0 4 7 7 7 11M11.5 2.5c0 4-7 7-7 11" />;
    case "failed":
      return <path d="M3.5 3.5l9 9M12.5 3.5l-9 9" />;
    case "interrupted":
      return <path d="M2 8h4M10 8h4M8.5 3l-1.5 10" />;
    case "cancelled":
      return <path d="M3.5 3.5h9v9h-9z" />;
    case "queued":
      return <circle cx="8" cy="8" r="4.5" />;
  }
}

export function StatusWord({ of }: { of: Status }): ReactNode {
  return (
    <span className="status">
      <Mark of={of} />
      {WORDS[of]}
    </span>
  );
}

export function Emblem(): ReactNode {
  return (
    <svg className="emblem" viewBox="0 0 32 32" aria-hidden="true">
      <path d="M12 28V12a7 7 0 0 1 7-7c4 0 6 3 6 8v3" />
      <path className="bench" d="M4 21h5M15 21h13" />
    </svg>
  );
}
