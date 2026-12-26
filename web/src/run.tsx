import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { post, useLive, useNow } from "./api.ts";
import { courseOf } from "./course.ts";
import { ago, clock, duration } from "./format.ts";
import { Link } from "./link.tsx";
import { Passage } from "./passage.tsx";
import { makeScale } from "./scale.ts";
import { StatusWord } from "./signs.tsx";
import { Data, Steps, Trouble } from "./steps.tsx";
import type { Action, Run, Step } from "./types.ts";

export function RunView({ id }: { id: string }): ReactNode {
  const [ended, setEnded] = useState(false);
  const { data: run, error, refresh } = useLive<Run>(`/api/runs/${id}`, ended ? 5000 : 1000);
  const tick = useNow(ended ? null : 500);
  // The server's clock and the one of this browser may differ, and the history is written with the former.
  const skew = useRef(0);
  useEffect(() => {
    if (run) skew.current = Date.parse(run.now) - Date.now();
    setEnded(run?.finished_at != null);
    document.title = run ? `${run.workflow} | Holdfast` : "Holdfast";
  }, [run]);

  const now = tick + skew.current;
  const course = useMemo(() => (run ? courseOf(run, now) : null), [run, run?.finished_at ? 0 : now]);
  const scale = useMemo(() => (course ? makeScale(course.legs, course.start, course.end) : null), [course]);

  if (!run || !course || !scale) {
    return (
      <main className="run">
        <p>
          <Link to="/">All runs</Link>
        </p>
        {error && <p className="trouble">{error.message}</p>}
      </main>
    );
  }
  const questions = run.finished_at ? [] : run.steps.filter((step) => step.kind === "approval" && step.status === "waiting");
  return (
    <main className="run">
      <p>
        <Link to="/">All runs</Link>
        {run.parent_id && (
          <>
            , <Link to={`/runs/${run.parent_id}`}>the run that started this one</Link>
          </>
        )}
      </p>
      <div className="title">
        <h1>{run.workflow}</h1>
        <StatusWord of={run.status} />
        <Controls run={run} refresh={refresh} />
      </div>
      <Facts run={run} now={now} />
      {run.error && <Trouble problem={run.error} />}
      {run.status === "queued" && run.workers_for_queue === 0 && (
        <p className="trouble">No worker serves the queue {run.queue}, so this run cannot go on. Start one with holdfast worker.</p>
      )}
      {questions.map((step) => (
        <Question key={step.path.join()} run={run} step={step} refresh={refresh} />
      ))}
      {course.legs.length > 0 && <Passage course={course} scale={scale} />}
      <Steps run={run} course={course} scale={scale} />
      <div className="payloads ends">
        {run.input && <Data title="Input of the run" payload={run.input} />}
        {run.output && <Data title="Result of the run" payload={run.output} />}
      </div>
      {run.actions.length > 0 && <Actions actions={run.actions} />}
      {run.signals.length > 0 && (
        <p>
          Signals nobody has asked for so far: {run.signals.map((signal) => `${signal.name} (${clock(signal.created_at)})`).join(", ")}
        </p>
      )}
    </main>
  );
}

function Facts({ run, now }: { run: Run; now: number }): ReactNode {
  const from = Date.parse(run.created_at);
  return (
    <dl className="facts">
      {run.key && <Fact name="Key">{run.key}</Fact>}
      <Fact name="Started">
        <span title={clock(run.created_at)}>{ago(run.created_at, now)}</span>
      </Fact>
      <Fact name={run.finished_at ? "Took" : "So far"}>{duration((run.finished_at ? Date.parse(run.finished_at) : now) - from)}</Fact>
      <Fact name="Queue">{run.queue}</Fact>
      {run.version > 1 && <Fact name="Version">{run.version}</Fact>}
      <Fact name="Id">
        <code>{run.id}</code>
      </Fact>
    </dl>
  );
}

function Fact({ name, children }: { name: string; children: ReactNode }): ReactNode {
  return (
    <div>
      <dt>{name}</dt>
      <dd>{children}</dd>
    </div>
  );
}

/** Runs an action, and shows what went wrong if it does. */
function useAction(refresh: () => void): { busy: boolean; problem: string; act: (path: string, body: object) => Promise<void> } {
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState("");
  async function act(path: string, body: object): Promise<void> {
    setBusy(true);
    setProblem("");
    try {
      await post(path, body);
      refresh();
    } catch (error) {
      setProblem((error as Error).message);
    } finally {
      setBusy(false);
    }
  }
  return { busy, problem, act };
}

function Controls({ run, refresh }: { run: Run; refresh: () => void }): ReactNode {
  const { busy, problem, act } = useAction(refresh);
  const [asking, setAsking] = useState(false);
  const url = `/api/runs/${run.id}`;
  const by = useName()[0];
  if (run.status === "completed") return null;

  if (run.finished_at) {
    return (
      <div className="controls">
        <button disabled={busy} onClick={() => void act(`${url}/retry`, { by })}>
          {run.status === "failed" ? "Retry from the failed step" : "Continue"}
        </button>
        {problem && <p className="trouble">{problem}</p>}
      </div>
    );
  }
  if (run.cancel_requested) return <div className="controls">Is being stopped</div>;
  return (
    <div className="controls">
      {asking ? (
        <>
          <span>Stop this run and its children?</span>
          <button className="danger" disabled={busy} autoFocus onClick={() => void act(`${url}/cancel`, { by })}>
            Cancel run
          </button>
          <button onClick={() => setAsking(false)}>Keep it</button>
        </>
      ) : (
        <button onClick={() => setAsking(true)}>Cancel run</button>
      )}
      {problem && <p className="trouble">{problem}</p>}
    </div>
  );
}

const NAME = "holdfast.name";

function useName(): [string, (name: string) => void] {
  const [name, setName] = useState(() => localStorage.getItem(NAME) ?? "");
  return [
    name,
    (next) => {
      localStorage.setItem(NAME, next);
      setName(next);
    },
  ];
}

function Question({ run, step, refresh }: { run: Run; step: Step; refresh: () => void }): ReactNode {
  const { busy, problem, act } = useAction(refresh);
  const [name, setName] = useName();
  const [note, setNote] = useState("");
  const id = step.path.join("-");

  function decide(approved: boolean): void {
    void act(`/api/runs/${run.id}/decide`, { path: step.path, approved, by: name, note });
  }

  return (
    <section className="question" aria-labelledby={`question-${id}`}>
      <h2 id={`question-${id}`}>Approve “{step.name}”?</h2>
      <p>
        The run has waited for this since {clock(step.created_at)}.{step.wake_at && ` Without an answer by ${clock(step.wake_at)}, it is a no.`}
      </p>
      {step.input && <pre tabIndex={0}>{details(step.input.text)}</pre>}
      <div className="answer">
        <label>
          Your name
          <input value={name} maxLength={200} onChange={(event) => setName(event.target.value)} autoComplete="name" />
        </label>
        <label>
          Note for the workflow
          <input value={note} maxLength={2000} onChange={(event) => setNote(event.target.value)} />
        </label>
        <button className="primary" disabled={busy} onClick={() => decide(true)}>
          Approve
        </button>
        <button disabled={busy} onClick={() => decide(false)}>
          Reject
        </button>
      </div>
      {problem && <p className="trouble">{problem}</p>}
    </section>
  );
}

/** The recorded input is `{"details": ...}`. Only the inner part means something to the person who decides. */
function details(text: string): string {
  try {
    const { details } = JSON.parse(text) as { details?: unknown };
    return details == null ? "No details were given." : JSON.stringify(details, null, 2);
  } catch {
    return text; // It was too long and has been cut off.
  }
}

const DONE: Record<Action["kind"], string> = {
  approve: "approved",
  reject: "rejected",
  cancel: "cancelled the run",
  retry: "continued the run",
};

function Actions({ actions }: { actions: Action[] }): ReactNode {
  return (
    <section>
      <h2>What people did</h2>
      <ul className="actions">
        {actions.map((action, index) => (
          <li key={index}>
            {clock(action.created_at)}: {action.actor || "Somebody"} {DONE[action.kind]}
            {action.detail.note && `, “${action.detail.note}”`}
            {action.detail.dropped && action.detail.dropped.length > 0 && `. Dropped from the history: ${action.detail.dropped.join(", ")}`}
          </li>
        ))}
      </ul>
    </section>
  );
}
