import { useState, type ReactNode } from "react";
import { barsOf, type Course } from "./course.ts";
import { KINDS, clock, duration, position, positionInWords, stepState } from "./format.ts";
import { Link } from "./link.tsx";
import { Breaks, percent } from "./passage.tsx";
import type { Scale } from "./scale.ts";
import { Mark } from "./signs.tsx";
import type { Payload, Problem, Run, Step } from "./types.ts";

export function Steps({ run, course, scale }: { run: Run; course: Course; scale: Scale }): ReactNode {
  const [open, setOpen] = useState<ReadonlySet<string>>(new Set());

  function toggle(id: string): void {
    const next = new Set(open);
    if (!next.delete(id)) next.add(id);
    setOpen(next);
  }

  if (run.steps.length === 0) return <p className="nothing">The workflow has not done anything so far.</p>;
  return (
    <section className="steps" aria-labelledby="steps">
      <h2 id="steps">Steps</h2>
      <ul>
        {run.steps.map((step) => {
          const id = position(step.path);
          return <Row key={id} id={id} step={step} run={run} course={course} scale={scale} open={open.has(id)} toggle={toggle} />;
        })}
      </ul>
    </section>
  );
}

interface RowProps {
  id: string;
  step: Step;
  run: Run;
  course: Course;
  scale: Scale;
  open: boolean;
  toggle: (id: string) => void;
}

function Row({ id, step, run, course, scale, open, toggle }: RowProps): ReactNode {
  const bars = barsOf(step, run, course);
  const latest = bars.at(-1);
  const took = latest && step.kind !== "now" && step.kind !== "patch" ? duration(latest.to - latest.from) : "";
  const state = stepState(step, run);
  const mark = state.startsWith("Interrupted") ? "interrupted" : step.status;
  return (
    <li className={open ? "open" : ""}>
      <button className="grid row" aria-expanded={open} aria-controls={`step-${id}`} onClick={() => toggle(id)}>
        <span className="step">
          <span className="position" title={positionInWords(step.path)}>
            {id}
          </span>
          <Mark of={mark} />
          <span>
            <span className="name">{step.name}</span>
            {step.kind !== "step" && step.kind !== step.name && <span className="kind"> {KINDS[step.kind]}</span>}
          </span>
          <span className="unseen">, {state}</span>
        </span>
        <span className="plot" aria-hidden="true">
          <Breaks scale={scale} />
          {bars.map((bar, index) => {
            const left = scale.position(bar.from);
            return (
              <span
                key={index}
                className={`bar ${bar.state}`}
                style={{ left: percent(left), width: percent(scale.position(bar.to) - left) }}
              />
            );
          })}
        </span>
        <span className="took">
          {step.attempt > 1 && <span className="attention">{step.attempt} tries </span>}
          {took}
        </span>
      </button>
      {open && (
        <div className="details" id={`step-${id}`}>
          <Details step={step} run={run} course={course} state={state} />
        </div>
      )}
    </li>
  );
}

function Details({ step, run, course, state }: { step: Step; run: Run; course: Course; state: string }): ReactNode {
  const nameOf = (worker: string | null): string => course.lanes.find((lane) => lane.worker === worker)?.name ?? "an unknown worker";
  const works = step.kind === "step" || step.kind === "transaction";
  return (
    <>
      <p>
        {step.finished_at ? `${state} at ${clock(step.finished_at)}` : `${state}. Began at ${clock(step.started_at)}`}
        {works && ` on ${nameOf(step.worker)}`}.
        {step.kind === "transaction" && " Its changes and this record are stored together or not at all."}
        {step.child_id && (
          <>
            {" "}
            <Link to={`/runs/${step.child_id}`}>Open the child run</Link>
          </>
        )}
      </p>
      {step.error && <Trouble problem={step.error} />}
      <div className="payloads">
        {step.input && <Data title="Input" payload={step.input} />}
        {step.output && <Data title="Output" payload={step.output} />}
      </div>
      {step.past.length > 0 && (
        <>
          <h3>Attempts</h3>
          <ol className="attempts">
            {step.past.map((attempt, index) => (
              <li key={index} value={attempt.attempt}>
                {clock(attempt.started_at)} on {nameOf(attempt.worker)}.{" "}
                {attempt.outcome === "interrupted" ? (
                  <span className="attention">Interrupted. It may have done its work or not, so it ran again.</span>
                ) : (
                  attempt.error && <Trouble problem={attempt.error} />
                )}
              </li>
            ))}
            <li value={step.attempt}>
              {clock(step.started_at)} on {nameOf(step.worker)}. {stepState(step, run)}
              {step.finished_at && ` after ${duration(Date.parse(step.finished_at) - Date.parse(step.started_at))}`}.
            </li>
          </ol>
        </>
      )}
    </>
  );
}

export function Data({ title, payload }: { title: string; payload: Payload }): ReactNode {
  return (
    <section className="data">
      <h3>{title}</h3>
      <pre tabIndex={0}>{payload.text}</pre>
      {payload.cut > 0 && <p>{payload.cut.toLocaleString()} more characters are not shown.</p>}
    </section>
  );
}

export function Trouble({ problem }: { problem: Problem }): ReactNode {
  return (
    <div className="trouble">
      <p>
        <strong>{problem.type}</strong> {problem.message}
      </p>
      {problem.trace && (
        <details>
          <summary>Where it happened</summary>
          <pre tabIndex={0}>{problem.trace}</pre>
        </details>
      )}
    </div>
  );
}
