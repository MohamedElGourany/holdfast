import type { ReactNode } from "react";
import type { Course } from "./course.ts";
import { clock, duration } from "./format.ts";
import type { Scale } from "./scale.ts";

const ENDINGS = {
  parked: "let go to wait",
  completed: "finished it",
  failed: "it failed there",
  cancelled: "stopped",
  released: "handed over on shutdown",
  lost: "lost",
} as const;

export function percent(share: number): string {
  return `${(share * 100).toFixed(3)}%`;
}

/** The course of a run from worker to worker, drawn like a passage on a sea chart. */
export function Passage({ course, scale }: { course: Course; scale: Scale }): ReactNode {
  const { lanes, legs } = course;
  const lost = legs.filter((leg) => leg.tenure.ended === "lost").length;
  const at = (time: number): string => percent(scale.position(time));
  const y = (lane: number): string => `calc(var(--lane) * ${lane + 0.5})`;

  return (
    <section className="passage" aria-labelledby="passage">
      <h2 id="passage">{lost > 0 ? "How it moved between workers" : "Where it ran"}</h2>
      <div className="grid lanes">
        <ul className="names">
          {lanes.map((lane) => (
            <li key={lane.worker}>{lane.name}</li>
          ))}
        </ul>
        <div className="sea" style={{ height: `calc(var(--lane) * ${lanes.length})` }} aria-hidden="true">
          <Breaks scale={scale} />
          {lanes.map((lane, index) => (
            <span key={lane.worker} className="shore" style={{ top: y(index) }} />
          ))}
          {legs.map((leg, index) => {
            const next = legs[index + 1];
            const left = scale.position(leg.from);
            const calm = leg.silentFrom ?? leg.to;
            return (
              <div key={leg.tenure.fence}>
                <span
                  className="leg"
                  style={{ top: y(leg.lane), left: percent(left), width: percent(scale.position(calm) - left) }}
                />
                {leg.silentFrom !== null && (
                  <>
                    <span
                      className="silent"
                      style={{ top: y(leg.lane), left: at(leg.silentFrom), width: percent(scale.position(leg.to) - scale.position(leg.silentFrom)) }}
                    />
                    <span className="wreck" style={{ top: y(leg.lane), left: at(leg.silentFrom) }} />
                  </>
                )}
                {next && next.lane !== leg.lane && (
                  <>
                    <span
                      className="drift"
                      style={{ top: y(leg.lane), left: at(leg.to), width: percent(scale.position(next.from) - scale.position(leg.to)) }}
                    />
                    <span
                      className="turn"
                      style={{
                        left: at(next.from),
                        top: y(Math.min(leg.lane, next.lane)),
                        height: `calc(var(--lane) * ${Math.abs(next.lane - leg.lane)})`,
                      }}
                    />
                  </>
                )}
                {(leg.silentFrom === null || scale.position(leg.silentFrom) - left > 0.03) && (
                  <span className="port" style={{ top: y(leg.lane), left: percent(left) }} />
                )}
              </div>
            );
          })}
        </div>
      </div>
      <Axis course={course} scale={scale} />
      <ol className="held">
        {legs.map((leg) => (
          <li key={leg.tenure.fence}>
            <strong>{lanes[leg.lane]?.name}</strong> held it from {clock(leg.tenure.started_at)}
            {leg.tenure.ended === null || leg.tenure.ended_at === null ? (
              " and still does"
            ) : leg.tenure.ended === "lost" ? (
              <span className="attention">
                {" "}
                and was lost. It last gave a sign of life at {clock(new Date(leg.silentFrom ?? leg.to).toISOString())}, and
                was given up at {clock(leg.tenure.ended_at)}.
                {leg.tenure.refused > 0 &&
                  ` It came back later, and ${leg.tenure.refused === 1 ? "one thing" : `${leg.tenure.refused} things`} it wanted to write ${leg.tenure.refused === 1 ? "was" : "were"} refused.`}
              </span>
            ) : (
              ` for ${duration(leg.to - leg.from)}, then ${ENDINGS[leg.tenure.ended]}`
            )}
          </li>
        ))}
      </ol>
    </section>
  );
}

export function Breaks({ scale }: { scale: Scale }): ReactNode {
  return scale.breaks.map((gap) => (
    <span
      key={gap.from}
      className="calm"
      style={{ left: percent(scale.position(gap.from)), width: percent(scale.position(gap.to) - scale.position(gap.from)) }}
    />
  ));
}

function Axis({ course, scale }: { course: Course; scale: Scale }): ReactNode {
  return (
    <div className={scale.breaks.length > 0 ? "grid axis broken" : "grid axis"} aria-hidden="true">
      <span />
      <div>
        <span className="from">{clock(new Date(course.start).toISOString())}</span>
        {scale.breaks.map((gap) => (
          <span key={gap.from} className="gap" style={{ left: `clamp(1.75rem, ${percent(gap.at)}, calc(100% - 1.75rem))` }}>
            {duration(gap.to - gap.from)}
          </span>
        ))}
        <span className="to">{clock(new Date(course.end).toISOString())}</span>
      </div>
    </div>
  );
}
