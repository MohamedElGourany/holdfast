import { useEffect, useState, type ReactNode } from "react";
import { useLive, useNow } from "./api.ts";
import { activity, ago, clock, duration } from "./format.ts";
import { Link, go } from "./link.tsx";
import { StatusWord } from "./signs.tsx";
import type { Overview, RunPage, RunRow, Status } from "./types.ts";

const FILTERS: [Status, string][] = [
  ["running", "Running"],
  ["waiting", "Waiting"],
  ["queued", "Queued"],
  ["failed", "Failed"],
  ["completed", "Completed"],
  ["cancelled", "Cancelled"],
];

export function RunList({ address, overview }: { address: URL; overview: Overview | null }): ReactNode {
  const query = address.searchParams;
  const page = useLive<RunPage>(`/api/runs?${query}`, 1500);
  const now = useNow(1000);
  useEffect(() => {
    document.title = "Runs | Holdfast";
  }, []);

  function change(changes: Record<string, string | null>, replace = false): void {
    go(`/${search(query, changes)}`, replace);
  }

  const filtered = [...query.keys()].length > 0;
  return (
    <main className="runs">
      <h1 className="unseen">Runs</h1>
      <nav className="filters" aria-label="Filter by state">
        <Filter to={`/${search(query, { status: null, approvals: null })}`} on={!query.has("status") && !query.has("approvals")}>
          All
        </Filter>
        {overview !== null && (overview.approvals > 0 || query.has("approvals")) && (
          <Filter to={`/${search(query, { status: null, approvals: "1" })}`} on={query.has("approvals")} count={overview.approvals} urgent>
            Needs a decision
          </Filter>
        )}
        {FILTERS.map(([status, label]) => (
          <Filter
            key={status}
            to={`/${search(query, { status, approvals: null })}`}
            on={query.get("status") === status}
            count={overview?.counts[status]}
            most={overview?.most}
          >
            {label}
          </Filter>
        ))}
      </nav>
      <form className="find" role="search" onSubmit={(event) => event.preventDefault()}>
        <select aria-label="Workflow" value={query.get("workflow") ?? ""} onChange={(e) => change({ workflow: e.target.value || null })}>
          <option value="">Every workflow</option>
          {overview?.workflows.map((name) => (
            <option key={name}>{name}</option>
          ))}
        </select>
        <Search value={query.get("search") ?? ""} change={(text) => change({ search: text || null }, true)} />
      </form>
      {page.error && !page.data && <p className="trouble">{page.error.message}</p>}
      {page.data && page.data.runs.length === 0 && <Nothing filtered={filtered} />}
      {page.data && page.data.runs.length > 0 && <Table runs={page.data.runs} now={now} />}
      {(query.has("before") || page.data?.next) && (
        <p className="pages">
          {query.has("before") && <Link to={`/${search(query, {})}`}>Newest runs</Link>}
          {page.data?.next && <Link to={`/${search(query, { before: page.data.next }, true)}`}>Older runs</Link>}
        </p>
      )}
      {overview && overview.schedules.length > 0 && <Schedules overview={overview} now={now} />}
    </main>
  );
}

/** The current filters with some changes, as the end of an address. Every change leads back to the first page. */
function search(query: URLSearchParams, changes: Record<string, string | null>, keepPage = false): string {
  const next = new URLSearchParams(query);
  if (!keepPage) next.delete("before");
  for (const [name, value] of Object.entries(changes)) {
    if (value === null) next.delete(name);
    else next.set(name, value);
  }
  const text = next.toString();
  return text ? `?${text}` : "";
}

function Filter(props: { to: string; on: boolean; count?: number | undefined; most?: number | undefined; urgent?: boolean; children: ReactNode }): ReactNode {
  return (
    <Link to={props.to} current={props.on} className={props.urgent ? "urgent" : ""}>
      {props.children}
      {props.count !== undefined && <span className="count"> {props.count.toLocaleString()}{props.count === props.most && "+"}</span>}
    </Link>
  );
}

function Search({ value, change }: { value: string; change: (text: string) => void }): ReactNode {
  const [text, setText] = useState(value);
  useEffect(() => setText(value), [value]);
  return (
    <input
      type="search"
      aria-label="Find a run by its key or id"
      placeholder="Key or id"
      value={text}
      onChange={(event) => {
        setText(event.target.value);
        change(event.target.value);
      }}
    />
  );
}

function Nothing({ filtered }: { filtered: boolean }): ReactNode {
  if (filtered)
    return (
      <p className="nothing">
        No run matches. <Link to="/">Show all runs</Link>
      </p>
    );
  return (
    <div className="nothing">
      <p>There are no runs yet. Start one from Python:</p>
      <pre>await holdfast.start(refund("A-1"), key="refund-A-1")</pre>
      <p>or from the command line:</p>
      <pre>holdfast start shop.flows:app refund {`'{"order_id": "A-1"}'`}</pre>
    </div>
  );
}

function Table({ runs, now }: { runs: RunRow[]; now: number }): ReactNode {
  return (
    <table className="log">
      <thead>
        <tr>
          <th>Workflow</th>
          <th>State</th>
          <th>Now</th>
          <th className="number">Steps done</th>
          <th className="number">Took</th>
          <th>Started</th>
        </tr>
      </thead>
      <tbody>
        {runs.map((run) => (
          <tr key={run.id}>
            <td className="what">
              <Link to={`/runs/${run.id}`}>{run.workflow}</Link>
              <span className="key">{run.key ?? run.id.slice(0, 8)}</span>
            </td>
            <td>
              <StatusWord of={run.status} />
            </td>
            <td className={run.now_kind === "approval" || run.status === "failed" ? "doing attention" : "doing"}>
              {activity(run, now)}
              {run.losses > 0 && (
                <span className="moved">{run.losses === 1 ? "Outlived a worker" : `Outlived ${run.losses} workers`}</span>
              )}
            </td>
            <td className="number">{run.steps}</td>
            <td className="number">{run.started_at ? duration((run.finished_at ? Date.parse(run.finished_at) : now) - Date.parse(run.started_at)) : ""}</td>
            <td title={clock(run.created_at, now)}>{ago(run.created_at, now)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function Schedules({ overview, now }: { overview: Overview; now: number }): ReactNode {
  return (
    <section className="schedules">
      <h2>Schedules</h2>
      <ul>
        {overview.schedules.map((schedule) => (
          <li key={schedule.name}>
            <strong>{schedule.name}</strong> starts {schedule.workflow} {ago(schedule.next_at, now)}
            <span>
              {" "}
              ({schedule.cron}, {schedule.timezone})
            </span>
            {schedule.last_run && (
              <>
                {" "}
                <Link to={`/runs/${schedule.last_run}`}>Last run</Link>
              </>
            )}
          </li>
        ))}
      </ul>
    </section>
  );
}
