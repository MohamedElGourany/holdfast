import { useEffect, useState, type FormEvent, type ReactNode } from "react";
import { ApiError, post, signOut, useLive } from "./api.ts";
import { Link, useAddress } from "./link.tsx";
import { RunList } from "./list.tsx";
import { RunView } from "./run.tsx";
import { Emblem } from "./signs.tsx";
import type { Overview } from "./types.ts";

export function App(): ReactNode {
  const address = useAddress();
  // The address printed by `holdfast dev` carries the token after the #, which browsers do not send to servers.
  const [offered] = useState(() => new URLSearchParams(location.hash.slice(1)).get("token"));
  const [ready, setReady] = useState(offered === null);
  const [problem, setProblem] = useState("");

  useEffect(() => {
    if (offered === null) return;
    history.replaceState(null, "", location.pathname + location.search);
    post("/api/session", { token: offered })
      .catch((error: Error) => setProblem(error.message))
      .finally(() => setReady(true));
  }, [offered]);

  if (!ready) return null;
  return <Signed address={address} problem={problem} />;
}

function Signed({ address, problem }: { address: URL; problem: string }): ReactNode {
  const overview = useLive<Overview>("/api/overview", 2000);
  const runId = /^\/runs\/([0-9a-f-]{36})$/.exec(address.pathname)?.[1];

  if (overview.error?.status === 401) return <SignIn problem={problem} done={overview.refresh} />;
  return (
    <>
      <header className="top">
        <Link to="/" className="brand">
          <Emblem />
          Holdfast
        </Link>
        <Crew overview={overview.data} />
        <button className="quiet" onClick={() => void signOut().then(overview.refresh)}>
          Sign out
        </button>
      </header>
      {overview.error && (
        <p className="outage" role="alert">
          {overview.error.message} What you see may be out of date.
        </p>
      )}
      {runId ? (
        <RunView key={runId} id={runId} />
      ) : (
        <RunList address={address} overview={overview.data} />
      )}
    </>
  );
}

function Crew({ overview }: { overview: Overview | null }): ReactNode {
  if (!overview) return <p className="crew" />;
  const { workers } = overview;
  const busy = workers.reduce((sum, worker) => sum + worker.busy, 0);
  const slots = workers.reduce((sum, worker) => sum + worker.slots, 0);
  if (workers.length === 0) return <p className="crew alarm">No worker is running</p>;
  return (
    <p className="crew">
      {workers.length === 1 ? "1 worker" : `${workers.length} workers`}, {busy} of {slots} slots in use
    </p>
  );
}

function SignIn({ problem, done }: { problem: string; done: () => void }): ReactNode {
  const [token, setToken] = useState("");
  const [message, setMessage] = useState(problem);

  function submit(event: FormEvent): void {
    event.preventDefault();
    post("/api/session", { token: token.trim() }).then(done, (error: ApiError) => setMessage(error.message));
  }

  return (
    <main className="sign-in">
      <h1>
        <Emblem />
        Holdfast
      </h1>
      <form onSubmit={submit}>
        <label htmlFor="token">Token</label>
        <input
          id="token"
          type="password"
          autoComplete="current-password"
          value={token}
          onChange={(event) => setToken(event.target.value)}
          required
          autoFocus
        />
        <p>It is part of the address that Holdfast printed when it started, or the one you set as HOLDFAST_TOKEN.</p>
        {message && (
          <p className="trouble" role="alert">
            {message}
          </p>
        )}
        <button type="submit">Sign in</button>
      </form>
    </main>
  );
}
