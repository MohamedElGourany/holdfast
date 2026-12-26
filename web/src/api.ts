import { useCallback, useEffect, useRef, useState } from "react";

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

async function read(response: Response): Promise<unknown> {
  const body: unknown = await response.json().catch(() => ({}));
  if (response.ok) return body;
  const message = (body as { error?: string }).error ?? `The server answered with status ${response.status}.`;
  throw new ApiError(response.status, message);
}

export async function post(path: string, body: object): Promise<unknown> {
  const headers = { "content-type": "application/json" };
  return read(await fetch(path, { method: "POST", headers, body: JSON.stringify(body) }));
}

export async function signOut(): Promise<void> {
  await read(await fetch("/api/session", { method: "DELETE" }));
}

export interface Live<T> {
  data: T | null;
  error: ApiError | null;
  refresh: () => void;
}

/** Keeps what is behind a path up to date. The server says so if nothing has changed, and then nothing is drawn. */
export function useLive<T>(path: string, everyMs: number | null): Live<T> {
  const [state, setState] = useState<{ path: string; data: T | null; error: ApiError | null }>({ path, data: null, error: null });
  const [round, setRound] = useState(0);
  const tag = useRef({ path: "", value: "" });

  useEffect(() => {
    const abort = new AbortController();
    let timer = 0;

    async function load(): Promise<void> {
      if (document.visibilityState === "visible") {
        try {
          const known = tag.current.path === path ? tag.current.value : "";
          const headers: HeadersInit = known ? { "if-none-match": known } : {};
          const response = await fetch(path, { headers, signal: abort.signal, cache: "no-store" });
          if (response.status !== 304) {
            const data = (await read(response)) as T;
            tag.current = { path, value: response.headers.get("etag") ?? "" };
            setState({ path, data, error: null });
          } else {
            setState((old) => (old.error ? { ...old, error: null } : old));
          }
        } catch (error) {
          if (abort.signal.aborted) return;
          const problem = error instanceof ApiError ? error : new ApiError(0, "The server cannot be reached.");
          setState((old) => ({ path, data: old.path === path ? old.data : null, error: problem }));
        }
      }
      if (everyMs !== null && !abort.signal.aborted) timer = window.setTimeout(() => void load(), everyMs);
    }

    void load();
    return () => {
      abort.abort();
      window.clearTimeout(timer);
    };
  }, [path, everyMs, round]);

  const refresh = useCallback(() => setRound((n) => n + 1), []);
  return { data: state.path === path ? state.data : null, error: state.error, refresh };
}

/** The time, for texts such as "2 min ago". */
export function useNow(everyMs: number | null): number {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    if (everyMs === null) return;
    const timer = window.setInterval(() => setNow(Date.now()), everyMs);
    return () => window.clearInterval(timer);
  }, [everyMs]);
  return now;
}
