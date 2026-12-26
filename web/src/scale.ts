// A run can work for two seconds and then wait for three days. On an ordinary time axis the work would vanish.
// So long stretches in which no worker held the run are drawn short, and marked as breaks.

export interface Span {
  from: number;
  to: number;
}

export interface Break extends Span {
  /** The middle of the break, from 0 to 1. */
  at: number;
}

export interface Scale {
  /** Where a time is on the axis, from 0 to 1. */
  position(time: number): number;
  breaks: Break[];
}

const LONG = 0.3;
const SHORT = 0.12;

/** `held` are the times when a worker held the run, in any order. */
export function makeScale(held: Span[], start: number, end: number): Scale {
  const pieces = split(merge(held, start, end), start, end);
  const work = Math.max(1, sum(pieces.filter((piece) => piece.held)));
  const long = pieces.filter((piece) => !piece.held && piece.to - piece.from > LONG * work);
  const short = Math.min(SHORT, 0.5 / Math.max(1, long.length)) * work;
  const widths = pieces.map((piece) => (long.includes(piece) ? short : piece.to - piece.from));
  const total = Math.max(1, widths.reduce((a, b) => a + b, 0));

  const placed: { from: number; to: number; left: number; width: number }[] = [];
  let left = 0;
  pieces.forEach((piece, index) => {
    const width = (widths[index] ?? 0) / total;
    placed.push({ from: piece.from, to: piece.to, left, width });
    left += width;
  });

  return {
    position(time) {
      if (time <= start) return 0;
      for (const piece of placed) {
        if (time <= piece.to) {
          const share = piece.to > piece.from ? (time - piece.from) / (piece.to - piece.from) : 1;
          return Math.min(1, piece.left + piece.width * share);
        }
      }
      return 1;
    },
    breaks: placed
      .filter((piece) => long.some((gap) => gap.from === piece.from))
      .map((piece) => ({ from: piece.from, to: piece.to, at: piece.left + piece.width / 2 })),
  };
}

function merge(spans: Span[], start: number, end: number): Span[] {
  const merged: Span[] = [];
  for (const span of [...spans].sort((a, b) => a.from - b.from)) {
    const from = Math.max(start, span.from);
    const to = Math.min(end, span.to);
    const last = merged.at(-1);
    if (to <= from) continue;
    if (last && from <= last.to) last.to = Math.max(last.to, to);
    else merged.push({ from, to });
  }
  return merged;
}

function split(held: Span[], start: number, end: number): (Span & { held: boolean })[] {
  const pieces: (Span & { held: boolean })[] = [];
  let at = start;
  for (const span of held) {
    if (span.from > at) pieces.push({ from: at, to: span.from, held: false });
    pieces.push({ ...span, held: true });
    at = span.to;
  }
  if (end > at || pieces.length === 0) pieces.push({ from: at, to: end, held: false });
  return pieces;
}

function sum(spans: Span[]): number {
  return spans.reduce((total, span) => total + span.to - span.from, 0);
}
