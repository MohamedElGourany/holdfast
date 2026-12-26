import assert from "node:assert/strict";
import { test } from "node:test";
import { makeScale } from "../src/scale.ts";

test("without long pauses the axis is linear", () => {
  const scale = makeScale([{ from: 0, to: 50 }, { from: 55, to: 100 }], 0, 100);
  assert.equal(scale.breaks.length, 0);
  assert.equal(scale.position(25), 0.25);
  assert.equal(scale.position(-5), 0);
  assert.equal(scale.position(500), 1);
});

test("a pause of days leaves room for seconds of work", () => {
  const day = 86_400_000;
  const scale = makeScale([{ from: day, to: day + 1000 }, { from: 0, to: 1000 }], 0, day + 1000);
  assert.equal(scale.breaks.length, 1);
  assert.ok(scale.position(1000) > 0.4);
  assert.ok(Math.abs((scale.breaks[0]?.at ?? 0) - 0.5) < 0.01);
  assert.equal(scale.breaks[0]?.to, day);
});

test("many pauses together never take more than a third", () => {
  const held = Array.from({ length: 40 }, (_, i) => ({ from: i * 10_000, to: i * 10_000 + 100 }));
  const scale = makeScale(held, 0, 400_000);
  const pauses = scale.breaks.reduce((sum, gap) => sum + scale.position(gap.to) - scale.position(gap.from), 0);
  assert.equal(scale.breaks.length, 40);
  assert.ok(pauses < 0.34);
});

test("time never runs backwards on the axis", () => {
  const scale = makeScale([{ from: 10, to: 30 }, { from: 20, to: 45 }, { from: 9000, to: 9100 }, { from: 9100, to: 9100 }], 0, 20_000);
  let last = 0;
  for (let time = 0; time <= 20_000; time += 7) {
    const at = scale.position(time);
    assert.ok(at >= last && at <= 1);
    last = at;
  }
});

test("a run that nobody has touched has an axis too", () => {
  const scale = makeScale([], 100, 100);
  assert.equal(scale.position(100), 0);
  assert.equal(scale.position(200), 1);
});
