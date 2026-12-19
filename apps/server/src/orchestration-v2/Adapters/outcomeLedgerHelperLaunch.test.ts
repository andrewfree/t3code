import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import {
  OUTCOME_LEDGER_PROBE_CACHE_LIMIT,
  OUTCOME_LEDGER_SUPPORTED_TTL_MS,
  OUTCOME_LEDGER_UNSUPPORTED_TTL_MS,
  makeOutcomeLedgerWorkerProbe,
  type OutcomeLedgerProbeEnv,
} from "./outcomeLedgerHelperLaunch.ts";

const ledger = "/opt/ledger/bin/outcome-ledger";
const env = (PATH: string): OutcomeLedgerProbeEnv => ({ PATH });

type ProbeResult = Effect.Effect<{ readonly code: number | null }, string>;

/** A probe whose runs answer from `answers` in order, repeating the last; counts each run. */
const scriptedProbe = (...answers: ReadonlyArray<ProbeResult>) => {
  const calls: Array<{ readonly ledgerPath: string; readonly env: OutcomeLedgerProbeEnv }> = [];
  const probe = makeOutcomeLedgerWorkerProbe((ledgerPath, probeEnv) => {
    calls.push({ ledgerPath, env: probeEnv });
    return answers[Math.min(calls.length, answers.length) - 1]!;
  });
  return { probe, calls };
};

const exitCode = (code: number | null): ProbeResult => Effect.succeed({ code });

describe("makeOutcomeLedgerWorkerProbe", () => {
  it.effect("answers a repeat call from its cache without probing again", () =>
    Effect.gen(function* () {
      const { probe, calls } = scriptedProbe(exitCode(0));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.deepEqual(calls, [{ ledgerPath: ledger, env: env("/bin") }]);
    }),
  );

  it.effect("answers false for a failed or timed-out probe without remembering it", () =>
    Effect.gen(function* () {
      const { probe, calls } = scriptedProbe(
        Effect.fail("ProcessTimeoutError"),
        Effect.fail("ProcessSpawnError"),
        exitCode(0),
      );
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 3);
    }),
  );

  it.effect("answers false for a null exit code without remembering it", () =>
    Effect.gen(function* () {
      const { probe, calls } = scriptedProbe(exitCode(null), exitCode(null), exitCode(0));
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 3);
    }),
  );

  it.effect("answers false for a probe defect without remembering it", () =>
    Effect.gen(function* () {
      let runs = 0;
      const probe = makeOutcomeLedgerWorkerProbe(() => {
        runs += 1;
        if (runs === 1) throw new Error("callback threw");
        return runs === 2 ? Effect.die("probe died") : exitCode(0);
      });
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(runs, 3);
    }),
  );

  it.effect("remembers a non-zero exit for 60 seconds, then probes again", () =>
    Effect.gen(function* () {
      const { probe, calls } = scriptedProbe(exitCode(2), exitCode(0));
      assert.isFalse(yield* probe(ledger, env("/bin")));
      yield* TestClock.adjust("59 seconds");
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 1);
      yield* TestClock.adjust("1 second");
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 2);
    }),
  );

  it.effect("remembers support for 5 minutes, and a later timeout does not replace it", () =>
    Effect.gen(function* () {
      const { probe, calls } = scriptedProbe(
        exitCode(0),
        Effect.fail("ProcessTimeoutError"),
        exitCode(0),
      );
      assert.isTrue(yield* probe(ledger, env("/bin")));
      yield* TestClock.adjust("4 minutes");
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 1);
      yield* TestClock.adjust("1 minute");
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 3);
    }),
  );

  it.effect("expires cached answers by monotonic time even if the wall clock jumps backward", () =>
    Effect.gen(function* () {
      const { probe, calls } = scriptedProbe(exitCode(0), exitCode(2), exitCode(0));

      yield* TestClock.setTime(10 * 60_000);
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 1);

      yield* TestClock.setTime(0);
      yield* TestClock.adjust(OUTCOME_LEDGER_SUPPORTED_TTL_MS - 1);
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 1);

      yield* TestClock.adjust(1);
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 2);

      yield* TestClock.setTime(0);
      yield* TestClock.adjust(OUTCOME_LEDGER_UNSUPPORTED_TTL_MS - 1);
      assert.isFalse(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 2);

      yield* TestClock.adjust(1);
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(calls.length, 3);
    }),
  );

  it.effect("shares one in-flight probe between concurrent first calls", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      // The shared probe fails, which is never cached, so a second run would show up in `runs`.
      let runs = 0;
      const probe = makeOutcomeLedgerWorkerProbe(() => {
        runs += 1;
        return Deferred.succeed(started, undefined).pipe(
          Effect.andThen(Deferred.await(release)),
          Effect.andThen(Effect.fail("ProcessTimeoutError")),
        );
      });
      const first = yield* Effect.forkChild(probe(ledger, env("/bin")));
      yield* Deferred.await(started);
      const second = yield* Effect.forkChild(probe(ledger, env("/bin")));
      yield* Effect.yieldNow;
      yield* Deferred.succeed(release, undefined);
      assert.isFalse(yield* Fiber.join(first));
      assert.isFalse(yield* Fiber.join(second));
      assert.equal(runs, 1);
    }),
  );

  it.effect("settles waiters and remembers nothing when the probing caller is interrupted", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      let runs = 0;
      const probe = makeOutcomeLedgerWorkerProbe(() => {
        runs += 1;
        return runs === 1
          ? Deferred.succeed(started, undefined).pipe(Effect.andThen(Effect.never))
          : exitCode(0);
      });
      const first = yield* Effect.forkChild(probe(ledger, env("/bin")));
      yield* Deferred.await(started);
      const waiter = yield* Effect.forkChild(probe(ledger, env("/bin")));
      yield* Effect.yieldNow;
      const firstExit = yield* Fiber.interrupt(first).pipe(Effect.andThen(Fiber.await(first)));
      assert.isTrue(Exit.hasInterrupts(firstExit));
      assert.isFalse(yield* Fiber.join(waiter));
      assert.isTrue(yield* probe(ledger, env("/bin")));
      assert.equal(runs, 2);
    }),
  );

  it.effect("keeps answers for different PATH values apart", () =>
    Effect.gen(function* () {
      const calls: Array<string | undefined> = [];
      const probe = makeOutcomeLedgerWorkerProbe((_ledgerPath, probeEnv) => {
        calls.push(probeEnv?.PATH);
        return exitCode(probeEnv?.PATH === "/good" ? 0 : 127);
      });
      assert.isFalse(yield* probe(ledger, env("/broken")));
      assert.isTrue(yield* probe(ledger, env("/good")));
      assert.isFalse(yield* probe(ledger, env("/broken")));
      assert.isTrue(yield* probe(ledger, env("/good")));
      assert.deepEqual(calls, ["/broken", "/good"]);
    }),
  );

  it.effect("distinguishes absent, deleted, and empty PATH in the cache key", () =>
    Effect.gen(function* () {
      const calls: Array<OutcomeLedgerProbeEnv> = [];
      const probe = makeOutcomeLedgerWorkerProbe((_ledgerPath, probeEnv) => {
        calls.push(probeEnv);
        if (probeEnv === undefined || !("PATH" in probeEnv)) return exitCode(0);
        if (probeEnv.PATH === undefined) return exitCode(2);
        if (probeEnv.PATH === "") return exitCode(127);
        if (probeEnv.PATH === "absent") return exitCode(2);
        return exitCode(0);
      });

      assert.isFalse(yield* probe(ledger, { PATH: "" }));
      assert.isTrue(yield* probe(ledger, undefined));
      assert.isTrue(yield* probe(ledger, {}));
      assert.isFalse(yield* probe(ledger, { PATH: undefined }));
      assert.isFalse(yield* probe(ledger, { PATH: "" }));
      assert.isFalse(yield* probe(ledger, { PATH: undefined }));
      assert.isFalse(yield* probe(ledger, { PATH: "absent" }));
      assert.isTrue(yield* probe(ledger, { PATH: "deleted" }));

      assert.deepEqual(calls, [
        { PATH: "" },
        undefined,
        { PATH: undefined },
        { PATH: "absent" },
        { PATH: "deleted" },
      ]);
    }),
  );

  it.effect("drops the oldest answer once it holds more than its limit", () =>
    Effect.gen(function* () {
      const { probe, calls } = scriptedProbe(exitCode(0));
      for (let index = 0; index <= OUTCOME_LEDGER_PROBE_CACHE_LIMIT; index += 1) {
        yield* probe(ledger, env(`/bin/${index}`));
      }
      assert.equal(calls.length, OUTCOME_LEDGER_PROBE_CACHE_LIMIT + 1);
      yield* probe(ledger, env(`/bin/${OUTCOME_LEDGER_PROBE_CACHE_LIMIT}`));
      assert.equal(calls.length, OUTCOME_LEDGER_PROBE_CACHE_LIMIT + 1);
      yield* probe(ledger, env("/bin/0"));
      assert.equal(calls.length, OUTCOME_LEDGER_PROBE_CACHE_LIMIT + 2);
    }),
  );
});
