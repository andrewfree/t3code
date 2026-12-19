import type { ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

/**
 * outcome-ledger trusts a helper role only from a launch it owns: `outcome-ledger worker -- <cli>`
 * holds a live launch token while the CLI runs, and the CLI's first SessionStart binds that token to
 * its session. Hook payloads come from the provider CLI, so T3 cannot stamp the role into them.
 * See outcome-ledger's docs/session-scope.md, "Parent-owned headless CLI workers".
 */
export const OUTCOME_LEDGER_COMMAND = "outcome-ledger";

/** Bounds the `worker --help` probe so a hung ledger cannot delay a child's launch for long. */
export const OUTCOME_LEDGER_PROBE_TIMEOUT = "3 seconds";

/** Most ledger path and `PATH` pairs the probe remembers at once; the oldest drops first. */
export const OUTCOME_LEDGER_PROBE_CACHE_LIMIT = 64;

/** How long a probe's answer stands, so an in-place ledger upgrade or downgrade is seen without a restart. */
export const OUTCOME_LEDGER_SUPPORTED_TTL_MS = 5 * 60_000;
export const OUTCOME_LEDGER_UNSUPPORTED_TTL_MS = 60_000;

const NANOS_PER_MS = 1_000_000n;
const OUTCOME_LEDGER_SUPPORTED_TTL_NANOS = BigInt(OUTCOME_LEDGER_SUPPORTED_TTL_MS) * NANOS_PER_MS;
const OUTCOME_LEDGER_UNSUPPORTED_TTL_NANOS =
  BigInt(OUTCOME_LEDGER_UNSUPPORTED_TTL_MS) * NANOS_PER_MS;

export interface CliLaunch {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
}

/** Whether this thread's CLI should start under the ledger's helper launch. Top-level threads never do. */
export const isOutcomeLedgerHelperThread = (threadId: ThreadId): boolean =>
  IdAllocator.isDelegatedTaskThread(threadId);

/** The probe's environment. Only `PATH` affects how the ledger's shebang resolves. */
export type OutcomeLedgerProbeEnv = Readonly<Record<string, string | undefined>> | undefined;

const pathCacheKey = (env: OutcomeLedgerProbeEnv): string => {
  if (env === undefined || !("PATH" in env)) return "absent";
  if (env.PATH === undefined) return "deleted";
  return `set:${env.PATH}`;
};

/**
 * Whether the ledger at a path, probed with a given `PATH`, has `worker`; an older ledger exits 2 on it.
 * Only probes that exit with a numeric code are remembered, each for its monotonic TTL; spawn failures,
 * timeouts, and null exit codes answer false for that launch alone. Concurrent callers for one key share
 * a single probe.
 */
export function makeOutcomeLedgerWorkerProbe<E, R>(
  run: (
    ledgerPath: string,
    env: OutcomeLedgerProbeEnv,
  ) => Effect.Effect<{ readonly code: number | null }, E, R>,
): (ledgerPath: string, env: OutcomeLedgerProbeEnv) => Effect.Effect<boolean, never, R> {
  const answers = new Map<
    string,
    { readonly supported: boolean; readonly expiresAtNanos: bigint }
  >();
  const inFlight = new Map<string, Deferred.Deferred<boolean>>();

  const remember = (key: string, supported: boolean, nowNanos: bigint) => {
    answers.delete(key);
    answers.set(key, {
      supported,
      expiresAtNanos:
        nowNanos +
        (supported ? OUTCOME_LEDGER_SUPPORTED_TTL_NANOS : OUTCOME_LEDGER_UNSUPPORTED_TTL_NANOS),
    });
    for (const oldest of answers.keys()) {
      if (answers.size <= OUTCOME_LEDGER_PROBE_CACHE_LIMIT) break;
      answers.delete(oldest);
    }
  };

  return (ledgerPath, env) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const key = `${ledgerPath}\0${pathCacheKey(env)}`;
        const answer = answers.get(key);
        if (answer !== undefined) {
          if (answer.expiresAtNanos > (yield* Clock.monotonicTimeNanos)) return answer.supported;
          answers.delete(key);
        }
        const pending = inFlight.get(key);
        if (pending !== undefined) return yield* restore(Deferred.await(pending));

        const done = Deferred.makeUnsafe<boolean>();
        inFlight.set(key, done);
        const exit = yield* Effect.exit(restore(Effect.suspend(() => run(ledgerPath, env))));
        inFlight.delete(key);
        const supported = Exit.isSuccess(exit) && exit.value.code === 0;
        if (Exit.isSuccess(exit) && exit.value.code !== null) {
          remember(key, supported, yield* Clock.monotonicTimeNanos);
        }
        Deferred.doneUnsafe(done, Effect.succeed(supported));
        // A defect answers false like any failure; only interruption propagates.
        if (Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)) {
          return yield* Effect.interrupt;
        }
        return supported;
      }),
    );
}

/**
 * Runs a delegated child's CLI under the ledger worker launcher. Returns the launch unchanged for a
 * top-level thread or when no usable ledger was found.
 */
export function outcomeLedgerHelperLaunch(input: {
  readonly threadId: ThreadId;
  readonly ledgerPath: string | null;
  readonly launch: CliLaunch;
}): CliLaunch {
  if (input.ledgerPath === null || !isOutcomeLedgerHelperThread(input.threadId)) {
    return input.launch;
  }
  return {
    command: input.ledgerPath,
    args: ["worker", "--", input.launch.command, ...input.launch.args],
  };
}
