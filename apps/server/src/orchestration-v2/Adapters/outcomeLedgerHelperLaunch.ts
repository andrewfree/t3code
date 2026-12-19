import type { ThreadId } from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Effect from "effect/Effect";

/**
 * outcome-ledger trusts a helper role only from a launch it owns: `outcome-ledger worker -- <cli>`
 * holds a live launch token while the CLI runs, and the CLI's first SessionStart binds that token to
 * its session. Hook payloads come from the provider CLI, so T3 cannot stamp the role into them.
 * See outcome-ledger's docs/session-scope.md, "Parent-owned headless CLI workers".
 */
export const OUTCOME_LEDGER_COMMAND = "outcome-ledger";

/** Bounds the `worker --help` probe so a hung ledger cannot delay a child's launch for long. */
export const OUTCOME_LEDGER_PROBE_TIMEOUT = "3 seconds";

export interface CliLaunch {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
}

/** Whether this thread's CLI should start under the ledger's helper launch. Top-level threads never do. */
export const isOutcomeLedgerHelperThread = (threadId: ThreadId): boolean =>
  IdAllocator.isDelegatedTaskThread(threadId);

/** The probe's environment. Only `PATH` affects how the ledger's shebang resolves. */
export type OutcomeLedgerProbeEnv = Readonly<Record<string, string | undefined>> | undefined;

/**
 * Remembers, per resolved ledger path and probe `PATH`, whether that ledger has the `worker`
 * subcommand. A ledger from before it exits 2 on `worker`, so a child wrapped by it would never
 * start. Keying on `PATH` keeps one thread's broken `PATH` from disabling another thread's working
 * one. Any probe failure, timeout, or non-zero exit counts as unsupported.
 */
export function makeOutcomeLedgerWorkerProbe<E, R>(
  run: (
    ledgerPath: string,
    env: OutcomeLedgerProbeEnv,
  ) => Effect.Effect<{ readonly code: number | null }, E, R>,
): (ledgerPath: string, env: OutcomeLedgerProbeEnv) => Effect.Effect<boolean, never, R> {
  const supported = new Map<string, boolean>();
  return (ledgerPath, env) => {
    const key = `${ledgerPath}\0${env?.PATH ?? ""}`;
    const known = supported.get(key);
    if (known !== undefined) return Effect.succeed(known);
    return run(ledgerPath, env).pipe(
      Effect.map((result) => result.code === 0),
      Effect.orElseSucceed(() => false),
      Effect.tap((ok) => Effect.sync(() => supported.set(key, ok))),
    );
  };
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
