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

/**
 * Remembers, per resolved ledger path, whether that ledger has the `worker` subcommand. A ledger
 * from before it exits 2 on `worker`, so a child wrapped by it would never start. Any probe failure,
 * timeout, or non-zero exit counts as unsupported.
 */
export function makeOutcomeLedgerWorkerProbe<E, R>(
  run: (ledgerPath: string) => Effect.Effect<{ readonly code: number | null }, E, R>,
): (ledgerPath: string) => Effect.Effect<boolean, never, R> {
  const supported = new Map<string, boolean>();
  return (ledgerPath) => {
    const known = supported.get(ledgerPath);
    if (known !== undefined) return Effect.succeed(known);
    return run(ledgerPath).pipe(
      Effect.map((result) => result.code === 0),
      Effect.orElseSucceed(() => false),
      Effect.tap((ok) => Effect.sync(() => supported.set(ledgerPath, ok))),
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
