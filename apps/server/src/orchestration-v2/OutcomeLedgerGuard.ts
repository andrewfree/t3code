import * as HostProcess from "@t3tools/shared/HostProcess";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Fiber from "effect/Fiber";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as SqlClient from "effect/sql/SqlClient";
import * as Context from "effect/Context";

import * as ServerConfig from "../config.ts";

export interface CloseoutTarget {
  readonly threadId: ThreadId;
  readonly action: "settle" | "archive" | "delete";
}

export class OutcomeLedgerCloseoutError extends Schema.TaggedError<OutcomeLedgerCloseoutError>()(
  "OutcomeLedgerCloseoutError",
  { reason: Schema.Literals(["open", "busy", "uncertain", "unavailable"]) },
) {
  override get message(): string {
    switch (this.reason) {
      case "open":
        return "The outcome ledger has unfinished outcomes for this thread or its descendants. Resolve them before closing the thread.";
      case "busy":
        return "The outcome ledger is being updated. Wait for that update, then retry closing the thread.";
      case "uncertain":
        return "The outcome ledger could not confirm this thread's session links. Check its closeout report before retrying.";
      case "unavailable":
        return "The outcome ledger closeout guard is unavailable. Check T3_OUTCOME_LEDGER_GUARD on the server before retrying.";
    }
  }
}

const isSafeHold = Schema.is(
  Schema.TaggedStruct("OutcomeLedgerCloseoutError", {
    reason: Schema.Literals(["open", "busy", "uncertain", "unavailable"]),
  }),
);

export function closeoutHoldMessage(cause: unknown): string | undefined {
  const seen = new Set<unknown>();
  let current = cause;
  while (typeof current === "object" && current !== null && !seen.has(current)) {
    seen.add(current);
    if (isSafeHold(current))
      return new OutcomeLedgerCloseoutError({ reason: current.reason }).message;
    current = "cause" in current ? current.cause : undefined;
  }
  return undefined;
}

export const isCloseoutHeld = (cause: unknown): boolean => closeoutHoldMessage(cause) !== undefined;

const Request = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(1),
    targets: Schema.Array(
      Schema.Struct({
        threadId: ThreadId,
        action: Schema.Literals(["settle", "archive", "delete"]),
      }),
    ),
  }),
);
const Response = Schema.fromJsonString(
  Schema.Union([
    Schema.Struct({ version: Schema.Literal(1), decision: Schema.Literal("allow") }),
    Schema.Struct({
      version: Schema.Literal(1),
      decision: Schema.Literal("hold"),
      reason: Schema.Literals(["open", "busy", "uncertain", "unavailable"]),
    }),
  ]),
);
const encodeRequest = Schema.encodeEffect(Request);
const decodeResponse = Schema.decodeEffect(Response);
const isCloseoutError = Schema.is(OutcomeLedgerCloseoutError);
const unavailable = () => new OutcomeLedgerCloseoutError({ reason: "unavailable" });
const CurrentLease = Context.Reference<
  | {
      readonly check: Effect.Effect<void, OutcomeLedgerCloseoutError>;
      readonly failed: Effect.Effect<never, OutcomeLedgerCloseoutError>;
    }
  | undefined
>("t3/orchestration-v2/OutcomeLedgerGuard/CurrentLease", { defaultValue: () => undefined });

// Only reversible transaction work races the monitor. A committed result owns later publication.
export const reversible = Effect.fn("OutcomeLedgerGuard.reversible")(function* <A, E, R>(
  effect: Effect.Effect<A, E, R>,
) {
  const lease = yield* CurrentLease;
  if (lease === undefined) return yield* effect;
  yield* lease.check;
  const result = yield* Effect.raceFirst(effect, lease.failed);
  yield* lease.check;
  return result;
});

export const make = Effect.gen(function* () {
  const executable = (yield* HostProcess.Environment).T3_OUTCOME_LEDGER_GUARD;
  const config = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const spawner = yield* Effect.serviceOption(ChildProcessSpawner.ChildProcessSpawner);
  const path = yield* Effect.serviceOption(Path.Path);
  const sql = yield* Effect.serviceOption(SqlClient.SqlClient);
  const enabled = executable !== undefined;
  const dbPath = Option.isSome(config) ? config.value.dbPath : undefined;
  const withGuard = Effect.fn("OutcomeLedgerGuard.withGuard")(function* <A, E, R>(
    targets: ReadonlyArray<CloseoutTarget>,
    effect: Effect.Effect<A, E, R>,
  ) {
    if (!enabled || targets.length === 0) return yield* effect;
    if (
      Option.isSome(sql) &&
      Option.isSome(yield* Effect.serviceOption(sql.value.transactionService))
    ) {
      return yield* new OutcomeLedgerCloseoutError({ reason: "uncertain" });
    }
    if (
      !executable ||
      !dbPath ||
      Option.isNone(path) ||
      Option.isNone(spawner) ||
      !path.value.isAbsolute(executable) ||
      !path.value.isAbsolute(dbPath)
    ) {
      return yield* unavailable();
    }
    const encoded = yield* encodeRequest({ version: 1, targets }).pipe(
      Effect.mapError(unavailable),
    );
    const request = new TextEncoder().encode(`${encoded}\n`);
    if (request.byteLength > 4 * 1_024 * 1_024) {
      return yield* new OutcomeLedgerCloseoutError({ reason: "uncertain" });
    }
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const eof = yield* Deferred.make<void>();
        const child = yield* spawner.value
          .spawn(
            ChildProcess.make(executable, ["closeout", "guard", "--database", dbPath], {
              shell: false,
              stdin: {
                stream: Stream.concat(
                  Stream.succeed(request),
                  Stream.fromEffect(Deferred.await(eof)).pipe(Stream.drain),
                ),
                endOnDone: true,
              },
              stdout: "pipe",
              stderr: "ignore",
              killSignal: "SIGTERM",
              forceKillAfter: Duration.seconds(1),
            }),
          )
          .pipe(Effect.mapError(unavailable));
        // EOF releases ledger session locks only after the T3 commit (or rollback) completes.
        yield* Effect.addFinalizer(() =>
          Deferred.succeed(eof, undefined).pipe(
            Effect.andThen(child.exitCode.pipe(Effect.timeoutOption(Duration.seconds(1)))),
            Effect.ignore,
          ),
        );
        const ready = yield* Deferred.make<void, OutcomeLedgerCloseoutError>();
        let output = "";
        let received = false;
        let failure: OutcomeLedgerCloseoutError | undefined;
        const monitor = yield* child.stdout.pipe(
          Stream.decodeText(),
          Stream.runForEach(
            Effect.fnUntraced(function* (chunk) {
              output += chunk;
              if (received || output.length > 1_024) return yield* unavailable();
              const newline = output.indexOf("\n");
              if (newline === -1) return;
              received = true;
              if (newline !== output.length - 1) return yield* unavailable();
              const response = yield* decodeResponse(output.slice(0, -1), {
                onExcessProperty: "error",
              }).pipe(Effect.mapError(unavailable));
              if (response.decision === "hold")
                return yield* new OutcomeLedgerCloseoutError({ reason: response.reason });
              yield* Deferred.succeed(ready, undefined);
            }),
          ),
          Effect.andThen(Effect.fail(unavailable())),
          Effect.mapError((cause) => (isCloseoutError(cause) ? cause : unavailable())),
          Effect.tapError((cause) =>
            Effect.sync(() => {
              failure = cause;
            }).pipe(Effect.andThen(Deferred.fail(ready, cause))),
          ),
          Effect.forkScoped,
        );
        yield* Deferred.await(ready).pipe(
          Effect.timeoutOrElse({
            duration: Duration.seconds(10),
            orElse: () => Effect.fail(unavailable()),
          }),
        );
        const check = Effect.gen(function* () {
          // Let the reader drain buffered chunks and EOF before inspecting the lease.
          yield* Effect.yieldNow;
          if (!(yield* child.isRunning.pipe(Effect.mapError(unavailable))))
            return yield* unavailable();
          yield* Effect.yieldNow;
          if (failure !== undefined) return yield* failure;
        });
        yield* check;
        return yield* effect.pipe(
          Effect.provideService(CurrentLease, { check, failed: Fiber.join(monitor) }),
        );
      }),
    );
  });
  return { enabled, withGuard };
});
