import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ContextTransferId,
  CommandId,
  EventId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/process";
import * as SqlClient from "effect/sql/SqlClient";
import { vi } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as GuardFixture from "../../testkit/OutcomeLedgerGuardFixture.ts";
import { makeThread, threadCreatedEvent } from "../../testkit/PersistenceFixtures.ts";
import { makePersistenceLayers } from "../../testkit/PersistenceLayers.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as OutcomeLedgerGuard from "./OutcomeLedgerGuard.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

const layerConfig = ServerConfig.layerTest(process.cwd(), { prefix: "closeout-config-" });
const layerPersistence = makePersistenceLayers().layerAll.pipe(Layer.provideMerge(layerConfig));
const layerDatabase = SqlitePersistence.layerMemory;
const protocolSpawner = (stdout: Stream.Stream<Uint8Array>) =>
  ChildProcessSpawner.make(() =>
    Effect.succeed(
      ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(123),
        exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(0)),
        exitStatus: Effect.succeed({ _tag: "Exited", code: ChildProcessSpawner.ExitCode(0) }),
        isRunning: Effect.succeed(true),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout,
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      }),
    ),
  );
const allowLine = new TextEncoder().encode('{"version":1,"decision":"allow"}\n');

it.effect("rejects segmented trailing output and immediate stdout EOF before starting work", () =>
  Effect.gen(function* () {
    for (const stdout of [
      Stream.concat(
        Stream.fromIterable([allowLine, new TextEncoder().encode("{}\n")]),
        Stream.never,
      ),
      Stream.succeed(allowLine),
    ]) {
      const guard = yield* OutcomeLedgerGuard.make.pipe(
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, protocolSpawner(stdout)),
      );
      let started = false;
      const failure = yield* guard
        .withGuard(
          [{ threadId: ThreadId.make("segmented-thread"), action: "delete" }],
          Effect.sync(() => {
            started = true;
          }),
        )
        .pipe(Effect.flip);
      assert.equal(failure.reason, "unavailable");
      assert.isFalse(started);
    }
  }).pipe(
    Effect.provide(layerConfig),
    Effect.provideService(HostProcess.Environment, { T3_OUTCOME_LEDGER_GUARD: process.execPath }),
    Effect.provide(NodeServices.layer),
  ),
);

it.effect("rolls back the deletion and receipt if the guard fails before commit", () =>
  Effect.gen(function* () {
    const output = yield* Queue.unbounded<Uint8Array>();
    yield* Queue.offer(output, allowLine);
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("rollback-on-lost-guard");
      const commandId = CommandId.make("rollback-delete");
      const now = yield* DateTime.now;
      const thread = makeThread(threadId, now);
      yield* sink.write({ events: [threadCreatedEvent("rollback-create", thread)] });
      const upsert = receipts.upsert;
      using write = vi
        .spyOn(receipts, "upsert")
        .mockImplementationOnce((receipt) =>
          upsert(receipt).pipe(
            Effect.andThen(Queue.offer(output, new TextEncoder().encode("{}\n"))),
            Effect.andThen(Effect.never),
          ),
        );
      const error = yield* sink
        .commitCommand({
          commandId,
          commandType: "thread.delete",
          threadId,
          acceptedAt: now,
          events: [
            {
              id: EventId.make("rollback-delete"),
              type: "thread.deleted",
              threadId,
              occurredAt: now,
              payload: { ...thread, deletedAt: now },
            },
          ],
          effects: [],
        })
        .pipe(Effect.flip);
      assert.equal(write.mock.calls.length, 1);
      assert.isTrue(OutcomeLedgerGuard.isCloseoutHeld(error));
      assert.isNull((yield* projections.getThread(threadId)).deletedAt);
      assert.isTrue(Option.isNone(yield* receipts.getByCommandId(commandId)));
    }).pipe(
      Effect.provide(layerPersistence),
      Effect.provideService(
        ChildProcessSpawner.ChildProcessSpawner,
        protocolSpawner(Stream.fromQueue(output)),
      ),
      Effect.provideService(HostProcess.Environment, { T3_OUTCOME_LEDGER_GUARD: process.execPath }),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("returns a durable deletion when the guard monitor fails during publication", () =>
  Effect.gen(function* () {
    const output = yield* Queue.unbounded<Uint8Array>();
    yield* Queue.offer(output, allowLine);
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const store = yield* EventStore.EventStoreV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("durable-deletion");
      const thread = makeThread(threadId, now);
      yield* sink.write({ events: [threadCreatedEvent("durable-create", thread)] });
      const publish = store.publishCommitted;
      using _publish = vi.spyOn(store, "publishCommitted").mockImplementation((events) =>
        Effect.gen(function* () {
          assert.isNotNull((yield* projections.getThread(threadId)).deletedAt);
          yield* Queue.offer(output, new TextEncoder().encode("{}\n"));
          const lost = yield* OutcomeLedgerGuard.reversible(Effect.void).pipe(Effect.flip);
          assert.equal(lost.reason, "unavailable");
          yield* publish(events);
        }).pipe(Effect.orDie),
      );
      const result = yield* sink.commitCommand({
        commandId: CommandId.make("durable-delete"),
        commandType: "thread.delete",
        threadId,
        acceptedAt: now,
        events: [
          {
            id: EventId.make("durable-delete"),
            type: "thread.deleted",
            threadId,
            occurredAt: now,
            payload: { ...thread, deletedAt: now },
          },
        ],
        effects: [],
      });
      assert.isTrue(result.committed);
      assert.isNotNull((yield* projections.getThread(threadId)).deletedAt);
    }).pipe(
      Effect.provide(layerPersistence),
      Effect.provideService(
        ChildProcessSpawner.ChildProcessSpawner,
        protocolSpawner(Stream.fromQueue(output)),
      ),
      Effect.provideService(HostProcess.Environment, { T3_OUTCOME_LEDGER_GUARD: process.execPath }),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
const layerOrchestrator = Layer.mergeAll(
  ProviderReplayHarness.layerWithRegistry(
    { name: "closeout-guard" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
    },
  ),
  CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase)),
).pipe(Layer.provide(NodeCrypto.layer));

it.live(
  "blocks manual and automatic settlement and every target in archive and delete cascades",
  () =>
    Effect.gen(function* () {
      const fixture = yield* GuardFixture.make;
      yield* Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
        const now = yield* DateTime.now;
        const parentId = ThreadId.make("cascade-parent");
        const sideId = ThreadId.make("cascade-side");
        const childId = ThreadId.make("cascade-child");
        yield* sink.write({
          events: [
            threadCreatedEvent("create:parent", makeThread(parentId, now)),
            threadCreatedEvent(
              "create:side",
              makeThread(sideId, now, {
                projectId: makeThread(parentId, now).projectId,
                lineage: {
                  parentThreadId: parentId,
                  rootThreadId: parentId,
                  relationshipToParent: "fork",
                  sideChat: true,
                },
              }),
            ),
            threadCreatedEvent(
              "create:child",
              makeThread(childId, now, {
                projectId: makeThread(parentId, now).projectId,
                lineage: {
                  parentThreadId: parentId,
                  rootThreadId: parentId,
                  relationshipToParent: "subagent",
                },
              }),
            ),
            {
              id: EventId.make("side-chat-transfer"),
              type: "context-transfer.created",
              threadId: sideId,
              occurredAt: now,
              payload: {
                id: ContextTransferId.make("side-chat-transfer"),
                type: "fork",
                sourceThreadId: parentId,
                targetThreadId: sideId,
                sourcePoint: { threadId: parentId },
                basePoint: null,
                sourceProviderInstanceId: null,
                targetProviderInstanceId: null,
                targetRunId: null,
                status: "pending",
                resolution: null,
                createdBy: "user",
                error: null,
                createdAt: now,
                updatedAt: now,
                consumedAt: null,
              },
            },
          ],
        });
        yield* fixture.set({ decision: "hold", reason: "open" });
        for (const type of ["thread.settle", "thread.auto-settle"] as const) {
          const commandId = CommandId.make(`guarded:${type}`);
          const failure = yield* orchestrator
            .dispatch(
              type === "thread.auto-settle"
                ? { type, commandId, threadId: childId, snapshotAt: now }
                : { type, commandId, threadId: childId },
            )
            .pipe(Effect.flip);
          assert.isTrue(OutcomeLedgerGuard.isCloseoutHeld(failure));
          assert.isTrue(Option.isNone(yield* receipts.getByCommandId(commandId)));
          assert.isNull((yield* orchestrator.getThreadProjection(childId)).thread.settledAt);
        }
        yield* fixture.set({ decision: "allow", holdThreadId: sideId });
        for (const type of ["thread.archive", "thread.delete"] as const) {
          const failure = yield* orchestrator
            .dispatch({ type, threadId: parentId, commandId: CommandId.make(`guarded:${type}`) })
            .pipe(Effect.flip);
          assert.isTrue(OutcomeLedgerGuard.isCloseoutHeld(failure));
          for (const threadId of [parentId, sideId, childId]) {
            const thread = (yield* orchestrator.getThreadProjection(threadId)).thread;
            assert.isNull(thread.archivedAt);
            assert.isNull(thread.deletedAt);
          }
        }
        const checks = (yield* fixture.records).filter((record) => record.phase === "check");
        assert.sameMembers(checks.at(-2)?.request?.targets.map((target) => target.threadId) ?? [], [
          parentId,
          sideId,
        ]);
        assert.sameMembers(checks.at(-1)?.request?.targets.map((target) => target.threadId) ?? [], [
          parentId,
          sideId,
          childId,
        ]);
        yield* fixture.set({ decision: "allow" });
        yield* orchestrator.dispatch({
          type: "thread.settle",
          commandId: CommandId.make("guarded:thread.settle"),
          threadId: childId,
        });
        assert.equal(
          (yield* orchestrator.getThreadProjection(childId)).thread.settledOverride,
          "settled",
        );
        const checked = (yield* fixture.records).length;
        yield* fixture.set({ decision: "hold", reason: "open" });
        yield* orchestrator.dispatch({
          type: "thread.unsettle",
          reason: "user",
          commandId: CommandId.make("guarded:unsettle"),
          threadId: childId,
        });
        yield* orchestrator.dispatch({
          type: "thread.snooze",
          commandId: CommandId.make("guarded:snooze"),
          threadId: childId,
          snoozedUntil: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
        });
        assert.lengthOf(yield* fixture.records, checked);
      }).pipe(
        Effect.provide(layerOrchestrator),
        Effect.provideService(HostProcess.Environment, {
          T3_OUTCOME_LEDGER_GUARD: fixture.executable,
        }),
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live("holds a guard lease through the operation and closes it on success or failure", () =>
  Effect.gen(function* () {
    const fixture = yield* GuardFixture.make;
    yield* Effect.gen(function* () {
      const guard = yield* OutcomeLedgerGuard.make;
      const config = yield* ServerConfig.ServerConfig;
      const targets = [{ threadId: ThreadId.make("lease-thread"), action: "settle" as const }];
      yield* guard.withGuard(
        targets,
        Effect.gen(function* () {
          const records = yield* fixture.records;
          assert.deepEqual(
            records.map((record) => record.phase),
            ["check"],
          );
          assert.deepEqual(records[0]?.args, ["closeout", "guard", "--database", config.dbPath]);
          assert.deepEqual(records[0]?.request, { version: 1, targets });
        }),
      );
      assert.deepEqual(
        (yield* fixture.records).map((record) => record.phase),
        ["check", "eof"],
      );
      const failed = yield* guard
        .withGuard(targets, Effect.fail("commit failed"))
        .pipe(Effect.flip);
      assert.equal(failed, "commit failed");
      assert.deepEqual(
        (yield* fixture.records).map((record) => record.phase),
        ["check", "eof", "check", "eof"],
      );
    }).pipe(
      Effect.provide(layerConfig),
      Effect.provideService(HostProcess.Environment, {
        T3_OUTCOME_LEDGER_GUARD: fixture.executable,
      }),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live("refuses holds, malformed replies, missing executables and timed out handshakes", () =>
  Effect.gen(function* () {
    const fixture = yield* GuardFixture.make;
    yield* Effect.gen(function* () {
      const guard = yield* OutcomeLedgerGuard.make;
      let executed = 0;
      const targets = [{ threadId: ThreadId.make("held-thread"), action: "delete" as const }];
      const operation = Effect.sync(() => {
        executed += 1;
      });
      for (const mode of [
        { decision: "hold", reason: "open" },
        { decision: "hold", reason: "busy" },
        { decision: "hold", reason: "uncertain" },
        { decision: "allow", raw: "not json\n" },
        { decision: "allow", raw: '{"version":1,"decision":"allow","extra":true}\n' },
        { decision: "allow", raw: '{"version":1,"decision":"allow"}\n{}\n' },
        { decision: "timeout" },
      ]) {
        yield* fixture.set(mode);
        const failure = yield* guard.withGuard(targets, operation).pipe(Effect.flip);
        assert.equal(failure._tag, "OutcomeLedgerCloseoutError");
        assert.equal(failure.reason, mode.reason ?? "unavailable");
      }
      assert.equal(executed, 0);
      for (const executable of ["relative-guard", `${fixture.executable}.missing`]) {
        const invalid = yield* OutcomeLedgerGuard.make.pipe(
          Effect.provideService(HostProcess.Environment, { T3_OUTCOME_LEDGER_GUARD: executable }),
        );
        assert.equal(
          (yield* invalid.withGuard(targets, operation).pipe(Effect.flip)).reason,
          "unavailable",
        );
      }
      const disabled = yield* OutcomeLedgerGuard.make.pipe(
        Effect.provideService(HostProcess.Environment, {}),
      );
      yield* disabled.withGuard(targets, operation);
      assert.equal(executed, 1);
    }).pipe(
      Effect.provide(layerConfig),
      Effect.provideService(HostProcess.Environment, {
        T3_OUTCOME_LEDGER_GUARD: fixture.executable,
      }),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live("guards new command closeouts atomically while preserving replay, no-ops and retries", () =>
  Effect.gen(function* () {
    const fixture = yield* GuardFixture.make;
    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const sql = yield* SqlClient.SqlClient;
      const now = yield* DateTime.now;
      const threadId = ThreadId.make("closeout-command-thread");
      const thread = makeThread(threadId, now);
      yield* sink.write({ events: [threadCreatedEvent("create:closeout-command", thread)] });
      const commandId = CommandId.make("closeout-command");
      const event = (
        type: "thread.settled" | "thread.archived" | "thread.deleted",
        suffix: string = type,
      ): OrchestrationV2DomainEvent => ({
        id: EventId.make(`closeout:${suffix}`),
        type,
        threadId,
        occurredAt: now,
        payload: {
          ...thread,
          settledOverride: type === "thread.settled" ? "settled" : null,
          settledAt: type === "thread.settled" ? now : null,
          archivedAt: type === "thread.archived" ? now : null,
          deletedAt: type === "thread.deleted" ? now : null,
        },
      });
      const command = {
        commandId,
        threadId,
        commandType: "thread.settle",
        acceptedAt: now,
        events: [event("thread.settled")],
        effects: [],
      };
      yield* fixture.set({ decision: "hold", reason: "open" });
      for (const type of ["thread.settled", "thread.archived", "thread.deleted"] as const) {
        const failure = yield* sink
          .commitCommand({ ...command, events: [event(type)] })
          .pipe(Effect.flip);
        assert.isTrue(OutcomeLedgerGuard.isCloseoutHeld(failure));
        assert.isTrue(Option.isNone(yield* receipts.getByCommandId(commandId)));
        assert.deepEqual(yield* outbox.listByCommandId(commandId), []);
      }
      for (const [index, flags] of [
        { settledOverride: "settled" as const, settledAt: null },
        { settledOverride: null, settledAt: now },
      ].entries()) {
        yield* sink.write({
          events: [
            {
              id: EventId.make(`partial-settlement:${index}`),
              type: "thread.metadata-updated",
              threadId,
              occurredAt: now,
              payload: { ...thread, ...flags },
            },
          ],
        });
        assert.isTrue(
          OutcomeLedgerGuard.isCloseoutHeld(yield* sink.commitCommand(command).pipe(Effect.flip)),
        );
      }
      yield* sink.write({
        events: [
          {
            id: EventId.make("restore-active"),
            type: "thread.metadata-updated",
            threadId,
            occurredAt: now,
            payload: thread,
          },
        ],
      });
      assert.isNull((yield* projections.getThread(threadId)).settledAt);
      // The guard must refuse nesting rather than launch while a caller holds a SQLite write lock.
      const beforeNested = (yield* fixture.records).length;
      assert.isTrue(
        OutcomeLedgerGuard.isCloseoutHeld(
          yield* sql.withTransaction(sink.commitCommand(command)).pipe(Effect.flip),
        ),
      );
      assert.lengthOf(yield* fixture.records, beforeNested);

      yield* fixture.set({ decision: "allow" });
      const apply = projections.applyStoredEvents;
      using _apply = vi.spyOn(projections, "applyStoredEvents").mockImplementation((events) =>
        Effect.gen(function* () {
          const phases = (yield* fixture.records.pipe(Effect.orDie)).map((record) => record.phase);
          assert.equal(phases.at(-1), "check");
          return yield* apply(events);
        }),
      );
      const committed = yield* sink.commitCommand(command);
      assert.isTrue(committed.committed);
      assert.equal((yield* fixture.records).at(-1)?.phase, "eof");
      _apply.mockRestore();
      yield* fixture.set({ decision: "hold", reason: "open" });
      const checked = (yield* fixture.records).length;
      assert.isFalse((yield* sink.commitCommand(command)).committed);
      yield* sql.withTransaction(
        sink.commitCommand({
          ...command,
          commandId: CommandId.make("already-settled"),
          events: [event("thread.settled", "already")],
        }),
      );
      assert.lengthOf(yield* fixture.records, checked);
      assert.equal((yield* projections.getThread(threadId)).settledOverride, "settled");
    }).pipe(
      Effect.provide(layerPersistence),
      Effect.provideService(HostProcess.Environment, {
        T3_OUTCOME_LEDGER_GUARD: fixture.executable,
      }),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
