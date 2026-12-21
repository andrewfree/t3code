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
import * as SqlClient from "effect/sql/SqlClient";
import { vi } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as GuardFixture from "../../testkit/OutcomeLedgerGuardFixture.ts";
import {
  makePersistenceLayers,
  makeThread,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as OutcomeLedgerGuard from "./OutcomeLedgerGuard.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

const layerConfig = ServerConfig.layerTest(process.cwd(), { prefix: "closeout-config-" });
const layerPersistence = makePersistenceLayers().layerAll.pipe(Layer.provideMerge(layerConfig));
const layerDatabase = SqlitePersistence.layerMemory;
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
