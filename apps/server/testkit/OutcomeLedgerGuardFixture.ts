import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeRecords = Schema.decodeEffect(
  Schema.fromJsonString(
    Schema.Struct({
      phase: Schema.Literals(["check", "eof"]),
      args: Schema.optional(Schema.Array(Schema.String)),
      request: Schema.optional(
        Schema.Struct({
          version: Schema.Number,
          targets: Schema.Array(Schema.Struct({ threadId: Schema.String, action: Schema.String })),
        }),
      ),
    }),
  ),
);

export const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-closeout-guard-" });
  const executable = path.join(directory, "guard.mjs");
  const state = path.join(directory, "state.json");
  const record = path.join(directory, "record.jsonl");
  yield* fs.writeFileString(state, yield* encodeJson({ decision: "allow" }));
  yield* fs.writeFileString(record, "");
  yield* fs.writeFileString(
    executable,
    `#!${yield* HostProcess.ExecutablePath}
import * as fs from "node:fs";
const record = ${yield* encodeJson(record)};
const state = ${yield* encodeJson(state)};
let received = false;
let input = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  input += chunk;
  if (received || !input.includes("\\n")) return;
  received = true;
  const request = JSON.parse(input);
  const mode = JSON.parse(fs.readFileSync(state, "utf8"));
  fs.appendFileSync(record, JSON.stringify({ phase: "check", args: process.argv.slice(2), request }) + "\\n");
  if (mode.decision === "timeout") return;
  const held = mode.holdThreadId && request.targets.some((target) => target.threadId === mode.holdThreadId);
  const reply = held ? { version: 1, decision: "hold", reason: "open" }
    : { version: 1, decision: mode.decision, ...(mode.reason ? { reason: mode.reason } : {}) };
  process.stdout.write(mode.raw ?? JSON.stringify(reply) + "\\n");
});
process.stdin.on("end", () => {
  fs.appendFileSync(record, JSON.stringify({ phase: "eof" }) + "\\n");
});
`,
  );
  yield* fs.chmod(executable, 0o700);
  return {
    executable,
    set: (mode: { decision: string; reason?: string; raw?: string; holdThreadId?: string }) =>
      encodeJson(mode).pipe(Effect.flatMap((encoded) => fs.writeFileString(state, encoded))),
    records: fs
      .readFileString(record)
      .pipe(
        Effect.flatMap((contents) =>
          Effect.forEach(contents.trim().split("\n").filter(Boolean), (line) =>
            decodeRecords(line),
          ),
        ),
      ),
  };
});
