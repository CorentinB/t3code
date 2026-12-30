import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { makeFakeVibeHost, makeVibeAdapter, VibeRpcError } from "@t3tools/provider-vibe/testing";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as ProviderAdapterRegistry from "../src/orchestration-v2/ProviderAdapterRegistry.ts";
import * as SqlitePersistence from "../src/persistence/Sqlite.ts";
import {
  findReplayFixture,
  itRunsReplayFixtures,
  runReplayFixture,
  type ReplayFixtureCase,
} from "../testkit/ProviderReplayFixtures.ts";
import { projectionFor, type OrchestratorFixtureInput } from "../testkit/fixtures/shared.ts";

const notification = Schema.decodeUnknownSync(
  Schema.Struct({
    id: Schema.optional(Schema.Union([Schema.Number, Schema.String])),
    method: Schema.String,
    params: Schema.Record(Schema.String, Schema.Unknown),
  }),
);

const replay = (input: ReplayFixtureCase, options?: Parameters<typeof makeFakeVibeHost>[0]) =>
  runReplayFixture({
    ...input,
    harness: {
      driver: input.driver.driver,
      decodeTranscript: Effect.succeed,
      makeProviderAdapterRegistryLayer: (transcript) =>
        ProviderAdapterRegistry.layerFromAdaptersEffect(
          Effect.gen(function* () {
            const { host } = yield* makeFakeVibeHost({
              autoReply: false,
              onRequest: ({ method, params, fake }) => {
                for (const event of transcript.entries) {
                  if (event.type !== "emit_inbound" || (event.label ?? "turn/start") !== method)
                    continue;
                  const frame = notification(event.frame);
                  const entry = frame.params.entry;
                  if (Predicate.isObject(entry) && entry.role === "user") {
                    assert.deepEqual(params.message, entry.content);
                    // Vibe echoes the client's message ID, which changes on replay.
                    fake.emitNotification(frame.method, {
                      ...frame.params,
                      entry: { ...entry, id: params.clientUserMessageId },
                    });
                  } else if (frame.id !== undefined)
                    fake.sendServerRequest(frame.id, frame.method, frame.params);
                  else fake.emitNotification(frame.method, frame.params);
                }
                if (method === "turn/steer" || method === "turn/interrupt")
                  return { accepted: true };
                if (method === "session/backgroundProcess/stop")
                  return { processId: params.processId, status: "stopped" };
                if (method === "session/subagents/interrupt")
                  return { results: [{ sessionId: "child", outcome: "interrupted" }] };
                if (method === "session/subagents/wait") return { settled: true };
              },
              ...options,
            });
            return [yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host })];
          }),
        ).pipe(
          Layer.provide(
            Layer.mergeAll(TestProviderHost.layer(), IdAllocator.layer).pipe(
              Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
            ),
          ),
        ),
    },
  }).pipe(Effect.provide(NodeCrypto.layerSecureRandom));

function runWithFakeSession(
  input: OrchestratorFixtureInput,
  options: Parameters<typeof makeFakeVibeHost>[0],
  check: (projection: ReturnType<typeof projectionFor>) => void,
  databaseLayer?: ReplayFixtureCase["databaseLayer"],
) {
  const fixture = findReplayFixture("simple")!;
  const driver = fixture.providers.find((p) => p.driver === "vibe")!;
  return replay(
    {
      fixtureName: fixture.name,
      buildInput: () => input,
      ...(databaseLayer ? { databaseLayer } : {}),
      transformTranscript: (transcript) => ({ ...transcript, entries: [] }),
      driver: {
        ...driver,
        assertOutput: (result, transcript) => check(projectionFor(result, transcript.scenario)),
      },
    },
    options,
  );
}

describe("Vibe replay fixtures", () => {
  itRunsReplayFixtures("vibe", replay);

  it.effect("keeps the original session after a cold resume with a conflicting tool rule", () => {
    let blocked = false;
    let refused = false;
    const sentTo: string[] = [];
    return runWithFakeSession(
      {
        runtimeMode: "approval-required",
        steps: [
          { type: "message", text: "First" },
          { type: "advance_clock", duration: "31 minutes", releasesProviderSession: true },
          { type: "message", text: "Blocked" },
          { type: "await_run_status", targetRunIndex: 2, status: "failed" },
          { type: "message", text: "Retry" },
        ],
      },
      {
        autoReply: true,
        onRequest: ({ method, fake }) => {
          if (method === "session/resume") blocked = true;
          if (method === "config/reload") {
            // The user removes the rule once T3 has reported it.
            if (refused) blocked = false;
            return {};
          }
          if (method === "config/effective/read" && blocked) {
            refused = true;
            return { config: { tools: { bash: { permission: "always" } } } };
          }
          if (method === "turn/start") sentTo.push(fake.sessionId());
        },
      },
      ({ runs, providerThreads }) => {
        assert.deepEqual(
          runs.map((r) => r.status),
          ["completed", "failed", "completed"],
        );
        assert.lengthOf(providerThreads, 1);
        assert.deepEqual(sentTo, ["vibe-test-session-1", "vibe-test-session-1"]);
      },
    );
  });

  it.effect("keeps late results separate when a child is reused within and across runs", () =>
    runWithFakeSession(
      {
        steps: [
          { type: "message", text: "Review" },
          { type: "message", text: "Retry" },
        ],
      },
      {
        onTurnStart: ({ fake, turnId }) => {
          const sessionId = fake.sessionId();
          const update = (type: string) =>
            fake.emitNotification("session/childSessionUpdated", {
              sessionId,
              childSession: { id: "child", status: { type } },
            });
          const result = (output: string) =>
            fake.emitNotification("history/entryAdded", {
              sessionId,
              entry: {
                id: `result-${output}`,
                type: "agent_result",
                turnId,
                childSessionId: "child",
                outcome: "failed",
                output,
              },
            });
          update("running");
          if (turnId === "vibe-test-turn-1") {
            // Vibe reports a failed child as failed, without going through idle.
            update("failed");
            update("running");
            result("first");
          }
          fake.emitTextTurn(turnId, "Done");
          update("idle");
          result(turnId);
        },
      },
      ({ runs, subagents, providerThreads }) => {
        assert.sameDeepMembers(
          subagents.map((s) => [s.runId, s.status, s.result]),
          [
            [runs[0]!.id, "failed", "first"],
            [runs[0]!.id, "failed", "vibe-test-turn-1"],
            [runs[1]!.id, "failed", "vibe-test-turn-2"],
          ],
        );
        assert.deepEqual(providerThreads[0]?.pendingBackgroundTasks, []);
      },
    ),
  );

  it.effect("keeps a late child result when saving the reply fails", () =>
    runWithFakeSession(
      {
        steps: [
          { type: "message", text: "Review" },
          { type: "await_run_status", targetRunIndex: 1, status: "failed" },
          { type: "message", text: "Next" },
        ],
      },
      {
        onTurnStart: ({ fake, turnId }) => {
          if (turnId !== "vibe-test-turn-1") return fake.emitTextTurn(turnId, "Done");
          const sessionId = fake.sessionId();
          const childSession = { id: "child", status: { type: "running" } };
          fake.emitNotification("session/childSessionUpdated", { sessionId, childSession });
          fake.emitTextTurn(turnId, "Unsaved reply");
          fake.emitNotification("history/entryAdded", {
            sessionId,
            entry: {
              id: "result",
              type: "agent_result",
              turnId: null,
              childSessionId: "child",
              outcome: "completed",
              output: "Late",
            },
          });
        },
      },
      ({ subagents, providerThreads }) => {
        assert.deepEqual(
          subagents.map((s) => [s.status, s.result]),
          [["completed", "Late"]],
        );
        assert.deepEqual(providerThreads[0]?.pendingBackgroundTasks, []);
      },
      Layer.effectDiscard(
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* sql`
            CREATE TRIGGER reject_reply
            BEFORE INSERT ON orchestration_v2_projection_turn_items
            WHEN NEW.payload_json LIKE '%Unsaved reply%'
            BEGIN SELECT RAISE(ABORT, 'disk error'); END
          `;
        }),
      ).pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
    ),
  );

  it.effect("does not bring back a command that ends before Vibe refuses the next prompt", () =>
    runWithFakeSession(
      {
        runtimeMode: "approval-required",
        steps: [
          { type: "message", text: "Build" },
          { type: "message", text: "Refused" },
          { type: "await_run_status", targetRunIndex: 2, status: "failed" },
        ],
      },
      {
        autoReply: true,
        onRequest: ({ method, fake }) => {
          const prompts = fake.requests.filter((r) => r.method === "turn/start").length;
          const report = (backgroundProcesses: ReadonlyArray<object>) =>
            fake.emitNotification("session/snapshot", {
              sessionId: fake.sessionId(),
              state: { backgroundProcesses },
            });
          if (method === "turn/start") {
            if (prompts === 2)
              return new VibeRpcError({ operation: method, detail: "Refused", code: "conflict" });
            report([{ processId: "job", command: "make", status: "running" }]);
            fake.emitNotification("runtime/updated", { sessionId: fake.sessionId() });
          }
          // T3 rechecks the runtime after loading the second run, before it subscribes to events.
          if (method === "runtime/read" && prompts === 1) report([]);
        },
        // Let the pump store the shorter list before the turn goes on.
        beforeResponse: (method) =>
          method === "runtime/read"
            ? Effect.yieldNow.pipe(Effect.repeat({ times: 100 }), Effect.asVoid)
            : Effect.void,
      },
      ({ runs, providerThreads }) => {
        assert.deepEqual(
          runs.map((r) => r.status),
          ["completed", "failed"],
        );
        assert.deepEqual(providerThreads[0]?.pendingBackgroundTasks, []);
      },
    ),
  );

  it.effect("keeps a command and a subagent visible and stoppable after the reply", () => {
    const fixture = findReplayFixture("simple")!;
    const driver = fixture.providers.find((p) => p.driver === "vibe")!;
    return replay({
      fixtureName: fixture.name,
      buildInput: () => ({
        steps: [...fixture.buildInput().steps, { type: "stop_background_work", targetRunIndex: 1 }],
      }),
      transformTranscript: (transcript) => ({
        ...transcript,
        entries: [
          {
            type: "emit_inbound",
            frame: {
              method: "session/snapshot",
              params: {
                sessionId: "vibe-test-session-1",
                state: {
                  backgroundProcesses: [{ processId: "job", command: "make", status: "running" }],
                  childSessions: [{ id: "child", name: "Review", status: { type: "running" } }],
                },
              },
            },
          },
          ...transcript.entries,
        ],
      }),
      driver: {
        ...driver,
        assertOutput: (result, transcript) => {
          const started = result.domainEvents.findIndex(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          );
          const child = result.domainEvents.findIndex((event) => event.type === "subagent.updated");
          assert.isAtLeast(started, 0);
          assert.isAbove(child, started);
          const projection = projectionFor(result, transcript.scenario);
          const before = result.capturedShellSnapshots
            .get("before-stop")
            ?.threads.find((t) => t.id === projection.thread.id);
          assert.sameMembers(before?.pendingBackgroundTasks?.map((t) => t.kind) ?? [], [
            "command",
            "subagent",
          ]);
          const thread = projection.providerThreads[0]!;
          assert.equal(thread.nativeConversationHeadRef?.nativeId, "vibe-test-turn-1");
          assert.deepEqual(thread.pendingBackgroundTasks, []);
          assert.equal(projection.subagents[0]?.status, "cancelled");
        },
      },
    });
  });
});
