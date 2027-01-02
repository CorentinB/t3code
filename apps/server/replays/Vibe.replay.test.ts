import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderAdapterEvent } from "@t3tools/provider-core/server/ProviderAdapter";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import { makeFakeVibeHost, makeVibeAdapter, VibeRpcError } from "@t3tools/provider-vibe/testing";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as Orchestrator from "../src/orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../src/orchestration-v2/ProviderAdapterRegistry.ts";
import * as SqlitePersistence from "../src/persistence/Sqlite.ts";
import { provideDeterministicTestRuntime } from "../testkit/DeterministicRuntime.ts";
import {
  findReplayFixture,
  itRunsReplayFixtures,
  runReplayFixture,
  type ReplayFixtureCase,
} from "../testkit/ProviderReplayFixtures.ts";
import {
  enabledInstanceSettings,
  layerProviderReplay,
  type OrchestratorV2ProviderReplayHarness,
} from "../testkit/ProviderReplayHarness.ts";
import {
  assistantTexts,
  materializeFixtureInput,
  projectionFor,
  type OrchestratorFixtureInput,
} from "../testkit/fixtures/shared.ts";

const notification = Schema.decodeUnknownSync(
  Schema.Struct({
    id: Schema.optional(Schema.Union([Schema.Number, Schema.String])),
    method: Schema.String,
    params: Schema.Record(Schema.String, Schema.Unknown),
  }),
);

type StoredEventListener = (event: ProviderAdapterEvent) => Effect.Effect<unknown>;

const harness = (
  options?: Parameters<typeof makeFakeVibeHost>[0],
  onStored?: StoredEventListener,
): OrchestratorV2ProviderReplayHarness => ({
  driver: ProviderDriverKind.make("vibe"),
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
            if (method === "turn/steer" || method === "turn/interrupt") return { accepted: true };
            if (method === "session/backgroundProcess/stop")
              return { processId: params.processId, status: "stopped" };
            if (method === "session/subagents/interrupt")
              return { results: [{ sessionId: "child", outcome: "interrupted" }] };
            if (method === "session/subagents/wait") return { settled: true };
          },
          ...options,
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        if (!onStored) return [adapter];
        return [
          {
            ...adapter,
            openSession: (input) =>
              adapter.openSession(input).pipe(
                Effect.map((session) => ({
                  ...session,
                  // The pump asks for more only once it has stored the event before.
                  events: session.events.pipe(
                    Stream.flatMap((event) =>
                      Stream.concat(Stream.succeed(event), Stream.fromEffectDrain(onStored(event))),
                    ),
                  ),
                })),
              ),
          } satisfies typeof adapter,
        ];
      }),
    ).pipe(
      Layer.provide(
        Layer.mergeAll(TestProviderHost.layer(), IdAllocator.layer).pipe(
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
});

const replay = (
  input: ReplayFixtureCase,
  options?: Parameters<typeof makeFakeVibeHost>[0],
  onStored?: StoredEventListener,
) =>
  runReplayFixture({ ...input, harness: harness(options, onStored) }).pipe(
    Effect.provide(NodeCrypto.layerSecureRandom),
  );

function runWithFakeSession(
  input: OrchestratorFixtureInput,
  options: Parameters<typeof makeFakeVibeHost>[0],
  check: (projection: ReturnType<typeof projectionFor>) => void,
  databaseLayer?: ReplayFixtureCase["databaseLayer"],
  onStored?: StoredEventListener,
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
    onStored,
  );
}

describe("Vibe replay fixtures", () => {
  itRunsReplayFixtures("vibe", replay);

  it.effect("stops a manual compaction without resuming its unfinished model call", () => {
    const prompts: string[] = [];
    const recovered: unknown[] = [];
    return runWithFakeSession(
      {
        steps: [
          { type: "message", text: "Remember the first exchange" },
          { type: "message", text: "/compact" },
          {
            type: "interrupt",
            targetRunIndex: 2,
            waitForTurnItemType: "compaction",
            waitForTurnItemStatus: "running",
          },
          { type: "await_run_status", targetRunIndex: 2, status: "interrupted" },
          { type: "message", text: "Continue" },
        ],
      },
      {
        onTurnStart: ({ turnId, fake }) => {
          prompts.push(fake.sessionId());
          fake.emitTextTurn(turnId, "Ready");
        },
        onRequest: ({ method, params, fake }) => {
          if (method === "session/context/inject" && prompts.length === 1)
            recovered.push(params.input);
          if (method !== "session/compact") return;
          fake.emitNotification("history/entryAdded", {
            sessionId: fake.sessionId(),
            turnId: null,
            entry: {
              id: "in-flight",
              type: "checkpoint",
              kind: "compaction",
              generationStatus: "in_progress",
              details: { trigger: "manual" },
            },
          });
          return {};
        },
        beforeResponse: (method) => (method === "session/compact" ? Effect.never : Effect.void),
      },
      ({ runs, providerSessions }) => {
        assert.deepEqual(
          runs.map((r) => r.status),
          ["completed", "interrupted", "completed"],
        );
        assert.lengthOf(prompts, 2);
        assert.notEqual(prompts[0], prompts[1]);
        assert.include(JSON.stringify(recovered), "Remember the first exchange");
        assert.isFalse(providerSessions.some((s) => s.status === "error"));
      },
    );
  });

  it.effect(
    "keeps a native goal running through the next Vibe turn and compacts on request",
    () => {
      const calls: string[] = [];
      return runWithFakeSession(
        {
          steps: [
            { type: "message", text: "/goal Fix the build" },
            { type: "message", text: "/compact" },
          ],
        },
        {
          onRequest: ({ method, params, fake }) => {
            const sessionId = fake.sessionId();
            if (method === "goal/get") return { goal: null };
            if (method === "goal/set") {
              calls.push(String(params.objective));
              const goal = {
                goalId: "g1",
                revision: 1,
                status: "active",
                objective: params.objective,
              };
              const start = (id: string) =>
                fake.emitNotification("turn/started", {
                  sessionId,
                  turn: { id, sessionId, status: "in_progress" },
                });
              start("first");
              fake.emitTextTurn("first", "Working");
              start("second");
              fake.emitNotification("session/updated", {
                sessionId,
                patch: [
                  { op: "replace", path: "/goal/status", value: "complete" },
                  { op: "replace", path: "/goal/tokensUsed", value: 42 },
                ],
              });
              fake.emitTextTurn("second", "Build is green");
              return { goal };
            }
            if (method === "session/compact") {
              calls.push("compact");
              const entry = {
                id: "compact",
                type: "checkpoint",
                kind: "compaction",
                generationStatus: "completed",
              };
              fake.emitNotification("history/entryAdded", { sessionId, entry });
              return {
                summary: "Build is green",
                state: { session: { id: sessionId }, history: [entry] },
              };
            }
          },
        },
        (projection) => {
          assert.deepEqual(calls, ["Fix the build", "compact"]);
          assert.deepEqual(
            projection.runs.map((r) => r.status),
            ["completed", "completed"],
          );
          assert.deepInclude(projection.providerThreads[0]?.goal, {
            objective: "Fix the build",
            status: "complete",
            tokensUsed: 42,
          });
          assert.include(assistantTexts(projection.turnItems).join(" "), "Build is green");
          assert.isTrue(
            projection.turnItems.some(
              (item) => item.type === "compaction" && item.status === "completed",
            ),
          );
        },
      );
    },
  );

  it.effect(
    "rebuilds the kept exchange in a new Vibe session after rewinding past compaction",
    () => {
      const sentTo: string[] = [];
      const context: unknown[] = [];
      const history: Record<string, unknown>[] = [];
      return runWithFakeSession(
        {
          steps: [
            { type: "message", text: "Keep ROSE" },
            { type: "message", text: "Discard CACTUS" },
            { type: "rollback", checkpointScopeSuffix: "root", checkpointSuffix: "1" },
            { type: "await_run_status", targetRunIndex: 2, status: "rolled_back" },
            { type: "message", text: "Continue" },
          ],
        },
        {
          onRequest: ({ method, params }) => {
            if (method === "session/read" && params.history)
              return { state: { session: { id: params.sessionId }, history } };
            if (method === "session/context/inject" && sentTo.length === 2)
              context.push(params.input);
          },
          onTurnStart: ({ turnId, params, fake }) => {
            sentTo.push(fake.sessionId());
            history.push({
              id: params.clientUserMessageId,
              turnId,
              type: "message",
              role: "user",
              source: "turn_start",
            });
            if (sentTo.length === 2)
              history.push({
                id: "compact",
                type: "checkpoint",
                kind: "compaction",
                generationStatus: "completed",
              });
            fake.emitTextTurn(turnId, sentTo.length === 1 ? "First reply" : "Later reply");
          },
        },
        ({ runs }) => {
          assert.deepEqual(
            runs.map((r) => r.status),
            ["completed", "rolled_back", "completed"],
          );
          assert.equal(sentTo[0], sentTo[1]);
          assert.notEqual(sentTo[2], sentTo[0]);
          const replayed = JSON.stringify(context);
          assert.include(replayed, "ROSE");
          assert.include(replayed, "First reply");
          assert.notInclude(replayed, "CACTUS");
          assert.notInclude(replayed, "Later reply");
        },
      );
    },
  );

  it.effect(
    "copies through the selected user entry and resumes the native fork on its own server",
    () => {
      const sentTo: string[] = [];
      const history: Record<string, unknown>[] = [];
      const anchors: unknown[] = [];
      return runWithFakeSession(
        {
          steps: [
            { type: "message", text: "First" },
            { type: "message", text: "Second" },
            { type: "fork", fromRunIndex: 1, text: "Continue" },
          ],
        },
        {
          onRequest: ({ method, params }) => {
            if (method === "session/read" && params.history)
              return { state: { session: { id: params.sessionId }, history } };
            if (method === "session/fork") {
              anchors.push(params.entryId);
              return {
                sourceSessionId: sentTo[0],
                state: { session: { id: "fork" }, history: history.slice(0, 3) },
              };
            }
          },
          onTurnStart: ({ turnId, fake }) => {
            sentTo.push(fake.sessionId());
            const text = "Done";
            history.push(
              {
                id: `prompt-${sentTo.length}`,
                turnId,
                type: "message",
                role: "user",
                source: "turn_start",
                content: [{ type: "text", text: `Prompt ${sentTo.length}` }],
              },
              ...(sentTo.length === 1
                ? [
                    {
                      id: "steer-1",
                      turnId,
                      type: "message",
                      role: "user",
                      source: "turn_steer",
                      content: [{ type: "text", text: "One more detail" }],
                    },
                  ]
                : []),
              {
                id: `reply-${sentTo.length}`,
                turnId,
                type: "message",
                role: "assistant",
                content: [{ type: "text", text }],
              },
            );
            fake.emitTextTurn(turnId, text);
          },
        },
        () => {
          assert.deepEqual(anchors, ["steer-1"]);
          assert.deepEqual(sentTo, ["vibe-test-session-1", "vibe-test-session-1", "fork"]);
        },
      );
    },
  );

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
        // The user removes the rule once T3 has reported it.
        settings: () => (refused ? "fixed" : "conflicting"),
        onRequest: ({ method, fake }) => {
          if (method === "session/resume") blocked = true;
          if (method === "config/reload") blocked = false;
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

  it.effect(
    "continues a turn that finished during a restart without sending its prompt again",
    () =>
      Effect.gen(function* () {
        const scenario = "vibe_restart";
        const variant = findReplayFixture("simple")!.providers.find((p) => p.driver === "vibe")!;
        const { commands, projectionThreadIds } = yield* materializeFixtureInput({
          scenario,
          fixtureInput: { steps: [{ type: "message", text: "Build" }] },
          driver: variant.driver,
          modelSelection: variant.modelSelection,
        });
        let prompts = 0;
        const vibe = harness({
          onTurnStart: ({ turnId, fake }) => {
            prompts++;
            if (prompts === 1) fake.emitMessage(turnId, "First step");
            else fake.emitTextTurn(turnId, "Ran twice");
          },
          onRequest: ({ method, params: { sessionId } }) => {
            if (method !== "session/resume") return;
            const turnId = "vibe-test-turn-1";
            const reply = (id: string, text: string) => ({
              id,
              sessionId,
              turnId,
              type: "message",
              role: "assistant",
              content: [{ type: "text", text }],
              generationStatus: "completed",
            });
            return {
              state: {
                session: { id: sessionId, status: { type: "idle" } },
                turns: [{ id: turnId, sessionId, status: "completed" }],
                history: [reply("vibe-test-msg-1", "First step"), reply("last", "Second step")],
              },
            };
          },
        });
        const cwd = yield* checkpointWorkspace(scenario);
        const path = yield* Path.Path;
        const directory = yield* FileSystem.FileSystem.use((fs) =>
          fs.makeTempDirectoryScoped({ prefix: "t3-vibe-restart-" }),
        );
        const crashed = path.join(directory, "crashed.sqlite");
        const server = (database: string) => {
          const layerDatabase = SqlitePersistence.layerFromPath(database).pipe(
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          );
          return layerProviderReplay(
            {
              name: scenario,
              transcript: {
                provider: variant.driver,
                protocol: "",
                version: "",
                scenario,
                entries: [],
              },
              commands,
              runtimePolicyOverride: { cwd },
            },
            vibe,
            {
              databaseLayer: layerDatabase,
              settings: enabledInstanceSettings(variant),
              recoverOnStartup: true,
              continueThreadsAfterServerUpdate: true,
            },
          ).pipe(Layer.merge(layerDatabase));
        };
        const awaitEvent = Effect.fnUntraced(function* (
          matches: (event: OrchestrationV2DomainEvent) => boolean,
        ) {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          yield* orchestrator
            .streamDomainEventsFrom(0)
            .pipe(Stream.filter(matches), Stream.take(1), Stream.runDrain);
        });

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          for (const command of commands) yield* orchestrator.dispatch(command);
          yield* awaitEvent(
            (event) =>
              event.type === "turn-item.updated" &&
              event.payload.type === "assistant_message" &&
              event.payload.status === "completed",
          );
          // Copied while the turn runs, as a crash would leave it.
          const sql = yield* SqlClient.SqlClient;
          yield* sql`VACUUM INTO ${crashed}`;
        }).pipe(Effect.provide(server(path.join(directory, "running.sqlite"))), Effect.scoped);

        const { runs, turnItems } = yield* Effect.gen(function* () {
          yield* awaitEvent(
            (event) => event.type === "run.updated" && event.payload.status === "completed",
          );
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          return yield* orchestrator.getThreadProjection(projectionThreadIds[0]!);
        }).pipe(Effect.provide(server(crashed)), Effect.scoped);
        assert.equal(prompts, 1);
        assert.deepEqual(
          runs.map((run) => [
            run.status,
            assistantTexts(turnItems.filter((item) => item.runId === run.id)),
          ]),
          [
            ["cancelled", ["First step"]],
            ["completed", ["Second step"]],
          ],
        );
      }).pipe(
        provideDeterministicTestRuntime,
        Effect.scoped,
        Effect.provide(
          IdAllocator.layer.pipe(
            Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      ),
  );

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

  it.effect("does not bring back a command that ends before Vibe refuses the next prompt", () => {
    const stored = Deferred.makeUnsafe<void>();
    let ended = false;
    return runWithFakeSession(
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
          if (method === "runtime/read" && prompts === 1 && !ended) {
            ended = true;
            report([]);
          }
        },
        beforeResponse: (method) =>
          method === "runtime/read" && ended ? Deferred.await(stored) : Effect.void,
      },
      ({ runs, providerThreads }) => {
        assert.deepEqual(
          runs.map((r) => r.status),
          ["completed", "failed"],
        );
        assert.deepEqual(providerThreads[0]?.pendingBackgroundTasks, []);
      },
      undefined,
      (event) =>
        ended &&
        event.type === "provider_thread.updated" &&
        event.providerThread.pendingBackgroundTasks?.length === 0
          ? Deferred.succeed(stored, undefined)
          : Effect.void,
    );
  });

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
          // T3 records the Stop itself, sometimes before Vibe confirms it.
          assert.include(["interrupted", "cancelled"], projection.subagents[0]?.status);
        },
      },
    });
  });
});
