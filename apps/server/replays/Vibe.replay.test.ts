import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { makeFakeVibeHost, makeVibeAdapter } from "@t3tools/provider-vibe/testing";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as ProviderAdapterRegistry from "../src/orchestration-v2/ProviderAdapterRegistry.ts";
import {
  findReplayFixture,
  itRunsReplayFixtures,
  runReplayFixture,
  type ReplayFixtureCase,
} from "../testkit/ProviderReplayFixtures.ts";
import { projectionFor } from "../testkit/fixtures/shared.ts";

const notification = Schema.decodeUnknownSync(
  Schema.Struct({
    id: Schema.optional(Schema.Union([Schema.Number, Schema.String])),
    method: Schema.String,
    params: Schema.Record(Schema.String, Schema.Unknown),
  }),
);

const replay = (input: ReplayFixtureCase) =>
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

describe("Vibe replay fixtures", () => {
  itRunsReplayFixtures("vibe", replay);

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
