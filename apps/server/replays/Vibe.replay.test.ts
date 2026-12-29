import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { makeFakeVibeHost, makeVibeAdapter } from "@t3tools/provider-vibe/testing";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as ProviderAdapterRegistry from "../src/orchestration-v2/ProviderAdapterRegistry.ts";
import { itRunsReplayFixtures, runReplayFixture } from "../testkit/ProviderReplayFixtures.ts";

const notification = Schema.decodeUnknownSync(
  Schema.Struct({
    id: Schema.optional(Schema.Union([Schema.Number, Schema.String])),
    method: Schema.String,
    params: Schema.Record(Schema.String, Schema.Unknown),
  }),
);

describe("Vibe replay fixtures", () => {
  itRunsReplayFixtures("vibe", (input) =>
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
                },
              });
              return [
                yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host }),
              ];
            }),
          ).pipe(
            Layer.provide(
              Layer.mergeAll(TestProviderHost.layer(), IdAllocator.layer).pipe(
                Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
              ),
            ),
          ),
      },
    }).pipe(Effect.provide(NodeCrypto.layerSecureRandom)),
  );
});
