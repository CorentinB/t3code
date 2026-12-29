import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import { makeFakeVibeHost, makeVibeAdapter } from "@t3tools/provider-vibe/testing";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as ProviderAdapterRegistry from "../src/orchestration-v2/ProviderAdapterRegistry.ts";
import { itRunsReplayFixtures, runReplayFixture } from "../testkit/ProviderReplayFixtures.ts";
import { SIMPLE_PROMPT } from "../testkit/fixtures/shared.ts";

const notification = Schema.decodeUnknownSync(
  Schema.Struct({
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
                onTurnStart: ({ params, fake }) => {
                  assert.deepEqual(params.message, [{ type: "text", text: SIMPLE_PROMPT }]);
                  for (const event of transcript.entries) {
                    if (event.type !== "emit_inbound") continue;
                    const frame = notification(event.frame);
                    fake.emitNotification(frame.method, frame.params);
                  }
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
