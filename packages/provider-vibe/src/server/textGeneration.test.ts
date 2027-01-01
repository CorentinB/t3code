import { assert, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { createModelSelection } from "@t3tools/shared/model";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";

import { makeFakeVibeHost, VIBE_PLATFORM_LAYER } from "./fakeVibeHost.ts";
import type { VibeHost } from "./stdioHost.ts";
import { makeVibeTextGeneration } from "./textGeneration.ts";

const titleRequest = {
  cwd: "/project",
  message: "The login page is broken",
  modelSelection: createModelSelection(ProviderInstanceId.make("vibe"), "default"),
};

it.effect("writes text in a session that runs no tool and leaves nothing behind", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { host, fake } = yield* makeFakeVibeHost({
      onTurnStart: ({ turnId, fake }) =>
        fake.emitTextTurn(turnId, '```json\n{"title":"Fix the login page"}\n```'),
    });
    let environment: NodeJS.ProcessEnv = {};
    const textGeneration = yield* makeVibeTextGeneration({
      environment: { MISTRAL_API_KEY: "key" },
      openChannel: (options) => {
        environment = options?.environment ?? {};
        return host.openChannel(options);
      },
    } satisfies VibeHost);

    const result = yield* textGeneration.generateThreadTitle(titleRequest);

    assert.deepEqual(result, { title: "Fix the login page" });
    const cwd = environment.VIBE_SESSION_LOGGING__SAVE_DIR!;
    assert.deepEqual(environment, {
      MISTRAL_API_KEY: "key",
      VIBE_SESSION_LOGGING__ENABLED: "false",
      VIBE_SESSION_LOGGING__SAVE_DIR: cwd,
      VIBE_ENABLE_MCP: "false",
      VIBE_ENABLE_CONNECTORS: "false",
    });
    assert.deepEqual(fake.requests[0]?.params, {
      agentConfig: {
        cwd,
        approvalPolicy: "ask",
        disabledTools: ["*"],
        headless: true,
        todoPlan: false,
      },
      sessionOnly: true,
    });
    assert.isFalse(yield* fileSystem.exists(cwd));
  }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
);

it.effect("reports a refused turn and an answer it cannot read", () =>
  Effect.gen(function* () {
    let answer: string | undefined;
    const { host } = yield* makeFakeVibeHost({
      onTurnStart: ({ turnId, fake }) => {
        if (answer) return fake.emitTextTurn(turnId, answer);
        const sessionId = fake.sessionId();
        const error = { message: "Invalid API key" };
        const turn = { id: turnId, sessionId, status: "failed", error };
        fake.emitNotification("turn/completed", { sessionId, turn });
      },
    });
    const textGeneration = yield* makeVibeTextGeneration(host);
    const failure = Effect.flip(textGeneration.generateThreadTitle(titleRequest));

    assert.strictEqual((yield* failure).detail, "Invalid API key");
    answer = "I cannot do that.";
    assert.strictEqual((yield* failure).detail, "Mistral Vibe returned invalid structured output.");
  }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
);

it.effect("stops waiting for an answer once Vibe closes", () =>
  Effect.gen(function* () {
    const started = yield* Deferred.make<void>();
    const { host, fake } = yield* makeFakeVibeHost({
      autoReply: false,
      beforeResponse: (method) =>
        method === "turn/start" ? Deferred.complete(started, Effect.void) : Effect.void,
    });
    const textGeneration = yield* makeVibeTextGeneration(host);
    const failure = yield* textGeneration
      .generateThreadTitle(titleRequest)
      .pipe(Effect.flip, Effect.forkChild);
    yield* Deferred.await(started);
    yield* fake.disconnect("Vibe stopped");

    assert.strictEqual(
      (yield* Fiber.join(failure)).detail,
      "Mistral Vibe text generation failed: Vibe stopped",
    );
  }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
);
