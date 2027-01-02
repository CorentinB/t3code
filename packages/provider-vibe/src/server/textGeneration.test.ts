import { assert, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { createModelSelection } from "@t3tools/shared/model";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";

import {
  type FakeVibeChannelControls,
  makeFakeVibeHost,
  VIBE_PLATFORM_LAYER,
} from "./fakeVibeHost.ts";
import type { VibeHost } from "./stdioHost.ts";
import { makeVibeTextGeneration } from "./textGeneration.ts";

const titleRequest = {
  cwd: "/project",
  message: "The login page is broken",
  modelSelection: createModelSelection(ProviderInstanceId.make("vibe"), "default"),
};
const startedSessions = (fake: FakeVibeChannelControls) =>
  fake.requests.filter(({ method }) => method === "session/start").map(({ params }) => params);

it.effect("writes text in a session that runs no tool and leaves nothing behind", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { host, fake } = yield* makeFakeVibeHost({
      onTurnStart: ({ turnId, fake }) => {
        fake.emitMessage(turnId, '{"title":"A first draft"}');
        fake.emitTextTurn(turnId, '```json\n{"title":"Fix the login page"}\n```');
      },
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
      VIBE_ENABLE_SUBAGENTS: "false",
      VIBE_ENABLE_BACKGROUND_PROCESSES: "false",
      VIBE_DISABLED_SKILLS: '["*"]',
    });
    const started = {
      agentConfig: {
        agent: "default",
        cwd,
        approvalPolicy: "ask",
        disabledTools: ["*"],
        headless: true,
      },
      sessionOnly: true,
    };
    assert.deepEqual(startedSessions(fake), [started]);
    assert.isFalse(yield* fileSystem.exists(cwd));

    yield* textGeneration.generateThreadTitle({
      ...titleRequest,
      modelSelection: createModelSelection(ProviderInstanceId.make("vibe"), "large", [
        { id: "reasoningEffort", value: "high" },
      ]),
    });
    const { model, reasoningEffort } = startedSessions(fake)[1]!;
    assert.deepEqual({ model, reasoningEffort }, { model: "large", reasoningEffort: "high" });
  }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
);

it.effect("reports a refused turn and an answer it cannot read", () =>
  Effect.gen(function* () {
    let answer = '{"title":"A draft"}';
    let outcome: Record<string, unknown> = {};
    const { host } = yield* makeFakeVibeHost({
      onTurnStart: ({ turnId, fake }) => {
        const sessionId = fake.sessionId();
        const turn = { id: turnId, sessionId, status: "completed", ...outcome };
        fake.emitMessage(turnId, answer);
        fake.emitNotification("turn/completed", { sessionId, turn });
      },
    });
    const textGeneration = yield* makeVibeTextGeneration(host);
    const failure = Effect.flip(textGeneration.generateThreadTitle(titleRequest));

    outcome = { status: "failed", error: { message: "Invalid API key" } };
    assert.strictEqual((yield* failure).detail, "Invalid API key");
    outcome = { skipReason: "A hook blocked the message." };
    assert.strictEqual((yield* failure).detail, "A hook blocked the message.");
    outcome = { rejectReason: "A hook rejected the answer." };
    assert.strictEqual((yield* failure).detail, "A hook rejected the answer.");
    outcome = {};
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
