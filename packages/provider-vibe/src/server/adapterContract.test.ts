import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as AdapterContract from "@t3tools/provider-testing/adapterContract";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import { makeVibeAdapter } from "./adapter.ts";
import {
  VIBE_DRIVER,
  VIBE_PLATFORM_LAYER,
  makeFakeVibeHost,
  type FakeVibeHostOptions,
} from "./fakeVibeHost.ts";

const makeTestVibeAdapter = Effect.fn("VibeContract.makeAdapter")(function* (
  options: FakeVibeHostOptions = {},
) {
  const { host, fake } = yield* makeFakeVibeHost({
    idPrefix: "vibe-contract",
    autoReply: options.onTurnStart === undefined,
    ...options,
  });
  const adapter = yield* makeVibeAdapter({
    instanceId: ProviderInstanceId.make("vibe-contract"),
    host,
  });
  return { adapter, fake };
});

AdapterContract.suite("VibeAdapter", {
  driver: VIBE_DRIVER,
  defaultModel: "test-model",
  layer: VIBE_PLATFORM_LAYER,
  idle: () => makeTestVibeAdapter(),
  basicTurn: () => makeTestVibeAdapter(),
  multiTurn: () => makeTestVibeAdapter(),
  interruptTurn: () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const { adapter } = yield* makeTestVibeAdapter({
        onTurnStart: () => {
          Deferred.doneUnsafe(started, Exit.void);
        },
        onTurnInterrupt: ({ turnId, fake }) => {
          fake.emitNotification("turn/completed", {
            sessionId: fake.sessionId(),
            turn: {
              id: turnId,
              sessionId: fake.sessionId(),
              status: "interrupted",
            },
          });
        },
      });
      return { adapter, awaitTurnStarted: Deferred.await(started) };
    }),
  runtimeRequest: () =>
    Effect.gen(function* () {
      let recordedDecision: unknown;
      let approvalTurnId = "vibe-contract-turn-1";
      const { adapter } = yield* makeTestVibeAdapter({
        onTurnStart: ({ turnId, fake }) => {
          approvalTurnId = turnId;
          fake.sendServerRequest(101, "callback/call", {
            callback: {
              id: "cb-entry-1",
              sessionId: fake.sessionId(),
              turnId,
              type: "callback",
              callbackId: "vibe-cb-1",
              title: "bash",
              detail: {
                kind: "approval",
                effect: { kind: "shell", toolName: "bash", input: { command: "echo hi" } },
                choices: ["approve", "approve_for_session", "deny"],
              },
              state: { status: "open" },
            },
          });
        },
        onCallbackResult: ({ params, fake }) => {
          const result = params.result as { output?: { decision?: { type?: string } } } | undefined;
          recordedDecision = result?.output?.decision?.type;
          fake.emitNotification("history/entryUpdated", {
            sessionId: fake.sessionId(),
            turnId: approvalTurnId,
            entryId: "cb-entry-1",
            patch: [
              {
                op: "replace",
                path: "/state",
                value: { status: "answered", output: result?.output },
              },
            ],
          });
          fake.emitTextTurn(approvalTurnId, "Approved in Vibe");
        },
      });
      return {
        adapter,
        responseFor: () => ({ decision: "accept" as const }),
        assertResponse: () =>
          Effect.sync(() => {
            if (recordedDecision !== "approve") {
              throw new Error(`expected Vibe decision "approve", got ${String(recordedDecision)}`);
            }
          }),
      };
    }),
  turnFailure: () =>
    makeTestVibeAdapter({
      onTurnStart: ({ turnId, fake }) => {
        fake.emitNotification("turn/completed", {
          sessionId: fake.sessionId(),
          turn: {
            id: turnId,
            sessionId: fake.sessionId(),
            status: "failed",
            error: { message: "Vibe upstream failure" },
          },
        });
      },
    }),
  usageLimitFailure: () =>
    makeTestVibeAdapter({
      onTurnStart: ({ turnId, fake }) => {
        fake.emitNotification("turn/completed", {
          sessionId: fake.sessionId(),
          turn: {
            id: turnId,
            sessionId: fake.sessionId(),
            status: "failed",
            error: {
              message: "Payment required",
              code: "model_billing_denied",
              details: { httpStatus: 402 },
            },
          },
        });
      },
    }),
  transportCrashMidTurn: () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const { adapter, fake } = yield* makeTestVibeAdapter({
        onTurnStart: () => {
          Deferred.doneUnsafe(started, Exit.void);
        },
      });
      return {
        adapter,
        awaitTurnStarted: Deferred.await(started),
        triggerCrash: fake.disconnect("vibe-app-server exited unexpectedly (exit code 1)"),
      };
    }),
  hungOpen: {
    unsupported: "Vibe startup timeout is enforced inside VibeHost.openChannel",
  },
  steerTurn: () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const { adapter } = yield* makeTestVibeAdapter({
        onTurnStart: () => {
          Deferred.doneUnsafe(started, Exit.void);
        },
        onTurnSteer: ({ turnId, text, fake }) => {
          fake.emitTextTurn(turnId, `Steered in Vibe: ${text}`);
        },
      });
      return { adapter, awaitTurnStarted: Deferred.await(started) };
    }),
});
