import { describe, it, assert } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { makeVibeAuth } from "./auth.ts";
import { checkVibeProviderStatus, makePendingVibeProvider } from "./status.ts";
import { ENABLED_VIBE_SETTINGS, makeFakeVibeHost, VIBE_PLATFORM_LAYER } from "./fakeVibeHost.ts";

describe("checkVibeProviderStatus", () => {
  it.effect("does not claim a saved account works on a connection bound to API keys", () =>
    Effect.gen(function* () {
      const { host } = yield* makeFakeVibeHost({
        cliAuthMechanism: "api_key",
        onRequest: ({ method }) =>
          method === "setup/status"
            ? {
                provider: { name: "mistral" },
                hasApiKey: true,
                activeCredentialSource: "cli_oidc",
                oidcEnabled: true,
              }
            : undefined,
      });
      const snapshot = yield* checkVibeProviderStatus(ENABLED_VIBE_SETTINGS, {
        ...host,
        environment: { VIBE_AUTH_MECHANISM: " API_KEY " },
      });
      assert.equal(snapshot.status, "warning");
      assert.equal(snapshot.auth.status, "unauthenticated");
      assert.isFalse(snapshot.setup.canAuthenticate);
      assert.isFalse(snapshot.auth.canLogout);
    }),
  );
  it.effect(
    "keeps the device code private, cancels with the owner and verifies the saved login",
    () =>
      Effect.gen(function* () {
        let loggedIn = false;
        let finish = false;
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method }) => {
            if (method === "setup/status")
              return {
                provider: { name: "mistral" },
                oidcEnabled: true,
                hasApiKey: loggedIn,
                activeCredentialSource: loggedIn ? "cli_oidc" : null,
              };
            if (method === "setup/oidc-start") return { attemptId: "attempt", flow: "device" };
            if (method === "setup/oidc-poll") {
              if (!finish)
                return {
                  status: "waiting",
                  verificationUri: "https://example.com/device",
                  userCode: "TEST-CODE",
                };
              loggedIn = true;
              return { status: "completed" };
            }
            if (method === "setup/oidc-cancel") return {};
            if (method === "setup/oidc-clear") {
              loggedIn = false;
              return {};
            }
          },
        });
        const check = checkVibeProviderStatus(ENABLED_VIBE_SETTINGS, host);
        assert.deepEqual((yield* check).setup, { canInstall: true, canAuthenticate: true });
        assert.isFalse(fake.requests.some((r) => r.method.startsWith("setup/oidc-")));
        const controller = yield* makeVibeAuth({
          host,
          instanceId: ProviderInstanceId.make("vibe"),
          onChanged: Effect.void,
        });
        const state = (owner: string, phase: string) =>
          controller.subscribe(owner).pipe(
            Stream.filter((s) => s.phase === phase),
            Stream.runHead,
            Effect.map(Option.getOrThrow),
          );
        const started = yield* controller.start("owner");
        assert.deepInclude((yield* state("owner", "waiting")).interaction, {
          type: "deviceCode",
          userCode: "TEST-CODE",
        });
        assert.isNull((yield* state("other", "waiting")).interaction);
        yield* controller.cancel("owner", started.flowId!);
        assert.isTrue(
          fake.requests.some(
            (r) => r.method === "setup/oidc-cancel" && r.params.attemptId === "attempt",
          ),
        );
        yield* controller.start("owner");
        yield* state("owner", "waiting");
        finish = true;
        yield* TestClock.adjust("1 second");
        yield* state("owner", "succeeded");
        assert.equal((yield* check).auth.status, "authenticated");
        yield* controller.logout(Effect.void);
        assert.equal((yield* check).auth.status, "unauthenticated");
      }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect("discovers models, thinking levels, context windows, version, and auth", () =>
    Effect.gen(function* () {
      const { host } = yield* makeFakeVibeHost({
        onRequest: ({ method }) =>
          method === "setup/status"
            ? { provider: { name: "mistral" }, hasApiKey: true, activeCredentialSource: "cli_oidc" }
            : undefined,
        models: [
          {
            name: "test-reasoner",
            alias: "test-model",
            displayName: "test-model",
            thinking: "xhigh",
            thinkingLevels: ["low", "medium", "high", "xhigh"],
            supportsImages: true,
            maxContextLength: 1048576,
          },
          { name: "plain", alias: "plain" },
        ],
      });
      const discoveredWindows = new Map<string, number>();
      const snapshot = yield* checkVibeProviderStatus(ENABLED_VIBE_SETTINGS, host, {
        onCatalogDiscovered: (catalog) =>
          Effect.sync(() => {
            for (const [k, v] of catalog.contextWindows) discoveredWindows.set(k, v);
          }),
      });

      assert.strictEqual(snapshot.status, "ready");
      assert.strictEqual(snapshot.version, "3.2.2");
      assert.strictEqual(snapshot.auth.status, "authenticated");
      assert.strictEqual(snapshot.auth.label, "Mistral account");
      assert.deepStrictEqual(snapshot.supportedRuntimeModes, [
        "approval-required",
        "auto-accept-edits",
        "auto",
        "full-access",
      ]);
      // Before Vibe answers, a resumed thread keeps its access mode, except Auto.
      const pending = yield* makePendingVibeProvider(ENABLED_VIBE_SETTINGS);
      assert.deepStrictEqual(pending.supportedRuntimeModes, [
        "approval-required",
        "auto-accept-edits",
        "full-access",
      ]);
      assert.strictEqual(snapshot.models.length, 2);
      assert.deepEqual(snapshot.models[1]?.capabilities?.optionDescriptors ?? [], []);
      assert.strictEqual(snapshot.models[0]?.slug, "test-model");
      assert.strictEqual(discoveredWindows.get("test-model"), 1048576);
    }),
  );
});
