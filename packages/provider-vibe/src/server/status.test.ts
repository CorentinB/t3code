import { describe, it, assert } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { checkVibeProviderStatus, makePendingVibeProvider } from "./status.ts";
import { ENABLED_VIBE_SETTINGS, makeFakeVibeHost } from "./fakeVibeHost.ts";

describe("checkVibeProviderStatus", () => {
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
