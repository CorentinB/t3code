import { describe, it, assert } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { parseVibeSessionUsage, vibeUsageReader } from "./usage.ts";
import { ENABLED_VIBE_SETTINGS, VIBE_PLATFORM_LAYER } from "./fakeVibeHost.ts";

describe("provider-vibe usage", () => {
  it("parses unified session usage and computes uncached/cached input tokens", () => {
    const record = parseVibeSessionUsage({
      sessionDirName: "sess-dir-1",
      listingSummaryRaw: {
        entry: {
          session: {
            id: "sess-1",
            updatedAt: 1_765_000_000_000,
            tokenUsage: {
              inputTokens: 1000,
              cachedInputTokens: 600,
              outputTokens: 250,
            },
          },
          metadata: { active_model: "mistral/test-model" },
        },
      },
    });
    assert.isNotNull(record);
    assert.strictEqual(record?.provider, "vibe");
    assert.strictEqual(record?.rateModel, "test-model");
    assert.strictEqual(record?.totals.uncachedInputTokens, 400);
    assert.strictEqual(record?.totals.cachedInputTokens, 600);
    assert.strictEqual(record?.totals.outputTokens, 250);
    assert.strictEqual(record?.dedupeKey, JSON.stringify(["vibe", "sess-1"]));
  });

  it.effect("counts a shared VIBE_HOME once across instances", () =>
    Effect.scoped(
      Effect.gen(function* () {
        if (vibeUsageReader.kind !== "scan") {
          throw new Error("Expected scan reader");
        }
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tmpHome = yield* fs.makeTempDirectoryScoped({ prefix: "vibe-usage-test-" });
        const sessionDir = path.join(tmpHome, "logs", "session", "unified", "sess-abc");
        yield* fs.makeDirectory(sessionDir, { recursive: true });
        yield* fs.writeFileString(
          path.join(sessionDir, "listing-summary.json"),
          JSON.stringify({
            entry: {
              session: {
                id: "sess-abc",
                updatedAt: 1_770_000_000_000,
                tokenUsage: { inputTokens: 500, cachedInputTokens: 100, outputTokens: 50 },
              },
              metadata: { active_model: "mistral/devstral-2" },
            },
          }),
        );

        const scans = yield* vibeUsageReader.scan({
          instances: ["vibe", "other"].map((id) => ({
            instanceId: ProviderInstanceId.make(id),
            config: ENABLED_VIBE_SETTINGS,
            environment: { VIBE_HOME: tmpHome },
            configured: true,
          })),
          settings: DEFAULT_SERVER_SETTINGS,
          windowStartMs: 0,
          retentionCutoffMs: 1_700_000_000_000,
          awaitRefresh: true,
        });
        assert.strictEqual(scans.length, 1);
        assert.strictEqual(scans[0]?.status, "ok");
        assert.strictEqual(scans[0]?.files?.length, 1);
        assert.strictEqual(scans[0]?.files?.[0]?.records[0]?.sessionId, "sess-abc");
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
});
