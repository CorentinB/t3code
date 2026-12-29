import { describe, it, assert } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { parseVibeSessionUsage, vibeUsageReader } from "./usage.ts";
import { ENABLED_VIBE_SETTINGS, VIBE_DRIVER, VIBE_PLATFORM_LAYER } from "./fakeVibeHost.ts";

describe("provider-vibe usage", () => {
  it("parses unified session usage and computes uncached/cached input tokens", () => {
    const record = parseVibeSessionUsage({
      sessionDirName: "sess-dir-1",
      listing: {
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

        for (const [id, model, root] of [
          ["child-a", null, "sess-abc"],
          ["child-b", "other", "sess-abc"],
          ["child-c", null, "unused"],
        ] as const) {
          const child = path.join(path.dirname(sessionDir), id);
          yield* fs.makeDirectory(child);
          yield* fs.writeFileString(
            path.join(child, "listing-summary.json"),
            JSON.stringify({
              entry: {
                session: {
                  id,
                  rootSessionId: id === "child-c" ? null : root,
                  updatedAt: 1_770_000_000_000,
                  tokenUsage: { outputTokens: 7 },
                },
                metadata: { active_model: model, root_session_id: root },
              },
            }),
          );
        }
        const empty = path.join(path.dirname(sessionDir), "unused");
        yield* fs.makeDirectory(path.join(path.dirname(sessionDir), "still-starting"));
        yield* fs.writeFileString(path.join(path.dirname(sessionDir), "index"), "");
        yield* fs.makeDirectory(empty);
        yield* fs.writeFileString(
          path.join(empty, "listing-summary.json"),
          JSON.stringify({ entry: { session: { id: "unused", tokenUsage: null } } }),
        );
        yield* fs.writeFileString(
          path.join(empty, "meta.json"),
          JSON.stringify({ config: { model_name: "inherited" } }),
        );
        const input = {
          instances: ["vibe", "other"].map((id) => ({
            instanceId: ProviderInstanceId.make(id),
            config: ENABLED_VIBE_SETTINGS,
            environment: { VIBE_HOME: tmpHome },
            configured: true,
          })),
          settings: {
            ...DEFAULT_SERVER_SETTINGS,
            providerInstances: Object.fromEntries(
              ["vibe", "other"].map((id) => [
                id,
                {
                  driver: VIBE_DRIVER,
                  environment: [{ name: "VIBE_HOME", value: tmpHome, sensitive: false }],
                },
              ]),
            ),
          },
          windowStartMs: 0,
          retentionCutoffMs: 1_700_000_000_000,
          awaitRefresh: true,
        };
        const scans = yield* vibeUsageReader.scan(input);
        assert.strictEqual(scans.length, 1);
        assert.strictEqual(scans[0]?.status, "ok");
        assert.sameDeepMembers(
          scans[0]?.files?.flatMap((f) => f.records.map((r) => [r.sessionId, r.model])) ?? [],
          [
            ["sess-abc", "mistral/devstral-2"],
            ["child-a", "mistral/devstral-2"],
            ["child-b", "other"],
            ["child-c", "inherited"],
          ],
        );
        const other = path.join(path.dirname(sessionDir), "partial");
        yield* fs.makeDirectory(other);
        yield* fs.writeFileString(path.join(other, "listing-summary.json"), "{");
        const cached = yield* vibeUsageReader.scan({ ...input, fromMemory: true });
        assert.isTrue(cached[0]?.refreshing);
        assert.equal(cached[0]?.status, "ok");
        assert.deepEqual(cached[0]?.files, scans[0]?.files);
        const partial = yield* vibeUsageReader.scan(input);
        assert.strictEqual(partial[0]?.status, "partial");
        assert.strictEqual(partial[0]?.files?.length, 4);
        const refreshing = yield* vibeUsageReader.scan({ ...input, fromMemory: true });
        assert.deepEqual(refreshing[0]?.files, partial[0]?.files);
        const later = yield* vibeUsageReader.scan({
          ...input,
          windowStartMs: 1_770_000_000_001,
        });
        assert.deepEqual(later[0]?.files, []);
        const wider = yield* vibeUsageReader.scan({ ...input, fromMemory: true });
        assert.deepEqual(wider[0]?.files, scans[0]?.files);
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
});
