import { describe, it, assert } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { ProviderHost } from "@t3tools/provider-core/server/ProviderHost";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import { TestProviderHostSettings } from "@t3tools/provider-testing/TestProviderHost";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { parseVibeSessionUsage, vibeUsageReader } from "./usage.ts";
import {
  ENABLED_VIBE_SETTINGS,
  VIBE_DRIVER,
  VIBE_PLATFORM_LAYER,
  makeFakeVibeHost,
} from "./fakeVibeHost.ts";
import { makeVibeAdapter } from "./adapter.ts";

describe("provider-vibe usage", () => {
  it.effect(
    "keeps live model changes and cached rates separate without duplicating session totals",
    () =>
      Effect.gen(function* () {
        if (vibeUsageReader.kind !== "scan") throw new Error("Expected scan reader");
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const { paths } = yield* ProviderHost;
        const instanceId = ProviderInstanceId.make("vibe");
        const environment = { VIBE_HOME: paths.baseDir };
        const copyHome = path.join(paths.baseDir, "copy");
        const instances = [
          { instanceId: ProviderInstanceId.make("copy"), environment: { VIBE_HOME: copyHome } },
          { instanceId, environment },
        ];
        const settings = {
          ...DEFAULT_SERVER_SETTINGS,
          providerInstances: Object.fromEntries(
            instances.map(({ instanceId, environment }) => [
              instanceId,
              {
                driver: VIBE_DRIVER,
                usageAccess: "allowed" as const,
                environment: [
                  { name: "VIBE_HOME", value: environment.VIBE_HOME, sensitive: false },
                ],
              },
            ]),
          ),
        };
        let n = 0;
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method }) => {
            if (method === "config/model/write")
              return {
                status: "applied",
                runtime: {
                  config: { activeModel: { alias: "other-model", thinking: "high" } },
                  stats: { inputPricePerMillion: 0, outputPricePerMillion: 0 },
                },
              };
            if (method === "config/effective/read")
              return {
                config: {
                  tools: {},
                  models: [
                    {
                      alias: "review",
                      name: "child-model",
                      input_price: 2,
                      output_price: 4,
                      cached_input_price: 0.25,
                    },
                  ],
                },
              };
          },
          onTurnStart: ({ turnId, fake }) => {
            n++;
            const event = {
              sessionId: fake.sessionId(),
              emittedAt: 1_770_000_000_000 + n,
              stats: {
                sessionPromptTokens: n * 100,
                sessionCompletionTokens: n * 10,
                sessionCachedTokens: n * 25,
                lastTurnPromptTokens: 100,
                lastTurnCompletionTokens: 10,
                lastTurnCachedTokens: 25,
                inputPricePerMillion: n,
                cachedInputPricePerMillion: n / 2,
                outputPricePerMillion: 5,
              },
            };
            if (n === 2) {
              // A pending switch changes Vibe's projected rates before the old turn finishes.
              fake.emitNotification("session/statsUpdated", {
                ...event,
                stats: { ...event.stats, sessionPromptTokens: 100, sessionCompletionTokens: 10 },
              });
              fake.emitNotification("runtime/updated", {
                sessionId: fake.sessionId(),
                runtime: {
                  config: { activeModel: { alias: "other-model", thinking: "high" } },
                  stats: { inputPricePerMillion: 0, outputPricePerMillion: 0 },
                },
              });
              event.stats.cachedInputPricePerMillion = 1.5;
              for (const [status, tokens] of [
                ["running", 0],
                ["idle", 40],
                ["idle", 40],
              ] as const) {
                fake.emitNotification("session/childSessionUpdated", {
                  sessionId: fake.sessionId(),
                  childSession: {
                    id: "child",
                    status: { type: status },
                    updatedAt: event.emittedAt,
                    model: { displayName: "review" },
                    tokenUsage: { inputTokens: tokens, cachedInputTokens: 0, outputTokens: 0 },
                  },
                });
              }
            }
            fake.emitNotification("session/statsUpdated", event);
            fake.emitNotification("session/statsUpdated", event);
            fake.emitTextTurn(turnId, "Done");
          },
        });
        const adapter = yield* makeVibeAdapter({ instanceId, host: { ...host, environment } });
        const client = yield* AdapterHarness.open(adapter);
        const thread = yield* client.ensureThread();
        yield* thread.turn("Before consent");
        assert.isFalse(yield* fs.exists(path.join(paths.stateDir, "usage", "vibe")));
        yield* (yield* TestProviderHostSettings).set(settings);
        yield* thread.turn("First model");
        yield* thread.turn("Switch model", {
          modelSelection: { instanceId, model: "other-model" },
        });
        const dir = path.join(paths.baseDir, "logs", "session", "unified", fake.sessionId());
        yield* fs.makeDirectory(dir, { recursive: true });
        yield* fs.writeFileString(
          path.join(dir, "listing-summary.json"),
          JSON.stringify({
            entry: {
              session: {
                id: fake.sessionId(),
                updatedAt: 1_770_000_000_004,
                model: "other-model",
                tokenUsage: { inputTokens: 300, cachedInputTokens: 75, outputTokens: 30 },
              },
            },
          }),
        );
        const child = path.join(path.dirname(dir), "child");
        yield* fs.makeDirectory(child);
        yield* fs.writeFileString(
          path.join(child, "listing-summary.json"),
          JSON.stringify({
            entry: {
              session: {
                id: "child",
                rootSessionId: fake.sessionId(),
                updatedAt: 1_770_000_000_004,
                tokenUsage: { inputTokens: 40, outputTokens: 0, cachedInputTokens: 0 },
              },
            },
          }),
        );
        // A second home can hold a copy of the session total without any live call details.
        const copy = path.join(copyHome, "logs", "session", "unified", fake.sessionId());
        yield* fs.makeDirectory(copy, { recursive: true });
        yield* fs.copyFile(
          path.join(dir, "listing-summary.json"),
          path.join(copy, "listing-summary.json"),
        );
        const scans = yield* vibeUsageReader.scan({
          instances: instances.map((instance) => ({
            ...instance,
            config: ENABLED_VIBE_SETTINGS,
            configured: true,
          })),
          settings,
          stateDir: paths.stateDir,
          windowStartMs: 0,
          retentionCutoffMs: 0,
          awaitRefresh: true,
        });
        const records = scans.flatMap((scan) => scan.files?.flatMap((f) => f.records) ?? []);
        assert.sameDeepMembers(
          records.map((r) => [
            r.model,
            r.totals.uncachedInputTokens,
            r.totals.cachedInputTokens,
            r.totals.outputTokens,
            r.modelPrices?.cacheReadCostPerMillionTokens,
          ]),
          [
            ["test-model", 75, 25, 10, 1],
            ["other-model", 75, 25, 10, undefined],
            ["child-model", 40, 0, 0, 0.25],
            ["unknown", 75, 25, 10, undefined],
          ],
        );
      }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect("only charges new child tokens to the resolved model after a restart", () =>
    Effect.gen(function* () {
      if (vibeUsageReader.kind !== "scan") throw new Error("Expected scan reader");
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const { paths } = yield* ProviderHost;
      const instanceId = ProviderInstanceId.make("vibe");
      const environment = { VIBE_HOME: paths.baseDir };
      const settings = {
        ...DEFAULT_SERVER_SETTINGS,
        providerInstances: {
          vibe: {
            driver: VIBE_DRIVER,
            usageAccess: "allowed" as const,
            environment: [{ name: "VIBE_HOME", value: paths.baseDir, sensitive: false }],
          },
        },
      };
      yield* (yield* TestProviderHostSettings).set(settings);
      const child = (inputTokens: number) => ({
        id: "inherited",
        model: null,
        updatedAt: 1_770_000_000_000 + inputTokens,
        status: { type: "idle" },
        tokenUsage: { inputTokens, outputTokens: 0 },
      });
      const { host } = yield* makeFakeVibeHost({
        onRequest: ({ method, params }) => {
          if (method === "session/resume")
            return {
              state: { session: { id: params.sessionId, model: null }, childSessions: [child(60)] },
            };
          if (method === "runtime/read")
            return {
              runtime: {
                activeApprovalPolicy: { name: "ask" },
                bypassToolPermissions: false,
                config: {
                  activeModel: { alias: "test-model", name: "actual-model", thinking: "high" },
                },
                stats: { inputPricePerMillion: 2, outputPricePerMillion: 4 },
              },
            };
        },
        onTurnStart: ({ turnId, fake }) => {
          fake.emitNotification("session/childSessionUpdated", {
            sessionId: fake.sessionId(),
            childSession: child(100),
          });
          fake.emitTextTurn(turnId, "Done");
        },
      });
      const adapter = yield* makeVibeAdapter({ instanceId, host: { ...host, environment } });
      const saved = yield* Effect.scoped(
        Effect.gen(function* () {
          const client = yield* AdapterHarness.open(adapter);
          return (yield* client.ensureThread()).currentProviderThread();
        }),
      );
      const client = yield* AdapterHarness.open(adapter);
      const resumed = yield* client.session.resumeThread({ providerThread: saved });
      const thread = yield* client.ensureThread({ existingProviderThread: resumed });
      yield* thread.turn("Check the child");
      const dir = path.join(paths.baseDir, "logs", "session", "unified", "inherited");
      yield* fs.makeDirectory(dir, { recursive: true });
      yield* fs.writeFileString(
        path.join(dir, "listing-summary.json"),
        JSON.stringify({
          entry: { session: child(100) },
        }),
      );
      const [scan] = yield* vibeUsageReader.scan({
        instances: [{ instanceId, environment, config: ENABLED_VIBE_SETTINGS, configured: true }],
        settings,
        stateDir: paths.stateDir,
        windowStartMs: 0,
        retentionCutoffMs: 0,
        awaitRefresh: true,
      });
      assert.deepEqual(
        scan?.files?.[0]?.records.map((r) => [
          r.model,
          r.totals.uncachedInputTokens,
          r.modelPrices?.inputCostPerMillionTokens,
        ]),
        [
          ["actual-model", 40, 2],
          ["unknown", 60, undefined],
        ],
      );
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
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
