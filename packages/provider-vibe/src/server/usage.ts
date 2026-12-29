import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import {
  parseTimestampMs,
  tokenCount,
  totalTokens,
  type ProviderUsageReader,
  type ProviderUsageScan,
  type UsageRecord,
} from "@t3tools/provider-core/server/usage";
import * as HostProcess from "@t3tools/shared/HostProcess";
import type { VibeSettings } from "../settings.ts";

const VibeTokenUsage = Schema.Struct({
  inputTokens: Schema.optional(Schema.Unknown),
  outputTokens: Schema.optional(Schema.Unknown),
  cachedInputTokens: Schema.optional(Schema.Unknown),
});

const VibeListingSummary = Schema.Struct({
  entry: Schema.Struct({
    session_id: Schema.optional(Schema.String),
    session: Schema.Struct({
      id: Schema.optional(Schema.String),
      createdAt: Schema.optional(Schema.Unknown),
      updatedAt: Schema.optional(Schema.Unknown),
      tokenUsage: Schema.optional(Schema.NullOr(VibeTokenUsage)),
    }),
    metadata: Schema.optional(
      Schema.Struct({
        active_model: Schema.optional(Schema.NullOr(Schema.String)),
      }),
    ),
  }),
});
const decodeListingSummary = Schema.decodeUnknownOption(Schema.fromJsonString(VibeListingSummary));

const VibeSessionMeta = Schema.Struct({
  session_id: Schema.optional(Schema.String),
  start_time: Schema.optional(Schema.NullOr(Schema.String)),
  end_time: Schema.optional(Schema.NullOr(Schema.String)),
  config: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        active_model: Schema.optional(Schema.NullOr(Schema.String)),
        model_name: Schema.optional(Schema.NullOr(Schema.String)),
      }),
    ),
  ),
});

const decodeMetaFile = Schema.decodeUnknownOption(Schema.fromJsonString(VibeSessionMeta));

const GATEWAY_MODEL_PREFIX = /^(?:azure_ai|vertex_ai|openai|anthropic|mistral|litellm)\//iu;

function vibeRateModel(model: string): string {
  return model.trim().replace(GATEWAY_MODEL_PREFIX, "");
}

function resolveTimestampMs(
  listing: typeof VibeListingSummary.Type,
  meta: typeof VibeSessionMeta.Type | undefined,
): number | null {
  // Vibe publishes one cumulative total per session, including calls from earlier days.
  const updatedAt = listing.entry.session.updatedAt;
  if (typeof updatedAt === "number" && Number.isFinite(updatedAt) && updatedAt > 0) {
    return Math.trunc(updatedAt);
  }
  const createdAt = listing.entry.session.createdAt;
  if (typeof createdAt === "number" && Number.isFinite(createdAt) && createdAt > 0) {
    return Math.trunc(createdAt);
  }
  return parseTimestampMs(meta?.end_time) ?? parseTimestampMs(meta?.start_time);
}

export function parseVibeSessionUsage(input: {
  readonly sessionDirName: string;
  readonly listing: typeof VibeListingSummary.Type;
  readonly meta?: typeof VibeSessionMeta.Type | undefined;
}): UsageRecord | null {
  const { listing, meta } = input;

  const usage = listing.entry.session.tokenUsage;
  if (!usage) return null;

  const inputTokens = tokenCount(usage.inputTokens);
  const cachedInputTokens = Math.min(inputTokens, tokenCount(usage.cachedInputTokens));
  const uncachedInputTokens = inputTokens - cachedInputTokens;
  const outputTokens = tokenCount(usage.outputTokens);
  const totals = {
    uncachedInputTokens,
    cachedInputTokens,
    cacheCreationTokens: 0,
    outputTokens,
    reasoningTokens: 0,
  };
  if (totalTokens(totals) === 0) return null;

  const timestampMs = resolveTimestampMs(listing, meta);
  if (timestampMs === null) return null;

  const sessionId =
    listing.entry.session.id?.trim() ||
    listing.entry.session_id?.trim() ||
    meta?.session_id?.trim() ||
    input.sessionDirName;

  const rawModel =
    meta?.config?.model_name?.trim() ||
    listing.entry.metadata?.active_model?.trim() ||
    meta?.config?.active_model?.trim() ||
    "mistral-vibe";

  return {
    provider: "vibe",
    timestampMs,
    model: rawModel,
    rateModel: vibeRateModel(rawModel),
    sessionId,
    totals,
    reportedCostUsd: null,
    speed: "standard",
    dedupeKey: JSON.stringify(["vibe", sessionId]),
  };
}

let lastScan:
  | {
      readonly startedAt: number;
      readonly coveredSince: number;
      readonly scans: readonly ProviderUsageScan[];
    }
  | undefined;

export const vibeUsageReader: ProviderUsageReader<VibeSettings, FileSystem.FileSystem | Path.Path> =
  {
    kind: "scan",
    provider: "vibe",
    rateModel: vibeRateModel,
    scan: Effect.fn("vibeUsageReader.scan")(function* ({
      instances,
      retentionCutoffMs,
      fromMemory,
      maxStaleMs,
    }) {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* HostProcess.HomeDirectory;

      if (instances.length === 0) {
        return [] satisfies ReadonlyArray<ProviderUsageScan>;
      }

      const unifiedDirs = new Set<string>();
      for (const instance of instances) {
        const vibeHomeRaw = instance.environment.VIBE_HOME?.trim();
        const userHome = instance.environment.HOME ?? instance.environment.USERPROFILE ?? home;
        const vibeHome = vibeHomeRaw
          ? expandHomePath(vibeHomeRaw, userHome)
          : path.join(userHome, ".vibe");
        unifiedDirs.add(path.resolve(vibeHome, "logs", "session", "unified"));
      }

      const startedAt = yield* Clock.currentTimeMillis;
      const cached =
        lastScan &&
        lastScan.coveredSince <= retentionCutoffMs &&
        lastScan.scans.length === unifiedDirs.size &&
        lastScan.scans.every((scan) => unifiedDirs.has(scan.dir))
          ? lastScan
          : undefined;
      if (fromMemory) {
        return (cached?.scans ?? Array.from(unifiedDirs, (dir) => ({ dir, files: [] }))).map(
          (scan) => ({ ...scan, refreshing: true as const }),
        );
      }
      if (cached && maxStaleMs && maxStaleMs > 0 && startedAt - cached.startedAt <= maxStaleMs)
        return cached.scans;

      const scans: Array<ProviderUsageScan> = [];
      for (const dir of unifiedDirs) {
        const entries = yield* Effect.result(fs.readDirectory(dir));
        if (Result.isFailure(entries)) {
          const missing = entries.failure.reason._tag === "NotFound";
          scans.push({ dir, status: missing ? "missing" : "failed", files: null });
          continue;
        }

        let skipped = 0;
        const files = yield* Effect.forEach(
          entries.success,
          (entry) =>
            Effect.gen(function* () {
              if (entry.startsWith(".")) return;
              const sessionDir = path.join(dir, entry);
              const listingPath = path.join(sessionDir, "listing-summary.json");
              const raw = yield* Effect.result(fs.readFileString(listingPath));
              if (Result.isFailure(raw)) {
                const { reason } = raw.failure;
                if (
                  reason._tag !== "NotFound" &&
                  !(Predicate.hasProperty(reason.cause, "code") && reason.cause.code === "ENOTDIR")
                )
                  skipped++;
                return;
              }
              const listing = decodeListingSummary(raw.success);
              if (Option.isNone(listing)) {
                skipped++;
                return;
              }
              if (!listing.value.entry.session.tokenUsage) return;
              const updated = resolveTimestampMs(listing.value, undefined);
              if (updated !== null && updated < retentionCutoffMs) return;
              const meta = yield* fs.readFileString(path.join(sessionDir, "meta.json")).pipe(
                Effect.map((text) => Option.getOrUndefined(decodeMetaFile(text))),
                Effect.orElseSucceed(() => undefined),
              );
              const record = parseVibeSessionUsage({
                sessionDirName: entry,
                listing: listing.value,
                meta,
              });
              if (record && record.timestampMs >= retentionCutoffMs)
                return { path: listingPath, records: [record] };
            }),
          { concurrency: 8 },
        );
        scans.push({
          dir,
          status: skipped ? "partial" : "ok",
          ...(skipped ? { message: `Could not read ${skipped} Vibe session summaries.` } : {}),
          files: files.filter((file) => file !== undefined),
        });
      }

      if (!lastScan || lastScan.startedAt <= startedAt) {
        lastScan = scans.every((scan) => scan.status === "ok" || scan.status === "missing")
          ? { startedAt, coveredSince: retentionCutoffMs, scans }
          : undefined;
      }
      return scans;
    }),
  };
