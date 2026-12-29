import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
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
      tokenUsage: Schema.optional(VibeTokenUsage),
    }),
    metadata: Schema.optional(
      Schema.Struct({
        active_model: Schema.optional(Schema.NullOr(Schema.String)),
      }),
    ),
  }),
});
const decodeListingSummary = Schema.decodeUnknownOption(VibeListingSummary);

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
const decodeSessionMeta = Schema.decodeUnknownOption(VibeSessionMeta);

const GATEWAY_MODEL_PREFIX = /^(?:azure_ai|vertex_ai|openai|anthropic|mistral|litellm)\//iu;

export function vibeRateModel(model: string): string {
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
  readonly listingSummaryRaw: unknown;
  readonly metaRaw?: unknown;
}): UsageRecord | null {
  const listingOpt = decodeListingSummary(input.listingSummaryRaw);
  if (Option.isNone(listingOpt)) return null;
  const listing = listingOpt.value;
  const metaOpt = input.metaRaw !== undefined ? decodeSessionMeta(input.metaRaw) : Option.none();
  const meta = Option.getOrUndefined(metaOpt);

  const usage = listing.entry.session.tokenUsage;
  if (usage === undefined) return null;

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

function readJsonFile(
  fs: FileSystem.FileSystem,
  filePath: string,
): Effect.Effect<unknown | undefined> {
  return fs.readFileString(filePath).pipe(
    Effect.map((text) => {
      try {
        return JSON.parse(text) as unknown;
      } catch {
        return undefined;
      }
    }),
    Effect.orElseSucceed(() => undefined),
  );
}

export const vibeUsageReader: ProviderUsageReader<VibeSettings, FileSystem.FileSystem | Path.Path> =
  {
    kind: "scan",
    provider: "vibe",
    rateModel: vibeRateModel,
    scan: Effect.fn("vibeUsageReader.scan")(function* ({ instances, retentionCutoffMs }) {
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
        unifiedDirs.add(path.join(vibeHome, "logs", "session", "unified"));
      }

      const scans: Array<ProviderUsageScan> = [];
      for (const dir of unifiedDirs) {
        const entries = yield* Effect.result(fs.readDirectory(dir));
        if (Result.isFailure(entries)) {
          const missing = entries.failure.reason._tag === "NotFound";
          scans.push({ dir, status: missing ? "missing" : "failed", files: null });
          continue;
        }

        const files: Array<{ readonly path: string; readonly records: readonly UsageRecord[] }> =
          [];
        for (const entry of entries.success) {
          if (entry.startsWith(".")) continue;
          const sessionDir = path.join(dir, entry);
          const listingPath = path.join(sessionDir, "listing-summary.json");
          const listingRaw = yield* readJsonFile(fs, listingPath);
          if (listingRaw === undefined) continue;
          const metaRaw = yield* readJsonFile(fs, path.join(sessionDir, "meta.json"));
          const record = parseVibeSessionUsage({
            sessionDirName: entry,
            listingSummaryRaw: listingRaw,
            metaRaw,
          });
          if (record === null || record.timestampMs < retentionCutoffMs) continue;
          files.push({ path: listingPath, records: [record] });
        }

        scans.push({ dir, status: "ok", files });
      }

      return scans;
    }),
  };
