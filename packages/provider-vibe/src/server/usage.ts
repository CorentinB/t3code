import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import {
  parseTimestampMs,
  tokenCount,
  totalTokens,
  type ProviderUsageReader,
  type ProviderUsageScan,
  type UsageRecord,
} from "@t3tools/provider-core/server/usage";
import type { VibeSettings } from "../settings.ts";
import { resolveVibeHome } from "./settingsFiles.ts";
import {
  awaitVibeUsage,
  readVibeReceipts,
  receiptDirectory,
  receiptName,
  splitVibeUsage,
} from "./usageReceipts.ts";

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
      rootSessionId: Schema.optional(Schema.NullOr(Schema.String)),
      model: Schema.optional(Schema.NullOr(Schema.String)),
      createdAt: Schema.optional(Schema.Unknown),
      updatedAt: Schema.optional(Schema.Unknown),
      tokenUsage: Schema.optional(Schema.NullOr(VibeTokenUsage)),
    }),
    metadata: Schema.optional(
      Schema.Struct({
        active_model: Schema.optional(Schema.NullOr(Schema.String)),
        root_session_id: Schema.optional(Schema.NullOr(Schema.String)),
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

type SessionUsageInput = {
  readonly sessionDirName: string;
  readonly listing: typeof VibeListingSummary.Type;
  readonly meta?: typeof VibeSessionMeta.Type | undefined;
};

function sessionIdentifier({ listing, meta, sessionDirName }: SessionUsageInput) {
  return (
    listing.entry.session.id?.trim() ||
    listing.entry.session_id?.trim() ||
    meta?.session_id?.trim() ||
    sessionDirName
  );
}

function sessionModel({ listing, meta }: SessionUsageInput) {
  return (
    meta?.config?.model_name?.trim() ||
    listing.entry.metadata?.active_model?.trim() ||
    meta?.config?.active_model?.trim() ||
    listing.entry.session.model?.trim()
  );
}

export function parseVibeSessionUsage(
  input: SessionUsageInput,
  rootModel?: string,
): UsageRecord | null {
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

  const sessionId = sessionIdentifier(input);
  const rawModel = sessionModel(input) || rootModel || "mistral-vibe";

  return {
    provider: "vibe",
    timestampMs,
    model: rawModel,
    rateModel: vibeRateModel(rawModel),
    sessionId,
    totals,
    reportedCostUsd: null,
    speed: "standard",
    requestSizeUnknown: true,
    dedupeKey: JSON.stringify(["vibe", sessionId]),
  };
}

type SessionFile = {
  readonly path: string;
  readonly summary: UsageRecord;
  readonly receipts: ReturnType<typeof readVibeReceipts>;
};
type VibeScan = Omit<ProviderUsageScan, "files"> & {
  readonly files: readonly SessionFile[] | null;
};
const scansByDir = new Map<
  string,
  {
    readonly startedAt: number;
    readonly coveredSince: number;
    readonly scan: VibeScan;
  }
>();

export const vibeUsageReader: ProviderUsageReader<VibeSettings, FileSystem.FileSystem | Path.Path> =
  {
    kind: "scan",
    provider: "vibe",
    rateModel: vibeRateModel,
    awaitPersisted: awaitVibeUsage,
    scan: Effect.fn("vibeUsageReader.scan")(function* ({
      instances,
      settings,
      windowStartMs,
      retentionCutoffMs,
      stateDir,
      fromMemory,
      maxStaleMs,
    }) {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;

      if (instances.length === 0) {
        return [] satisfies ReadonlyArray<ProviderUsageScan>;
      }

      const unifiedDirs = new Set<string>();
      if (stateDir && !fromMemory) yield* awaitVibeUsage(stateDir);
      for (const instance of instances) {
        // The driver excludes VIBE_* from the host environment before applying overrides.
        const overrides = yield* mergeProviderInstanceEnvironment(
          settings.providerInstances[instance.instanceId]?.environment,
          {},
        );
        const vibeHome = yield* resolveVibeHome({
          ...instance.environment,
          VIBE_HOME: overrides.VIBE_HOME,
        });
        unifiedDirs.add(path.join(vibeHome, "logs", "session", "unified"));
      }

      const startedAt = yield* Clock.currentTimeMillis;
      const since = Math.max(windowStartMs, retentionCutoffMs);
      const scans: VibeScan[] = [];
      for (const dir of unifiedDirs) {
        const key = `${stateDir ?? ""}\0${dir}`;
        const previous = scansByDir.get(key);
        const cached = previous && previous.coveredSince <= since ? previous : undefined;
        const age = cached ? startedAt - cached.startedAt : Infinity;
        if (
          fromMemory ||
          (cached &&
            cached.scan.status !== "partial" &&
            maxStaleMs &&
            age >= 0 &&
            age <= maxStaleMs)
        ) {
          scans.push(cached?.scan ?? { dir, files: [] });
          continue;
        }
        const remember = (scan: VibeScan) => {
          scans.push(scan);
          const current = scansByDir.get(key);
          if (current === previous || !current || current.startedAt <= startedAt)
            scansByDir.set(key, { startedAt, coveredSince: retentionCutoffMs, scan });
        };
        const entries = yield* Effect.result(fs.readDirectory(dir));
        if (Result.isFailure(entries)) {
          if (entries.failure.reason._tag === "NotFound")
            remember({ dir, status: "missing", files: null });
          else {
            if (scansByDir.get(key) === previous) scansByDir.delete(key);
            scans.push({ dir, status: "failed", files: null });
          }
          continue;
        }

        let skipped = 0;
        const receipts = stateDir && receiptDirectory(path, stateDir, dir);
        const available = new Set(
          receipts ? yield* fs.readDirectory(receipts).pipe(Effect.orElseSucceed(() => [])) : [],
        );
        const neededRoots = new Set<string>();
        const summaries = yield* Effect.forEach(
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
              const { session, metadata } = listing.value.entry;
              const rootSessionId = session.rootSessionId ?? metadata?.root_session_id;
              const input = { sessionDirName: entry, listing: listing.value };
              const id = sessionIdentifier(input);
              const updated = resolveTimestampMs(listing.value, undefined);
              const include =
                !!session.tokenUsage && (updated === null || updated >= retentionCutoffMs);
              if (include && rootSessionId && rootSessionId !== id) neededRoots.add(rootSessionId);
              return { input, id, listingPath, rootSessionId, include };
            }),
          { concurrency: 8 },
        );
        // A parent can be older than the retention window or have no tokens of its own.
        const rootModels = new Map<string, string>();
        const sessions = yield* Effect.forEach(
          summaries,
          (summary) =>
            Effect.gen(function* () {
              if (!summary || (!summary.include && !neededRoots.has(summary.id))) return;
              const { id, listingPath, rootSessionId } = summary;
              const meta = yield* fs
                .readFileString(path.join(path.dirname(listingPath), "meta.json"))
                .pipe(
                  Effect.map((text) => Option.getOrUndefined(decodeMetaFile(text))),
                  Effect.orElseSucceed(() => undefined),
                );
              const input = { ...summary.input, meta };
              if (neededRoots.has(id)) {
                const model = sessionModel(input);
                if (model) rootModels.set(id, model);
              }
              if (!summary.include) return;
              const file = receiptName(id);
              const details =
                receipts && available.has(file)
                  ? yield* fs
                      .readFileString(path.join(receipts, file))
                      .pipe(Effect.orElseSucceed(() => ""))
                  : "";
              return { path: listingPath, input, rootSessionId, details };
            }),
          { concurrency: 8 },
        );
        remember({
          dir,
          status: skipped ? "partial" : "ok",
          ...(skipped ? { message: `Could not read ${skipped} Vibe session summaries.` } : {}),
          files: sessions.flatMap((session) => {
            if (!session) return [];
            // Child summaries may omit both meta.json and the inherited model.
            const root = session.rootSessionId;
            const record = parseVibeSessionUsage(
              session.input,
              root ? rootModels.get(root) : undefined,
            );
            if (!record || record.timestampMs < retentionCutoffMs) return [];
            return [
              {
                path: session.path,
                summary: record,
                receipts: session.details ? readVibeReceipts(session.details) : [],
              },
            ];
          }),
        });
      }

      // Copies of a session can have different sets of receipts. Reconcile once, before
      // splitting the total into calls or filtering by date.
      const sessions = new Map<string, SessionFile>();
      for (const scan of scans) {
        for (const file of scan.files ?? []) {
          const { sessionId } = file.summary;
          const previous = sessions.get(sessionId);
          if (!previous) sessions.set(sessionId, file);
          else {
            const latest =
              totalTokens(file.summary.totals) > totalTokens(previous.summary.totals)
                ? file
                : previous;
            sessions.set(sessionId, {
              ...latest,
              receipts: [...previous.receipts, ...file.receipts].sort(
                (a, b) => a.through - b.through,
              ),
            });
          }
        }
      }
      return scans.map((scan): ProviderUsageScan => ({
        ...scan,
        ...(fromMemory ? { refreshing: true } : {}),
        files:
          scan.files?.flatMap(({ path, summary }) => {
            const file = sessions.get(summary.sessionId);
            if (file?.path !== path) return [];
            const records = splitVibeUsage(summary, file.receipts, vibeRateModel).filter(
              (r) => r.timestampMs >= retentionCutoffMs,
            );
            return records.some((record) => record.timestampMs >= since) ? [{ path, records }] : [];
          }) ?? null,
      }));
    }),
  };
