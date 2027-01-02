import { canonicalJsonDigest } from "@t3tools/contracts/canonicalDigest";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { UsageModelPriceOverride } from "@t3tools/contracts/settings";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { totalTokens, type UsageRecord } from "@t3tools/provider-core/server/usage";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import {
  asRecord,
  asString,
  type VibePublicSession,
  type VibeStatsUpdatedParams,
} from "./protocol.ts";
import { resolveVibeHome } from "./settingsFiles.ts";
import type { RpcCaller } from "./sessionOperations.ts";

const count = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));
const Receipt = Schema.Struct({
  through: count,
  timestampMs: count,
  model: Schema.NonEmptyString,
  input: count,
  cached: count,
  output: count,
  modelPrices: Schema.optionalKey(UsageModelPriceOverride),
});
const decode = Schema.decodeUnknownOption(Schema.fromJsonString(Receipt));
const encode = Schema.encodeEffect(Schema.fromJsonString(Receipt));

export const receiptDirectory = (path: Path.Path, stateDir: string, dir: string) =>
  path.join(stateDir, "usage", "vibe", canonicalJsonDigest(dir));
export const receiptName = (sessionId: string) => `${canonicalJsonDigest(sessionId)}.jsonl`;

function rates(input: unknown, output: unknown, cache: unknown) {
  if (typeof input !== "number" || typeof output !== "number" || (!input && !output)) return {};
  return {
    modelPrices: {
      inputCostPerMillionTokens: input,
      outputCostPerMillionTokens: output,
      ...(typeof cache === "number" ? { cacheReadCostPerMillionTokens: cache } : {}),
    },
  };
}

// Vibe reports the active model's rates even for a summary made with another model.
function compactionModel(config: unknown, active: string) {
  const c = asRecord(asRecord(config)?.config);
  if (!c) return { model: "Vibe (unattributed)" };
  const summary = asRecord(c.compaction_model);
  const name = asString(summary?.name);
  if (!summary || !name || name === active) return;
  const models = Array.isArray(c.models)
    ? c.models.map(asRecord)
    : Object.values(asRecord(c.models) ?? {}).map(asRecord);
  const current = models.find((m) => m?.name === active || m?.alias === c.active_model);
  if (current && summary.provider !== current.provider) return;
  return {
    model: name,
    ...rates(summary.input_price, summary.output_price, summary.cached_input_price),
  };
}

export const makeVibeUsageRecorder = Effect.fn("VibeUsage.makeRecorder")(function* (
  instanceId: ProviderInstanceId,
  environment: NodeJS.ProcessEnv,
) {
  const host = yield* ProviderHost.ProviderHost;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const dir = path.join(yield* resolveVibeHome(environment), "logs", "session", "unified");
  const directory = receiptDirectory(path, host.paths.stateDir, dir);
  return () => {
    let through = 0;
    let model: string | undefined;
    let summarizing = false;
    const record = Effect.fnUntraced(
      function* (event: typeof VibeStatsUpdatedParams.Type, rpc: RpcCaller) {
        const { sessionId, stats, emittedAt } = event;
        const {
          sessionPromptTokens,
          sessionCompletionTokens,
          lastTurnPromptTokens: input,
          lastTurnCompletionTokens: output,
          lastTurnCachedTokens: cached,
        } = stats;
        if (sessionPromptTokens == null || sessionCompletionTokens == null) return;
        const next = sessionPromptTokens + sessionCompletionTokens;
        if (next <= through) return;
        const previous = through;
        through = next;
        const compacted = summarizing;
        summarizing = false;
        // Stats repeats the last charge on unrelated updates. Only record a matching increment.
        if (
          input == null ||
          output == null ||
          cached == null ||
          !model ||
          !emittedAt ||
          input + output !== next - previous ||
          cached > input
        )
          return;
        const settings = yield* host.settings.get;
        if (settings.providerInstances[instanceId]?.usageAccess !== "allowed") return;
        const summary = compacted
          ? compactionModel(
              yield* rpc("config/effective/read", { sessionId }, 2_000).pipe(
                Effect.orElseSucceed(() => undefined),
              ),
              model,
            )
          : undefined;
        const receipt = {
          through: next,
          timestampMs: emittedAt,
          input,
          cached,
          output,
          ...(summary ?? {
            model,
            ...rates(
              stats.inputPricePerMillion,
              stats.outputPricePerMillion,
              stats.cachedInputPricePerMillion,
            ),
          }),
        };
        yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
        yield* fs.writeFileString(
          path.join(directory, receiptName(sessionId)),
          (yield* encode(receipt)) + "\n",
          {
            flag: "a",
            mode: 0o600,
          },
        );
      },
      Effect.catch(() => Effect.logWarning("Could not save Vibe model usage")),
    );
    return {
      record,
      open: (session: VibePublicSession) => {
        const usage = session.tokenUsage;
        through = usage ? usage.inputTokens + usage.outputTokens : 0;
        model = undefined;
        summarizing = false;
      },
      select: (name: string) => {
        model = name;
      },
      compaction: (pending: boolean) => {
        summarizing = pending;
      },
    };
  };
});

/** Reconcile with Vibe's authoritative total, including calls from outside T3 or before consent. */
export function splitVibeUsage(
  summary: UsageRecord,
  text: string,
  rateModel: (model: string) => string,
) {
  if (!text) return [summary];
  const remaining = { ...summary.totals };
  const records: UsageRecord[] = [];
  let through = 0;
  const total = totalTokens(remaining);
  for (const line of text.split("\n")) {
    const parsed = decode(line);
    if (Option.isNone(parsed)) continue;
    const call = parsed.value;
    const uncached = call.input - call.cached;
    if (
      call.through > total ||
      call.through - call.input - call.output < through ||
      call.input + call.output === 0 ||
      uncached < 0 ||
      uncached > remaining.uncachedInputTokens ||
      call.cached > remaining.cachedInputTokens ||
      call.output > remaining.outputTokens
    )
      continue;
    through = call.through;
    remaining.uncachedInputTokens -= uncached;
    remaining.cachedInputTokens -= call.cached;
    remaining.outputTokens -= call.output;
    records.push({
      ...summary,
      timestampMs: call.timestampMs,
      model: call.model,
      rateModel: rateModel(call.model),
      totals: {
        ...summary.totals,
        uncachedInputTokens: uncached,
        cachedInputTokens: call.cached,
        outputTokens: call.output,
      },
      ...(call.modelPrices ? { modelPrices: call.modelPrices } : {}),
      dedupeKey: JSON.stringify(["vibe", summary.sessionId, through]),
    });
  }
  if (!records.length) return [summary];
  if (totalTokens(remaining) > 0) {
    const model = "Vibe (unattributed)";
    records.push({ ...summary, model, rateModel: model, totals: remaining });
  }
  return records;
}
