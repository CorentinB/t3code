import { canonicalJsonDigest } from "@t3tools/contracts/canonicalDigest";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { UsageModelPriceOverride } from "@t3tools/contracts/settings";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { totalTokens, type UsageRecord } from "@t3tools/provider-core/server/usage";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Semaphore from "effect/Semaphore";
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
import type { VibeRuntimeModel } from "./sessionConfig.ts";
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

type Model = { name: string; alias: string; modelPrices?: UsageModelPriceOverride | null };
type Stats = (typeof VibeStatsUpdatedParams.Type)["stats"];

function prices(stats: Stats) {
  // Two zeroes mean Vibe has no rate for this model. Never borrow a pending model's price.
  if (stats.inputPricePerMillion === 0 && stats.outputPricePerMillion === 0)
    return { modelPrices: null };
  return rates(
    stats.inputPricePerMillion,
    stats.outputPricePerMillion,
    stats.cachedInputPricePerMillion,
  );
}

const pending = new Map<string, Set<Fiber.Fiber<void>>>();
export const awaitVibeUsage = (stateDir: string) =>
  Effect.suspend(() => Fiber.awaitAll([...(pending.get(stateDir) ?? [])]).pipe(Effect.asVoid));

// The active agent's stats carry its own rates even when a different model wrote the summary.
function configuredModel(config: unknown, active: Model, child?: string) {
  const c = asRecord(asRecord(config)?.config);
  if (!c) return { model: child ?? "unknown" };
  const models = Array.isArray(c.models)
    ? c.models.map(asRecord)
    : Object.entries(asRecord(c.models) ?? {}).map(
        ([alias, raw]) => ({ alias, ...asRecord(raw) }) as Record<string, unknown>,
      );
  const current = models.find((m) => m?.alias === active.alias);
  const target = child
    ? (models.find((m) => m?.alias === child) ??
      models.find((m) => m?.display_name === child || m?.name === child))
    : asRecord(c.compaction_model);
  const name = asString(target?.name);
  if (!target || !name) return child ? { model: child } : undefined;
  if (!child && current && target.provider !== current.provider) return;
  return {
    model: name,
    ...rates(target.input_price, target.output_price, target.cached_input_price),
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
  const { stateDir } = host.paths;
  const directory = receiptDirectory(path, stateDir, dir);
  const lock = yield* Semaphore.make(1);
  const allowed = host.settings.get.pipe(
    Effect.map((settings) => settings.providerInstances[instanceId]?.usageAccess === "allowed"),
    Effect.orElseSucceed(() => false),
  );
  let ready = false;
  return () => {
    let through = 0;
    let selected: Model | undefined;
    let bound: Model | undefined;
    let summarizing = false;
    let rootId = "";
    const children = new Map<
      string,
      { input: number; cached: number; output: number; model: Model | undefined }
    >();

    const save = Effect.fnUntraced(function* (
      sessionId: string,
      call: Omit<typeof Receipt.Type, "model" | "modelPrices">,
      model: Model,
      rpc: RpcCaller,
      lookup?: "compaction" | "child",
    ) {
      // Granting access after a call must not authorize it retroactively.
      if (!(yield* allowed)) return;
      const session = rootId;
      const write = Effect.gen(function* () {
        const configured = lookup
          ? configuredModel(
              yield* rpc("config/effective/read", { sessionId: session }, 2_000).pipe(
                Effect.orElseSucceed(() => undefined),
              ),
              model,
              lookup === "child" ? model.name : undefined,
            )
          : undefined;
        const receipt = {
          ...call,
          ...(configured ?? {
            model: model.name,
            ...(model.modelPrices ? { modelPrices: model.modelPrices } : {}),
          }),
        };
        if (!(yield* allowed)) return;
        if (!ready) {
          yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
          ready = true;
        }
        yield* fs.writeFileString(
          path.join(directory, receiptName(sessionId)),
          (yield* encode(receipt)) + "\n",
          {
            flag: "a",
            mode: 0o600,
          },
        );
      }).pipe(
        lock.withPermit,
        Effect.catch(() => Effect.logWarning("Could not save Vibe model usage")),
      );
      // Keep config reads and disk writes off the notification path. Usage reads drain them.
      const writes = pending.get(stateDir) ?? new Set<Fiber.Fiber<void>>();
      pending.set(stateDir, writes);
      const fiber = yield* Effect.forkDetach(write);
      writes.add(fiber);
      fiber.addObserver(() => {
        writes.delete(fiber);
        if (!writes.size && pending.get(stateDir) === writes) pending.delete(stateDir);
      });
    });

    const record = Effect.fnUntraced(function* (
      event: typeof VibeStatsUpdatedParams.Type,
      rpc: RpcCaller,
    ) {
      const { sessionId, stats, emittedAt } = event;
      const {
        sessionPromptTokens,
        sessionCompletionTokens,
        lastTurnPromptTokens: input,
        lastTurnCompletionTokens: output,
        lastTurnCachedTokens: cached,
      } = stats;
      const model = bound ?? selected;
      if (model && model.modelPrices === undefined) Object.assign(model, prices(stats));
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
        input + output !== next - previous
      )
        return;
      yield* save(
        sessionId,
        { through: next, timestampMs: emittedAt, input, cached: Math.min(cached, input), output },
        model,
        rpc,
        compacted ? "compaction" : undefined,
      );
    });

    const child = Effect.fnUntraced(function* (raw: unknown, rpc: RpcCaller, initial = false) {
      const item = asRecord(raw);
      const id = asString(item?.id);
      const usage = asRecord(item?.tokenUsage);
      const timestampMs = item?.updatedAt;
      if (!id || !usage || typeof timestampMs !== "number") return;
      const { inputTokens: input, outputTokens: output, cachedInputTokens = 0 } = usage;
      if (
        typeof input !== "number" ||
        typeof output !== "number" ||
        typeof cachedInputTokens !== "number"
      )
        return;
      const cached = Math.min(input, cachedInputTokens);
      const previous = children.get(id);
      const name = asString(asRecord(item?.model)?.displayName);
      if (previous && input + output <= previous.input + previous.output) return;
      const model = previous?.model ?? (name ? { name, alias: name } : (bound ?? selected));
      children.set(id, { input, cached, output, model });
      if (initial || input + output === 0 || !model) return;
      yield* save(
        id,
        {
          through: input + output,
          timestampMs,
          input: input - (previous?.input ?? 0),
          cached: cached - (previous?.cached ?? 0),
          output: output - (previous?.output ?? 0),
        },
        model,
        rpc,
        name ? "child" : undefined,
      );
    });
    return {
      record,
      child,
      open: (session: VibePublicSession) => {
        rootId = session.id;
        const usage = session.tokenUsage;
        through = usage ? usage.inputTokens + usage.outputTokens : 0;
        // A resumed session exposes only an optional alias. Save each child's baseline now
        // and bind inherited calls to the resolved model when its runtime arrives.
        selected = undefined;
        bound = undefined;
        summarizing = false;
        children.clear();
      },
      select: ({ config: { activeModel }, stats }: VibeRuntimeModel) => {
        const { alias, name } = activeModel;
        const first = !selected;
        selected = { name: name ?? alias, alias, ...(stats ? prices(stats) : {}) };
        if (first) for (const child of children.values()) child.model ??= selected;
      },
      start: () => {
        // Vibe can reprice its projected runtime immediately while a model change is pending.
        bound = selected && { ...selected };
        summarizing = false;
      },
      end: () => {
        bound = undefined;
        summarizing = false;
      },
      compaction: (pending: boolean) => {
        summarizing = pending;
      },
    };
  };
});

export function readVibeReceipts(text: string) {
  const receipts: Array<typeof Receipt.Type> = [];
  for (const line of text.split("\n")) {
    const parsed = decode(line);
    if (Option.isSome(parsed)) receipts.push(parsed.value);
  }
  return receipts;
}

/** Reconcile with Vibe's authoritative total, including calls from outside T3 or before consent. */
export function splitVibeUsage(
  summary: UsageRecord,
  receipts: ReadonlyArray<typeof Receipt.Type>,
  rateModel: (model: string) => string,
) {
  if (!receipts.length) return [summary];
  const remaining = { ...summary.totals };
  const records: UsageRecord[] = [];
  let through = 0;
  const total = totalTokens(remaining);
  for (const call of receipts) {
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
    const model = "unknown";
    records.push({ ...summary, model, rateModel: "<synthetic>", totals: remaining });
  }
  return records;
}
