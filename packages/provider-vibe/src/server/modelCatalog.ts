import { ModelCapabilities } from "@t3tools/contracts/model";
import { ServerProviderModel } from "@t3tools/contracts/server";
import { createModelCapabilities, getProviderOptionDescriptors } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type { VibeChannel } from "./multiplexHost.ts";
import { VibeConfigReadResult, type VibeModelEntry } from "./protocol.ts";

const REASONING_EFFORT_LABELS: Record<string, string> = {
  off: "Off",
  none: "None",
  minimal: "Minimal",
  low: "Low",
  medium: "Medium",
  high: "High",
  xhigh: "Extra High",
  max: "Max",
};

const decodeConfigRead = Schema.decodeUnknownEffect(VibeConfigReadResult);

export interface VibeModelCatalogResult {
  readonly models: ReadonlyArray<ServerProviderModel>;
  readonly contextWindows: ReadonlyMap<string, number>;
}

export function vibeModelCapabilities(
  model?: Pick<VibeModelEntry, "thinking" | "thinkingLevels" | "supportsImages">,
): ModelCapabilities {
  const efforts = model?.thinkingLevels?.filter((level) => level.trim().length > 0) ?? [];
  const preferred = model?.thinking?.trim();
  const defaultValue = efforts.find((tier) => tier === preferred) ?? efforts[0];
  if (!defaultValue) {
    return createModelCapabilities({ optionDescriptors: [] });
  }
  return createModelCapabilities({
    optionDescriptors: [
      {
        id: "reasoningEffort",
        label: "Thinking",
        type: "select",
        currentValue: defaultValue,
        options: efforts.map((id) => ({
          id,
          label: REASONING_EFFORT_LABELS[id] ?? id,
          ...(id === defaultValue ? { isDefault: true } : {}),
        })),
      },
    ],
  });
}

export function resolveVibeReasoningEffort(
  capabilities: ModelCapabilities | null | undefined,
  effort: string | undefined,
): string | undefined {
  if (!capabilities) return undefined;
  const descriptor = getProviderOptionDescriptors({
    caps: capabilities,
    selections: effort ? [{ id: "reasoningEffort", value: effort }] : undefined,
  }).find((entry) => entry.id === "reasoningEffort");
  if (descriptor?.type !== "select") return undefined;
  return descriptor.options.find((option) => option.id === descriptor.currentValue)?.id;
}

export function buildVibeModelCatalog(
  config: VibeConfigReadResult["config"],
): VibeModelCatalogResult {
  const contextWindows = new Map<string, number>();
  const activeAlias = config.activeModel?.alias?.trim() || config.defaultModelAlias?.trim();
  const rawModels: VibeModelEntry[] = [];
  if (config.activeModel) rawModels.push(config.activeModel);
  if (config.models) rawModels.push(...config.models);

  const seen = new Set<string>();
  const models: ServerProviderModel[] = [];

  for (const entry of rawModels) {
    const slug = entry.alias.trim() || entry.name.trim();
    if (!slug || seen.has(slug)) continue;
    seen.add(slug);
    if (typeof entry.maxContextLength === "number" && entry.maxContextLength > 0) {
      contextWindows.set(slug, entry.maxContextLength);
      if (entry.name.trim()) {
        contextWindows.set(entry.name.trim(), entry.maxContextLength);
      }
    }
    const name = entry.displayName?.trim() || slug;
    models.push({
      slug,
      name,
      isCustom: false,
      isDefault: activeAlias !== undefined && slug === activeAlias,
      capabilities: vibeModelCapabilities(entry),
    });
  }

  if (models.length > 0 && !models.some((m) => m.isDefault)) {
    const first = models[0]!;
    models[0] = { ...first, isDefault: true };
  }

  return {
    models,
    contextWindows,
  };
}

export const readVibeModelCatalogFromChannel = Effect.fn("readVibeModelCatalogFromChannel")(
  function* (channel: VibeChannel) {
    const raw = yield* channel.request("config/read", {});
    const decoded = yield* decodeConfigRead(raw);
    return buildVibeModelCatalog(decoded.config);
  },
);
