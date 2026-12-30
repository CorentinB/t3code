import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { vibeApprovalPolicyForRuntimeMode, VibeConfigReadResult } from "./protocol.ts";
import {
  isVibeUserError,
  protocolError,
  userError,
  type RpcCaller,
  type VibeUserError,
} from "./sessionOperations.ts";

const activeModelConfig = Schema.Struct({
  activeModel: Schema.Struct({ alias: Schema.String, thinking: Schema.String }),
});
const decodeRuntime = Schema.decodeUnknownEffect(
  Schema.Struct({
    runtime: Schema.Struct({
      config: activeModelConfig,
      activeApprovalPolicy: Schema.Struct({ name: Schema.String }),
      bypassToolPermissions: Schema.Boolean,
      contextWindow: Schema.optional(Schema.Number),
    }),
  }),
);
const decodeConfig = Schema.decodeUnknownEffect(VibeConfigReadResult);
const decodeEffectiveConfig = Schema.decodeUnknownEffect(
  Schema.Struct({
    config: Schema.Struct({
      catalog_model_aliases: Schema.optional(
        Schema.Record(Schema.String, Schema.Array(Schema.String)),
      ),
      tools: Schema.Record(
        Schema.String,
        Schema.Struct({
          permission: Schema.optional(Schema.String),
          allowlist: Schema.optional(Schema.Array(Schema.Unknown)),
          allowlist_extra: Schema.optional(Schema.Array(Schema.Unknown)),
        }),
      ),
    }),
  }),
);
const decodeModelWrite = Schema.decodeUnknownEffect(
  Schema.Struct({
    runtime: Schema.Struct({ config: activeModelConfig }),
    status: Schema.Literals(["applied", "pending"]),
    rejected: Schema.optional(Schema.Boolean),
    failures: Schema.optional(Schema.Array(Schema.String)),
    reason: Schema.optional(Schema.NullOr(Schema.String)),
  }),
);
export type VibeModelConfig = typeof activeModelConfig.Type;

const fileTools = new Set(["read_file", "grep", "write_file", "edit"]);
const shellTools = new Set(["bash", "git_bash", "powershell"]);
const allowedByDefault = new Set([
  "read_file",
  "grep",
  "search",
  "todo",
  "skill",
  "web_search",
  "ask_user_question",
]);

/**
 * A rule must start with something literal: a command, or a path's first directory.
 * Vibe matches relative file globs against absolute paths, so "*.md" covers the whole disk.
 */
function isBounded(rule: string, matchesFiles: boolean) {
  // Vibe saves these when the user always allows a path, and compares them literally.
  const [grant, scope] = /^vibe-path(?:-read)?:([a-z_]+):/.exec(rule) ?? [];
  if (scope === "exact") return true;
  // Vibe saves the shell test "[" as "[ *", which has no closing bracket to match other commands.
  if (!grant && !/^(?:[A-Za-z]:|[/\\])/.test(rule))
    return !(matchesFiles ? /^[A-Za-z]?[*?[]/ : /^(?:[*?]|\[.+\])/).test(rule);
  const path = rule.slice(grant?.length ?? 0).replace(/^[A-Za-z]:/, "");
  const segments: string[] = [];
  // Vibe resolves ".." before matching.
  for (const segment of path.split(/[/\\]+/)) {
    if (segment === "..") segments.pop();
    else if (segment && segment !== ".") segments.push(segment);
  }
  return segments[0] !== undefined && (grant !== undefined || !/[*?[]/.test(segments[0]));
}

/** Keeps a cause that already tells the user what to fix. */
const orUserError =
  (problem: VibeUserError["problem"]) =>
  (cause: ReturnType<typeof protocolError> | Schema.SchemaError) =>
    cause._tag === "ProviderAdapterProtocolError" && isVibeUserError(cause.cause)
      ? cause
      : userError(problem, { cause });

export function makeVibeSessionConfig(rpc: RpcCaller, cwd: string, instanceId: ProviderInstanceId) {
  // Vibe can add a requested level to the runtime's list. Validate against the
  // channel's original config before passing any thinking override.
  let catalog: VibeConfigReadResult["config"] | undefined;
  let catalogSessionId: string | undefined;
  let aliases:
    | { sessionId: string; values: Readonly<Record<string, readonly string[]>> }
    | undefined;
  const reloadConfig = Effect.fnUntraced(function* (sessionId: string) {
    // Vibe can spend 30 seconds on its remote connectors before it answers.
    yield* rpc("config/reload", { sessionId }, 60_000).pipe(
      Effect.mapError(orUserError("reload_failed")),
    );
    catalog = undefined;
    aliases = undefined;
  });
  const readCatalog = Effect.fnUntraced(function* (sessionId?: string) {
    const { config } = yield* rpc("config/read", sessionId ? { sessionId } : { cwd }).pipe(
      Effect.flatMap(decodeConfig),
      Effect.mapError((cause) => protocolError("Cannot verify Vibe model settings", cause)),
    );
    catalogSessionId = sessionId;
    return (catalog = config);
  });
  const readEffectiveConfig = Effect.fnUntraced(function* (sessionId: string) {
    const { config } = yield* rpc("config/effective/read", { sessionId }).pipe(
      Effect.flatMap(decodeEffectiveConfig),
    );
    aliases = { sessionId, values: config.catalog_model_aliases ?? {} };
    return config;
  });
  const resolveModel = Effect.fnUntraced(function* (
    selection: ModelSelection | undefined,
    sessionId?: string,
    currentModel?: string | null,
  ) {
    if (selection && selection.instanceId !== instanceId) {
      return yield* protocolError("Model selection belongs to another Mistral Vibe instance");
    }
    let modelAlias = selection?.model.trim();
    const level = getModelSelectionStringOptionValue(selection, "reasoningEffort")?.trim();
    const reasoningEffort =
      level && /^(off|low|medium|high|xhigh|max)$/i.test(level)
        ? level.toLowerCase()
        : level || undefined;
    const useDefault = selection && (!modelAlias || modelAlias === "default");
    if (!useDefault && !reasoningEffort && (!sessionId || modelAlias === currentModel))
      return { modelAlias, reasoningEffort };

    catalog ??= yield* readCatalog();
    if (useDefault)
      modelAlias =
        catalog.activeModel?.alias || catalog.defaultModelAlias || catalog.models?.[0]?.alias;
    const findModel = (slug?: string) =>
      catalog?.models?.find((m) => m.alias === slug) ??
      (catalog?.activeModel?.alias === slug ? catalog?.activeModel : undefined);
    let model = findModel(modelAlias);
    // Before it opens a session, Vibe can answer without the models it is still downloading.
    if (!model && modelAlias && sessionId && catalogSessionId !== sessionId) {
      yield* readCatalog(sessionId);
      model = findModel(modelAlias);
    }
    if (!model && modelAlias && sessionId) {
      if (aliases?.sessionId !== sessionId)
        yield* readEffectiveConfig(sessionId).pipe(
          Effect.mapError((cause) => protocolError("Cannot verify Vibe model aliases", cause)),
        );
      const requested = modelAlias;
      const matches = Object.entries(aliases?.values ?? {}).filter(([, names]) =>
        names.includes(requested),
      );
      if (matches.length === 1) {
        modelAlias = matches[0]![0];
        model = findModel(modelAlias);
      }
    }
    // Catalog aliases are only exposed after session/start.
    if (!model && !sessionId && reasoningEffort)
      return { modelAlias, reasoningEffort: undefined, deferred: true };
    if (reasoningEffort && !model?.thinkingLevels?.includes(reasoningEffort)) {
      return yield* userError("thinking_level");
    }
    return { modelAlias, reasoningEffort };
  });

  const readRuntime = Effect.fnUntraced(function* (sessionId: string, mode: RuntimeMode) {
    const { runtime } = yield* rpc("runtime/read", { sessionId }).pipe(
      Effect.flatMap(decodeRuntime),
      Effect.mapError((cause) => protocolError("Cannot verify Vibe runtime settings", cause)),
    );
    const expected = vibeApprovalPolicyForRuntimeMode(mode);
    if (
      runtime.activeApprovalPolicy.name !== expected ||
      runtime.bypassToolPermissions !== (mode === "full-access")
    ) {
      return yield* userError("access_mode", {
        cause: `Vibe applied ${runtime.activeApprovalPolicy.name} (bypass: ${runtime.bypassToolPermissions}) for ${mode}`,
      });
    }
    // runtime/read lists tool names only. A tool can bypass the session's ask policy.
    if (mode !== "full-access") {
      const config = yield* readEffectiveConfig(sessionId).pipe(
        Effect.mapError((cause) =>
          protocolError(`Cannot safely use ${mode}. Cannot verify Vibe tool settings.`, cause),
        ),
      );
      // Vibe keys MCP tools by their configured names, including server aliases.
      for (const [name, tool] of Object.entries(config.tools)) {
        // The name comes from the user's file and reaches the thread.
        const label = `tools.${/^[\w.-]{1,100}$/.test(name) ? name : "*"}`;
        const matchesFiles = fileTools.has(name);
        const { permission } = tool;
        const allowed =
          allowedByDefault.has(name) ||
          (mode === "auto-accept-edits" && (name === "write_file" || name === "edit"));
        if (
          permission !== undefined &&
          permission !== "ask" &&
          permission !== "never" &&
          !(allowed && permission === "always")
        )
          return yield* userError("unsafe_setting", { setting: `${label}.permission` });
        // Web fetch rules are literal origins. Vibe applies path grants before "never",
        // the project boundary and its check for sensitive files.
        if (
          name === "web_fetch" ||
          (permission === "never" && !matchesFiles && !shellTools.has(name))
        )
          continue;
        for (const field of ["allowlist", "allowlist_extra"] as const) {
          if (
            tool[field]?.some(
              (rule) => typeof rule === "string" && !isBounded(rule.trim(), matchesFiles),
            )
          )
            return yield* userError("unsafe_setting", { setting: `${label}.${field}` });
        }
      }
    }
    return runtime;
  });

  const writeModel = Effect.fnUntraced(function* (
    sessionId: string,
    modelAlias?: string,
    effort?: string,
  ) {
    const result = yield* rpc("config/model/write", {
      sessionId,
      ...(modelAlias ? { modelAlias } : {}),
      ...(effort ? { reasoningEffort: effort } : {}),
      sessionOnly: true,
    }).pipe(Effect.flatMap(decodeModelWrite), Effect.mapError(orUserError("model")));
    if (result.rejected || result.failures?.length) {
      return yield* userError("model", { cause: result.reason || result.failures?.join("; ") });
    }
    return result.status === "pending" ? undefined : result.runtime.config;
  });

  return { resolveModel, readRuntime, writeModel, reloadConfig };
}
