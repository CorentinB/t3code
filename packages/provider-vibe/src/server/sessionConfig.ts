import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import { knownProviderFailureMessage } from "@t3tools/provider-core/server/failure";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { vibeApprovalPolicyForRuntimeMode, VibeConfigReadResult } from "./protocol.ts";
import { decodeReply, protocolError, userError, type RpcCaller } from "./sessionOperations.ts";

const activeModelConfig = Schema.Struct({
  activeModel: Schema.Struct({
    alias: Schema.String,
    thinking: Schema.String,
    name: Schema.optional(Schema.String),
  }),
});
const decodeRuntime = Schema.decodeUnknownEffect(
  Schema.Struct({
    runtime: Schema.Struct({
      config: activeModelConfig,
      stats: Schema.optional(
        Schema.Struct({
          inputPricePerMillion: Schema.optional(Schema.Number),
          outputPricePerMillion: Schema.optional(Schema.Number),
          cachedInputPricePerMillion: Schema.optional(Schema.NullOr(Schema.Number)),
        }),
      ),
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
 * A rule must start with something literal: a name, or a path's first directory.
 * Vibe matches relative file globs against absolute paths, so "*.md" covers the whole disk.
 */
function isBounded(rule: string, isShell: boolean) {
  // Vibe saves these when the user always allows a path, and compares them literally.
  const [grant, scope] = /^vibe-path(?:-read)?:([a-z_]+):/.exec(rule) ?? [];
  if (scope === "exact") return true;
  // "\ls" skips a shell alias. Only "\\server" starts a Windows path.
  if (isShell) rule = rule.replace(/^\\(?!\\)/, "");
  if (!grant && !/^(?:[A-Za-z]:|[/\\])/.test(rule)) {
    if (!isShell) return !/^[A-Za-z]?[*?[]/.test(rule);
    // Vibe applies wildcards to lines it finds no command in. One such as "declare" can still
    // run any program. A saved shell test also starts with "[...]", but has a "]" after any "*".
    const glob = rule.replace(/\[!?\]?[^\]]*\]/g, "?");
    return !/^(?:\*|[?\s]+\*[^\]]*$)/.test(glob);
  }
  const path = rule.slice(grant?.length ?? 0).replace(/^[A-Za-z]:/, "");
  const segments: string[] = [];
  // Vibe resolves ".." before matching.
  for (const segment of path.split(/[/\\]+/)) {
    if (segment === "..") segments.pop();
    else if (segment && segment !== ".") segments.push(segment);
  }
  return segments[0] !== undefined && (grant !== undefined || !/[*?[]/.test(segments[0]));
}

export function makeVibeSessionConfig(rpc: RpcCaller, cwd: string, instanceId: ProviderInstanceId) {
  // Vibe can add a requested level to the runtime's list. Validate against the
  // channel's original config before passing any thinking override.
  let catalog: VibeConfigReadResult["config"] | undefined;
  let aliases:
    | { sessionId: string; values: Readonly<Record<string, readonly string[]>> }
    | undefined;
  const reloadConfig = Effect.fnUntraced(function* (sessionId: string) {
    // Vibe can spend 30 seconds on its remote connectors before it answers.
    yield* rpc("config/reload", { sessionId }, 60_000).pipe(
      Effect.mapError((cause) =>
        knownProviderFailureMessage(cause) ? cause : userError("reload_failed", { cause }),
      ),
    );
    catalog = undefined;
    aliases = undefined;
  });
  const readCatalog = Effect.fnUntraced(function* (sessionId?: string) {
    const { config } = yield* rpc("config/read", sessionId ? { sessionId } : { cwd }).pipe(
      Effect.flatMap(decodeReply(decodeConfig, "Cannot verify Vibe model settings")),
    );
    return (catalog = config);
  });
  const readEffectiveConfig = Effect.fnUntraced(function* (sessionId: string) {
    const { config } = yield* rpc("config/effective/read", { sessionId }).pipe(
      Effect.flatMap(decodeReply(decodeEffectiveConfig, "Cannot verify Vibe tool settings")),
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

    // Once read from a session, the catalog's active model is the session's, not the default.
    if (!catalog || useDefault) catalog = yield* readCatalog();
    if (useDefault)
      modelAlias =
        catalog.activeModel?.alias || catalog.defaultModelAlias || catalog.models?.[0]?.alias;
    const findModel = (slug?: string) =>
      catalog?.models?.find((m) => m.alias === slug) ??
      (catalog?.activeModel?.alias === slug ? catalog?.activeModel : undefined);
    const followAlias = () => {
      if (aliases?.sessionId !== sessionId) return;
      const requested = modelAlias ?? "";
      const matches = Object.entries(aliases?.values ?? {}).filter(
        ([alias, names]) => names.includes(requested) && findModel(alias),
      );
      if (matches.length === 1) modelAlias = matches[0]![0];
    };
    if (!findModel(modelAlias)) followAlias();
    // Vibe answers without the models it is still downloading. Only a session can wait for them.
    if (!findModel(modelAlias) && modelAlias && sessionId) {
      yield* rpc("session/ready/wait", { sessionId, modelCatalog: true });
      yield* readCatalog(sessionId);
      if (!findModel(modelAlias)) {
        yield* readEffectiveConfig(sessionId);
        followAlias();
      }
    }
    const model = findModel(modelAlias);
    // Catalog aliases are only exposed after session/start.
    if (!model && !sessionId && reasoningEffort)
      return { modelAlias, reasoningEffort: undefined, deferred: true };
    if (reasoningEffort && !model?.thinkingLevels?.includes(reasoningEffort))
      return yield* userError(model ? "thinking_level" : "model");
    return { modelAlias, reasoningEffort };
  });

  const readRuntime = Effect.fnUntraced(function* (sessionId: string, mode: RuntimeMode) {
    const { runtime } = yield* rpc("runtime/read", { sessionId }).pipe(
      Effect.flatMap(decodeReply(decodeRuntime, "Cannot verify Vibe runtime settings")),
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
      const config = yield* readEffectiveConfig(sessionId);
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
              (rule) => typeof rule === "string" && !isBounded(rule.trim(), shellTools.has(name)),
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
    }).pipe(Effect.flatMap(decodeReply(decodeModelWrite, "Cannot confirm Vibe model change")));
    if (result.rejected || result.failures?.length) {
      return yield* userError("model", { cause: result.reason || result.failures?.join("; ") });
    }
    return result.status === "pending" ? undefined : result.runtime.config;
  });

  return { resolveModel, readRuntime, writeModel, reloadConfig };
}
