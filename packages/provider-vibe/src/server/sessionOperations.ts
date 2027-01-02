import { mcpServerVariableRecord } from "@t3tools/contracts/agentTools";
import {
  isCompactionCommandMessage,
  parseGoalCommand,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import { imageMimeTypeFromBytes } from "@t3tools/shared/image";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import {
  type McpProviderSessionConfig,
  withCommandsOnFirstUse,
} from "@t3tools/provider-core/server/mcpSession";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  isProviderNativeImageAttachment,
  providerMessageTextWithAttachmentPaths,
} from "@t3tools/provider-core/server/attachmentPrompt";
import {
  asRecord,
  asString,
  extractMessageText,
  vibeCompactionStatus,
  vibeApprovalPolicyForRuntimeMode,
  VibeSessionOpenResult,
  type VibePublicSessionState,
} from "./protocol.ts";
import { buildSnapshotMessages, VIBE_DRIVER_KIND } from "./sessionProjector.ts";
import type { VibeRpcError } from "./stdioHost.ts";

export const decodeSessionOpen = Schema.decodeUnknownEffect(VibeSessionOpenResult);
export type RpcCaller = (
  method: string,
  params: Record<string, unknown>,
  timeoutMs?: number,
) => Effect.Effect<unknown, ProviderAdapter.ProviderAdapterProtocolError>;

export const protocolError = (detail: string, cause?: unknown) =>
  new ProviderAdapter.ProviderAdapterProtocolError({
    driver: VIBE_DRIVER_KIND,
    detail,
    ...(cause === undefined ? {} : { cause }),
  });

/** Wraps only a reply T3 cannot read. A failed call already says what the user can fix. */
export const decodeReply =
  <A, E>(decode: (raw: unknown) => Effect.Effect<A, E>, detail: string) =>
  (raw: unknown) =>
    decode(raw).pipe(Effect.mapError((cause) => protocolError(detail, cause)));

const userProblems = {
  busy: "This Vibe session is open elsewhere. Close it there",
  unresponsive: "Vibe stopped answering. Wait a moment",
  closed: "The Vibe session closed. Wait a moment",
  invalid_config: "Vibe cannot load its settings. Check your Vibe config.toml files",
  reload_failed: "Vibe could not reload its settings. If you edited a config.toml file, check it",
  changed_while_loading: "Your Vibe settings changed while they were loading. Finish your edits",
  unsafe_setting: "Your Vibe settings would skip approvals in this access mode. Check",
  access_mode:
    "Vibe did not apply this access mode. Check your Vibe settings and agent profile, or ask your organization",
  command_approval:
    "Supervised needs Vibe's command hook. Update Mistral Vibe and enable client hooks",
  hook_conflict:
    "Vibe saved this session with different command hooks. Finish or stop the work in its original client",
  signed_out: "Vibe has no valid credentials. Run `vibe` to sign in, or set the API key it needs",
  key_conflict: "Vibe is signed in, but an API key is also set. Remove the key or sign out",
  outdated: "A newer Vibe version saved this conversation. Update Vibe",
  model: "Vibe did not accept this model or thinking level. Check it or choose another one",
  thinking_level: "This Vibe model does not offer the selected thinking level. Choose another one",
  agent_profile:
    "Vibe kept a different model or thinking level. Check your active Vibe agent profile",
};

/** A Vibe problem the user can fix or retry. T3 shows its message in the thread. */
export class VibeUserError extends Schema.TaggedError<VibeUserError>()("VibeUserError", {
  problem: Schema.Literals(Object.keys(userProblems) as Array<keyof typeof userProblems>),
  setting: Schema.optional(Schema.String),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    const setting = this.setting ? ` ${this.setting} in Vibe` : "";
    return `${userProblems[this.problem]}${setting}, then send the message again.`;
  }
}

export const isVibeUserError = Schema.is(VibeUserError);
export const isVibeTimeout = (error: unknown) =>
  isVibeUserError(error) && error.problem === "unresponsive";

export const userError = (
  problem: VibeUserError["problem"],
  rest: { readonly setting?: string | undefined; readonly cause?: unknown } = {},
) => {
  const error = new VibeUserError({ problem, ...rest });
  return protocolError(error.message, error);
};

const modelRefusal =
  /^(?:Unknown model: |This configuration (?:runs|fixes) |The configuration rejected the model choice)/;

/** Names what the user can fix. Vibe's own text stays in the cause. */
export function describeRpcError(
  method: string,
  params: Record<string, unknown>,
  cause: VibeRpcError,
) {
  const data = asRecord(cause.data);
  if (cause.code === "timeout") return userError("unresponsive", { cause });
  if (cause.code === "unauthorized") return userError("signed_out", { cause });
  if (method === "session/resume" && data?.harnessCode === "session_busy")
    return userError("busy", { cause });
  if (
    method === "session/resume" &&
    cause.code === "conflict" &&
    cause.detail.includes("client hooks differ")
  )
    return userError("hook_conflict", { cause });
  if (asString(data?.harnessCode)?.startsWith("store_requires_newer_"))
    return userError("outdated", { cause });
  if (data?.kind === "configuration" || data?.agentSocketOutcome === "config_error")
    return userError(asString(data.env_key) ? "key_conflict" : "invalid_config", { cause });
  if (cause.code === "invalid_params") {
    // When a session opens, only the text tells which choice Vibe refused.
    const policy = params.approvalPolicy ?? asRecord(params.agentConfig)?.approvalPolicy;
    if (policy && cause.detail.includes(`'${policy}'`)) return userError("access_mode", { cause });
    if (method === "config/model/write" || modelRefusal.test(cause.detail))
      return userError("model", { cause });
  }
  return protocolError(`Mistral Vibe RPC '${method}' failed`, cause);
}

export const buildVibeImageBlocks = Effect.fn("VibeOps.buildImageBlocks")(function* (input: {
  readonly attachments: ReadonlyArray<ChatAttachment>;
  readonly providerHost: ProviderHost.ProviderHost["Service"];
  readonly fileSystem: FileSystem.FileSystem;
}) {
  const blocks: Array<Record<string, unknown>> = [];
  for (const attachment of input.attachments) {
    if (!isProviderNativeImageAttachment(attachment)) continue;
    const resolvedPath = input.providerHost.resolveAttachmentPath(attachment);
    const unreadable = (cause?: unknown) =>
      new ProviderAdapter.ProviderAdapterProtocolError({
        driver: VIBE_DRIVER_KIND,
        detail: `Failed to read attachment '${attachment.id}'`,
        reason: "attachment_unreadable",
        cause,
      });
    if (!resolvedPath) return yield* unreadable();
    const bytes = yield* input.fileSystem.readFile(resolvedPath).pipe(Effect.mapError(unreadable));
    blocks.push({
      type: "image",
      attachment: {
        source: { kind: "inline", data: Buffer.from(bytes).toString("base64") },
        alias: attachment.name?.trim() || "image",
        mimeType: imageMimeTypeFromBytes(bytes) ?? attachment.mimeType,
      },
    });
  }
  return blocks;
});

export const buildVibeContentBlocks = Effect.fn("VibeOps.buildContentBlocks")(function* (input: {
  readonly message: ProviderAdapter.ProviderAdapterTurnMessage;
  readonly providerHost: ProviderHost.ProviderHost["Service"];
  readonly fileSystem: FileSystem.FileSystem;
}) {
  const { attachments } = input.message;
  // Names every attachment, so the text is never empty when there is one.
  const text = yield* providerMessageTextWithAttachmentPaths({
    text: input.message.text,
    attachments,
    resolveAttachmentPath: input.providerHost.resolveAttachmentPath,
    resolveExtractedTextPath: input.providerHost.resolveExtractedTextPath,
  });
  return [{ type: "text", text }, ...(yield* buildVibeImageBlocks({ ...input, attachments }))];
});

// What Vibe's MCP client passes on to a command server; it keeps the rest to itself.
// https://github.com/modelcontextprotocol/python-sdk/blob/main/src/mcp/client/stdio.py
const VIBE_MCP_SERVER_VARIABLES =
  /^(?:HOME|LOGNAME|PATH|SHELL|TERM|USER|APPDATA|HOMEDRIVE|HOMEPATH|LOCALAPPDATA|PATHEXT|PROCESSOR_ARCHITECTURE|SYSTEMDRIVE|SYSTEMROOT|TEMP|USERNAME|USERPROFILE)$/i;

/** What `enabledTools` leaves a captain: the skill text behind a "/review", and these tools. */
export const VIBE_CAPTAIN_ENVIRONMENT = {
  VIBE_DISABLED_SKILLS: '["*"]',
  VIBE_ENABLE_SUBAGENTS: "false",
  VIBE_ENABLE_BACKGROUND_PROCESSES: "false",
  VIBE_ENABLE_CONNECTORS: "false",
};

export const buildVibeAgentConfig = Effect.fn("VibeOps.buildAgentConfig")(function* (input: {
  readonly cwd: string;
  readonly environment: NodeJS.ProcessEnv;
  readonly mcpSession: McpProviderSessionConfig | undefined;
  readonly captain: boolean;
  readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
}) {
  const mcpSession = yield* withCommandsOnFirstUse(input.mcpSession, {
    agent: "vibe",
    cwd: input.cwd,
    environment: Object.fromEntries(
      Object.entries(input.environment).filter(([name]) => VIBE_MCP_SERVER_VARIABLES.test(name)),
    ),
  });
  // Give each credential its own endpoint, even for clients that pool by URL.
  const endpoint = mcpSession ? new URL(mcpSession.endpoint) : undefined;
  if (mcpSession && endpoint) endpoint.searchParams.set("t3Session", mcpSession.providerSessionId);
  const mcpServers =
    mcpSession && endpoint
      ? [
          {
            transport: "streamable-http",
            name: "t3-code",
            url: endpoint.href,
            headers: { Authorization: mcpSession.authorizationHeader },
          },
          ...(mcpSession.tools?.servers ?? []).map(({ name, transport }) =>
            transport.type === "stdio"
              ? {
                  name,
                  transport: "stdio",
                  command: transport.command,
                  args: transport.args,
                  env: mcpServerVariableRecord(transport.env),
                }
              : {
                  name,
                  transport: "streamable-http",
                  url: transport.url,
                  headers: mcpServerVariableRecord(transport.headers),
                },
          ),
        ]
      : [];
  const approvalPolicy = vibeApprovalPolicyForRuntimeMode(input.runtimePolicy.runtimeMode);
  const extraRoots = input.runtimePolicy.workspace?.extraRoots ?? [];
  const workspaceFolders = input.runtimePolicy.workspace?.folders.map((f) => f.path) ?? [];
  return {
    cwd: input.cwd,
    // T3 owns when a goal starts. Vibe needs get_goal and update_goal to finish it.
    disabledTools: ["cron", "create_goal", "compact_context"],
    // Vibe names T3's own tools t3_code_*.
    ...(input.captain ? { enabledTools: ["t3_code_*"] } : {}),
    ...(workspaceFolders.length > 0 ? { workspaceRoots: workspaceFolders } : {}),
    ...(extraRoots.length > 0 ? { accessRoots: extraRoots } : {}),
    approvalPolicy,
    ...(mcpServers.length > 0 ? { mcpServers } : {}),
  };
});

const decodeHistoryPage = Schema.decodeUnknownEffect(
  Schema.Struct({
    items: Schema.Array(Schema.Record(Schema.String, Schema.Unknown)),
    nextCursor: Schema.optional(Schema.NullOr(Schema.String)),
  }),
);

export const readVibeHistory = Effect.fn("VibeOps.readHistory")(function* (
  rpc: RpcCaller,
  sessionId: string,
  restart?: { readonly state: VibePublicSessionState; readonly turnId: string },
) {
  const state =
    restart?.state ??
    (yield* rpc("session/read", { sessionId, history: { limit: 500 }, turns: null }).pipe(
      Effect.flatMap(decodeReply(decodeSessionOpen, "Could not read Vibe session history")),
    )).state;
  if (state.session.id !== sessionId) return yield* protocolError("Unexpected Vibe session");
  if (!state.history && !restart) return yield* protocolError("Missing Vibe session history");
  const pages = [state.history ?? []];
  const seen = new Set<string>();
  let cursor = state.historyBeforeCursor;
  // session/read accepts a page size but only history/list advances the cursor.
  while (cursor) {
    if (
      restart &&
      pages.at(-1)?.some((e) => e.turnId === restart.turnId && e.source === "turn_start")
    )
      break;
    if (seen.has(cursor)) return yield* protocolError("Repeated Vibe history cursor");
    seen.add(cursor);
    const page = yield* rpc("session/history/list", {
      sessionId,
      page: { limit: 500, direction: "backward", cursor },
    }).pipe(Effect.flatMap(decodeReply(decodeHistoryPage, "Could not read older Vibe history")));
    pages.push(page.items);
    cursor = page.nextCursor;
  }
  return pages.reverse().flat();
});

const isPrompt = (e: Record<string, unknown>) =>
  e.type === "message" && e.role === "user" && e.source === "turn_start";

const decodeFork = Schema.decodeUnknownEffect(
  Schema.Struct({ ...VibeSessionOpenResult.fields, sourceSessionId: Schema.String }),
);

function forkMessages(history: ReadonlyArray<Record<string, unknown>>) {
  return history.flatMap((entry) => {
    if (entry.type !== "message" || asRecord(entry.outcome)?.type === "discarded") return [];
    const text = extractMessageText(entry);
    return entry.role === "user" || (entry.role === "assistant" && text)
      ? [{ role: entry.role, text }]
      : [];
  });
}

export const forkVibeThread = Effect.fn("VibeOps.forkThread")(function* (
  rpc: RpcCaller,
  sourceSessionId: string,
  cwd: string,
  args: ProviderAdapter.ProviderAdapterForkThreadInput,
) {
  const source = args.sourceProviderThread;
  const boundary = args.providerTurnId
    ? args.sourceProviderTurns?.find(
        (turn) => turn.id === args.providerTurnId && turn.providerThreadId === source.id,
      )?.nativeTurnRef
    : source.nativeConversationHeadRef;
  if (args.sourceBusy || boundary?.strength !== "strong" || !boundary.nativeId)
    return yield* protocolError("Cannot identify a settled Vibe turn to copy");
  const history = yield* readVibeHistory(rpc, sourceSessionId);
  // The cut stops at the next user message, which can be a steer in the same turn.
  const index = history.findLastIndex(
    (e) =>
      e.turnId === boundary.nativeId &&
      e.type === "message" &&
      e.role === "user" &&
      (e.source === "turn_start" || e.source === "turn_steer") &&
      asRecord(e.outcome)?.type !== "discarded",
  );
  const entryId = asString(history[index]?.id);
  // A fork made from a compacted prefix can contain the summary of later turns.
  if (!entryId || history.some((e, i) => i >= index && vibeCompactionStatus(e) === "completed"))
    return yield* protocolError("This Vibe turn needs a copy from T3 history");

  // Vibe 3.2.9 accepts afterTurnId but only applies the boundary when given a user entry.
  const { state, sourceSessionId: confirmed } = yield* rpc("session/fork", {
    sourceSessionId,
    entryId,
    attach: false,
    agentConfig: { cwd },
    historyLimit: 500,
  }).pipe(Effect.flatMap(decodeReply(decodeFork, "Invalid Vibe fork response")));
  const sessionId = state.session.id;
  if (confirmed !== sourceSessionId || !sessionId || sessionId === sourceSessionId)
    return yield* protocolError("Vibe did not confirm the source of the new session");
  return yield* Effect.gen(function* () {
    const end = history.findLastIndex((e) => e.turnId === boundary.nativeId);
    const start = history.findLastIndex((e) => vibeCompactionStatus(e) === "completed") + 1;
    const expected = forkMessages(history.slice(start, end + 1));
    const copied = forkMessages(
      state.historyBeforeCursor ? yield* readVibeHistory(rpc, sessionId) : (state.history ?? []),
    );
    // Imported messages have new IDs. Match the retained exchange, even when two replies are identical.
    const offset = start > 0 ? copied.length - expected.length : 0;
    if (
      !expected.length ||
      copied.length !== offset + expected.length ||
      expected.some(
        (e, i) => copied[i + offset]?.role !== e.role || copied[i + offset]?.text !== e.text,
      )
    )
      return yield* protocolError("Vibe did not confirm the requested fork boundary");
    // Vibe pins the stored source folder even when session/fork received a different cwd.
    if (state.session.cwd && state.session.cwd !== cwd) {
      const moved = yield* rpc("session/relocate", { sessionId, cwd }).pipe(
        Effect.flatMap(decodeReply(decodeSessionOpen, "Could not move the new Vibe session")),
      );
      if (moved.state.session.id !== sessionId || moved.state.session.cwd !== cwd)
        return yield* protocolError("Vibe did not move the new conversation to this folder");
    }
    return sessionId;
  }).pipe(Effect.onError(() => rpc("session/delete", { sessionId }, 5_000).pipe(Effect.ignore)));
});

export const rewindVibeThread = Effect.fn("VibeOps.rewindThread")(function* (
  rpc: RpcCaller,
  sessionId: string,
  args: ProviderAdapter.ProviderAdapterRollbackThreadInput,
) {
  const target = args.target;
  // Injected handoffs are invisible in public history. An in-place cut at the first public
  // message would leave that entire prefix in the model's context.
  if (target.type === "thread_start") return null;
  const history = yield* readVibeHistory(rpc, sessionId);
  const kept = target.providerTurn;
  const keptId = kept.nativeTurnRef?.nativeId;
  if (
    kept.nativeTurnRef === null &&
    kept.providerThreadId === args.providerThread.id &&
    args.providerThreadTurns.some((t) => t.id === kept.id && t.nativeTurnRef === null) &&
    target.message &&
    (isCompactionCommandMessage(target.message) || parseGoalCommand(target.message, "vibe"))
  )
    return null;
  const index = history.findIndex((e) => e.turnId === keptId && isPrompt(e));
  if (
    kept.providerThreadId !== args.providerThread.id ||
    kept.nativeTurnRef?.strength !== "strong" ||
    !asString(kept.nativeTurnRef.nativeId)
  )
    return yield* protocolError("Could not identify the Vibe turn to keep");
  if (index < 0) {
    // Earlier turns may now exist only in the history T3 handed to this session.
    if (
      target.appRunOrdinal <= (args.providerThread.lastRunOrdinal ?? 0) &&
      args.providerThreadTurns.some((t) => t.id === kept.id && t.nativeTurnRef?.nativeId === keptId)
    )
      return null;
    return yield* protocolError("Missing Vibe turn to keep");
  }
  // Never reuse a summary that can describe discarded messages, even if the cut is at the tip.
  if (
    history.some(
      (entry, i) =>
        i > index &&
        (vibeCompactionStatus(entry) === "completed" ||
          (entry.type === "notice" && asRecord(entry.detail)?.kind === "goal")),
    )
  )
    return null;
  const dropIndex = history.findIndex(
    (e, i) =>
      i > index &&
      ((e.type === "message" && (e.role === "user" || e.role === "assistant")) ||
        (e.turnId && (e.type === "reasoning" || e.type === "effect" || e.type === "callback"))) &&
      e.turnId !== keptId,
  );
  // T3 may retry after Vibe rewound successfully but file restoration failed.
  if (dropIndex < 0) return { history };
  const drop = history[dropIndex];
  if (!drop || !isPrompt(drop)) {
    // Vibe's goal continuations have no public user entry to cut at.
    if (
      args.providerThreadTurns.some(
        (t) =>
          t.providerThreadId === args.providerThread.id &&
          t.ordinal > kept.ordinal &&
          t.nativeTurnRef?.nativeId === drop?.turnId,
      )
    )
      return null;
    return yield* protocolError("Missing Vibe turn boundary");
  }
  const entryId = asString(drop.id);
  if (
    !entryId ||
    !asString(drop.turnId) ||
    !args.providerThreadTurns.some(
      (t) =>
        t.providerThreadId === args.providerThread.id &&
        t.nativeTurnRef?.strength === "strong" &&
        t.nativeTurnRef.nativeId === drop.turnId,
    )
  )
    return yield* protocolError("Could not identify the Vibe turn to rewind");
  const { state } = yield* rpc("session/rewind", {
    sessionId,
    entryId,
    inplace: true,
    restoreFiles: false,
    stopBackgroundProcesses: false,
  }).pipe(Effect.flatMap(decodeReply(decodeSessionOpen, "Could not rewind the Vibe session")));
  if (state.session.id !== sessionId || state.history?.some((e) => e.id === entryId))
    return yield* protocolError("Vibe did not confirm the requested rewind");
  return { history: history.slice(0, dropIndex), goal: state.session.goal ?? null };
});

export function vibeThreadSnapshot(input: {
  readonly history: ReadonlyArray<Record<string, unknown>>;
  readonly time: DateTime.Utc;
  readonly current: OrchestrationV2ProviderThread;
  readonly fallbackThreadId: ThreadId;
  readonly instanceId: ProviderInstanceId;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly runtimeRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>;
}): ProviderAdapter.ProviderAdapterThreadSnapshot {
  return {
    providerThread: input.current,
    messages: buildSnapshotMessages(input),
    runtimeRequests: input.runtimeRequests,
    providerPayload: input.history,
  };
}
