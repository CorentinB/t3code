import type { OrchestrationV2UserInputQuestion } from "@t3tools/contracts/orchestrationV2";
import type {
  ProviderApprovalDecision,
  ProviderApprovalOption,
  ProviderRequestKind,
  ProviderUserInputAnswers,
  RuntimeMode,
} from "@t3tools/contracts/providerPolicy";
import * as Schema from "effect/Schema";

const JsonObject = Schema.Record(Schema.String, Schema.Unknown);

export const VibeInitializeResult = Schema.Struct({
  cliAuthMechanism: Schema.optional(Schema.NullOr(Schema.String)),
  registeredClientHooks: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
  serverInfo: Schema.optional(
    Schema.Struct({
      name: Schema.String,
      version: Schema.String,
    }),
  ),
});
export type VibeInitializeResult = typeof VibeInitializeResult.Type;

export const commandHook = {
  id: "t3.command",
  type: "pre_tool",
  match: "re:^(file_system\\.bash|bash|git_bash|powershell|process[._](start|write))$",
  onError: "block",
  timeoutSeconds: 300,
};

export const VIBE_COMMAND_DENIED = "User declined the command";

export const VibeModelEntry = Schema.Struct({
  name: Schema.String,
  alias: Schema.String,
  thinking: Schema.optional(Schema.NullOr(Schema.String)),
  supportsImages: Schema.optional(Schema.Boolean),
  displayName: Schema.optional(Schema.NullOr(Schema.String)),
  maxContextLength: Schema.optional(Schema.NullOr(Schema.Number)),
  thinkingLevels: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
});
export type VibeModelEntry = typeof VibeModelEntry.Type;

export const VibeConfigReadResult = Schema.Struct({
  config: Schema.Struct({
    activeModel: Schema.optional(Schema.NullOr(VibeModelEntry)),
    models: Schema.optional(Schema.Array(VibeModelEntry)),
    defaultModelAlias: Schema.optional(Schema.NullOr(Schema.String)),
  }),
});
export type VibeConfigReadResult = typeof VibeConfigReadResult.Type;

export const VibeSetupStatusResult = Schema.Struct({
  provider: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        name: Schema.String,
      }),
    ),
  ),
  hasApiKey: Schema.optional(Schema.Boolean),
  oidcEnabled: Schema.optional(Schema.Boolean),
  activeCredentialSource: Schema.optional(Schema.NullOr(Schema.String)),
});
export type VibeSetupStatusResult = typeof VibeSetupStatusResult.Type;

export const VibeJsonPatchOperation = Schema.Struct({
  op: Schema.Literals(["add", "append", "replace", "remove", "test"]),
  path: Schema.String,
  value: Schema.optional(Schema.Unknown),
});
export type VibeJsonPatchOperation = typeof VibeJsonPatchOperation.Type;

export const VibePublicError = Schema.Struct({
  message: Schema.String,
  code: Schema.optional(Schema.NullOr(Schema.String)),
  details: Schema.optional(Schema.Unknown),
});
export type VibePublicError = typeof VibePublicError.Type;

export const VibePublicTurn = Schema.Struct({
  finalAnswer: Schema.optional(Schema.NullOr(Schema.String)),
  id: Schema.String,
  sessionId: Schema.String,
  status: Schema.Literals(["in_progress", "completed", "failed", "interrupted"]),
  error: Schema.optional(Schema.NullOr(VibePublicError)),
  skipReason: Schema.optional(Schema.NullOr(Schema.String)),
  rejectReason: Schema.optional(Schema.NullOr(Schema.String)),
  stopReason: Schema.optional(Schema.NullOr(Schema.String)),
});
export type VibePublicTurn = typeof VibePublicTurn.Type;

export const VibePublicSession = Schema.Struct({
  model: Schema.optional(Schema.NullOr(Schema.String)),
  cwd: Schema.optional(Schema.NullOr(Schema.String)),
  tokenUsage: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        inputTokens: Schema.Number,
        outputTokens: Schema.Number,
        cachedInputTokens: Schema.optional(Schema.Number),
      }),
    ),
  ),
  goal: Schema.optional(Schema.NullOr(JsonObject)),
  rootSessionId: Schema.optional(Schema.NullOr(Schema.String)),
  status: Schema.optional(
    Schema.Struct({
      type: Schema.String,
      activeTurnId: Schema.optional(Schema.NullOr(Schema.String)),
    }),
  ),
  id: Schema.String,
});
export type VibePublicSession = typeof VibePublicSession.Type;

export const VibePublicSessionState = Schema.Struct({
  eventId: Schema.optional(Schema.Number),
  session: VibePublicSession,
  history: Schema.optional(Schema.NullOr(Schema.Array(JsonObject))),
  historyBeforeCursor: Schema.optional(Schema.NullOr(Schema.String)),
  turns: Schema.optional(Schema.NullOr(Schema.Array(VibePublicTurn))),
  childSessions: Schema.optional(Schema.Array(JsonObject)),
  backgroundProcesses: Schema.optional(Schema.Array(JsonObject)),
});
export type VibePublicSessionState = typeof VibePublicSessionState.Type;

export const VibeSessionOpenResult = Schema.Struct({
  state: VibePublicSessionState,
});
export type VibeSessionOpenResult = typeof VibeSessionOpenResult.Type;

export const VibeTurnStartResult = Schema.Struct({
  turn: VibePublicTurn,
});
export type VibeTurnStartResult = typeof VibeTurnStartResult.Type;

export const VibeTurnSteerResult = Schema.Struct({
  accepted: Schema.Boolean,
});
export type VibeTurnSteerResult = typeof VibeTurnSteerResult.Type;

export const VibeHistoryEntryAddedParams = Schema.Struct({
  sessionId: Schema.String,
  turnId: Schema.optional(Schema.NullOr(Schema.String)),
  entry: JsonObject,
});
export type VibeHistoryEntryAddedParams = typeof VibeHistoryEntryAddedParams.Type;

export const VibeHistoryEntryUpdatedParams = Schema.Struct({
  sessionId: Schema.String,
  turnId: Schema.optional(Schema.NullOr(Schema.String)),
  entryId: Schema.String,
  patch: Schema.Array(VibeJsonPatchOperation),
});
export type VibeHistoryEntryUpdatedParams = typeof VibeHistoryEntryUpdatedParams.Type;

export const VibeTurnCompletedParams = Schema.Struct({
  sessionId: Schema.String,
  turn: VibePublicTurn,
});

export const VibeTurnRetryingParams = Schema.Struct({
  sessionId: Schema.String,
  category: Schema.String,
  detail: Schema.String,
});

export const VibeStatsUpdatedParams = Schema.Struct({
  sessionId: Schema.String,
  emittedAt: Schema.optional(Schema.Number),
  stats: Schema.Struct({
    sessionPromptTokens: Schema.optional(Schema.Number),
    sessionCompletionTokens: Schema.optional(Schema.Number),
    sessionCachedTokens: Schema.optional(Schema.Number),
    inputPricePerMillion: Schema.optional(Schema.Number),
    outputPricePerMillion: Schema.optional(Schema.Number),
    cachedInputPricePerMillion: Schema.optional(Schema.NullOr(Schema.Number)),
    contextTokens: Schema.optional(Schema.Number),
    lastTurnPromptTokens: Schema.optional(Schema.Number),
    lastTurnCompletionTokens: Schema.optional(Schema.Number),
    lastTurnCachedTokens: Schema.optional(Schema.Number),
  }),
  contextWindow: Schema.optional(Schema.Number),
});

export const VibeCallbackCallParams = Schema.Struct({
  callback: JsonObject,
});

export const VibeQuestionChoice = Schema.Struct({
  label: Schema.String,
  description: Schema.optional(Schema.String),
  recommended: Schema.optional(Schema.Boolean),
});

export const VibeUserQuestion = Schema.Struct({
  question: Schema.String,
  context: Schema.optional(Schema.String),
  header: Schema.optional(Schema.String),
  options: Schema.Array(VibeQuestionChoice).check(Schema.isMinLength(2)),
  multiSelect: Schema.optional(Schema.Boolean),
  hideOther: Schema.optional(Schema.Boolean),
});

export const VibeUserQuestionRequest = Schema.Struct({
  questions: Schema.Array(VibeUserQuestion).check(Schema.isMinLength(1)),
  footerNote: Schema.optional(Schema.NullOr(Schema.String)),
});
export type VibeUserQuestionRequest = typeof VibeUserQuestionRequest.Type;

export function asRecord(value: unknown): Record<string, unknown> | undefined {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

export function asString(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

export function vibeCompactionStatus(entry: Record<string, unknown>) {
  if (entry.type !== "checkpoint" || entry.kind !== "compaction") return;
  if (entry.generationStatus !== "completed") return "running";
  // Vibe marks all terminal checkpoints completed, including unsuccessful attempts.
  const error = asRecord(asRecord(entry.details)?.error);
  if (!error) return "completed";
  return error.code === "interrupted" ? "cancelled" : "failed";
}

export function extractMessageText(entry: Record<string, unknown>): string {
  const content = entry.content;
  if (!Array.isArray(content)) return "";
  const parts: string[] = [];
  for (const block of content) {
    const rec = asRecord(block);
    if (rec?.type === "text" && typeof rec.text === "string") {
      parts.push(rec.text);
    }
  }
  return parts.join("\n\n");
}

function unescapeJsonPointerSegment(segment: string): string {
  return segment.replaceAll("~1", "/").replaceAll("~0", "~");
}

function parseJsonPointer(pointer: string): string[] {
  if (pointer === "" || pointer === "/") return [];
  return pointer.slice(1).split("/").map(unescapeJsonPointerSegment);
}

function cloneValue<T>(value: T): T {
  return structuredClone(value);
}

/**
 * Applies Vibe's RFC 6902 + `append` JSON Patch operations immutably to a plain JSON document.
 * Unknown/out-of-bounds paths are ignored safely rather than crashing the live event stream.
 */
export function applyVibeJsonPatch(
  source: Record<string, unknown>,
  operations: ReadonlyArray<VibeJsonPatchOperation>,
): Record<string, unknown> {
  // Shell output grows with every chunk. Avoid copying the entire transcript on each append.
  const [first, second] = operations;
  const [op, timestamp] = first?.path === "/updatedAt" ? [second, first] : [first, second];
  if (
    operations.length <= 2 &&
    (!timestamp ||
      (timestamp.op === "replace" &&
        timestamp.path === "/updatedAt" &&
        typeof timestamp.value === "number")) &&
    op?.op === "append" &&
    op.path === "/state/outputText" &&
    typeof op.value === "string"
  ) {
    const state = asRecord(source.state);
    if (state && (typeof state.outputText === "string" || state.outputText === undefined)) {
      return {
        ...source,
        ...(timestamp ? { updatedAt: timestamp.value } : {}),
        state: { ...state, outputText: (state.outputText ?? "") + op.value },
      };
    }
  }
  let root: unknown = cloneValue(source);
  for (const op of operations) {
    const segments = parseJsonPointer(op.path);
    if (segments.some((key) => key === "__proto__" || key === "constructor" || key === "prototype"))
      continue;
    if (segments.length === 0) {
      if (op.op === "replace" || op.op === "add") {
        root = cloneValue(op.value);
      }
      continue;
    }
    let parent: unknown = root;
    let validParent = true;
    for (let i = 0; i < segments.length - 1; i++) {
      const seg = segments[i]!;
      if (Array.isArray(parent)) {
        const idx = Number(seg);
        if (!Number.isInteger(idx) || idx < 0 || idx >= parent.length) {
          validParent = false;
          break;
        }
        parent = parent[idx];
      } else if (typeof parent === "object" && parent !== null && Object.hasOwn(parent, seg)) {
        parent = (parent as Record<string, unknown>)[seg];
      } else {
        validParent = false;
        break;
      }
    }
    if (!validParent || parent === null || typeof parent !== "object") continue;

    const leaf = segments[segments.length - 1]!;
    if (Array.isArray(parent)) {
      if (op.op === "add") {
        if (leaf === "-") {
          parent.push(cloneValue(op.value));
        } else {
          const idx = Number(leaf);
          if (Number.isInteger(idx) && idx >= 0 && idx <= parent.length) {
            parent.splice(idx, 0, cloneValue(op.value));
          }
        }
      } else if (op.op === "replace") {
        const idx = Number(leaf);
        if (Number.isInteger(idx) && idx >= 0 && idx < parent.length) {
          parent[idx] = cloneValue(op.value);
        }
      } else if (op.op === "remove") {
        const idx = Number(leaf);
        if (Number.isInteger(idx) && idx >= 0 && idx < parent.length) {
          parent.splice(idx, 1);
        }
      } else if (op.op === "append") {
        const idx = Number(leaf);
        if (Number.isInteger(idx) && idx >= 0 && idx < parent.length) {
          const existing = parent[idx];
          if (typeof existing === "string" && typeof op.value === "string") {
            parent[idx] = existing + op.value;
          } else if (Array.isArray(existing)) {
            existing.push(cloneValue(op.value));
          }
        }
      }
    } else {
      const obj = parent as Record<string, unknown>;
      if (op.op === "add" || op.op === "replace") {
        obj[leaf] = cloneValue(op.value);
      } else if (op.op === "remove") {
        delete obj[leaf];
      } else if (op.op === "append") {
        const existing = obj[leaf];
        if (typeof existing === "string" && typeof op.value === "string") {
          obj[leaf] = existing + op.value;
        } else if (existing === undefined && typeof op.value === "string") {
          obj[leaf] = op.value;
        } else if (Array.isArray(existing)) {
          existing.push(cloneValue(op.value));
        }
      }
    }
  }
  return asRecord(root) ?? source;
}

const policies = {
  "approval-required": "ask",
  "auto-accept-edits": "accept-edits",
  auto: "smart-approve",
  "full-access": "auto-approve",
} satisfies Record<RuntimeMode, string>;

export function vibeApprovalPolicyForRuntimeMode(mode: RuntimeMode) {
  return policies[mode];
}

export const decodePolicies = Schema.decodeUnknownEffect(
  Schema.Struct({
    approvalPolicies: Schema.Array(Schema.Struct({ name: Schema.String })),
  }),
);

export function supportedRuntimeModes(names: ReadonlyArray<string>) {
  return (Object.keys(policies) as RuntimeMode[]).filter((mode) => names.includes(policies[mode]));
}

export function vibeApprovalRequestKind(detail: Record<string, unknown>): ProviderRequestKind {
  const effect = asRecord(detail.effect);
  const kind = asString(effect?.kind);
  switch (kind) {
    case "shell":
    case "process":
      return "command";
    case "file_read":
    case "file_search":
      return "file-read";
    case "file_edit":
    case "file_write":
    case "worktree":
      return "file-change";
    default:
      return "command";
  }
}

export function vibeApprovalPrompt(title: string, detail: Record<string, unknown>): string {
  const effect = asRecord(detail.effect);
  const input = asRecord(effect?.input);
  const display = asRecord(effect?.display);
  const command = asString(input?.command);
  if (command) return command;
  const filePath = asString(input?.filePath) ?? asString(input?.path);
  if (filePath) return `${asString(display?.label) ?? title}: ${filePath}`;
  const summary = asString(display?.summary);
  if (summary) return summary;
  return title || "Approve Mistral Vibe action";
}

function grantLabel(detail: Record<string, unknown>, choice: string): string | undefined {
  // Remembered permissions can cover a prefix or the entire workspace. Never guess a missing scope.
  const scopes = asRecord(detail.grantScopes)?.[choice];
  if (!Array.isArray(scopes) || scopes.length === 0) return undefined;
  const labels: string[] = [];
  for (const scope of scopes) {
    const rule = asRecord(scope);
    const subject = asString(rule?.subject);
    // Vibe persists a whole-tool grant as permission = "always" across all threads.
    if (choice === "approve_permanently" && rule?.kind === "tool") return undefined;
    switch (rule?.kind) {
      case "workspace_edits":
        labels.push("workspace edits");
        break;
      case "exact_call":
        labels.push("this exact call");
        break;
      case "exact_command":
        labels.push("this exact command");
        break;
      case "command_prefix":
      case "path":
      case "paths_under":
      case "reads_under":
      case "tool":
        if (!subject) return undefined;
        labels.push(`${rule.kind.replaceAll("_", " ")} “${subject}”`);
        break;
      case "permission":
        if (!subject) return undefined;
        labels.push(subject);
        break;
      default:
        return undefined;
    }
  }
  return labels.join(", ");
}

export function vibeApprovalOptions(
  detail: Record<string, unknown>,
): ReadonlyArray<ProviderApprovalOption> {
  const rawChoices = Array.isArray(detail.choices) ? detail.choices : [];
  const options: ProviderApprovalOption[] = [];
  const seen = new Set<ProviderApprovalDecision>();
  const push = (decision: ProviderApprovalDecision, label: string) => {
    if (seen.has(decision)) return;
    seen.add(decision);
    options.push({ decision, label });
  };

  for (const raw of rawChoices) {
    switch (raw) {
      case "approve":
        push("accept", "Allow once");
        break;
      case "approve_for_session":
      case "approve_permanently": {
        const scope = grantLabel(detail, raw);
        if (!scope) break;
        if (raw === "approve_for_session")
          push("acceptForSession", `Allow ${scope} for this session`);
        else push("acceptAlways", `Always allow ${scope}`);
        break;
      }
      case "deny":
        push("decline", "Deny");
        break;
      case "cancel_turn":
        push("cancel", "Cancel turn");
        break;
    }
  }
  push("decline", "Deny");
  return options;
}

export function toVibeApprovalCallbackOutput(
  decision: ProviderApprovalDecision,
  feedback?: string,
): Record<string, unknown> {
  let type: string;
  switch (decision) {
    case "accept":
      type = "approve";
      break;
    case "acceptForSession":
      type = "approve_for_session";
      break;
    case "acceptAlways":
      type = "approve_permanently";
      break;
    case "cancel":
      type = "cancel_turn";
      break;
    case "decline":
    default:
      type = "deny";
      break;
  }
  return {
    type: "approval",
    decision: { type },
    ...(feedback?.trim() ? { feedback: feedback.trim() } : {}),
  };
}

export function toT3UserInputQuestions(
  request: VibeUserQuestionRequest,
): ReadonlyArray<OrchestrationV2UserInputQuestion> {
  return request.questions.map((q, index) => {
    const header = q.header?.trim() || `Question ${index + 1}`;
    const questionText = q.context?.trim()
      ? `${q.question.trim()}\n\n${q.context.trim()}`
      : q.question.trim();
    return {
      id: `q-${index}`,
      header,
      question: questionText || header,
      options: q.options.map((opt) => ({
        label: opt.label.trim() || "Option",
        description: opt.description?.trim() || opt.label.trim() || "Option",
      })),
      ...(q.multiSelect ? { multiSelect: true } : {}),
      allowCustomAnswer: q.hideOther !== true,
    };
  });
}

export function toVibeUserInputCallbackOutput(
  request: VibeUserQuestionRequest,
  answers: ProviderUserInputAnswers | undefined,
): Record<string, unknown> {
  if (!answers) {
    return {
      type: "user_input",
      result: { answers: [], cancelled: true },
    };
  }
  const resolved = request.questions.map((q, index) => {
    const id = `q-${index}`;
    const raw = answers[id] ?? answers[q.question];
    const values = Array.isArray(raw)
      ? raw.filter((v): v is string => typeof v === "string" && v.trim().length > 0)
      : typeof raw === "string" && raw.trim().length > 0
        ? [raw]
        : [];
    const optionLabels = new Set(q.options.map((opt) => opt.label));
    const answerText = values.join(", ");
    const isOther = values.some((v) => !optionLabels.has(v));
    return {
      question: q.question,
      answer: answerText,
      isOther,
    };
  });
  return {
    type: "user_input",
    result: {
      answers: resolved,
      cancelled: false,
    },
  };
}

/** Whether Vibe ran out of allowance or only hit a passing rate limit. */
export function vibeLimitKind(error: VibePublicError | undefined | null) {
  // Vibe can send its model runtime's own code, such as "model_billing_denied".
  const status = asRecord(error?.details)?.httpStatus;
  if (status === 402 || error?.code === "usage_limit") return "usage";
  return status === 429 || error?.code === "rate_limit" ? "rate" : undefined;
}
