import {
  PlanId,
  type MessageId,
  type NodeId,
  type ProviderSessionId,
  type ThreadId,
  type RunId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  TOOL_STOPPED_AWAITING_APPROVAL,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2TurnItem,
  type OrchestrationV2TurnItemStatus,
} from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  vibeEffectPresentation,
  vibeEffectStatus,
  vibeEffectTodoSteps,
  vibeToolDeclined,
} from "./itemPresentation.ts";
import {
  asRecord,
  vibeCompactionStatus,
  asString,
  extractMessageText,
  toT3UserInputQuestions,
  vibeApprovalOptions,
  vibeApprovalPrompt,
  vibeApprovalRequestKind,
  VibeUserQuestionRequest,
} from "./protocol.ts";

export const VIBE_DRIVER_KIND = ProviderDriverKind.make("vibe");
export const VIBE_IDLE_TIMEOUT_MS = 30 * 60_000;

export const nativeRef = (nativeId: string) => ({
  driver: VIBE_DRIVER_KIND,
  nativeId,
  strength: "strong" as const,
});

export const VibeProviderCapabilities = {
  runtimePolicy: { enforcement: "native" },
  sessions: {
    supportsMultipleProviderThreadsPerSession: false,
    supportsModelSwitchInSession: true,
    supportsProviderSwitchingViaHandoff: true,
    supportsRuntimeModeSwitchInSession: true,
    pendingRequestsSurviveRestart: false,
  },
  threads: {
    canCreateEmptyThread: true,
    canReadThreadSnapshot: true,
    canRollbackThread: true,
    canForkThread: true,
    canForkFromTurn: true,
    canForkFromSubagentThread: false,
    exposesNativeThreadId: true,
  },
  turns: {
    supportsNativeGoals: true,
    exposesNativeTurnId: true,
    emitsTurnStarted: true,
    emitsTurnCompleted: true,
    supportsInterrupt: true,
    supportsNativeResume: false,
    supportsActiveSteering: true,
    supportsSteeringByInterruptRestart: false,
    supportsQueuedMessages: true,
    terminalStatusQuality: "strong",
  },
  streaming: {
    streamsAssistantText: true,
    streamsReasoning: true,
    streamsToolOutput: true,
    streamsPlanText: false,
    emitsMessageCompleted: true,
  },
  tools: {
    exposesToolItemIds: true,
    emitsToolStarted: true,
    emitsToolCompleted: true,
    emitsToolOutput: true,
    supportsMcpTools: true,
    supportsDynamicToolCallbacks: false,
  },
  approvals: {
    supportsCommandApproval: true,
    supportsFileReadApproval: true,
    supportsFileChangeApproval: true,
    supportsApplyPatchApproval: false,
    approvalsHaveNativeRequestIds: true,
    approvalCallbacksAreLiveOnly: true,
    approvalsCanOriginateFromSubagents: true,
  },
  planning: {
    emitsPlanUpdated: true,
    emitsTodoList: true,
    emitsProposedPlan: false,
    supportsStructuredQuestions: true,
    planDeltasHaveItemIds: false,
  },
  subagents: {
    supportsSubagents: true,
    exposesSubagentThreadIds: false,
    emitsSubagentLifecycle: true,
    canWaitForSubagents: false,
    canCloseSubagents: false,
    canForkSubagentThread: false,
  },
  context: {
    acceptsSystemContext: false,
    acceptsDeveloperContext: false,
    acceptsSyntheticUserContext: true,
    canGenerateSummaries: false,
    canConsumeHandoffSummaries: true,
    supportsDeltaHandoff: true,
    supportsFullThreadHandoff: true,
    maxRecommendedHandoffChars: null,
  },
  checkpointing: {
    appCanCheckpointFilesystem: true,
    supportsNestedCheckpointScopes: true,
    providerCanRollbackConversation: true,
    providerRollbackReturnsSnapshot: true,
    providerCanReadConversationSnapshot: true,
  },
  identity: {
    nativeThreadIds: "strong",
    nativeTurnIds: "strong",
    nativeItemIds: "strong",
    nativeRequestIds: "strong",
  },
} satisfies OrchestrationV2ProviderCapabilities;

export const callbackKey = (sessionId: string, callbackId: string) =>
  `${sessionId.length}:${sessionId}:${callbackId}`;

export interface PendingCallbackState {
  commandHook?: {
    readonly requestId: string | number;
    readonly toolCallId: string;
    readonly forwardable: boolean;
  };
  callback: Record<string, unknown>;
  response?: ProviderAdapter.ProviderAdapterRuntimeRequestResponseInput;
  readonly callbackId: string;
  readonly sessionId: string;
  readonly kind: "approval" | "user_input";
  readonly questionRequest?: VibeUserQuestionRequest;
  request: OrchestrationV2RuntimeRequest;
  node: OrchestrationV2ExecutionNode;
  item: OrchestrationV2TurnItem;
}

export interface PendingSteerEntry {
  readonly messageId: MessageId;
  readonly runId: RunId;
  readonly threadId: ThreadId;
}

export interface EntryBaseFields {
  readonly id: OrchestrationV2TurnItem["id"];
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly nodeId: NodeId;
  readonly providerThreadId: OrchestrationV2ProviderThread["id"];
  readonly providerTurnId: OrchestrationV2ProviderTurn["id"];
  readonly nativeItemRef: ReturnType<typeof nativeRef>;
  readonly parentItemId: null;
  readonly ordinal: number;
  readonly startedAt: DateTime.Utc;
  readonly updatedAt: DateTime.Utc;
}

const decodeUserQuestionRequest = Schema.decodeUnknownOption(VibeUserQuestionRequest);

// Vibe keeps abandoned completion text visible but excludes it from the model's context.
function discardedMessageStatus(entry: Record<string, unknown>) {
  const outcome = asRecord(entry.outcome);
  if (outcome?.type !== "discarded") return undefined;
  if (entry.role === "assistant" || entry.type === "reasoning") {
    if (outcome.cause === "interrupt") return "interrupted";
    if (outcome.cause === "failure") return "failed";
  }
  return "cancelled";
}

export function entryTime(value: unknown, fallback: DateTime.Utc) {
  return typeof value === "number"
    ? Option.getOrElse(DateTime.make(value), () => fallback)
    : fallback;
}

export function projectHistoryEntryEvents(input: {
  readonly entry: Record<string, unknown>;
  readonly base: EntryBaseFields;
  readonly rootNodeId: NodeId;
  readonly itemIdentity: string;
  readonly nativeSessionId: string;
  readonly instanceId: ProviderInstanceId;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly time: DateTime.Utc;
  readonly forcedStatus?: OrchestrationV2TurnItemStatus;
  readonly appendedShellDelta?: string;
  readonly stoppedAwaitingApproval: boolean;
}): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
  const { entry, base, rootNodeId, itemIdentity, nativeSessionId, instanceId, idAllocator, time } =
    input;
  const type = asString(entry.type);
  const isCompleted = asString(entry.generationStatus) === "completed";
  const events: ProviderAdapter.ProviderAdapterEvent[] = [];

  const compaction = vibeCompactionStatus(entry);
  if (compaction) {
    const status = input.forcedStatus ?? compaction;
    events.push({
      type: "turn_item.updated",
      driver: VIBE_DRIVER_KIND,
      turnItem: {
        ...base,
        type: "compaction",
        driver: VIBE_DRIVER_KIND,
        nodeId: rootNodeId,
        status,
        title: null,
        completedAt: status === "running" ? null : time,
      },
    });
    return events;
  }

  if (type === "message" && asString(entry.role) === "assistant") {
    const discarded = discardedMessageStatus(entry);
    const text = discarded === "cancelled" ? "" : extractMessageText(entry);
    const status = discarded ?? input.forcedStatus ?? (isCompleted ? "completed" : "running");
    const streaming = status === "running";
    const messageId = idAllocator.derive.messageFromProviderItem({
      driver: VIBE_DRIVER_KIND,
      nativeItemId: itemIdentity,
    });
    const message: OrchestrationV2ConversationMessage = {
      id: messageId,
      threadId: base.threadId,
      runId: base.runId,
      nodeId: base.nodeId,
      role: "assistant",
      text,
      attachments: [],
      streaming,
      createdBy: "agent",
      creationSource: "provider",
      createdAt: base.startedAt,
      updatedAt: time,
    };
    events.push({ type: "message.updated", driver: VIBE_DRIVER_KIND, message });
    events.push({
      type: "node.updated",
      driver: VIBE_DRIVER_KIND,
      node: {
        id: base.nodeId,
        threadId: base.threadId,
        runId: base.runId,
        parentNodeId: rootNodeId,
        rootNodeId,
        kind: "assistant_message",
        status,
        countsForRun: false,
        providerThreadId: base.providerThreadId,
        providerTurnId: base.providerTurnId,
        nativeItemRef: base.nativeItemRef,
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt: base.startedAt,
        completedAt: streaming ? null : time,
      },
    });
    events.push({
      type: "turn_item.updated",
      driver: VIBE_DRIVER_KIND,
      turnItem: {
        ...base,
        type: "assistant_message",
        status,
        title: null,
        completedAt: streaming ? null : time,
        messageId,
        text,
        streaming,
      },
    });
    return events;
  }

  if (type === "reasoning") {
    const discarded = discardedMessageStatus(entry);
    let text = discarded === "cancelled" ? "" : (asString(entry.text) ?? "");
    if (!discarded && !text.trim() && Array.isArray(entry.summary)) {
      text = entry.summary.filter((part) => typeof part === "string" && part.trim()).join("\n\n");
    }
    const status: OrchestrationV2TurnItemStatus =
      discarded ?? input.forcedStatus ?? (isCompleted ? "completed" : "running");
    const streaming = status === "running";
    events.push({
      type: "node.updated",
      driver: VIBE_DRIVER_KIND,
      node: {
        id: base.nodeId,
        threadId: base.threadId,
        runId: base.runId,
        parentNodeId: rootNodeId,
        rootNodeId,
        kind: "reasoning",
        status,
        countsForRun: false,
        providerThreadId: base.providerThreadId,
        providerTurnId: base.providerTurnId,
        nativeItemRef: base.nativeItemRef,
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt: base.startedAt,
        completedAt: streaming ? null : time,
      },
    });
    events.push({
      type: "turn_item.updated",
      driver: VIBE_DRIVER_KIND,
      turnItem: {
        ...base,
        type: "reasoning",
        status,
        title: null,
        completedAt: streaming ? null : time,
        text,
        streaming,
      },
    });
    return events;
  }

  if (type === "effect") {
    const todoSteps = vibeEffectTodoSteps(entry);
    const status = input.forcedStatus ?? vibeEffectStatus(entry);
    const streaming = status === "running";
    if (todoSteps !== undefined) {
      const planId = PlanId.make(`plan:vibe:${instanceId}:${nativeSessionId}:todo`);
      events.push({
        type: "plan.updated",
        driver: VIBE_DRIVER_KIND,
        plan: {
          id: planId,
          threadId: base.threadId,
          runId: base.runId,
          nodeId: base.nodeId,
          status:
            todoSteps.length > 0 && todoSteps.every((step) => step.status === "completed")
              ? "completed"
              : "active",
          kind: "todo_list",
          steps: [...todoSteps],
        },
      });
      events.push({
        type: "node.updated",
        driver: VIBE_DRIVER_KIND,
        node: {
          id: base.nodeId,
          threadId: base.threadId,
          runId: base.runId,
          parentNodeId: rootNodeId,
          rootNodeId,
          kind: "tool_call",
          status,
          countsForRun: false,
          providerThreadId: base.providerThreadId,
          providerTurnId: base.providerTurnId,
          nativeItemRef: base.nativeItemRef,
          runtimeRequestId: null,
          checkpointScopeId: null,
          startedAt: base.startedAt,
          completedAt: streaming ? null : time,
        },
      });
      events.push({
        type: "turn_item.updated",
        driver: VIBE_DRIVER_KIND,
        turnItem: {
          ...base,
          type: "todo_list",
          status,
          title: "Todo list",
          completedAt: streaming ? null : time,
          planId,
          steps: [...todoSteps],
        },
      });
      return events;
    }

    const presented = vibeEffectPresentation(entry);
    const finalStatus = input.forcedStatus ?? presented.status;
    if (input.appendedShellDelta && presented.type === "command_execution") {
      events.push({
        type: "command_output.delta",
        driver: VIBE_DRIVER_KIND,
        threadId: base.threadId,
        itemId: base.id,
        chunk: input.appendedShellDelta,
      });
      if (finalStatus === "running") return events;
    }
    events.push({
      type: "node.updated",
      driver: VIBE_DRIVER_KIND,
      node: {
        id: base.nodeId,
        threadId: base.threadId,
        runId: base.runId,
        parentNodeId: rootNodeId,
        rootNodeId,
        kind: "tool_call",
        status: finalStatus,
        countsForRun: false,
        providerThreadId: base.providerThreadId,
        providerTurnId: base.providerTurnId,
        nativeItemRef: base.nativeItemRef,
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt: base.startedAt,
        completedAt: finalStatus === "running" ? null : time,
      },
    });
    events.push({
      type: "turn_item.updated",
      driver: VIBE_DRIVER_KIND,
      turnItem: {
        ...base,
        ...presented,
        ...(vibeToolDeclined(entry)
          ? { toolNonExecutionKind: "declined" }
          : input.stoppedAwaitingApproval
            ? { toolNonExecutionKind: TOOL_STOPPED_AWAITING_APPROVAL }
            : {}),
        status: finalStatus,
        completedAt: finalStatus === "running" ? null : time,
      },
    });
  }

  return events;
}

export const buildPendingCallbackState = Effect.fn("VibeProjector.buildPendingCallbackState")(
  function* (input: {
    readonly callback: Record<string, unknown>;
    readonly fallbackSessionId: string;
    readonly providerSessionId: ProviderSessionId;
    readonly thread: OrchestrationV2ProviderThread;
    readonly appThreadId: ThreadId;
    readonly runId: RunId | null;
    readonly rootNodeId: NodeId | null;
    readonly providerTurnId: OrchestrationV2ProviderTurn["id"] | null;
    readonly ordinal: number;
    readonly time: DateTime.Utc;
    readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  }): Effect.fn.Return<
    PendingCallbackState | undefined,
    ProviderAdapter.ProviderAdapterProtocolError
  > {
    const callbackId = asString(input.callback.callbackId);
    const cbSessionId = asString(input.callback.sessionId) ?? input.fallbackSessionId;
    const detail = asRecord(input.callback.detail);
    const kind = asString(detail?.kind);
    if (!callbackId || !detail || (kind !== "approval" && kind !== "user_input")) {
      return undefined;
    }

    const requestId = yield* input.idAllocator.allocate
      .runtimeRequest({
        driver: VIBE_DRIVER_KIND,
        ...(input.providerTurnId ? { providerTurnId: input.providerTurnId } : {}),
        nativeRequestId: callbackKey(cbSessionId, callbackId),
      })
      .pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapter.ProviderAdapterProtocolError({
              driver: VIBE_DRIVER_KIND,
              detail: "Cannot allocate Mistral Vibe runtime request id",
              cause,
            }),
        ),
      );
    const nodeId = input.idAllocator.derive.approvalNode({ requestId });
    const itemId = input.idAllocator.derive.approvalTurnItem({ requestId });
    const title = asString(input.callback.title) ?? "Mistral Vibe";

    const sharedItemBase = {
      id: itemId,
      threadId: input.appThreadId,
      runId: input.runId,
      nodeId,
      providerThreadId: input.thread.id,
      providerTurnId: input.providerTurnId,
      nativeItemRef: nativeRef(callbackId),
      parentItemId: null,
      ordinal: input.ordinal,
      status: "waiting" as const,
      title: null,
      startedAt: input.time,
      completedAt: null,
      updatedAt: input.time,
    };

    if (kind === "user_input") {
      const decodedReq = decodeUserQuestionRequest(detail.request);
      if (Option.isNone(decodedReq)) return undefined;
      const questionRequest = decodedReq.value;
      const request: OrchestrationV2RuntimeRequest = {
        id: requestId,
        nodeId,
        providerTurnId: input.providerTurnId,
        nativeRequestRef: nativeRef(callbackId),
        kind: "user_input",
        status: "pending",
        responseCapability: { type: "live", providerSessionId: input.providerSessionId },
        createdAt: input.time,
        resolvedAt: null,
      };
      const node: OrchestrationV2ExecutionNode = {
        id: nodeId,
        threadId: input.appThreadId,
        runId: input.runId,
        parentNodeId: input.rootNodeId,
        rootNodeId: input.rootNodeId ?? nodeId,
        kind: "user_input_request",
        status: "waiting",
        countsForRun: false,
        providerThreadId: input.thread.id,
        providerTurnId: input.providerTurnId,
        nativeItemRef: nativeRef(callbackId),
        runtimeRequestId: requestId,
        checkpointScopeId: null,
        startedAt: input.time,
        completedAt: null,
      };
      const item: OrchestrationV2TurnItem = {
        ...sharedItemBase,
        type: "user_input_request",
        requestId,
        questions: [...toT3UserInputQuestions(questionRequest)],
      };
      return {
        callback: input.callback,
        callbackId,
        sessionId: cbSessionId,
        kind: "user_input",
        questionRequest,
        request,
        node,
        item,
      };
    }

    const reqKind = vibeApprovalRequestKind(detail);
    const reason = asString(detail.reason)?.trim();
    const request: OrchestrationV2RuntimeRequest = {
      id: requestId,
      nodeId,
      providerTurnId: input.providerTurnId,
      nativeRequestRef: nativeRef(callbackId),
      kind: reqKind,
      status: "pending",
      responseCapability: {
        type: "live",
        providerSessionId: input.providerSessionId,
        supportsFeedback: true,
      },
      createdAt: input.time,
      resolvedAt: null,
    };
    const node: OrchestrationV2ExecutionNode = {
      id: nodeId,
      threadId: input.appThreadId,
      runId: input.runId,
      parentNodeId: input.rootNodeId,
      rootNodeId: input.rootNodeId ?? nodeId,
      kind: "approval_request",
      status: "waiting",
      countsForRun: false,
      providerThreadId: input.thread.id,
      providerTurnId: input.providerTurnId,
      nativeItemRef: nativeRef(callbackId),
      runtimeRequestId: requestId,
      checkpointScopeId: null,
      startedAt: input.time,
      completedAt: null,
    };
    const item: OrchestrationV2TurnItem = {
      ...sharedItemBase,
      type: "approval_request",
      requestId,
      requestKind: reqKind,
      prompt: vibeApprovalPrompt(title, detail),
      ...(reason ? { reason } : {}),
      options: [...vibeApprovalOptions(detail)],
    };
    return {
      callback: input.callback,
      callbackId,
      sessionId: cbSessionId,
      kind: "approval",
      request,
      node,
      item,
    };
  },
);

export function buildSnapshotMessages(input: {
  readonly history: ReadonlyArray<Record<string, unknown>>;
  readonly current: OrchestrationV2ProviderThread;
  readonly fallbackThreadId: ThreadId;
  readonly instanceId: ProviderInstanceId;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly time: DateTime.Utc;
}): ReadonlyArray<OrchestrationV2ConversationMessage> {
  const messages: OrchestrationV2ConversationMessage[] = [];
  for (const entry of input.history) {
    if (entry.type !== "message") continue;
    const discarded = discardedMessageStatus(entry);
    if (discarded === "cancelled") continue;
    const role = asString(entry.role);
    if (role !== "assistant" && role !== "user") continue;
    const entryId = asString(entry.id);
    if (!entryId) continue;
    const turnId = asString(entry.turnId) ?? "history";
    messages.push({
      id: input.idAllocator.derive.messageFromProviderItem({
        driver: VIBE_DRIVER_KIND,
        nativeItemId: `${input.instanceId}:${input.current.nativeThreadRef?.nativeId ?? input.current.id}:${turnId}:${entryId}`,
      }),
      threadId: input.current.appThreadId ?? input.fallbackThreadId,
      runId: null,
      nodeId: null,
      role,
      text: extractMessageText(entry),
      attachments: [],
      streaming: !discarded && entry.generationStatus !== "completed",
      createdBy: role === "assistant" ? "agent" : "user",
      creationSource: "provider",
      createdAt: entryTime(entry.createdAt, input.time),
      updatedAt: entryTime(entry.updatedAt, input.time),
    });
  }
  return messages;
}
