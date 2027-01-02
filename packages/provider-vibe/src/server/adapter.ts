import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { parseGoalCommand } from "@t3tools/contracts/orchestrationV2";
import type { NodeId, RunId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderRetry,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
  OrchestrationV2TurnItemStatus,
} from "@t3tools/contracts/orchestrationV2";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Function from "effect/Function";
import * as Latch from "effect/Latch";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import {
  isCaptainSession,
  withAgentDeviceEnvironment,
} from "@t3tools/provider-core/server/mcpSession";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { renderHistory } from "@t3tools/provider-core/server/handoffBudget";
import {
  knownProviderFailureMessage,
  makeProviderFailure,
  makeProviderRetryTurnItem,
} from "@t3tools/provider-core/server/failure";
import { LISTENER_OWNER_ENV, listenerOwner } from "@t3tools/provider-core/server/listenerOwner";
import { t3OrchestrationSystemPrompt } from "@t3tools/provider-core/server/orchestrationInstructions";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";

import {
  isVibeRpcError,
  type VibeChannel,
  type VibeHost,
  type VibeNotification,
  type VibeServerRequest,
  VibeSessionClosedError,
} from "./stdioHost.ts";
import {
  applyVibeJsonPatch,
  asRecord,
  asString,
  commandHook,
  VIBE_COMMAND_DENIED,
  decodePolicies,
  toVibeApprovalCallbackOutput,
  toVibeUserInputCallbackOutput,
  vibeApprovalPolicyForRuntimeMode,
  vibeCompactionStatus,
  vibeLimitKind,
  VibeCallbackCallParams,
  VibeHistoryEntryAddedParams,
  VibeHistoryEntryUpdatedParams,
  type VibePublicTurn,
  VibeStatsUpdatedParams,
  VibeSessionOpenResult,
  VibeTurnCompletedParams,
  VibeTurnRetryingParams,
  VibeTurnStartResult,
  VibeTurnSteerResult,
} from "./protocol.ts";
import {
  buildVibeAgentConfig,
  VIBE_CAPTAIN_ENVIRONMENT,
  buildVibeContentBlocks,
  type RpcCaller,
  forkVibeThread,
  readVibeHistory,
  rewindVibeThread,
  vibeThreadSnapshot,
  decodeReply,
  decodeSessionOpen,
  describeRpcError,
  isVibeTimeout,
  isVibeUserError,
  protocolError,
  userError,
} from "./sessionOperations.ts";
import {
  decodeRuntimeModel,
  makeVibeSessionConfig,
  type VibeRuntimeModel,
} from "./sessionConfig.ts";
import { commandApproval, commandHookEnded, makeCommandGrants } from "./commandApproval.ts";
import { goalUpdate, manageGoal, pauseGoal, readGoal } from "./goals.ts";
import { makeVibeUsageRecorder } from "./usageReceipts.ts";
import {
  buildPendingCallbackState,
  callbackKey,
  entryTime,
  nativeRef,
  projectHistoryEntryEvents,
  VIBE_DRIVER_KIND,
  VIBE_IDLE_TIMEOUT_MS,
  VibeProviderCapabilities,
  type EntryBaseFields,
  type PendingCallbackState,
  type PendingSteerEntry,
} from "./sessionProjector.ts";

const decodeTurnStart = Schema.decodeUnknownEffect(VibeTurnStartResult);
const decodeCompaction = Schema.decodeUnknownEffect(
  Schema.Struct({ ...VibeSessionOpenResult.fields, summary: Schema.NonEmptyString }),
);
const decodeTurnSteer = Schema.decodeUnknownEffect(VibeTurnSteerResult);
const decodeEntryAdded = Schema.decodeUnknownOption(VibeHistoryEntryAddedParams);
const decodeEntryUpdated = Schema.decodeUnknownOption(VibeHistoryEntryUpdatedParams);
const decodeTurnCompleted = Schema.decodeUnknownOption(VibeTurnCompletedParams);
const decodeTurnRetrying = Schema.decodeUnknownOption(VibeTurnRetryingParams);
const decodeStatsUpdated = Schema.decodeUnknownOption(VibeStatsUpdatedParams);
const decodeCallbackCall = Schema.decodeUnknownOption(VibeCallbackCallParams);

// Vibe can return internal_error after starting the turn. Only pre-dispatch refusals are safe.
const refusedCodes = new Set([
  "invalid_request",
  "invalid_params",
  "not_initialized",
  "method_not_found",
  "unauthorized",
  "forbidden",
  "conflict",
  "stale_turn",
  "stale_runtime_generation",
]);
function wasRefused(error: unknown) {
  const cause = isVibeUserError(error) ? error.cause : error;
  return isVibeRpcError(cause) && cause.code !== undefined && refusedCodes.has(cause.code);
}

export interface VibeAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly host: VibeHost;
  readonly getContextWindow?: (model: string) => number | undefined;
  readonly requestTimeoutMs?: number;
  readonly idleTimeoutMs?: number;
}

interface ActiveTurn {
  readonly input: ProviderAdapter.ProviderAdapterTurnInput;
  providerTurn: OrchestrationV2ProviderTurn;
  readonly nativeId: string;
  readonly operation?: "compact" | "goal" | "control";
  compactionId?: string;
  goalTurnId?: string;
  readonly done: Deferred.Deferred<void>;
  readonly entryOrdinals: Map<string, number>;
  readonly entryStartedAt: Map<string, DateTime.Utc>;
  readonly retries: Array<{
    readonly itemId: OrchestrationV2TurnItem["id"];
    readonly nodeId: NodeId;
    readonly ordinal: number;
    readonly startedAt: DateTime.Utc;
    readonly failure: ReturnType<typeof makeProviderFailure>;
    readonly retry: OrchestrationV2ProviderRetry;
  }>;
  readonly pendingSteers: Array<PendingSteerEntry>;
  nextOrdinal: number;
  interruptRequested: boolean;
}

interface ChildTurn {
  readonly task: OrchestrationV2Subagent;
  readonly ordinal: number;
  readonly providerTurnId: OrchestrationV2ProviderTurn["id"] | null;
}

/** T3's own wording names Vibe already. */
const vibeQuoteSource = (text: string) => (/\bVibe\b/.test(text) ? undefined : "Mistral Vibe");

type InboxMessage =
  | { readonly type: "notification"; readonly notification: VibeNotification }
  | { readonly type: "server_request"; readonly request: VibeServerRequest }
  | { readonly type: "closed"; readonly reason: VibeSessionClosedError };

export const makeVibeAdapter = Effect.fn("makeVibeAdapter")(function* (
  options: VibeAdapterOptions,
) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const providerHost = yield* ProviderHost.ProviderHost;
  const fileSystem = yield* FileSystem.FileSystem;
  const newUsageRecorder = yield* makeVibeUsageRecorder(
    options.instanceId,
    options.host.environment,
  );
  // An open source is locked by its own server. T3 dispatches the fork on the destination.
  const owners = new Map<
    string,
    {
      threadId: ThreadId;
      rpc: RpcCaller;
      commands: Semaphore.Semaphore;
      canCopy: () => boolean;
    }
  >();

  return ProviderAdapter.ProviderAdapter.of({
    instanceId: options.instanceId,
    driver: VIBE_DRIVER_KIND,
    getCapabilities: Effect.fn("VibeAdapter.getCapabilities")(() =>
      Effect.succeed(VibeProviderCapabilities),
    ),
    planSelectionTransition: Effect.fn("VibeAdapter.planSelectionTransition")(() =>
      Effect.succeed(turnScopedSelectionTransition()),
    ),
    openSession: Effect.fn("VibeAdapter.openSession")(function* (input) {
      const events = yield* Queue.unbounded<
        ProviderAdapter.ProviderAdapterEvent,
        ProviderAdapter.ProviderAdapterError | Cause.Done
      >();
      const inbox = yield* Queue.unbounded<InboxMessage>();
      const commands = yield* Semaphore.make(1);
      // Stop can overtake a pending steer or rename, but must not cross into a new turn.
      const lifecycle = yield* Semaphore.make(1);
      const changeThread = Function.flow(lifecycle.withPermits(1), commands.withPermits(1));
      const eventPermit = yield* Semaphore.make(1);
      const sessionScope = yield* Effect.scope;
      const usage = newUsageRecorder();

      const cwd = input.runtimePolicy.cwd?.trim() || providerHost.paths.cwd;
      const now = yield* DateTime.now;
      let session: OrchestrationV2ProviderSession = {
        id: input.providerSessionId,
        driver: VIBE_DRIVER_KIND,
        providerInstanceId: options.instanceId,
        status: "starting",
        cwd,
        model: input.modelSelection?.model ?? null,
        capabilities: VibeProviderCapabilities,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      };
      let thread: OrchestrationV2ProviderThread | undefined;
      let nativeSessionId: string | undefined;
      let active: ActiveTurn | undefined;
      let stopping = false;
      let nextBackgroundOrdinal = 1;
      let currentRuntimeMode: RuntimeMode | undefined;
      let syncedEventId = Number.NaN;
      let loadedSettings: string | undefined;
      let runtimeChanged = false;
      const children = new Map<
        string,
        {
          current: ChildTurn;
          awaitingResults: ChildTurn[];
          path: string | undefined;
        }
      >();
      const liveChildren = new Set<string>();
      const processes = new Map<
        string,
        { sessionId: string; command: string; runId: RunId | undefined }
      >();
      const workChanged = yield* Latch.make();
      const goalTurnReady = yield* Latch.make();
      let resumeGoalRun: RunId | undefined;
      let currentReasoningEffort: string | undefined;
      let knownContextWindow: number | undefined;
      let closed = false;
      let broken = false;
      let stoppingCompaction = false;
      const completedCompactions = new Set<string>();
      let restartLoad:
        | {
            runId: RunId;
            sessionId: string;
            nativeId: string;
            completed: VibePublicTurn | undefined;
          }
        | undefined;
      let bufferedEvents: Array<InboxMessage> | undefined;
      let injectedInstructions: ReadonlyArray<string> = [];
      const entries = new Map<string, Record<string, unknown>>();
      const pendingCallbacks = new Map<RuntimeRequestId, PendingCallbackState>();
      const seenCallbacks = new Set<string>();
      const commandGrants = makeCommandGrants();

      const emit = (event: ProviderAdapter.ProviderAdapterEvent) =>
        closed ? Effect.void : Queue.offer(events, event).pipe(Effect.asVoid);

      const updateSession = Effect.fnUntraced(function* (
        status: OrchestrationV2ProviderSession["status"],
        lastError: string | null = null,
      ) {
        session = { ...session, status, lastError, updatedAt: yield* DateTime.now };
        yield* emit({
          type: "provider_session.updated",
          driver: VIBE_DRIVER_KIND,
          providerSession: session,
        });
      });

      const updateThread = Effect.fnUntraced(function* (
        patch: Partial<OrchestrationV2ProviderThread>,
      ) {
        if (!thread) return;
        thread = { ...thread, ...patch, updatedAt: yield* DateTime.now };
        yield* emit({
          type: "provider_thread.updated",
          driver: VIBE_DRIVER_KIND,
          providerThread: thread,
          sessionScoped: !active,
        });
      });

      const publishWork = Effect.fnUntraced(function* (initial = false) {
        if (stopping) {
          yield* workChanged.open;
          return;
        }
        const pendingBackgroundTasks = [
          ...Array.from(processes, ([taskId, { command, runId }]) => ({
            taskId,
            ...(runId ? { runId } : {}),
            command,
            kind: "command" as const,
          })),
          ...Array.from(liveChildren, (taskId) => ({
            taskId,
            runId: children.get(taskId)?.current.task.runId ?? undefined,
            kind: "subagent" as const,
            description: children.get(taskId)?.current.task.title || "Vibe subagent",
          })),
        ];
        if (initial || !Equal.equals(thread?.pendingBackgroundTasks, pendingBackgroundTasks))
          yield* updateThread({ pendingBackgroundTasks });
        yield* workChanged.open;
      });

      const trackChild = Effect.fnUntraced(function* (raw: unknown) {
        const child = asRecord(raw);
        if (!thread || !child) return;
        const result = child.type === "agent_result";
        const path = asString(child.agentPath);
        const id = result
          ? (asString(child.childSessionId) ??
            (path && [...children].find(([, c]) => c.path === path)?.[0]) ??
            path)
          : asString(child.id);
        if (!id) return;
        const known = children.get(id);
        const state = asRecord(child.status);
        const status = result ? child.outcome : state?.type;
        const running = status === "running" || status === "pending" || status === "blocked";
        // A child runs serially. Its result can follow idle and even the next start.
        // Vibe's result.turnId identifies the receiving parent turn, not the sender.
        const awaitingResults = known?.awaitingResults ?? [];
        const previous = result
          ? (awaitingResults.shift() ?? known?.current)
          : running && !liveChildren.has(id)
            ? undefined
            : known?.current;
        const late = previous !== undefined && previous !== known?.current;
        // A child can finish before Vibe assigns a history sequence to its callback.
        if (!late && !running && status) {
          commandGrants.clear(id);
          for (const cb of pendingCallbacks.values()) {
            if (cb.sessionId === id && !cb.response) yield* settlePendingCallback(cb, "cancelled");
          }
        }
        if (!result && !running && !liveChildren.has(id)) return;
        const next: OrchestrationV2Subagent["status"] = running
          ? status === "blocked"
            ? "waiting"
            : "running"
          : status === "failed"
            ? "failed"
            : status === "cancelled"
              ? "cancelled"
              : "completed";
        const output =
          asString(child.output) || asString(child.message) || asString(state?.message) || null;
        const title =
          asString(child.name) || previous?.task.title || known?.current.task.title || path || null;
        if (
          previous &&
          previous.task.status === next &&
          previous.task.result === output &&
          previous.task.title === title
        ) {
          if (path && known) known.path = path;
          return;
        }
        const now = yield* DateTime.now;
        const runId = previous ? previous.task.runId : (active?.input.runId ?? null);
        const owner = previous ?? {
          ordinal: active ? active.nextOrdinal++ : nextBackgroundOrdinal++,
          providerTurnId: active?.providerTurn.id ?? null,
        };
        const identity = {
          driver: VIBE_DRIVER_KIND,
          nativeItemId: `${options.instanceId}:${nativeSessionId}:child:${id}:${runId}:${owner.ordinal}`,
        };
        const task: OrchestrationV2Subagent = {
          id: idAllocator.derive.nodeFromProviderItem(identity),
          threadId: thread.appThreadId ?? input.threadId,
          runId,
          parentNodeId:
            previous?.task.parentNodeId ??
            active?.input.rootNodeId ??
            thread.ownerNodeId ??
            idAllocator.derive.nodeFromProviderItem({
              driver: VIBE_DRIVER_KIND,
              nativeItemId: thread.id,
            }),
          origin: "provider_native",
          createdBy: "agent",
          driver: VIBE_DRIVER_KIND,
          providerInstanceId: options.instanceId,
          providerThreadId: thread.id,
          childThreadId: null,
          nativeTaskRef: nativeRef(id),
          prompt: "",
          title,
          model: asString(asRecord(child.model)?.displayName) ?? known?.current.task.model ?? null,
          status: next,
          result: output,
          startedAt: previous?.task.startedAt ?? (known ? now : entryTime(child.createdAt, now)),
          completedAt: running ? null : now,
          updatedAt: now,
        };
        const sessionScoped = runId !== active?.input.runId;
        if (!late) {
          const current = { ...owner, task };
          if (!result && !running) awaitingResults.push(current);
          if (running && !previous) children.delete(id);
          children.set(id, { current, awaitingResults, path: path ?? known?.path });
          if (running) liveChildren.add(id);
          else liveChildren.delete(id);
        }
        yield* emit({
          type: "subagent.updated",
          driver: VIBE_DRIVER_KIND,
          subagent: task,
          sessionScoped,
        });
        yield* emit({
          type: "turn_item.updated",
          driver: VIBE_DRIVER_KIND,
          sessionScoped,
          turnItem: {
            id: idAllocator.derive.turnItemFromProviderItem(identity),
            type: "subagent",
            subagentId: task.id,
            nodeId: task.id,
            threadId: task.threadId,
            runId: task.runId,
            providerThreadId: thread.id,
            providerTurnId: owner.providerTurnId,
            ordinal: owner.ordinal,
            parentItemId: null,
            nativeItemRef: task.nativeTaskRef,
            origin: task.origin,
            driver: task.driver,
            providerInstanceId: task.providerInstanceId,
            childThreadId: null,
            prompt: task.prompt,
            result: task.result,
            title: task.title,
            status: task.status,
            startedAt: task.startedAt,
            completedAt: task.completedAt,
            updatedAt: now,
          },
        });
      });

      const recordProcesses = (sessionId: string, snapshot: ReadonlyArray<unknown>) => {
        const running = new Set<string>();
        for (const raw of snapshot) {
          const process = asRecord(raw);
          const id = asString(process?.processId);
          if (!id || process?.status !== "running") continue;
          running.add(id);
          const previous = processes.get(id);
          processes.set(id, {
            sessionId,
            command: asString(process.command) ?? "",
            runId: previous
              ? previous.runId
              : (children.get(sessionId)?.current.task.runId ?? active?.input.runId),
          });
        }
        return running;
      };

      const syncBackground = Effect.fnUntraced(function* (
        sessionId: string,
        state: Record<string, unknown>,
        initial = false,
      ) {
        const root = sessionId === nativeSessionId;
        if (
          !nativeSessionId ||
          (!root && asRecord(state.session)?.rootSessionId !== nativeSessionId)
        )
          return;
        if (root) syncedEventId = Number(state.eventId);
        if (Array.isArray(state.backgroundProcesses)) {
          const running = recordProcesses(sessionId, state.backgroundProcesses);
          for (const [id, process] of processes) {
            if (process.sessionId === sessionId && !running.has(id)) processes.delete(id);
          }
        }
        if (root && Array.isArray(state.childSessions)) {
          const missing = new Set(liveChildren);
          for (const child of state.childSessions) {
            yield* usage.child(child, rpc, initial);
            missing.delete(asString(asRecord(child)?.id) ?? "");
            yield* trackChild(child);
          }
          for (const id of missing) yield* trackChild({ id, status: { type: "idle" } });
        }
        yield* publishWork(initial);
      });

      const openingMcpSession = yield* mcpSessions.read(input.threadId);
      // T3 opens another session when this changes.
      const captain = isCaptainSession(openingMcpSession);
      /** A captain has only T3's tools. If they needed approval, it could not even speak. */
      const sessionPolicy = (
        policy: ProviderAdapter.ProviderAdapterRuntimePolicy,
      ): ProviderAdapter.ProviderAdapterRuntimePolicy =>
        captain ? { ...policy, runtimeMode: "full-access" } : policy;
      const environment = withAgentDeviceEnvironment(
        {
          ...options.host.environment,
          ...ProviderAdapter.runtimePolicyEnvironment(input.runtimePolicy),
          // PortScanner.AGENT_THREAD_ENV, as a literal because this package cannot reach apps/server.
          T3CODE_THREAD_ID: input.threadId,
          [LISTENER_OWNER_ENV]: listenerOwner(input.providerSessionId),
          ...(captain ? VIBE_CAPTAIN_ENVIRONMENT : {}),
        },
        openingMcpSession,
      );
      const channel: VibeChannel = yield* options.host
        .openChannel({
          interactive: true,
          environment,
          threadId: input.threadId,
          startupTimeoutMs: options.requestTimeoutMs ?? 25_000,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterOpenSessionError({
                driver: VIBE_DRIVER_KIND,
                providerSessionId: input.providerSessionId,
                cause,
              }),
          ),
        );

      const unsubNotif = channel.onNotification((notification) => {
        Queue.offerUnsafe(inbox, { type: "notification", notification });
      });
      const unsubReq = channel.onServerRequest((request) => {
        Queue.offerUnsafe(inbox, { type: "server_request", request });
      });
      const unsubClose = channel.onClose((reason) => {
        Queue.offerUnsafe(inbox, { type: "closed", reason });
      });

      yield* updateSession("ready");

      const rpc = (method: string, params: Record<string, unknown>, timeoutMs?: number) =>
        channel
          .request(method, params, timeoutMs ?? options.requestTimeoutMs ?? 30_000)
          .pipe(Effect.mapError((cause) => describeRpcError(method, params, cause)));

      const readProcesses = Effect.fnUntraced(function* (sessionId: string) {
        const response = yield* rpc("session/read", { sessionId, history: null, turns: null }).pipe(
          Effect.flatMap(decodeSessionOpen),
          Effect.orElseSucceed(() => undefined),
        );
        const state = response?.state;
        if (
          state?.session.id === sessionId &&
          (sessionId === nativeSessionId || state.session.rootSessionId === nativeSessionId)
        )
          return state.backgroundProcesses;
      });

      // Both Stop passes share a deadline inside the session manager's 15-second limit.
      const interruptTimeoutMs = Math.min(12_000, options.requestTimeoutMs ?? 12_000);
      // Idle children can still own commands. Check recent children first and
      // only add work, since a read may lag a notification.
      const refreshChildProcesses = (ids: Iterable<string>) =>
        Effect.forEach(
          Array.from(ids).reverse(),
          (id) =>
            Effect.gen(function* () {
              const snapshot = yield* readProcesses(id);
              if (snapshot) recordProcesses(id, snapshot);
            }),
          { concurrency: 4, discard: true },
        ).pipe(Effect.timeoutOption(Math.min(2_000, interruptTimeoutMs / 2)));

      const interrupt = (sessionId: string, expectedTurnId: string) =>
        rpc("turn/interrupt", { sessionId, expectedTurnId }).pipe(
          // The named turn can end first, even as another one starts.
          Effect.catchIf(
            (e) =>
              isVibeRpcError(e.cause) &&
              (e.cause.code === "stale_turn" || e.cause.code === "conflict"),
            () => Effect.void,
          ),
        );

      const { resolveModel, readRuntime, writeModel, reloadConfig } = makeVibeSessionConfig(
        rpc,
        cwd,
        options.instanceId,
      );

      const itemIdentity = (turn: ActiveTurn, nativeItemId: string) =>
        `${options.instanceId}:${nativeSessionId}:${turn.nativeId}:${nativeItemId}`;

      const makeBase = (
        turn: ActiveTurn,
        nativeItemId: string,
        time: DateTime.Utc,
        createdAt?: unknown,
      ): EntryBaseFields => {
        let ordinal = turn.entryOrdinals.get(nativeItemId);
        if (ordinal === undefined) {
          ordinal = turn.nextOrdinal++;
          turn.entryOrdinals.set(nativeItemId, ordinal);
        }
        let startedAt = turn.entryStartedAt.get(nativeItemId);
        if (startedAt === undefined) {
          startedAt = entryTime(createdAt, time);
          turn.entryStartedAt.set(nativeItemId, startedAt);
        }
        const identity = itemIdentity(turn, nativeItemId);
        return {
          id: idAllocator.derive.turnItemFromProviderItem({
            driver: VIBE_DRIVER_KIND,
            nativeItemId: identity,
          }),
          threadId: turn.input.threadId,
          runId: turn.input.runId,
          nodeId: idAllocator.derive.nodeFromProviderItem({
            driver: VIBE_DRIVER_KIND,
            nativeItemId: identity,
          }),
          providerThreadId: turn.input.providerThread.id,
          providerTurnId: turn.providerTurn.id,
          nativeItemRef: nativeRef(nativeItemId),
          parentItemId: null,
          ordinal,
          startedAt,
          updatedAt: time,
        };
      };

      const settlePendingCallback = Effect.fnUntraced(function* (
        entry: PendingCallbackState,
        status: "resolved" | "cancelled",
        expired = false,
      ) {
        if (!pendingCallbacks.delete(entry.request.id)) return;
        const resolution = entry.response;
        if (entry.commandHook && status === "cancelled" && !resolution && !expired) {
          yield* channel
            .respond(entry.commandHook.requestId, {
              result: { decision: "deny", reason: "Command cancelled" },
            })
            .pipe(Effect.ignore);
        }
        const time = yield* DateTime.now;
        entry.request = {
          ...entry.request,
          ...(status === "resolved" && resolution?.decision !== undefined
            ? { decision: resolution.decision }
            : {}),
          ...(status === "resolved" && resolution?.feedback !== undefined
            ? { feedback: resolution.feedback }
            : {}),
          ...(status === "resolved" && resolution?.answers !== undefined
            ? { answers: resolution.answers }
            : {}),
          status,
          resolvedAt: time,
          responseCapability: {
            type: "not_resumable",
            reason: "This Mistral Vibe request has ended.",
          },
        };
        entry.node = {
          ...entry.node,
          status: status === "resolved" ? "completed" : "cancelled",
          completedAt: time,
        };
        entry.item = {
          ...entry.item,
          status: status === "resolved" ? "completed" : "cancelled",
          completedAt: time,
          updatedAt: time,
        };
        seenCallbacks.delete(callbackKey(entry.sessionId, entry.callbackId));
        yield* emit({
          type: "runtime_request.updated",
          driver: VIBE_DRIVER_KIND,
          threadId: entry.node.threadId,
          runtimeRequest: entry.request,
        });
        yield* emit({ type: "node.updated", driver: VIBE_DRIVER_KIND, node: entry.node });
        yield* emit({ type: "turn_item.updated", driver: VIBE_DRIVER_KIND, turnItem: entry.item });
        if (!broken && pendingCallbacks.size === 0)
          yield* updateSession(active ? "running" : "ready");
        yield* workChanged.open;
      });

      // Vibe cancels an approval left unanswered before the tool that waited for it.
      const stoppedAwaitingApproval = (entry: Record<string, unknown>) =>
        asRecord(entry.state)?.status === "cancelled" &&
        Array.from(entries.values()).some(
          (other) =>
            other.type === "callback" &&
            other.relatedEntryId === entry.id &&
            asRecord(other.detail)?.kind === "approval" &&
            asRecord(other.state)?.status === "cancelled",
        );

      const publishEntry = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        entry: Record<string, unknown>,
        forcedStatus?: OrchestrationV2TurnItemStatus,
        appendedShellDelta?: string,
      ) {
        const entryId = asString(entry.id);
        if (!entryId || !nativeSessionId) return;

        if (asString(entry.type) === "message" && asString(entry.role) === "user") {
          if (entry.source === "turn_steer") {
            const index = turn.pendingSteers.findIndex((s) => s.messageId === entryId);
            if (index < 0) return;
            const steer = turn.pendingSteers.splice(index, 1)[0];
            if (steer) {
              yield* emit({
                type: "steer.updated",
                driver: VIBE_DRIVER_KIND,
                threadId: steer.threadId,
                runId: steer.runId,
                messageId: steer.messageId,
                status: "completed",
              });
            }
          }
          return;
        }

        const time = yield* DateTime.now;
        const base = makeBase(turn, entryId, time, entry.createdAt);
        const projected = projectHistoryEntryEvents({
          entry,
          base,
          rootNodeId: turn.input.rootNodeId,
          itemIdentity: itemIdentity(turn, entryId),
          nativeSessionId,
          instanceId: options.instanceId,
          idAllocator,
          time,
          ...(forcedStatus ? { forcedStatus } : {}),
          ...(appendedShellDelta ? { appendedShellDelta } : {}),
          stoppedAwaitingApproval: stoppedAwaitingApproval(entry),
        });
        for (const ev of projected) yield* emit(ev);
      });

      const finish = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        status: "completed" | "cancelled" | "interrupted" | "failed",
        detail?: string,
        disposition: "reusable" | "broken" = "reusable",
        limit?: ReturnType<typeof vibeLimitKind>,
      ) {
        if (active !== turn) return;
        const completedAt = yield* DateTime.now;

        for (const entry of entries.values()) {
          if (entry.generationStatus !== "completed") {
            yield* publishEntry(turn, entry, status);
          }
        }
        for (const retryEntry of turn.retries) {
          yield* emit({
            type: "turn_item.updated",
            driver: VIBE_DRIVER_KIND,
            turnItem: makeProviderRetryTurnItem({
              id: retryEntry.itemId,
              driver: VIBE_DRIVER_KIND,
              threadId: turn.input.threadId,
              runId: turn.input.runId,
              nodeId: retryEntry.nodeId,
              providerThreadId: turn.input.providerThread.id,
              providerTurnId: turn.providerTurn.id,
              itemOrdinal: retryEntry.ordinal,
              status: status === "completed" ? "completed" : "interrupted",
              failure: retryEntry.failure,
              retry: retryEntry.retry,
              startedAt: retryEntry.startedAt,
              updatedAt: completedAt,
            }),
          });
        }
        for (const steer of turn.pendingSteers) {
          yield* emit({
            type: "steer.updated",
            driver: VIBE_DRIVER_KIND,
            threadId: steer.threadId,
            runId: steer.runId,
            messageId: steer.messageId,
            status: "cancelled",
          });
        }
        turn.pendingSteers.length = 0;

        for (const cb of pendingCallbacks.values()) {
          if (cb.request.providerTurnId === turn.providerTurn.id) {
            yield* settlePendingCallback(cb, "cancelled");
          }
        }

        entries.clear();
        if (nativeSessionId) commandGrants.clear(nativeSessionId);
        turn.providerTurn = { ...turn.providerTurn, status, completedAt };
        yield* emit({
          type: "provider_turn.updated",
          driver: VIBE_DRIVER_KIND,
          threadId: turn.input.threadId,
          providerTurn: turn.providerTurn,
        });
        yield* updateThread({
          status: stoppingCompaction ? "not_loaded" : disposition === "broken" ? "error" : "idle",
          ...(status === "completed" && turn.providerTurn.nativeTurnRef
            ? { nativeConversationHeadRef: turn.providerTurn.nativeTurnRef }
            : {}),
        });
        // The failure item already shows a turn's error. The session keeps only what broke it.
        yield* updateSession(
          stoppingCompaction
            ? "stopped"
            : disposition === "broken"
              ? "error"
              : pendingCallbacks.size
                ? "waiting"
                : "ready",
          disposition === "broken" && status === "failed" ? detail : null,
        );
        const childTurnsContinue = disposition === "reusable" && liveChildren.size > 0;
        active = undefined;
        if (turn.operation === "goal") yield* goalTurnReady.open;

        if (status === "failed") {
          const failure = makeProviderFailure({
            class:
              disposition === "broken"
                ? "transport_error"
                : limit === "usage"
                  ? "usage_limit"
                  : "provider_error",
            message: detail ?? "Mistral Vibe turn failed.",
            quotedFrom: detail && vibeQuoteSource(detail),
          });
          yield* emit({
            type: "turn.terminal",
            driver: VIBE_DRIVER_KIND,
            providerThreadId: turn.input.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            runOrdinal: turn.input.runOrdinal,
            failureItemOrdinal: turn.nextOrdinal++,
            status: "failed",
            failure,
            ...(limit === "rate" ? { rateLimited: true } : {}),
            ...(childTurnsContinue ? { childTurnsContinue: true } : {}),
            threadDisposition: disposition,
          });
        } else {
          yield* emit({
            type: "turn.terminal",
            driver: VIBE_DRIVER_KIND,
            providerThreadId: turn.input.providerThread.id,
            providerTurnId: turn.providerTurn.id,
            runOrdinal: turn.input.runOrdinal,
            status,
            failure: null,
            ...(status === "interrupted" && childTurnsContinue ? { childTurnsContinue: true } : {}),
            ...(detail ? { reason: detail } : {}),
            threadDisposition: disposition,
          });
        }
        nextBackgroundOrdinal = turn.nextOrdinal;
        Deferred.doneUnsafe(turn.done, Exit.void);
      });

      const finishNative = (turn: ActiveTurn, result: VibePublicTurn) => {
        if (result.status === "interrupted") return finish(turn, "interrupted");
        if (result.status === "completed") {
          if (result.skipReason != null)
            return finish(turn, "failed", result.skipReason || "A Vibe hook skipped the turn.");
          if (result.rejectReason != null)
            return finish(
              turn,
              "failed",
              result.rejectReason || "A Vibe hook rejected the answer.",
            );
          if (result.stopReason === "length")
            return finish(turn, "failed", "Vibe truncated the answer at its output limit.");
          if (result.stopReason === "limit")
            return finish(turn, "failed", "Vibe reached its turn limit.");
          return finish(turn, "completed");
        }
        return finish(
          turn,
          "failed",
          result.error?.message,
          "reusable",
          vibeLimitKind(result.error),
        );
      };

      const applyGoal = Effect.fnUntraced(function* (goal: OrchestrationV2ProviderThread["goal"]) {
        // Vibe removes the goal in the same turn in which it announces completion.
        if (goal == null && thread?.goal?.status === "complete") return;
        const turn = active;
        // A snapshot sent before goal/set can still be queued ahead of the first native turn.
        if (
          turn?.operation === "goal" &&
          !turn.providerTurn.nativeTurnRef &&
          !turn.interruptRequested &&
          goal?.status !== "active"
        )
          return;
        if (!goal && !thread?.goal) return;
        yield* updateThread({ goal });
        if (
          turn?.operation === "goal" &&
          !turn.interruptRequested &&
          !turn.goalTurnId &&
          goal?.status !== "active"
        )
          yield* finish(turn, "completed");
      });

      const handleInboxMessage = Effect.fnUntraced(function* (msg: InboxMessage) {
        if (msg.type === "closed") {
          if (closed || broken) return;
          releaseOwner();
          broken = true;
          liveChildren.clear();
          processes.clear();
          bufferedEvents = undefined;
          const turn = active;
          if (turn?.operation === "compact" && thread) {
            // Vibe reissues an unfinished manual summary on resume, even with interruptLeftTurn.
            thread = {
              ...thread,
              nativeThreadRef: null,
              nativeConversationHeadRef: null,
              nativeMetadata: { needsHistoryReplay: true },
              contextUsage: null,
              goal: null,
            };
          }
          if (turn) {
            if (turn.operation === "compact" && turn.interruptRequested)
              yield* finish(turn, "interrupted", undefined, "broken");
            else yield* finish(turn, "failed", msg.reason.message, "broken");
          } else if (stoppingCompaction) yield* updateSession("stopped");
          else yield* updateSession("error", msg.reason.message);
          for (const cb of pendingCallbacks.values()) yield* settlePendingCallback(cb, "cancelled");
          if (stoppingCompaction) yield* Queue.end(events);
          else yield* Queue.fail(events, protocolError(msg.reason.message, msg.reason));
          return;
        }
        if (broken || closed) return;
        if (bufferedEvents) {
          bufferedEvents.push(msg);
          return;
        }

        if (msg.type === "server_request") {
          const { request } = msg;
          const hook = request.method === "hooks/invoke" ? commandApproval(request) : undefined;
          const reply = (result: unknown) =>
            channel.respond(request.id, { result }).pipe(Effect.ignore);
          if (hook && currentRuntimeMode && currentRuntimeMode !== "approval-required")
            return yield* reply({ decision: "allow" });
          const parsed = decodeCallbackCall(hook ?? request.params);
          if (
            (!hook && request.method !== "callback/call") ||
            Option.isNone(parsed) ||
            !thread ||
            !nativeSessionId
          ) {
            return yield* channel
              .respond(request.id, {
                error: { code: -32602, message: "Invalid or unsupported Vibe request" },
              })
              .pipe(Effect.ignore);
          }
          const callback = parsed.value.callback;
          const callbackId = asString(callback.callbackId) ?? "";
          const sessionId = asString(callback.sessionId) ?? nativeSessionId;
          const key = callbackKey(sessionId, callbackId);
          const turn = sessionId === nativeSessionId ? active : undefined;
          const refuse = () => reply(hook ? { decision: "deny" } : { callbackId, accepted: false });
          if (!turn && sessionId === nativeSessionId) return yield* refuse();
          if (seenCallbacks.has(key))
            return yield* hook ? refuse() : reply({ callbackId, accepted: true });
          let acknowledged = false;
          if (hook) {
            if (turn?.interruptRequested || stopping) return yield* refuse();
          } else if (commandGrants.consume(sessionId, callback)) {
            yield* reply({ callbackId, accepted: true });
            acknowledged = true;
            const delivered = yield* Effect.result(
              rpc("callback/result", {
                sessionId,
                result: { callbackId, output: toVibeApprovalCallbackOutput("accept") },
              }),
            );
            if (delivered._tag === "Success") return;
            // A second gate may have closed before the first answer was delivered.
            if (
              isVibeRpcError(delivered.failure.cause) &&
              (delivered.failure.cause.code === "callback_closed" ||
                delivered.failure.cause.code === "not_found")
            )
              return;
          }
          const built = yield* buildPendingCallbackState({
            callback,
            fallbackSessionId: nativeSessionId,
            providerSessionId: input.providerSessionId,
            thread,
            appThreadId: turn?.input.threadId ?? thread.appThreadId ?? input.threadId,
            runId: turn?.input.runId ?? null,
            rootNodeId: turn?.input.rootNodeId ?? null,
            providerTurnId: turn?.providerTurn.id ?? null,
            ordinal: active ? active.nextOrdinal++ : nextBackgroundOrdinal++,
            time: yield* DateTime.now,
            idAllocator,
          }).pipe(
            Effect.catch((error) =>
              Effect.logError("Vibe callback failed", error).pipe(Effect.as(undefined)),
            ),
          );
          if (!built) return yield* acknowledged ? Effect.void : refuse();
          if (hook)
            built.commandHook = {
              requestId: request.id,
              toolCallId: hook.toolCallId,
              forwardable: hook.forwardable,
            };
          else if (!acknowledged) yield* reply({ callbackId, accepted: true });
          if (
            currentRuntimeMode === "approval-required" &&
            built.item.type === "approval_request" &&
            built.item.requestKind === "command" &&
            built.item.options
          ) {
            built.item = {
              ...built.item,
              options: built.item.options.filter(
                ({ decision }) => decision !== "acceptAlways" && decision !== "acceptForSession",
              ),
            };
          }
          pendingCallbacks.set(built.request.id, built);
          seenCallbacks.add(key);
          yield* emit({
            type: "runtime_request.updated",
            driver: VIBE_DRIVER_KIND,
            threadId: built.node.threadId,
            runtimeRequest: built.request,
          });
          yield* emit({ type: "node.updated", driver: VIBE_DRIVER_KIND, node: built.node });
          yield* emit({
            type: "turn_item.updated",
            driver: VIBE_DRIVER_KIND,
            turnItem: built.item,
          });
          yield* updateSession("waiting");
          return;
        }

        const { method, params } = msg.notification;
        if (!nativeSessionId) return;
        const eventSessionId = asString(params.sessionId);
        if (method === "history/entryAdded" && eventSessionId) {
          const entry = asRecord(params.entry);
          if (entry) {
            commandGrants.observe(eventSessionId, entry);
            for (const cb of pendingCallbacks.values()) {
              if (
                cb.sessionId === eventSessionId &&
                cb.commandHook &&
                commandHookEnded(entry, cb.commandHook.toolCallId)
              ) {
                yield* settlePendingCallback(cb, "cancelled", true);
              }
            }
          }
        }
        if (method === "turn/completed" && eventSessionId) {
          const finished = asString(asRecord(params.turn)?.id);
          if (finished) {
            for (const cb of pendingCallbacks.values()) {
              if (
                cb.sessionId === eventSessionId &&
                cb.commandHook &&
                cb.callback.turnId === finished
              )
                yield* settlePendingCallback(cb, "cancelled", true);
            }
            commandGrants.clear(eventSessionId);
          }
        }
        if (
          pendingCallbacks.size > 0 &&
          (method === "history/entryAdded" || method === "history/entryUpdated")
        ) {
          const entry = asRecord(params.entry);
          const id = entry?.id ?? params.entryId;
          for (const cb of pendingCallbacks.values()) {
            if (!id || cb.sessionId !== params.sessionId || cb.callback.id !== id) continue;
            const patch = decodeEntryUpdated(params);
            if (entry) cb.callback = entry;
            else if (Option.isSome(patch))
              cb.callback = applyVibeJsonPatch(cb.callback, patch.value.patch);
            const status = asRecord(cb.callback.state)?.status;
            if (status === "answered" || status === "expired" || status === "cancelled") {
              yield* settlePendingCallback(cb, status === "answered" ? "resolved" : "cancelled");
            }
            break;
          }
        }
        // The reply that reopens a session already covers the background updates sent before it.
        const outdated =
          params.sessionId === nativeSessionId && Number(params.eventId) <= syncedEventId;
        if (method === "session/snapshot") {
          const state = asRecord(params.state);
          const sessionId = asString(params.sessionId);
          if (state && sessionId && !outdated) {
            yield* syncBackground(sessionId, state);
            if (sessionId === nativeSessionId) {
              const goal = readGoal(asRecord(state.session)?.goal ?? null);
              if (Option.isSome(goal)) yield* applyGoal(goal.value);
            }
          }
          return;
        }
        if (params.sessionId !== nativeSessionId) return;
        if (method === "session/updated" && !outdated) {
          const goal = goalUpdate(thread?.goal ?? null, params.patch);
          if (goal !== undefined) yield* applyGoal(goal);
          return;
        }
        if (method === "turn/started" && !outdated) usage.start();
        if (method === "turn/started" && active?.operation === "goal") {
          const id = asString(asRecord(params.turn)?.id);
          if (id && !active.goalTurnId) {
            active.goalTurnId = id;
            yield* goalTurnReady.open;
            active.providerTurn = { ...active.providerTurn, nativeTurnRef: nativeRef(id) };
            yield* emit({
              type: "provider_turn.updated",
              driver: VIBE_DRIVER_KIND,
              threadId: active.input.threadId,
              providerTurn: active.providerTurn,
            });
          }
          return;
        }
        if (method === "runtime/updated") {
          runtimeChanged = true;
          if (outdated) return;
          const model = decodeRuntimeModel(params.runtime);
          if (Option.isSome(model)) usage.select(model.value);
          return;
        }
        if (method === "session/childSessionUpdated") {
          if (outdated) return;
          yield* usage.child(params.childSession, rpc);
          yield* trackChild(params.childSession);
          yield* publishWork();
          return;
        }
        if (method === "history/entryAdded") {
          const parsed = decodeEntryAdded(params);
          if (Option.isNone(parsed)) return;
          const entryId = asString(parsed.value.entry.id);
          if (!entryId) return;
          const { entry, turnId } = parsed.value;
          if (entry.type === "agent_result") {
            yield* trackChild(entry);
            yield* publishWork();
            return;
          }
          const compaction = vibeCompactionStatus(entry);
          if (compaction && completedCompactions.has(entryId)) return;
          if (compaction && !turnId && asRecord(entry.details)?.trigger === "manual") {
            if (active?.operation !== "compact") return;
            active.compactionId = entryId;
          }
          if (compaction) usage.compaction(compaction === "running" || compaction === "completed");
          if (compaction === "completed") {
            if (active?.operation !== "compact") completedCompactions.add(entryId);
            injectedInstructions = [];
          }
          if (!active || (turnId && turnId !== (active.goalTurnId ?? active.nativeId))) return;
          entries.set(entryId, entry);
          yield* publishEntry(active, entry);
          return;
        }
        if (method === "history/entryUpdated") {
          const parsed = decodeEntryUpdated(params);
          if (Option.isNone(parsed)) return;
          const existing = entries.get(parsed.value.entryId);
          if (!existing) return;
          const updated = applyVibeJsonPatch(existing, parsed.value.patch);
          const compaction = vibeCompactionStatus(updated);
          if (compaction === "cancelled" || compaction === "failed") usage.compaction(false);
          if (compaction === "completed") {
            if (active?.operation !== "compact") completedCompactions.add(parsed.value.entryId);
            injectedInstructions = [];
          }
          entries.set(parsed.value.entryId, updated);
          const appendedShellDelta = parsed.value.patch
            .filter(
              (op) =>
                op.op === "append" &&
                op.path === "/state/outputText" &&
                typeof op.value === "string",
            )
            .map((op) => op.value as string)
            .join("");
          if (
            active &&
            (!parsed.value.turnId || parsed.value.turnId === (active.goalTurnId ?? active.nativeId))
          ) {
            yield* publishEntry(
              active,
              updated,
              undefined,
              appendedShellDelta.length > 0 ? appendedShellDelta : undefined,
            );
          }
          return;
        }
        if (method === "turn/completed") {
          const parsed = decodeTurnCompleted(params);
          if (Option.isNone(parsed)) return;
          const vTurn = parsed.value.turn;
          const turn = active;
          if (!turn || (turn.goalTurnId ?? turn.nativeId) !== vTurn.id) return;
          usage.end();
          // Vibe pursues one goal over several turns, with an idle gap between them.
          if (turn.operation === "goal" && thread?.goal?.status === "active") {
            // A length limit or interrupted step need not pause Vibe's goal engine.
            entries.clear();
            turn.entryOrdinals.clear();
            turn.entryStartedAt.clear();
            delete turn.goalTurnId;
            yield* goalTurnReady.close;
            return;
          }
          if (turn.operation === "goal" && turn.interruptRequested)
            return yield* finish(turn, "interrupted");
          yield* finishNative(turn, vTurn);
          return;
        }
        if (method === "turn/retrying") {
          const parsed = decodeTurnRetrying(params);
          if (Option.isNone(parsed) || !active) return;
          const turn = active;
          const time = yield* DateTime.now;
          const retryIndex = turn.retries.length + 1;
          const base = makeBase(turn, `retry:${retryIndex}`, time);
          const failure = makeProviderFailure({
            message: parsed.value.detail,
            quotedFrom: vibeQuoteSource(parsed.value.detail),
            class:
              parsed.value.category === "rate_limited" || parsed.value.category === "unknown"
                ? "provider_error"
                : "transport_error",
            retryable: true,
          });
          const retry: OrchestrationV2ProviderRetry = {
            attempt: retryIndex,
            maxAttempts: null,
            retryDelayMs: null,
          };
          turn.retries.push({
            itemId: base.id,
            nodeId: base.nodeId,
            ordinal: base.ordinal,
            startedAt: time,
            failure,
            retry,
          });
          yield* emit({
            type: "turn_item.updated",
            driver: VIBE_DRIVER_KIND,
            turnItem: makeProviderRetryTurnItem({
              id: base.id,
              driver: VIBE_DRIVER_KIND,
              threadId: turn.input.threadId,
              runId: turn.input.runId,
              nodeId: base.nodeId,
              providerThreadId: turn.input.providerThread.id,
              providerTurnId: turn.providerTurn.id,
              itemOrdinal: base.ordinal,
              status: "running",
              failure,
              retry,
              startedAt: time,
              updatedAt: time,
            }),
            ...(parsed.value.category === "rate_limited" ? { rateLimited: true } : {}),
          });
          return;
        }
        if (method === "session/statsUpdated") {
          const parsed = decodeStatsUpdated(params);
          if (Option.isNone(parsed)) return;
          if (!outdated) yield* usage.record(parsed.value, rpc);
          const contextTokens = parsed.value.stats.contextTokens;
          const contextWindow = parsed.value.contextWindow ?? knownContextWindow;
          if (typeof contextWindow === "number" && contextWindow > 0) {
            knownContextWindow = contextWindow;
          }
          if (typeof contextTokens === "number" && contextTokens >= 0) {
            const contextUsage = {
              usedTokens: contextTokens,
              ...(knownContextWindow ? { maxTokens: knownContextWindow } : {}),
            };
            if (active) {
              const stats = parsed.value.stats;
              active.providerTurn = {
                ...active.providerTurn,
                tokenUsage: {
                  ...contextUsage,
                  ...(stats.lastTurnPromptTokens === undefined
                    ? {}
                    : { inputTokens: stats.lastTurnPromptTokens }),
                  ...(stats.lastTurnCachedTokens === undefined
                    ? {}
                    : { cachedInputTokens: stats.lastTurnCachedTokens }),
                  ...(stats.lastTurnCompletionTokens === undefined
                    ? {}
                    : { outputTokens: stats.lastTurnCompletionTokens }),
                  updatedAt: DateTime.formatIso(yield* DateTime.now),
                },
              };
            }
            if (
              thread?.contextUsage?.usedTokens !== contextTokens ||
              thread.contextUsage.maxTokens !== contextUsage.maxTokens
            )
              yield* updateThread({ contextUsage });
          }
          return;
        }
      });

      // Resume and turn/start may send events before the caller knows which turn owns them.
      const holdEvents = eventPermit.withPermits(1)(
        Effect.sync(() => {
          bufferedEvents ??= [];
        }),
      );
      const drainEvents = Effect.gen(function* () {
        const batch = bufferedEvents;
        bufferedEvents = undefined;
        if (batch) for (const msg of batch) yield* handleInboxMessage(msg);
      });

      const stopSession = Effect.gen(function* () {
        if (broken) return;
        if (nativeSessionId) {
          const stopped = yield* channel
            .request("session/stop", { sessionId: nativeSessionId }, 5_000)
            .pipe(Effect.option);
          if (Option.isSome(stopped) && asRecord(stopped.value)?.closed === true) return;
        }
        yield* channel.close;
      });

      // A server that stopped by itself says why. Otherwise the caller's reason must win over the
      // close that stopping an unresponsive server causes.
      const abandonSession = (reason: string, cause?: unknown) =>
        Effect.sync(unsubClose).pipe(
          Effect.andThen(stopSession),
          Effect.andThen(
            eventPermit.withPermits(1)(
              handleInboxMessage({
                type: "closed",
                reason: new VibeSessionClosedError({
                  detail: knownProviderFailureMessage(cause) ?? reason,
                  cause,
                }),
              }),
            ),
          ),
          Effect.uninterruptible,
        );

      // Left open, a Vibe that stopped answering would fail every later message too.
      const abandonUnresponsive = <A, E extends { readonly cause?: unknown }, R>(
        request: Effect.Effect<A, E, R>,
      ) =>
        Effect.tapError(request, ({ cause }) =>
          isVibeTimeout(cause) ? abandonSession("Vibe stopped answering", cause) : Effect.void,
        );

      yield* Stream.fromQueue(inbox).pipe(
        Stream.runForEach((msg) =>
          eventPermit
            .withPermits(1)(handleInboxMessage(msg))
            .pipe(
              Effect.catchCause((cause) => Effect.logError("Vibe inbox message failed", cause)),
            ),
        ),
        Effect.forkScoped,
      );

      const releaseOwner = () => {
        if (nativeSessionId && owners.get(nativeSessionId)?.rpc === rpc)
          owners.delete(nativeSessionId);
      };
      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          releaseOwner();
          unsubNotif();
          unsubReq();
          unsubClose();
          if (active) {
            yield* finish(active, "cancelled", "Mistral Vibe session closed", "broken");
          }
          for (const cb of pendingCallbacks.values()) yield* settlePendingCallback(cb, "cancelled");
          closed = true;
          yield* Queue.shutdown(inbox);
          yield* Queue.end(events);
        }).pipe(eventPermit.withPermits(1), Effect.andThen(stopSession)),
      );

      const selectionDiffers = (alias?: string, effort?: string) =>
        (alias !== undefined && alias !== session.model) ||
        (effort !== undefined && effort !== currentReasoningEffort);
      const recordModel = (runtime: VibeRuntimeModel) => {
        const { activeModel } = runtime.config;
        session = { ...session, model: activeModel.alias };
        usage.select(runtime);
        currentReasoningEffort = activeModel.thinking;
      };

      const verifyRuntime = Effect.fnUntraced(function* (sessionId: string, mode: RuntimeMode) {
        runtimeChanged = false;
        currentRuntimeMode = undefined;
        const runtime = yield* readRuntime(sessionId, mode);
        // Session model pins can be null until the first turn. The runtime has the active choice.
        recordModel(runtime);
        knownContextWindow = runtime.contextWindow ?? knownContextWindow;
        currentRuntimeMode = mode;
      });

      /** Remembers the settings Vibe loads, unless an edit makes it unclear which ones it read. */
      const trackSettings = Effect.fnUntraced(function* <A, E, R>(load: Effect.Effect<A, E, R>) {
        loadedSettings = undefined;
        const settings = yield* channel.readSettings(cwd);
        const result = yield* load;
        if ((yield* channel.readSettings(cwd)) === settings) loadedSettings = settings;
        return result;
      });

      // Vibe finishes a mode change even after Stop, so Stop waits for its answer. Otherwise the
      // next message could send its own mode first.
      const updateAccessMode = (sessionId: string, mode: RuntimeMode) =>
        rpc("session/approvalPolicy/update", {
          sessionId,
          approvalPolicy: vibeApprovalPolicyForRuntimeMode(mode),
        }).pipe(abandonUnresponsive, Effect.uninterruptible);

      const changeAccessMode = Effect.fnUntraced(function* (
        sessionId: string,
        runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy,
      ) {
        currentRuntimeMode = undefined;
        const update = updateAccessMode(sessionId, runtimePolicy.runtimeMode);
        // Vibe can offer Auto and still refuse it in a session opened in another mode. When the
        // settings or the organization exclude Auto, the text gives that reason instead.
        const refusal = yield* update.pipe(
          Effect.as(undefined),
          Effect.catchIf(
            ({ cause }) =>
              isVibeUserError(cause) &&
              isVibeRpcError(cause.cause) &&
              cause.cause.detail.includes("'smart-approve' is not available"),
            Effect.succeed,
          ),
        );
        if (!refusal) return;
        const { approvalPolicies } = yield* rpc("agents/list", {}).pipe(
          Effect.flatMap(decodeReply(decodePolicies, "Cannot read Vibe access modes")),
        );
        if (!approvalPolicies.some(({ name }) => name === "smart-approve")) return yield* refusal;
        const agentConfig = yield* buildVibeAgentConfig({
          cwd,
          environment,
          mcpSession: yield* mcpSessions.read(thread?.appThreadId ?? input.threadId),
          captain,
          runtimePolicy,
        });
        // Reopening the session in Auto keeps its history and background work. Only the reply
        // reports work that ended meanwhile, and newer events can be read before it. Sub-agents
        // stay in their old mode until the update.
        yield* Effect.gen(function* () {
          yield* holdEvents;
          yield* trackSettings(
            rpc("session/resume", { sessionId, agentConfig }).pipe(
              Effect.flatMap(decodeReply(decodeSessionOpen, "Unexpected Vibe session reply")),
              Effect.flatMap(({ state }) =>
                eventPermit.withPermits(1)(syncBackground(sessionId, state)),
              ),
            ),
          ).pipe(Effect.ensuring(eventPermit.withPermits(1)(drainEvents)));
          yield* update;
        }).pipe(abandonUnresponsive, Effect.uninterruptible);
        if (loadedSettings === undefined) return yield* userError("changed_while_loading");
      });

      const needsCommandHook = (mode: RuntimeMode | undefined) =>
        mode === "approval-required" &&
        !channel.initializeResult.registeredClientHooks?.includes(commandHook.id);

      const syncModelAndPolicy = Effect.fnUntraced(function* (
        selection: ModelSelection | undefined,
        runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy | undefined,
      ) {
        if (!nativeSessionId) return;
        const runtimeMode = runtimePolicy?.runtimeMode;
        if (needsCommandHook(runtimeMode)) return yield* userError("command_approval");
        // Vibe applies edited tool rules at once, but reports the ones it loaded until
        // config/reload, which also refetches remote catalogs. Reload only after an edit.
        if (runtimeMode && runtimeMode !== "full-access") {
          if ((yield* channel.readSettings(cwd)) !== loadedSettings) {
            runtimeChanged = true;
            yield* trackSettings(reloadConfig(nativeSessionId));
            if (loadedSettings === undefined) return yield* userError("changed_while_loading");
          }
        }
        if (runtimePolicy && runtimeMode !== currentRuntimeMode)
          yield* changeAccessMode(nativeSessionId, runtimePolicy);
        if (runtimeMode && (runtimeMode !== currentRuntimeMode || runtimeChanged))
          yield* verifyRuntime(nativeSessionId, runtimeMode);
        if (selection) {
          const { modelAlias, reasoningEffort: effort } = yield* resolveModel(
            selection,
            nativeSessionId,
            session.model,
          );
          if (selectionDiffers(modelAlias, effort)) {
            const runtime = yield* writeModel(nativeSessionId, modelAlias, effort);
            if (!runtime) {
              if (!active) return yield* protocolError("Vibe has not applied the model change yet");
              return;
            }
            recordModel(runtime);
            if (selectionDiffers(modelAlias, effort)) return yield* userError("agent_profile");
          }
        }
      });

      const loadThread = Effect.fnUntraced(function* (
        args: ProviderAdapter.ProviderAdapterEnsureThreadInput,
        resume?: Parameters<ProviderAdapter.ProviderAdapterSessionRuntime["resumeThread"]>[0],
        fork?: {
          readonly sessionId: string;
          readonly source: ProviderAdapter.ProviderAdapterForkThreadInput;
        },
      ) {
        const runtimePolicy = sessionPolicy(args.runtimePolicy);
        const imported = resume?.importedNativeSession;
        if (needsCommandHook(runtimePolicy.runtimeMode))
          return yield* userError("command_approval");
        if (closed || broken) {
          return yield* userError("closed");
        }
        if (active) {
          return yield* protocolError("Cannot switch Mistral Vibe session during an active turn");
        }
        if (
          ProviderAdapter.runtimePolicyEnvironmentKey(runtimePolicy) !==
          ProviderAdapter.runtimePolicyEnvironmentKey(input.runtimePolicy)
        ) {
          const error = protocolError(
            "The Vibe workspace environment changed. Reopen the session.",
          );
          yield* abandonSession(error.detail);
          return yield* error;
        }
        const existing = args.existingProviderThread;
        if (
          existing &&
          (existing.driver !== VIBE_DRIVER_KIND ||
            existing.providerInstanceId !== options.instanceId)
        ) {
          return yield* protocolError("Mistral Vibe thread belongs to another provider instance");
        }
        const requestedId =
          fork?.sessionId ??
          (args.forceNewNativeThread
            ? undefined
            : existing
              ? (existing.nativeThreadRef?.nativeId ?? undefined)
              : input.initialNativeThreadId);

        if (
          thread &&
          !args.forceNewNativeThread &&
          !(existing?.nativeMetadata?.needsHistoryReplay && !existing.nativeThreadRef) &&
          (!requestedId || requestedId === nativeSessionId) &&
          thread.appThreadId === args.threadId
        ) {
          if (!restartLoad && !resume)
            yield* syncModelAndPolicy(args.modelSelection, runtimePolicy);
          return thread;
        }
        if (restartLoad)
          return yield* protocolError("A resumed Vibe turn is waiting for its T3 run");
        const agentConfig = yield* buildVibeAgentConfig({
          cwd,
          environment,
          mcpSession: yield* mcpSessions.read(args.threadId),
          captain,
          runtimePolicy,
        });
        const { modelAlias, reasoningEffort, deferred } = yield* resolveModel(
          requestedId ? undefined : args.modelSelection,
        );

        const open = requestedId
          ? rpc("session/resume", {
              sessionId: requestedId,
              agentConfig,
              ...(resume?.restartContinuationRunId ? { historyLimit: 500 } : {}),
              // Resume a suspended goal once through goal/set. Replaying its unfinished step
              // here would start another model call before T3 can bind the continuation.
              ...(!imported && (!resume?.restartNativeTurnId || existing?.goal?.status === "active")
                ? { interruptLeftTurn: true }
                : {}),
            })
          : rpc("session/start", {
              agentConfig,
              ...(modelAlias ? { model: modelAlias } : {}),
              ...(reasoningEffort ? { reasoningEffort } : {}),
              sessionOnly: true,
            });
        const opened = yield* trackSettings(
          open.pipe(
            Effect.flatMap(decodeReply(decodeSessionOpen, "Unexpected Vibe session reply")),
          ),
        );

        if (requestedId && opened.state.session.id !== requestedId)
          return yield* protocolError("Vibe resumed a different session");
        if (fork && opened.state.session.cwd !== cwd)
          return yield* protocolError("Vibe opened the copied conversation in a different folder");
        const status = opened.state.session.status;
        const running = status?.type === "running" || status?.type === "blocked";
        if (running && imported) {
          nativeSessionId = undefined;
          return yield* protocolError("The Vibe session already has an active turn");
        }
        releaseOwner();
        const openedId = opened.state.session.id;
        nativeSessionId = openedId;
        usage.open(opened.state.session);
        completedCompactions.clear();
        for (const entry of opened.state.history ?? []) {
          if (vibeCompactionStatus(entry) === "running") usage.compaction(true);
          if (typeof entry.id === "string" && vibeCompactionStatus(entry) === "completed")
            completedCompactions.add(entry.id);
        }
        owners.set(nativeSessionId, {
          threadId: args.threadId,
          rpc,
          commands,
          canCopy: () =>
            nativeSessionId === openedId &&
            !closed &&
            !broken &&
            !stopping &&
            !active &&
            !restartLoad,
        });
        thread = undefined;
        injectedInstructions = [];
        currentRuntimeMode = undefined;
        syncedEventId = Number.NaN;
        yield* Effect.gen(function* () {
          // A failed resume makes T3 replace the thread. Check before sending the next prompt.
          if (requestedId && resume) return;
          // Vibe can still have this session open, with sub-agents in the old mode.
          if (requestedId) yield* updateAccessMode(requestedId, runtimePolicy.runtimeMode);
          yield* verifyRuntime(opened.state.session.id, runtimePolicy.runtimeMode);
          if (requestedId) return;
          if (selectionDiffers(modelAlias, reasoningEffort)) {
            const resolved = yield* resolveModel(
              args.modelSelection,
              nativeSessionId,
              session.model,
            );
            if (selectionDiffers(resolved.modelAlias, reasoningEffort))
              return yield* userError("agent_profile");
          }
          if (deferred) yield* syncModelAndPolicy(args.modelSelection, undefined);
        }).pipe(
          Effect.onError((cause) =>
            abandonSession("Could not verify Vibe runtime settings", cause),
          ),
        );
        liveChildren.clear();
        children.clear();
        processes.clear();
        entries.clear();
        // Vibe can resume the interrupted turn before T3 starts its continuation run.
        // Hold its events until that run has a subscriber and a distinct provider-turn ID.
        // Vibe suspends goals on shutdown. A completed step is not the end of the goal.
        const savedGoal = opened.state.session.goal;
        resumeGoalRun =
          existing?.goal?.status === "active" &&
          savedGoal?.status === "paused" &&
          savedGoal.statusReason === "suspended" &&
          savedGoal.objective === existing.goal.objective
            ? resume?.restartContinuationRunId
            : undefined;
        if (requestedId && resume?.restartContinuationRunId && !resumeGoalRun) {
          const expected = resume.restartNativeTurnId;
          const completed =
            !running && expected
              ? opened.state.turns?.find(
                  (t) =>
                    t.sessionId === requestedId && t.id === expected && t.status === "completed",
                )
              : undefined;
          const nativeId = running ? status.activeTurnId : completed?.id;
          // An unsafe live turn falls through to the same interrupt as any unclaimed turn.
          const canAdopt =
            !running ||
            (yield* Effect.result(verifyRuntime(requestedId, runtimePolicy.runtimeMode)))._tag ===
              "Success";
          if (nativeId && nativeId === expected && canAdopt) {
            const history = yield* readVibeHistory(rpc, requestedId, {
              state: opened.state,
              turnId: nativeId,
            }).pipe(
              Effect.onError((cause) => abandonSession("Cannot read the resumed Vibe turn", cause)),
            );
            for (const entry of history) {
              const id = asString(entry.id);
              if (id && entry.turnId === nativeId) entries.set(id, entry);
            }
            if (completed?.finalAnswer) {
              const last = [...entries.values()].findLast(
                (e) => e.type !== "notice" && e.type !== "checkpoint" && e.type !== "agent_result",
              );
              const reply =
                last?.type === "message" &&
                last.role === "assistant" &&
                asRecord(last.outcome)?.type !== "discarded"
                  ? last
                  : undefined;
              const id = asString(reply?.id) ?? `final:${nativeId}`;
              entries.set(id, {
                ...reply,
                id,
                type: "message",
                role: "assistant",
                generationStatus: "completed",
                content: [{ type: "text", text: completed.finalAnswer }],
              });
            }
            for (const id of resume.restartCompletedItemIds ?? []) entries.delete(id);
            restartLoad = {
              runId: resume.restartContinuationRunId,
              sessionId: requestedId,
              nativeId,
              completed,
            };
          }
        }
        if (!restartLoad && running) {
          if (!status.activeTurnId) {
            yield* abandonSession("Vibe did not identify its active turn");
            return yield* protocolError("The Vibe session already has an active turn");
          }
          yield* interrupt(nativeSessionId, status.activeTurnId).pipe(
            Effect.onError((cause) =>
              abandonSession("Failed to interrupt the previous Vibe turn", cause),
            ),
          );
        }
        if (requestedId && !restartLoad && !resume) {
          yield* syncModelAndPolicy(args.modelSelection, runtimePolicy);
        }
        // Vibe drops, for the whole session, MCP tools it finds while the first input creates its
        // agent. Without an answer in time, the message still goes out.
        if (!requestedId)
          yield* rpc(
            "session/ready/wait",
            { sessionId: nativeSessionId, integrations: true },
            5_000,
          ).pipe(
            Effect.catchIf(
              ({ cause }) => isVibeTimeout(cause),
              () => Effect.void,
            ),
          );

        const ts = yield* DateTime.now;
        thread = existing
          ? {
              ...existing,
              ...(!requestedId && existing.nativeMetadata?.needsHistoryReplay
                ? { nativeMetadata: {} }
                : {}),
              providerSessionId: input.providerSessionId,
              nativeThreadRef: nativeRef(nativeSessionId),
              status: "idle",
              updatedAt: ts,
            }
          : {
              id:
                fork?.source.targetProviderThreadId ??
                idAllocator.derive.providerThread({
                  driver: VIBE_DRIVER_KIND,
                  nativeThreadId: `${options.instanceId}:${nativeSessionId}`,
                }),
              driver: VIBE_DRIVER_KIND,
              providerInstanceId: options.instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: args.threadId,
              ownerNodeId: fork?.source.ownerNodeId ?? null,
              nativeThreadRef: nativeRef(nativeSessionId),
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: fork
                ? {
                    providerThreadId: fork.source.sourceProviderThread.id,
                    ...(fork.source.providerTurnId
                      ? { providerTurnId: fork.source.providerTurnId }
                      : {}),
                  }
                : null,
              pendingBackgroundTasks: [],
              contextUsage: null,
              nativeMetadata: {},
              goal: null,
              createdAt: ts,
              updatedAt: ts,
            };

        const loadedGoal = readGoal(opened.state.session.goal ?? null);
        if (Option.isSome(loadedGoal)) thread = { ...thread, goal: loadedGoal.value };
        yield* syncBackground(nativeSessionId, opened.state, true);
        yield* updateSession("ready");
        return thread;
      });

      const ensureOpen = (...args: Parameters<typeof loadThread>) =>
        Effect.acquireUseRelease(
          holdEvents,
          () => loadThread(...args),
          () =>
            eventPermit.withPermits(1)(
              Effect.suspend(() => (restartLoad ? Effect.void : drainEvents)),
            ),
        );

      const validateThread = (candidate: OrchestrationV2ProviderThread) =>
        thread !== undefined &&
        nativeSessionId !== undefined &&
        candidate.id === thread.id &&
        candidate.driver === VIBE_DRIVER_KIND &&
        candidate.providerInstanceId === options.instanceId;

      const attachTurn = Effect.fnUntraced(function* (
        turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        nativeId: string,
        recovered?: NonNullable<typeof restartLoad>,
        operation?: ActiveTurn["operation"],
      ) {
        const identity = recovered ? nativeId + ":restart:" + turnInput.attemptId : nativeId;
        const startedAt = yield* DateTime.now;
        const providerTurn: OrchestrationV2ProviderTurn = {
          id: idAllocator.derive.providerTurn({
            driver: VIBE_DRIVER_KIND,
            nativeTurnId: `${options.instanceId}:${nativeSessionId}:${identity}`,
          }),
          providerThreadId: turnInput.providerThread.id,
          nodeId: turnInput.rootNodeId,
          runAttemptId: turnInput.attemptId,
          nativeTurnRef: operation ? null : nativeRef(nativeId),
          ordinal: turnInput.providerTurnOrdinal,
          status: "running",
          startedAt,
          completedAt: null,
        };
        const turn: ActiveTurn = {
          input: turnInput,
          providerTurn,
          nativeId,
          ...(operation ? { operation } : {}),
          done: yield* Deferred.make<void>(),
          entryOrdinals: new Map(),
          entryStartedAt: new Map(),
          retries: [],
          pendingSteers: [],
          nextOrdinal: Math.max(nextBackgroundOrdinal, turnInput.providerTurnOrdinal * 100 + 1),
          interruptRequested: false,
        };

        yield* eventPermit.withPermits(1)(
          Effect.gen(function* () {
            thread = {
              ...turnInput.providerThread,
              goal: thread?.goal ?? null,
              pendingBackgroundTasks: thread?.pendingBackgroundTasks ?? [],
            };
            active = turn;
            if (operation === "goal") yield* goalTurnReady.close;
            restartLoad = undefined;
            yield* emit({
              type: "provider_turn.updated",
              driver: VIBE_DRIVER_KIND,
              threadId: turnInput.threadId,
              providerTurn,
            });
            yield* updateThread({
              status: "active",
              firstRunOrdinal: thread.firstRunOrdinal ?? turnInput.runOrdinal,
              lastRunOrdinal: turnInput.runOrdinal,
            });
            yield* updateSession("running");
            if (recovered) {
              for (const entry of entries.values()) yield* publishEntry(turn, entry);
            }
            yield* drainEvents;
            if (active === turn && recovered?.completed)
              yield* finishNative(turn, recovered.completed);
          }),
        );
        return turn;
      });

      const compact = Effect.fn("VibeAdapter.compact")(function* (
        turn: ActiveTurn,
        sessionId: string,
      ) {
        const result = yield* rpc("session/compact", { sessionId }, 300_000).pipe(
          Effect.flatMap(decodeReply(decodeCompaction, "Invalid Vibe compaction response")),
          abandonUnresponsive,
          Effect.result,
        );
        yield* eventPermit.withPermits(1)(
          Effect.gen(function* () {
            if (active !== turn || (turn.interruptRequested && result._tag === "Failure")) return;
            if (result._tag === "Failure") {
              usage.compaction(false);
              const cause = result.failure.cause;
              const limit = isVibeRpcError(cause)
                ? vibeLimitKind({
                    code: cause.code ?? null,
                    details: cause.data,
                    message: cause.detail,
                  })
                : undefined;
              return yield* finish(turn, "failed", result.failure.detail, "reusable", limit);
            }
            if (result.success.state.session.id !== sessionId)
              return yield* finish(turn, "failed", "Vibe compacted a different session");
            // The response can arrive before the inbox processes the last checkpoint event.
            const checkpoint = result.success.state.history?.findLast(
              (entry) => vibeCompactionStatus(entry) !== undefined,
            );
            const id = asString(checkpoint?.id);
            if (
              !checkpoint ||
              !id ||
              completedCompactions.has(id) ||
              (turn.compactionId && id !== turn.compactionId) ||
              vibeCompactionStatus(checkpoint) !== "completed"
            )
              return yield* finish(turn, "failed", "Vibe did not confirm compaction");
            completedCompactions.add(id);
            if (entries.get(id)?.generationStatus !== "completed") {
              entries.set(id, checkpoint);
              yield* publishEntry(turn, checkpoint);
            }
            injectedInstructions = [];
            yield* finish(turn, "completed");
          }),
        );
      });

      const startTurnInternal = Effect.fnUntraced(function* (
        turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        setOffered: (offered: boolean) => void,
        compacting: boolean,
      ) {
        if (!validateThread(turnInput.providerThread) || broken || closed) {
          return yield* protocolError("Mistral Vibe thread is not attached to this session");
        }
        if (active) {
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: VIBE_DRIVER_KIND,
            detail: "Mistral Vibe already has an active turn; steer or queue instead",
            reason: "previous_turn_active",
          });
        }
        // Ownership changes before Vibe accepts the prompt, including on refusal.
        if (thread) thread = { ...thread, lastRunOrdinal: turnInput.runOrdinal };
        if (restartLoad) {
          if (restartLoad.runId !== turnInput.runId || restartLoad.sessionId !== nativeSessionId) {
            return yield* protocolError("A different T3 run owns this resumed Vibe turn");
          }
          setOffered(true);
          yield* attachTurn(turnInput, restartLoad.nativeId, restartLoad);
          return;
        }
        yield* syncModelAndPolicy(turnInput.modelSelection, sessionPolicy(turnInput.runtimePolicy));
        if (compacting) {
          if (input.requireExistingSession && !turnInput.nativeThreadHasTurns)
            return yield* protocolError(
              "Send a message before compacting an imported Vibe session",
            );
          if (children.size) yield* refreshChildProcesses(children.keys());
          if (liveChildren.size || processes.size || pendingCallbacks.size)
            return yield* protocolError("Stop background work before compacting Vibe");
          if (turnInput.onPromptOffer) yield* turnInput.onPromptOffer;
          setOffered(true);
          const turn = yield* attachTurn(
            turnInput,
            `compact:${turnInput.runId}`,
            undefined,
            "compact",
          );
          usage.compaction(true);
          // session/compact answers only when finished. Stop must be free to close this server.
          yield* compact(turn, nativeSessionId!).pipe(
            Effect.forkIn(sessionScope, { startImmediately: true }),
          );
          return;
        }
        const mcpSession = yield* mcpSessions.read(turnInput.threadId);
        const hasT3Mcp = mcpSession !== undefined && !captain;
        // Compared one by one, so a model change does not repeat the long tool guidance.
        const instructions = [
          buildRuntimeInstructions({
            agentFeedback: hasT3Mcp ? (turnInput.agentFeedback ?? "off") : "off",
            harness: "Mistral Vibe",
            model: session.model ?? undefined,
            reasoningEffort: currentReasoningEffort,
            runtimePolicy: turnInput.runtimePolicy,
            pullRequestLinking: !captain,
          }),
          t3OrchestrationSystemPrompt(
            hasT3Mcp,
            mcpSession?.capabilities?.has("device") === true,
            mcpSession?.capabilities?.has("preview") === true,
          ) ?? "",
        ];

        const { message, inlineContextLength = 0 } = turnInput;
        const handoff = message.text.slice(0, inlineContextLength);
        const goalCommand =
          resumeGoalRun === turnInput.runId
            ? ({ type: "resume" } as const)
            : parseGoalCommand(
                {
                  ...message,
                  text: message.text.slice(inlineContextLength),
                },
                "vibe",
              );
        if (captain && (goalCommand?.type === "set" || goalCommand?.type === "resume"))
          return yield* protocolError("A captain cannot start a Vibe goal");
        const blocks = yield* buildVibeContentBlocks({
          message: { ...message, text: message.text.slice(inlineContextLength) },
          providerHost,
          fileSystem,
        });
        const changed = instructions.filter((text, index) => text !== injectedInstructions[index]);
        const context = [...changed, handoff].filter(Boolean).join("\n\n");
        const offer = Effect.gen(function* () {
          if (turnInput.onPromptOffer) yield* turnInput.onPromptOffer;
          setOffered(true);
        });
        if (handoff) yield* offer;
        if (context) {
          yield* rpc("session/context/inject", {
            sessionId: nativeSessionId!,
            input: [{ type: "text", text: context }],
            asMessage: false,
          }).pipe(
            Effect.tapError((e) =>
              Effect.sync(() => {
                if (wasRefused(e.cause)) setOffered(false);
              }),
            ),
          );
          injectedInstructions = instructions;
        }
        if (!handoff) yield* offer;

        if (goalCommand) {
          yield* Effect.uninterruptibleMask((restore) =>
            Effect.gen(function* () {
              yield* holdEvents;
              const result = yield* Effect.exit(
                restore(manageGoal(goalCommand, nativeSessionId!, rpc)),
              );
              if (Exit.isFailure(result)) {
                yield* eventPermit.withPermits(1)(drainEvents);
                const error = Option.getOrUndefined(Cause.findErrorOption(result.cause))?.cause;
                if (wasRefused(error)) {
                  if (!handoff) setOffered(false);
                } else if (goalCommand.type === "set" || goalCommand.type === "resume") {
                  yield* abandonSession("Vibe did not confirm the goal change", result.cause);
                }
                return yield* Effect.failCause(result.cause);
              }
              resumeGoalRun = undefined;
              const goal = Option.getOrNull(readGoal(result.value));
              const follow = goal?.status === "active" && goalCommand.type !== "show";
              if (thread) thread = { ...thread, goal };
              const turn = yield* attachTurn(
                turnInput,
                `goal:${turnInput.runId}`,
                undefined,
                follow ? "goal" : "control",
              );
              if (!follow) {
                yield* eventPermit.withPermits(1)(
                  Effect.gen(function* () {
                    if (active !== turn) return;
                    const time = yield* DateTime.now;
                    yield* emit({
                      type: "turn_item.updated",
                      driver: VIBE_DRIVER_KIND,
                      turnItem: {
                        ...makeBase(turn, "goal", time),
                        nodeId: turnInput.rootNodeId,
                        type: "system_notice",
                        title: "Vibe goal",
                        status: "completed",
                        message: goal
                          ? `${goal.status} · ${goal.objective}`
                          : goalCommand.type === "clear"
                            ? "Goal cleared."
                            : "No goal is set.",
                        completedAt: time,
                      },
                    });
                    yield* finish(turn, "completed");
                  }),
                );
              }
            }),
          );
          return;
        }
        const start = rpc("turn/start", {
          sessionId: nativeSessionId!,
          message: blocks,
          clientUserMessageId: turnInput.message.messageId,
        }).pipe(Effect.flatMap(decodeReply(decodeTurnStart, "Invalid turn/start response")));
        yield* Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            yield* holdEvents;
            const result = yield* Effect.exit(restore(start));
            if (Exit.isFailure(result)) {
              yield* eventPermit.withPermits(1)(drainEvents);
              const error = Option.getOrUndefined(Cause.findErrorOption(result.cause))?.cause;
              if (!wasRefused(error))
                yield* abandonSession("Vibe did not confirm the turn start", result.cause);
              else if (!handoff) setOffered(false);
              return yield* Effect.failCause(result.cause);
            }
            yield* attachTurn(turnInput, result.value.turn.id);
          }),
        );
      });

      const startTurn = (args: ProviderAdapter.ProviderAdapterTurnInput, compacting: boolean) =>
        Effect.suspend(() => {
          let offered = false;
          return startTurnInternal(
            args,
            (value) => {
              offered = value;
            },
            compacting,
          ).pipe(
            abandonUnresponsive,
            changeThread,
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: VIBE_DRIVER_KIND,
                  threadId: args.threadId,
                  providerThreadId: args.providerThread.id,
                  runId: args.runId,
                  ...(!offered ? { refusedBeforePrompt: true } : {}),
                  cause,
                }),
            ),
          );
        });

      const snapshot = (
        current: OrchestrationV2ProviderThread,
        history: ReadonlyArray<Record<string, unknown>>,
      ) =>
        DateTime.now.pipe(
          Effect.map((time) =>
            vibeThreadSnapshot({
              time,
              history,
              current,
              fallbackThreadId: input.threadId,
              instanceId: options.instanceId,
              idAllocator,
              runtimeRequests: [...pendingCallbacks.values()].map((entry) => entry.request),
            }),
          ),
        );

      const processEnded = (status: unknown) =>
        status === "completed" ||
        status === "stopped" ||
        status === "failed" ||
        status === "orphaned";

      // When an RPC is unavailable, wait for a terminal snapshot within the same Stop deadline.
      const waitForExit = Effect.fnUntraced(function* (pending: () => boolean) {
        while (pending()) {
          yield* workChanged.close;
          if (pending()) yield* workChanged.await;
        }
      });

      const needsStopConfirmation = (code: string | undefined) =>
        code === "not_found" || code === "conflict" || code === "internal_error";

      const stopProcess = Effect.fnUntraced(function* (processId: string) {
        const owner = processes.get(processId);
        if (!owner) return;
        const result = yield* Effect.result(
          rpc("session/backgroundProcess/stop", { sessionId: owner.sessionId, processId }),
        );
        if (result._tag === "Failure") {
          const cause = result.failure.cause;
          if (isVibeRpcError(cause) && cause.code === "method_not_found")
            return yield* waitForExit(() => processes.has(processId));
          if (!isVibeRpcError(cause) || !needsStopConfirmation(cause.code))
            return yield* result.failure;
          // A natural exit can race Stop. Only a fresh snapshot can confirm it.
          const snapshot = yield* readProcesses(owner.sessionId);
          if (
            !snapshot ||
            snapshot.some((p) => p.processId === processId && !processEnded(p.status))
          )
            return yield* waitForExit(() => processes.has(processId));
        } else {
          const stopped = asRecord(result.success);
          if (stopped?.processId === processId && stopped.status === "running")
            return yield* waitForExit(() => processes.has(processId));
          if (stopped?.processId !== processId || !processEnded(stopped.status))
            return yield* protocolError("Vibe did not confirm stopping a background process");
        }
        yield* eventPermit.withPermits(1)(
          Effect.suspend(() => {
            processes.delete(processId);
            return publishWork();
          }),
        );
      });

      const interruptTimeout = (
        args: ProviderAdapter.ProviderAdapterInterruptInput,
        timeoutMs: number,
      ) =>
        new ProviderAdapter.ProviderAdapterInterruptTimeoutError({
          driver: VIBE_DRIVER_KIND,
          providerThreadId: args.providerThread.id,
          providerTurnId: args.providerTurnId,
          timeoutMs,
        });

      const hasChildWork = (sessionId: string) =>
        liveChildren.size > 0 ||
        [...pendingCallbacks.values()].some((cb) => cb.sessionId !== sessionId);

      const stopChildren = Effect.fnUntraced(function* (
        sessionId: string,
        args: ProviderAdapter.ProviderAdapterInterruptInput,
      ) {
        if (!hasChildWork(sessionId)) return;
        const stopped = asRecord(
          yield* rpc("session/subagents/interrupt", { sessionId, reason: "Stopped by the user" }),
        );
        if (!Array.isArray(stopped?.results))
          return yield* protocolError("Missing Vibe subagent interruption results");
        const interrupted = new Set<string>();
        for (const raw of stopped.results) {
          const result = asRecord(raw);
          const id = asString(result?.sessionId);
          if (id && result?.outcome === "interrupted") interrupted.add(id);
          else if (result?.outcome !== "notRunning")
            return yield* protocolError("Vibe did not confirm stopping its subagents");
        }
        const timeoutMs = Math.min(10_000, interruptTimeoutMs);
        const wait = asRecord(yield* rpc("session/subagents/wait", { sessionId, timeoutMs }));
        if (wait?.settled === false) return yield* interruptTimeout(args, timeoutMs);
        if (wait?.settled !== true) return yield* protocolError("Missing Vibe subagent status");
        yield* eventPermit.withPermits(1)(
          Effect.gen(function* () {
            for (const id of liveChildren) {
              const type = interrupted.has(id) ? "cancelled" : "idle";
              yield* trackChild({ id, status: { type } });
            }
            for (const cb of pendingCallbacks.values()) {
              if (cb.sessionId !== sessionId) yield* settlePendingCallback(cb, "cancelled");
            }
            yield* publishWork();
          }),
        );
      });

      const runtime: ProviderAdapter.ProviderAdapterSessionRuntime = {
        instanceId: options.instanceId,
        driver: VIBE_DRIVER_KIND,
        providerSessionId: input.providerSessionId,
        get providerSession() {
          return session;
        },
        reportsSteerAcceptance: true,
        sessionOwnsBackgroundWork: true,
        backgroundTasksEndWithProcess: true,
        hasPendingBackgroundWork: Effect.sync(
          () => processes.size > 0 || liveChildren.size > 0 || pendingCallbacks.size > 0,
        ),
        hasPendingBackgroundWorkForThread: (candidate, probe) =>
          Effect.sync(
            () =>
              validateThread(candidate) &&
              (processes.size > 0 || (probe?.includeSubagents === true && liveChildren.size > 0)),
          ),
        backgroundTaskProbeAfterStop: () =>
          Effect.sync(() => {
            const remaining = new Set([...processes.keys(), ...liveChildren]);
            return (id) => remaining.has(id);
          }),
        canResumeAfterRestart: true,
        idleTimeoutMs: options.idleTimeoutMs ?? VIBE_IDLE_TIMEOUT_MS,
        events: Stream.fromQueue(events),
        getModelContextWindow: (selection) =>
          options.getContextWindow?.(selection.model) ?? knownContextWindow,
        ensureThread: (args) =>
          ensureOpen(args).pipe(
            abandonUnresponsive,
            changeThread,
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterEnsureThreadError({
                  driver: VIBE_DRIVER_KIND,
                  threadId: args.threadId,
                  cause,
                }),
            ),
          ),
        resumeThread: (args) =>
          ensureOpen(
            {
              threadId: args.threadId ?? args.providerThread.appThreadId ?? input.threadId,
              modelSelection: args.modelSelection ?? input.modelSelection,
              runtimePolicy: args.runtimePolicy ?? input.runtimePolicy,
              existingProviderThread: args.providerThread,
            },
            args,
          ).pipe(
            abandonUnresponsive,
            changeThread,
            Effect.mapError((cause) => {
              const error = cause.cause;
              // T3 replaces the session after any other error, and its native history with it.
              if (isVibeUserError(error))
                return new ProviderAdapter.ProviderAdapterThreadInUseError({
                  driver: VIBE_DRIVER_KIND,
                  providerThreadId: args.providerThread.id,
                  detail: error.message,
                  cause,
                });
              return new ProviderAdapter.ProviderAdapterResumeThreadError({
                driver: VIBE_DRIVER_KIND,
                providerSessionId: input.providerSessionId,
                providerThreadId: args.providerThread.id,
                cause,
              });
            }),
          ),
        retryRestartLoad: ({ providerThread, runId, retryRunId }) =>
          Effect.sync(() => {
            if (resumeGoalRun === runId && validateThread(providerThread))
              resumeGoalRun = retryRunId;
            if (restartLoad?.runId === runId && validateThread(providerThread))
              restartLoad.runId = retryRunId;
          }),
        endRestartLoad: Effect.fn("VibeAdapter.endRestartLoad")(function* ({
          providerThread,
          runId,
        }) {
          const load = restartLoad;
          if (resumeGoalRun === runId && validateThread(providerThread)) resumeGoalRun = undefined;
          if (!load || load.runId !== runId || !validateThread(providerThread)) return;
          const release = eventPermit.withPermits(1)(
            Effect.gen(function* () {
              restartLoad = undefined;
              entries.clear();
              yield* drainEvents;
            }),
          );
          if (load.completed) return yield* release;
          yield* interrupt(load.sessionId, load.nativeId).pipe(
            Effect.onError((cause) =>
              abandonSession("Vibe did not confirm interruption of a resumed turn", cause),
            ),
            Effect.ignore,
            Effect.andThen(release),
          );
        }, changeThread),
        injectHistory: Effect.fn("VibeAdapter.injectHistory")(
          function* (args) {
            if (
              !validateThread(args.providerThread) ||
              active ||
              broken ||
              closed ||
              args.providerThread.nativeThreadRef?.nativeId !== nativeSessionId
            )
              return yield* protocolError("Cannot deliver history to this Vibe session");
            yield* rpc("session/context/inject", {
              sessionId: nativeSessionId,
              input: [{ type: "text", text: renderHistory(args.messages, args.context) }],
              asMessage: false,
            });
            return true;
          },
          abandonUnresponsive,
          changeThread,
        ),
        startTurn: (args) => startTurn(args, false),
        compactThread: (args) => startTurn(args, true),
        steerTurn: Effect.fn("VibeAdapter.steerTurn")(
          function* (args) {
            const turn = active;
            if (
              !turn ||
              turn.providerTurn.id !== args.providerTurnId ||
              !validateThread(args.providerThread)
            ) {
              return yield* protocolError("This Mistral Vibe turn cannot be steered");
            }
            const messageId = args.message.messageId;
            if (args.modelSelection) {
              yield* syncModelAndPolicy(args.modelSelection, undefined);
            }
            const blocks = yield* buildVibeContentBlocks({
              message: args.message,
              providerHost,
              fileSystem,
            });
            const declined = new ProviderAdapter.ProviderAdapterSteerDeclinedError({
              driver: VIBE_DRIVER_KIND,
              providerThreadId: args.providerThread.id,
              providerTurnId: args.providerTurnId,
            });
            const steer = { messageId, runId: args.runId, threadId: args.threadId };
            if (turn.operation === "goal" && !turn.goalTurnId)
              yield* goalTurnReady.await.pipe(Effect.timeoutOption("5 seconds"));
            const expectedTurnId = turn.operation ? turn.goalTurnId : turn.nativeId;
            if (!expectedTurnId) return yield* declined;
            // The matching history entry can arrive before the RPC response.
            yield* eventPermit.withPermits(1)(
              Effect.gen(function* () {
                if (active !== turn || turn.interruptRequested) return yield* declined;
                turn.pendingSteers.push(steer);
                yield* emit({
                  type: "steer.updated",
                  driver: VIBE_DRIVER_KIND,
                  ...steer,
                  status: "pending",
                });
              }),
            );
            yield* channel
              .request(
                "turn/steer",
                {
                  sessionId: nativeSessionId!,
                  expectedTurnId,
                  message: blocks,
                  clientUserMessageId: messageId,
                  idempotencyKey: messageId,
                },
                options.requestTimeoutMs ?? 30_000,
              )
              .pipe(
                Effect.mapError((error) =>
                  error.code === "stale_turn" ||
                  error.code === "not_steerable" ||
                  error.code === "conflict"
                    ? declined
                    : error,
                ),
                Effect.flatMap(decodeTurnSteer),
                Effect.filterOrFail(
                  (result) => result.accepted,
                  () => declined,
                ),
                Effect.onError(() =>
                  eventPermit.withPermits(1)(
                    Effect.gen(function* () {
                      const index = turn.pendingSteers.indexOf(steer);
                      if (index < 0) return;
                      turn.pendingSteers.splice(index, 1);
                      yield* emit({
                        type: "steer.updated",
                        driver: VIBE_DRIVER_KIND,
                        ...steer,
                        status: "cancelled",
                      });
                    }),
                  ),
                ),
              );
          },
          (effect, args) =>
            effect.pipe(
              commands.withPermits(1),
              Effect.mapError((cause) =>
                cause._tag === "ProviderAdapterSteerDeclinedError"
                  ? cause
                  : new ProviderAdapter.ProviderAdapterSteerRunError({
                      driver: VIBE_DRIVER_KIND,
                      providerThreadId: args.providerThread.id,
                      providerTurnId: args.providerTurnId,
                      cause,
                    }),
              ),
            ),
        ),
        applyModelSelection: Effect.fn("VibeAdapter.applyModelSelection")(
          function* (args) {
            if (!validateThread(args.providerThread)) {
              return yield* protocolError("Model selection targets another Mistral Vibe thread");
            }
            yield* syncModelAndPolicy(args.modelSelection, undefined);
          },
          (effect) => effect.pipe(commands.withPermits(1)),
        ),
        applyThreadTitle: Effect.fn("VibeAdapter.applyThreadTitle")(
          function* (args) {
            if (!validateThread(args.providerThread)) {
              return yield* protocolError("Title update targets another Mistral Vibe thread");
            }
            yield* rpc("session/rename", {
              sessionId: nativeSessionId!,
              title: args.title,
            }).pipe(Effect.asVoid);
          },
          (effect) => effect.pipe(commands.withPermits(1)),
        ),
        interruptTurn: Effect.fn("VibeAdapter.interruptTurn")(
          function* (args) {
            const turn = active;
            const sessionId = nativeSessionId;
            if (
              !sessionId ||
              !validateThread(args.providerThread) ||
              (turn ? turn.providerTurn.id !== args.providerTurnId : !args.requestRuntimeRestart)
            ) {
              return yield* protocolError("This Mistral Vibe turn is no longer active");
            }
            if (turn) turn.interruptRequested = true;
            if (turn?.operation === "compact") {
              stoppingCompaction = true;
              yield* stopSession.pipe(Effect.ensuring(channel.close));
              return yield* Deferred.await(turn.done);
            }
            const stopTurn = Effect.gen(function* () {
              if (!turn) return;
              if (turn.operation === "goal") {
                const paused = yield* pauseGoal(sessionId, rpc).pipe(
                  Effect.onError((cause) =>
                    abandonSession("Vibe did not confirm stopping the goal", cause),
                  ),
                );
                yield* eventPermit.withPermits(1)(
                  Effect.gen(function* () {
                    if (active !== turn) return;
                    yield* applyGoal(paused.goal);
                    if (!paused.turnId) yield* finish(turn, "interrupted");
                    else turn.goalTurnId = paused.turnId;
                  }),
                );
                if (paused.turnId && active === turn) yield* interrupt(sessionId, paused.turnId);
              } else yield* interrupt(sessionId, turn.nativeId);
              yield* Deferred.await(turn.done);
            });
            if (!args.requestRuntimeRestart) return yield* stopTurn;

            // A late terminal event must not delay sending Stop to the other sessions.
            const stopAll = Effect.fnUntraced(function* (foreground: typeof stopTurn) {
              const results = yield* Effect.all(
                [
                  foreground,
                  ...Array.from(processes.keys(), (id) => stopProcess(id)),
                  stopChildren(sessionId, args),
                ],
                { concurrency: "unbounded", mode: "result" },
              );
              // Preserve Force stop even if another command failed first.
              const errors = results.flatMap((r) => (r._tag === "Failure" ? [r.failure] : []));
              const timeout = errors.find((e) => e._tag === "ProviderAdapterInterruptTimeoutError");
              if (timeout) return yield* timeout;
              if (errors.some((error) => isVibeTimeout(error.cause)))
                return yield* interruptTimeout(args, interruptTimeoutMs);
              for (const error of errors) {
                // The subagent RPCs are experimental. A terminal notification can still confirm Stop.
                if (
                  error._tag === "ProviderAdapterProtocolError" &&
                  isVibeRpcError(error.cause) &&
                  error.cause.operation.startsWith("session/subagents/") &&
                  (error.cause.code === "method_not_found" ||
                    needsStopConfirmation(error.cause.code))
                ) {
                  yield* waitForExit(() => hasChildWork(sessionId));
                  continue;
                }
                return yield* error;
              }
            });
            // Report one roster after the parallel stops settle. A partial list
            // can otherwise race T3's own cleanup and bring stopped tasks back.
            stopping = true;
            yield* Effect.gen(function* () {
              yield* stopAll(stopTurn);
              // Discovery of commands missed in notifications is best effort.
              yield* refreshChildProcesses(children.keys());
              if (liveChildren.size || processes.size || pendingCallbacks.size)
                yield* stopAll(Effect.void);
            }).pipe(
              Effect.ensuring(
                eventPermit.withPermits(1)(
                  Effect.suspend(() => {
                    stopping = false;
                    return publishWork();
                  }),
                ),
              ),
            );
          },
          (effect, args) =>
            effect.pipe(
              lifecycle.withPermits(1),
              Effect.timeoutOrElse({
                duration: interruptTimeoutMs,
                orElse: () => Effect.fail(interruptTimeout(args, interruptTimeoutMs)),
              }),
              Effect.mapError((cause) =>
                cause._tag === "ProviderAdapterInterruptTimeoutError"
                  ? cause
                  : new ProviderAdapter.ProviderAdapterInterruptError({
                      driver: VIBE_DRIVER_KIND,
                      providerThreadId: args.providerThread.id,
                      providerTurnId: args.providerTurnId,
                      cause,
                    }),
              ),
            ),
        ),
        respondToRuntimeRequest: Effect.fn("VibeAdapter.respondToRuntimeRequest")(
          function* (args) {
            const entry = pendingCallbacks.get(args.requestId);
            if (!entry || entry.response) {
              return yield* protocolError("This Mistral Vibe request is no longer pending");
            }
            if (
              entry.item.type === "approval_request" &&
              !entry.item.options?.some(
                (choice) => choice.decision === (args.decision ?? "decline"),
              )
            ) {
              return yield* protocolError("Vibe did not offer this approval option");
            }
            if (entry.commandHook) {
              const { requestId, toolCallId, forwardable } = entry.commandHook;
              return yield* eventPermit.withPermits(1)(
                Effect.gen(function* () {
                  if (pendingCallbacks.get(args.requestId) !== entry || entry.response)
                    return yield* protocolError("This Vibe command approval has expired");
                  const accepted = args.decision === "accept";
                  const feedback = args.feedback?.trim();
                  yield* channel.respond(requestId, {
                    result: accepted
                      ? { decision: "allow" }
                      : {
                          decision: "deny",
                          reason: feedback
                            ? `${VIBE_COMMAND_DENIED}. ${feedback}`
                            : VIBE_COMMAND_DENIED,
                        },
                  });
                  entry.response = args;
                  if (accepted && forwardable)
                    commandGrants.approve(entry.sessionId, toolCallId, entry.callback);
                  yield* settlePendingCallback(entry, "resolved");
                }),
              );
            }
            const output =
              entry.kind === "approval"
                ? toVibeApprovalCallbackOutput(args.decision ?? "decline", args.feedback)
                : toVibeUserInputCallbackOutput(entry.questionRequest!, args.answers);
            // Vibe can publish the answered entry before replying to callback/result.
            entry.response = args;
            yield* rpc("callback/result", {
              sessionId: entry.sessionId,
              result: { callbackId: entry.callbackId, output },
            }).pipe(
              Effect.onError((cause) =>
                eventPermit.withPermits(1)(
                  Effect.gen(function* () {
                    delete entry.response;
                    const error = Option.getOrUndefined(Cause.findErrorOption(cause))?.cause;
                    if (
                      (isVibeRpcError(error) &&
                        (error.code === "callback_closed" || error.code === "not_found")) ||
                      (children.has(entry.sessionId) && !liveChildren.has(entry.sessionId))
                    ) {
                      yield* settlePendingCallback(entry, "cancelled");
                    }
                  }),
                ),
              ),
            );
            yield* eventPermit.withPermits(1)(settlePendingCallback(entry, "resolved"));
          },
          (effect, args) =>
            effect.pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
                    driver: VIBE_DRIVER_KIND,
                    requestId: args.requestId,
                    cause,
                  }),
              ),
            ),
        ),
        readThreadSnapshot: (args) =>
          Effect.suspend(() =>
            !validateThread(args.providerThread)
              ? protocolError("Snapshot requested for a different Mistral Vibe thread")
              : readVibeHistory(rpc, nativeSessionId!).pipe(
                  Effect.flatMap((history) => snapshot(args.providerThread, history)),
                ),
          ).pipe(
            commands.withPermits(1),
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                  driver: VIBE_DRIVER_KIND,
                  providerThreadId: args.providerThread.id,
                  cause,
                }),
            ),
          ),
        rollbackThread: Effect.fn("VibeAdapter.rollbackThread")(
          function* (args) {
            const ref = args.providerThread.nativeThreadRef;
            const replay = () =>
              eventPermit.withPermits(1)(
                Effect.gen(function* () {
                  // Late notices from the discarded session must not restore its native ref.
                  releaseOwner();
                  nativeSessionId = undefined;
                  thread = undefined;
                  injectedInstructions = [];
                  currentRuntimeMode = undefined;
                  syncedEventId = Number.NaN;
                  children.clear();
                  liveChildren.clear();
                  processes.clear();
                  entries.clear();
                  seenCallbacks.clear();
                  return yield* snapshot(
                    {
                      ...args.providerThread,
                      status: "not_loaded",
                      nativeThreadRef: null,
                      nativeConversationHeadRef: null,
                      nativeMetadata: { needsHistoryReplay: true },
                      goal: null,
                      contextUsage: null,
                      lastRunOrdinal: args.target.appRunOrdinal || null,
                    },
                    [],
                  );
                }),
              );
            if (
              active ||
              restartLoad ||
              broken ||
              closed ||
              args.providerThread.providerInstanceId !== options.instanceId ||
              args.providerThread.appThreadId !== input.threadId
            )
              return yield* protocolError("Cannot rewind an active or detached Vibe thread");
            if (
              !ref &&
              args.providerThread.nativeMetadata?.needsHistoryReplay &&
              args.target.appRunOrdinal <= (args.providerThread.lastRunOrdinal ?? 0)
            )
              return yield* replay();
            if (ref?.strength !== "strong")
              return yield* protocolError("Missing native Vibe session");
            if (!thread)
              yield* ensureOpen({
                threadId: input.threadId,
                modelSelection: input.modelSelection,
                runtimePolicy: input.runtimePolicy,
                existingProviderThread: args.providerThread,
              });
            if (!thread || !validateThread(args.providerThread) || nativeSessionId !== ref.nativeId)
              return yield* protocolError("Cannot rewind a different Vibe session");
            if (children.size) yield* refreshChildProcesses(children.keys());
            if (
              liveChildren.size ||
              processes.size ||
              pendingCallbacks.size ||
              thread.pendingBackgroundTasks?.length
            )
              return yield* protocolError("Stop background work before rewinding Vibe");
            const cut = yield* rewindVibeThread(rpc, nativeSessionId, args);
            if (cut === null) return yield* replay();
            injectedInstructions = [];
            children.clear();
            entries.clear();
            seenCallbacks.clear();
            thread = {
              ...thread,
              nativeMetadata: {},
              ...(cut.goal !== undefined ? { goal: Option.getOrNull(readGoal(cut.goal)) } : {}),
              contextUsage: null,
              lastRunOrdinal: args.target.appRunOrdinal || null,
              nativeConversationHeadRef:
                args.target.type === "provider_turn"
                  ? args.target.providerTurn.nativeTurnRef
                  : null,
              updatedAt: yield* DateTime.now,
            };
            return yield* snapshot(thread, cut.history);
          },
          (effect, args) =>
            effect.pipe(
              abandonUnresponsive,
              changeThread,
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterRollbackThreadError({
                    driver: VIBE_DRIVER_KIND,
                    providerThreadId: args.providerThread.id,
                    checkpointId: args.target.checkpointId,
                    cause,
                  }),
              ),
            ),
        ),
        forkThread: Effect.fn("VibeAdapter.forkThread")(
          function* (args) {
            const source = args.sourceProviderThread;
            const ref = source.nativeThreadRef;
            if (
              source.driver !== VIBE_DRIVER_KIND ||
              source.providerInstanceId !== options.instanceId ||
              ref?.strength !== "strong" ||
              !ref.nativeId ||
              args.targetThreadId !== input.threadId ||
              source.appThreadId === args.targetThreadId ||
              active ||
              restartLoad ||
              broken ||
              closed
            )
              return yield* protocolError("Cannot fork this Vibe session");
            const owner = owners.get(ref.nativeId);
            if (owner && source.appThreadId && owner.threadId !== source.appThreadId)
              return yield* protocolError("Vibe fork source belongs to a different thread");
            const copy = forkVibeThread(owner?.rpc ?? rpc, ref.nativeId, cwd, args);
            const sessionId = yield* owner && owner.rpc !== rpc
              ? owner.commands.withPermits(1)(
                  Effect.suspend(() =>
                    owner.canCopy() ? copy : protocolError("The Vibe source session is busy"),
                  ),
                )
              : copy.pipe(abandonUnresponsive);
            return yield* ensureOpen(
              {
                threadId: args.targetThreadId,
                runtimePolicy: args.runtimePolicy ?? input.runtimePolicy,
                modelSelection: args.modelSelection ?? input.modelSelection,
              },
              undefined,
              { sessionId, source: args },
            ).pipe(
              abandonUnresponsive,
              Effect.onError(() => rpc("session/delete", { sessionId }, 5_000).pipe(Effect.ignore)),
            );
          },
          (effect, args) =>
            effect.pipe(
              changeThread,
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterForkThreadError({
                    driver: VIBE_DRIVER_KIND,
                    providerThreadId: args.sourceProviderThread.id,
                    cause,
                  }),
              ),
            ),
        ),
      };

      return runtime;
    }),
  });
});
