import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { NodeId, RunId, RuntimeRequestId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderRetry,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2TurnItem,
  OrchestrationV2TurnItemStatus,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderApprovalDecision, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import type * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  makeProviderFailure,
  makeProviderRetryTurnItem,
} from "@t3tools/provider-core/server/failure";
import { T3_CODE_BROWSER_TOOL_INSTRUCTIONS } from "@t3tools/provider-core/server/orchestrationInstructions";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";

import { resolveVibeReasoningEffort, vibeModelCapabilities } from "./modelCatalog.ts";
import type {
  VibeChannel,
  VibeMultiplexHost,
  VibeNotification,
  VibeServerRequest,
} from "./multiplexHost.ts";
import {
  applyVibeJsonPatch,
  asRecord,
  asString,
  extractMessageText,
  isVibeUsageLimitError,
  toVibeApprovalCallbackOutput,
  toVibeUserInputCallbackOutput,
  vibeApprovalPolicyForRuntimeMode,
  VibeCallbackCallParams,
  VibeHistoryEntryAddedParams,
  VibeHistoryEntryUpdatedParams,
  VibeSessionOpenResult,
  type VibePublicTurn,
  VibeStatsUpdatedParams,
  VibeTurnCompletedParams,
  VibeTurnRetryingParams,
  VibeTurnStartResult,
  VibeTurnSteerResult,
} from "./protocol.ts";
import {
  buildVibeAgentConfig,
  buildVibeContentBlocks,
  readVibeThreadSnapshot,
} from "./sessionOperations.ts";
import {
  buildPendingCallbackState,
  callbackKey,
  nativeRef,
  projectHistoryEntryEvents,
  VIBE_DRIVER_KIND,
  VIBE_IDLE_TIMEOUT_MS,
  VibeProviderCapabilities,
  type EntryBaseFields,
  type PendingCallbackState,
  type PendingSteerEntry,
} from "./sessionProjector.ts";

const decodeRuntime = Schema.decodeUnknownEffect(
  Schema.Struct({
    runtime: Schema.Struct({
      activeApprovalPolicy: Schema.Struct({ name: Schema.String }),
      bypassToolPermissions: Schema.Boolean,
      contextWindow: Schema.optional(Schema.Number),
    }),
  }),
);
const decodeSessionOpen = Schema.decodeUnknownEffect(VibeSessionOpenResult);
const decodeTurnStart = Schema.decodeUnknownEffect(VibeTurnStartResult);
const decodeTurnSteer = Schema.decodeUnknownEffect(VibeTurnSteerResult);
const decodeEntryAdded = Schema.decodeUnknownOption(VibeHistoryEntryAddedParams);
const decodeEntryUpdated = Schema.decodeUnknownOption(VibeHistoryEntryUpdatedParams);
const decodeTurnCompleted = Schema.decodeUnknownOption(VibeTurnCompletedParams);
const decodeTurnRetrying = Schema.decodeUnknownOption(VibeTurnRetryingParams);
const decodeStatsUpdated = Schema.decodeUnknownOption(VibeStatsUpdatedParams);
const decodeCallbackCall = Schema.decodeUnknownOption(VibeCallbackCallParams);

export interface VibeAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly host: VibeMultiplexHost;
  readonly modelCatalog?: Effect.Effect<ReadonlyArray<ServerProviderModel>>;
  readonly getContextWindow?: (model: string) => number | undefined;
  readonly requestTimeoutMs?: number;
  readonly idleTimeoutMs?: number;
}

interface ActiveTurn {
  readonly input: ProviderAdapter.ProviderAdapterTurnInput;
  providerTurn: OrchestrationV2ProviderTurn;
  readonly nativeId: string;
  readonly identity?: string;
  readonly done: Deferred.Deferred<void>;
  readonly entryOrdinals: Map<string, number>;
  readonly entryStartedAt: Map<string, DateTime.Utc>;
  readonly entryIds: Set<string>;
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

type InboxMessage =
  | { readonly type: "notification"; readonly notification: VibeNotification }
  | { readonly type: "server_request"; readonly request: VibeServerRequest }
  | { readonly type: "closed"; readonly reason: Error };

export const makeVibeAdapter = Effect.fn("makeVibeAdapter")(function* (
  options: VibeAdapterOptions,
) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const providerHost = yield* ProviderHost.ProviderHost;
  const fileSystem = yield* FileSystem.FileSystem;

  const protocolError = (detail: string, cause?: unknown) =>
    new ProviderAdapter.ProviderAdapterProtocolError({
      driver: VIBE_DRIVER_KIND,
      detail,
      ...(cause === undefined ? {} : { cause }),
    });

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
      const eventPermit = yield* Semaphore.make(1);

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
      let lastProviderTurn: OrchestrationV2ProviderTurn | undefined;
      let currentRuntimeMode: RuntimeMode | undefined;
      const liveChildren = new Set<string>();
      const trackChild = (raw: unknown) => {
        const child = asRecord(raw);
        const id = asString(child?.id);
        if (!id) return;
        const status = asString(asRecord(child?.status)?.type);
        if (status === "running" || status === "blocked" || status === "pending")
          liveChildren.add(id);
        else liveChildren.delete(id);
      };
      let currentReasoningEffort: string | undefined;
      let knownContextWindow: number | undefined;
      let closed = false;
      let broken = false;
      let restartLoad:
        | {
            runId: RunId;
            sessionId: string;
            nativeId: string;
            completed: VibePublicTurn | undefined;
          }
        | undefined;
      let bufferingTurnStart = false;
      const bufferedDuringTurnStart: Array<InboxMessage> = [];
      const entries = new Map<string, Record<string, unknown>>();
      const pendingCallbacks = new Map<RuntimeRequestId, PendingCallbackState>();
      const seenCallbacks = new Set<string>();

      const emit = (event: ProviderAdapter.ProviderAdapterEvent) =>
        closed ? Effect.void : Queue.offer(events, event).pipe(Effect.asVoid);

      const updateSession = Effect.fnUntraced(function* (
        status: OrchestrationV2ProviderSession["status"],
        lastError: string | null = session.lastError,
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
        });
      });

      const channel: VibeChannel = yield* options.host
        .openChannel({ interactive: true, startupTimeoutMs: options.requestTimeoutMs ?? 25_000 })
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

      yield* updateSession("ready", null);

      const rpc = (method: string, params: Record<string, unknown>, timeoutMs?: number) =>
        channel
          .request(method, params, timeoutMs ?? options.requestTimeoutMs ?? 30_000)
          .pipe(
            Effect.mapError((err) =>
              protocolError(`Mistral Vibe RPC '${method}' failed: ${err.detail}`, err),
            ),
          );

      const resolveModelAlias = Effect.fnUntraced(function* (
        selection: ModelSelection | undefined,
      ): Effect.fn.Return<string | undefined, ProviderAdapter.ProviderAdapterProtocolError> {
        if (!selection) return undefined;
        if (selection.instanceId !== options.instanceId) {
          return yield* protocolError("Model selection belongs to another Mistral Vibe instance");
        }
        const trimmed = selection.model.trim();
        if (!trimmed || trimmed === "default") {
          const catalog = options.modelCatalog ? yield* options.modelCatalog : [];
          return catalog.find((m) => m.isDefault && !m.isCustom)?.slug ?? catalog[0]?.slug;
        }
        return trimmed;
      });

      const resolveEffort = Effect.fnUntraced(function* (
        selection: ModelSelection | undefined,
        modelAlias: string | undefined,
      ): Effect.fn.Return<string | undefined> {
        if (!selection) return undefined;
        const requested = getModelSelectionStringOptionValue(selection, "reasoningEffort");
        if (!requested) return undefined;
        const catalog = options.modelCatalog ? yield* options.modelCatalog : [];
        const model = catalog.find((m) => m.slug === modelAlias);
        return resolveVibeReasoningEffort(
          model?.capabilities ?? vibeModelCapabilities(),
          requested,
        );
      });

      const itemIdentity = (turn: ActiveTurn, nativeItemId: string) =>
        `${options.instanceId}:${nativeSessionId}:${turn.identity ?? turn.nativeId}:${nativeItemId}`;

      const makeBase = (
        turn: ActiveTurn,
        nativeItemId: string,
        time: DateTime.Utc,
      ): EntryBaseFields => {
        let ordinal = turn.entryOrdinals.get(nativeItemId);
        if (ordinal === undefined) {
          ordinal = turn.nextOrdinal++;
          turn.entryOrdinals.set(nativeItemId, ordinal);
        }
        let startedAt = turn.entryStartedAt.get(nativeItemId);
        if (startedAt === undefined) {
          startedAt = time;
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
        resolution?: {
          readonly decision?: ProviderApprovalDecision;
          readonly feedback?: string;
          readonly answers?: Record<string, unknown>;
        },
      ) {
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
        pendingCallbacks.delete(entry.request.id);
        seenCallbacks.delete(callbackKey(entry.sessionId, entry.callbackId));
        yield* emit({
          type: "runtime_request.updated",
          driver: VIBE_DRIVER_KIND,
          threadId: entry.node.threadId,
          runtimeRequest: entry.request,
        });
        yield* emit({ type: "node.updated", driver: VIBE_DRIVER_KIND, node: entry.node });
        yield* emit({ type: "turn_item.updated", driver: VIBE_DRIVER_KIND, turnItem: entry.item });
        if (pendingCallbacks.size === 0 && active) yield* updateSession("running");
      });

      const publishEntry = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        entry: Record<string, unknown>,
        forcedStatus?: OrchestrationV2TurnItemStatus,
        appendedShellDelta?: string,
      ) {
        const entryId = asString(entry.id);
        if (!entryId || !nativeSessionId) return;
        turn.entryIds.add(entryId);

        if (asString(entry.type) === "message" && asString(entry.role) === "user") {
          if (
            (entry.source === "turn_steer" || entry.source === "steer") &&
            turn.pendingSteers.length > 0
          ) {
            const matchIdx = turn.pendingSteers.findIndex((s) => s.messageId === entryId);
            const index =
              matchIdx < 0 && entry.source === "steer"
                ? turn.pendingSteers.findIndex(
                    (s) => s.text.trim() === extractMessageText(entry).trim(),
                  )
                : matchIdx;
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
        const base = makeBase(turn, entryId, time);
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
        });
        for (const ev of projected) yield* emit(ev);
      });

      const finish = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        status: "completed" | "cancelled" | "interrupted" | "failed",
        detail?: string,
        disposition: "reusable" | "broken" = "reusable",
        usageLimited = false,
      ) {
        if (active !== turn) return;
        const completedAt = yield* DateTime.now;

        for (const entryId of turn.entryIds) {
          const entry = entries.get(entryId);
          if (entry && asString(entry.generationStatus) !== "completed") {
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
        turn.providerTurn = { ...turn.providerTurn, status, completedAt };
        lastProviderTurn = turn.providerTurn;
        yield* emit({
          type: "provider_turn.updated",
          driver: VIBE_DRIVER_KIND,
          threadId: turn.input.threadId,
          providerTurn: turn.providerTurn,
        });
        yield* updateThread({
          status: disposition === "broken" ? "error" : "idle",
          ...(status === "completed"
            ? { nativeConversationHeadRef: nativeRef(turn.nativeId) }
            : {}),
        });
        yield* updateSession(disposition === "broken" ? "error" : "ready", detail ?? null);
        active = undefined;

        if (status === "failed") {
          const failure = makeProviderFailure({
            class:
              disposition === "broken"
                ? "transport_error"
                : usageLimited
                  ? "usage_limit"
                  : "provider_error",
            message: detail ?? "Mistral Vibe turn failed.",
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
            ...(detail ? { reason: detail } : {}),
            threadDisposition: disposition,
          });
        }
        Deferred.doneUnsafe(turn.done, Exit.void);
      });

      const handleInboxMessage = Effect.fnUntraced(function* (msg: InboxMessage) {
        if (msg.type === "closed") {
          if (closed) return;
          broken = true;
          const turn = active;
          if (turn) {
            yield* finish(turn, "failed", msg.reason.message, "broken");
            yield* Queue.fail(events, protocolError(msg.reason.message, msg.reason));
          } else {
            yield* updateThread({ status: "error" });
            yield* updateSession("error", msg.reason.message);
          }
          return;
        }
        if (bufferingTurnStart || restartLoad) {
          bufferedDuringTurnStart.push(msg);
          return;
        }

        if (msg.type === "server_request") {
          if (msg.request.method === "callback/call") {
            const parsed = decodeCallbackCall(msg.request.params);
            if (Option.isSome(parsed) && thread && nativeSessionId) {
              const callback = parsed.value.callback;
              const callbackId = asString(callback.callbackId) ?? "";
              const key = callbackKey(asString(callback.sessionId) ?? nativeSessionId, callbackId);
              if (seenCallbacks.has(key)) {
                yield* channel
                  .respond(msg.request.id, { result: { callbackId, accepted: true } })
                  .pipe(Effect.ignore);
              } else {
                const time = yield* DateTime.now;
                const turn = active;
                const built = yield* buildPendingCallbackState({
                  callback,
                  fallbackSessionId: nativeSessionId,
                  providerSessionId: input.providerSessionId,
                  thread,
                  appThreadId: turn?.input.threadId ?? thread.appThreadId ?? input.threadId,
                  runId: turn?.input.runId ?? null,
                  rootNodeId: turn?.input.rootNodeId ?? null,
                  providerTurnId: turn?.providerTurn.id ?? null,
                  ordinal: turn ? turn.nextOrdinal++ : ((lastProviderTurn?.ordinal ?? 0) + 1) * 100,
                  time,
                  idAllocator,
                });
                yield* channel
                  .respond(msg.request.id, {
                    result: { callbackId, accepted: built !== undefined },
                  })
                  .pipe(Effect.ignore);
                if (built) {
                  pendingCallbacks.set(built.request.id, built);
                  seenCallbacks.add(key);
                  yield* emit({
                    type: "runtime_request.updated",
                    driver: VIBE_DRIVER_KIND,
                    threadId: built.node.threadId,
                    runtimeRequest: built.request,
                  });
                  yield* emit({
                    type: "node.updated",
                    driver: VIBE_DRIVER_KIND,
                    node: built.node,
                  });
                  yield* emit({
                    type: "turn_item.updated",
                    driver: VIBE_DRIVER_KIND,
                    turnItem: built.item,
                  });
                  yield* updateSession("waiting");
                }
              }
            } else {
              yield* channel
                .respond(msg.request.id, {
                  error: { code: -32602, message: "Invalid callback/call params" },
                })
                .pipe(Effect.ignore);
            }
          } else {
            yield* channel
              .respond(msg.request.id, {
                error: { code: -32601, message: `Unsupported request: ${msg.request.method}` },
              })
              .pipe(Effect.ignore);
          }
          return;
        }

        const { method, params } = msg.notification;
        if (!nativeSessionId || params.sessionId !== nativeSessionId) return;
        if (method === "session/childSessionUpdated") {
          trackChild(params.childSession);
          return;
        }
        if (method === "session/snapshot") {
          const children = asRecord(params.state)?.childSessions;
          if (Array.isArray(children)) {
            liveChildren.clear();
            children.forEach(trackChild);
          }
          return;
        }
        if (method === "history/entryAdded") {
          const parsed = decodeEntryAdded(params);
          if (Option.isNone(parsed)) return;
          const entryId = asString(parsed.value.entry.id);
          if (!entryId) return;
          const { entry, turnId } = parsed.value;
          if (!active || (turnId && turnId !== active.nativeId)) return;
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
          if (active && (!parsed.value.turnId || parsed.value.turnId === active.nativeId)) {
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
          if (!turn || turn.nativeId !== vTurn.id) return;
          if (vTurn.status === "completed") yield* finish(turn, "completed");
          else if (vTurn.status === "interrupted") yield* finish(turn, "interrupted");
          else {
            const detail =
              vTurn.error?.message ??
              vTurn.rejectReason ??
              vTurn.skipReason ??
              "Mistral Vibe turn failed.";
            yield* finish(turn, "failed", detail, "reusable", isVibeUsageLimitError(vTurn.error));
          }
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
            class:
              parsed.value.category === "rate_limited"
                ? "usage_limit"
                : parsed.value.category === "unknown"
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
          });
          return;
        }
        if (method === "session/statsUpdated") {
          const parsed = decodeStatsUpdated(params);
          if (Option.isNone(parsed)) return;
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

      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          closed = true;
          unsubNotif();
          unsubReq();
          unsubClose();
          if (active) {
            yield* finish(active, "cancelled", "Mistral Vibe session closed", "broken");
          }
          if (nativeSessionId && !broken) {
            yield* channel
              .request("session/stop", { sessionId: nativeSessionId }, 5_000)
              .pipe(Effect.ignore);
          }
          yield* Queue.shutdown(inbox);
          yield* Queue.shutdown(events);
        }).pipe(eventPermit.withPermits(1)),
      );

      const verifyMode = Effect.fnUntraced(function* (sessionId: string, mode: RuntimeMode) {
        currentRuntimeMode = undefined;
        const { runtime } = yield* rpc("runtime/read", { sessionId }).pipe(
          Effect.flatMap(decodeRuntime),
          Effect.mapError((cause) => protocolError("Cannot verify Vibe permissions", cause)),
        );
        const expected = vibeApprovalPolicyForRuntimeMode(mode);
        if (
          runtime.activeApprovalPolicy.name !== expected ||
          runtime.bypassToolPermissions !== (mode === "full-access")
        ) {
          return yield* protocolError(
            `Vibe applied ${runtime.activeApprovalPolicy.name} (bypass: ${runtime.bypassToolPermissions}). Cannot safely use ${mode}.`,
          );
        }
        knownContextWindow = runtime.contextWindow ?? knownContextWindow;
        currentRuntimeMode = mode;
      });

      const syncModelAndPolicy = Effect.fnUntraced(function* (
        selection: ModelSelection | undefined,
        runtimeMode: RuntimeMode | undefined,
      ) {
        if (!nativeSessionId) return;
        if (selection) {
          const modelAlias = yield* resolveModelAlias(selection);
          const effort = yield* resolveEffort(selection, modelAlias);
          if (
            (modelAlias !== undefined && modelAlias !== session.model) ||
            (effort !== undefined && effort !== currentReasoningEffort)
          ) {
            yield* rpc("config/model/write", {
              sessionId: nativeSessionId,
              ...(modelAlias ? { modelAlias } : {}),
              ...(effort ? { reasoningEffort: effort } : {}),
              sessionOnly: true,
            });
            if (modelAlias) session = { ...session, model: modelAlias };
            if (effort) currentReasoningEffort = effort;
          }
        }
        if (runtimeMode && runtimeMode !== currentRuntimeMode) {
          const approvalPolicy = vibeApprovalPolicyForRuntimeMode(runtimeMode);
          yield* rpc("session/approvalPolicy/update", {
            sessionId: nativeSessionId,
            approvalPolicy,
          });
          yield* verifyMode(nativeSessionId, runtimeMode);
        }
      });

      const ensureOpen = Effect.fnUntraced(function* (
        args: ProviderAdapter.ProviderAdapterEnsureThreadInput,
        answeringStoredQuestion = false,
        restart?: { restartContinuationRunId: RunId; restartNativeTurnId?: string },
      ) {
        if (closed || broken) {
          return yield* protocolError("Mistral Vibe session is unavailable; reopen the session");
        }
        if (active) {
          return yield* protocolError("Cannot switch Mistral Vibe session during an active turn");
        }
        const existing = args.existingProviderThread;
        if (
          existing &&
          (existing.driver !== VIBE_DRIVER_KIND ||
            existing.providerInstanceId !== options.instanceId)
        ) {
          return yield* protocolError("Mistral Vibe thread belongs to another provider instance");
        }
        const requestedId = args.forceNewNativeThread
          ? undefined
          : existing
            ? (existing.nativeThreadRef?.nativeId ?? undefined)
            : input.initialNativeThreadId;

        if (
          thread &&
          !args.forceNewNativeThread &&
          (!requestedId || requestedId === nativeSessionId) &&
          thread.appThreadId === args.threadId
        ) {
          if (!restartLoad)
            yield* syncModelAndPolicy(args.modelSelection, args.runtimePolicy.runtimeMode);
          return thread;
        }
        if (restartLoad)
          return yield* protocolError("A resumed Vibe turn is waiting for its T3 run");
        if (nativeSessionId && args.forceNewNativeThread) {
          // Do not call session/stop here: vibe-app-server closes the multiplex channel on stop,
          // while session/start cleanly detaches the previous session on the same live channel.
          nativeSessionId = undefined;
          entries.clear();
        }

        const agentConfig = yield* buildVibeAgentConfig({
          cwd,
          threadId: args.threadId,
          runtimePolicy: args.runtimePolicy,
          mcpSessions,
        });
        const modelAlias = yield* resolveModelAlias(args.modelSelection);
        const reasoningEffort = yield* resolveEffort(args.modelSelection, modelAlias);

        const opened = requestedId
          ? yield* rpc("session/resume", {
              sessionId: requestedId,
              agentConfig,
              // T3 delivers a recovered answer as a new message. Don't replay the lost turn.
              ...(answeringStoredQuestion ? { interruptLeftTurn: true } : {}),
            }).pipe(Effect.flatMap(decodeSessionOpen))
          : yield* rpc("session/start", {
              agentConfig,
              ...(modelAlias ? { model: modelAlias } : {}),
              ...(reasoningEffort ? { reasoningEffort } : {}),
              sessionOnly: true,
            }).pipe(Effect.flatMap(decodeSessionOpen));

        nativeSessionId = opened.state.session.id;
        yield* verifyMode(nativeSessionId, args.runtimePolicy.runtimeMode);
        liveChildren.clear();
        opened.state.childSessions?.forEach(trackChild);
        session = {
          ...session,
          model: opened.state.session.model ?? modelAlias ?? session.model,
        };
        currentReasoningEffort =
          opened.state.session.reasoningEffort ?? reasoningEffort ?? currentReasoningEffort;
        if (typeof opened.state.contextWindow === "number" && opened.state.contextWindow > 0) {
          knownContextWindow = opened.state.contextWindow;
        }
        entries.clear();
        if (restart)
          for (const histEntry of opened.state.history ?? []) {
            const id = asString(histEntry.id);
            if (id) entries.set(id, histEntry);
          }
        // Vibe can resume the interrupted turn before T3 starts its continuation run.
        // Hold its events until that run has a subscriber and a distinct provider-turn ID.
        if (requestedId && restart && !answeringStoredQuestion && nativeSessionId === requestedId) {
          const status = opened.state.session.status;
          const running =
            status?.type === "running" || status?.type === "blocked"
              ? status.activeTurnId
              : undefined;
          const expected = restart.restartNativeTurnId;
          const completed =
            !running && expected
              ? opened.state.turns?.find(
                  (t) =>
                    t.sessionId === requestedId && t.id === expected && t.status === "completed",
                )
              : undefined;
          const nativeId = running ?? completed?.id;
          if (nativeId && (!expected || nativeId === expected)) {
            restartLoad = {
              runId: restart.restartContinuationRunId,
              sessionId: requestedId,
              nativeId,
              completed,
            };
          }
        }
        if (!restartLoad) entries.clear();
        if (requestedId && !restartLoad) {
          yield* syncModelAndPolicy(args.modelSelection, args.runtimePolicy.runtimeMode);
        }

        const ts = yield* DateTime.now;
        thread = existing
          ? {
              ...existing,
              providerSessionId: input.providerSessionId,
              nativeThreadRef: nativeRef(nativeSessionId),
              status: "idle",
              updatedAt: ts,
            }
          : {
              id: idAllocator.derive.providerThread({
                driver: VIBE_DRIVER_KIND,
                nativeThreadId: `${options.instanceId}:${nativeSessionId}`,
              }),
              driver: VIBE_DRIVER_KIND,
              providerInstanceId: options.instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: args.threadId,
              ownerNodeId: null,
              nativeThreadRef: nativeRef(nativeSessionId),
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              pendingBackgroundTasks: [],
              contextUsage: null,
              nativeMetadata: {},
              goal: null,
              createdAt: ts,
              updatedAt: ts,
            };

        yield* emit({
          type: "provider_thread.updated",
          driver: VIBE_DRIVER_KIND,
          providerThread: thread,
        });
        yield* updateSession("ready", null);
        return thread;
      });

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
          nativeTurnRef: nativeRef(nativeId),
          ordinal: turnInput.providerTurnOrdinal,
          status: "running",
          startedAt,
          completedAt: null,
        };
        const turn: ActiveTurn = {
          input: turnInput,
          providerTurn,
          nativeId,
          identity,
          done: yield* Deferred.make<void>(),
          entryOrdinals: new Map(),
          entryStartedAt: new Map(),
          entryIds: new Set(),
          retries: [],
          pendingSteers: [],
          nextOrdinal: turnInput.providerTurnOrdinal * 100 + 1,
          interruptRequested: false,
        };

        yield* eventPermit.withPermits(1)(
          Effect.gen(function* () {
            thread = turnInput.providerThread;
            active = turn;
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
            bufferingTurnStart = false;
            const buffered = bufferedDuringTurnStart.splice(0);
            for (const bufferedMsg of buffered) yield* handleInboxMessage(bufferedMsg);
            if (active === turn && recovered?.completed) {
              const reply = [...entries.values()].findLast(
                (e) => e.turnId === nativeId && e.role === "assistant",
              );
              if (reply && !turn.entryIds.has(asString(reply.id) ?? ""))
                yield* publishEntry(turn, reply);
              yield* finish(turn, "completed");
            }
          }),
        );
      });

      const startTurnInternal = Effect.fnUntraced(function* (
        turnInput: ProviderAdapter.ProviderAdapterTurnInput,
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
        if (restartLoad) {
          if (restartLoad.runId !== turnInput.runId || restartLoad.sessionId !== nativeSessionId) {
            return yield* protocolError("A different T3 run owns this resumed Vibe turn");
          }
          return yield* attachTurn(turnInput, restartLoad.nativeId, restartLoad);
        }
        yield* syncModelAndPolicy(turnInput.modelSelection, turnInput.runtimePolicy.runtimeMode);
        const mcpSession = yield* mcpSessions.read(turnInput.threadId);
        const hasT3Mcp = mcpSession !== undefined;
        const hasBrowserTools = mcpSession?.capabilities?.has("preview") === true;
        const runtimePrefix =
          buildRuntimeInstructions({
            agentFeedback: hasT3Mcp ? (turnInput.agentFeedback ?? "off") : "off",
            harness: "Mistral Vibe",
            model: session.model ?? undefined,
            reasoningEffort: currentReasoningEffort,
            runtimePolicy: turnInput.runtimePolicy,
          }) + (hasBrowserTools ? `\n${T3_CODE_BROWSER_TOOL_INSTRUCTIONS.trim()}\n` : "");

        const { message, inlineContextLength = 0 } = turnInput;
        const handoff = message.text.slice(0, inlineContextLength);
        const blocks = yield* buildVibeContentBlocks({
          message: { ...message, text: message.text.slice(inlineContextLength) },
          providerHost,
          fileSystem,
        });
        // Keep T3 instructions and portable history out of the native user message.
        yield* rpc("session/context/inject", {
          sessionId: nativeSessionId!,
          input: [
            { type: "text", text: handoff ? runtimePrefix + "\n\n" + handoff : runtimePrefix },
          ],
          asMessage: false,
        });
        yield* eventPermit.withPermits(1)(
          Effect.sync(() => {
            bufferingTurnStart = true;
            bufferedDuringTurnStart.length = 0;
          }),
        );

        const turnStartResult = yield* (turnInput.onPromptOffer ?? Effect.void).pipe(
          Effect.andThen(() =>
            rpc("turn/start", {
              sessionId: nativeSessionId!,
              message: blocks,
              clientUserMessageId: turnInput.message.messageId,
            }),
          ),
          Effect.flatMap((raw) =>
            decodeTurnStart(raw).pipe(
              Effect.mapError((cause) => protocolError("Invalid turn/start response", cause)),
            ),
          ),
          Effect.onError(() =>
            eventPermit.withPermits(1)(
              Effect.sync(() => {
                bufferingTurnStart = false;
                bufferedDuringTurnStart.length = 0;
              }),
            ),
          ),
        );

        yield* attachTurn(turnInput, turnStartResult.turn.id);
      });

      const runtime: ProviderAdapter.ProviderAdapterSessionRuntime = {
        instanceId: options.instanceId,
        driver: VIBE_DRIVER_KIND,
        providerSessionId: input.providerSessionId,
        get providerSession() {
          return session;
        },
        reportsSteerAcceptance: true,
        hasPendingBackgroundWork: Effect.sync(() => liveChildren.size > 0),
        canResumeAfterRestart: true,
        idleTimeoutMs: options.idleTimeoutMs ?? VIBE_IDLE_TIMEOUT_MS,
        events: Stream.fromQueue(events),
        getModelContextWindow: (selection) =>
          options.getContextWindow?.(selection.model) ?? knownContextWindow,
        ensureThread: (args) =>
          ensureOpen(args).pipe(
            commands.withPermits(1),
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
            args.answeringStoredQuestion,
            args.restartContinuationRunId === undefined
              ? undefined
              : {
                  restartContinuationRunId: args.restartContinuationRunId,
                  ...(args.restartNativeTurnId === undefined
                    ? {}
                    : { restartNativeTurnId: args.restartNativeTurnId }),
                },
          ).pipe(
            eventPermit.withPermits(1),
            commands.withPermits(1),
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterResumeThreadError({
                  driver: VIBE_DRIVER_KIND,
                  providerSessionId: input.providerSessionId,
                  providerThreadId: args.providerThread.id,
                  cause,
                }),
            ),
          ),
        retryRestartLoad: ({ providerThread, runId, retryRunId }) =>
          Effect.sync(() => {
            if (restartLoad?.runId === runId && validateThread(providerThread))
              restartLoad.runId = retryRunId;
          }),
        endRestartLoad: Effect.fn("VibeAdapter.endRestartLoad")(
          function* ({ providerThread, runId }) {
            const load = restartLoad;
            if (!load || load.runId !== runId || !validateThread(providerThread)) return;
            if (!load.completed) {
              yield* rpc("turn/interrupt", {
                sessionId: load.sessionId,
                expectedTurnId: load.nativeId,
              }).pipe(
                Effect.catch(() =>
                  Effect.logWarning(
                    "Vibe did not confirm interruption of an abandoned restart load",
                  ),
                ),
              );
            }
            restartLoad = undefined;
            bufferedDuringTurnStart.length = 0;
          },
          eventPermit.withPermits(1),
          commands.withPermits(1),
        ),
        startTurn: (args) =>
          startTurnInternal(args).pipe(
            commands.withPermits(1),
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: VIBE_DRIVER_KIND,
                  threadId: args.threadId,
                  providerThreadId: args.providerThread.id,
                  runId: args.runId,
                  cause,
                }),
            ),
          ),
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
            yield* emit({
              type: "steer.updated",
              driver: VIBE_DRIVER_KIND,
              threadId: args.threadId,
              runId: args.runId,
              messageId,
              status: "pending",
            });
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
            yield* eventPermit.withPermits(1)(
              Effect.gen(function* () {
                const expectedTurnId = turn.nativeId;
                if (active !== turn || turn.interruptRequested || !expectedTurnId)
                  return yield* declined;
                // Vibe can publish the user entry before replying to turn/steer.
                // Keep both events in order, even if the server replies immediately.
                const result = yield* channel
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
                  );
                if (!result.accepted) return yield* declined;
                turn.pendingSteers.push({
                  messageId,
                  runId: args.runId,
                  threadId: args.threadId,
                  text: args.message.text,
                });
              }),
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
            if (!turn && args.requestRuntimeRestart === true) return;
            if (
              !turn ||
              turn.providerTurn.id !== args.providerTurnId ||
              !validateThread(args.providerThread)
            ) {
              return yield* protocolError("This Mistral Vibe turn is no longer active");
            }
            turn.interruptRequested = true;
            yield* rpc("turn/interrupt", {
              sessionId: nativeSessionId!,
              expectedTurnId: turn.nativeId,
            });
            yield* Deferred.await(turn.done).pipe(
              Effect.timeout(options.requestTimeoutMs ?? 30_000),
              Effect.mapError((cause) =>
                protocolError("Mistral Vibe did not confirm interruption", cause),
              ),
            );
          },
          (effect, args) =>
            effect.pipe(
              commands.withPermits(1),
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterInterruptError({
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
            if (!entry) {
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
            const output =
              entry.kind === "approval"
                ? toVibeApprovalCallbackOutput(args.decision ?? "decline", args.feedback)
                : toVibeUserInputCallbackOutput(entry.questionRequest!, args.answers);
            yield* rpc("callback/result", {
              sessionId: entry.sessionId,
              result: { callbackId: entry.callbackId, output },
            });
            yield* eventPermit.withPermits(1)(
              settlePendingCallback(entry, "resolved", {
                ...(args.decision !== undefined ? { decision: args.decision } : {}),
                ...(args.feedback !== undefined ? { feedback: args.feedback } : {}),
                ...(args.answers !== undefined ? { answers: args.answers } : {}),
              }),
            );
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
          (!validateThread(args.providerThread)
            ? protocolError("Snapshot requested for a different Mistral Vibe thread")
            : readVibeThreadSnapshot({
                rpc,
                nativeSessionId: nativeSessionId!,
                current: args.providerThread,
                fallbackThreadId: input.threadId,
                instanceId: options.instanceId,
                idAllocator,
                runtimeRequests: [...pendingCallbacks.values()].map((entry) => entry.request),
              })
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
        rollbackThread: (args) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterRollbackThreadError({
              driver: VIBE_DRIVER_KIND,
              providerThreadId: args.providerThread.id,
              checkpointId: args.target.checkpointId,
              cause: "Mistral Vibe does not support conversation rollback in T3 Code.",
            }),
          ),
        forkThread: (args) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterForkThreadError({
              driver: VIBE_DRIVER_KIND,
              providerThreadId: args.sourceProviderThread.id,
              cause: "Mistral Vibe does not support native forks in T3 Code.",
            }),
          ),
      };

      return runtime;
    }),
  });
});
