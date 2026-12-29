import { makeJsonlFramer, type OversizedRecord } from "./jsonlFramer.ts";
import { signalProcessGroup } from "@t3tools/provider-core/server/processGroup";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { AgentScope, trackAgentProcess } from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type { VibeInitializeResult } from "./protocol.ts";
import {
  asRecord,
  asString,
  VibeInitializeResult as VibeInitializeResultSchema,
} from "./protocol.ts";

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const DEFAULT_STARTUP_TIMEOUT_MS = 25_000;
const DEFAULT_DAEMON_IDLE_TIMEOUT_MS = 30 * 60_000;
const TERMINATION_GRACE = Duration.seconds(3);
const TERMINATION_POLL_INTERVAL = Duration.millis(25);
const MAX_STDERR_TAIL = 40;
// Leave room for an 80 MiB turn of base64-encoded images plus the RPC envelope.
const MAX_FRAME_CHARS = 128 * 1024 * 1024;

const textEncoder = new TextEncoder();

export class VibeMultiplexError extends Schema.TaggedError<VibeMultiplexError>()(
  "VibeMultiplexError",
  {
    operation: Schema.String,
    detail: Schema.String,
    code: Schema.optional(Schema.String),
    rejected: Schema.optional(Schema.Boolean),
    data: Schema.optional(Schema.Unknown),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export const isVibeMultiplexError = Schema.is(VibeMultiplexError);
const decodeInitializeResult = Schema.decodeUnknownOption(VibeInitializeResultSchema);
const decodeJsonLine = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

function dispatchSafe<T>(handlers: ReadonlySet<(value: T) => void>, value: T): void {
  for (const handler of handlers) {
    try {
      handler(value);
    } catch {
      // Ignore listener exceptions.
    }
  }
}

export interface VibeServerRequest {
  readonly id: string | number;
  readonly method: string;
  readonly params: Record<string, unknown>;
}

export interface VibeNotification {
  readonly method: string;
  readonly params: Record<string, unknown>;
}

export interface VibeChannel {
  readonly retireProcess?: Effect.Effect<void>;
  readonly channelId: string;
  readonly initializeResult: VibeInitializeResult;
  readonly request: (
    method: string,
    params: Record<string, unknown>,
    timeoutMs?: number,
  ) => Effect.Effect<unknown, VibeMultiplexError>;
  readonly respond: (
    id: string | number,
    payload:
      | { readonly result: unknown }
      | { readonly error: { readonly code: string | number; readonly message: string } },
  ) => Effect.Effect<void, VibeMultiplexError>;
  readonly onNotification: (handler: (notification: VibeNotification) => void) => () => void;
  readonly onServerRequest: (handler: (request: VibeServerRequest) => void) => () => void;
  readonly onClose: (handler: (reason: Error) => void) => () => void;
}

interface VibeChannelOptions {
  readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly startupTimeoutMs?: number;
  readonly interactive?: boolean;
}

export interface VibeMultiplexHost {
  readonly openChannel: (
    options?: VibeChannelOptions,
  ) => Effect.Effect<VibeChannel, VibeMultiplexError, Scope.Scope>;
}

export interface VibeMultiplexHostOptions {
  readonly binaryPath: string;
  readonly environment: NodeJS.ProcessEnv;
  readonly cwd?: string;
  readonly daemonIdleTimeoutMs?: number;
}

interface PendingRpc {
  readonly method: string;
  readonly deferred: Deferred.Deferred<unknown, VibeMultiplexError>;
}

interface InternalChannelState {
  readonly channelId: string;
  nextRequestId: number;
  closed: boolean;
  readonly pending: Map<number, PendingRpc>;
  readonly notificationHandlers: Set<(n: VibeNotification) => void>;
  readonly serverRequestHandlers: Set<(r: VibeServerRequest) => void>;
  readonly closeHandlers: Set<(reason: Error) => void>;
}

interface LiveDaemon {
  readonly key: string;
  retired: boolean;
  readonly daemonScope: Scope.Closeable;
  readonly outgoing: Queue.Queue<Uint8Array, VibeMultiplexError>;
  readonly channels: Map<string, InternalChannelState>;
  readonly stderrLines: string[];
  nextChannelId: number;
  exited: boolean;
  exitReason: Error | null;
  idleFiber: Fiber.Fiber<void, never> | null;
}

function formatExitDetail(code: number | undefined, stderrLines: ReadonlyArray<string>): string {
  const tail = [...stderrLines]
    .reverse()
    .find((line) => line.trim().length > 0)
    ?.trim();
  const exitLabel =
    code !== undefined && Number.isFinite(code) ? `exit code ${code}` : "closed stdout";
  return tail
    ? `vibe-app-server exited unexpectedly (${exitLabel}): ${tail}`
    : `vibe-app-server exited unexpectedly (${exitLabel})`;
}

const terminateProcessGroup = Effect.fn("VibeMultiplexHost.terminateProcessGroup")(function* (
  pid: number,
  platform: NodeJS.Platform,
  hasExited: () => boolean,
) {
  const sendSignal = (signal: NodeJS.Signals): boolean => {
    try {
      if (platform === "win32") process.kill(pid, signal);
      else signalProcessGroup(pid, signal);
      return true;
    } catch {
      return false;
    }
  };
  const groupGone = (): boolean => {
    if (hasExited()) return true;
    try {
      if (platform === "win32") process.kill(pid, 0);
      else signalProcessGroup(pid, 0);
      return false;
    } catch (cause) {
      return (cause as NodeJS.ErrnoException | undefined)?.code === "ESRCH";
    }
  };
  if (hasExited()) return;
  if (!sendSignal("SIGTERM")) return;
  yield* Effect.sleep(TERMINATION_POLL_INTERVAL).pipe(
    Effect.repeat({ until: groupGone }),
    Effect.timeoutOption(TERMINATION_GRACE),
    Effect.provideService(Clock.Clock, Clock.Clock.defaultValue()),
  );
  if (hasExited()) return;
  sendSignal("SIGKILL");
});

/** Share Python startup across sessions with the same workspace credentials. */
export const makeVibeMultiplexHost = Effect.fn("makeVibeMultiplexHost")(function* (
  options: VibeMultiplexHostOptions,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const platform = yield* HostProcess.Platform;
  const hostScope = yield* Effect.scope;
  const spawnLock = yield* Semaphore.make(1);

  const idleTimeoutMs = options.daemonIdleTimeoutMs ?? DEFAULT_DAEMON_IDLE_TIMEOUT_MS;
  const clientInfo = { name: "t3-code", version: "0.1.0" };
  const agentScope = yield* AgentScope;
  const daemons = new Set<LiveDaemon>();
  let disposed = false;

  const failChannel = (ch: InternalChannelState, reason: Error) => {
    if (ch.closed) return;
    ch.closed = true;
    for (const [, pending] of ch.pending) {
      Deferred.doneUnsafe(
        pending.deferred,
        Exit.fail(
          new VibeMultiplexError({
            operation: pending.method,
            detail: reason.message,
            cause: reason,
          }),
        ),
      );
    }
    ch.pending.clear();
    dispatchSafe(ch.closeHandlers, reason);
    ch.closeHandlers.clear();
    ch.notificationHandlers.clear();
    ch.serverRequestHandlers.clear();
  };

  const stopDaemon = Effect.fnUntraced(function* (live: LiveDaemon, reason: Error) {
    if (live.idleFiber !== null) {
      const fiber = live.idleFiber;
      live.idleFiber = null;
      yield* Fiber.interrupt(fiber).pipe(Effect.forkIn(hostScope));
    }
    daemons.delete(live);
    if (!live.exited) {
      live.exited = true;
      live.exitReason = reason;
    }
    const channels = Array.from(live.channels.values());
    live.channels.clear();
    for (const ch of channels) {
      failChannel(ch, reason);
    }
    yield* Queue.fail(
      live.outgoing,
      new VibeMultiplexError({
        operation: "stop",
        detail: reason.message,
        cause: reason,
      }),
    ).pipe(Effect.ignore);
    yield* Scope.close(live.daemonScope, Exit.void).pipe(Effect.ignore);
  });

  const scheduleIdleShutdown = Effect.fnUntraced(function* (live: LiveDaemon, failedOpen = false) {
    if (live.exited || live.channels.size > 0) return;
    if (failedOpen || live.retired) {
      return yield* stopDaemon(live, new Error("Vibe process retired"));
    }
    if (idleTimeoutMs <= 0) return;
    if (live.idleFiber !== null) {
      yield* Fiber.interrupt(live.idleFiber).pipe(Effect.ignore);
      live.idleFiber = null;
    }
    live.idleFiber = yield* Effect.sleep(Duration.millis(idleTimeoutMs)).pipe(
      Effect.andThen(
        spawnLock.withPermits(1)(
          Effect.suspend(() => {
            live.idleFiber = null;
            if (!live.exited && live.channels.size === 0) {
              return stopDaemon(live, new Error("vibe-app-server idle timeout elapsed"));
            }
            return Effect.void;
          }),
        ),
      ),
      Effect.forkIn(hostScope),
    );
  }, spawnLock.withPermits(1));

  const enqueueFrame = (
    live: LiveDaemon,
    channelId: string,
    message: unknown,
  ): Effect.Effect<void, VibeMultiplexError> => {
    if (live.exited) {
      return Effect.fail(
        new VibeMultiplexError({
          operation: "writeFrame",
          detail: live.exitReason?.message ?? "vibe-app-server stdin is closed",
        }),
      );
    }
    let encoded: Uint8Array;
    try {
      const frame = JSON.stringify({ channelId, message });
      if (frame.length > MAX_FRAME_CHARS) {
        return Effect.fail(
          new VibeMultiplexError({
            operation: "writeFrame",
            detail: `Mistral Vibe request exceeds ${MAX_FRAME_CHARS} characters`,
          }),
        );
      }
      encoded = textEncoder.encode(`${frame}\n`);
    } catch (cause) {
      return Effect.fail(
        new VibeMultiplexError({
          operation: "writeFrame",
          detail: "Could not encode Mistral Vibe message",
          cause,
        }),
      );
    }
    return Queue.offer(live.outgoing, encoded).pipe(
      Effect.asVoid,
      Effect.mapError((cause) =>
        isVibeMultiplexError(cause)
          ? cause
          : new VibeMultiplexError({
              operation: "writeFrame",
              detail: live.exitReason?.message ?? "vibe-app-server stdin is closed",
              cause,
            }),
      ),
    );
  };

  const handleOversizedRecord = Effect.fnUntraced(function* (
    live: LiveDaemon,
    record: OversizedRecord,
  ) {
    // Vibe writes the channel and JSON-RPC header before the payload. Never search inside the payload.
    const header =
      /^\s*\{\s*"channelId"\s*:\s*"(\d+)"\s*,\s*"message"\s*:\s*\{\s*(?:"jsonrpc"\s*:\s*"2\.0"\s*,\s*)?/u.exec(
        record.prefix,
      );
    const channelId = header?.[1];
    const message = record.prefix.slice(header?.[0].length);
    const snapshot = /^"method"\s*:\s*"session\/snapshot"\s*,/u.test(message);
    yield* Effect.logWarning("Dropping oversized Vibe stdout record.", {
      channelId,
      snapshot,
      recordLength: record.recordLength,
      maxRecordLength: MAX_FRAME_CHARS,
    });
    // Snapshots repeat session state. The live history and turn events arrive separately.
    if (!channelId || snapshot) return;
    const ch = live.channels.get(channelId);
    if (!ch) return;
    const detail = `Mistral Vibe message exceeds ${MAX_FRAME_CHARS} characters`;
    const response = /^"id"\s*:\s*(\d+)\s*,\s*"(?:result|error)"\s*:/u.exec(message);
    if (response) {
      const id = Number(response[1]);
      const pending = ch.pending.get(id);
      if (!pending) return;
      ch.pending.delete(id);
      yield* Deferred.fail(
        pending.deferred,
        new VibeMultiplexError({
          operation: pending.method,
          detail,
          code: "frame_too_large",
        }),
      );
      return;
    }
    live.channels.delete(channelId);
    failChannel(ch, new Error(detail));
    yield* enqueueFrame(live, channelId, null).pipe(Effect.ignore);
    yield* scheduleIdleShutdown(live);
  });

  const handleStdoutLine = Effect.fnUntraced(function* (live: LiveDaemon, line: string) {
    const trimmed = line.trim();
    if (!trimmed) return;
    const decodedLine = decodeJsonLine(trimmed);
    if (Option.isNone(decodedLine)) return;
    const frame = asRecord(decodedLine.value);
    const channelId = asString(frame?.channelId);
    if (!channelId) return;
    const ch = live.channels.get(channelId);
    if (!ch) return;

    const message = frame?.message;
    if (message === null || message === undefined) {
      live.channels.delete(channelId);
      const errMsg = asString(frame?.error) ?? "vibe-app-server closed the channel";
      failChannel(ch, new Error(errMsg));
      yield* scheduleIdleShutdown(live);
      return;
    }
    const msg = asRecord(message);
    if (!msg) return;

    const hasMethod = typeof msg.method === "string";
    const hasId = typeof msg.id === "number" || typeof msg.id === "string";

    // Response to a client request
    if (!hasMethod && hasId && typeof msg.id === "number") {
      const pending = ch.pending.get(msg.id);
      if (!pending) return;
      ch.pending.delete(msg.id);
      const errObj = asRecord(msg.error);
      if (errObj) {
        Deferred.doneUnsafe(
          pending.deferred,
          Exit.fail(
            new VibeMultiplexError({
              operation: pending.method,
              rejected: true,
              detail: asString(errObj.message) ?? `vibe-app-server RPC error on ${pending.method}`,
              ...(errObj.code !== undefined ? { code: String(errObj.code) } : {}),
              ...(errObj.data !== undefined ? { data: errObj.data } : {}),
            }),
          ),
        );
      } else {
        Deferred.doneUnsafe(pending.deferred, Exit.succeed(msg.result));
      }
      return;
    }

    // Server -> client request (e.g. callback/call)
    if (hasMethod && hasId) {
      const req: VibeServerRequest = {
        id: msg.id as string | number,
        method: msg.method as string,
        params: asRecord(msg.params) ?? {},
      };
      dispatchSafe(ch.serverRequestHandlers, req);
      return;
    }

    // Server -> client notification
    if (hasMethod) {
      const notif: VibeNotification = {
        method: msg.method as string,
        params: asRecord(msg.params) ?? {},
      };
      dispatchSafe(ch.notificationHandlers, notif);
    }
  });

  const ensureDaemon = Effect.fn("VibeMultiplexHost.ensureDaemon")(function* (
    policy?: ProviderAdapter.ProviderAdapterRuntimePolicy,
  ) {
    if (disposed) {
      return yield* new VibeMultiplexError({
        operation: "spawn",
        detail: "Mistral Vibe multiplex host has been shut down",
      });
    }
    const key = ProviderAdapter.runtimePolicyEnvironmentKey(policy);
    for (const daemon of daemons) {
      if (daemon.key === key && !daemon.retired && !daemon.exited) return daemon;
    }
    const environment = {
      ...options.environment,
      ...ProviderAdapter.runtimePolicyEnvironment(policy),
    };
    const launch = yield* agentScope.wrap({
      command: options.binaryPath || "vibe-app-server",
      args: ["--multiplex"],
      env: environment,
      name: "vibe",
      shared: true,
    });

    const resolved = yield* resolveSpawnCommand(launch.command, launch.args, {
      env: environment,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new VibeMultiplexError({
            operation: "resolveSpawnCommand",
            detail: `Failed to resolve vibe-app-server binary (${options.binaryPath})`,
            cause,
          }),
      ),
    );

    const daemonScope = yield* Scope.make();
    const spawnEffect = Effect.gen(function* () {
      const child = yield* spawner
        .spawn(
          ChildProcess.make(resolved.command, resolved.args, {
            ...(options.cwd === undefined ? {} : { cwd: options.cwd }),
            env: { ...environment, ...launch.env },
            extendEnv: false,
            shell: resolved.shell,
            detached: platform !== "win32",
            stdin: { stream: "pipe", endOnDone: false },
          }),
        )
        .pipe(
          Effect.provideService(Scope.Scope, daemonScope),
          Effect.mapError(
            (cause) =>
              new VibeMultiplexError({
                operation: "spawn",
                detail: `Failed to spawn vibe-app-server (${options.binaryPath}): ${cause instanceof Error ? cause.message : String(cause)}`,
                cause,
              }),
          ),
        );

      yield* trackAgentProcess(agentScope, daemonScope, Number(child.pid), "vibe");
      if (launch.unit !== undefined) {
        const unit = launch.unit;
        yield* Scope.addFinalizer(daemonScope, agentScope.stop(unit));
        yield* agentScope.hold(unit, Number(child.pid));
      }
      let childExited = false;
      const exitDeferred = yield* Deferred.make<number | undefined>();
      const outgoing = yield* Queue.unbounded<Uint8Array, VibeMultiplexError>();

      yield* Scope.addFinalizer(
        daemonScope,
        terminateProcessGroup(Number(child.pid), platform, () => childExited).pipe(
          Effect.ignore,
          Effect.uninterruptible,
        ),
      );

      const live: LiveDaemon = {
        key,
        retired: false,
        daemonScope,
        outgoing,
        channels: new Map(),
        stderrLines: [],
        nextChannelId: 1,
        exited: false,
        exitReason: null,
        idleFiber: null,
      };

      yield* child.exitCode.pipe(
        Effect.matchEffect({
          onFailure: () => {
            childExited = true;
            return Deferred.succeed(exitDeferred, undefined);
          },
          onSuccess: (code) => {
            childExited = true;
            return Deferred.succeed(exitDeferred, Number(code));
          },
        }),
        Effect.forkIn(daemonScope),
      );

      yield* child.stderr.pipe(
        Stream.decodeText(),
        Stream.runForEach((chunk) =>
          Effect.sync(() => {
            for (const rawLine of chunk.split(/\r?\n/u)) {
              if (!rawLine) continue;
              live.stderrLines.push(rawLine);
              if (live.stderrLines.length > MAX_STDERR_TAIL) {
                live.stderrLines.shift();
              }
            }
          }),
        ),
        Effect.ignore,
        Effect.forkIn(daemonScope),
      );

      yield* Effect.gen(function* () {
        const frame = makeJsonlFramer(MAX_FRAME_CHARS);
        const consume = Effect.fnUntraced(function* (chunk: string) {
          for (const line of frame(chunk)) {
            if (typeof line === "string") yield* handleStdoutLine(live, line);
            else yield* handleOversizedRecord(live, line);
          }
        });
        yield* child.stdout.pipe(Stream.decodeText(), Stream.runForEach(consume));
        yield* consume("\n");
      }).pipe(
        Effect.matchCauseEffect({
          onFailure: (cause) =>
            stopDaemon(live, new Error(`vibe-app-server stdout error: ${String(cause)}`)),
          onSuccess: Effect.fnUntraced(function* () {
            const exitCode = yield* Deferred.await(exitDeferred).pipe(
              Effect.timeoutOption(Duration.millis(250)),
              Effect.provideService(Clock.Clock, Clock.Clock.defaultValue()),
              Effect.map((opt) => (Option.isSome(opt) ? opt.value : undefined)),
            );
            yield* stopDaemon(live, new Error(formatExitDetail(exitCode, live.stderrLines)));
          }),
        }),
        Effect.forkIn(daemonScope),
      );

      yield* Stream.fromQueue(outgoing).pipe(
        Stream.run(child.stdin),
        Effect.ignoreCause,
        Effect.forkIn(daemonScope),
      );

      return live;
    }).pipe(Effect.onError(() => Scope.close(daemonScope, Exit.void).pipe(Effect.ignore)));

    const live = yield* spawnEffect;
    if (disposed) {
      yield* stopDaemon(
        live,
        new Error("Mistral Vibe multiplex host was shut down during startup"),
      );
      return yield* new VibeMultiplexError({
        operation: "spawn",
        detail: "Mistral Vibe multiplex host was shut down during startup",
      });
    }
    daemons.add(live);
    return live;
  });

  const closeChannel = Effect.fn("VibeMultiplexHost.closeChannel")(function* (
    live: LiveDaemon,
    state: InternalChannelState,
    failedOpen = false,
  ) {
    if (state.closed) {
      if (failedOpen) yield* scheduleIdleShutdown(live, true);
      return;
    }
    live.channels.delete(state.channelId);
    failChannel(state, new Error("Channel closed"));
    if (!live.exited) {
      yield* enqueueFrame(live, state.channelId, null).pipe(Effect.ignore);
    }
    yield* scheduleIdleShutdown(live, failedOpen);
  });

  const openChannel = Effect.fn("VibeMultiplexHost.openChannel")(function* (
    openOptions?: VibeChannelOptions,
  ) {
    const startupTimeoutMs = openOptions?.startupTimeoutMs ?? DEFAULT_STARTUP_TIMEOUT_MS;
    const { live, state } = yield* Effect.acquireRelease(
      spawnLock.withPermits(1)(
        Effect.gen(function* () {
          const live = yield* ensureDaemon(openOptions?.runtimePolicy);

          if (live.idleFiber !== null) {
            const fiber = live.idleFiber;
            live.idleFiber = null;
            yield* Fiber.interrupt(fiber).pipe(Effect.ignore);
          }

          const channelId = String(live.nextChannelId++);
          const state: InternalChannelState = {
            channelId,
            nextRequestId: 1,
            closed: false,
            pending: new Map(),
            notificationHandlers: new Set(),
            serverRequestHandlers: new Set(),
            closeHandlers: new Set(),
          };
          live.channels.set(channelId, state);
          return { live, state };
        }),
      ),
      ({ live, state }) => closeChannel(live, state),
    );
    const { channelId } = state;

    const request = Effect.fn("VibeChannel.request")(function* (
      method: string,
      params: Record<string, unknown>,
      timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
    ): Effect.fn.Return<unknown, VibeMultiplexError> {
      if (state.closed || live.exited) {
        return yield* new VibeMultiplexError({
          operation: method,
          detail: live.exitReason?.message ?? "Mistral Vibe channel is closed",
        });
      }
      const id = state.nextRequestId++;
      const deferred = yield* Deferred.make<unknown, VibeMultiplexError>();
      state.pending.set(id, { method, deferred });

      yield* enqueueFrame(live, channelId, { jsonrpc: "2.0", id, method, params }).pipe(
        Effect.tapError(() =>
          Effect.sync(() => {
            state.pending.delete(id);
          }),
        ),
      );

      const maybeResult = yield* Deferred.await(deferred).pipe(
        Effect.timeoutOption(Duration.millis(timeoutMs)),
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            state.pending.delete(id);
          }),
        ),
      );
      if (Option.isNone(maybeResult)) {
        state.pending.delete(id);
        return yield* new VibeMultiplexError({
          operation: method,
          detail: `Mistral Vibe RPC '${method}' timed out after ${timeoutMs}ms`,
          code: "timeout",
        });
      }
      return maybeResult.value;
    });

    const notify = Effect.fn("VibeChannel.notify")(function* (
      method: string,
      params: Record<string, unknown>,
    ): Effect.fn.Return<void, VibeMultiplexError> {
      if (state.closed || live.exited) {
        return yield* new VibeMultiplexError({
          operation: method,
          detail: live.exitReason?.message ?? "Mistral Vibe channel is closed",
        });
      }
      yield* enqueueFrame(live, channelId, { jsonrpc: "2.0", method, params });
    });

    const respond = Effect.fn("VibeChannel.respond")(function* (
      id: string | number,
      payload:
        | { readonly result: unknown }
        | { readonly error: { readonly code: string | number; readonly message: string } },
    ): Effect.fn.Return<void, VibeMultiplexError> {
      if (state.closed || live.exited) return;
      yield* enqueueFrame(live, channelId, { jsonrpc: "2.0", id, ...payload });
    });

    return yield* Effect.gen(function* () {
      const rawInit = yield* request(
        "initialize",
        {
          clientInfo,
          ...(openOptions?.interactive
            ? {
                capabilities: {
                  callbackKinds: ["approval", "user_input"],
                  todoPlan: true,
                  childSessionEvents: true,
                },
              }
            : {}),
        },
        startupTimeoutMs,
      );
      yield* notify("initialized", {});
      const decoded = decodeInitializeResult(rawInit);
      const initializeResult: VibeInitializeResult = decoded._tag === "Some" ? decoded.value : {};
      return {
        channelId,
        initializeResult,
        retireProcess: Effect.gen(function* () {
          live.retired = true;
          yield* scheduleIdleShutdown(live);
        }),
        request,
        respond,
        onNotification: (handler) => {
          state.notificationHandlers.add(handler);
          return () => {
            state.notificationHandlers.delete(handler);
          };
        },
        onServerRequest: (handler) => {
          state.serverRequestHandlers.add(handler);
          return () => {
            state.serverRequestHandlers.delete(handler);
          };
        },
        onClose: (handler) => {
          if (state.closed) handler(live.exitReason ?? new Error("Vibe channel closed"));
          else state.closeHandlers.add(handler);
          return () => {
            state.closeHandlers.delete(handler);
          };
        },
      } satisfies VibeChannel;
    }).pipe(Effect.onError(() => closeChannel(live, state, true)));
  });

  const shutdown = Effect.gen(function* () {
    disposed = true;
    for (const daemon of daemons) {
      yield* stopDaemon(daemon, new Error("Mistral Vibe multiplex host shut down"));
    }
  });

  yield* Effect.addFinalizer(() => shutdown);

  return {
    openChannel,
  } satisfies VibeMultiplexHost;
});
