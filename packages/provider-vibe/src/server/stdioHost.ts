import { makeJsonlFramer, type OversizedRecord } from "./jsonlFramer.ts";
import { providerProcessExitGuidance } from "@t3tools/provider-core/server/failure";
import { signalProcessGroup } from "@t3tools/provider-core/server/processGroup";
import {
  AgentScope,
  createScopeStopper,
  exitSignalFromCause,
  trackAgentProcess,
} from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type { VibeInitializeResult } from "./protocol.ts";
import { readVibeSettings } from "./settingsFiles.ts";
import {
  asRecord,
  asString,
  VibeInitializeResult as VibeInitializeResultSchema,
} from "./protocol.ts";

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const DEFAULT_STARTUP_TIMEOUT_MS = 25_000;
const TERMINATION_GRACE = Duration.seconds(3);
const TERMINATION_POLL_INTERVAL = Duration.millis(25);
const MAX_STDERR_TAIL = 40;
// Leave room for an 80 MiB turn of base64-encoded images plus the RPC envelope.
const MAX_FRAME_CHARS = 128 * 1024 * 1024;

const textEncoder = new TextEncoder();

export class VibeRpcError extends Schema.TaggedError<VibeRpcError>()("VibeRpcError", {
  operation: Schema.String,
  detail: Schema.String,
  code: Schema.optional(Schema.String),
  data: Schema.optional(Schema.Unknown),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.detail;
  }
}

/** Why T3 or Vibe ended the session, in T3's words. T3 shows its message in the thread. */
export class VibeSessionClosedError extends Schema.TaggedError<VibeSessionClosedError>()(
  "VibeSessionClosedError",
  { detail: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

export const isVibeRpcError = Schema.is(VibeRpcError);
const decodeInitializeResult = Schema.decodeUnknownOption(VibeInitializeResultSchema);
const jsonLine = Schema.fromJsonString(Schema.Unknown);
const decodeJsonLine = Schema.decodeUnknownOption(jsonLine);
const encodeJsonLine = Schema.encodeEffect(jsonLine);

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
  readonly close: Effect.Effect<void>;
  readonly initializeResult: VibeInitializeResult;
  readonly readSettings: (cwd: string) => Effect.Effect<string>;
  readonly request: (
    method: string,
    params: Record<string, unknown>,
    timeoutMs?: number,
  ) => Effect.Effect<unknown, VibeRpcError>;
  readonly respond: (
    id: string | number,
    payload:
      | { readonly result: unknown }
      | { readonly error: { readonly code: string | number; readonly message: string } },
  ) => Effect.Effect<void, VibeRpcError>;
  readonly onNotification: (handler: (notification: VibeNotification) => void) => () => void;
  readonly onServerRequest: (handler: (request: VibeServerRequest) => void) => () => void;
  readonly onClose: (handler: (reason: VibeSessionClosedError) => void) => () => void;
}

interface VibeChannelOptions {
  readonly environment?: NodeJS.ProcessEnv;
  readonly threadId?: string;
  readonly startupTimeoutMs?: number;
  readonly interactive?: boolean;
}

export interface VibeHost {
  readonly environment: NodeJS.ProcessEnv;
  readonly openChannel: (
    options?: VibeChannelOptions,
  ) => Effect.Effect<VibeChannel, VibeRpcError, Scope.Scope>;
}

export interface VibeHostOptions {
  readonly binaryPath: string;
  readonly environment: NodeJS.ProcessEnv;
  readonly cwd?: string;
}

interface PendingRpc {
  readonly method: string;
  readonly deferred: Deferred.Deferred<unknown, VibeRpcError>;
}

function exitError(code: number | undefined, stderr: string) {
  const status = code === undefined ? "" : ` with code ${code}`;
  return new VibeSessionClosedError({
    detail: `The Mistral Vibe server stopped${status}. ${providerProcessExitGuidance(stderr)}`,
    cause: stderr,
  });
}

const terminateProcessGroup = Effect.fn("VibeHost.terminateProcessGroup")(function* (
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

// A private stdio server releases the session lock even after an unacknowledged Stop.
export const makeVibeHost = Effect.fn("makeVibeHost")(function* (options: VibeHostOptions) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const platform = yield* HostProcess.Platform;
  const agentScope = yield* AgentScope;
  const files = yield* Effect.context<FileSystem.FileSystem | Path.Path>();
  const openChannel = Effect.fn("VibeHost.openChannel")(function* (
    openOptions?: VibeChannelOptions,
  ) {
    const startupTimeoutMs = openOptions?.startupTimeoutMs ?? DEFAULT_STARTUP_TIMEOUT_MS;
    const environment = openOptions?.environment ?? options.environment;
    const threadId = openOptions?.threadId;
    const launch = yield* agentScope.wrap({
      command: options.binaryPath || "vibe-app-server",
      args: [],
      env: environment,
      name: "vibe",
      threadId,
    });
    const stopper = createScopeStopper(agentScope, launch.unit);

    const resolved = yield* resolveSpawnCommand(launch.command, launch.args, {
      env: environment,
    });

    const scope = yield* Effect.acquireRelease(Scope.make(), (scope) =>
      Scope.close(scope, Exit.void),
    );
    return yield* Effect.gen(function* () {
      // Finalizers run in reverse order: this reaps what the server left behind once it has ended.
      yield* Scope.addFinalizer(scope, stopper.stop());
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
          Effect.provideService(Scope.Scope, scope),
          Effect.mapError(
            (cause) =>
              new VibeRpcError({
                operation: "spawn",
                detail: `Failed to spawn vibe-app-server (${options.binaryPath})`,
                cause,
              }),
          ),
        );

      yield* trackAgentProcess(agentScope, scope, Number(child.pid), "vibe", threadId);
      if (launch.unit !== undefined) {
        yield* agentScope.hold(launch.unit, Number(child.pid));
      }
      let childExited = false;
      const exitDeferred = yield* Deferred.make<number | undefined>();
      const outgoing = yield* Queue.unbounded<Uint8Array, VibeRpcError>();

      yield* Scope.addFinalizer(
        scope,
        terminateProcessGroup(Number(child.pid), platform, () => childExited).pipe(
          Effect.ignore,
          Effect.uninterruptible,
        ),
      );

      let nextRequestId = 1;
      const pending = new Map<number, PendingRpc>();
      const notifications = new Set<(n: VibeNotification) => void>();
      const requests = new Set<(r: VibeServerRequest) => void>();
      const closeHandlers = new Set<(reason: VibeSessionClosedError) => void>();
      const stderrLines: string[] = [];
      let failure: VibeSessionClosedError | undefined;
      const fail = (reason: VibeSessionClosedError) => {
        if (failure) return;
        failure = reason;
        for (const call of pending.values()) {
          Deferred.doneUnsafe(
            call.deferred,
            Exit.fail(
              new VibeRpcError({ operation: call.method, detail: reason.message, cause: reason }),
            ),
          );
        }
        pending.clear();
        dispatchSafe(closeHandlers, reason);
        closeHandlers.clear();
        notifications.clear();
        requests.clear();
      };
      const close = Scope.close(scope, Exit.void);
      yield* Scope.addFinalizer(
        scope,
        Effect.sync(() =>
          fail(
            new VibeSessionClosedError({
              detail: "T3 Code closed the Mistral Vibe session. Try again.",
            }),
          ),
        ),
      );
      const stop = (reason: VibeSessionClosedError) =>
        Effect.sync(() => fail(reason)).pipe(Effect.andThen(close));
      const send = Effect.fnUntraced(function* (message: unknown) {
        if (failure)
          return yield* new VibeRpcError({
            operation: "writeFrame",
            detail: failure.message,
            cause: failure,
          });
        const frame = yield* encodeJsonLine(message).pipe(
          Effect.mapError(
            (cause) =>
              new VibeRpcError({
                operation: "writeFrame",
                detail: "Could not encode Mistral Vibe message",
                cause,
              }),
          ),
        );
        if (frame.length > MAX_FRAME_CHARS)
          return yield* new VibeRpcError({
            operation: "writeFrame",
            detail: "Mistral Vibe request exceeds the message limit",
          });
        yield* Queue.offer(outgoing, textEncoder.encode(frame + "\n"));
      });

      const handleOversizedRecord = Effect.fnUntraced(function* (record: OversizedRecord) {
        const message = record.prefix.replace(/^\s*\{\s*(?:"jsonrpc"\s*:\s*"2\.0"\s*,\s*)?/u, "");
        const detail = `Mistral Vibe message exceeds ${MAX_FRAME_CHARS} characters`;
        const response = /^"id"\s*:\s*(\d+)\s*,\s*"(?:result|error)"\s*:/u.exec(message);
        if (response) {
          const id = Number(response[1]);
          const call = pending.get(id);
          if (!call) return;
          pending.delete(id);
          yield* Deferred.fail(
            call.deferred,
            new VibeRpcError({
              operation: call.method,
              detail,
              code: "frame_too_large",
            }),
          );
          return;
        }
        // Snapshots can carry the only notice that a background process started.
        yield* stop(new VibeSessionClosedError({ detail }));
      });
      const handleStdoutLine = (line: string) => {
        const decodedLine = decodeJsonLine(line);
        if (Option.isNone(decodedLine)) return;
        const msg = asRecord(decodedLine.value);
        if (!msg) return;
        const hasMethod = typeof msg.method === "string";
        const hasId = typeof msg.id === "number" || typeof msg.id === "string";

        // Response to a client request
        if (!hasMethod && hasId && typeof msg.id === "number") {
          const call = pending.get(msg.id);
          if (!call) return;
          pending.delete(msg.id);
          const errObj = asRecord(msg.error);
          if (errObj) {
            Deferred.doneUnsafe(
              call.deferred,
              Exit.fail(
                new VibeRpcError({
                  operation: call.method,
                  detail: asString(errObj.message) ?? `vibe-app-server RPC error on ${call.method}`,
                  ...(errObj.code !== undefined ? { code: String(errObj.code) } : {}),
                  ...(errObj.data !== undefined ? { data: errObj.data } : {}),
                }),
              ),
            );
          } else {
            Deferred.doneUnsafe(call.deferred, Exit.succeed(msg.result));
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
          dispatchSafe(requests, req);
          return;
        }

        // Server -> client notification
        if (hasMethod) {
          const notif: VibeNotification = {
            method: msg.method as string,
            params: asRecord(msg.params) ?? {},
          };
          dispatchSafe(notifications, notif);
        }
      };

      yield* child.exitCode.pipe(
        Effect.matchEffect({
          onFailure: (error) => {
            childExited = true;
            // Report the signal before the exit closes the channel, whose teardown would hide it.
            return stopper
              .stop(exitSignalFromCause(error) === "SIGKILL")
              .pipe(Effect.andThen(Deferred.succeed(exitDeferred, undefined)));
          },
          onSuccess: (code) => {
            childExited = true;
            return Deferred.succeed(exitDeferred, Number(code));
          },
        }),
        Effect.forkIn(scope),
      );
      // Registered after the finalizer that kills the server, so it runs before it.
      yield* Scope.addFinalizer(scope, Effect.sync(stopper.beginTeardown));

      yield* child.stderr.pipe(
        Stream.decodeText(),
        Stream.runForEach((chunk) =>
          Effect.sync(() => {
            for (const rawLine of chunk.split(/\r?\n/u)) {
              if (!rawLine) continue;
              stderrLines.push(rawLine);
              if (stderrLines.length > MAX_STDERR_TAIL) {
                stderrLines.shift();
              }
            }
          }),
        ),
        Effect.ignore,
        Effect.forkIn(scope),
      );

      const stopAfterExit = Effect.gen(function* () {
        const exitCode = yield* Deferred.await(exitDeferred).pipe(
          Effect.timeoutOption(Duration.millis(250)),
          Effect.provideService(Clock.Clock, Clock.Clock.defaultValue()),
          Effect.map(Option.getOrUndefined),
        );
        if (failure) return;
        const reason = exitError(exitCode, stderrLines.join("\n"));
        yield* Effect.logWarning("Mistral Vibe server stopped", reason);
        yield* stop(reason);
      });

      const reader = yield* Effect.gen(function* () {
        const frame = makeJsonlFramer(MAX_FRAME_CHARS);
        const consume = Effect.fnUntraced(function* (chunk: string) {
          for (const line of frame(chunk)) {
            if (typeof line === "string") handleStdoutLine(line);
            else yield* handleOversizedRecord(line);
          }
        });
        yield* child.stdout.pipe(Stream.decodeText(), Stream.runForEach(consume));
        yield* consume("\n");
      }).pipe(
        Effect.matchCauseEffect({
          onFailure: (cause) =>
            stop(
              new VibeSessionClosedError({
                detail: "Could not read from the Mistral Vibe server",
                cause,
              }),
            ),
          onSuccess: () => stopAfterExit,
        }),
        Effect.forkIn(scope),
      );

      yield* Stream.fromQueue(outgoing).pipe(
        Stream.run(child.stdin),
        // Vibe can answer and exit before it reads the next request. Finish reading first.
        Effect.catchCause(() =>
          Fiber.await(reader).pipe(
            Effect.timeoutOption(Duration.millis(250)),
            Effect.provideService(Clock.Clock, Clock.Clock.defaultValue()),
            Effect.andThen(stopAfterExit),
          ),
        ),
        Effect.forkIn(scope),
      );

      const request = Effect.fn("VibeChannel.request")(function* (
        method: string,
        params: Record<string, unknown>,
        timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
      ): Effect.fn.Return<unknown, VibeRpcError> {
        const id = nextRequestId++;
        const deferred = yield* Deferred.make<unknown, VibeRpcError>();
        pending.set(id, { method, deferred });
        return yield* send({ jsonrpc: "2.0", id, method, params }).pipe(
          Effect.andThen(Deferred.await(deferred)),
          Effect.timeoutOrElse({
            duration: Duration.millis(timeoutMs),
            orElse: () =>
              Effect.fail(
                new VibeRpcError({
                  operation: method,
                  detail: `Mistral Vibe RPC '${method}' timed out after ${timeoutMs}ms`,
                  code: "timeout",
                }),
              ),
          }),
          Effect.ensuring(
            Effect.sync(() => {
              pending.delete(id);
            }),
          ),
        );
      });
      const rawInit = yield* request(
        "initialize",
        {
          clientInfo: { name: "t3-code", version: "0.1.0" },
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
      yield* send({ jsonrpc: "2.0", method: "initialized", params: {} });
      const decoded = decodeInitializeResult(rawInit);
      return {
        initializeResult: Option.isSome(decoded) ? decoded.value : {},
        readSettings: (cwd) => readVibeSettings(environment, cwd).pipe(Effect.provide(files)),
        close,
        request,
        respond: (id, payload) => send({ jsonrpc: "2.0", id, ...payload }),
        onNotification: (handler) => {
          notifications.add(handler);
          return () => notifications.delete(handler);
        },
        onServerRequest: (handler) => {
          requests.add(handler);
          return () => requests.delete(handler);
        },
        onClose: (handler) => {
          if (failure) handler(failure);
          else closeHandlers.add(handler);
          return () => closeHandlers.delete(handler);
        },
      } satisfies VibeChannel;
    }).pipe(Effect.onError(() => Scope.close(scope, Exit.void)));
  });
  return { environment: options.environment, openChannel } satisfies VibeHost;
});
