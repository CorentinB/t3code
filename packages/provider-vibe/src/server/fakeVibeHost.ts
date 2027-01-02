import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type { VibeSettings } from "../settings.ts";
import {
  isVibeRpcError,
  VibeRpcError,
  VibeSessionClosedError,
  type VibeChannel,
  type VibeHost,
  type VibeNotification,
  type VibeServerRequest,
} from "./stdioHost.ts";

export const VIBE_DRIVER = ProviderDriverKind.make("vibe");

export const ENABLED_VIBE_SETTINGS: VibeSettings = {
  enabled: true,
  binaryPath: "vibe-app-server",
  customModels: [],
};

export const VIBE_PLATFORM_LAYER = Layer.mergeAll(
  AdapterHarness.testLayer(),
  Layer.succeed(HostProcess.Platform, "linux"),
);

export interface FakeVibeChannelControls {
  readonly sessionId: () => string;
  readonly emitNotification: (method: string, params: Record<string, unknown>) => void;
  readonly sendServerRequest: (
    id: string | number,
    method: string,
    params: Record<string, unknown>,
  ) => void;
  /** Adds an assistant message without ending its turn. */
  readonly emitMessage: (turnId: string, text: string) => void;
  readonly emitTextTurn: (turnId: string, text: string) => void;
  readonly disconnect: (reason?: string) => Effect.Effect<void>;
  readonly isClosed: () => boolean;
  readonly requests: Array<{ readonly method: string; readonly params: Record<string, unknown> }>;
}

export interface FakeVibeHostOptions {
  readonly cliAuthMechanism?: string;
  readonly registeredClientHooks?: ReadonlyArray<string>;
  readonly onRespond?: (
    id: string | number,
    result: unknown,
    fake: FakeVibeChannelControls,
  ) => void;
  readonly idPrefix?: string;
  readonly autoReply?: boolean;
  readonly models?: ReadonlyArray<Record<string, unknown>>;
  readonly onTurnStart?: (ctx: {
    readonly turnId: string;
    readonly params: Record<string, unknown>;
    readonly fake: FakeVibeChannelControls;
  }) => void;
  readonly onTurnSteer?: (ctx: {
    readonly turnId: string;
    readonly text: string;
    readonly params: Record<string, unknown>;
    readonly fake: FakeVibeChannelControls;
  }) => void;
  readonly onTurnInterrupt?: (ctx: {
    readonly turnId: string;
    readonly params: Record<string, unknown>;
    readonly fake: FakeVibeChannelControls;
  }) => void;
  readonly onCallbackResult?: (ctx: {
    readonly params: Record<string, unknown>;
    readonly fake: FakeVibeChannelControls;
  }) => void;
  readonly onRequest?: (ctx: {
    readonly timeoutMs: number | undefined;
    readonly method: string;
    readonly params: Record<string, unknown>;
    readonly fake: FakeVibeChannelControls;
  }) => unknown | undefined;
  /** The contents of the settings files. An edit makes T3 reload them. */
  readonly settings?: () => string;
  /** Holds a response back, such as until earlier notifications are handled. */
  readonly beforeResponse?: (method: string) => Effect.Effect<void>;
}

export const makeFakeVibeHost = (options: FakeVibeHostOptions = {}) =>
  Effect.sync(() => {
    const prefix = options.idPrefix ?? "vibe-test";
    let nextSession = 1;
    let nextTurn = 1;
    let nextEntry = 1;
    let syntheticTimestamp = 1_765_000_000_000;
    let currentSessionId = `${prefix}-session-1`;

    const notificationHandlers = new Set<(n: VibeNotification) => void>();
    const serverRequestHandlers = new Set<(r: VibeServerRequest) => void>();
    const closeHandlers = new Set<(reason: VibeSessionClosedError) => void>();
    const requests: Array<{ readonly method: string; readonly params: Record<string, unknown> }> =
      [];
    const historyBySession = new Map<string, Array<Record<string, unknown>>>();

    const emitNotification = (method: string, params: Record<string, unknown>) => {
      for (const handler of notificationHandlers) {
        handler({ method, params });
      }
    };

    const sendServerRequest = (
      id: string | number,
      method: string,
      params: Record<string, unknown>,
    ) => {
      for (const handler of serverRequestHandlers) {
        handler({ id, method, params });
      }
    };

    const emitMessage = (turnId: string, text: string) => {
      const entryId = `${prefix}-msg-${nextEntry++}`;
      const ts = syntheticTimestamp++;
      const entry = {
        id: entryId,
        sessionId: currentSessionId,
        turnId,
        type: "message",
        role: "assistant",
        content: [{ type: "text", text }],
        generationStatus: "completed",
        createdAt: ts,
        updatedAt: ts,
      };
      const hist = historyBySession.get(currentSessionId) ?? [];
      hist.push(entry);
      historyBySession.set(currentSessionId, hist);
      emitNotification("history/entryAdded", {
        sessionId: currentSessionId,
        turnId,
        entry,
      });
    };

    const emitTextTurn = (turnId: string, text: string) => {
      emitMessage(turnId, text);
      emitNotification("turn/completed", {
        sessionId: currentSessionId,
        turn: {
          id: turnId,
          sessionId: currentSessionId,
          status: "completed",
          finalAnswer: text,
        },
      });
    };

    let closed = false;
    const dispatchClose = (detail: string) =>
      Effect.sync(() => {
        const reason = new VibeSessionClosedError({ detail });
        for (const handler of closeHandlers) handler(reason);
      });

    const controls: FakeVibeChannelControls = {
      sessionId: () => currentSessionId,
      emitNotification,
      sendServerRequest,
      emitMessage,
      emitTextTurn,
      disconnect: (reason = "Fake Vibe transport crashed") => dispatchClose(reason),
      isClosed: () => closed,
      requests,
    };

    const defaultModels = options.models ?? [
      {
        name: "mistral/test-model",
        alias: "test-model",
        displayName: "Test model",
        thinking: "high",
        thinkingLevels: ["low", "medium", "high"],
        supportsImages: true,
        maxContextLength: 262144,
      },
    ];

    const makeState = (sessionId: string, cwd?: string) => ({
      session: {
        id: sessionId,
        cwd: cwd ?? "/tmp/vibe-test",
        model: null,
        reasoningEffort: null,
      },
      history: historyBySession.get(sessionId) ?? [],
      turns: [],
      activeCallbacks: [],
      childSessions: [],
    });

    const host: VibeHost = {
      environment: {},
      openChannel: () =>
        Effect.sync(() => {
          let policy = "ask";
          let activeModel = { alias: "test-model", thinking: "high" };
          const channel: VibeChannel = {
            // The real close waits for the process, so the adapter sees the event first.
            close: Effect.sync(() => {
              closed = true;
            }).pipe(
              Effect.andThen(dispatchClose("T3 Code closed the Mistral Vibe session. Try again.")),
              Effect.andThen(Effect.yieldNow),
            ),
            readSettings: () => Effect.sync(() => options.settings?.() ?? ""),
            initializeResult: {
              cliAuthMechanism: options.cliAuthMechanism ?? "oidc",
              registeredClientHooks: options.registeredClientHooks ?? ["t3.command"],
              serverInfo: { name: "vibe-app-server", version: "3.2.2" },
            },
            request: (method, params, timeoutMs) =>
              Effect.suspend(() => {
                requests.push({ method, params });
                const custom = options.onRequest?.({ method, params, timeoutMs, fake: controls });
                if (isVibeRpcError(custom))
                  return Effect.yieldNow.pipe(Effect.andThen(Effect.fail(custom)));
                if (method === "session/start" || method === "session/resume") {
                  policy = (params.agentConfig as { approvalPolicy: string }).approvalPolicy;
                }
                if (method === "session/approvalPolicy/update")
                  policy = String(params.approvalPolicy);
                if (custom !== undefined) return Effect.succeed(custom);
                switch (method) {
                  case "agents/list":
                    return Effect.succeed({
                      approvalPolicies: [
                        { name: "ask" },
                        { name: "accept-edits" },
                        { name: "smart-approve" },
                        { name: "auto-approve" },
                      ],
                    });
                  case "runtime/read":
                    return Effect.succeed({
                      runtime: {
                        config: { activeModel },
                        contextWindow: 262144,
                        activeApprovalPolicy: { name: policy },
                        bypassToolPermissions: policy === "auto-approve",
                      },
                    });
                  case "config/reload":
                    return Effect.succeed({});
                  case "session/ready/wait":
                    return Effect.succeed({ ready: true });
                  case "config/effective/read":
                    return Effect.succeed({ config: { tools: {} } });
                  case "config/read":
                    return Effect.succeed({
                      config: {
                        activeModel: defaultModels[0] ?? null,
                        models: defaultModels,
                        defaultModelAlias: "test-model",
                        defaultApprovalPolicy: "ask",
                        imagesSupported: true,
                      },
                    });
                  case "setup/status":
                    return Effect.succeed({
                      provider: { name: "mistral" },
                      hasApiKey: true,
                      activeCredentialSource: "process_env",
                    });
                  case "session/start": {
                    if (typeof params.model === "string")
                      activeModel = {
                        alias: params.model,
                        thinking: String(params.reasoningEffort ?? "high"),
                      };
                    currentSessionId = `${prefix}-session-${nextSession++}`;
                    historyBySession.set(currentSessionId, []);
                    return Effect.succeed({ state: makeState(currentSessionId) });
                  }
                  case "session/resume": {
                    const requested =
                      typeof params.sessionId === "string" ? params.sessionId : currentSessionId;
                    currentSessionId = requested;
                    return Effect.succeed({
                      state: makeState(
                        currentSessionId,
                        (params.agentConfig as { cwd?: string }).cwd,
                      ),
                    });
                  }
                  case "session/read":
                    return Effect.succeed({
                      state: {
                        ...makeState(String(params.sessionId)),
                        ...(params.history === null ? { history: null } : {}),
                        ...(params.turns === null ? { turns: null } : {}),
                      },
                    });
                  case "session/stop":
                    return Effect.succeed({ closed: true });
                  case "session/rename":
                    return Effect.succeed({ title: params.title ?? "" });
                  case "session/approvalPolicy/update":
                    return Effect.succeed({ applied: true });
                  case "config/model/write":
                    activeModel = {
                      alias: String(params.modelAlias ?? activeModel.alias),
                      thinking: String(params.reasoningEffort ?? activeModel.thinking),
                    };
                    return Effect.succeed({
                      status: "applied",
                      rejected: false,
                      failures: [],
                      runtime: { config: { activeModel } },
                    });
                  case "session/context/inject":
                    return Effect.succeed({ entries: [] });
                  case "turn/start": {
                    const turnId = `${prefix}-turn-${nextTurn++}`;
                    const turn = {
                      id: turnId,
                      sessionId: currentSessionId,
                      status: "in_progress",
                    };
                    queueMicrotask(() => {
                      emitNotification("turn/started", { sessionId: currentSessionId, turn });
                      if (options.onTurnStart) {
                        options.onTurnStart({ turnId, params, fake: controls });
                      } else if (options.autoReply !== false) {
                        emitTextTurn(turnId, "Hello from fake Vibe");
                      }
                    });
                    return Effect.succeed({ turn });
                  }
                  case "turn/steer": {
                    const turnId =
                      typeof params.expectedTurnId === "string"
                        ? params.expectedTurnId
                        : `${prefix}-turn-1`;
                    const blocks = Array.isArray(params.message) ? params.message : [];
                    const text = blocks
                      .map((b) =>
                        typeof b === "object" &&
                        b !== null &&
                        "text" in b &&
                        typeof b.text === "string"
                          ? b.text
                          : "",
                      )
                      .join("\n");
                    queueMicrotask(() => {
                      emitNotification("history/entryAdded", {
                        sessionId: currentSessionId,
                        turnId,
                        entry: {
                          id: params.clientUserMessageId,
                          sessionId: currentSessionId,
                          turnId,
                          type: "message",
                          role: "user",
                          source: "turn_steer",
                          content: [{ type: "text", text }],
                          generationStatus: "completed",
                        },
                      });
                      options.onTurnSteer?.({ turnId, text, params, fake: controls });
                    });
                    return Effect.succeed({ accepted: true });
                  }
                  case "turn/interrupt": {
                    const turnId =
                      typeof params.expectedTurnId === "string"
                        ? params.expectedTurnId
                        : `${prefix}-turn-1`;
                    queueMicrotask(() => {
                      if (options.onTurnInterrupt) {
                        options.onTurnInterrupt({ turnId, params, fake: controls });
                      } else {
                        emitNotification("turn/completed", {
                          sessionId: currentSessionId,
                          turn: {
                            id: turnId,
                            sessionId: currentSessionId,
                            status: "interrupted",
                          },
                        });
                      }
                    });
                    return Effect.succeed({ accepted: true });
                  }
                  case "callback/result": {
                    queueMicrotask(() => {
                      options.onCallbackResult?.({ params, fake: controls });
                    });
                    return Effect.succeed({});
                  }
                  default:
                    return Effect.fail(
                      new VibeRpcError({
                        operation: method,
                        detail: `Unhandled fake Vibe RPC method: ${method}`,
                      }),
                    );
                }
              }).pipe(Effect.tap(() => options.beforeResponse?.(method) ?? Effect.void)),
            respond: (id, payload) =>
              Effect.sync(() =>
                options.onRespond?.(id, "result" in payload ? payload.result : undefined, controls),
              ),
            onNotification: (handler) => {
              notificationHandlers.add(handler);
              return () => notificationHandlers.delete(handler);
            },
            onServerRequest: (handler) => {
              serverRequestHandlers.add(handler);
              return () => serverRequestHandlers.delete(handler);
            },
            onClose: (handler) => {
              closeHandlers.add(handler);
              return () => closeHandlers.delete(handler);
            },
          };
          return channel;
        }),
    };

    return { host, fake: controls };
  });
