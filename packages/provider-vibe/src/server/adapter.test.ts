import { describe, it, assert } from "@effect/vitest";
import { EnvironmentId, MessageId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId, ChatImageAttachment } from "@t3tools/contracts/chatAttachment";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { ProviderHost } from "@t3tools/provider-core/server/ProviderHost";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";

import { makeVibeMultiplexHost, VibeMultiplexError } from "./multiplexHost.ts";
import { vibeApprovalOptions } from "./protocol.ts";
import { buildVibeContentBlocks } from "./sessionOperations.ts";
import { makeVibeAdapter } from "./adapter.ts";
import { VIBE_PLATFORM_LAYER, makeFakeVibeHost } from "./fakeVibeHost.ts";

describe("VibeAdapter", () => {
  it("distinguishes a persistent command prefix from a one-command grant and keeps denial available", () => {
    const options = vibeApprovalOptions({
      choices: ["approve_for_session", "approve_permanently"],
      grantScopes: {
        approve_for_session: [{ kind: "exact_command", subject: "git diff README.md" }],
        approve_permanently: [{ kind: "command_prefix", subject: "git diff" }],
      },
    });
    assert.include(options[0]?.label ?? "", "exact command");
    assert.include(options[1]?.label ?? "", "command prefix “git diff”");
    assert.equal(options[2]?.decision, "decline");
    assert.deepEqual(
      vibeApprovalOptions({ choices: ["approve_permanently"] }).map((o) => o.decision),
      ["decline"],
    );
  });
  it.effect("refuses a session which silently bypasses supervised permissions", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method }) =>
            method === "runtime/read"
              ? { runtime: { activeApprovalPolicy: { name: "ask" }, bypassToolPermissions: true } }
              : undefined,
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, {
          model: "test-model",
          runtimeMode: "approval-required",
        });
        const result = yield* Effect.exit(client.ensureThread());
        assert.isTrue(Exit.isFailure(result));
        assert.include(String(result), "Vibe applied");
        assert.isFalse(fake.requests.some((r) => r.method === "turn/start"));
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect(
    "keeps interrupted assistant text live and in history, but drops superseded drafts",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const partial = {
            id: "partial",
            type: "message",
            role: "assistant",
            generationStatus: "in_progress",
            content: [{ type: "text", text: "First paragraph" }],
          };
          const outcome = { type: "discarded", cause: "interrupt" };
          const { host } = yield* makeFakeVibeHost({
            onTurnStart: ({ fake, turnId }) =>
              fake.emitNotification("history/entryAdded", {
                sessionId: fake.sessionId(),
                turnId,
                entry: partial,
              }),
            onTurnInterrupt: ({ fake, turnId }) => {
              const sessionId = fake.sessionId();
              fake.emitNotification("history/entryUpdated", {
                sessionId,
                turnId,
                entryId: partial.id,
                patch: [
                  { op: "replace", path: "/generationStatus", value: "completed" },
                  { op: "add", path: "/outcome", value: outcome },
                ],
              });
              fake.emitNotification("turn/completed", {
                sessionId,
                turn: { id: turnId, sessionId, status: "interrupted" },
              });
            },
            onRequest: ({ method, params }) =>
              method === "session/read"
                ? {
                    state: {
                      session: { id: params.sessionId },
                      history: [
                        { ...partial, id: "draft", outcome: { type: "discarded", cause: "retry" } },
                        { ...partial, outcome, generationStatus: "completed" },
                      ],
                    },
                  }
                : undefined,
          });
          const adapter = yield* makeVibeAdapter({
            instanceId: ProviderInstanceId.make("vibe"),
            host,
          });
          const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
          const thread = yield* client.ensureThread();
          const turn = yield* thread.startTurn("start");
          const before = yield* client.awaitEventOf("message.updated", (e) => e.message.streaming);
          yield* turn.interrupt();
          assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
          const after = client.eventsOf("message.updated").at(-1)?.message;
          assert.equal(after?.id, before.message.id);
          assert.equal(after?.text, "First paragraph");
          assert.isFalse(after?.streaming);
          const snapshot = yield* client.session.readThreadSnapshot({
            providerThread: thread.currentProviderThread(),
          });
          assert.deepEqual(
            snapshot.messages.map((m) => m.text),
            ["First paragraph"],
          );
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect("reads older history in order and ignores a child terminal on the parent channel", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host } = yield* makeFakeVibeHost({
          onRequest: ({ method, params }) => {
            if (method !== "session/read") return;
            const previous = (params.history as { cursor?: string }).cursor === "previous";
            const text = previous ? "first" : "second";
            return {
              state: {
                session: { id: params.sessionId },
                historyBeforeCursor: previous ? null : "previous",
                history: [
                  { type: "message", id: text, role: "user", content: [{ type: "text", text }] },
                ],
              },
            };
          },
          onTurnStart: ({ turnId, fake }) => {
            fake.emitNotification("turn/completed", {
              sessionId: "child",
              turn: { id: turnId, sessionId: "child", status: "failed" },
            });
            fake.emitTextTurn(turnId, "parent response");
          },
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        const response = yield* thread.turn("hello");
        assert.equal(response.terminal.status, "completed");
        const snapshot = yield* client.session.readThreadSnapshot({
          providerThread: thread.currentProviderThread(),
        });
        assert.deepEqual(
          snapshot.messages.map((m) => m.text),
          ["first", "second"],
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect(
    "keeps MCP credentials separate across sessions and passes through configured servers",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sessions = yield* McpProviderSessions.McpProviderSessions;
          const instanceId = ProviderInstanceId.make("vibe-native");
          const endpoints = new Set<string>();
          for (const [thread, session] of [
            ["a", "first"],
            ["b", "second"],
            ["a", "rotated"],
          ] as const) {
            const threadId = ThreadId.make(thread);
            const authorizationHeader = "Bearer synthetic-" + session;
            yield* sessions.set({
              threadId,
              providerSessionId: session,
              providerInstanceId: instanceId,
              environmentId: EnvironmentId.make("test"),
              endpoint: "http://127.0.0.1:43123/mcp?keep=1",
              authorizationHeader,
              browserToolsAvailable: true,
              tools: {
                servers: [
                  {
                    name: "docs",
                    transport: { type: "stdio", command: "docs", args: [], env: [] },
                  },
                ],
                disabledSkills: [],
                fingerprint: "docs",
              },
            });
            const { host, fake } = yield* makeFakeVibeHost();
            const adapter = yield* makeVibeAdapter({
              instanceId,
              host,
            });
            const h = yield* AdapterHarness.open(adapter, { threadId, model: "test-model" });
            yield* h.ensureThread({ threadId });
            const config = fake.requests.find((r) => r.method === "session/start")?.params
              .agentConfig as {
              mcpServers: [
                { url: string; headers: { Authorization: string } },
                { transport: string; name: string; command: string },
              ];
            };
            assert.deepInclude(config.mcpServers[1], {
              transport: "stdio",
              name: "docs",
              command: "docs",
            });
            const server = config.mcpServers[0];
            const url = new URL(server.url);
            assert.equal(url.pathname, "/mcp");
            assert.equal(url.searchParams.get("keep"), "1");
            assert.notInclude(server.url, "synthetic");
            assert.equal(server.headers.Authorization, authorizationHeader);
            endpoints.add(server.url);
          }
          assert.equal(endpoints.size, 3);
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect(
    "attaches a restart to the live Vibe turn and drains updates received during resume",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sessionId = "vibe-test-session-1";
          const nativeId = "vibe-test-turn-1";
          const entry = {
            id: "answer",
            createdAt: 1_760_000_000_000,
            sessionId,
            turnId: nativeId,
            type: "message",
            role: "assistant",
            generationStatus: "in_progress",
            content: [{ type: "text", text: "Recovered" }],
          };
          const { host, fake } = yield* makeFakeVibeHost({
            onTurnStart: ({ turnId, fake }) => {
              if (turnId !== nativeId) return fake.emitTextTurn(turnId, "New answer");
              fake.emitNotification("history/entryAdded", { sessionId, turnId, entry });
            },
            onRequest: ({ method, fake }) => {
              if (method !== "session/resume") return;
              fake.emitNotification("history/entryUpdated", {
                sessionId,
                turnId: nativeId,
                entryId: entry.id,
                patch: [
                  { op: "append", path: "/content/0/text", value: " answer" },
                  { op: "replace", path: "/generationStatus", value: "completed" },
                ],
              });
              fake.emitNotification("turn/completed", {
                sessionId,
                turn: { sessionId, id: nativeId, status: "completed" },
              });
              return {
                state: {
                  session: { id: sessionId, status: { type: "running", activeTurnId: nativeId } },
                  turns: [{ sessionId, id: nativeId, status: "in_progress" }],
                  history: [
                    {
                      id: "already-shown",
                      sessionId,
                      turnId: nativeId,
                      type: "message",
                      role: "assistant",
                      generationStatus: "completed",
                      content: [{ type: "text", text: "Previous step" }],
                    },
                    {
                      id: "cmd",
                      sessionId,
                      turnId: nativeId,
                      type: "effect",
                      generationStatus: "completed",
                      detail: { kind: "shell", input: { command: "echo hello" } },
                      state: { status: "completed", outputText: "hello" },
                    },
                    entry,
                  ],
                },
              };
            },
          });
          const adapter = yield* makeVibeAdapter({
            instanceId: ProviderInstanceId.make("vibe-native"),
            host,
          });
          const old = yield* AdapterHarness.open(adapter, { model: "test-model" });
          const thread = yield* old.ensureThread();
          const original = yield* thread.startTurn("Do this once");
          const before = yield* old.awaitEventOf("message.updated", (e) => e.message.streaming);
          const first = yield* original.awaitStarted();
          yield* fake.disconnect();
          yield* original.awaitTerminal();
          const next = yield* AdapterHarness.open(adapter, { model: "test-model" });
          const restart = RunId.make("resume-run");
          const resumed = yield* next.session.resumeThread({
            providerThread: thread.currentProviderThread(),
            restartContinuationRunId: restart,
            restartNativeTurnId: nativeId,
            restartCompletedItemIds: new Set(["already-shown"]),
          });
          const restored = yield* next.ensureThread({ existingProviderThread: resumed });
          const turn = yield* restored.startTurn("Continue", {
            runId: restart,
            runOrdinal: 2,
            restartContinuationOfRunId: original.runId,
          });
          assert.lengthOf(
            fake.requests.filter((r) => r.method === "turn/start"),
            1,
          );
          assert.lengthOf(
            fake.requests.filter((r) => r.method === "session/context/inject"),
            1,
          );
          const started = yield* turn.awaitStarted();
          assert.equal(started.nativeTurnRef?.nativeId, nativeId);
          assert.notEqual(started.id, first.id);
          assert.equal((yield* turn.awaitTerminal()).status, "completed");
          assert.equal(next.assistantText(turn), "Recovered answer");
          const reply = next.eventsOf("message.updated").at(-1)?.message;
          assert.equal(reply?.createdAt.epochMilliseconds, entry.createdAt);
          assert.equal(reply?.id, before.message.id);
          assert.isTrue(
            next
              .eventsOf("turn_item.updated")
              .some(
                (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "completed",
              ),
          );
          assert.lengthOf(next.terminals(), 1);
          assert.equal((yield* restored.turn("New work")).terminal.status, "completed");
          assert.lengthOf(
            fake.requests.filter((r) => r.method === "turn/start"),
            2,
          );
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("accepts a completed snapshot only for the exact interrupted native turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const sessionId = "vibe-test-session-1";
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method }) =>
            method === "session/resume"
              ? {
                  state: {
                    session: { id: sessionId, status: { type: "idle" } },
                    turns: [
                      {
                        sessionId,
                        id: "done",
                        status: "completed",
                        finalAnswer: "Finished before reconnect",
                      },
                    ],
                    history: [
                      {
                        type: "message",
                        id: "first",
                        turnId: "done",
                        role: "assistant",
                        generationStatus: "completed",
                        content: [{ type: "text", text: "Before the tool" }],
                      },
                      { type: "effect", id: "tool", turnId: "done", generationStatus: "completed" },
                      {
                        type: "message",
                        id: "answer",
                        role: "assistant",
                        turnId: "done",
                        generationStatus: "completed",
                        outcome: { type: "discarded", cause: "retry" },
                        content: [{ type: "text", text: "Discarded draft" }],
                      },
                    ],
                  },
                }
              : undefined,
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe-native"),
          host,
        });
        const original = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* original.ensureThread();
        for (const id of ["done", "unrelated"]) {
          const next = yield* AdapterHarness.open(adapter, { model: "test-model" });
          const runId = RunId.make("restart-" + id);
          const resumed = yield* next.session.resumeThread({
            providerThread: thread.currentProviderThread(),
            restartContinuationRunId: runId,
            restartNativeTurnId: id,
          });
          const restored = yield* next.ensureThread({ existingProviderThread: resumed });
          const result = yield* restored.turn("Continue", {
            runId,
            restartContinuationOfRunId: RunId.make("source"),
          });
          assert.equal(result.terminal.status, "completed");
          assert.deepEqual(
            next
              .eventsOf("message.updated")
              .map((e) => e.message.text)
              .filter(Boolean),
            id === "done"
              ? ["Before the tool", "Finished before reconnect"]
              : ["Hello from fake Vibe"],
          );
        }
        assert.lengthOf(
          fake.requests.filter((r) => r.method === "turn/start"),
          1,
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect(
    "transfers a restart load to its retry and stops only the abandoned owner's native turn",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const { host, fake } = yield* makeFakeVibeHost({
            onRequest: ({ method, params }) =>
              method === "session/resume"
                ? {
                    state: {
                      session: {
                        id: params.sessionId,
                        status: { type: "running", activeTurnId: "live" },
                      },
                    },
                  }
                : undefined,
          });
          const adapter = yield* makeVibeAdapter({
            instanceId: ProviderInstanceId.make("vibe-native"),
            host,
          });
          const original = yield* AdapterHarness.open(adapter, { model: "test-model" });
          const thread = yield* original.ensureThread();
          const next = yield* AdapterHarness.open(adapter, { model: "test-model" });
          const runId = RunId.make("restart");
          const retryRunId = RunId.make("retry");
          const providerThread = yield* next.session.resumeThread({
            providerThread: thread.currentProviderThread(),
            restartContinuationRunId: runId,
            restartNativeTurnId: "live",
          });
          yield* next.session.retryRestartLoad!({ providerThread, runId, retryRunId });
          yield* next.session.endRestartLoad!({ providerThread, runId });
          assert.isFalse(fake.requests.some((r) => r.method === "turn/interrupt"));
          yield* next.session.endRestartLoad!({ providerThread, runId: retryRunId });
          assert.deepEqual(
            fake.requests.filter((r) => r.method === "turn/interrupt").map((r) => r.params),
            [{ sessionId: fake.sessionId(), expectedTurnId: "live" }],
          );
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("stops a session when Vibe starts work but does not confirm the turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        for (const code of ["timeout", "internal_error"]) {
          const { host, fake } = yield* makeFakeVibeHost({
            onRequest: ({ method, fake }) => {
              if (method !== "turn/start") return;
              const sessionId = fake.sessionId();
              fake.emitNotification("turn/started", {
                sessionId,
                turn: { sessionId, id: "lost", status: "in_progress" },
              });
              return new VibeMultiplexError({
                operation: method,
                detail: "Failed after start",
                code,
              });
            },
          });
          const adapter = yield* makeVibeAdapter({
            instanceId: ProviderInstanceId.make("vibe"),
            host,
          });
          const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
          const thread = yield* client.ensureThread();
          assert.isTrue(Exit.isFailure(yield* Effect.exit(thread.startTurn("work"))));
          assert.deepEqual(fake.requests.at(-1), {
            method: "session/stop",
            params: { sessionId: fake.sessionId() },
          });
          assert.isTrue(Exit.isFailure(yield* client.awaitStreamExit()));
        }
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("marks a handoff unsent only if Vibe refused the injection itself", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let refuse = "session/context/inject";
        const { host } = yield* makeFakeVibeHost({
          onRequest: ({ method }) =>
            method === refuse
              ? new VibeMultiplexError({
                  operation: method,
                  code: "invalid_params",
                  detail: "Refused",
                })
              : undefined,
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        const send = thread
          .startTurn("context\nnew message", { inlineContextLength: 8 })
          .pipe(Effect.flip);
        const rejectedContext = yield* send;
        assert(rejectedContext._tag === "ProviderAdapterTurnStartError");
        assert.isTrue(rejectedContext.refusedBeforePrompt);
        refuse = "turn/start";
        const rejectedTurn = yield* send;
        assert(rejectedTurn._tag === "ProviderAdapterTurnStartError");
        assert.isUndefined(rejectedTurn.refusedBeforePrompt);
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect("ends the event stream when an idle daemon exits so the session can reopen", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost();
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        yield* thread.turn("hello");
        yield* fake.disconnect();
        assert.isTrue(Exit.isFailure(yield* client.awaitStreamExit()));
        assert.lengthOf(client.terminals(), 1);
        assert.equal(thread.currentProviderThread().status, "idle");
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("refuses a rejected model before offering context or sending a prompt", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method }) =>
            method === "config/model/write"
              ? { status: "applied", failures: ["Unknown model"] }
              : undefined,
        });
        const instanceId = ProviderInstanceId.make("vibe");
        const adapter = yield* makeVibeAdapter({ instanceId, host });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        const result = yield* Effect.exit(
          thread.startTurn("hello", { modelSelection: { instanceId, model: "unavailable" } }),
        );
        assert.isTrue(Exit.isFailure(result));
        assert.isFalse(
          fake.requests.some(
            (r) => r.method === "session/context/inject" || r.method === "turn/start",
          ),
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("interrupts abandoned work on ordinary resume without replaying a lost request", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost();
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe-native"),
          host,
        });
        const first = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* first.ensureThread();
        const next = yield* AdapterHarness.open(adapter, { model: "test-model" });
        yield* next.session.resumeThread({
          providerThread: thread.currentProviderThread(),
        });
        assert.equal(
          fake.requests.find((r) => r.method === "session/resume")?.params.interruptLeftTurn,
          true,
        );
        assert.isFalse(fake.requests.some((r) => r.method === "callback/result"));
        for (const { method, params } of fake.requests) {
          if (method === "session/start" || method === "session/resume")
            assert.includeMembers(
              (params.agentConfig as { disabledTools: string[] }).disabledTools,
              ["cron", "create_goal", "update_goal"],
            );
        }
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.live.skipIf(HostProcess.Platform.defaultValue() === "win32")(
    "starts a fresh process after the first one fails to initialize",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const cwd = yield* fs.makeTempDirectoryScoped();
          const binaryPath = `${cwd}/vibe-app-server`;
          yield* fs.writeFileString(
            binaryPath,
            `#!/usr/bin/env node
const fs = require("node:fs");
const first = !fs.existsSync("started");
fs.writeFileSync("started", "");
require("node:readline").createInterface({input: process.stdin}).on("line", line => {
  const {channelId, message} = JSON.parse(line);
  if (message?.method !== "initialize") return;
  const response = first ? {error:{code:-32603,message:"Startup failed"}} : {result:{}};
  console.log(JSON.stringify({channelId,message:{id:message.id,jsonrpc:"2.0",...response}}));
});
`,
          );
          yield* fs.chmod(binaryPath, 0o700);
          const host = yield* makeVibeMultiplexHost({
            binaryPath,
            cwd,
            environment: { PATH: (yield* HostProcess.Environment).PATH },
          });
          assert.equal((yield* Effect.flip(host.openChannel())).detail, "Startup failed");
          yield* host.openChannel();
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.live.skipIf(HostProcess.Platform.defaultValue() === "win32")(
    "keeps multiplexed channels live across oversized snapshots and rejects only the oversized reply",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const cwd = yield* fs.makeTempDirectoryScoped();
          const binaryPath = `${cwd}/vibe-app-server`;
          yield* fs.writeFileString(
            binaryPath,
            `#!/usr/bin/env node
const lines = require("node:readline").createInterface({ input: process.stdin });
const block = Buffer.alloc(1024 * 1024, "x");
lines.on("line", line => {
  const {channelId, message} = JSON.parse(line);
  if (message?.id === undefined) return;
  const {id, method} = message;
  const send = frame => JSON.stringify({channelId, message: {jsonrpc: "2.0", ...frame}});
  const oversized = frame => {
    const [head, tail] = send(frame).split("PAYLOAD");
    process.stdout.write(head);
    for (let i = 0; i < 128; i++) process.stdout.write(block);
    process.stdout.write(tail + "\\r\\n");
  };
  if (method === "turn/start") {
    oversized({method:"session/snapshot", params:{state:{history:["PAYLOAD"]}}});
    console.log(send({method:"turn/completed", params:{}}));
  }
  if (method === "session/read") return oversized({id, result:"PAYLOAD"});
  if (method === "turn/steer") return oversized({method:"history/entryAdded", params:{entry:"PAYLOAD"}});
  console.log(send({id, result:{channelId}}));
});
`,
          );
          yield* fs.chmod(binaryPath, 0o700);
          const host = yield* makeVibeMultiplexHost({
            binaryPath,
            cwd,
            environment: { PATH: (yield* HostProcess.Environment).PATH },
          });
          const first = yield* host.openChannel();
          const second = yield* host.openChannel();
          const events: string[] = [];
          first.onNotification(({ method }) => events.push(method));
          yield* first.request("turn/start", {});
          assert.deepEqual(events, ["turn/completed"]);
          const failure = yield* first.request("session/read", {}).pipe(Effect.asVoid, Effect.flip);
          assert.equal(failure.operation, "session/read");
          assert.equal(failure.code, "frame_too_large");
          for (const channel of [first, second]) {
            assert.deepEqual(yield* channel.request("config/read", {}), {
              channelId: channel.channelId,
            });
          }
          const closed = yield* first.request("turn/steer", {}).pipe(Effect.asVoid, Effect.flip);
          assert.include(closed.detail, "exceeds");
          assert.deepEqual(yield* second.request("config/read", {}), {
            channelId: second.channelId,
          });
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("sends saved images inline without exposing the T3 attachment path", () =>
    Effect.gen(function* () {
      const providerHost = yield* ProviderHost;
      const fileSystem = yield* FileSystem.FileSystem;
      const bytes = Buffer.from("iVBORw0KGgo=", "base64");
      const image = ChatImageAttachment.make({
        id: ChatAttachmentId.make("screenshot"),
        type: "image",
        name: "scan.jpg",
        mimeType: "image/jpeg",
        sizeBytes: bytes.length,
      });
      const path = providerHost.resolveAttachmentPath(image)!;
      yield* fileSystem.writeFile(path, bytes);
      const blocks = buildVibeContentBlocks({
        providerHost,
        fileSystem,
        message: {
          messageId: MessageId.make("image-message"),
          text: "Read this",
          attachments: [image],
          createdBy: "user",
          creationSource: "web",
        },
      });
      assert.deepStrictEqual(yield* blocks, [
        { type: "text", text: "Read this" },
        {
          type: "image",
          attachment: {
            source: { kind: "inline", data: "iVBORw0KGgo=" },
            alias: "scan.jpg",
            mimeType: "image/png",
          },
        },
      ]);
      yield* fileSystem.remove(path);
      assert.strictEqual((yield* Effect.flip(blocks)).reason, "attachment_unreadable");
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("settles a child's approval that expires while the next prompt is rejected", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let parentDone = false;
        const { host } = yield* makeFakeVibeHost({
          onRequest: ({ method, fake }) => {
            if (method !== "turn/start" || !parentDone) return;
            fake.emitNotification("history/entryUpdated", {
              sessionId: "child",
              turnId: "child-turn",
              entryId: "approval",
              patch: [
                {
                  op: "replace",
                  path: "/state",
                  value: { status: "expired", reason: "timeout" },
                },
              ],
            });
            return new VibeMultiplexError({
              operation: method,
              detail: "Rejected",
              code: "conflict",
            });
          },
          onTurnStart: ({ turnId, fake }) => {
            parentDone = true;
            fake.sendServerRequest(1, "callback/call", {
              callback: {
                id: "approval",
                sessionId: "child",
                turnId: "child-turn",
                type: "callback",
                callbackId: "cb",
                detail: {
                  kind: "approval",
                  effect: { kind: "shell", input: { command: "echo hello" } },
                  choices: ["approve", "deny"],
                },
                state: { status: "open" },
              },
            });
            fake.emitTextTurn(turnId, "Parent done");
          },
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        yield* thread.turn("delegate");
        assert.deepInclude(client.requests()[0], { status: "pending", providerTurnId: null });
        assert.isTrue(yield* client.session.hasPendingBackgroundWork!);
        assert.isTrue(Exit.isFailure(yield* Effect.exit(thread.startTurn("next"))));
        assert.isFalse(yield* client.session.hasPendingBackgroundWork!);
        yield* client.awaitEventOf(
          "runtime_request.updated",
          (event) => event.runtimeRequest.status === "cancelled",
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("steers without interrupting the turn and streams JSON Patch deltas", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost({
          autoReply: false,
          onTurnSteer: ({ turnId, text, fake: f }) => {
            const msgId = "entry-assistant-1";
            f.emitNotification("history/entryAdded", {
              sessionId: f.sessionId(),
              turnId,
              entry: {
                id: msgId,
                sessionId: f.sessionId(),
                turnId,
                type: "message",
                role: "assistant",
                content: [{ type: "text", text: "Hello " }],
                generationStatus: "in_progress",
              },
            });
            f.emitNotification("history/entryUpdated", {
              sessionId: f.sessionId(),
              turnId,
              entryId: msgId,
              patch: [
                { op: "append", path: "/content/0/text", value: `steered: ${text}` },
                { op: "replace", path: "/generationStatus", value: "completed" },
              ],
            });
            f.emitNotification("session/statsUpdated", {
              sessionId: f.sessionId(),
              stats: {
                contextTokens: 12345,
                lastTurnPromptTokens: 300,
                lastTurnCachedTokens: 120,
                lastTurnCompletionTokens: 40,
              },
              contextWindow: 262144,
            });
            f.emitNotification("turn/completed", {
              sessionId: f.sessionId(),
              turn: { id: turnId, sessionId: f.sessionId(), status: "completed" },
            });
          },
        });

        const instanceId = ProviderInstanceId.make("vibe-native");
        const adapter = yield* makeVibeAdapter({ instanceId, host });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        const turn = yield* thread.startTurn("Start working");
        yield* turn.steer("Focus on tests");
        const terminal = yield* turn.awaitTerminal();

        assert.equal(terminal.status, "completed");
        assert.isFalse(fake.requests.some((r) => r.method === "turn/interrupt"));
        assert.deepEqual(
          client.eventsOf("steer.updated").map((event) => event.status),
          ["pending", "completed"],
        );
        assert.equal(client.assistantText(turn), "Hello steered: Focus on tests");
        assert.deepInclude(
          client.eventsOf("provider_turn.updated").at(-1)?.providerTurn.tokenUsage,
          {
            usedTokens: 12345,
            maxTokens: 262144,
            inputTokens: 300,
            cachedInputTokens: 120,
            outputTokens: 40,
          },
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("changes the model for this session without changing Vibe defaults", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost();
        const instanceId = ProviderInstanceId.make("vibe-native");
        const adapter = yield* makeVibeAdapter({ instanceId, host });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        yield* thread.turn("first");
        yield* thread.turn("same model");
        const injections = () => fake.requests.filter((r) => r.method === "session/context/inject");
        assert.lengthOf(injections(), 1);
        yield* thread.applyModel({
          instanceId,
          model: "other-model",
          options: [{ id: "reasoningEffort", value: "high" }],
        });
        const write = fake.requests.find((r) => r.method === "config/model/write");
        assert.deepInclude(write?.params, { sessionOnly: true, modelAlias: "other-model" });
        yield* thread.turn("new model", { modelSelection: { instanceId, model: "other-model" } });
        assert.lengthOf(injections(), 2);
        assert.include(JSON.stringify(injections()[1]?.params.input), "other-model");
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
});
