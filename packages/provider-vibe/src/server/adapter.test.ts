import { describe, it, assert } from "@effect/vitest";
import {
  CheckpointId,
  EnvironmentId,
  MessageId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId, ChatImageAttachment } from "@t3tools/contracts/chatAttachment";
import { TOOL_STOPPED_AWAITING_APPROVAL } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { ProviderHost } from "@t3tools/provider-core/server/ProviderHost";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { threadErrorSummary } from "@t3tools/shared/orchestrationV2ThreadError";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";

import { makeVibeHost, type VibeHost, VibeRpcError, VibeSessionClosedError } from "./stdioHost.ts";
import { vibeApprovalOptions } from "./protocol.ts";
import { buildVibeContentBlocks, VIBE_CAPTAIN_ENVIRONMENT } from "./sessionOperations.ts";
import { readVibeSettings } from "./settingsFiles.ts";
import { makeVibeAdapter } from "./adapter.ts";
import { VIBE_PLATFORM_LAYER, makeFakeVibeHost } from "./fakeVibeHost.ts";

describe("VibeAdapter", () => {
  it.effect("resumes a suspended goal without also replaying the step left by a crash", () =>
    Effect.gen(function* () {
      const goal = {
        goalId: "g1",
        objective: "Fix the build",
        revision: 3,
        status: "paused",
        statusReason: "suspended",
      };
      const { host, fake } = yield* makeFakeVibeHost({
        onRequest: ({ method, params, fake }) => {
          if (method === "session/resume")
            return { state: { session: { id: params.sessionId, goal, status: { type: "idle" } } } };
          if (method === "goal/get") return { goal };
          if (method !== "goal/set") return;
          const sessionId = fake.sessionId();
          fake.emitNotification("turn/started", { sessionId, turn: { id: "next" } });
          fake.emitNotification("session/updated", {
            sessionId,
            patch: [{ op: "replace", path: "/goal/status", value: "complete" }],
          });
          fake.emitTextTurn("next", "Build fixed");
          return { goal: { ...goal, status: "active", revision: 4 } };
        },
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const original = yield* AdapterHarness.open(adapter);
      const thread = yield* original.ensureThread();
      const next = yield* AdapterHarness.open(adapter);
      const runId = RunId.make("restart");
      const resumed = yield* next.session.resumeThread({
        providerThread: {
          ...thread.currentProviderThread(),
          goal: { objective: goal.objective, status: "active" },
        },
        restartContinuationRunId: runId,
        restartNativeTurnId: "crashed-step",
      });
      // Without interruptLeftTurn, Vibe starts the abandoned model request during session/resume.
      assert.isTrue(
        fake.requests.find((r) => r.method === "session/resume")?.params.interruptLeftTurn,
      );
      const restored = yield* next.ensureThread({ existingProviderThread: resumed });
      const { terminal } = yield* restored.turn("Continue", { runId, runOrdinal: 2 });
      assert.equal(terminal.status, "completed");
      assert.equal(restored.currentProviderThread().goal?.status, "complete");
      assert.equal(next.assistantText(), "Build fixed");
      assert.isFalse(fake.requests.some((r) => r.method === "turn/start"));
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect(
    "interrupts a goal step bound before its start notification and keeps the objective",
    () =>
      Effect.gen(function* () {
        let goal: { goalId: string; revision: number; objective: string; status: string } | null =
          null;
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method, params, fake }) => {
            if (method === "goal/get") return { goal };
            if (method === "goal/set") {
              goal = {
                goalId: "g",
                revision: (goal?.revision ?? 0) + 1,
                objective: goal?.objective ?? String(params.objective),
                status: String(params.status),
              };
              return { goal };
            }
            if (method === "session/read")
              return {
                state: {
                  session: {
                    id: fake.sessionId(),
                    goal,
                    status: { type: "running", activeTurnId: "next" },
                  },
                },
              };
          },
        });
        const client = yield* AdapterHarness.open(
          yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host }),
        );
        const thread = yield* client.ensureThread();
        const turn = yield* thread.startTurn("/goal Fix the build");
        yield* turn.awaitStarted();
        yield* turn.interrupt();
        assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
        assert.equal(
          fake.requests.find((r) => r.method === "turn/interrupt")?.params.expectedTurnId,
          "next",
        );
        yield* thread.turn("/goal status");
        assert.deepInclude(thread.currentProviderThread().goal, {
          objective: "Fix the build",
          status: "paused",
        });
        assert.lengthOf(
          fake.requests.filter((r) => r.method === "goal/set"),
          2,
        );
      }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect(
    "requires a fresh decision for each supervised shell call, including an allowlisted one",
    () =>
      Effect.gen(function* () {
        const answers: unknown[] = [];
        const { host } = yield* makeFakeVibeHost({
          onRequest: ({ method }) =>
            method === "config/effective/read"
              ? { config: { tools: { bash: { allowlist: ["pwd"] } } } }
              : undefined,
          onTurnStart: ({ fake, turnId }) => {
            const request = (id: number) =>
              fake.sendServerRequest(id, "hooks/invoke", {
                hookId: "t3.command",
                hookType: "pre_tool",
                sessionId: fake.sessionId(),
                turnId,
                input: {
                  toolName: "file_system.bash",
                  toolCallId: `call-${id}`,
                  toolInput: { command: "pwd" },
                },
              });
            request(1);
            request(2);
          },
          onRespond: (id, result, fake) => {
            answers.push([id, result]);
            if (answers.length === 2) fake.emitTextTurn("vibe-test-turn-1", "Done");
          },
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter);
        const thread = yield* client.ensureThread();
        const turn = yield* thread.startTurn("Check twice");
        const first = yield* turn.awaitRequest();
        yield* turn.respond({ requestId: first.id, decision: "accept" });
        const second = yield* turn.awaitRequest((request) => request.id !== first.id);
        yield* Effect.flip(turn.respond({ requestId: second.id, decision: "acceptForSession" }));
        yield* turn.respond({
          requestId: second.id,
          decision: "decline",
          feedback: "Already checked",
        });
        assert.equal((yield* turn.awaitTerminal()).status, "completed");
        assert.deepEqual(answers, [
          [1, { decision: "allow" }],
          [2, { decision: "deny", reason: "User declined the command. Already checked" }],
        ]);
      }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("blocks Supervised before sending when the Vibe server ignored the command hook", () =>
    Effect.gen(function* () {
      const { host, fake } = yield* makeFakeVibeHost({ registeredClientHooks: [] });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, { runtimeMode: "full-access" });
      const thread = yield* client.ensureThread();
      const error = yield* Effect.flip(
        thread.startTurn("Check", { runtimePolicy: { runtimeMode: "approval-required" } }),
      );
      assert.include(makeProviderFailure({ cause: error }).message, "command hook");
      assert.isFalse(fake.requests.some((request) => request.method === "turn/start"));
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect("expires a command hook when Vibe skips the call before the turn ends", () =>
    Effect.gen(function* () {
      const responses: unknown[] = [];
      const { host, fake } = yield* makeFakeVibeHost({
        onTurnStart: ({ fake, turnId }) =>
          fake.sendServerRequest(1, "hooks/invoke", {
            hookId: "t3.command",
            hookType: "pre_tool",
            sessionId: fake.sessionId(),
            turnId,
            input: {
              toolName: "process.start",
              toolCallId: "call",
              toolInput: {
                command: "echo test",
                env: { EXAMPLE: "private-value" },
              },
            },
          }),
        onRespond: (_, result) => responses.push(result),
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter);
      const thread = yield* client.ensureThread();
      const turn = yield* thread.startTurn("Run");
      const request = yield* turn.awaitRequest();
      const started = yield* turn.awaitStarted();
      const turnId = started.nativeTurnRef!.nativeId!;
      fake.emitNotification("history/entryAdded", {
        sessionId: fake.sessionId(),
        turnId,
        entry: {
          type: "notice",
          id: "notice-1",
          detail: {
            kind: "hook_completed",
            hookName: "t3.command",
            scope: "pre_tool",
            toolCallId: "call",
            status: "error",
          },
        },
      });
      yield* client.awaitEventOf(
        "runtime_request.updated",
        (e) => e.runtimeRequest.id === request.id && e.runtimeRequest.status === "cancelled",
      );
      const item = client.turnItems().find((i) => i.type === "approval_request");
      assert.include(item?.reason ?? "", "EXAMPLE");
      assert.notInclude(JSON.stringify(item), "private-value");
      yield* Effect.flip(turn.respond({ requestId: request.id, decision: "accept" }));
      assert.deepEqual(responses, []);
      fake.emitTextTurn(turnId, "Skipped");
      yield* turn.awaitTerminal();
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it("drops unbounded permanent grants and keeps denial available", () => {
    const options = vibeApprovalOptions({
      choices: ["approve_for_session", "approve_permanently"],
      grantScopes: {
        approve_for_session: [{ kind: "exact_command", subject: "git diff README.md" }],
        approve_permanently: [{ kind: "command_prefix", subject: "git diff" }],
      },
    });
    assert.deepEqual(
      options.map((o) => o.decision),
      ["acceptForSession", "acceptAlways", "decline"],
    );
    assert.deepEqual(
      vibeApprovalOptions({ choices: ["approve_permanently"] }).map((o) => o.decision),
      ["decline"],
    );
    const tool = [{ kind: "tool", subject: "mcp_example.create" }];
    assert.deepEqual(
      vibeApprovalOptions({
        choices: ["approve", "approve_for_session", "approve_permanently"],
        grantScopes: { approve_for_session: tool, approve_permanently: tool },
      }).map((o) => o.decision),
      ["accept", "acceptForSession", "decline"],
    );
  });
  it.effect("notices an edit in every file Vibe takes tool rules from", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped();
      const cwd = `${root}/link`;
      yield* fs.makeDirectory(`${root}/repo/app`, { recursive: true });
      yield* fs.symlink(`${root}/repo/app`, cwd);
      const read = readVibeSettings({ HOME: root, VIBE_HOME: "~/vibe" }, cwd);
      let previous = yield* read;
      for (const file of [
        "vibe/config.toml",
        "vibe/config.d/tools.toml",
        "repo/.vibe/config.toml",
        "repo/app/.vibe/config.toml",
      ]) {
        yield* fs.makeDirectory(`${root}/${file.slice(0, file.lastIndexOf("/"))}`, {
          recursive: true,
        });
        yield* fs.writeFileString(`${root}/${file}`, "a = 1");
        const next = yield* read;
        assert.notEqual(next, previous, file);
        assert.equal(yield* read, next);
        previous = next;
      }
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect("refuses a session which silently bypasses supervised permissions", () =>
    Effect.scoped(
      Effect.gen(function* () {
        for (const [method, response] of [
          [
            "runtime/read",
            {
              runtime: {
                activeApprovalPolicy: { name: "ask" },
                bypassToolPermissions: true,
                config: { activeModel: { alias: "test-model", thinking: "high" } },
              },
            },
          ],
          ["config/effective/read", { config: { tools: { bash: { permission: "always" } } } }],
          [
            "config/effective/read",
            { config: { tools: { write_file: { permission: "never", allowlist: ["*"] } } } },
          ],
          ["config/effective/read", { config: {} }],
        ] as const) {
          const { host, fake } = yield* makeFakeVibeHost({
            onRequest: (request) => (request.method === method ? response : undefined),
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
          assert.match(String(result), /tool settings|access mode/);
          assert.isFalse(fake.requests.some((r) => r.method === "turn/start"));
        }
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  // What Vibe 3.2.9 does when only default_approval_policy offers Auto.
  const refuseAutoUntilReopened = (reason: string) => {
    let reopened = false;
    return ({ method, params }: { method: string; params: Record<string, unknown> }) => {
      if (method === "session/resume") reopened = true;
      if (reopened || params.approvalPolicy !== "smart-approve") return;
      return new VibeRpcError({
        operation: method,
        code: "invalid_params",
        detail: `Agent 'smart-approve' ${reason}`,
      });
    };
  };

  it.effect("rechecks edited tool rules before each supervised turn", () =>
    Effect.gen(function* () {
      const safe = {
        todo: { permission: "always" },
        read_file: { permission: "always", allowlist: ["/project/docs/*"] },
        write_file: { permission: "always", allowlist: ["vibe-path:directory_recursive:/a/../b"] },
        bash: {
          allowlist: ["git status", "npm *", "[", "/opt/tools/*"],
          // What Vibe saves when the user always allows "ls /" and a shell test.
          allowlist_extra: [
            "vibe-path:exact:/",
            "[ -f a ]\n[ -f b* ]",
            "\\ls *.txt > out.txt",
            '[[ "$X" =~ ^[a-z]*$ ]]',
            "[void][IO.Path]::Combine($a, '*.txt')",
          ],
        },
      };
      let file: Record<string, unknown> = safe;
      // Vibe reports the rules it loaded, even after an edit it already applies.
      let loaded = file;
      let editDuringLoad: typeof file | undefined;
      const refuse = refuseAutoUntilReopened("is not available.");
      const { host, fake } = yield* makeFakeVibeHost({
        settings: () => JSON.stringify(file),
        onRequest: (request) => {
          if (request.method === "config/reload" || request.method === "session/resume") {
            loaded = file = editDuringLoad ?? file;
            editDuringLoad = undefined;
          }
          if (request.method === "config/effective/read") return { config: { tools: loaded } };
          return refuse(request);
        },
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, {
        model: "test-model",
        runtimeMode: "auto-accept-edits",
      });
      const thread = yield* client.ensureThread();
      const sent = (method: string) => fake.requests.filter((r) => r.method === method).length;
      yield* thread.turn("safe rules");
      yield* thread.turn("same rules");
      // A reload can wait on Vibe's remote services, so an unchanged file must not cause one.
      assert.equal(sent("config/reload"), 0);
      for (const [tool, rule] of [
        ["bash", { permission: "always" }],
        ["read_file", { allowlist: ["*"] }],
        ["write_file", { allowlist: ["[!z]*"] }],
        ["write_file", { allowlist: ["C*"] }],
        ["edit", { allowlist_extra: ["vibe-path:directory_recursive:/a/.."] }],
        ["edit", { allowlist_extra: ["vibe-path:directory_recursive:C:\\"] }],
        ["bash", { allowlist: ["*"] }],
        ["bash", { allowlist: ["/*/*"] }],
        ["powershell", { allowlist: ["C:\\*"] }],
        ["bash", { allowlist: ["[ -~ ]*"] }],
        ["bash", { allowlist: ["[a-z]*[a-z]*"] }],
        ["task", { allowlist: ["[!0]*"] }],
      ] as const) {
        file = { ...safe, [tool]: rule };
        const refused = yield* Effect.flip(thread.startTurn("unsafe rule"));
        assert.include(makeProviderFailure({ cause: refused }).message, `tools.${tool}.`);
      }
      assert.equal(sent("turn/start"), 2);
      file = safe;
      yield* thread.turn("safe again");
      assert.equal(sent("turn/start"), 3);
      const edited = { ...safe, todo: { permission: "ask" } };
      file = edited;
      editDuringLoad = { ...safe, bash: { permission: "always" } };
      const moving = yield* Effect.flip(thread.startTurn("edited while loading"));
      assert.include(
        makeProviderFailure({ cause: moving }).message,
        "changed while they were loading",
      );
      // Vibe still holds the refused rules, so undoing the edit must load the file again.
      file = edited;
      yield* thread.turn("undone edit");
      assert.equal(sent("turn/start"), 4);
      editDuringLoad = safe;
      const reopening = yield* Effect.flip(
        thread.startTurn("edited while reopening", { runtimePolicy: { runtimeMode: "auto" } }),
      );
      assert.include(
        makeProviderFailure({ cause: reopening }).message,
        "changed while they were loading",
      );
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect("reports a hook refusal or a generation limit even when Vibe says completed", () =>
    Effect.gen(function* () {
      for (const [reason, expected] of [
        [{ skipReason: "" }, "skipped"],
        [{ rejectReason: "policy refused output" }, "policy refused output"],
        [{ stopReason: "length" }, "truncated"],
        [{ stopReason: "limit" }, "limit"],
        [{ status: "failed", error: { message: "Slow down", code: "rate_limit" } }, "Slow down"],
      ] as const) {
        const { host } = yield* makeFakeVibeHost({
          onTurnStart: ({ turnId, fake }) => {
            const sessionId = fake.sessionId();
            if ("error" in reason)
              fake.emitNotification("turn/retrying", {
                sessionId,
                category: "rate_limited",
                detail: "Waiting",
              });
            fake.emitNotification("turn/completed", {
              sessionId,
              turn: { sessionId, id: turnId, status: "completed", ...reason },
            });
          },
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        const { terminal } = yield* thread.turn("hello");
        assert.equal(terminal.status, "failed");
        assert.include(terminal.failure?.message ?? "", expected);
        const { lastErrorClass } = threadErrorSummary(
          terminal.failure,
          client.session.providerSession.lastError,
        );
        assert.equal(lastErrorClass, "provider_error");
        assert.equal("rateLimited" in terminal, "error" in reason);
        assert.equal(
          client.eventsOf("turn_item.updated").some((event) => event.rateLimited === true),
          "error" in reason,
        );
      }
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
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
  it.effect(
    "rewinds across pages at the first discarded prompt, ignoring steers and child turns",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const history: Array<Record<string, unknown>> = [];
          const cuts: unknown[] = [];
          const { host } = yield* makeFakeVibeHost({
            onRequest: ({ method, params }) => {
              const session = { id: params.sessionId };
              if (method === "session/history/list") {
                const { cursor } = params.page as { cursor: string };
                if (cursor === "filtered") return { items: [], nextCursor: "second" };
                assert.equal(cursor, "second");
                return { items: history.slice(0, -1), nextCursor: null };
              }
              if (method === "session/read")
                return {
                  state: {
                    session,
                    history: history.length > 2 ? history.slice(-1) : history,
                    historyBeforeCursor: history.length > 2 ? "filtered" : null,
                  },
                };
              if (method === "session/rewind") {
                assert.equal(params.inplace, true);
                assert.equal(params.restoreFiles, false);
                assert.notEqual(params.stopBackgroundProcesses, true);
                cuts.push(params.entryId);
                history.splice(history.findIndex((e) => e.id === params.entryId));
                return { state: { session, history } };
              }
            },
            onTurnStart: ({ turnId, fake }) => {
              for (const text of history.length ? ["second"] : ["first", "steer"]) {
                history.push({
                  id: text,
                  turnId,
                  type: "message",
                  role: "user",
                  source: text === "steer" ? "turn_steer" : "turn_start",
                  content: [{ type: "text", text }],
                });
              }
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
          const first = yield* response.turn.awaitStarted();
          yield* thread.turn("again");
          const snapshot = yield* client.session.readThreadSnapshot({
            providerThread: thread.currentProviderThread(),
          });
          assert.deepEqual(
            snapshot.messages.map((m) => m.text),
            ["first", "steer", "second"],
          );
          const target = {
            type: "provider_turn" as const,
            checkpointId: CheckpointId.make("cp"),
            appRunOrdinal: 1,
            providerTurn: first,
          };
          const stale = yield* Effect.exit(
            thread.rollback({ ...target, providerTurn: { ...first, nativeTurnRef: null } }),
          );
          assert.isTrue(Exit.isFailure(stale));
          const checkpoint = {
            type: "checkpoint",
            kind: "compaction",
            generationStatus: "completed",
          };
          history.push({
            ...checkpoint,
            id: "c1",
            details: { error: { code: "interrupted" } },
          });
          const kept = yield* thread.rollback(target);
          assert.deepEqual(
            kept.messages.map((m) => m.text),
            ["first", "steer"],
          );
          const retried = yield* thread.rollback(target);
          assert.deepEqual(
            retried.messages.map((m) => m.text),
            ["first", "steer"],
          );
          for (const entry of [
            { type: "message", role: "assistant" },
            { type: "effect" },
            { type: "reasoning" },
          ]) {
            history.push({ ...entry, id: "orphan", turnId: "later" });
            assert.isTrue(Exit.isFailure(yield* Effect.exit(thread.rollback(target))));
            history.pop();
          }
          const empty = yield* thread.rollback();
          assert.deepEqual(empty.messages, []);
          assert.deepEqual((yield* thread.rollback()).messages, []);
          assert.isTrue(Exit.isFailure(yield* Effect.exit(thread.rollback(target))));
          assert.isNull(empty.providerThread.nativeThreadRef);
          assert.deepEqual(cuts, ["second"]);
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
  it.effect(
    "keeps credentials separate across sessions and out of configured command servers",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const sessions = yield* McpProviderSessions.McpProviderSessions;
          const instanceId = ProviderInstanceId.make("vibe-native");
          const endpoints = new Set<string>();
          let relayed: NodeJS.ProcessEnv | undefined;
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
              relayCommands: (config, { environment }) => {
                relayed = environment;
                return Effect.succeed(config);
              },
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
              host: { ...host, environment: { PATH: "/bin", MISTRAL_API_KEY: "secret" } },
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
            assert.deepEqual(relayed, { PATH: "/bin" });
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
                      detail: { kind: "shell", input: { command: "cat missing" } },
                      state: {
                        status: "completed",
                        display: { success: false },
                        outputText: "not found",
                      },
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
                (e) => e.turnItem.type === "command_execution" && e.turnItem.status === "failed",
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
                      {
                        sessionId,
                        id: "late",
                        status: "completed",
                        finalAnswer: "Already in history",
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
                      {
                        type: "message",
                        id: "final",
                        role: "assistant",
                        turnId: "late",
                        generationStatus: "completed",
                        content: [{ type: "text", text: "Already in history" }],
                      },
                      { type: "agent_result", id: "child", turnId: "late" },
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
        for (const [id, messages] of [
          ["done", ["Before the tool", "Finished before reconnect"]],
          ["late", ["Already in history"]],
          ["unrelated", ["Hello from fake Vibe"]],
        ] as const) {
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
            [...messages],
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
            onRequest: ({ method, params }) => {
              if (method === "turn/interrupt")
                return new VibeRpcError({
                  operation: method,
                  code: "conflict",
                  detail: "No active turn",
                });
              if (method === "session/resume")
                return {
                  state: {
                    session: {
                      id: params.sessionId,
                      status: { type: "running", activeTurnId: "live" },
                    },
                  },
                };
            },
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
          assert.isFalse(fake.requests.some((r) => r.method === "session/stop"));
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect(
    "keeps a restarted thread attached, stops an unsafe continuation, and retries once fixed",
    () =>
      Effect.gen(function* () {
        let unsafe = true;
        const { host, fake } = yield* makeFakeVibeHost({
          settings: () => (unsafe ? "unsafe" : "fixed"),
          onRequest: ({ method, params }) => {
            if (method === "session/resume")
              return {
                state: {
                  session: {
                    id: params.sessionId,
                    status: { type: "running", activeTurnId: "live" },
                  },
                },
              };
            if (method === "config/effective/read" && unsafe)
              return { config: { tools: { bash: { permission: "always" } } } };
            if (method === "turn/interrupt") return { accepted: true };
          },
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const first = yield* AdapterHarness.open(adapter, {
          model: "test-model",
          runtimeMode: "full-access",
        });
        const thread = yield* first.ensureThread();
        const next = yield* AdapterHarness.open(adapter, {
          model: "test-model",
          runtimeMode: "approval-required",
        });
        const resumed = yield* next.session.resumeThread({
          providerThread: thread.currentProviderThread(),
          restartContinuationRunId: RunId.make("restart"),
          restartNativeTurnId: "live",
        });
        assert.deepEqual(resumed.nativeThreadRef, thread.currentProviderThread().nativeThreadRef);
        assert.equal(
          fake.requests.find((r) => r.method === "turn/interrupt")?.params.expectedTurnId,
          "live",
        );
        const refused = yield* Effect.flip(next.ensureThread({ existingProviderThread: resumed }));
        assert.include(String(refused.cause), "tools.bash.permission");
        assert.isFalse(
          fake.requests.some((r) => r.method === "session/stop" || r.method === "turn/start"),
        );
        unsafe = false;
        const restored = yield* next.ensureThread({ existingProviderThread: resumed });
        assert.equal((yield* restored.turn("Retry")).terminal.status, "completed");
        assert.deepEqual(
          restored.currentProviderThread().nativeThreadRef,
          thread.currentProviderThread().nativeThreadRef,
        );
      }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect.each([
    { vibe: "offers it", offered: true, reason: "is not available.", reopened: true },
    { vibe: "stopped offering it", offered: false, reason: "is not available.", reopened: false },
    {
      vibe: "excludes it in its settings",
      offered: true,
      reason: "is in 'disabled_agents' ['smart-approve'].",
      reopened: false,
    },
  ])("switches an open session to Auto when Vibe $vibe", ({ offered, reason, reopened }) =>
    Effect.gen(function* () {
      const refuse = refuseAutoUntilReopened(reason);
      const { host, fake } = yield* makeFakeVibeHost({
        onRequest: (request) => {
          if (request.method === "agents/list" && !offered)
            return { approvalPolicies: [{ name: "ask" }] };
          if (request.method !== "session/resume") return refuse(request);
          refuse(request);
          // The reply covers events up to its own number, but newer ones can be read before it.
          emitCheckRunning(8);
          emitChild(9, "old", "running");
          emitChild(11, "new", "idle");
          return {
            state: {
              session: { id: request.fake.sessionId() },
              eventId: 10,
              backgroundProcesses: [],
              childSessions: [{ id: "new", status: { type: "running" } }],
            },
          };
        },
        beforeResponse: () => Effect.yieldNow,
      });
      const emitCheckRunning = (eventId: number) =>
        fake.emitNotification("session/snapshot", {
          sessionId: fake.sessionId(),
          eventId,
          state: { eventId, backgroundProcesses: [{ processId: "check", status: "running" }] },
        });
      const emitChild = (eventId: number, id: string, type: string) =>
        fake.emitNotification("session/childSessionUpdated", {
          sessionId: fake.sessionId(),
          eventId,
          childSession: { id, status: { type } },
        });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const thread = yield* client.ensureThread();
      emitCheckRunning(7);
      const result = yield* Effect.exit(
        thread.turn("Hello", { runtimePolicy: { runtimeMode: "auto" } }),
      );
      assert.equal(Exit.isSuccess(result), reopened);
      assert.deepEqual(
        fake.requests.flatMap(({ method }) =>
          method === "session/resume" || method === "session/approvalPolicy/update" ? [method] : [],
        ),
        [
          "session/approvalPolicy/update",
          ...(reopened ? ["session/resume", "session/approvalPolicy/update"] : []),
        ],
      );
      assert.equal(yield* client.session.hasPendingBackgroundWork!, !reopened);
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect.each([
    { runtimeMode: "auto", request: "agents/list", finished: false },
    { runtimeMode: "auto", request: "session/resume", finished: true },
  ] as const)("leaves no change to $runtimeMode running after Stop during $request", (stopped) =>
    Effect.gen(function* () {
      const reached = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const refuse = refuseAutoUntilReopened("is not available.");
      let answered = false;
      let nextWaited: boolean | undefined;
      const { host } = yield* makeFakeVibeHost({
        onRequest: (request) => {
          if (request.params.approvalPolicy === "ask") nextWaited = answered;
          return refuse(request);
        },
        beforeResponse: Effect.fnUntraced(function* (method) {
          if (method !== stopped.request) return;
          yield* Deferred.succeed(reached, undefined);
          yield* Deferred.await(release);
          answered = true;
        }),
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const thread = yield* client.ensureThread();
      const starting = yield* Effect.forkChild(
        thread.startTurn("Hello", { runtimePolicy: { runtimeMode: stopped.runtimeMode } }),
      );
      yield* Deferred.await(reached);
      const stop = yield* Effect.forkChild(Fiber.interrupt(starting), { startImmediately: true });
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(stop);
      yield* thread.turn("Hello", { runtimePolicy: { runtimeMode: "approval-required" } });
      assert.equal(nextWaited, stopped.finished);
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("stops a session when Vibe does not confirm the turn or its context", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const crash = new VibeSessionClosedError({ detail: "The Mistral Vibe server stopped." });
        const unanswered = "Vibe stopped answering. Wait a moment, then send the message again.";
        for (const { failing = "turn/start", code, cause, reason, stopped } of [
          { code: "timeout", reason: unanswered },
          { code: "internal_error", reason: "Vibe did not confirm the turn start" },
          { code: undefined, cause: crash, reason: crash.detail },
          { failing: "session/context/inject", code: "timeout", reason: unanswered },
          { failing: "config/reload", code: "timeout", reason: unanswered },
          // Stop must not hide that Vibe never confirmed the change to Auto.
          ...["session/approvalPolicy/update", "session/resume"].map((failing) => ({
            failing,
            code: "timeout",
            cause: undefined,
            reason: unanswered,
            stopped: true,
          })),
        ]) {
          let settings = "";
          const refuse = refuseAutoUntilReopened("is not available.");
          const { host, fake } = yield* makeFakeVibeHost({
            settings: () => settings,
            onRequest: (request) => {
              const { method, fake } = request;
              if (code === "timeout" && method === "session/stop")
                return new VibeRpcError({ operation: method, detail: "Timed out", code });
              if (method !== failing) return refuse(request);
              if (stopped) starting.interruptUnsafe();
              const sessionId = fake.sessionId();
              if (method === "turn/start")
                fake.emitNotification("turn/started", {
                  sessionId,
                  turn: { sessionId, id: "lost", status: "in_progress" },
                });
              return new VibeRpcError({
                operation: method,
                detail: "Failed after start",
                code,
                cause,
              });
            },
          });
          const adapter = yield* makeVibeAdapter({
            instanceId: ProviderInstanceId.make("vibe"),
            host,
          });
          const client = yield* AdapterHarness.open(adapter, {
            model: "test-model",
            runtimeMode: "approval-required",
          });
          const thread = yield* client.ensureThread();
          settings = "edited";
          const starting = yield* Effect.forkChild(
            thread.startTurn("work", { runtimePolicy: { runtimeMode: "auto" } }),
          );
          assert.isTrue(Exit.isFailure(yield* Fiber.await(starting)));
          assert.deepEqual(fake.requests.at(-1), {
            method: "session/stop",
            params: { sessionId: fake.sessionId() },
          });
          assert.isTrue(Exit.isFailure(yield* client.awaitStreamExit()));
          assert.equal(client.session.providerSession.lastError, reason);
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
              ? new VibeRpcError({
                  operation: method,
                  code: "unauthorized",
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
        const exit = yield* client.awaitStreamExit();
        assert.isTrue(Exit.isFailure(exit));
        if (Exit.isFailure(exit))
          assert.equal(
            makeProviderFailure({ cause: exit.cause }).message,
            client.session.providerSession.lastError,
          );
        assert.lengthOf(client.terminals(), 1);
        assert.equal(thread.currentProviderThread().status, "idle");
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("refuses a rejected or overridden model before sending context or a prompt", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method, params }) =>
            method === "config/model/write"
              ? {
                  status: "applied",
                  runtime: { config: { activeModel: { alias: "test-model", thinking: "high" } } },
                  failures: params.modelAlias === "unavailable" ? ["Unknown model"] : [],
                }
              : undefined,
        });
        const instanceId = ProviderInstanceId.make("vibe");
        const adapter = yield* makeVibeAdapter({ instanceId, host });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        for (const [model, reason] of [
          ["unavailable", "Unknown model"],
          ["overridden", "agent profile"],
        ] as const) {
          const result = yield* Effect.exit(
            thread.startTurn("hello", { modelSelection: { instanceId, model } }),
          );
          assert.isTrue(Exit.isFailure(result));
          assert.include(String(result), reason);
        }
        assert.isFalse(
          fake.requests.some(
            (r) => r.method === "session/context/inject" || r.method === "turn/start",
          ),
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect(
    "checks thinking levels against the catalog and verifies the active model at startup",
    () =>
      Effect.gen(function* () {
        const instanceId = ProviderInstanceId.make("vibe");
        const modelSelection = {
          instanceId,
          model: "custom",
          options: [{ id: "reasoningEffort", value: "high" }],
        };
        for (const [alias, thinking, reason] of [
          ["custom", "off", "thinking level"],
          ["forced", "high", "agent profile"],
        ] as const) {
          const { host, fake } = yield* makeFakeVibeHost({
            models: [{ name: "test", alias: "custom", thinkingLevels: ["off", "high"] }],
            onRequest: ({ method }) =>
              method === "runtime/read"
                ? {
                    runtime: {
                      activeApprovalPolicy: { name: "ask" },
                      bypassToolPermissions: false,
                      config: { activeModel: { alias, thinking } },
                    },
                  }
                : undefined,
          });
          const adapter = yield* makeVibeAdapter({
            instanceId,
            host,
          });
          const client = yield* AdapterHarness.open(adapter, { modelSelection });
          const failure = yield* Effect.flip(client.ensureThread());
          assert.include(String(failure.cause), reason);
          assert.equal(
            fake.requests.find((r) => r.method === "session/start")?.params.reasoningEffort,
            "high",
          );
        }

        for (const thinkingLevels of [["off"], []]) {
          const { host, fake } = yield* makeFakeVibeHost({
            models: [{ name: "test", alias: "custom", thinkingLevels }],
          });
          const adapter = yield* makeVibeAdapter({ instanceId, host });
          const client = yield* AdapterHarness.open(adapter, { modelSelection });
          assert.include(
            String((yield* Effect.flip(client.ensureThread())).cause),
            "thinking level",
          );
          assert.isFalse(fake.requests.some((r) => r.method === "session/start"));
        }

        // Vibe is still downloading its models when T3 first asks.
        let downloaded = false;
        const { host } = yield* makeFakeVibeHost({
          onRequest: ({ method, params }) => {
            if (method === "session/ready/wait" && params.modelCatalog) downloaded = true;
            if (method === "config/read")
              return {
                config: {
                  activeModel: params.sessionId
                    ? { name: "test", alias: "custom" }
                    : { name: "default", alias: "default" },
                  models: downloaded
                    ? [{ name: "test", alias: "custom", thinkingLevels: ["high"] }]
                    : [{ name: "default", alias: "default", thinkingLevels: ["low"] }],
                },
              };
          },
        });
        const adapter = yield* makeVibeAdapter({ instanceId, host });
        const client = yield* AdapterHarness.open(adapter, { modelSelection });
        const thread = yield* client.ensureThread();
        yield* thread.turn("late catalog");
        yield* thread.applyModel({ instanceId, model: "default" });
        assert.equal(client.session.providerSession.model, "default");
      }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("keeps the native session when a retry can still resume it", () =>
    Effect.gen(function* () {
      let refusal: Partial<VibeRpcError> = {};
      const { host, fake } = yield* makeFakeVibeHost({
        onRequest: ({ method }) =>
          method === "session/resume"
            ? new VibeRpcError({ operation: method, detail: "Refused", ...refusal })
            : undefined,
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const first = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const thread = yield* first.ensureThread();
      const next = yield* AdapterHarness.open(adapter, { model: "test-model" });
      for (const [error, message] of [
        [{ code: "conflict", data: { harnessCode: "session_busy" } }, "open elsewhere"],
        [
          {
            code: "conflict",
            detail:
              "Cannot resume an interrupted session when client hooks differ from the session's saved bindings",
          },
          "original client",
        ],
        [{ code: "invalid_params", data: { kind: "configuration" } }, "config.toml"],
        [{ code: "internal_error", data: { agentSocketOutcome: "config_error" } }, "config.toml"],
        [{ code: "invalid_params", data: { kind: "configuration", env_key: "K" } }, "API key"],
        [{ code: "invalid_params", detail: "Approval policy 'ask' is unavailable" }, "access mode"],
        [{ code: "conflict", data: { harnessCode: "store_requires_newer_writer" } }, "Update Vibe"],
        [{ code: "unauthorized" }, "sign in"],
        // A timeout closes the session, so what follows finds it closed.
        [{ code: "timeout" }, "stopped answering"],
        [{ code: "internal_error" }, "session closed"],
      ] as const) {
        refusal = error;
        const failure = yield* Effect.flip(
          next.session.resumeThread({ providerThread: thread.currentProviderThread() }),
        );
        assert.equal(failure._tag, "ProviderAdapterThreadInUseError");
        assert.include(makeProviderFailure({ cause: failure }).message, message);
      }
      assert.isTrue(fake.isClosed());
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("applies the selected model and access mode before using a resumed thread", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost();
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe-native"),
          host,
        });
        const first = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* first.ensureThread();
        const next = yield* AdapterHarness.open(adapter, { model: "other-model" });
        const resumed = yield* next.session.resumeThread({
          providerThread: thread.currentProviderThread(),
        });
        yield* next.ensureThread({ existingProviderThread: resumed });
        assert.deepInclude(fake.requests.find((r) => r.method === "config/model/write")?.params, {
          modelAlias: "other-model",
          sessionOnly: true,
        });
        assert.equal(next.session.providerSession.model, "other-model");
        assert.equal(
          fake.requests.find((r) => r.method === "session/resume")?.params.interruptLeftTurn,
          true,
        );
        assert.isFalse(fake.requests.some((r) => r.method === "callback/result"));
        // Back to a session Vibe can still have open, with sub-agents in the old mode.
        yield* next.ensureThread({ forceNewNativeThread: true });
        yield* next.ensureThread({ existingProviderThread: resumed });
        const reopened = fake.requests.findLastIndex((r) => r.method === "session/resume");
        assert.equal(fake.requests[reopened + 1]?.method, "session/approvalPolicy/update");
        for (const { method, params } of fake.requests) {
          if (method === "session/start" || method === "session/resume")
            assert.includeMembers(
              (params.agentConfig as { disabledTools: string[] }).disabledTools,
              ["cron", "create_goal", "compact_context"],
            );
        }
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("lets a captain speak without asking, with only T3's tools and its own brief", () =>
    Effect.gen(function* () {
      const { host, fake } = yield* makeFakeVibeHost();
      const instanceId = ProviderInstanceId.make("vibe");
      const threadId = ThreadId.make("captain");
      yield* (yield* McpProviderSessions.McpProviderSessions).set({
        threadId,
        providerSessionId: "captain",
        providerInstanceId: instanceId,
        environmentId: EnvironmentId.make("test"),
        endpoint: "http://127.0.0.1:43123/mcp",
        authorizationHeader: "Bearer synthetic",
        browserToolsAvailable: false,
        capabilities: new Set(["captain"]),
      });
      let opened: NodeJS.ProcessEnv | undefined;
      const adapter = yield* makeVibeAdapter({
        instanceId,
        host: {
          ...host,
          openChannel: (options) => {
            opened = options?.environment;
            return host.openChannel(options);
          },
        },
      });
      const supervised = { runtimePolicy: { runtimeMode: "approval-required" } } as const;
      const client = yield* AdapterHarness.open(adapter, { threadId, model: "test-model" });
      yield* (yield* client.ensureThread(supervised)).turn("hello", supervised);

      const sent = (method: string) => fake.requests.find((r) => r.method === method)?.params;
      assert.deepInclude(sent("session/start")?.agentConfig, {
        approvalPolicy: "auto-approve",
        enabledTools: ["t3_code_*"],
      });
      assert.isUndefined(sent("session/approvalPolicy/update"));
      assert.deepInclude(opened, VIBE_CAPTAIN_ENVIRONMENT);
      const instructions = JSON.stringify(sent("session/context/inject"));
      assert.include(instructions, "Mistral Vibe");
      assert.notInclude(instructions, "## T3 Code orchestration");
      assert.notInclude(instructions, "pull_request_linking");
    }).pipe(Effect.scoped, Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.live.skipIf(HostProcess.Platform.defaultValue() === "win32")(
    "isolates concurrent sessions and recovers after startup failure and a crash",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const cwd = yield* fs.makeTempDirectoryScoped();
          const binaryPath = `${cwd}/vibe-app-server`;
          const sigkills: Array<boolean | undefined> = [];
          yield* fs.writeFileString(
            binaryPath,
            `#!/usr/bin/env node
const fs = require("node:fs");
const first = !fs.existsSync("started");
fs.writeFileSync("started", "");
require("node:readline").createInterface({input: process.stdin}).on("line", line => {
  const message = JSON.parse(line);
  if (message?.method === "crash") {
    console.error("private");
    process.exit(1);
  }
  if (message?.method === "oom") process.kill(process.pid, "SIGKILL");
  if (message?.id === undefined) return;
  const response = first ? {error:{code:-32603,message:"Startup failed"}} : {result:{pid:process.pid}};
  console.log(JSON.stringify({id:message.id,jsonrpc:"2.0",...response}));
});
`,
          );
          yield* fs.chmod(binaryPath, 0o700);
          const host = yield* makeVibeHost({
            binaryPath,
            cwd,
            environment: { PATH: (yield* HostProcess.Environment).PATH },
          }).pipe(
            Effect.provideService(AgentScope, {
              ...AgentScope.defaultValue(),
              wrap: ({ command, args }) => Effect.succeed({ command, args, unit: "vibe.scope" }),
              stop: (_unit, options) => Effect.sync(() => void sigkills.push(options?.sigkill)),
            }),
          );
          assert.equal((yield* Effect.flip(host.openChannel())).detail, "Startup failed");
          const first = yield* host.openChannel();
          const other = yield* host.openChannel();
          const neighbor = yield* other.request("config/read", {});
          assert.notDeepEqual(yield* first.request("config/read", {}), neighbor);
          const failure = yield* first.request("crash", {}).pipe(Effect.asVoid, Effect.flip);
          assert.include(failure.detail, "stopped with code 1");
          assert.notInclude(failure.detail, "private");
          assert.deepEqual(yield* other.request("config/read", {}), neighbor);
          const replacement = yield* host.openChannel();
          assert.notDeepEqual(yield* replacement.request("config/read", {}), neighbor);
          assert.notInclude(sigkills, true);
          yield* replacement.request("oom", {}).pipe(Effect.asVoid, Effect.flip);
          assert.equal(sigkills.at(-1), true);
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.live.skipIf(HostProcess.Platform.defaultValue() === "win32")(
    "rejects oversized replies and closes a session on lost notifications",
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
  const message = JSON.parse(line);
  if (message?.id === undefined) return;
  const {id, method} = message;
  const send = frame => JSON.stringify({jsonrpc: "2.0", ...frame});
  const oversized = frame => {
    const [head, tail] = send(frame).split("PAYLOAD");
    process.stdout.write(head);
    for (let i = 0; i < 128; i++) process.stdout.write(block);
    process.stdout.write(tail + "\\r\\n");
  };
  if (method==="session/read") return oversized({id,result:"PAYLOAD"});
  if (method==="turn/start") return oversized({method:"session/snapshot",params:{state:{history:["PAYLOAD"]}}});
  console.log(send({id,result:{}}));
});
`,
          );
          yield* fs.chmod(binaryPath, 0o700);
          const host = yield* makeVibeHost({
            binaryPath,
            cwd,
            environment: { PATH: (yield* HostProcess.Environment).PATH },
          });
          const first = yield* host.openChannel();
          const failure = yield* first.request("session/read", {}).pipe(Effect.asVoid, Effect.flip);
          assert.equal(failure.code, "frame_too_large");
          assert.deepEqual(yield* first.request("config/read", {}), {});
          const closed = yield* first.request("turn/start", {}).pipe(Effect.asVoid, Effect.flip);
          assert.include(closed.detail, "exceeds");
        }),
      ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("keeps background commands alive after the reply and stops only the running ones", () =>
    Effect.gen(function* () {
      const { host, fake } = yield* makeFakeVibeHost({
        onTurnStart: ({ fake, turnId }) => {
          const sessionId = fake.sessionId();
          fake.emitNotification("session/snapshot", {
            sessionId,
            state: {
              backgroundProcesses: [
                { processId: "done", command: "true", status: "completed" },
                { processId: "job", command: "make", status: "running" },
              ],
            },
          });
          fake.emitTextTurn(turnId, "Started");
        },
        onRequest: ({ method, params }) => {
          if (method === "session/backgroundProcess/stop")
            return new VibeRpcError({
              operation: method,
              code: "not_found",
              detail: "Already finished",
            });
          if (method === "session/read")
            return { state: { session: { id: params.sessionId }, backgroundProcesses: [] } };
        },
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const thread = yield* client.ensureThread();
      const { turn } = yield* thread.turn("Build");
      const providerThread = thread.currentProviderThread();
      assert.isTrue(yield* client.session.hasPendingBackgroundWork!);
      assert.deepEqual(providerThread.pendingBackgroundTasks, [
        { kind: "command", taskId: "job", command: "make", runId: turn.runId },
      ]);
      assert.isTrue(Exit.isFailure(yield* Effect.exit(thread.rollback())));
      assert.isFalse(fake.requests.some((r) => r.method === "session/rewind"));
      yield* client.session.interruptTurn({
        providerThread,
        providerTurnId: (yield* turn.awaitStarted()).id,
        requestRuntimeRestart: true,
      });
      assert.deepEqual(
        fake.requests
          .filter((r) => r.method === "session/backgroundProcess/stop")
          .map((r) => r.params),
        [{ sessionId: fake.sessionId(), processId: "job" }],
      );
      yield* client.awaitEventOf(
        "provider_thread.updated",
        (event) =>
          event.providerThread.status === "idle" &&
          event.providerThread.lastRunOrdinal !== null &&
          event.providerThread.pendingBackgroundTasks?.length === 0,
      );
      assert.isFalse(yield* client.session.hasPendingBackgroundWork!);
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  const stallRequest = (
    host: VibeHost,
    stalled: string,
    pending: Deferred.Deferred<void>,
  ): VibeHost => ({
    ...host,
    openChannel: (options) =>
      host.openChannel(options).pipe(
        Effect.map((channel) => ({
          ...channel,
          request: (method, params, timeout) =>
            method === stalled
              ? Deferred.succeed(pending, undefined).pipe(Effect.andThen(Effect.never))
              : channel.request(method, params, timeout),
        })),
      ),
  });

  it.effect("interrupts a turn even while Vibe is processing a steer", () =>
    Effect.gen(function* () {
      const { host } = yield* makeFakeVibeHost({ autoReply: false });
      const pending = yield* Deferred.make<void>();
      const adapter = yield* makeVibeAdapter({
        instanceId: ProviderInstanceId.make("vibe"),
        host: stallRequest(host, "turn/steer", pending),
      });
      const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const thread = yield* client.ensureThread();
      const turn = yield* thread.startTurn("work");
      yield* turn.awaitStarted();
      yield* Effect.forkChild(turn.steer("more"));
      yield* Deferred.await(pending);
      yield* turn.interrupt({ requestRuntimeRestart: true });
      assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect.each([
    { end: "stopped unanswered", answer: "cancelled", kind: TOOL_STOPPED_AWAITING_APPROVAL },
    { end: "stopped once allowed", answer: "answered", kind: undefined },
    { end: "declined", answer: "answered", error: { code: "tool_denied" }, kind: "declined" },
  ])("says whether a tool that asked for approval ran ($end)", ({ answer, error, kind }) =>
    Effect.gen(function* () {
      const { host } = yield* makeFakeVibeHost({
        onTurnStart: ({ turnId, fake }) => {
          const sessionId = fake.sessionId();
          const add = (entry: object) =>
            fake.emitNotification("history/entryAdded", { sessionId, turnId, entry });
          const end = (entryId: string, state: object) =>
            fake.emitNotification("history/entryUpdated", {
              sessionId,
              turnId,
              entryId,
              patch: [
                { op: "replace", path: "/generationStatus", value: "completed" },
                { op: "replace", path: "/state", value: state },
              ],
            });
          const callback = {
            ...childApproval.callback,
            sessionId,
            turnId,
            relatedEntryId: "edit",
          };
          add({
            id: "edit",
            type: "effect",
            detail: { kind: "file_edit", input: { filePath: "a.ts" } },
            state: { status: "running" },
          });
          add(callback);
          fake.sendServerRequest(1, "callback/call", { callback });
          end("approval", { status: answer });
          end("edit", error ? { status: "failed", error } : { status: "cancelled" });
          fake.emitNotification("turn/completed", {
            sessionId,
            turn: { id: turnId, sessionId, status: "interrupted" },
          });
        },
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const turn = yield* (yield* client.ensureThread()).startTurn("Edit it");
      yield* turn.awaitTerminal();
      const edit = client.turnItems(turn).find(({ type }) => type === "file_change");
      assert.equal(edit?.status, "cancelled");
      assert.equal(edit?.toolNonExecutionKind, kind);
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  const childApproval = {
    callback: {
      id: "approval",
      sessionId: "child",
      turnId: "child-turn",
      type: "callback",
      callbackId: "cb",
      detail: {
        kind: "approval",
        effect: { kind: "shell", input: { command: "check" } },
        choices: ["approve", "deny"],
      },
      state: { status: "open" },
    },
  };

  it.effect("stops background work before the turn ends and allows retry after timeout", () =>
    Effect.gen(function* () {
      let settled = false;
      const { host, fake } = yield* makeFakeVibeHost({
        autoReply: false,
        onRequest: ({ method, params, fake }) => {
          if (method === "turn/interrupt") return { accepted: true };
          if (method === "session/read" && params.sessionId === "child") {
            return {
              state: {
                session: { id: "child", rootSessionId: fake.sessionId() },
                history: null,
                turns: null,
                backgroundProcesses: [
                  { processId: "child-job", status: "stopped" },
                  { processId: "late-job", command: "watch", status: "running" },
                ],
              },
            };
          }
          if (method === "session/backgroundProcess/stop") {
            if (params.processId === "child-job")
              return new VibeRpcError({
                operation: method,
                code: settled ? "conflict" : "forbidden",
                detail: "Stop refused",
              });
            return { processId: params.processId, status: "stopped" };
          }
          if (method === "session/subagents/interrupt")
            return { results: [{ sessionId: "child", outcome: "interrupted" }] };
          if (method === "session/subagents/wait") {
            if (!settled) {
              const sessionId = fake.sessionId();
              fake.emitNotification("turn/completed", {
                sessionId,
                turn: { id: started.nativeTurnRef?.nativeId, sessionId, status: "interrupted" },
              });
            }
            return { settled, running: settled ? [] : [{ sessionId: "child" }] };
          }
        },
      });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const thread = yield* client.ensureThread();
      const turn = yield* thread.startTurn("Build and check");
      const started = yield* turn.awaitStarted();
      fake.emitNotification("session/snapshot", {
        sessionId: "child",
        state: {
          session: { id: "child", rootSessionId: fake.sessionId() },
          backgroundProcesses: [{ processId: "child-job", command: "watch", status: "running" }],
        },
      });
      fake.sendServerRequest(1, "callback/call", childApproval);
      fake.emitNotification("session/snapshot", {
        sessionId: fake.sessionId(),
        state: {
          backgroundProcesses: [{ processId: "job", command: "make", status: "running" }],
          childSessions: [{ id: "child", status: { type: "running" } }],
        },
      });
      const { providerThread } = yield* client.awaitEventOf(
        "provider_thread.updated",
        (event) =>
          event.providerThread.pendingBackgroundTasks?.some((t) => t.taskId === "job") === true,
      );
      assert.lengthOf(providerThread.pendingBackgroundTasks ?? [], 3);
      const stop = () =>
        client.session.interruptTurn({
          providerThread,
          providerTurnId: started.id,
          requestRuntimeRestart: true,
        });
      const failure = yield* Effect.flip(stop());
      assert.equal(failure._tag, "ProviderAdapterInterruptTimeoutError");
      assert.equal((yield* turn.awaitTerminal()).status, "interrupted");
      assert.isTrue(yield* client.session.hasPendingBackgroundWork!);
      settled = true;
      yield* stop();
      assert.sameDeepMembers(
        fake.requests
          .filter((r) => r.method === "session/backgroundProcess/stop")
          .map((r) => r.params),
        [
          { sessionId: fake.sessionId(), processId: "job" },
          { sessionId: "child", processId: "child-job" },
          { sessionId: "child", processId: "child-job" },
          { sessionId: "child", processId: "late-job" },
        ],
      );
      yield* client.awaitEventOf(
        "runtime_request.updated",
        (event) => event.runtimeRequest.status === "cancelled",
      );
      assert.includeMembers(
        fake.requests.map((r) => r.method),
        [
          "turn/interrupt",
          "session/backgroundProcess/stop",
          "session/subagents/interrupt",
          "session/subagents/wait",
        ],
      );
      assert.isFalse(yield* client.session.hasPendingBackgroundWork!);
      yield* client.awaitEventOf(
        "subagent.updated",
        (event) => event.subagent.status === "cancelled",
      );
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("delivers a late child result to the original run without ending the next turn", () =>
    Effect.gen(function* () {
      const { host, fake } = yield* makeFakeVibeHost({ autoReply: false });
      const adapter = yield* makeVibeAdapter({ instanceId: ProviderInstanceId.make("vibe"), host });
      const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
      const thread = yield* client.ensureThread();
      const parent = yield* thread.startTurn("Delegate");
      const turnId = (yield* parent.awaitStarted()).nativeTurnRef?.nativeId;
      assert.isOk(turnId);
      const sessionId = fake.sessionId();
      const childSession = {
        id: "child",
        name: "Reviewer",
        agentPath: "/root/review",
        status: { type: "running" },
      };
      const childStatus = (type: string, extra?: Record<string, unknown>) =>
        fake.emitNotification("session/childSessionUpdated", {
          sessionId,
          childSession: { ...childSession, ...extra, status: { type } },
        });
      const childResult = (id: string, output: string) =>
        fake.emitNotification("history/entryAdded", {
          sessionId,
          turnId: nextId,
          entry: { id, type: "agent_result", childSessionId: "child", outcome: "failed", output },
        });
      childStatus("running", { name: "child-1", agentPath: null });
      childStatus("running");
      fake.sendServerRequest(1, "callback/call", childApproval);
      fake.emitTextTurn(turnId, "Checking");
      yield* parent.awaitTerminal();
      assert.isTrue(yield* client.session.hasPendingBackgroundWork!);
      const next = yield* thread.startTurn("Another question");
      const nextId = (yield* next.awaitStarted()).nativeTurnRef?.nativeId;
      assert.isOk(nextId);
      fake.emitNotification("history/entryAdded", {
        sessionId,
        turnId,
        entry: {
          id: "result",
          type: "agent_result",
          childSessionId: null,
          agentPath: childSession.agentPath,
          outcome: "completed",
          output: "No issues",
        },
      });
      // Reusing the same child session after a failed step keeps both results separate.
      for (const status of ["idle", "running", "failed", "running"]) childStatus(status);
      childResult("result-failed-1", "First failure");
      fake.emitTextTurn(nextId, "Answer");
      childStatus("idle");
      childResult("result-failed-2", "Second failure");
      yield* next.awaitTerminal();
      yield* client.awaitEventOf("subagent.updated", (e) => e.subagent.result === "Second failure");
      const items = client
        .eventsOf("turn_item.updated")
        .filter((e) => e.turnItem.type === "subagent");
      const firstSubagents = items.filter((e) => e.turnItem.id === items[0]!.turnItem.id);
      assert.deepEqual(
        firstSubagents.map((e) => e.turnItem.status),
        ["running", "running", "completed"],
      );
      assert.equal(firstSubagents[1]!.turnItem.title, "Reviewer");
      assert.equal(firstSubagents[2]!.turnItem.runId, parent.runId);
      const finished = new Map(
        client
          .eventsOf("subagent.updated")
          .filter((e) => e.subagent.result)
          .map((e) => [e.subagent.id, [e.subagent.runId, e.subagent.status, e.subagent.result]]),
      );
      assert.sameDeepMembers(
        [...finished.values()],
        [
          [parent.runId, "completed", "No issues"],
          [next.runId, "failed", "First failure"],
          [next.runId, "failed", "Second failure"],
        ],
      );
      assert.equal(client.assistantText(next), "Answer");
      assert.deepEqual(
        client.eventsOf("runtime_request.updated").map((event) => event.runtimeRequest.status),
        ["pending", "cancelled"],
      );
      assert.isFalse(yield* client.session.hasPendingBackgroundWork!);
    }).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("sends saved images inline and names their file", () =>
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
        { type: "text", text: `Read this\n\n[Attached image "scan.jpg" is saved at: ${path}]` },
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

  it.effect("settles child approvals closed in flight or expired before a rejected prompt", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let turnCount = 0;
        const { host } = yield* makeFakeVibeHost({
          onTurnStart: ({ turnId, fake }) => {
            turnCount++;
            fake.emitNotification("session/childSessionUpdated", {
              sessionId: fake.sessionId(),
              childSession: { id: "child", status: { type: "running" } },
            });
            fake.sendServerRequest(turnCount, "callback/call", {
              callback: {
                ...childApproval.callback,
                id: `approval-${turnCount}`,
                callbackId: `cb-${turnCount}`,
              },
            });
            fake.emitTextTurn(turnId, "Delegated");
          },
          onRequest: ({ method, fake }) => {
            if (method === "callback/result") {
              fake.emitNotification("session/childSessionUpdated", {
                sessionId: fake.sessionId(),
                childSession: { id: "child", status: { type: "idle" } },
              });
              return new VibeRpcError({
                operation: method,
                code: "callback_closed",
                detail: "Expired",
              });
            }
            if (method === "turn/start" && turnCount === 2) {
              fake.emitNotification("history/entryUpdated", {
                sessionId: "child",
                turnId: "child-turn",
                entryId: "approval-2",
                patch: [
                  {
                    op: "replace",
                    path: "/state",
                    value: { status: "expired", reason: "timeout" },
                  },
                ],
              });
              fake.emitNotification("session/childSessionUpdated", {
                sessionId: fake.sessionId(),
                childSession: { id: "child", status: { type: "idle" } },
              });
              return new VibeRpcError({ operation: method, detail: "Rejected", code: "conflict" });
            }
          },
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        const { turn } = yield* thread.turn("delegate once");
        const first = client.requests()[0]!;
        yield* Effect.flip(turn.respond({ requestId: first.id, decision: "accept" }));
        yield* client.awaitEventOf(
          "runtime_request.updated",
          (e) => e.runtimeRequest.id === first.id && e.runtimeRequest.status === "cancelled",
        );
        assert.isFalse(yield* client.session.hasPendingBackgroundWork!);
        yield* thread.turn("delegate again");
        const second = client.requests().find((r) => r.id !== first.id)!;
        assert.deepInclude(second, { status: "pending", providerTurnId: null });
        assert.isTrue(yield* client.session.hasPendingBackgroundWork!);
        assert.isTrue(Exit.isFailure(yield* Effect.exit(thread.startTurn("next"))));
        yield* client.awaitEventOf(
          "runtime_request.updated",
          (e) => e.runtimeRequest.id === second.id && e.runtimeRequest.status === "cancelled",
        );
        assert.isFalse(yield* client.session.hasPendingBackgroundWork!);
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
        fake.emitNotification("session/statsUpdated", {
          sessionId: fake.sessionId(),
          stats: { contextTokens: 0 },
        });
        const idle = yield* client.awaitEventOf(
          "provider_thread.updated",
          (event) => event.providerThread.contextUsage?.usedTokens === 0,
        );
        assert.isTrue(idle.sessionScoped);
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

  it.effect("reinjects instructions only after a successful compaction", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const codes = ["compaction_replacement_too_large", "interrupted", undefined];
        const { host, fake } = yield* makeFakeVibeHost({
          onTurnStart: ({ fake, turnId }) => {
            const sessionId = fake.sessionId();
            if (codes.length) {
              const code = codes.shift();
              const entryId = "checkpoint-" + turnId;
              fake.emitNotification("history/entryAdded", {
                sessionId,
                turnId,
                entry: {
                  id: entryId,
                  type: "checkpoint",
                  kind: "compaction",
                  generationStatus: "in_progress",
                  details: {},
                },
              });
              fake.emitNotification("history/entryUpdated", {
                sessionId,
                turnId,
                entryId,
                patch: [
                  { op: "replace", path: "/details", value: code ? { error: { code } } : {} },
                  { op: "replace", path: "/generationStatus", value: "completed" },
                ],
              });
            } else {
              fake.emitNotification("history/entryAdded", {
                sessionId,
                turnId,
                entry: {
                  id: "summary",
                  type: "reasoning",
                  generationStatus: "completed",
                  summary: ["Looked up the file", "Checked the result"],
                },
              });
            }
            fake.emitTextTurn(turnId, "done");
          },
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        for (const count of [1, 1, 1, 2]) {
          yield* thread.turn("continue");
          assert.lengthOf(
            fake.requests.filter((r) => r.method === "session/context/inject"),
            count,
          );
        }
        const items = client.eventsOf("turn_item.updated").map((e) => e.turnItem);
        assert.deepEqual(
          items
            .filter((i) => i.type === "compaction" && i.status !== "running")
            .map((i) => i.status),
          ["failed", "cancelled", "completed"],
        );
        assert.equal(
          items.find((i) => i.type === "reasoning")?.text,
          "Looked up the file\n\nChecked the result",
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("interrupts a manual compaction cleanly and marks history for replay", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host } = yield* makeFakeVibeHost({
          onRequest: ({ method, fake }) => {
            if (method !== "session/compact") return;
            fake.emitNotification("history/entryAdded", {
              sessionId: fake.sessionId(),
              turnId: null,
              entry: {
                id: "in-flight",
                type: "checkpoint",
                kind: "compaction",
                generationStatus: "in_progress",
                details: { trigger: "manual" },
              },
            });
            return {};
          },
          beforeResponse: (method) => (method === "session/compact" ? Effect.never : Effect.void),
        });
        const adapter = yield* makeVibeAdapter({
          instanceId: ProviderInstanceId.make("vibe"),
          host,
        });
        const client = yield* AdapterHarness.open(adapter, { model: "test-model" });
        const thread = yield* client.ensureThread();
        yield* thread.turn("Remember this");
        const compact = yield* thread.compact();
        yield* client.awaitEventOf(
          "turn_item.updated",
          (e) => e.turnItem.type === "compaction" && e.turnItem.status === "running",
        );
        yield* compact.interrupt();
        assert.equal((yield* compact.awaitTerminal()).status, "interrupted");
        assert.isTrue(Exit.isSuccess(yield* client.awaitStreamExit()));
        assert.notEqual(client.session.providerSession.status, "error");
        assert.isNull(thread.currentProviderThread().nativeThreadRef);
        assert.deepEqual(thread.currentProviderThread().nativeMetadata, {
          needsHistoryReplay: true,
        });
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );

  it.effect("changes the model for this session without changing Vibe defaults", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { host, fake } = yield* makeFakeVibeHost({
          onRequest: ({ method, params }) => {
            if (
              method === "config/read" &&
              (params.sessionId || params.cwd === "/tmp/vibe-project")
            )
              return {
                config: {
                  models: [
                    {
                      name: "other",
                      alias: "other-model",
                      thinkingLevels: ["off", "high", "CustomHigh"],
                    },
                  ],
                },
              };
            if (method === "config/effective/read")
              return {
                config: { tools: {}, catalog_model_aliases: { "other-model": ["old-name"] } },
              };
          },
        });
        const instanceId = ProviderInstanceId.make("vibe-native");
        const threadId = ThreadId.make("model-change");
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          threadId,
          providerSessionId: "model-change",
          providerInstanceId: instanceId,
          environmentId: EnvironmentId.make("test"),
          endpoint: "http://127.0.0.1:43123/mcp",
          authorizationHeader: "Bearer synthetic",
          browserToolsAvailable: true,
        });
        const adapter = yield* makeVibeAdapter({ instanceId, host });
        const client = yield* AdapterHarness.open(adapter, {
          threadId,
          model: "test-model",
          cwd: "/tmp/vibe-project",
        });
        const thread = yield* client.ensureThread();
        yield* thread.turn("first");
        yield* thread.turn("same model");
        const injections = () => fake.requests.filter((r) => r.method === "session/context/inject");
        assert.lengthOf(injections(), 1);
        yield* thread.applyModel({
          instanceId,
          model: "old-name",
          options: [{ id: "reasoningEffort", value: "HIGH" }],
        });
        const write = fake.requests.find((r) => r.method === "config/model/write");
        assert.deepInclude(write?.params, {
          sessionOnly: true,
          modelAlias: "other-model",
          reasoningEffort: "high",
        });
        yield* thread.turn("new model", { modelSelection: { instanceId, model: "old-name" } });
        assert.isFalse(fake.requests.some((r) => r.params.modelCatalog));
        assert.lengthOf(
          fake.requests.filter((r) => r.params.integrations),
          1,
        );
        const integrations = fake.requests.findIndex((r) => r.params.integrations);
        const firstInput = fake.requests.findIndex((r) => r.method === "session/context/inject");
        assert.isBelow(integrations, firstInput);
        assert.lengthOf(injections(), 2);
        const [first, second] = injections().map((r) => JSON.stringify(r.params.input));
        assert.include(first, "## T3 Code orchestration");
        assert.include(second, "other-model");
        assert.notInclude(second, "## T3 Code orchestration");
        const selectEffort = (value: string) =>
          thread.applyModel({
            instanceId,
            model: "other-model",
            options: [{ id: "reasoningEffort", value }],
          });
        yield* selectEffort("CustomHigh");
        assert.isTrue(Exit.isFailure(yield* Effect.exit(selectEffort("customhigh"))));
        assert.equal(
          fake.requests.findLast((r) => r.method === "config/model/write")?.params.reasoningEffort,
          "CustomHigh",
        );
      }),
    ).pipe(Effect.provide(VIBE_PLATFORM_LAYER)),
  );
});
