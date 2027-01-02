import { asRecord, asString, commandHook } from "./protocol.ts";
import type { VibeServerRequest } from "./stdioHost.ts";

/** Vibe's ask policy skips its built-in read-only list and any saved grants. */
export function commandApproval(request: VibeServerRequest) {
  const { hookId, hookType, sessionId, turnId, cwd } = request.params;
  const input = asRecord(request.params.input);
  const toolName = asString(input?.toolName);
  const toolCallId = asString(input?.toolCallId);
  const args = asRecord(input?.toolInput);
  if (
    hookId !== commandHook.id ||
    hookType !== "pre_tool" ||
    !asString(sessionId) ||
    !toolCallId ||
    !toolName ||
    !args
  )
    return;
  const command = asString(args.command);
  const variables = Object.keys(asRecord(args.env) ?? {});
  const shell = asString(args.shell);
  const reason = [
    asString(args.cwd) || asString(cwd),
    shell,
    variables.length ? `Overrides ${variables.join(", ")}` : undefined,
  ]
    .filter(Boolean)
    .join(" · ");
  const id = `command:${request.id}:${toolCallId}`;
  return {
    toolCallId,
    forwardable: !!asString(turnId) && !!command && !variables.length && !shell,
    callback: {
      id,
      callbackId: id,
      sessionId,
      turnId,
      title: toolName,
      detail: {
        kind: "approval",
        reason,
        choices: ["approve", "deny"],
        effect: {
          kind: "shell",
          toolName,
          input: {
            command: command || `${toolName} ${JSON.stringify({ ...args, env: undefined })}`,
          },
        },
      },
    },
  };
}

/** Bind a human's answer to the provider effect created by that exact call. */
export function makeCommandGrants() {
  const calls = new Map<string, Record<string, unknown>>();
  const effects = new Map<string, Record<string, unknown>>();
  const key = (sessionId: string, id: string) => `${sessionId.length}:${sessionId}:${id}`;
  function observe(sessionId: string, entry: Record<string, unknown>) {
    const callId = asString(entry.toolCallId);
    const id = asString(entry.id);
    if (!callId || !id || entry.type !== "effect") return;
    const call = key(sessionId, callId);
    const approved = calls.get(call);
    if (!approved) return;
    calls.delete(call);
    if (approved.turnId !== entry.turnId || asRecord(entry.state)?.status === "skipped") return;
    effects.set(key(sessionId, id), approved);
  }
  function consume(sessionId: string, callback: Record<string, unknown>) {
    const id = asString(callback.relatedEntryId);
    if (!id) return false;
    const effect = key(sessionId, id);
    const approved = effects.get(effect);
    if (!approved) return false;
    effects.delete(effect);
    const detail = asRecord(callback.detail);
    const command = asRecord(detail?.effect);
    const granted = asRecord(asRecord(approved.detail)?.effect);
    const text = asString(asRecord(granted?.input)?.command);
    const permissions = detail?.requiredPermissions;
    return (
      approved.sessionId === callback.sessionId &&
      approved.turnId === callback.turnId &&
      detail?.kind === "approval" &&
      detail.gate === "ask" &&
      !detail.reason &&
      Array.isArray(detail.choices) &&
      detail.choices.includes("approve") &&
      (command?.kind === "shell" || command?.kind === "process") &&
      granted?.toolName === command.toolName &&
      !!text &&
      asRecord(command.input)?.command === text &&
      Array.isArray(permissions) &&
      permissions.length > 0 &&
      permissions.every(
        (permission) =>
          asRecord(permission)?.scope === "command_pattern" && !asRecord(permission)?.secret,
      )
    );
  }
  return {
    observe,
    consume,
    approve: (sessionId: string, id: string, callback: Record<string, unknown>) =>
      calls.set(key(sessionId, id), callback),
    clear: (sessionId: string) => {
      for (const map of [calls, effects])
        for (const [k, item] of map) if (item.sessionId === sessionId) map.delete(k);
    },
  };
}

export function commandHookEnded(entry: Record<string, unknown>, id: string) {
  const detail = asRecord(entry.detail);
  if (entry.type === "notice" && detail?.toolCallId === id && detail.scope === "pre_tool")
    return (
      (detail.kind === "hook_completed" && detail.hookName === commandHook.id) ||
      detail.kind === "hook_run_completed"
    );
  return (
    entry.type === "effect" &&
    entry.toolCallId === id &&
    asRecord(entry.state)?.status === "skipped"
  );
}
