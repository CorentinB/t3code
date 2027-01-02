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
  const id = `command:${request.id}:${toolCallId}`;
  return {
    toolCallId,
    callback: {
      id,
      callbackId: id,
      sessionId,
      turnId,
      title: toolName,
      detail: {
        kind: "approval",
        reason: asString(args.cwd) ?? asString(cwd),
        choices: ["approve", "deny"],
        effect: {
          kind: "shell",
          toolName,
          input: { command: command || `${toolName} ${JSON.stringify(args)}` },
        },
      },
    },
  };
}

/** Only the same invocation can use the one-shot answer already given to its pre-tool hook. */
export function sameCommandApproval(
  callback: Record<string, unknown>,
  effect: Record<string, unknown> | undefined,
  approvals: Map<string, Record<string, unknown>>,
) {
  const callId = asString(effect?.toolCallId);
  if (!callId) return false;
  const approved = approvals.get(callId);
  if (!approved) return false;
  approvals.delete(callId);
  const detail = asRecord(callback.detail);
  const command = asRecord(detail?.effect);
  const granted = asRecord(asRecord(approved.detail)?.effect);
  const text = asString(asRecord(granted?.input)?.command);
  const permissions = detail?.requiredPermissions;
  return (
    approved.sessionId === callback.sessionId &&
    approved.turnId === callback.turnId &&
    effect?.sessionId === approved.sessionId &&
    effect?.turnId === approved.turnId &&
    detail?.kind === "approval" &&
    detail.gate === "ask" &&
    !detail.reason &&
    Array.isArray(detail.choices) &&
    detail.choices.includes("approve") &&
    command?.kind === "shell" &&
    granted?.toolName === command.toolName &&
    !!text &&
    asRecord(command.input)?.command === text &&
    Array.isArray(permissions) &&
    permissions.length === 1 &&
    asRecord(permissions[0])?.scope === "command_pattern" &&
    asRecord(permissions[0])?.invocationPattern === text
  );
}
