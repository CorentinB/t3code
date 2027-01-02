import type {
  OrchestrationV2PlanStep,
  OrchestrationV2TurnItem,
  OrchestrationV2TurnItemStatus,
} from "@t3tools/contracts/orchestrationV2";
import { asRecord, asString, VIBE_COMMAND_DENIED } from "./protocol.ts";

type Fields<
  T extends OrchestrationV2TurnItem["type"],
  K extends keyof Extract<OrchestrationV2TurnItem, { type: T }>,
> = Pick<Extract<OrchestrationV2TurnItem, { type: T }>, K>;

export type VibeToolPresentation = {
  readonly status: OrchestrationV2TurnItemStatus;
  readonly title: string | null;
} & (
  | Fields<"command_execution", "type" | "input" | "output" | "exitCode">
  | Fields<"file_change", "type" | "fileName" | "oldStr" | "newStr" | "diffStr">
  | Fields<"file_search", "type" | "pattern" | "results">
  | Fields<"web_search", "type" | "patterns" | "results">
  | Fields<"dynamic_tool", "type" | "toolName" | "input" | "output">
);

/** The user, a rule or Smart Approve refused the call, so it never ran. */
export const vibeToolDeclined = (entry: Record<string, unknown>) => {
  const state = asRecord(entry.state);
  return (
    asRecord(state?.error)?.code === "tool_denied" ||
    (state?.status === "skipped" &&
      asString(state.reason)?.startsWith(VIBE_COMMAND_DENIED) === true)
  );
};

export function vibeEffectStatus(entry: Record<string, unknown>): OrchestrationV2TurnItemStatus {
  const state = asRecord(entry.state);
  const status = asString(state?.status);
  switch (status) {
    case "running":
    case "blocked":
      return "running";
    case "completed":
      return asRecord(state?.display)?.success === false ? "failed" : "completed";
    case "skipped":
    case "cancelled":
      return "cancelled";
    case "failed":
      return vibeToolDeclined(entry) ? "cancelled" : "failed";
    default:
      return asString(entry.generationStatus) === "completed" ? "completed" : "running";
  }
}

function vibeEffectOutputText(entry: Record<string, unknown>): string {
  const state = asRecord(entry.state);
  const outputText = asString(state?.outputText);
  if (outputText !== undefined && outputText.length > 0) return outputText;
  const output = asRecord(state?.output);
  if (output) {
    const combined = asString(output.output);
    if (combined) return combined;
    const stdout = asString(output.stdout) ?? "";
    const stderr = asString(output.stderr) ?? "";
    if (stdout || stderr) {
      return stdout && stderr && !stdout.endsWith("\n") ? `${stdout}\n${stderr}` : stdout + stderr;
    }
    const content = asString(output.content);
    if (content) return content;
    const answer = asString(output.answer);
    if (answer) return answer;
    const matches = asString(output.matches);
    if (matches) return matches;
  }
  const error = asRecord(state?.error);
  const errorMessage = asString(error?.message);
  if (errorMessage) return errorMessage;
  const reason = asString(state?.reason);
  if (reason) return reason;
  const display = asRecord(state?.display);
  return asString(display?.message) ?? "";
}

export function vibeEffectTodoSteps(
  entry: Record<string, unknown>,
): ReadonlyArray<OrchestrationV2PlanStep> | undefined {
  const detail = asRecord(entry.detail);
  if (asString(detail?.kind) !== "todo") return undefined;
  const state = asRecord(entry.state);
  const output = asRecord(state?.output);
  const input = asRecord(detail?.input);
  const rawTodos = Array.isArray(output?.todos)
    ? output.todos
    : Array.isArray(input?.todos)
      ? input.todos
      : undefined;
  if (!rawTodos) return undefined;
  const steps: OrchestrationV2PlanStep[] = [];
  for (let index = 0; index < rawTodos.length; index++) {
    const rec = asRecord(rawTodos[index]);
    const text = asString(rec?.content)?.trim();
    if (!text) continue;
    const id = asString(rec?.id)?.trim() || `todo-${index + 1}`;
    const rawStatus = asString(rec?.status);
    const status: OrchestrationV2PlanStep["status"] =
      rawStatus === "completed" ? "completed" : rawStatus === "in_progress" ? "running" : "pending";
    steps.push({ id, text, status });
  }
  return steps;
}

export function vibeEffectPresentation(entry: Record<string, unknown>): VibeToolPresentation {
  const status = vibeEffectStatus(entry);
  const detail = asRecord(entry.detail);
  const state = asRecord(entry.state);
  const kind = asString(detail?.kind) ?? "tool";
  const toolName = asString(detail?.toolName) ?? kind;
  const display = asRecord(detail?.display);
  const title = asString(entry.title)?.trim() || asString(display?.label)?.trim() || toolName;
  const input = detail?.input;
  const inputRec = asRecord(input);
  const output = vibeEffectOutputText(entry);
  const outputRec = asRecord(state?.output);

  if (kind === "shell") {
    const command = asString(inputRec?.command) ?? "";
    const description = asString(inputRec?.description)?.trim();
    const exitCode = typeof outputRec?.returncode === "number" ? outputRec.returncode : undefined;
    return {
      status,
      title: description || title,
      type: "command_execution",
      input: command,
      output,
      ...(exitCode === undefined ? {} : { exitCode }),
    };
  }

  if (kind === "file_edit" || kind === "file_write") {
    const fileName =
      asString(inputRec?.filePath)?.trim() ??
      asString(inputRec?.file_path)?.trim() ??
      asString(outputRec?.filePath)?.trim() ??
      asString(outputRec?.file)?.trim();
    if (fileName) {
      const oldStr =
        asString(inputRec?.oldString) ??
        asString(inputRec?.old_string) ??
        asString(outputRec?.previousContent) ??
        asString(outputRec?.previous_content);
      const newStr =
        asString(inputRec?.newString) ??
        asString(inputRec?.new_string) ??
        asString(inputRec?.content) ??
        asString(outputRec?.content);
      return {
        status,
        title,
        type: "file_change",
        fileName,
        ...(oldStr === undefined ? {} : { oldStr }),
        ...(newStr === undefined ? {} : { newStr }),
      };
    }
  }

  if (kind === "file_search") {
    const pattern = asString(inputRec?.pattern) ?? asString(inputRec?.path);
    const parsedMatches = Array.isArray(outputRec?.parsedMatches)
      ? outputRec.parsedMatches
      : Array.isArray(outputRec?.parsed_matches)
        ? outputRec.parsed_matches
        : [];
    const results = parsedMatches.flatMap((m) => {
      const rec = asRecord(m);
      const fileName = asString(rec?.path)?.trim();
      if (!fileName) return [];
      const line = typeof rec?.line === "number" ? rec.line : undefined;
      const preview = asString(rec?.text) ?? asString(rec?.content);
      return [
        {
          fileName,
          ...(line === undefined ? {} : { line }),
          ...(preview === undefined ? {} : { preview }),
        },
      ];
    });
    return {
      status,
      title,
      type: "file_search",
      ...(pattern ? { pattern } : {}),
      ...(results.length > 0 ? { results } : {}),
    };
  }

  if (kind === "web_search" || kind === "web_fetch") {
    const query = asString(inputRec?.query)?.trim() ?? asString(inputRec?.url)?.trim();
    const rawSources = Array.isArray(outputRec?.sources) ? outputRec.sources : [];
    const sources = rawSources.flatMap((s) => {
      const rec = asRecord(s);
      const url = asString(rec?.url)?.trim();
      const sourceTitle = asString(rec?.title)?.trim();
      if (!url && !sourceTitle) return [];
      return [{ ...(url ? { url } : {}), ...(sourceTitle ? { title: sourceTitle } : {}) }];
    });
    const results =
      sources.length > 0
        ? sources
        : output
          ? [
              {
                ...(asString(inputRec?.url)?.trim()
                  ? { url: asString(inputRec?.url)!.trim() }
                  : {}),
                snippet: output,
              },
            ]
          : [];
    return {
      status,
      title,
      type: "web_search",
      ...(query ? { patterns: [query] } : {}),
      ...(results.length > 0 ? { results } : {}),
    };
  }

  return {
    status,
    title,
    type: "dynamic_tool",
    toolName,
    input: input ?? "",
    output: output || state?.output || "",
  };
}
