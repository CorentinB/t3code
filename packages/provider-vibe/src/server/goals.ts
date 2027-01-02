import {
  OrchestrationV2ProviderGoal,
  type OrchestrationV2GoalCommand,
} from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { applyVibeJsonPatch, asRecord, VibeJsonPatchOperation } from "./protocol.ts";
import {
  decodeReply,
  decodeSessionOpen,
  protocolError,
  type RpcCaller,
} from "./sessionOperations.ts";
import { isVibeRpcError } from "./stdioHost.ts";

const nativeGoal = Schema.Struct({
  ...OrchestrationV2ProviderGoal.fields,
  goalId: Schema.String,
  revision: Schema.Number,
  createdAt: Schema.optional(Schema.Number),
});
const decodeGet = Schema.decodeUnknownEffect(Schema.Struct({ goal: Schema.NullOr(nativeGoal) }));
const decodeSet = Schema.decodeUnknownEffect(Schema.Struct({ goal: nativeGoal }));
const decodeClear = Schema.decodeUnknownEffect(Schema.Struct({ cleared: Schema.Boolean }));
const decodePatch = Schema.decodeUnknownOption(Schema.Array(VibeJsonPatchOperation));
const decodeGoal = Schema.decodeUnknownOption(Schema.NullOr(OrchestrationV2ProviderGoal));
export function readGoal(raw: unknown) {
  const record = asRecord(raw);
  const created = record?.createdAt;
  if (typeof created !== "number") return decodeGoal(raw);
  const startedAt = Option.map(DateTime.make(created), DateTime.formatIso);
  return decodeGoal({ ...record, startedAt: Option.getOrUndefined(startedAt) });
}

export function goalUpdate(current: OrchestrationV2ProviderGoal | null, patch: unknown) {
  const parsed = decodePatch(patch);
  if (parsed._tag === "None") return;
  const changes = parsed.value.filter((op) => op.path === "/goal" || op.path.startsWith("/goal/"));
  if (!changes.length) return;
  const updated = applyVibeJsonPatch({ goal: current }, changes);
  const goal = readGoal(updated.goal ?? null);
  if (goal._tag === "Some") return goal.value;
}

export const manageGoal = Effect.fn("VibeOps.manageGoal")(function* (
  command: OrchestrationV2GoalCommand,
  sessionId: string,
  rpc: RpcCaller,
) {
  const { goal } = yield* rpc("goal/get", { sessionId }).pipe(
    Effect.flatMap(decodeReply(decodeGet, "Could not read the Vibe goal")),
  );
  if (!goal && command.type !== "set") return null;
  if (command.type === "show") return goal;
  if (command.type === "clear") {
    const { cleared } = yield* rpc("goal/clear", { sessionId, expectedGoalId: goal!.goalId }).pipe(
      Effect.flatMap(decodeReply(decodeClear, "Could not clear the Vibe goal")),
    );
    if (!cleared) return yield* protocolError("Vibe did not confirm clearing the goal");
    return null;
  }
  if (command.type === "pause" && goal?.status !== "active") return goal;
  const result = yield* rpc("goal/set", {
    sessionId,
    // Stop applies to this goal even if it made progress since goal/get.
    ...(goal
      ? {
          expectedGoalId: goal.goalId,
          ...(command.type === "pause" ? {} : { expectedRevision: goal.revision }),
        }
      : {}),
    ...(command.type === "set" ? { objective: command.objective, replace: true } : {}),
    status: command.type === "pause" ? "paused" : "active",
  }).pipe(Effect.flatMap(decodeReply(decodeSet, "Could not update the Vibe goal")));
  return result.goal;
});

export const pauseGoal = Effect.fn("VibeOps.pauseGoal")(function* (
  sessionId: string,
  rpc: RpcCaller,
) {
  const pause = manageGoal({ type: "pause" }, sessionId, rpc);
  const goal = yield* pause.pipe(
    Effect.catchIf(
      ({ cause }) => isVibeRpcError(cause) && cause.code === "conflict",
      () => pause,
    ),
  );
  // Pausing prevents the next step, but a turn may already be bound before turn/started arrives.
  const { state } = yield* rpc("session/read", { sessionId, history: null, turns: null }).pipe(
    Effect.flatMap(decodeReply(decodeSessionOpen, "Could not verify the paused goal")),
  );
  const { status } = state.session;
  if (
    state.session.id !== sessionId ||
    state.session.goal?.status === "active" ||
    goal?.status === "active" ||
    !status ||
    (status.type !== "idle" && !status.activeTurnId)
  )
    return yield* protocolError("Vibe did not confirm stopping the goal");
  return {
    goal: Option.getOrNull(readGoal(state.session.goal ?? goal)),
    turnId: status.activeTurnId,
  };
});
