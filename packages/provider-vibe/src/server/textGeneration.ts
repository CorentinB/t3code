import { TextGenerationError } from "@t3tools/contracts/git";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as TextGenerationOperations from "@t3tools/provider-core/server/textGenerationOperations";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { extractMessageText, VibeTurnCompletedParams, type VibePublicTurn } from "./protocol.ts";
import { buildVibeImageBlocks, decodeSessionOpen } from "./sessionOperations.ts";
import type { VibeHost, VibeSessionClosedError } from "./stdioHost.ts";

const TIMEOUT = Duration.minutes(3);

const isTextGenerationError = Schema.is(TextGenerationError);
const decodeTurnCompleted = Schema.decodeUnknownOption(VibeTurnCompletedParams);

export const makeVibeTextGeneration = Effect.fn("makeVibeTextGeneration")(function* (
  host: VibeHost,
) {
  const providerHost = yield* ProviderHost.ProviderHost;
  const fileSystem = yield* FileSystem.FileSystem;

  const run: TextGenerationOperations.Runner = Effect.fn("VibeTextGeneration.run")(
    function* (request) {
      const { operation, modelSelection } = request;
      const images = yield* buildVibeImageBlocks({
        attachments: request.attachments ?? [],
        providerHost,
        fileSystem,
      });
      // Cleanup can fail: an organization can force session logging, which adds read-only folders.
      const cwd = yield* Effect.acquireRelease(
        fileSystem.makeTempDirectory({ prefix: "t3-vibe-text-" }),
        (path) => Effect.ignore(fileSystem.remove(path, { recursive: true })),
      );
      const channel = yield* host.openChannel({
        environment: {
          ...host.environment,
          // Keeps the session out of the user's Vibe history and Usage.
          VIBE_SESSION_LOGGING__ENABLED: "false",
          // Vibe still writes a folder for each session it does not save.
          VIBE_SESSION_LOGGING__SAVE_DIR: cwd,
          VIBE_ENABLE_MCP: "false",
          VIBE_ENABLE_CONNECTORS: "false",
          // disabledTools does not cover these two, which run_typescript can still reach.
          VIBE_ENABLE_SUBAGENTS: "false",
          VIBE_ENABLE_BACKGROUND_PROCESSES: "false",
          // A commit that mentions "/review" would otherwise load the user's review skill.
          VIBE_DISABLED_SKILLS: '["*"]',
        },
      });
      const completed = yield* Deferred.make<VibePublicTurn, VibeSessionClosedError>();
      channel.onClose((reason) => void Deferred.doneUnsafe(completed, Exit.fail(reason)));
      channel.onNotification(({ method, params }) => {
        if (method !== "turn/completed") return;
        const decoded = decodeTurnCompleted(params);
        if (Option.isSome(decoded))
          Deferred.doneUnsafe(completed, Exit.succeed(decoded.value.turn));
      });
      const model = modelSelection.model.trim();
      const reasoningEffort = getModelSelectionStringOptionValue(modelSelection, "reasoningEffort");
      const { state } = yield* channel
        .request("session/start", {
          agentConfig: {
            // The user's default agent can replace the selected model and add instructions.
            agent: "default",
            cwd,
            approvalPolicy: "ask",
            // Vibe still lists files, commands and skills to the model, but refuses to run them.
            disabledTools: ["*"],
            headless: true,
          },
          ...(model && model !== "default" ? { model } : {}),
          ...(reasoningEffort ? { reasoningEffort } : {}),
          sessionOnly: true,
        })
        .pipe(Effect.flatMap(decodeSessionOpen));
      const sessionId = state.session.id;
      // Vibe describes images and runs hooks before it replies to this request.
      const turn = yield* channel
        .request(
          "turn/start",
          { sessionId, message: [{ type: "text", text: request.prompt }, ...images] },
          Duration.toMillis(TIMEOUT),
        )
        .pipe(
          Effect.andThen(Deferred.await(completed)),
          TextGenerationOperations.timeoutResponse(request),
        );
      // A turn that a Vibe hook refused still ends as completed.
      const refusal = turn.skipReason ?? turn.rejectReason;
      if (turn.status !== "completed" || refusal != null) {
        return yield* new TextGenerationError({
          operation,
          detail: turn.error?.message || refusal || "Mistral Vibe stopped before it answered.",
        });
      }
      // turn/completed carries the answer only in some Vibe runtimes.
      const { state: ended } = yield* channel
        .request("session/read", { sessionId, history: { limit: 50 }, turns: null })
        .pipe(Effect.flatMap(decodeSessionOpen));
      const answer = ended.history?.findLast(
        (entry) => entry.type === "message" && entry.role === "assistant",
      );
      return yield* TextGenerationOperations.decodeJsonReply(
        request,
        "Mistral Vibe",
        answer ? extractMessageText(answer) : "",
      );
    },
    (effect, { operation }) =>
      effect.pipe(
        Effect.scoped,
        Effect.timeoutOrElse({
          duration: TIMEOUT,
          orElse: () =>
            Effect.fail(
              new TextGenerationError({
                operation,
                detail: "Mistral Vibe did not answer in time.",
              }),
            ),
        }),
        Effect.mapError((cause) =>
          isTextGenerationError(cause)
            ? cause
            : new TextGenerationError({
                operation,
                detail: `Mistral Vibe text generation failed: ${cause.message}`,
                cause,
              }),
        ),
      ),
  );

  return TextGenerationOperations.fromRunner(
    "VibeTextGeneration",
    TextGenerationOperations.withoutInvestigation("Mistral Vibe", run),
    { timesResponse: true },
  );
});
