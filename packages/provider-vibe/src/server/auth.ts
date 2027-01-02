import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderAuthInteraction, ProviderSetupError } from "@t3tools/contracts/providerSetup";
import * as ProviderAuthFlow from "@t3tools/provider-core/server/providerAuthFlow";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { VibeSetupStatusResult } from "./protocol.ts";
import type { VibeHost } from "./stdioHost.ts";

const decodeSetup = Schema.decodeUnknownEffect(VibeSetupStatusResult);
const decodeStart = Schema.decodeUnknownEffect(Schema.Struct({ attemptId: Schema.NonEmptyString }));
const decodeProgress = Schema.decodeUnknownEffect(
  Schema.Struct({
    status: Schema.Literals(["waiting", "exchanging", "completed", "failed"]),
    verificationUri: Schema.optional(Schema.NullOr(Schema.String)),
    userCode: Schema.optional(Schema.NullOr(Schema.String)),
  }),
);
const decodeInteraction = Schema.decodeUnknownEffect(ProviderAuthInteraction);

export function usesVibeAccount(setup: VibeSetupStatusResult) {
  const source = setup.activeCredentialSource;
  return source === "cli_oidc" || source === "oidc" || source === "oauth";
}

export function canSignInToVibe(env: NodeJS.ProcessEnv) {
  const store = env.VIBE_TOKEN_STORE?.trim().toLowerCase();
  return (
    !env.MISTRAL_API_KEY?.trim() &&
    env.VIBE_AUTH_MECHANISM?.trim().toLowerCase() !== "api_key" &&
    (!store || store === "keyring" || store === "file") &&
    (store === "file" || env.VIBE_TEST_DISABLE_KEYRING !== "1")
  );
}

export function supportsVibeLogin(setup: VibeSetupStatusResult) {
  return (
    setup.oidcEnabled === true &&
    setup.provider?.name === "mistral" &&
    (usesVibeAccount(setup) || (!setup.activeCredentialSource && setup.hasApiKey === false))
  );
}

/** Vibe keeps the credentials. Only the owner of the flow sees the verification code. */
export const makeVibeAuth = Effect.fn("makeVibeAuth")(function* (options: {
  readonly instanceId: ProviderInstanceId;
  readonly host: VibeHost;
  readonly onChanged: Effect.Effect<void>;
}) {
  const { host, instanceId } = options;
  const enabled = canSignInToVibe(host.environment);
  const failure = (operation: "start" | "logout", detail: string, cause?: unknown) =>
    new ProviderSetupError({ instanceId, operation, detail, cause });
  const failed = (cause: unknown) =>
    failure("start", "Vibe could not finish sign-in. Check the connection and try again.", cause);
  const readLogin = Effect.fnUntraced(function* () {
    const channel = yield* host.openChannel();
    const setup = yield* channel.request("setup/status", {}).pipe(Effect.flatMap(decodeSetup));
    return { channel, setup };
  });
  const authenticate = Effect.fn("VibeAuth.signIn")(function* (
    _method: string,
    context: ProviderAuthFlow.ProviderAuthFlowContext,
  ) {
    const { channel, setup } = yield* readLogin().pipe(Effect.mapError(failed));
    if (!supportsVibeLogin(setup))
      return yield* failure("start", "This Vibe configuration does not support account sign-in.");
    const { attemptId } = yield* channel
      .request("setup/oidc-start", { flow: "device" })
      .pipe(Effect.flatMap(decodeStart), Effect.mapError(failed));
    let completed = false;
    // Vibe can finish saving credentials while cancellation is in flight.
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        if (!completed)
          yield* channel.request("setup/oidc-cancel", { attemptId }, 5_000).pipe(Effect.ignore);
        yield* options.onChanged;
      }),
    );
    let shown = false;
    while (true) {
      const step = yield* channel
        .request("setup/oidc-poll", { attemptId })
        .pipe(Effect.flatMap(decodeProgress), Effect.mapError(failed));
      if (step.status === "failed")
        return yield* failure("start", "Vibe sign-in failed or expired. Start again.");
      if (step.status === "completed") {
        completed = true;
        break;
      }
      if (!shown && step.verificationUri && step.userCode) {
        const url = URL.parse(step.verificationUri);
        if (!url || url.protocol !== "https:" || url.username || url.password)
          return yield* failure("start", "Vibe returned an invalid sign-in link.");
        const interaction = yield* decodeInteraction({
          type: "deviceCode",
          id: "deviceCode",
          url: url.href,
          userCode: step.userCode,
        }).pipe(Effect.mapError(failed));
        yield* context.setInteraction(interaction);
        shown = true;
      }
      // Vibe polls the identity provider itself and exposes local progress only through this RPC.
      yield* Effect.sleep("1 second");
    }
    yield* context.verifying;
    const verified = yield* readLogin().pipe(Effect.mapError(failed));
    if (
      verified.channel.initializeResult.cliAuthMechanism !== "oidc" ||
      !usesVibeAccount(verified.setup)
    )
      return yield* failure("start", "A new Vibe process could not read the saved sign-in.");
  });

  const logout = Effect.gen(function* () {
    if (!enabled) return yield* failure("logout", "This Vibe instance uses its own credentials.");
    const { channel, setup } = yield* readLogin();
    if (channel.initializeResult.cliAuthMechanism !== "oidc" || !usesVibeAccount(setup))
      return yield* failure("logout", "This Vibe instance is not using a Mistral account.");
    yield* channel.request("setup/oidc-clear", {});
    yield* options.onChanged;
  }).pipe(
    Effect.scoped,
    Effect.mapError((cause) =>
      cause._tag === "ProviderSetupError"
        ? cause
        : failure("logout", "Vibe could not sign out. Try again.", cause),
    ),
  );

  // Sign-out also clears a leftover OS keyring entry when Vibe stores tokens in a file.
  return yield* ProviderAuthFlow.make({
    instanceId,
    credentialBinding: {
      owner: "provider",
      key: enabled ? "vibe-login" : `vibe-instance:${instanceId}`,
    },
    methods: Effect.succeed(
      enabled ? [{ id: "mistral", name: "Mistral account", description: null, type: "agent" }] : [],
    ),
    authenticate,
    logout,
  });
});
