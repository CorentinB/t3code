import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderAuthInteraction, ProviderSetupError } from "@t3tools/contracts/providerSetup";
import * as ProviderAuthFlow from "@t3tools/provider-core/server/providerAuthFlow";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { VibeSetupStatusResult } from "./protocol.ts";
import { resolveVibeHome } from "./settingsFiles.ts";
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
    yield* Effect.addFinalizer(() =>
      completed
        ? Effect.void
        : channel.request("setup/oidc-cancel", { attemptId }, 5_000).pipe(Effect.ignore),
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
    if (!usesVibeAccount(verified.setup))
      return yield* failure("start", "A new Vibe process could not read the saved sign-in.");
    yield* options.onChanged;
  });

  const logout = Effect.gen(function* () {
    const { channel, setup } = yield* readLogin();
    if (!usesVibeAccount(setup))
      return yield* failure("logout", "This Vibe instance is not using a Mistral account.");
    yield* channel.request("setup/oidc-clear", {});
    yield* options.onChanged;
  }).pipe(
    Effect.scoped,
    Effect.mapError((cause) => failure("logout", "Vibe could not sign out. Try again.", cause)),
  );

  // The OS keyring is shared even between different VIBE_HOME directories.
  const key =
    host.environment.VIBE_TOKEN_STORE === "file"
      ? `vibe-file:${yield* resolveVibeHome(host.environment)}`
      : "vibe-login";
  return yield* ProviderAuthFlow.make({
    instanceId,
    credentialBinding: { owner: "provider", key },
    methods: Effect.succeed([
      { id: "mistral", name: "Mistral account", description: null, type: "agent" },
    ]),
    authenticate,
    logout,
  });
});
