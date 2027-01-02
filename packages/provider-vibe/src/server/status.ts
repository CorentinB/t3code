import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import { ServerProviderModel } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import {
  buildServerProvider,
  COMPACT_SLASH_COMMAND,
  isCommandMissingCause,
  providerModelsFromSettings,
  type ProviderProbeResult,
  providerProbeEnvironment,
} from "@t3tools/provider-core/server/snapshotProbe";

import type { VibeSettings } from "../settings.ts";
import { canSignInToVibe, supportsVibeLogin, usesVibeAccount } from "./auth.ts";
import {
  readVibeModelCatalogFromChannel,
  vibeModelCapabilities,
  type VibeModelCatalogResult,
} from "./modelCatalog.ts";
import { isVibeRpcError, type VibeHost } from "./stdioHost.ts";
import {
  asRecord,
  VibeSetupStatusResult,
  decodePolicies,
  supportedRuntimeModes,
} from "./protocol.ts";

const VIBE_PRESENTATION = {
  displayName: "Mistral Vibe",
  supportsConversationRollback: true,
  showInteractionModeToggle: false,
  reportsContextWindow: true,
  // Until Vibe reports its modes. T3 lowers a thread whose mode is not listed. Auto is left out
  // because Vibe opens a session in it even when it does not offer it. For the others, Vibe or
  // the adapter's runtime check refuses.
  supportedRuntimeModes: ["approval-required", "auto-accept-edits", "full-access"],
} as const;

const VIBE_COMMANDS = [
  COMPACT_SLASH_COMMAND,
  {
    name: "goal",
    description: "Set a goal for Vibe to work toward",
    input: { hint: "Objective, or pause, resume, clear" },
  },
];

const FALLBACK_CAPABILITIES = vibeModelCapabilities();
const decodeSetupStatus = Schema.decodeUnknownOption(VibeSetupStatusResult);

function formatVibeAuthLabel(setup: VibeSetupStatusResult | undefined): {
  readonly status: "authenticated" | "unauthenticated" | "unknown";
  readonly label?: string;
} {
  if (!setup) return { status: "unknown" };
  if (usesVibeAccount(setup)) return { status: "authenticated", label: "Mistral account" };
  if (setup.hasApiKey === true) {
    const providerName = setup.provider?.name?.trim();
    const label =
      providerName && providerName !== "mistral"
        ? `Mistral Vibe (${providerName})`
        : "Mistral API key";
    return { status: "authenticated", label };
  }
  if (setup.hasApiKey === false) {
    return { status: "unauthenticated", label: "Not signed in" };
  }
  return { status: "unknown" };
}

const canInstallVibe = (settings: VibeSettings) =>
  !settings.binaryPath.trim() || settings.binaryPath.trim() === "vibe-app-server";

export const makePendingVibeProvider = Effect.fn("makePendingVibeProvider")(function* (
  settings: VibeSettings,
  environment: NodeJS.ProcessEnv = {},
) {
  const draft = buildServerProvider({
    presentation: VIBE_PRESENTATION,
    enabled: settings.enabled,
    checkedAt: DateTime.formatIso(yield* DateTime.now),
    slashCommands: settings.enabled ? VIBE_COMMANDS : [],
    models: providerModelsFromSettings([], settings.customModels, FALLBACK_CAPABILITIES),
    probe: {
      installed: false,
      version: null,
      status: "warning",
      auth: { status: "unknown" },
      message: settings.enabled
        ? "Checking Mistral Vibe app-server availability..."
        : "Mistral Vibe is disabled in T3 Code settings.",
    },
  });
  return {
    ...draft,
    setup: { canInstall: canInstallVibe(settings), canAuthenticate: canSignInToVibe(environment) },
  };
});

export const checkVibeProviderStatus = Effect.fn("checkVibeProviderStatus")(function* (
  settings: VibeSettings,
  host: VibeHost,
  options?: {
    readonly onCatalogDiscovered?: (catalog: VibeModelCatalogResult) => Effect.Effect<void>;
    readonly startupTimeoutMs?: number;
  },
) {
  if (!settings.enabled) return yield* makePendingVibeProvider(settings, host.environment);
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  let modes: ReadonlyArray<RuntimeMode> = VIBE_PRESENTATION.supportedRuntimeModes;
  const canInstall = canInstallVibe(settings);
  const canSignIn = canSignInToVibe(host.environment);
  const snapshot = (
    probe: ProviderProbeResult,
    models: ReadonlyArray<ServerProviderModel> = [],
    setup?: VibeSetupStatusResult,
  ) => ({
    ...buildServerProvider({
      presentation: { ...VIBE_PRESENTATION, supportedRuntimeModes: modes },
      enabled: true,
      checkedAt,
      slashCommands: VIBE_COMMANDS,
      models: providerModelsFromSettings(models, settings.customModels, FALLBACK_CAPABILITIES),
      probe,
    }),
    setup: {
      canInstall,
      canAuthenticate: canSignIn && (setup ? supportsVibeLogin(setup) : !probe.installed),
    },
  });

  const startupTimeoutMs = options?.startupTimeoutMs ?? 20_000;
  const probeResult = yield* Effect.scoped(
    Effect.gen(function* () {
      const channel = yield* host.openChannel({
        environment: providerProbeEnvironment(host.environment),
        startupTimeoutMs,
      });
      const version = channel.initializeResult.serverInfo?.version?.trim() || null;
      const catalog = yield* readVibeModelCatalogFromChannel(channel);
      const { approvalPolicies } = yield* channel
        .request("agents/list", {})
        .pipe(Effect.flatMap(decodePolicies));
      modes = supportedRuntimeModes(approvalPolicies.map((policy) => policy.name));
      const rawSetup = yield* channel
        .request("setup/status", {}, 5_000)
        .pipe(Effect.orElseSucceed(() => undefined));
      const setup =
        rawSetup !== undefined ? Option.getOrUndefined(decodeSetupStatus(rawSetup)) : undefined;
      return { version, catalog, setup, mechanism: channel.initializeResult.cliAuthMechanism };
    }),
  ).pipe(Effect.timeoutOption(startupTimeoutMs + 5_000), Effect.result);

  if (Result.isFailure(probeResult)) {
    const { failure } = probeResult;
    const missing = isCommandMissingCause(failure.cause);
    const invalidConfig =
      isVibeRpcError(failure) && asRecord(failure.data)?.kind === "configuration";
    if (!missing) yield* Effect.logWarning("Mistral Vibe status check failed", failure);
    return snapshot({
      installed: !missing,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: missing
        ? "Mistral Vibe app-server (`vibe-app-server`) was not found. Install Mistral Vibe on this T3 server host."
        : invalidConfig
          ? "Mistral Vibe cannot load its settings. Check your Vibe config.toml files."
          : "Could not connect to Mistral Vibe. Run `vibe` on this host to check that it works.",
    });
  }
  if (Option.isNone(probeResult.success)) {
    return snapshot({
      installed: true,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: "Mistral Vibe app-server status probe timed out.",
    });
  }

  const { version, catalog, setup, mechanism } = probeResult.success.value;
  if (options?.onCatalogDiscovered) {
    yield* options.onCatalogDiscovered(catalog);
  }

  if (setup && usesVibeAccount(setup) && mechanism !== "oidc")
    return snapshot(
      {
        installed: true,
        version,
        status: "warning",
        auth: { status: "unauthenticated", canLogout: false },
        message:
          "Vibe found a saved account but did not select it for this connection. Check the Vibe authentication settings.",
      },
      catalog.models,
      setup,
    );
  const auth = {
    ...formatVibeAuthLabel(setup),
    canLogout: canSignIn && setup !== undefined && usesVibeAccount(setup),
  };
  if (auth.status === "unauthenticated") {
    return snapshot(
      {
        installed: true,
        version,
        status: "warning",
        auth,
        message:
          canSignIn && setup && supportsVibeLogin(setup)
            ? "Sign in to Mistral Vibe in provider settings."
            : "Run `vibe` on this host to sign in or set MISTRAL_API_KEY on the provider instance.",
      },
      catalog.models,
      setup,
    );
  }

  return snapshot(
    {
      installed: true,
      version,
      auth,
      ...(catalog.models.length > 0
        ? { status: "ready" }
        : {
            status: "warning",
            message: "Mistral Vibe returned no configured models.",
          }),
    },
    catalog.models,
    setup,
  );
});
