import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
} from "@t3tools/provider-core/server/driver";
import { ProviderDriverError } from "@t3tools/provider-core/server/errors";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import { withInstanceIdentity } from "@t3tools/provider-core/server/instanceIdentity";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import { makeManagedServerProvider } from "@t3tools/provider-core/server/managedProvider";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import {
  haveProviderSnapshotSettingsChanged,
  makeProviderSnapshotSettingsSource,
  type ProviderSnapshotSettings,
} from "@t3tools/provider-core/server/snapshotSettings";

import { VibeSettings } from "../settings.ts";
import { makeVibeAdapter } from "./adapter.ts";
import { makeVibeMultiplexHost } from "./multiplexHost.ts";
import { checkVibeProviderStatus, makePendingVibeProvider } from "./status.ts";
import { TextGenerationError } from "@t3tools/contracts/git";
import type { ProviderTextGeneration } from "@t3tools/provider-core/server/textGeneration";
import { vibeUsageReader } from "./usage.ts";

const DRIVER_KIND = ProviderDriverKind.make("vibe");
const decodeVibeSettings = Schema.decodeSync(VibeSettings);
const VIBE_MAINTENANCE = makeManualOnlyProviderMaintenanceCapabilities({
  provider: DRIVER_KIND,
  packageName: null,
});

export type VibeDriverEnv =
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ProviderHost.ProviderHost
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | Path.Path;

export const VibeDriver: ProviderDriver<
  VibeSettings,
  VibeDriverEnv,
  FileSystem.FileSystem | Path.Path
> = {
  driverKind: DRIVER_KIND,
  metadata: { displayName: "Mistral Vibe", supportsMultipleInstances: true },
  usage: vibeUsageReader,
  configSchema: VibeSettings,
  defaultConfig: () => decodeVibeSettings({}),
  create: Effect.fn("VibeDriver.create")(function* ({
    instanceId,
    displayName,
    accentColor,
    environment,
    enabled,
    config,
  }) {
    const host = yield* ProviderHost.ProviderHost;
    const hostEnvironment = { ...(yield* HostProcess.Environment) };
    for (const key of Object.keys(hostEnvironment)) {
      if (key.toUpperCase() === "MISTRAL_API_KEY") delete hostEnvironment[key];
    }
    const processEnvironment = yield* mergeProviderInstanceEnvironment(
      environment,
      hostEnvironment,
    );
    const effectiveConfig = {
      ...config,
      enabled,
      binaryPath: expandHomePath(config.binaryPath, yield* HostProcess.HomeDirectory),
    } satisfies VibeSettings;

    const continuationIdentity = defaultProviderContinuationIdentity({
      driverKind: DRIVER_KIND,
      instanceId,
    });
    const stampIdentity = withInstanceIdentity({
      instanceId,
      driverKind: DRIVER_KIND,
      displayName,
      accentColor,
      continuationGroupKey: continuationIdentity.continuationKey,
    });

    const multiplexHost = yield* makeVibeMultiplexHost({
      binaryPath: effectiveConfig.binaryPath,
      environment: processEnvironment,
      cwd: host.paths.cwd,
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: DRIVER_KIND,
            instanceId,
            detail: "Failed to initialize Mistral Vibe multiplex host.",
            cause,
          }),
      ),
    );

    const contextWindows = new Map<string, number>();
    const snapshotSettings = yield* makeProviderSnapshotSettingsSource(effectiveConfig);
    const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<VibeSettings>>({
      resolveMaintenance: () => Effect.succeed(VIBE_MAINTENANCE),
      getSettings: snapshotSettings.getSettings,
      streamSettings: snapshotSettings.streamSettings,
      haveSettingsChanged: haveProviderSnapshotSettingsChanged,
      initialSnapshot: (settings) =>
        makePendingVibeProvider(settings.provider).pipe(Effect.map(stampIdentity)),
      refreshOnInterval: (snapshot) => snapshot.status !== "ready",
      checkProvider: checkVibeProviderStatus(effectiveConfig, multiplexHost, {
        onCatalogDiscovered: (catalog) =>
          Effect.sync(() => {
            contextWindows.clear();
            for (const [slug, size] of catalog.contextWindows) {
              contextWindows.set(slug, size);
            }
          }),
      }).pipe(Effect.map(stampIdentity)),
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: DRIVER_KIND,
            instanceId,
            detail: "Failed to build Mistral Vibe snapshot.",
            cause,
          }),
      ),
    );

    const modelCatalog = snapshot.getSnapshot.pipe(Effect.map((current) => current.models));
    const orchestrationAdapter = yield* makeVibeAdapter({
      instanceId,
      host: multiplexHost,
      modelCatalog,
      getContextWindow: (model) => contextWindows.get(model),
    });
    return {
      instanceId,
      driverKind: DRIVER_KIND,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot: { ...snapshot, refreshUsage: () => Effect.void },
      orchestrationAdapter,
      textGeneration: unsupportedTextGeneration,
    } satisfies ProviderInstance;
  }),
};

const unsupportedTextGeneration: ProviderTextGeneration = (() => {
  const unsupported = (operation: string) =>
    Effect.fail(
      new TextGenerationError({
        operation,
        detail: "Mistral Vibe does not provide application text generation.",
      }),
    );
  return {
    generateCommitMessage: () => unsupported("generateCommitMessage"),
    generatePrContent: () => unsupported("generatePrContent"),
    generateBranchName: () => unsupported("generateBranchName"),
    generateThreadTitle: () => unsupported("generateThreadTitle"),
    generateReviewGuide: () => unsupported("generateReviewGuide"),
    generateTranscriptionPostProcessing: () => unsupported("generateTranscriptionPostProcessing"),
  };
})();
