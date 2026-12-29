import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { defineProviderClient } from "@t3tools/provider-core/client";

import { VibeSettings } from "./settings.ts";

export const vibeClient = defineProviderClient({
  driverKind: ProviderDriverKind.make("vibe"),
  label: "Mistral Vibe",
  modelFamilies: ["Mistral ", "Devstral ", "Codestral "],
  acpRegistryAgentIds: ["mistral-vibe"],
  settingsSchema: VibeSettings,
  icon: {
    viewBox: "0 0 24 24",
    fill: { light: "#ff7000", dark: "#ff8205" },
    paths: [
      {
        d: "M17.143 3.429v3.428h-3.429v3.429h-3.428V6.857H6.857V3.43H3.43v13.714H0v3.428h10.286v-3.428H6.857v-3.429h3.429v3.429h3.429v-3.429h3.428v3.429h-3.428v3.428H24v-3.428h-3.43V3.429z",
      },
    ],
  },
});
