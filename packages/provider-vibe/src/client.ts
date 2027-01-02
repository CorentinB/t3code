import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { defineProviderClient } from "@t3tools/provider-core/client";

import { vibeModelIcons } from "./modelIcons.ts";
import { VibeSettings } from "./settings.ts";

const both = (color: string) => ({ light: color, dark: color });

export const vibeClient = defineProviderClient({
  driverKind: ProviderDriverKind.make("vibe"),
  label: "Mistral Vibe",
  modelFamilies: ["Mistral ", "Devstral ", "Codestral "],
  acpRegistryAgentIds: ["mistral-vibe"],
  settingsSchema: VibeSettings,
  icon: {
    viewBox: "11 11 140 140",
    fill: both("#FA500F"),
    // Mistral's guidelines rule out a recolored logo, so this keeps its five official colors.
    paths: [
      { fill: both("#FFAF01"), d: "M31 31h20v20H31zM111 31h20v20h-20z" },
      { fill: both("#FF8204"), d: "M31 51h40v20H31zM91 51h40v20H91z" },
      { fill: both("#FA500F"), d: "M31 71h100v20H31z" },
      { fill: both("#E61300"), d: "M31 91h20v20H31zM71 91h20v20H71zM111 91h20v20h-20z" },
      { fill: both("#C4001D"), d: "M11 111h60v20H11zM91 111h60v20H91z" },
    ],
  },
  modelIcons: vibeModelIcons,
});
