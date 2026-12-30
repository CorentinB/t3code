import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

export const resolveVibeHome = Effect.fnUntraced(function* (environment: NodeJS.ProcessEnv) {
  const path = yield* Path.Path;
  const userHome =
    environment.HOME ?? environment.USERPROFILE ?? (yield* HostProcess.HomeDirectory);
  const vibeHome = environment.VIBE_HOME?.trim();
  return path.resolve(vibeHome ? expandHomePath(vibeHome, userHome) : path.join(userHome, ".vibe"));
});

/**
 * The files Vibe takes tool rules from, as they are now. It uses the nearest project file it
 * trusts, so this covers every place it looks.
 */
export const readVibeSettings = Effect.fn("readVibeSettings")(function* (
  environment: NodeJS.ProcessEnv,
  cwd: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* resolveVibeHome(environment);
  const fragments = path.join(home, "config.d");
  const names = yield* fs.readDirectory(fragments).pipe(Effect.orElseSucceed(() => []));
  const files = [
    path.join(home, "config.toml"),
    path.join(home, "trusted_folders.toml"),
    ...names.toSorted().map((name) => path.join(fragments, name)),
  ];
  for (let dir = path.resolve(cwd), child = ""; dir !== child; dir = path.dirname(dir)) {
    files.push(path.join(dir, ".vibe", "config.toml"));
    child = dir;
  }
  const contents = yield* Effect.forEach(files, (file) =>
    fs.readFileString(file).pipe(
      Effect.map((text) => `${file}\0${text}`),
      Effect.orElseSucceed(() => file),
    ),
  );
  return contents.join("\0");
});
