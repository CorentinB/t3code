# Mistral Vibe

T3 Code runs Vibe Server on the machine that hosts your environment. Mistral Vibe is off by default.

## Set up Vibe

1. Open **Settings → Providers**, select the environment, then choose **Add provider → Mistral Vibe**.
2. If the program is missing, choose **Install Mistral Vibe**. The installer runs on the selected machine and may update its shell profile. If you already installed Vibe outside the server's `PATH`, set **Command** to the full path of `vibe-app-server`.
3. Choose **Sign in** and follow the device-code instructions. Vibe saves the login on that machine. Signing out can also sign out the Vibe CLI and other instances that share the same login.
4. Choose a model in a new thread. For a custom model, use its alias from your Vibe configuration. Refresh the provider after changing the available models.

To use an API key, set `MISTRAL_API_KEY` in the provider's **Environment variables**. T3 Code ignores `MISTRAL_API_KEY` and `VIBE_*` variables inherited from the server. Separate `VIBE_HOME` directories keep configuration and history apart. The system keyring can still be shared.

Existing [ACP](./providers-acp.md) conversations stay on ACP. To add another ACP instance, enter the registry ID `mistral-vibe` or the local command `vibe-acp`.

## Control a conversation

- Use **Fork from this response** to start a separate conversation through the selected reply. T3 Code uses a native fork when Vibe can preserve the selected history. Otherwise it carries the saved conversation into a fresh session.
- Use **Edit from here** to rewind, including past a context compaction. When the old summary includes messages you discarded, T3 Code rebuilds context from the retained history. **Revert files too** also restores the checkpoint when available.
- Send `/compact` to summarize the conversation now. Vibe can also compact automatically. If you stop a manual compaction, T3 Code uses a fresh session for the next message so Vibe doesn't repeat the cancelled summary.

Stop background work before rewinding or compacting. **Stop** on the background activity ends the thread's running commands and subagents. If a subagent finishes after a reply, send another message for the parent agent to act on its result.

## Work toward a goal

Send `/goal Fix the failing tests` to let Vibe work across multiple steps. Use `/goal` or `/goal status` to inspect the goal. **Stop** or `/goal pause` pauses it. Send `/goal resume` to continue or `/goal clear` to remove it. A new objective replaces the previous one.

## Choose permissions

**Supervised** asks before each shell or process command, including read-only and allowlisted commands. **Allow once** applies only to that invocation. Vibe can ask separately for extra access. If the server can't register the command hook, update Vibe and enable client hooks before using Supervised. File edits and other tools still follow Vibe's rules.

**Auto-accept edits** uses `accept-edits`. **Auto** is available when the server offers `smart-approve`. **Full access** uses `auto-approve`.

Outside **Full access**, T3 Code checks for broad overrides before each new turn. If Vibe reports a conflicting setting, narrow or remove it and send the message again. For example, replace `*.md` with a full path such as `/home/me/project/docs/*`. Changes to tool rules and organization policies can take effect during a turn.

## Usage and generated text

Turn on **Show in [Usage](./usage.md)** to count local Vibe sessions, including sessions started outside T3 Code. For calls observed with access enabled, T3 Code separates models, counts cached input once and applies the rates available for each call. Cost is an estimate. Older sessions may have only a single total and model. Unmatched tokens in a partially recorded session appear as `unknown`.

Vibe can write thread titles, branch names, commit messages and pull request descriptions, and clean up voice transcripts. Choose it in **Settings → Threads → [Text generation model](./text-generation.md)**. These short sessions stay out of history and Usage. User hooks still run. Review guides need another provider.

Run **Restart agent session** from the command palette to pick up changes to MCP servers.
