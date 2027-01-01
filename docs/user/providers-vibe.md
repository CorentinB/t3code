# Mistral Vibe

Use the native Vibe Server on the machine running your T3 Code environment. Mistral Vibe is off by default.

## Set up Vibe

1. Install Mistral Vibe with `vibe-app-server`. Run `vibe` as the user running T3 Code and sign in.
2. In **Settings → Providers**, select the environment and enable **Mistral Vibe**. Set **Command** if `vibe-app-server` is outside the server's `PATH`.
3. Refresh the provider and choose a model in a new thread. For a custom model, enter its alias from your Vibe configuration. Refresh again after changing your Vibe models.

T3 Code ignores `MISTRAL_API_KEY` and `VIBE_*` variables inherited from the server. Set them in the provider instance's **Environment variables**. Give each instance its own `VIBE_HOME` to keep configurations and histories separate.

Existing Vibe threads configured through [ACP](./providers-acp.md) keep using ACP. To add another ACP instance, use the registry ID `mistral-vibe` or the local command `vibe-acp`.

## Working in a thread

**Supervised** uses Vibe's `ask` policy. Vibe can still run commands or edit files without asking if its default rules or your allowlists permit them. Check `allowlist` and `allowlist_extra` in your Vibe tool settings if you expected a prompt.

**Auto-accept edits** uses `accept-edits`. **Auto** is available when the server offers `smart-approve`. **Full access** uses `auto-approve`.

Outside **Full access**, T3 Code checks your Vibe settings before each message and stops if they would skip approvals:

- `permission = "always"` on tools such as shell commands, web fetches and MCP tools.
- `allowlist` or `allowlist_extra` rules that are not tied to a command, folder or subagent, such as `*`, `*.md` or `/*`. For files, use a full path such as `/home/me/project/docs/*` instead.

Remove the setting named in the error and send the message again. The first message after you edit these settings or choose **Always allow** can take longer to start. Vibe applies edits to tool rules immediately, so a change you make while the agent is working takes effect before T3 Code can check it. A policy your organization changes during a session can also take effect before T3 Code checks it.

Use **Edit from here** to rewind the conversation. You can only rewind turns after the most recent successful compaction. Stop background work first or wait for it to finish. **Stop** on the background activity ends the thread's running commands and subagents. Where available, **Revert files too** also restores the T3 Code checkpoint.

If a subagent finishes after the reply, its result appears in the thread. Send another message for the parent agent to act on it.

Copying a thread starts a new Vibe session with the conversation context. Run **Restart agent session** from the command palette to pick up changes to MCP servers. Vibe can compact context automatically. Native goals and manual compaction are unavailable.

Vibe can write thread titles, branch names, commit messages and pull request descriptions, and clean up voice transcripts. Choose it in **Settings → Threads → [Text generation model](./text-generation.md)**. Each request starts a short Vibe session that stays out of your history and Usage. It cannot open your files, run commands or use your skills. Your Vibe hooks still run for it. Review guides need another provider.

Turn on **Show in [Usage](./usage.md)** to include this environment. Each session counts once, on the day of its last update.
