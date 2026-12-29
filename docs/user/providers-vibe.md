# Mistral Vibe

Use the native Vibe Server on the machine running your T3 Code environment. Mistral Vibe is off by default.

## Set up Vibe

1. Install Mistral Vibe with `vibe-app-server`. Run `vibe` as the user running T3 Code and sign in.
2. In **Settings → Providers**, select the environment and enable **Mistral Vibe**. Set **Binary path** if `vibe-app-server` is outside the server's `PATH`.
3. Refresh the provider and choose a model in a new thread. For a custom model, enter its alias from your Vibe configuration. Refresh again after changing your Vibe models.

T3 Code ignores `MISTRAL_API_KEY` and `VIBE_*` variables inherited from the server. Set them in the provider instance's **Environment variables**. Give each instance its own `VIBE_HOME` to keep configurations and histories separate.

Existing Vibe threads configured through [ACP](./providers-acp.md) keep using ACP. To add another ACP instance, use the registry ID `mistral-vibe` or the local command `vibe-acp`.

## Working in a thread

**Supervised** uses Vibe's `ask` policy. Vibe can still run commands or edit files without asking if its default rules or your allowlists permit them. Check `allowlist` and `allowlist_extra` in your Vibe tool settings if you expected a prompt.

**Auto-accept edits** uses `accept-edits`. **Auto** is available when the server offers `smart-approve`. **Full access** uses `auto-approve`.

Outside **Full access**, T3 Code checks the active policy and rejects conflicting `always` permissions on tools such as shell commands, web fetches and MCP tools. It also checks for broad file grants such as `allowlist = ["**/*"]`, even with **Auto-accept edits**. If a check fails, remove the conflicting setting in Vibe and retry the message. T3 Code reloads the settings on retry.

Use **Edit from here** to rewind the conversation. You can only rewind turns after the most recent successful compaction. Stop background work first or wait for it to finish. **Stop** on the background activity ends the thread's running commands and subagents. Where available, **Revert files too** also restores the T3 Code checkpoint.

If a subagent finishes after the reply, its result appears in the thread. Send another message for the parent agent to act on it.

Copying a thread starts a new Vibe session with the conversation context. Reopen the session to pick up changes to configured MCP servers. Vibe can compact context automatically. Native goals and manual compaction are unavailable.

Turn on **Show in Usage** to include [session totals](./usage.md) from this environment.
