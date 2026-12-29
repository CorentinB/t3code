# Mistral Vibe

Use the native Vibe Server on the machine running your T3 Code environment. Mistral Vibe is off by default.

## Set up Vibe

1. Install Mistral Vibe with `vibe-app-server`. Run `vibe` as the user running T3 Code and sign in.
2. In **Settings → Providers**, select the environment and enable **Mistral Vibe**. Set **Binary path** if `vibe-app-server` is outside the server's `PATH`.
3. Refresh the provider and choose a model in a new thread. Refresh again after changing your Vibe models.

T3 Code ignores `MISTRAL_API_KEY` and `VIBE_*` variables inherited from the server. Set them in the provider instance's **Environment variables**. Give each instance its own `VIBE_HOME` to keep configurations and histories separate.

Existing Vibe threads configured through [ACP](./providers-acp.md) keep using ACP. To add another ACP instance, use the registry ID `mistral-vibe` or the local command `vibe-acp`.

## Working in a thread

**Supervised** uses Vibe's `ask` policy. **Auto-accept edits** uses `accept-edits`. **Auto** is available when the server offers `smart-approve`. **Full access** uses `auto-approve`. T3 Code checks the active policy and tool settings. If a check fails, remove conflicting `always` permissions in Vibe for shell commands or file edits, then reopen the session.

Use **Edit from here** to rewind the conversation. Stop background work first or wait for it to finish. **Stop** on the background activity ends the thread's running commands and subagents. Where available, **Revert files too** also restores the T3 Code checkpoint.

Copying a thread starts a new Vibe session with the conversation context. Reopen the session to pick up changes to configured MCP servers. Native goals and manual compaction are unavailable.

Turn on **Show in Usage** to include [session totals](./usage.md) from this environment.
