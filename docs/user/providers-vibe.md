# Mistral Vibe

Use the native Vibe Server on the machine running your T3 Code environment. Mistral Vibe is off by default.

## Set up Vibe

1. Install Mistral Vibe with `vibe-app-server`. Run `vibe` as the user running T3 Code and sign in.
2. In **Settings → Providers**, select the environment and enable **Mistral Vibe**. Set **Binary path** if `vibe-app-server` is outside the server's `PATH`.
3. Refresh the provider and choose a model in a new thread. Refresh again after changing your Vibe models.

T3 Code ignores an inherited `MISTRAL_API_KEY`. To supply one explicitly, add it to the provider instance's **Environment variables**. Set a separate `VIBE_HOME` per instance to keep configurations and histories separate.

Existing Vibe threads configured through [ACP](./providers-acp.md) keep using ACP. To add another ACP instance, use the registry ID `mistral-vibe` or the local command `vibe-acp`.

## Working in a thread

**Supervised** uses Vibe's `ask` policy. **Auto-accept edits** uses `accept-edits`. **Auto** is available when the server offers `smart-approve`. **Full access** uses `auto-approve`. T3 Code checks the active policy before sending a prompt. If the check fails, choose a supported mode and retry.

Copying a thread starts a new Vibe session with the conversation context. Native rewind and manual compaction are unavailable. Use T3 Code for scheduling and goals.

Turn on **Show in Usage** to include [session totals](./usage.md) from this environment.
