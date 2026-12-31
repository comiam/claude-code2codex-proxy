---
title: Migrate to Codex-only
description: Update settings and model names from a multi-provider build without removing local data.
---

Codex is now the only upstream. The Kimi, Grok, OpenCode Go, and Cursor Agent
integrations and their CLI subcommands are gone. Your existing proxy-owned
Codex sign-in still works; use `claude-code-proxy codex auth status` to check it
or `claude-code-proxy codex auth login` to sign in for the first time.

1. Run `claude-code-proxy models` and choose registered Codex IDs, for example
   `gpt-6-sol` for the main model and `gpt-6-luna` for small/fast requests.
   Replace old model IDs in `ANTHROPIC_MODEL`, `ANTHROPIC_SMALL_FAST_MODEL`,
   model aliases in your launch scripts or profiles, and API clients' `model`
   fields. Review any forced model in `CCP_CODEX_MODEL` or `codex.model` as well.
   The proxy returns HTTP 400 for unrecognized IDs rather than falling back.
2. In your settings for the new build, omit `aliasProvider` and unset
   `CCP_ALIAS_PROVIDER`. Recognized Claude aliases resolve to Codex. The old
   value `kimi` is ignored with a startup diagnostic if it is still effective.
   Omit the old `kimi`, `grok`, `opencode`, and `cursor` config sections and stop
   passing their environment overrides (`CCP_KIMI_*`, `CCP_GROK_*`,
   `CCP_OPENCODE_*`, `OPENCODE_API_KEY`, and `CCP_CURSOR_*`) to the new proxy.
3. If you set `CCP_AUTO_REVIEW_MODEL` or `autoReviewModel` to a removed model,
   replace it with a supported Codex model or unset the override to use
   `gpt-6-luna`. This applies only to Claude Code's separate classifier requests.
4. OpenAI-compatible Responses and Chat Completions still require the existing
   `CCP_CODEX_RESPONSES_API` opt-in and now accept only Codex-routable models.
   Check the [HTTP API](../reference/http-api.md) for their different field
   support; in particular, use Responses rather than Chat Completions for
   function tools.

**Do not clean up user data as part of the upgrade.** The new binary neither
migrates nor deletes old credential files, Keychain entries, client settings,
or session data. Keep your previous binary and original settings if you need
rollback; there is no data conversion to reverse. Update only the launch and
configuration settings you intend to use with the new binary.
