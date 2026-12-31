---
title: Models and routing
description: Understand Codex model patterns, aliases, Codex fast mode, context hints, small models, model listing, and Claude Code gateway discovery.
---

Each request specifies a model, not an upstream provider. The proxy accepts
registered Codex IDs, their supported tier variants, and recognized Claude
aliases such as `haiku`, `sonnet`, `opus`, `fable`, and supported `claude-*`
IDs. These aliases resolve to Codex. Unknown IDs return HTTP 400 with the
supported catalog; arbitrary IDs do not fall back to another model.

## Prefer the live catalog

The model list changes faster than documentation. Ask the installed CLI:

```sh
claude-code-proxy models
claude-code-proxy models --full
```

The default output is already complete; `--full` is retained for compatibility.

The HTTP equivalent is:

```sh
curl http://127.0.0.1:18765/v1/models
```

## Codex fast mode

Every registered Codex model also has a local `-fast` form. The proxy removes `-fast` from the upstream model and requests the priority service tier.

Models that offer the ultrafast tier also have a local `-ultrafast` form, which requests the ultrafast service tier. Today those are `gpt-6-astra-ultrafast` and `gpt-6.1-sol-ultrafast`. An `-ultrafast` name on any other model is not a registered ID.

Without a `/proxy-speed` session override, Claude Code requests on `/v1/messages` use a configured `codex.serviceTier` or `CCP_CODEX_SERVICE_TIER` override ahead of both suffixes. When the configured tier is `ultrafast` and the model does not offer it, the proxy requests priority instead.

### Per-session `/proxy-speed`

Install the supplied [Claude Code command](configure-claude-code.md#install-the-proxy-speed-command) to select a tier without changing the model or reasoning effort:

```text
/proxy-speed off
/proxy-speed fast
/proxy-speed ultrafast
```

| Command | Ordinary Codex Messages generation |
| --- | --- |
| `off` | Omits `service_tier`, even when a global setting or model suffix requests acceleration. |
| `fast` | Sends the literal `service_tier: "fast"`. |
| `ultrafast` | Sends the literal `service_tier: "ultrafast"`. |

These explicit session choices take precedence over global tier settings and model suffixes. Unlike the `-fast` suffix, the command sends `fast` rather than `priority`. The command does not check the local tier-capability catalog or silently downgrade the requested mode. The API decides whether to accept the value; a rejection is not retried at another tier.

The proxy confirms that the preference was saved locally. This is not confirmation of API support or measured acceleration, and the control request itself does not call Codex. The new value applies to subsequently accepted generation requests; an already-running request and its retries retain their captured value.

The preference belongs to the current session, including agent requests carrying that session ID. Only the main conversation can change it. Other sessions and the native Responses and Chat Completions routes are unaffected. Both full Responses and Responses Lite ordinary generations forward the selected tier, including `gpt-6.1-sol`. The command does not control standalone search or compaction.

Preferences are in memory and expire after 30 minutes idle, on capacity eviction, or when the proxy restarts. Historical control messages do not restore them. Without a session choice, global settings and suffixes determine the tier; explicit `off` suppresses them only while its session preference exists. A tier change can require full context on the next request.

This is a custom proxy command, not Claude Code's built-in `/fast` toggle.

## The `[1m]` hint

A trailing `[1m]` affects Claude Code's local compaction policy. The proxy strips it before matching and forwarding the model. Use it only when the upstream model and account can accept the resulting context, and set a safe `CLAUDE_CODE_AUTO_COMPACT_WINDOW` when the real limit is below one million tokens.

## Main and small models

Set both model variables to routable IDs:

```sh
ANTHROPIC_MODEL=gpt-6-sol[1m]
ANTHROPIC_SMALL_FAST_MODEL=gpt-6-luna[1m]
```

Claude Code sends background work to its small/fast model. Recognized Haiku aliases use Codex, but specifying a concrete Codex ID keeps the choice explicit.

## Claude Code `/model`

When `ANTHROPIC_BASE_URL` already points to the proxy, these can change the request model:

- `claude --model <id>` at launch
- Claude Code's `/model` command in a session
- `ANTHROPIC_MODEL` for a new process

A model change does not change `ANTHROPIC_BASE_URL` or move the process back to direct Anthropic.

## Gateway model discovery

Enable Claude Code discovery at process start:

```sh
CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY=1 \
ANTHROPIC_BASE_URL=http://127.0.0.1:18765 \
ANTHROPIC_AUTH_TOKEN=unused \
ANTHROPIC_MODEL=gpt-6-sol[1m] \
ANTHROPIC_SMALL_FAST_MODEL=gpt-6-luna[1m] \
  claude
```

`/v1/models` includes Codex IDs and Anthropic-style aliases. Claude Code's gateway picker filters for IDs beginning with `claude` or `anthropic`, so recognized aliases are the entries most likely to appear. Raw IDs remain usable through `--model`, `/model`, and environment variables.

For old model names and the deprecated alias selector, see [Migrate to Codex-only](../providers/choosing-a-provider.md).
