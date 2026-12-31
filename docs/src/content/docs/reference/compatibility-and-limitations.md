---
title: Compatibility and limitations
description: Canonical security, account, protocol, model, context, multimodal, reasoning, tool, session, rate-limit, and deployment boundaries.
---

claude-code-proxy targets Claude Code's practical Anthropic API usage rather than complete protocol equivalence. Codex is the only upstream.

## Accounts and provider policy

- Provider subscriptions, allowed models, regions, quotas, and enforcement remain under the upstream service's control.
- OpenAI has publicly welcomed using Codex through other coding harnesses, but public statements do not guarantee future policy or account treatment.
- Upstream rate limits are shared with other clients on the same account.

## Listener security

- Incoming clients are not authenticated.
- The default bind address is `127.0.0.1`.
- A non-loopback listener requires an external firewall or authenticating reverse proxy.
- The proxy stores subscription credentials and can consume account quota, so an exposed listener is equivalent to exposing that capability.

## Anthropic API scope

- Messages supports streaming and non-streaming responses for the fields exercised by Claude Code.
- `?beta=true` does not select a separate implementation.
- Token counts are local estimates, not exact upstream tokenizer or billing counts.
- Claude Code title generation and other structured background requests are forwarded and consume provider tokens.
- Anthropic-specific fields without a provider mapping can be dropped.
- Native OpenAI Responses passthrough is opt-in and applies to registered Codex models.
- Codex Images passthrough is separately opt-in, restricted to `gpt-image-2`, and supports generation plus JSON or multipart edits. Variations, masks, remote image URLs, and URL-formatted outputs are unsupported.

## OpenAI API scope

- `CCP_CODEX_RESPONSES_API=1` enables Codex native `/v1/responses` and text-only `/v1/chat/completions`.
- Unsupported non-null request fields return an error instead of being ignored.
- Chat Completions does not support function tools, audio, log probabilities, or multiple choices. Stored Responses operations and WebSocket ingress are unsupported.
- `CCP_CODEX_TRANSCRIPTIONS_API=1` independently enables bounded audio uploads to `/v1/audio/transcriptions`.

## Models and context

- Local registration does not guarantee account access to a model.
- Unknown model IDs have no implicit fallback.
- Recognized Anthropic-style aliases resolve to Codex.
- `[1m]` is a Claude Code client hint and does not change upstream context.
- Provider context limits can be lower than Claude Code's local threshold.
- Switching models can invalidate in-memory Codex continuation while Claude Code retains portable history.

## Codex

- Base64 user images and supported base64 tool-result images map to Responses images. Remote URLs and malformed or unsupported nested images remain text placeholders.
- Reasoning summaries can appear as thinking blocks. Codex decides whether a summary is emitted.
- Encrypted reasoning and compaction items remain provider continuation data and are not exposed as raw chain of thought.
- Hosted web search supports mapped domain filters, but the Anthropic `max_uses` value is not enforced because Codex exposes no equivalent limit.
- Strict JSON schema output is translated. Other Anthropic-only output settings can be omitted.
- `previous_response_id` continuation is in memory and requires stable session routing; Claude Code compaction produces a portable text summary.
- Automatic transport fallback occurs only before an upstream request is sent, which avoids replaying possible side effects.

## Diagnostics and privacy

- Structured logs redact known credential keys, but user-provided strings can still contain secrets.
- Error captures contain complete redacted failed responses.
- Traffic captures intentionally preserve prompts and tool content for message/Responses diagnostics.
- Image generation and edit routes never create traffic captures or persist prompts, uploads, data URLs, generated base64, or upstream error bodies.
- Verbose logging and traffic capture should be scoped to a focused local investigation.

For provider-specific behavior, see the [Codex guide](../providers/codex.md). For changes, see the [Changelog](changelog.md).
