---
title: How it works
description: Follow authentication, routing, protocol translation, streaming, session state, and diagnostics through claude-code-proxy.
---

claude-code-proxy exposes Anthropic Messages and optional OpenAI-compatible routes. Codex is the only upstream.

API client → local proxy → Codex Responses

## Anthropic requests

1. Claude Code sends an Anthropic Messages request to `/v1/messages`.
2. The registry normalizes a trailing `[1m]`, and resolves the requested Codex model or Claude alias.
3. The proxy loads its own Codex credential and refreshes an expiring access token when needed.
4. The request translator maps system content, user and assistant messages, images, tools, tool results, thinking controls, and output settings into the upstream shape.
5. The upstream stream is reduced into typed text, thinking, tool, usage, and completion events.
6. The proxy emits Anthropic SSE events or accumulates a non-streaming Anthropic response.
7. The monitor, JSONL logger, and optional traffic capture record operational details.

## OpenAI-compatible requests

The optional `/v1/responses` route forwards native Codex Responses requests and returns native JSON or SSE. `/v1/chat/completions` translates the supported text-only Chat Completions subset to Codex and translates the response back. Images and audio transcriptions have separate opt-ins. See [HTTP API](reference/http-api.md).

## Authentication boundary

The proxy uses its own Codex login, not native Codex CLI credentials. Credentials live in the platform store described in [Files and storage](reference/files-and-storage.md). Incoming `ANTHROPIC_AUTH_TOKEN` values are accepted for client compatibility and are not used as upstream credentials.

## Model resolution

Registered Codex IDs and recognized Claude aliases resolve to Codex. The requested model is validated per request; unknown IDs return HTTP 400 with the supported catalog. Each API surface has its own supported fields and model constraints.

## Session state

Claude Code sends `x-claude-code-session-id` for monitor grouping and provider features that need continuity. Continuation state lives in memory and a proxy restart clears it; portable Claude Code history remains the fallback.

## Count tokens

`POST /v1/messages/count_tokens` stays local and does not make an upstream request. Codex uses `o200k_base` for text plus estimates for images, encrypted reasoning, and protocol framing. The result supports Claude Code's compaction decisions but is not a provider billing count.

See [HTTP API](reference/http-api.md) for route contracts and [Compatibility and limitations](reference/compatibility-and-limitations.md) for translation boundaries.
