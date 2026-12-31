---
title: HTTP API
description: Local routes for health checks, Anthropic Messages, token counts, model discovery, OpenAI-compatible requests, Codex images, and audio transcriptions.
---

The server exposes the Anthropic and OpenAI routes supported by the proxy. Codex is the only upstream.

**No client authentication.** The listener accepts requests without validating `Authorization` or `x-api-key`. Loopback is the default. Protect every non-loopback listener with a firewall or authenticating reverse proxy.

## `GET /healthz`

Liveness check:

```json
{"ok":true}
```

It does not verify Codex credentials or upstream availability.

## `GET /monitor`

Read-only dashboard snapshot, available when monitor collection is enabled. The CLI enables collection in both plain and interactive `serve` modes. Only actual loopback peers are allowed; forwarded IP headers do not grant access. Other peers receive HTTP 403, and disabled collection returns HTTP 404. Responses use `Cache-Control: no-store`.

The JSON envelope contains `version: 1` and a `snapshot` with the proxy start time, sessions, active requests and recent requests. It includes the monitor's display metadata, timing, token usage and computed throughput. It does not include credentials or request/response bodies. Process-local monotonic clocks remain in the service; snapshots contain elapsed durations instead.

The `monitor` CLI polls this endpoint. There is no corresponding mutation or shutdown endpoint. Attaching or disconnecting a viewer does not change proxy lifetime or request accounting.

## `GET /usage`

Returns the latest in-memory Codex rate-limit snapshot as `{"codex": ...}`,
with `rate_limits`, `credits`, and `captured_at_unix` when available. Before
Codex reports usage, `codex` is `null`. This read does not contact the upstream.
The bundled Claude Code status line uses it for quota display. Unlike `/monitor`,
`/usage` does not enforce loopback itself; protect any non-loopback listener.

## `POST /v1/messages`

Accepts an Anthropic Messages request in streaming or non-streaming mode. `POST /v1/messages?beta=true` reaches the same route.

The proxy resolves the requested Codex model and translates supported message content, system prompts, thinking settings, tools, images, output configuration, and metadata into the Codex protocol.

Streaming responses use Anthropic SSE events such as `message_start`, `content_block_start`, `content_block_delta`, `content_block_stop`, `message_delta`, and `message_stop`. Non-streaming requests are accumulated from the Codex stream.

Unknown models return HTTP 400 with the supported catalog. Missing Codex auth returns HTTP 401.

## `POST /v1/messages/count_tokens`

Accepts the same basic Anthropic request shape and returns:

```json
{"input_tokens":1234}
```

Codex tokenizes text locally with `o200k_base` and adds estimates for images, encrypted reasoning, and protocol framing. Counts support Claude Code compaction behavior and are estimates rather than provider billing values.

Codex count preparation runs outside the async request workers, with at most two executing jobs and four admitted waiters. Excess count requests receive HTTP 503 with `overloaded_error` and a message identifying local token-counting CPU capacity. This does not indicate upstream quota exhaustion and makes no upstream call. Cancelling an executing request keeps its capacity occupied until the local job finishes; cancelling a waiter frees its admission. The job limit bounds counting concurrency, not decoded request bytes or total process memory. Live streams use a cheap local estimate and replace it with provider usage when reported.

## `GET /v1/models`

Returns Anthropic-shaped model discovery (illustrative single-entry response):

```json
{
  "object": "list",
  "data": [
    {
      "type": "model",
      "object": "model",
      "id": "gpt-6-sol",
      "display_name": "gpt-6-sol (codex)"
    }
  ],
  "has_more": false,
  "first_id": "gpt-6-sol",
  "last_id": "gpt-6-sol"
}
```

An optional `limit` query truncates `data` and sets `has_more`. The route does not expose a pagination cursor.

Claude Code gateway discovery filters IDs according to its own model rules. See [Models and routing](../using/models-and-routing.md).

## `POST /v1/chat/completions`

Enable this route with `CCP_CODEX_RESPONSES_API=1` or `codex.responsesApi: true`. Specify a supported Codex model or a recognized Claude alias.

```sh
curl http://127.0.0.1:18765/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"gpt-6-sol","messages":[{"role":"user","content":"Hello"}]}'
```

This path supports text messages, `reasoning_effort`, `response_format`, `stream_options.include_usage`, `temperature`, `top_p`, and `user`. Reasoning effort defaults to `medium`, and the proxy-wide Codex effort setting takes precedence. Function calls, images, audio, log probabilities, multiple choices, storage, and output token limits are not supported on the Codex Chat Completions path.

Non-streaming requests return a `chat.completion` object. Streaming requests return `chat.completion.chunk` events followed by `data: [DONE]`.

Unsupported non-null fields return `invalid_request_error` with the field named in `error.param`.

## `POST /v1/images/generations`

This route exists only when `CCP_CODEX_IMAGES_API=1` or `codex.imagesApi` is true. It reuses the proxy-owned ChatGPT/Codex OAuth session and forwards a bounded JSON request to the Codex image service:

```json
{
  "prompt": "A paper-cut fox in a moonlit forest",
  "model": "gpt-image-2",
  "background": "auto",
  "quality": "auto",
  "size": "auto"
}
```

`prompt` is required. `model` defaults to and is restricted to `gpt-image-2`; `background`, `quality`, and `size` default to `auto`. Optional `n` must be between 1 and 10. Unknown fields and URL response formats are rejected rather than silently forwarded. Successful responses contain `data[].b64_json`; the proxy never writes generated image data to traffic captures.

## `POST /v1/images/edits`

This route uses the same opt-in gate and accepts either:

- Codex JSON with `images: [{"image_url":"data:image/png;base64,..."}]`; or
- OpenAI-style `multipart/form-data` with one to five repeated `image` or `image[]` files and text fields `prompt`, `model`, `background`, `quality`, `size`, and `n`.

Multipart PNG, JPEG, WebP, and GIF signatures are validated and translated to Codex data URLs. The internal Codex edit contract is JSON, so multipart is an ingress compatibility adapter. Masks, remote image URLs, variations, unsupported fields, and other media types return a 4xx OpenAI error. Request bodies, individual files, aggregate inputs, responses, and concurrency are bounded to protect the proxy process.

The Images API is an internal ChatGPT Codex integration, not the public OpenAI Platform Images API. It consumes the signed-in ChatGPT account's entitlement and quota, and the internal contract can change independently of the public API.

## `POST /v1/audio/transcriptions`

This route exists only when `CCP_CODEX_TRANSCRIPTIONS_API=1` or
`codex.transcriptionsApi` is true. Upload `multipart/form-data` with one `file`
field (up to 25 MiB) and optional `language`. A text `model` field is accepted
for client compatibility but does not choose the upstream model. The JSON
result has a `text` field. The route uses the proxy's ChatGPT sign-in, not an
OpenAI Platform API key.

## `POST /v1/responses`

Enable this route with `CCP_CODEX_RESPONSES_API=1` or `codex.responsesApi: true`.
Requests use the native Codex Responses protocol and retain native JSON or SSE
output. This path supports native tools and forwards `parallel_tool_calls`
unchanged. Chat Completions does not support function tools.

```sh
curl http://127.0.0.1:18765/v1/responses \
  -H 'Content-Type: application/json' \
  -d '{"model":"gpt-6-sol","input":"Hello"}'
```

Stored response retrieval, deletion, and WebSocket ingress are not supported.

## OpenAI routing, sessions, and errors

Responses and Chat Completions strip a trailing `[1m]` and resolve recognized
Claude aliases to Codex. Unknown models return HTTP 400 with the supported
model list. Incoming bearer credentials are ignored in favor of the proxy's
Codex OAuth session.

For requests that need a stable session, set one of these headers, in order
of precedence:

- `x-claude-code-session-id`
- `session_id`
- `x-client-request-id`

Errors generated by the proxy use the OpenAI error format. Rate-limit responses
preserve `Retry-After` when provided. Native Responses preserves the status and
body of a forwarded upstream response. After HTTP 200 it passes upstream SSE
bytes through, including malformed or oversized frames that the monitor or
traffic capture may skip. A later body read failure ends the stream without
changing the HTTP status.

Chat Completions parses upstream SSE instead. Invalid event JSON or a stream
that ends without a completion produces an OpenAI gateway error for non-streaming
requests, or an OpenAI error event followed by `[DONE]` for streaming requests.
Diagnostic capture limits do not impose an HTTP response size limit.

The monitor and logs show the selected model. Traffic capture can record
prompts and tool content; treat captures as sensitive.

## Other routes

Unmatched paths return the proxy's not-found response. The server has no administrative mutation API, credential API, or remote shutdown route.
