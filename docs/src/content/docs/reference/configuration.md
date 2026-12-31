---
title: Configuration
description: Canonical claude-code-proxy configuration keys, environment variables, defaults, precedence, boolean parsing, and example config.json.
---

Proxy settings come from environment variables or `config.json`. Precedence is **environment variable, config file, built-in default**. The `serve --port` option takes precedence over all port settings.

These settings configure the proxy process. Claude Code client settings such as `ANTHROPIC_BASE_URL`, `ANTHROPIC_MODEL`, and `CLAUDE_CODE_*` are documented separately in [Configure Claude Code](../using/configure-claude-code.md).

## Example `config.json`

```json
{
  "bindAddress": "127.0.0.1",
  "port": 18765,
  "autoReviewModel": "gpt-5.6-terra",
  "codex": {
    "originator": "claude-code-proxy",
    "userAgent": "claude-code-proxy/0.1.24",
    "model": "gpt-6-sol",
    "effort": "high",
    "reasoningSummary": "auto",
    "serviceTier": "fast",
    "baseUrl": "https://chatgpt.com/backend-api/codex/responses",
    "transport": "auto",
    "headerTimeoutMs": 300000,
    "previousResponseId": true,
    "serverCompaction": false,
    "responsesApi": false,
    "fullLane": false,
    "imagesApi": false,
    "transcriptionsApi": false,
    "imagesBaseUrl": "https://chatgpt.com/backend-api/codex"
  },
  "log": {
    "stderr": false,
    "verbose": false
  }
}
```

All keys are optional. An unreadable file, malformed JSON, or incompatible field type causes the file configuration to be ignored and built-in or environment values to apply.

## Core and diagnostics

| Environment | Config key | Default | Purpose |
| --- | --- | --- | --- |
| `CCP_BIND_ADDRESS` | `bindAddress` | `127.0.0.1` | Listener IP address. |
| `PORT` | `port` | `18765` | Listener port. |
| `CCP_CONFIG_DIR` | none | Platform config directory | Replaces the configuration and file-backed auth root. |
| `CCP_AUTO_REVIEW_MODEL` | `autoReviewModel` | `gpt-6-luna` | Selects a registered Codex model for Claude Code's separate security classifier requests. |
| `CCP_LOG_STDERR` | `log.stderr` | `false` | Mirrors logs to stderr when present in the environment, regardless of its value. |
| `CCP_LOG_VERBOSE` | `log.verbose` | `false` | Preserves full string fields in structured logs when present, regardless of its value. |
| `CCP_TRAFFIC_LOG` | none | `false` | Enables full request captures for `1`, `true`, or `yes`. |
| `XDG_STATE_HOME` | none | `~/.local/state` | State base on macOS and Linux. |

`CCP_CONFIG_DIR` affects `config.json` and file-backed provider auth. It does not relocate the state directory.

Separate Claude Code auto-review classifier requests use `gpt-6-luna` by default. `CCP_AUTO_REVIEW_MODEL` or `autoReviewModel` selects a supported Codex model for those requests only; ordinary messages retain their generation model. For stale model settings and the deprecated alias selector, see [Migrate to Codex-only](../providers/choosing-a-provider.md).

## Outbound proxies

Outbound HTTP requests and Codex WebSocket setup inherit standard proxy environment variables when the Codex client is created:

| Environment | Applies to | Purpose |
| --- | --- | --- |
| `HTTP_PROXY` / `http_proxy` | `http://` and `ws://` destinations | Routes plain HTTP and WebSocket Upgrade requests through the configured proxy. |
| `HTTPS_PROXY` / `https_proxy` | `https://` and `wss://` destinations | Routes TLS destinations through the configured proxy, normally with HTTP CONNECT. |
| `ALL_PROXY` / `all_proxy` | Any destination without a scheme-specific proxy | Provides the fallback proxy. |
| `NO_PROXY` / `no_proxy` | Matching destination hosts and IPs | Bypasses proxy routing. Supports comma-separated domains, subdomains, IP addresses, CIDR ranges, and `*`. |

On case-sensitive platforms, uppercase names are checked before lowercase names when both spellings exist. Windows treats environment names as case-insensitive, so each uppercase/lowercase pair identifies one variable. Set these variables before starting claude-code-proxy; changing them requires a restart because clients and pooled WebSocket connections retain their startup route. For CGI safety, proxy environment variables are ignored when `REQUEST_METHOD` is present. The variable name describes the **destination** scheme, so this default-WSS configuration is valid even though the local proxy URL uses `http://`:

| Variable | Value |
| --- | --- |
| `HTTP_PROXY` | `http://127.0.0.1:7890` |
| `HTTPS_PROXY` | `http://127.0.0.1:7890` |

After setting both variables through the operating system, service manager, or shell, start `claude-code-proxy serve` in the same environment.

Proxy URLs may use `http`, `https`, `socks4`, `socks4a`, `socks5`, or `socks5h`. HTTP proxy URLs can contain percent-encoded Basic credentials, for example `http://user:password@127.0.0.1:7890`; SOCKS5 and SOCKS5H URLs can contain username/password credentials for the SOCKS handshake. SOCKS4 and SOCKS4A are supported without URL credentials. Prefer a secret-management mechanism when available because environment variables may be visible to other local processes. WSS certificate verification uses both bundled public roots and the platform native root store, including locally installed enterprise proxy CAs. Malformed or unsupported proxy URLs fail provider startup rather than being ignored. Proxy failures do not silently retry with a direct connection; only `NO_PROXY` selects direct routing. OS proxy settings, PAC files, and WPAD are not read automatically.

## Codex

| Environment | Config key | Default | Purpose |
| --- | --- | --- | --- |
| `CCP_CODEX_MODEL` | `codex.model` | unset | Forces every Codex request to one upstream model. |
| `CCP_CODEX_EFFORT` | `codex.effort` | unset | Forces `none`, `low`, `medium`, `high`, `xhigh`, or `max`. |
| `CCP_COMPACT_EFFORT` | none | `low` | Caps Codex reasoning effort for Claude Code summary compaction requests. `off` disables the cap and `none` removes reasoning. |
| `CCP_CODEX_REASONING_SUMMARY` | `codex.reasoningSummary` | unset | Overrides summary mode. `off` and `none` suppress summaries. |
| `CCP_CODEX_SERVICE_TIER` | `codex.serviceTier` | unset | Forces `fast`, `priority`, `ultrafast`, or `flex` on `/v1/messages` requests. Fast is sent as `priority`. Ultrafast is sent as `priority` to models that do not offer it. |
| `CCP_CODEX_BASE_URL` | `codex.baseUrl` | ChatGPT Codex Responses URL | Changes the Codex endpoint. |
| `CCP_CODEX_TRANSPORT` | `codex.transport` | `auto` | Selects `websocket`, `http`, or `auto`. `auto` falls back to HTTP SSE only when WebSocket setup fails before a request is sent. |
| `CCP_CODEX_HEADER_TIMEOUT_MS` | `codex.headerTimeoutMs` | `300000` | Sets how long an HTTP-transport request waits for the Codex response headers. Values below `1000` are ignored. |
| `CCP_CODEX_PREVIOUS_RESPONSE_ID` | `codex.previousResponseId` | `true` | Enables append-only WebSocket continuation for `1`, `true`, or `yes`. |
| `CCP_CODEX_WEBSOCKET_REUSE` | `codex.websocketReuse` | `true` | Reuses compatible owner sockets even when previous-response IDs are disabled. Explicit false disables pooling and delta continuation. |
| `CCP_CODEX_WEBSOCKET_IDLE_CAP` | `codex.websocketIdleCap` | `64` | Maximum retained idle, unleased sockets; positive integer up to `4096`. |
| `CCP_CODEX_WEBSOCKET_IDLE_TTL_MS` | `codex.websocketIdleTtlMs` | `300000` | True idle expiry since socket reinsertion; positive integer up to `86400000`. |
| `CCP_CODEX_WEBSOCKET_MAX_AGE_MS` | `codex.websocketMaxAgeMs` | `1800000` | Absolute socket lifetime independent of reuse; positive integer up to `86400000`. |
| `CCP_CODEX_CONTINUATION_OWNER_BYTES` | `codex.continuationOwnerBytes` | `8388608` | Per-owner retained continuation bytes; positive integer up to `134217728`, capped at the total limit. |
| `CCP_CODEX_CONTINUATION_TOTAL_BYTES` | `codex.continuationTotalBytes` | `134217728` | Total retained continuation bytes; positive integer up to `536870912`. |
| `CCP_CODEX_SERVER_COMPACTION` | `codex.serverCompaction` | `false` | Deprecated compatibility setting, ignored for Claude Messages. True emits one startup warning; compact always uses one text generation. |
| `CCP_CODEX_RESPONSES_API` | `codex.responsesApi` | `false` | Enables `/v1/responses` and `/v1/chat/completions` for Codex. Accepts `1`, `true`, or `yes`. |
| `CCP_CODEX_FULL_LANE` | `codex.fullLane` | `false` | Enables parallel tool calls on the [supported full-lane models](../providers/codex.md#responses-lanes-and-parallel-tools). Luna and catalog-only models keep their default lane. Accepts `1`, `true`, or `yes`. |
| `CCP_CODEX_IMAGES_API` | `codex.imagesApi` | `false` | Enables `/v1/images/generations` and `/v1/images/edits` for `1`, `true`, or `yes`. |
| `CCP_CODEX_IMAGES_BASE_URL` | `codex.imagesBaseUrl` | `https://chatgpt.com/backend-api/codex` | Sets the trusted Codex Images API root; production use is restricted to HTTPS `chatgpt.com/backend-api/codex`. |
| `CCP_CODEX_TRANSCRIPTIONS_API` | `codex.transcriptionsApi` | `false` | Enables `/v1/audio/transcriptions` for `1`, `true`, or `yes`. |
| `CCP_CODEX_ORIGINATOR` | `codex.originator` | `claude-code-proxy` | Changes the Codex `originator` header. |
| `CCP_CODEX_USER_AGENT` | `codex.userAgent` | `claude-code-proxy/<version>` | Changes the Codex user-agent. |

`CLAUDE_CODE_PROXY_CODEX_BASE_URL` remains an accepted fallback for the Codex base URL. `CCP_CODEX_BASE_URL` takes precedence.

Socket reuse is fixed when the client is created. Cache limits are resolved once at process startup and require a restart to change. Invalid numeric environment values fall through to a valid file value, then the default. Model, effort, tier, and logging settings continue to refresh between requests.

For a larger idle pool, set `websocketIdleCap` to `128` and `websocketIdleTtlMs` to `600000`; the default thirty-minute absolute age still applies. Continuation defaults are 8 MiB per owner (`8388608`) and 128 MiB total (`134217728`). Explicit `previousResponseId:false` retains independent socket reuse with full input; explicit `websocketReuse:false` disables both.

Continuation accounting includes serialized logical input/output, the retained prompt signature, and response ID. Claude Messages compaction retains no separate native history or summary registry; the client supplies its saved text summary on subsequent turns. Evicting a continuation transcript disables delta eligibility and preserves a compatible healthy socket; the next request carries its complete logical history. Cache eviction preserves active leases and turn fences. Inactive owner metadata is retained for at most thirty minutes and up to 10,000 owners; active reservations may temporarily exceed this metadata count without imposing a generation queue. These limits exclude allocator overhead, socket/TLS buffers, active requests, and other queues, and do not bound process RSS.

### Server-side tool review

Ordinary Codex `/v1/messages` requests activate review through the
`dangerous-tool-use` beta family, a `dangerous_tool_use` entry in `safeguards`, or
both. The proxy uses its existing Codex endpoint and sign-in for internal
review HTTP requests. `codex.transport` controls generation independently.
The public Responses API can stay disabled. Reviews use the current Codex quota.
Cache hits depend on the upstream and do not affect how verdicts are interpreted.

The proxy binds each verdict to the tool call's ID and final arguments. A
missing, incomplete or timed-out verdict leaves that action unapproved.
`/brave <reason>` skips the proxy's check for the current session.
`/brave off` resumes review. Claude Code continues to apply its permission
rules and sandbox.

`codex_tool_review` events record the request ID, duration, outcome and any
available token usage. `brave_skip` records a session decision.
The internal review prompt and arguments are excluded from traffic capture.

## Shared compatibility fallbacks

`CCP_USER_AGENT` is a compatibility fallback when `CCP_CODEX_USER_AGENT` is unset. Both environment variables take precedence over `codex.userAgent`.

Endpoint and client identity overrides can break provider compatibility. Use defaults unless a controlled integration or focused diagnostic requires an override.
