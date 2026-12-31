---
title: Files and storage
description: Canonical claude-code-proxy configuration, credential, log, error, traffic-capture, and service-log paths on macOS, Linux, and Windows.
---

claude-code-proxy separates configuration and credentials from runtime state.

## Directory roots

| Platform | Configuration root | State root |
| --- | --- | --- |
| Linux, macOS, Windows | `${XDG_CONFIG_HOME:-~/.config}/claude-code-proxy` | `${XDG_STATE_HOME:-~/.local/state}/claude-code-proxy` |

Here `~` means `HOME`, or `USERPROFILE` if `HOME` is unset. The native runtime
uses these XDG-style paths even on Windows, where they differ from the usual
`APPDATA` and `LOCALAPPDATA` conventions. Existing profiles are not moved.

`CCP_CONFIG_DIR` replaces the configuration root for the current process. It does not change the state root.

## Configuration

`config.json` lives directly under the configuration root. See [Configuration](configuration.md) for its schema and precedence.

## Codex credentials

The proxy saves new logins in `<configuration-root>/codex/auth.json`. Without
an explicit profile, it reads that file first, then the legacy
`~/.config/claude-code-proxy/codex/auth.json` when it is a separate file. On
macOS it can also read existing entries in the `claude-code-proxy.codex`
Keychain service when neither file supplies credentials. The non-interactive
system Keychain integration does not write new credentials; saves fall back to
JSON. Refreshing a file-backed credential updates the file it was read from.
`codex auth status` reports the source of the credential it read.

With `CCP_CONFIG_DIR` set, the proxy uses only `<CCP_CONFIG_DIR>/codex/auth.json`.
It does not read the home-directory legacy file or Keychain, and `codex auth
logout` only clears that explicit profile.
The proxy owns these credentials independently of the native Codex CLI.
File-backed credentials use restricted permissions where supported. A persistent
`auth.json.lock` beside the credentials coordinates updates by proxy processes
using that profile. Logout leaves the lock file in place, not the credentials.

Upgrading from a multi-provider build leaves old credential files and Keychain
entries untouched. See [Migrate to Codex-only](../providers/choosing-a-provider.md).

## Structured log

`proxy.log` lives under the state root. It uses JSON Lines and rotates at 20 MiB. Known credential keys, including authorization, access tokens, refresh tokens, ID tokens, and account headers, are redacted before writing.

A service manager may write separate output logs depending on its configuration.

## Failed responses

`errors/` under the state root contains JSON files for failed proxy responses. A `request_failed` log event includes `errorFile`, which points to the complete redacted payload.

Error payloads are safer to share than raw traffic captures, but inspect their prompt-derived content and paths before publishing them.

## Traffic captures

Set `CCP_TRAFFIC_LOG=1` to create captures under `traffic/` in the state root. Requests are grouped by Claude Code session and request sequence. A request directory can include:

- inbound Anthropic request and metadata
- translated upstream request
- upstream URL and redacted headers
- raw or decoded upstream events
- translated downstream events and response
- transport or reducer error details

Event filenames use monotonic sequence numbers so lexical order preserves emission order.

**Traffic captures preserve content.** Header and token redaction does not remove prompts, source code, tool definitions, tool inputs, tool results, images, or provider output. Treat the entire directory as sensitive user data.

Enable capture only for a focused reproduction, keep the directory local, and delete it after the investigation.
