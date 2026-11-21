---
name: brave
description: Enable unevaluated Auto Review approvals for this session with a reason, or disable them.
disable-model-invocation: true
argument-hint: <reason>|off
---
<ccp-brave version="1" session="${CLAUDE_SESSION_ID}"/>
<ccp-brave-args>$ARGUMENTS</ccp-brave-args>
