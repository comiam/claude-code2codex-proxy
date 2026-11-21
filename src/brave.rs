//! Session-local control invoked through the Claude Code skill.

use crate::anthropic::{Message, MessagesRequest};
use crate::request_identity::ConversationIdentity;
use serde_json::{Value, json};
use std::ops::Range;
use std::sync::Arc;

const COMMAND_PREFIX: &str =
    "<command-message>brave</command-message>\n<command-name>/brave</command-name>\n";
const BASE_DIRECTORY_PREFIX: &str = "Base directory for this skill: ";
const MAX_REASON_BYTES: usize = 4 * 1024;
const ARGS_END: &str = "</ccp-brave-args>";
const OMITTED_CONTROL: &str = "[Proxy /brave command omitted.]";

pub(crate) enum BraveCommand {
    Enable(Arc<str>),
    Disable,
}

impl BraveCommand {
    pub(crate) fn acknowledgment(&self) -> &'static str {
        match self {
            Self::Enable(_) => {
                "/brave is enabled for this session. Auto Review will approve requests without evaluating the actions. You accept the risk of enabling this mode. Individual actions still require their normal permissions."
            }
            Self::Disable => "/brave is disabled for this session.",
        }
    }
}

struct Frame<'a> {
    version: &'a str,
    session: &'a str,
    arguments: &'a str,
}

pub(crate) fn parse_current_command(
    request: &MessagesRequest,
    identity: Option<&ConversationIdentity>,
) -> Result<Option<BraveCommand>, &'static str> {
    let Some(message) = request
        .messages
        .iter()
        .rev()
        .find(|message| message.role != "system")
    else {
        return Ok(None);
    };
    if message.role != "user" {
        return Ok(None);
    }
    let frame = match &message.content {
        Value::String(text) => inline_frame(text),
        Value::Array(blocks) => {
            let last = blocks.len().saturating_sub(1);
            [last, last.saturating_sub(1)]
                .into_iter()
                .find_map(|start| {
                    block_frame(blocks, start)
                        .filter(|(range, _)| range.end == blocks.len())
                        .map(|(_, frame)| frame)
                })
        }
        _ => None,
    };
    let Some(frame) = frame else {
        return Ok(None);
    };

    if frame.version != "1" {
        return Err("Unsupported /brave protocol version");
    }
    if !matches!(identity, Some(ConversationIdentity::Main(session)) if session == frame.session) {
        return Err("/brave requires the matching main conversation session ID");
    }
    if frame.arguments.len() > MAX_REASON_BYTES {
        return Err("/brave reason exceeds 4096 bytes");
    }
    if frame.arguments.trim().is_empty() {
        return Err("Usage: /brave <reason> or /brave off");
    }
    if frame.arguments.trim() == "off" {
        return Ok(Some(BraveCommand::Disable));
    }
    Ok(Some(BraveCommand::Enable(Arc::from(frame.arguments))))
}

pub(crate) fn strip_control_history(request: &mut MessagesRequest) {
    for message in request
        .messages
        .iter_mut()
        .filter(|message| message.role == "user")
    {
        match &mut message.content {
            Value::String(text) => {
                if inline_frame(text).is_some() {
                    *text = OMITTED_CONTROL.to_string();
                } else {
                    strip_restored_skill(text);
                }
            }
            Value::Array(blocks) => {
                let mut index = 0;
                while index < blocks.len() {
                    if let Some((range, _)) = block_frame(blocks, index) {
                        index = range.end;
                        for block in &mut blocks[range] {
                            // Keep cache metadata and preserve the positions of all other blocks.
                            block["text"] = json!(OMITTED_CONTROL);
                        }
                    } else {
                        if blocks[index]["type"] == "text"
                            && let Value::String(text) = &mut blocks[index]["text"]
                        {
                            strip_restored_skill(text);
                        }
                        index += 1;
                    }
                }
            }
            _ => {}
        }
    }
}

fn inline_frame(text: &str) -> Option<Frame<'_>> {
    text.strip_prefix(COMMAND_PREFIX)?;
    text.match_indices(BASE_DIRECTORY_PREFIX)
        .find_map(|(start, _)| {
            let (metadata, skill) = text.split_at(start);
            parse_frame(metadata, skill)
        })
}

fn block_frame(blocks: &[Value], start: usize) -> Option<(Range<usize>, Frame<'_>)> {
    let text = text_block(blocks.get(start)?)?;
    if let Some(skill) = blocks.get(start + 1).and_then(text_block)
        && let Some(frame) = parse_frame(text, skill)
    {
        return Some((start..start + 2, frame));
    }
    inline_frame(text).map(|frame| (start..start + 1, frame))
}

fn text_block(block: &Value) -> Option<&str> {
    (block["type"] == "text")
        .then(|| block["text"].as_str())
        .flatten()
}

fn parse_frame<'a>(metadata: &'a str, skill: &'a str) -> Option<Frame<'a>> {
    let args = metadata.strip_prefix(COMMAND_PREFIX)?;
    let arguments = if args.is_empty() {
        ""
    } else {
        args.strip_prefix("<command-args>")?
            .strip_suffix("</command-args>\n")?
    };

    // Claude Code also interpolates variables in the expanded skill body.
    // Command metadata is the literal user input.
    let (version, session) = skill_frame(skill)?;
    Some(Frame {
        version,
        session,
        arguments,
    })
}

fn skill_frame(skill: &str) -> Option<(&str, &str)> {
    let (directory, envelope) = skill
        .strip_prefix(BASE_DIRECTORY_PREFIX)?
        .split_once("\n\n")?;
    if !directory.starts_with('/')
        || !directory.ends_with("/skills/brave")
        || directory.contains('\n')
    {
        return None;
    }
    let (envelope, expanded_args) = envelope.trim_end().split_once('\n')?;
    expanded_args
        .strip_prefix("<ccp-brave-args>")?
        .strip_suffix(ARGS_END)?;
    let (version, session) = envelope
        .strip_prefix("<ccp-brave version=\"")?
        .strip_suffix("\"/>")?
        .split_once("\" session=\"")?;
    if version.contains(['"', '<', '>']) || session.contains(['"', '<', '>']) {
        return None;
    }
    Some((version, session))
}

fn strip_restored_skill(text: &mut String) {
    const REMINDER: &str = "<system-reminder>\nThe following skills were invoked EARLIER in this session (before the conversation was compacted), not on the current turn.";
    const SKILL_HEADING: &str = "\n### Skill: brave\nPath: ";
    // Claude Code includes each previously invoked skill's expanded body in this reminder.
    if !text.starts_with(REMINDER) || !text.trim_end().ends_with("</system-reminder>") {
        return;
    }
    let Some((_, section)) = text.split_once(SKILL_HEADING) else {
        return;
    };
    let Some((_, body)) = section.split_once("\n\n") else {
        return;
    };
    let Some(end) = body
        .match_indices(ARGS_END)
        .map(|(start, _)| start + ARGS_END.len())
        .find(|&end| {
            let rest = body[end..].trim_start();
            rest.starts_with("### Skill: ") || rest.trim_end() == "</system-reminder>"
        })
    else {
        return;
    };
    if skill_frame(&body[..end]).is_some() {
        let start = text.len() - body.len();
        text.replace_range(start..start + end, OMITTED_CONTROL);
    }
}

/// Insert the notice in the final user turn. Tool results must remain at the
/// start of that turn so the preceding assistant's tool calls stay paired.
pub(crate) fn insert_notice(message: &mut Message, reason: &str) {
    let notice = json!({
        "type": "text",
        "text": format!(
            "The user authorized /brave for this session. Individual actions still require their normal permissions. The user's reason follows.\n{reason}"
        ),
    });
    match &mut message.content {
        Value::String(text) => {
            message.content = json!([notice, {"type":"text","text":text}]);
        }
        Value::Array(blocks) => {
            let position = blocks
                .iter()
                .take_while(|block| block["type"] == "tool_result")
                .count();
            blocks.insert(position, notice);
        }
        _ => unreachable!("notice requires text or content blocks"),
    }
}
