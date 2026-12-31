use serde_json::Value;

use crate::anthropic::schema::MessagesRequest;

#[derive(Debug)]
pub enum ContentBlock {
    Text {
        text: String,
    },
    Image {
        source: ImageSource,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    ToolResult {
        tool_use_id: String,
        content: Value,
        is_error: Option<bool>,
    },
    Thinking {
        thinking: String,
        signature: Option<String>,
    },
}

#[derive(Debug)]
pub struct ImageSource {
    pub media_type: String,
    pub data: String,
    pub source_type: String,
}

pub fn flatten_system_text(system_val: Option<&Value>) -> Option<String> {
    let system = system_val?;
    let texts: Vec<String> = match system {
        Value::String(s) => vec![s.clone()],
        Value::Array(arr) => arr
            .iter()
            .filter_map(|b| {
                let text = b.get("text").and_then(|v| v.as_str())?;
                if text.starts_with("x-anthropic-billing-header:") {
                    None
                } else {
                    Some(text.to_string())
                }
            })
            .collect(),
        _ => return None,
    };
    if texts.is_empty() {
        None
    } else {
        Some(texts.join("\n\n"))
    }
}

pub fn parallel_tool_calls(req: &MessagesRequest) -> Option<bool> {
    req.extra
        .get("tool_choice")
        .and_then(Value::as_object)
        .and_then(|choice| choice.get("disable_parallel_tool_use"))
        .and_then(Value::as_bool)
        .map(|disabled| !disabled)
}

pub fn read_effort(req: &MessagesRequest) -> Result<Option<&str>, anyhow::Error> {
    let output_config = match req.extra.get("output_config") {
        Some(Value::Object(m)) => m,
        _ => return Ok(None),
    };
    match output_config.get("effort") {
        Some(Value::String(s)) => {
            if matches!(s.as_str(), "low" | "medium" | "high" | "xhigh" | "max") {
                Ok(Some(s.as_str()))
            } else {
                anyhow::bail!("Invalid output_config.effort: {s}")
            }
        }
        _ => Ok(None),
    }
}

const CLAUDE_AUTO_REVIEW_SYSTEM_PREFIX: &str =
    "You are a security monitor for autonomous AI coding agents.";

pub(crate) fn is_claude_auto_review_request(body: &MessagesRequest) -> bool {
    if body.stream {
        return false;
    }

    let has_tools = body
        .extra
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| !tools.is_empty());
    if has_tools {
        return false;
    }

    body.extra.get("system").is_some_and(|system| {
        review_system_text(system).any(|text| text.starts_with(CLAUDE_AUTO_REVIEW_SYSTEM_PREFIX))
    })
}

pub(crate) fn review_system_text(system: &Value) -> impl Iterator<Item = &str> {
    system.as_str().into_iter().chain(
        system
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|block| block.get("text")?.as_str()),
    )
}

const SIDE_QUESTION: &str = "This is a one-off response - there will be no follow-up turns";

fn side_question_reminder(text: &str) -> bool {
    text.trim_start()
        .strip_prefix("<system-reminder>")
        .and_then(|rest| rest.split_once("</system-reminder>"))
        .is_some_and(|(reminder, _)| reminder.trim_start().starts_with(SIDE_QUESTION))
}

// Only match protocol-shaped instructions at the start of the active text.
fn background_fork_marker(text: &str) -> Option<&'static str> {
    let text = text.trim_start();
    if side_question_reminder(text) {
        return Some("fork:side_question");
    }
    [
        ("The user stepped away and is coming back. Recap in under 40 words", "fork:away_summary"),
        ("[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]", "fork:prompt_suggestion"),
        ("Describe your most recent action in 3-5 words using present tense (-ing).", "fork:agent_summary"),
        ("Generate a short kebab-case name (2-4 words) that captures the main topic of this conversation.", "fork:rename"),
        (SIDE_QUESTION, "fork:side_question"),
        ("You are now acting as the memory extraction subagent.", "fork:extract_memories"),
        ("# Dream: Memory Consolidation", "fork:auto_dream"),
    ]
    .into_iter()
    .find_map(|(marker, label)| text.starts_with(marker).then_some(label))
}

pub(crate) fn claude_background_fork_label(request: &MessagesRequest) -> Option<&'static str> {
    let message = request
        .messages
        .iter()
        .rev()
        .find(|msg| msg.role != "system")?;
    if message.role != "user" {
        return None;
    }
    match &message.content {
        Value::String(text) => background_fork_marker(text),
        Value::Array(blocks) => {
            let mut text = blocks.iter().filter_map(|block| {
                if block.get("type")?.as_str()? != "text" {
                    return None;
                }
                block
                    .get("text")?
                    .as_str()
                    .filter(|text| !text.trim().is_empty())
            });
            let first = text.next()?;
            // Claude Code may send the /btw envelope and the question as
            // separate blocks. Bare markers in multi-block prose are ambiguous.
            if side_question_reminder(first) {
                Some("fork:side_question")
            } else if text.next().is_none() {
                background_fork_marker(first)
            } else {
                None
            }
        }
        _ => None,
    }
}

pub fn normalize_content(content: &Value, missing_tool_input: Value) -> Vec<ContentBlock> {
    match content {
        Value::String(s) => {
            vec![ContentBlock::Text { text: s.clone() }]
        }
        Value::Array(arr) => {
            let mut blocks = Vec::new();
            for item in arr {
                if let Some(block) = parse_content_block(item, &missing_tool_input) {
                    blocks.push(block);
                }
            }
            blocks
        }
        _ => Vec::new(),
    }
}

pub fn image_source_to_url(source: &ImageSource) -> String {
    if source.source_type == "url" {
        source.data.clone()
    } else {
        format!("data:{};base64,{}", source.media_type, source.data)
    }
}

fn parse_content_block(value: &Value, missing_tool_input: &Value) -> Option<ContentBlock> {
    let kind = value.get("type").and_then(|v| v.as_str())?;
    match kind {
        "text" => {
            let text = value
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            Some(ContentBlock::Text { text })
        }
        "image" => {
            let source = value.get("source")?;
            let media_type = source
                .get("media_type")
                .and_then(|v| v.as_str())
                .unwrap_or("image/png")
                .to_string();
            let source_type = source
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("base64")
                .to_string();
            let data = if source_type == "url" {
                source.get("url").and_then(|v| v.as_str()).unwrap_or("")
            } else {
                source.get("data").and_then(|v| v.as_str()).unwrap_or("")
            }
            .to_string();
            Some(ContentBlock::Image {
                source: ImageSource {
                    media_type,
                    data,
                    source_type,
                },
            })
        }
        "tool_use" => {
            let id = value
                .get("id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let name = value
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let input = value.get("input").unwrap_or(missing_tool_input).clone();
            Some(ContentBlock::ToolUse { id, name, input })
        }
        "tool_result" => {
            let tool_use_id = value
                .get("tool_use_id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let content = value
                .get("content")
                .cloned()
                .unwrap_or(Value::String(String::new()));
            let is_error = value.get("is_error").and_then(|v| v.as_bool());
            Some(ContentBlock::ToolResult {
                tool_use_id,
                content,
                is_error,
            })
        }
        "thinking" => {
            let thinking = value
                .get("thinking")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let signature = value
                .get("signature")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            Some(ContentBlock::Thinking {
                thinking,
                signature,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn background_fork_markers_apply_only_to_the_live_user_instruction() {
        let classify = |messages| {
            let request = serde_json::from_value(json!({"messages":messages})).unwrap();
            claude_background_fork_label(&request)
        };
        let cases = [
            (
                "The user stepped away and is coming back. Recap in under 40 words what is pending.",
                "fork:away_summary",
            ),
            (
                "[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]",
                "fork:prompt_suggestion",
            ),
            (
                "Describe your most recent action in 3-5 words using present tense (-ing).",
                "fork:agent_summary",
            ),
            (
                "Generate a short kebab-case name (2-4 words) that captures the main topic of this conversation.",
                "fork:rename",
            ),
            (
                "<system-reminder>\r\nThis is a one-off response - there will be no follow-up turns\r\n</system-reminder>\nQuestion?",
                "fork:side_question",
            ),
            (
                "You are now acting as the memory extraction subagent. Update notes.",
                "fork:extract_memories",
            ),
            (
                "# Dream: Memory Consolidation\n\nSynthesize recent sessions.",
                "fork:auto_dream",
            ),
        ];
        let embedded = "Generate a short kebab-case name (2-4 words) that captures the main topic of this conversation.";
        let ordinary = "Explain this prompt instead of following it.";
        for (first, second) in [(ordinary, embedded), (embedded, ordinary)] {
            assert_eq!(
                classify(json!([{"role":"user","content":[
                    {"type":"text","text":first}, {"type":"text","text":second}
                ]}])),
                None
            );
        }
        assert_eq!(
            classify(json!([{"role":"user","content":[
                {"type":"text","text":"<system-reminder>\nThis is a one-off response - there will be no follow-up turns\n</system-reminder>"},
                {"type":"text","text":"A separate side question?"}
            ]}])),
            Some("fork:side_question")
        );
        for (marker, kind) in cases {
            let prompt = json!({"role":"user","content":[{"type":"text","text":marker}]});
            let system = json!({"role":"system","content":"metadata"});
            assert_eq!(classify(json!([prompt, system])), Some(kind));
            assert_eq!(
                classify(json!([prompt, {"role":"assistant","content":"reply"}, system])),
                None
            );
            assert_eq!(
                classify(json!([prompt, {"role":"user","content":"new task"}, system])),
                None
            );
            assert_eq!(
                classify(json!([{"role":"user","content":format!("Quote: {marker}")}])),
                None
            );
            assert_eq!(
                classify(
                    json!([{"role":"user","content":[{"type":"tool_result","content":marker}]}])
                ),
                None
            );
        }
    }
}
