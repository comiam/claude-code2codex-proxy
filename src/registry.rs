use crate::MessagesRequest;
use crate::provider::{MessagesHandler, RequestContext};
use crate::providers::codex::{
    CodexProvider, MessagesOwnership,
    translate::model_allowlist::{
        ALLOWED_MODELS, is_valid_model_for_codex, listed_catalog_models, tier_model_variants,
    },
};
use axum::response::Response;
use std::collections::BTreeSet;
use std::sync::Arc;

pub const ANTHROPIC_STYLE_ALIASES: &[&str] = &[
    "haiku",
    "claude-haiku-4-5",
    "claude-haiku-4-5-20251001",
    "claude-haiku-5-5",
    "sonnet",
    "claude-sonnet-4-6",
    "claude-sonnet-5",
    "opus",
    "claude-opus-4-7",
    "claude-opus-4-8",
    "claude-opus-5",
    "claude-opus-5-5",
    "fable",
    "claude-fable-5",
];

/// The fixed Codex Messages/count_tokens handler; model routing is independent of it.
pub struct Registry {
    messages: MessagesHandlerKind,
}

enum MessagesHandlerKind {
    Codex(CodexProvider),
    Test(Arc<dyn MessagesHandler>),
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            messages: MessagesHandlerKind::Codex(CodexProvider::new()),
        }
    }
}

impl Registry {
    /// A single test double for the Messages and count_tokens routes. It cannot change routing.
    #[doc(hidden)]
    pub fn with_messages_handler_for_tests(messages: Arc<dyn MessagesHandler>) -> Self {
        Self {
            messages: MessagesHandlerKind::Test(messages),
        }
    }

    pub(crate) async fn handle_messages(
        &self,
        body: MessagesRequest,
        ctx: RequestContext,
        ownership: MessagesOwnership,
    ) -> Response {
        match &self.messages {
            MessagesHandlerKind::Codex(codex) => {
                codex.handle_classified_messages(body, ctx, ownership).await
            }
            MessagesHandlerKind::Test(handler) => {
                handler
                    .handle_messages_with_conversation_identity(
                        body,
                        ctx,
                        ownership.into_header_identity(),
                    )
                    .await
            }
        }
    }

    pub(crate) async fn handle_count_tokens(
        &self,
        body: MessagesRequest,
        ctx: RequestContext,
    ) -> Response {
        match &self.messages {
            MessagesHandlerKind::Codex(codex) => codex.handle_count_tokens(body, ctx).await,
            MessagesHandlerKind::Test(handler) => handler.handle_count_tokens(body, ctx).await,
        }
    }
}

pub fn supports_model(model: &str) -> bool {
    let normalized = normalize_incoming_model(model);
    // Hidden catalog models are accepted explicitly without being advertised.
    is_anthropic_alias(&normalized) || is_valid_model_for_codex(&normalized)
}

pub(crate) fn is_anthropic_alias(model: &str) -> bool {
    ANTHROPIC_STYLE_ALIASES.contains(&model)
}

pub fn listed_models() -> Vec<String> {
    // Built-ins plus visible models discovered from the Codex CLI's model cache.
    let mut models = BTreeSet::new();
    for model in ALLOWED_MODELS
        .iter()
        .map(|model| (*model).to_owned())
        .chain(listed_catalog_models())
    {
        models.extend(tier_model_variants(&model));
        models.insert(model);
    }
    models.extend(
        ANTHROPIC_STYLE_ALIASES
            .iter()
            .map(|alias| (*alias).to_owned()),
    );
    models.into_iter().collect()
}

pub(crate) fn unknown_model_message(model: &str) -> String {
    format!("Unknown model \"{model}\". {}", supported_models_message())
}

pub(crate) fn supported_models_message() -> String {
    format!("Supported: codex: {}.", listed_models().join(", "))
}

pub fn normalize_incoming_model(model: &str) -> String {
    let suffix = "[1m]";
    if model.len() >= suffix.len() && model.to_ascii_lowercase().ends_with(suffix) {
        return model[..model.len() - suffix.len()].to_string();
    }
    model.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_model_trims_hint() {
        assert_eq!(normalize_incoming_model("gpt-5.4-fast[1m]"), "gpt-5.4-fast");
        assert_eq!(normalize_incoming_model("gpt-5.4-fast"), "gpt-5.4-fast");
        assert_eq!(
            normalize_incoming_model("gpt-6-astra-ultrafast[1m]"),
            "gpt-6-astra-ultrafast"
        );
    }

    #[test]
    fn ultrafast_variant_routes_to_codex_only_where_offered() {
        for model in [
            "gpt-6-astra-ultrafast",
            "gpt-6-astra-ultrafast[1m]",
            "gpt-6.1-sol-ultrafast",
        ] {
            assert!(supports_model(model), "{model}");
        }
        for model in ["gpt-6-sol-ultrafast", "gpt-6-luna-ultrafast"] {
            assert!(!supports_model(model), "{model}");
        }
    }

    #[test]
    fn claude_aliases_route_to_codex() {
        for model in [
            "haiku",
            "claude-opus-4-8",
            "claude-sonnet-5",
            "claude-opus-5",
            "claude-opus-5-5",
            "fable",
            "claude-fable-5",
        ] {
            assert!(supports_model(model), "{model}");
        }
    }

    #[test]
    fn gpt_6_models_route_to_codex() {
        for model in [
            "gpt-6-sol",
            "gpt-6-sol-fast",
            "gpt-6-luna",
            "gpt-6.1-sol",
            "gpt-6.1-sol-fast",
            "gpt-6.1-terra",
            "gpt-6.1-terra-fast",
            "gpt-6.2-sol",
            "gpt-6.2-sol-fast",
            "gpt-6.2-sol-fast[1m]",
            "gpt-6.2-astra",
            "gpt-6.2-astra-fast",
            "gpt-6.2-astra-fast[1m]",
        ] {
            assert!(supports_model(model), "{model}");
        }
    }
}
