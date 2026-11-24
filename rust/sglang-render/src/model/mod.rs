pub mod args;

use std::collections::HashMap;
use std::fs;
use std::sync::Arc;

use serde_json::{Map, Value};
use sglang_processor::openai::{ChatModel, OpenAiSettings};
use sglang_processor::{
    ChatFormatter, ChatFormatterOptions, SglangTokenizer, resolve_model_file, select_chat_formatter,
};
use tracing::warn;

use crate::fingerprint;
use args::ModelArgs;

/// The `generation_config.json` keys Python's `get_default_sampling_params` reads.
const SAMPLING_DEFAULT_KEYS: [&str; 5] = [
    "repetition_penalty",
    "temperature",
    "top_k",
    "top_p",
    "min_p",
];

pub struct Model {
    pub(crate) tokenizer: Arc<SglangTokenizer>,
    /// `None` when the model has no chat template: chat requests are unimplemented.
    pub(crate) formatter: Option<ChatFormatter>,
    pub(crate) chat_model: ChatModel,
    pub(crate) settings: OpenAiSettings,
    pub(crate) template_defaults: HashMap<String, Value>,
    pub fingerprint: String,
}

impl Model {
    pub fn load(args: &ModelArgs) -> Result<Self, String> {
        let revision = args.revision.as_deref();
        let tokenizer = SglangTokenizer::load(args.tokenizer_path(), revision)?;
        let (formatter, error) = select_chat_formatter(&ChatFormatterOptions {
            tokenizer_path: args.tokenizer_path().to_owned(),
            model_path: args.model_path.clone(),
            revision: args.revision.clone(),
            chat_template: args.chat_template.clone(),
        });
        if formatter.is_none() {
            warn!(
                error = error.as_deref().unwrap_or("none found"),
                "no chat template; chat requests are unimplemented"
            );
        }
        let model_file = |name| {
            let file = resolve_model_file(&args.model_path, revision, name)?;
            serde_json::from_str::<Value>(&fs::read_to_string(file).ok()?).ok()
        };
        let chat_model = ChatModel {
            context_length: model_file("config.json")
                .map(|config| ChatModel::config_context_length(&config)),
            generation_config: model_file("generation_config.json")
                .map(|config| sampling_defaults(&config))
                .unwrap_or_default(),
            ..formatter
                .as_ref()
                .map(ChatModel::for_formatter)
                .unwrap_or_default()
        };
        let template_defaults = args
            .default_chat_template_kwargs
            .clone()
            .unwrap_or_default()
            .into_iter()
            .collect();
        Ok(Self {
            tokenizer: Arc::new(tokenizer),
            formatter,
            chat_model,
            settings: args.openai_settings(),
            template_defaults,
            fingerprint: fingerprint::compute(args)?,
        })
    }
}

fn sampling_defaults(generation_config: &Value) -> Map<String, Value> {
    SAMPLING_DEFAULT_KEYS
        .iter()
        .filter_map(|key| {
            let value = generation_config
                .get(*key)
                .filter(|value| !value.is_null())?;
            Some(((*key).to_owned(), value.clone()))
        })
        .collect()
}
