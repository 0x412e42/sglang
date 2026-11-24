use std::path::PathBuf;

use clap::Parser;
use serde::Serialize;
use serde_json::{Map, Value};
use sglang_processor::openai::OpenAiSettings;

#[derive(Debug, Parser)]
#[command(version, about = "Engine-free SGLang render sidecar")]
pub struct Args {
    /// Unix domain socket to serve on; a stale socket file is replaced.
    #[arg(long)]
    pub uds: PathBuf,
    /// TCP port serving only grpc.health.v1, bound after the socket, for probes
    /// that cannot reach a Unix socket (the kubelet's).
    #[arg(long)]
    pub health_port: Option<u16>,
    /// Seconds a lowered request's responder waits for its Respond stream.
    #[arg(long, default_value_t = 60)]
    pub handle_ttl_secs: u64,
    /// Lowered requests waiting for their Respond stream at once.
    #[arg(long, default_value_t = 10_000)]
    pub max_handles: usize,
    /// Largest gRPC message accepted, as the engine's gRPC server allows.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    pub max_message_bytes: usize,
    #[command(flatten)]
    pub model: ModelArgs,
}

/// The model and the engine flags that change what is rendered or returned.
/// They must match the workers'; every serialized field feeds the fingerprint.
#[derive(Debug, clap::Args, Serialize)]
pub struct ModelArgs {
    /// Model directory or Hugging Face repo id, read from the local cache.
    #[arg(long)]
    #[serde(skip)]
    pub model_path: String,
    /// Defaults to `--model-path`.
    #[arg(long)]
    #[serde(skip)]
    pub tokenizer_path: Option<String>,
    #[arg(long)]
    #[serde(skip)]
    pub revision: Option<String>,
    /// A template file or built-in name; the fingerprint hashes a file's contents.
    #[arg(long)]
    #[serde(skip)]
    pub chat_template: Option<String>,
    #[arg(long)]
    pub completion_template: Option<String>,
    #[arg(long)]
    pub context_length: Option<u64>,
    #[arg(long)]
    pub served_model_name: Option<String>,
    #[arg(long)]
    pub reasoning_parser: Option<String>,
    #[arg(long)]
    pub tool_call_parser: Option<String>,
    #[arg(long)]
    pub sampling_defaults: Option<String>,
    /// A JSON object.
    #[arg(long, value_parser = parse_json_object)]
    pub default_chat_template_kwargs: Option<Map<String, Value>>,
    #[arg(long)]
    pub allow_auto_truncate: bool,
    #[arg(long)]
    pub enable_cache_report: bool,
    #[arg(long)]
    pub incremental_streaming_output: bool,
    #[arg(long)]
    pub stream_response_default_include_usage: bool,
    #[arg(long)]
    pub tokenizer_metrics_custom_labels_header: Option<String>,
    #[arg(long, num_args = 1..)]
    pub tokenizer_metrics_allowed_custom_labels: Option<Vec<String>>,
}

impl ModelArgs {
    pub fn tokenizer_path(&self) -> &str {
        self.tokenizer_path.as_deref().unwrap_or(&self.model_path)
    }

    pub fn openai_settings(&self) -> OpenAiSettings {
        OpenAiSettings {
            allow_auto_truncate: self.allow_auto_truncate,
            completion_template: self.completion_template.clone(),
            context_length: self.context_length,
            default_chat_template_kwargs: self.default_chat_template_kwargs.clone(),
            enable_cache_report: self.enable_cache_report,
            incremental_streaming_output: self.incremental_streaming_output,
            reasoning_parser: self.reasoning_parser.clone(),
            sampling_defaults: self.sampling_defaults.clone(),
            served_model_name: self.served_model_name.clone(),
            stream_response_default_include_usage: self.stream_response_default_include_usage,
            tokenizer_metrics_custom_labels_header: self
                .tokenizer_metrics_custom_labels_header
                .clone(),
            tokenizer_metrics_allowed_custom_labels: self
                .tokenizer_metrics_allowed_custom_labels
                .clone(),
            tool_call_parser: self.tool_call_parser.clone(),
            ..Default::default()
        }
    }
}

fn parse_json_object(raw: &str) -> Result<Map<String, Value>, String> {
    match serde_json::from_str(raw) {
        Ok(Value::Object(object)) => Ok(object),
        Ok(_) => Err("expected a JSON object".into()),
        Err(error) => Err(error.to_string()),
    }
}
