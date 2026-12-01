//! A client request lowered into the engine's `GenerateRequest`, and the
//! responder that turns the engine's output into the client's response.

use std::collections::HashMap;
use std::slice;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;
use sglang_api_types::api::v1::{
    GenerateRequest, SamplingParams, TokenIds, TokenIdsList, TokenIdsOrList,
    sampling_params_or_list, string_or_list, token_ids_or_list,
};
use sglang_processor::dynamo_protocols::types::CreateChatCompletionRequest;
use sglang_processor::dynamo_tokenizers::EncodeSegment;
use sglang_processor::openai::{
    OpenAiHeaders, OpenAiTokenizer, ROUTING_KEY_HEADER, Responder, Unsupported, lower_chat,
    lower_completion,
};
use sglang_processor::{ChatFormatter, TemplateArgs, TemplateError};
use tonic::Status;

use crate::model::Model;
use crate::proto::{ApiType, LowerRequest};

const SGLEXT_IDS_HEADERS: [&str; 2] = ["x-sglext-return-input-ids", "x-sglext-return-output-ids"];

pub(crate) fn lower(model: &Model, request: &LowerRequest) -> Result<GenerateRequest, Status> {
    let (mut generate, _) = lower_api(model, request, None)?;
    reject_parallel_sampling(&generate)?;
    tokenize_text(model, &mut generate)?;
    check_prompt_length(model, &generate)?;
    Ok(generate)
}

/// The responder `lower` builds for `request`, and whether it streams. A chat
/// takes Lower's prompt ids from `input_ids` instead of rendering again.
pub(crate) fn responder(
    model: &Model,
    request: &LowerRequest,
    input_ids: &[u32],
) -> Result<(Responder, bool), Status> {
    let prompt_ids = (!input_ids.is_empty()).then_some(input_ids);
    let (generate, responder) = lower_api(model, request, prompt_ids)?;
    Ok((responder, generate.stream.unwrap_or(false)))
}

fn lower_api(
    model: &Model,
    request: &LowerRequest,
    prompt_ids: Option<&[u32]>,
) -> Result<(GenerateRequest, Responder), Status> {
    let headers = openai_headers(model, &request.headers);
    let tokenizer = Some(Arc::clone(&model.tokenizer) as Arc<dyn OpenAiTokenizer>);
    match ApiType::try_from(request.api_type) {
        Ok(ApiType::ChatCompletions) => {
            let formatter = model
                .formatter
                .as_ref()
                .ok_or_else(|| Status::unimplemented("the model has no chat template"))?;
            let render = |body: &Value| match prompt_ids {
                Some(ids) => Some(ids.to_vec()),
                None => render_chat(model, formatter, body),
            };
            let (generate, responder) = lower_chat(
                &request.body,
                &headers,
                &model.settings,
                &model.chat_model,
                render,
                tokenizer,
            )
            .map_err(unsupported_status)?;
            Ok((generate, Responder::Chat(Box::new(responder))))
        }
        Ok(ApiType::Completions) => {
            let (generate, responder) =
                lower_completion(&request.body, &headers, &model.settings, tokenizer)
                    .map_err(unsupported_status)?;
            Ok((generate, Responder::Completion(Box::new(responder))))
        }
        Ok(ApiType::Unspecified) | Err(_) => Err(Status::invalid_argument("api_type is not set")),
    }
}

fn openai_headers<'a>(model: &Model, headers: &'a HashMap<String, String>) -> OpenAiHeaders<'a> {
    let header = |name: &str| headers.get(&name.to_ascii_lowercase()).map(String::as_str);
    let custom_labels = model
        .settings
        .tokenizer_metrics_custom_labels_header
        .as_deref()
        .and_then(header);
    OpenAiHeaders {
        routing_key: header(ROUTING_KEY_HEADER),
        custom_labels,
        sglext_ids: SGLEXT_IDS_HEADERS
            .iter()
            .any(|name| header(name) == Some("1")),
    }
}

/// The prompt ids SGLang's chat layer encodes, as `sglang-server` renders them:
/// a formatter's own ids, its SGLang-specific render, or the Jinja template
/// over the typed request it declines to.
fn render_chat(model: &Model, formatter: &ChatFormatter, body: &Value) -> Option<Vec<u32>> {
    let defaults = &model.template_defaults;
    if let Some(ids) = formatter.encode_request(body.clone(), defaults) {
        return ids.ok();
    }
    let (prompt, continuation) = match formatter.render_request(body.clone(), defaults) {
        Err(TemplateError::NeedsRenderFallback { .. }) => {
            let request = CreateChatCompletionRequest::deserialize(body).ok()?;
            formatter
                .render_template(&request, &TemplateArgs::new(body, defaults))
                .ok()?
        }
        rendered => rendered.ok()?,
    };
    let segments = prompt
        .encode_segments()
        .unwrap_or_else(|| vec![EncodeSegment::control(prompt.as_str())]);
    model.tokenizer.encode_chat(&segments, &continuation).ok()
}

/// The processor leaves invalid requests to the engine's own messages; there is
/// no engine here, so they keep the reason only.
fn unsupported_status(Unsupported(reason): Unsupported) -> Status {
    match reason {
        "invalid_request" | "unparsed_request" => {
            Status::invalid_argument(format!("invalid request: {reason}"))
        }
        _ => Status::unimplemented(reason),
    }
}

/// The Rust engine's native path rejects `n > 1`; `sglang-server`'s OpenAI layer
/// copies the prompt per choice instead, which this sidecar does not yet.
fn reject_parallel_sampling(generate: &GenerateRequest) -> Result<(), Status> {
    let params: &[SamplingParams] = match generate
        .sampling_params
        .as_ref()
        .and_then(|p| p.value.as_ref())
    {
        Some(sampling_params_or_list::Value::One(params)) => slice::from_ref(params),
        Some(sampling_params_or_list::Value::Many(list)) => &list.items,
        None => &[],
    };
    if params.iter().any(|params| params.n.is_some_and(|n| n > 1)) {
        return Err(Status::unimplemented("parallel_sampling"));
    }
    Ok(())
}

/// A text prompt as Python's tokenizer manager encodes it, special tokens
/// included; the engine is sent ids only.
fn tokenize_text(model: &Model, generate: &mut GenerateRequest) -> Result<(), Status> {
    let Some(text) = generate.text.take().and_then(|text| text.value) else {
        return Ok(());
    };
    let encode = |text: &str| -> Result<TokenIds, Status> {
        let ids = model
            .tokenizer
            .encode(text, true)
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(TokenIds {
            ids: ids.into_iter().map(i64::from).collect(),
        })
    };
    let input_ids = match text {
        string_or_list::Value::One(text) => token_ids_or_list::Value::One(encode(&text)?),
        string_or_list::Value::Many(list) => token_ids_or_list::Value::Many(TokenIdsList {
            items: list
                .items
                .iter()
                .map(|text| encode(text))
                .collect::<Result<_, _>>()?,
        }),
    };
    generate.input_ids = Some(TokenIdsOrList {
        value: Some(input_ids),
    });
    Ok(())
}

/// The input-length check of `TokenizerManager._validate_one_request`. The
/// engine checks again with its reserved tokens, and truncates under
/// `--allow-auto-truncate`.
fn check_prompt_length(model: &Model, generate: &GenerateRequest) -> Result<(), Status> {
    let context = model
        .settings
        .context_length
        .or(model.chat_model.context_length);
    let (Some(context), false) = (context, model.settings.allow_auto_truncate) else {
        return Ok(());
    };
    let prompts: &[TokenIds] = match generate
        .input_ids
        .as_ref()
        .and_then(|ids| ids.value.as_ref())
    {
        Some(token_ids_or_list::Value::One(ids)) => slice::from_ref(ids),
        Some(token_ids_or_list::Value::Many(list)) => &list.items,
        None => &[],
    };
    match prompts
        .iter()
        .map(|prompt| prompt.ids.len() as u64)
        .find(|&len| len >= context)
    {
        Some(len) => Err(Status::invalid_argument(format!(
            "The input ({len} tokens) is longer than the model's context length ({context} tokens)."
        ))),
        None => Ok(()),
    }
}
