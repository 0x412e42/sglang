use std::env::temp_dir;
use std::fs;
use std::io;
use std::iter::once;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use clap::Parser;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use sglang_api_types::api::v1::{
    GenerateResponse, GenerateStreamItem, generate_stream_item, token_ids_or_list,
};
use sglang_render::model::Model;
use sglang_render::model::args::Args;
use sglang_render::proto::sglang_render_client::SglangRenderClient;
use sglang_render::proto::sglang_render_server::{SERVICE_NAME, SglangRenderServer};
use sglang_render::proto::{
    ApiType, LowerRequest, LowerResponse, RespondRequest, RespondResponse, Start, respond_request,
    respond_response,
};
use sglang_render::service::RenderService;
use tokio::net::{UnixListener, UnixStream};
use tokio::process::Command;
use tokio::sync::mpsc::channel;
use tokio::time::sleep;
use tokio_stream::wrappers::{ReceiverStream, UnixListenerStream};
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Response, Status};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tower::service_fn;

/// A temp model dir: one id per word (unknown words are 1), a template that
/// joins the messages, and an 8-token context.
struct ModelDir(PathBuf);

impl ModelDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = temp_dir().join(format!(
            "sglang-render-test-{}-{}",
            process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        let tokenizer = json!({
            "pre_tokenizer": {"type": "Whitespace"},
            "model": {"type": "WordLevel", "unk_token": "[UNK]",
                "vocab": {"[UNK]": 1, "hi": 2, "Paris": 3}},
        });
        let template = "{% for m in messages %}{{ m['content'] }} {% endfor %}";
        write_json(&dir.join("tokenizer.json"), &tokenizer);
        write_json(
            &dir.join("tokenizer_config.json"),
            &json!({"chat_template": template}),
        );
        write_json(
            &dir.join("config.json"),
            &json!({"max_position_embeddings": 8}),
        );
        Self(dir)
    }
}

impl Drop for ModelDir {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).ok();
    }
}

fn write_json(path: &Path, value: &Value) {
    fs::write(path, value.to_string()).unwrap();
}

fn load(dir: &ModelDir, extra_args: &[&str]) -> Model {
    let socket = dir.0.join("render.sock");
    let argv = ["sglang-render", "--uds", socket.to_str().unwrap()]
        .into_iter()
        .chain(["--model-path", dir.0.to_str().unwrap()])
        .chain(extra_args.iter().copied());
    Model::load(&Args::parse_from(argv).model).unwrap()
}

async fn serve(dir: &ModelDir) -> SglangRenderClient<Channel> {
    let socket = dir.0.join("render.sock");
    let service = RenderService::new(load(dir, &[]));
    let listener = UnixListener::bind(&socket).unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(SglangRenderServer::new(service))
            .serve_with_incoming(UnixListenerStream::new(listener)),
    );
    let channel = Endpoint::try_from("http://render.local")
        .unwrap()
        .connect_with_connector(service_fn(move |_| {
            let socket = socket.clone();
            async move { Ok::<_, io::Error>(TokioIo::new(UnixStream::connect(socket).await?)) }
        }))
        .await
        .unwrap();
    SglangRenderClient::new(channel)
}

fn request(api_type: ApiType, body: Value) -> LowerRequest {
    LowerRequest {
        api_type: api_type.into(),
        body: body.to_string().into_bytes(),
        headers: Default::default(),
    }
}

async fn lower(
    client: &mut SglangRenderClient<Channel>,
    api_type: ApiType,
    body: Value,
) -> Result<LowerResponse, Status> {
    let request = request(api_type, body);
    client.lower(request).await.map(Response::into_inner)
}

/// The `start` a caller sends after Lower: the same request and its prompt ids.
fn start(request: LowerRequest, lowered: &LowerResponse) -> Start {
    Start {
        request: Some(request),
        input_ids: prompt_ids(lowered)
            .into_iter()
            .map(|id| id as u32)
            .collect(),
    }
}

/// The engine's last frame for a one-token answer.
fn final_frame() -> GenerateStreamItem {
    let frame: GenerateResponse = serde_json::from_value(json!({
        "text": "Paris", "output_ids": [3],
        "meta_info": {"id": "r", "finish_reason": {"type": "length", "length": 1},
            "prompt_tokens": 1, "completion_tokens": 1, "cached_tokens": 0},
    }))
    .unwrap();
    GenerateStreamItem {
        item: Some(generate_stream_item::Item::Frame(frame)),
    }
}

/// Send `start` and `items`, half-close, and collect what comes back.
async fn respond(
    client: &mut SglangRenderClient<Channel>,
    start: Start,
    items: Vec<GenerateStreamItem>,
) -> Result<Vec<RespondResponse>, Status> {
    let start = respond_request::Message::Start(start);
    let messages: Vec<RespondRequest> = once(start)
        .chain(items.into_iter().map(respond_request::Message::Item))
        .map(|message| RespondRequest {
            message: Some(message),
        })
        .collect();
    let (sender, receiver) = channel(messages.len());
    for message in messages {
        sender.send(message).await.unwrap();
    }
    drop(sender);
    let mut responses = client
        .respond(ReceiverStream::new(receiver))
        .await?
        .into_inner();
    let mut out = Vec::new();
    while let Some(response) = responses.message().await? {
        out.push(response);
    }
    Ok(out)
}

fn events(responses: Vec<RespondResponse>) -> Vec<String> {
    responses
        .into_iter()
        .map(|response| match response.message {
            Some(respond_response::Message::Event(event)) => event,
            other => panic!("expected stream events, got {other:?}"),
        })
        .collect()
}

fn prompt_ids(response: &LowerResponse) -> Vec<i64> {
    let generate = response.generate.as_ref().unwrap();
    match generate
        .input_ids
        .as_ref()
        .and_then(|ids| ids.value.as_ref())
    {
        Some(token_ids_or_list::Value::One(ids)) => ids.ids.clone(),
        other => panic!("expected one prompt's ids, got {other:?}"),
    }
}

#[tokio::test]
async fn chat_streams_client_events() {
    let dir = ModelDir::new();
    let mut client = serve(&dir).await;
    let body = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}],
        "stream": true, "max_tokens": 1});
    let lowered = lower(&mut client, ApiType::ChatCompletions, body.clone())
        .await
        .unwrap();
    assert_eq!(prompt_ids(&lowered), [2]);

    let start = start(request(ApiType::ChatCompletions, body), &lowered);
    let responses = respond(&mut client, start, vec![final_frame()])
        .await
        .unwrap();
    // The responder is done once the stream ends, at the latest the half-close.
    assert!(responses.last().is_some_and(|response| response.done));
    let events = events(responses);
    assert!(
        events.iter().any(|event| event.contains("Paris")),
        "{events:?}"
    );
    assert_eq!(events.last().map(String::as_str), Some("data: [DONE]\n\n"));
}

#[tokio::test]
async fn a_chat_without_prompt_ids_renders_again() {
    let dir = ModelDir::new();
    let mut client = serve(&dir).await;
    let body = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}],
        "stream": true, "max_tokens": 1});
    let start = Start {
        request: Some(request(ApiType::ChatCompletions, body)),
        input_ids: Vec::new(),
    };
    let events = events(
        respond(&mut client, start, vec![final_frame()])
            .await
            .unwrap(),
    );
    assert!(
        events.iter().any(|event| event.contains("Paris")),
        "{events:?}"
    );
}

#[tokio::test]
async fn completion_text_is_tokenized_and_answered_whole() {
    let dir = ModelDir::new();
    let mut client = serve(&dir).await;
    let body = json!({"model": "m", "prompt": "hi", "max_tokens": 1});
    let lowered = lower(&mut client, ApiType::Completions, body.clone())
        .await
        .unwrap();
    assert_eq!(prompt_ids(&lowered), [2]);
    assert!(lowered.generate.as_ref().unwrap().text.is_none());

    let start = start(request(ApiType::Completions, body), &lowered);
    let responses = respond(&mut client, start, vec![final_frame()])
        .await
        .unwrap();
    let [
        RespondResponse {
            message: Some(respond_response::Message::Reply(reply)),
            done: true,
        },
    ] = responses.as_slice()
    else {
        panic!("expected one final reply, got {responses:?}");
    };
    assert_eq!(reply.status, 200);
    let body: Value = serde_json::from_str(&reply.body).unwrap();
    assert_eq!(body["choices"][0]["text"], "Paris");
}

#[tokio::test]
async fn respond_needs_the_lowered_request() {
    let dir = ModelDir::new();
    let mut client = serve(&dir).await;
    let start = Start {
        request: None,
        input_ids: vec![2],
    };
    let status = respond(&mut client, start, vec![]).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn errors_map_to_grpc_statuses() {
    let dir = ModelDir::new();
    let mut client = serve(&dir).await;
    let status = |result: Result<LowerResponse, Status>| result.unwrap_err().code();
    let not_json = LowerRequest {
        api_type: ApiType::ChatCompletions.into(),
        body: b"{".to_vec(),
        headers: Default::default(),
    };
    assert_eq!(
        status(client.lower(not_json).await.map(Response::into_inner)),
        Code::InvalidArgument
    );
    let long = json!({"model": "m", "prompt": "a b c d e f g h", "max_tokens": 1});
    assert_eq!(
        status(lower(&mut client, ApiType::Completions, long).await),
        Code::InvalidArgument
    );
    let choices = json!({"model": "m", "prompt": "hi", "max_tokens": 1, "n": 2});
    assert_eq!(
        status(lower(&mut client, ApiType::Completions, choices).await),
        Code::Unimplemented
    );
    let unset = json!({"model": "m", "prompt": "hi"});
    assert_eq!(
        status(lower(&mut client, ApiType::Unspecified, unset).await),
        Code::InvalidArgument
    );
}

#[test]
fn the_fingerprint_follows_rendering_settings() {
    let dir = ModelDir::new();
    let plain = load(&dir, &[]);
    let parsed = load(&dir, &["--reasoning-parser", "qwen3"]);
    assert!(plain.fingerprint.starts_with("sglang-render-v1:"));
    assert_ne!(plain.fingerprint, parsed.fingerprint);
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Polls until the render service reports SERVING, or panics after 10 s.
async fn wait_serving(port: u16) {
    for _ in 0..100 {
        if render_status(port).await == Some(ServingStatus::Serving) {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("the health port never reported {SERVICE_NAME} as SERVING");
}

async fn render_status(port: u16) -> Option<ServingStatus> {
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .ok()?
        .connect()
        .await
        .ok()?;
    let mut client = HealthClient::new(channel);
    let request = HealthCheckRequest {
        service: SERVICE_NAME.to_owned(),
    };
    let response = client.check(request).await.ok()?.into_inner();
    ServingStatus::try_from(response.status).ok()
}

#[tokio::test]
async fn the_health_port_serves_once_the_socket_is_bound() {
    let dir = ModelDir::new();
    let socket = dir.0.join("render.sock");
    let port = free_port();
    let mut render = Command::new(env!("CARGO_BIN_EXE_sglang-render"))
        .args(["--uds", socket.to_str().unwrap()])
        .args(["--model-path", dir.0.to_str().unwrap()])
        .args(["--health-port", &port.to_string()])
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    wait_serving(port).await;
    assert!(socket.exists());

    let pid = render.id().unwrap().to_string();
    let killed = Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .await
        .unwrap();
    assert!(killed.success());
    assert!(render.wait().await.unwrap().success());
    assert!(!socket.exists());
}
