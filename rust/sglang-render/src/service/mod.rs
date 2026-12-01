use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use sglang_api_types::api::v1::generate_stream_item::Item;
use sglang_api_types::api::v1::{GenerateResponse, GenerateStreamError};
use sglang_processor::openai::{Reply, Responder};
use tokio::sync::mpsc;
use tokio::task::spawn_blocking;
use tokio::time::sleep;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::model::Model;
use crate::proto::sglang_render_server::SglangRender;
use crate::proto::{
    self, LowerRequest, LowerResponse, RespondRequest, RespondResponse, respond_request,
    respond_response,
};
use crate::utils::{lower, responder};

const RESPOND_BUFFER: usize = 32;

#[derive(Clone)]
pub struct RenderService {
    model: Arc<Model>,
    drain: Arc<Drain>,
}

impl RenderService {
    pub fn new(model: Model) -> Self {
        Self {
            model: Arc::new(model),
            drain: Arc::default(),
        }
    }

    /// Refuse new Lower calls, then wait until every open Respond stream ended.
    pub async fn drain(&self) {
        self.drain.draining.store(true, Ordering::SeqCst);
        while self.drain.open_streams.load(Ordering::SeqCst) > 0 {
            sleep(Duration::from_millis(100)).await;
        }
    }
}

#[derive(Default)]
struct Drain {
    draining: AtomicBool,
    open_streams: AtomicUsize,
}

struct OpenStream(Arc<Drain>);

impl OpenStream {
    fn new(drain: &Arc<Drain>) -> Self {
        drain.open_streams.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(drain))
    }
}

impl Drop for OpenStream {
    fn drop(&mut self) {
        self.0.open_streams.fetch_sub(1, Ordering::SeqCst);
    }
}

#[tonic::async_trait]
impl SglangRender for RenderService {
    async fn lower(
        &self,
        request: Request<LowerRequest>,
    ) -> Result<Response<LowerResponse>, Status> {
        if self.drain.draining.load(Ordering::SeqCst) {
            return Err(Status::unavailable("shutting down"));
        }
        let model = Arc::clone(&self.model);
        let request = request.into_inner();
        let generate = spawn_blocking(move || lower(&model, &request))
            .await
            .map_err(|error| Status::internal(error.to_string()))??;
        Ok(Response::new(LowerResponse {
            generate: Some(generate),
        }))
    }

    type RespondStream = ReceiverStream<Result<RespondResponse, Status>>;

    async fn respond(
        &self,
        request: Request<Streaming<RespondRequest>>,
    ) -> Result<Response<Self::RespondStream>, Status> {
        let mut inbound = request.into_inner();
        let Some(respond_request::Message::Start(start)) =
            inbound.message().await?.and_then(|first| first.message)
        else {
            return Err(Status::invalid_argument("the first message must be start"));
        };
        let request = start
            .request
            .ok_or_else(|| Status::invalid_argument("start must carry the lowered request"))?;
        let model = Arc::clone(&self.model);
        let (responder, stream) =
            spawn_blocking(move || responder(&model, &request, &start.input_ids))
                .await
                .map_err(|error| Status::internal(error.to_string()))??;
        let (events, outbound) = mpsc::channel(RESPOND_BUFFER);
        let open = OpenStream::new(&self.drain);
        tokio::spawn(async move {
            relay(responder, stream, inbound, &events).await;
            drop(open);
        });
        Ok(Response::new(ReceiverStream::new(outbound)))
    }
}

type Events = mpsc::Sender<Result<RespondResponse, Status>>;

/// Feed the engine's items to the responder and its client events back, until
/// the caller half-closes; a caller that cancels drops the responder.
async fn relay(
    mut responder: Responder,
    stream: bool,
    mut inbound: Streaming<RespondRequest>,
    events: &Events,
) {
    let mut collected = Vec::new();
    loop {
        let item = match inbound.message().await {
            Ok(Some(RespondRequest {
                message: Some(respond_request::Message::Item(item)),
            })) => item.item,
            Ok(Some(_)) => {
                let error = Status::invalid_argument("expected an engine stream item");
                let _ = events.send(Err(error)).await;
                return;
            }
            Ok(None) => break,
            Err(_) => return,
        };
        let Some(item) = item.map(engine_output) else {
            let _ = events
                .send(Err(Status::invalid_argument("empty engine stream item")))
                .await;
            return;
        };
        if !stream {
            collected.push(item);
            continue;
        }
        let chunks = match responder.stream_data(item) {
            Ok(chunks) => chunks,
            Err(reply) => {
                let _ = events.send(Ok(reply_message(reply))).await;
                return;
            }
        };
        if !send_events(events, chunks, responder.done()).await {
            return;
        }
    }
    if stream {
        let chunks = responder.stream_end();
        send_events(events, chunks, responder.done()).await;
        return;
    }
    let reply = responder
        .unary(collected)
        .map(reply_message)
        .ok_or_else(|| Status::internal("unreadable engine output"));
    let _ = events.send(reply).await;
}

fn engine_output(item: Item) -> Result<GenerateResponse, GenerateStreamError> {
    match item {
        Item::Frame(frame) => Ok(frame),
        Item::Error(error) => Err(error),
    }
}

/// Whether the caller is still listening.
async fn send_events(events: &Events, chunks: Vec<String>, done: bool) -> bool {
    for chunk in chunks {
        let event = RespondResponse {
            message: Some(respond_response::Message::Event(chunk)),
            done,
        };
        if events.send(Ok(event)).await.is_err() {
            return false;
        }
    }
    true
}

fn reply_message(reply: Reply) -> RespondResponse {
    RespondResponse {
        message: Some(respond_response::Message::Reply(proto::Reply {
            status: u32::from(reply.status),
            body: reply.body,
        })),
        done: true,
    }
}
