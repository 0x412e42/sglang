use std::fs::{self, Permissions};
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::path::Path;
use std::time::Duration;

use sglang_render::model::Model;
use sglang_render::model::args::Args;
use sglang_render::proto::sglang_render_server::SglangRenderServer;
use sglang_render::service::RenderService;
use tokio::net::{TcpListener, UnixListener};
use tokio::signal::ctrl_c;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio_stream::wrappers::{TcpListenerStream, UnixListenerStream};
use tonic::transport::{self, Server};
use tonic_health::pb::health_server::{Health, HealthServer};
use tonic_health::server::{HealthReporter, health_reporter};
use tracing::info;

type Render = SglangRenderServer<RenderService>;

pub async fn run(args: Args) -> Result<(), String> {
    let model_args = args.model;
    let model = spawn_blocking(move || Model::load(&model_args))
        .await
        .map_err(|error| error.to_string())??;
    info!(fingerprint = %model.fingerprint, "model loaded");
    let ttl = Duration::from_secs(args.handle_ttl_secs);
    let service = RenderService::new(model, ttl, args.max_handles);
    service.spawn_sweeper(ttl.min(Duration::from_secs(1)));

    let (health, health_service) = health_reporter();
    let listener = bind(&args.uds)?;
    let probes = match args.health_port {
        Some(port) => Some(ProbeServer::start(port, health_service.clone()).await?),
        None => None,
    };
    health.set_serving::<Render>().await;
    info!(uds = %args.uds.display(), health_port = ?args.health_port, "serving");

    let render = Render::new(service.clone())
        .max_decoding_message_size(args.max_message_bytes)
        .max_encoding_message_size(args.max_message_bytes);
    let served = Server::builder()
        .add_service(health_service)
        .add_service(render)
        .serve_with_incoming_shutdown(UnixListenerStream::new(listener), drain(health, service))
        .await;
    let _ = fs::remove_file(&args.uds);
    if let Some(probes) = probes {
        probes.stop().await?;
    }
    served.map_err(|error| error.to_string())
}

/// # Errors
/// A file at `path` that is not a socket is never replaced.
fn bind(path: &Path) -> Result<UnixListener, String> {
    if let Ok(metadata) = fs::symlink_metadata(path) {
        if !metadata.file_type().is_socket() {
            return Err(format!("{} exists and is not a socket", path.display()));
        }
        fs::remove_file(path).map_err(|error| format!("{}: {error}", path.display()))?;
    }
    let listener =
        UnixListener::bind(path).map_err(|error| format!("bind {}: {error}", path.display()))?;
    fs::set_permissions(path, Permissions::from_mode(0o660))
        .map_err(|error| format!("chmod {}: {error}", path.display()))?;
    Ok(listener)
}

async fn drain(health: HealthReporter, service: RenderService) {
    terminated().await;
    info!("draining");
    health.set_not_serving::<Render>().await;
    service.drain().await;
}

async fn terminated() {
    let mut sigterm = signal(SignalKind::terminate()).expect("install the SIGTERM handler");
    tokio::select! {
        _ = sigterm.recv() => {}
        _ = ctrl_c() => {}
    }
}

/// Shares the socket's health statuses, so a drain reports NOT_SERVING here too.
struct ProbeServer {
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), transport::Error>>,
}

impl ProbeServer {
    async fn start<H: Health>(port: u16, health: HealthServer<H>) -> Result<Self, String> {
        let address = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
        let listener = TcpListener::bind(address)
            .await
            .map_err(|error| format!("bind {address}: {error}"))?;
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(
            Server::builder()
                .add_service(health)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                }),
        );
        Ok(Self { stop, task })
    }

    async fn stop(self) -> Result<(), String> {
        let _ = self.stop.send(());
        self.task
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())
    }
}
