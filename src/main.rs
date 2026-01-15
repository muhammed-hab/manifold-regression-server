use crate::handlers::{get_manifold, get_progress, get_statistics, get_universal_data, get_universal_fig, request_manifold_regression, request_universal_software_data, request_universal_software_fig, AppConfig};
use crate::queue::Queue;
use crate::r_runner::run_r_manifold_regression;
use axum::routing::{get, post};
use axum::Router;
use clap::Parser;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tower_http::cors::{AllowHeaders, AllowMethods, AllowOrigin, CorsLayer};
use tower_http::services::ServeDir;
use crate::run_matlab::{run_universal_software_fig, run_universal_software_results};

mod queue;
mod demographics;
mod r_runner;
mod handlers;
mod run_matlab;
mod window_capture;

#[derive(Parser, Debug)]
#[command(about)]
struct Args {
    /// The number of system threads to use for running the client server. This plus
    /// server_threads should not exceed the number of system cores for best performance.
    #[arg(long)]
    server_threads: usize,

    /// The number of system threads to use for running the manifold regression. This plus
    /// server_threads should not exceed the number of system cores for best performance.
    #[arg(long)]
    r_threads: usize,

    /// The location of RScript.exe, which will run the manifold_script_path.
    #[arg(long)]
    r_script_path: String,

    /// The location of the specially modified manifold regression script.
    #[arg(long)]
    manifold_script_path: String,

    /// The location of the universal software batch service executable.
    #[arg(long)]
    universal_software_batch_service: String,

    /// The number of seconds to keep a result on the server for
    #[arg(long, default_value_t=300)]
    keep_results_for: u64,

    /// The number of seconds to allow the manifold regression script to run for before forcefully
    /// killing.
    #[arg(long, default_value_t=30)]
    manifold_timeout: u64,

    /// The number of seconds to allow the universal software script to run for before forcefully
    /// killing.
    #[arg(long, default_value_t=120)]
    universal_software_timeout: u64,

    /// A password to use for getting the time statistics of the server.
    #[arg(long)]
    auth_id: String,

    /// The host url to bind to
    #[arg(long, default_value="0.0.0.0:400")]
    host: String,

    /// The host to allow CORS from, or "any". If not provided, CORS is not enabled
    #[arg(long)]
    cors: Option<String>,

    /// Files to host at root directory
    #[arg(long)]
    files: Option<String>,

    /// path to SSL certificate. both must be provided to use ssl
    #[arg(long)]
    ssl_cert: Option<String>,
    /// path to SSL Key. both must be provided to use ssl
    #[arg(long)]
    ssl_key: Option<String>,
}

fn main() {
    let args = Args::parse();

    let r_script_path = args.r_script_path.clone();
    let manifold_script_path = args.manifold_script_path.clone();
    let r_timeout = Duration::from_secs(args.manifold_timeout);
    let run_manifold = Box::new(move |demographics| {
        let result = Runtime::new().unwrap().block_on(run_r_manifold_regression(
            &*r_script_path,
            &*manifold_script_path,
            r_timeout,
            demographics
        ));
        result.map_err(|e| e.to_string())
    });

    let universal_software_batch_service = args.universal_software_batch_service.clone();
    let universal_software_batch_service2 = args.universal_software_batch_service.clone();
    let universal_software_timeout = Duration::from_secs(args.universal_software_timeout);
    let run_universal_fig = Box::new(move |data| {
        let result = Runtime::new().unwrap().block_on(run_universal_software_fig(
            &*universal_software_batch_service,
            data,
            universal_software_timeout
        ));
        result.map_err(|e| e.to_string())
    });
    let run_universal_data = Box::new(move |data| {
        let result = Runtime::new().unwrap().block_on(run_universal_software_results(
            &*universal_software_batch_service2,
            data,
            universal_software_timeout
        ));
        result.map_err(|e| e.to_string())
    });

    let queue = Queue::new(
        args.r_threads,
        Duration::from_secs(args.keep_results_for),
        5000
    );

    let cors = CorsLayer::new()
        .allow_origin(match args.cors {
            Some(cors) if cors == "any" => AllowOrigin::any(),
            Some(host) => AllowOrigin::exact(host.parse().unwrap()),
            None => AllowOrigin::default()
        })
        .allow_methods(AllowMethods::any())
        .allow_headers(AllowHeaders::any());

    let api = Router::new()
        .route("/request", post(request_manifold_regression))
        .route("/request_fig", get(request_universal_software_fig))
        .route("/request_data", get(request_universal_software_data))
        .route("/progress", get(get_progress))
        .route("/manifold", get(get_manifold))
        .route("/fig.png", get(get_universal_fig))
        .route("/data.json", get(get_universal_data))
        .route("/stats", get(get_statistics))
        .with_state((queue, Arc::new(AppConfig {
            auth_id: args.auth_id,
            run_manifold,
            run_universal_fig,
            run_universal_data,
        })));

    let app = Router::new().nest("/api", api);
    let app = if let Some(files) = args.files {
        app.fallback_service(ServeDir::new(files))
    } else {
        app
    };
    let app = app.layer(cors);

    Builder::new_multi_thread().worker_threads(args.server_threads).enable_all()
        .build().expect("Failed to create server runtime").block_on(async move {
        let listener = tokio::net::TcpListener::bind(args.host).await.expect("Failed to bind to host");
        axum::serve(listener, app).await.expect("Failed to host server");
    });
}
