use std::env::args;
use std::fs::read_to_string;
use std::io::stderr;

use miette::{IntoDiagnostic, Result, WrapErr, miette};
use pg_walstream::CancellationToken;
use rivule_config::Properties;
use rivule_engine::{Engine, Exporter, Meters};
use rivule_postgres::{CONTEXT, Config, NAME, run};
use rustls::crypto::aws_lc_rs;
use tracing_subscriber::EnvFilter;

#[tokio::main(worker_threads = 1)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .with_writer(stderr)
        .init();
    aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| miette!("TLS is already set up"))?;
    let path = args().nth(1).ok_or_else(|| miette!("usage: rivule <application.properties>"))?;
    let text = read_to_string(&path).into_diagnostic().wrap_err(path)?;
    let mut properties = Properties::parse(&text).into_diagnostic()?;
    let config = Config::new(&mut properties).into_diagnostic()?;
    let meters = Meters::open(&properties, CONTEXT).into_diagnostic()?;
    let exporter = Exporter::bind().await.into_diagnostic()?;
    let stop = CancellationToken::new();
    let signal = stop.child_token();
    ctrlc::set_handler(move || stop.cancel()).into_diagnostic()?;
    let work = Box::pin(capture(&properties, &config, meters, &signal));
    match exporter {
        Some(exporter) => tokio::select! {
            finished = work => finished,
            never = exporter.serve(meters) => match never {},
        },
        None => work.await,
    }
}

async fn capture(
    properties: &Properties,
    config: &Config,
    meters: &'static Meters,
    signal: &CancellationToken,
) -> Result<()> {
    let engine = tokio::select! {
        engine = Engine::open(properties, NAME, meters) => engine.into_diagnostic()?,
        () = signal.cancelled() => return Ok(()),
    };
    let finished = run(config, engine, signal).await;
    if !config.shutdown_on_completion && !signal.is_cancelled() {
        match &finished {
            Ok(()) => tracing::info!("Debezium engine completed normally"),
            Err(error) => tracing::error!(%error, "Debezium engine completed with a failure"),
        }
        tracing::warn!(
            "'debezium.shutdown.on.completion' is disabled; the process stays alive after the engine stopped"
        );
        signal.cancelled().await;
    }
    finished.into_diagnostic()
}
