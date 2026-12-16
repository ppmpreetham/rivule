use std::env::args;
use std::fs::read_to_string;
use std::io::stderr;

use miette::{IntoDiagnostic, Result, WrapErr, miette};
use pg_walstream::CancellationToken;
use rivule_config::Properties;
use rivule_engine::Engine;
use rivule_postgres::{Config, Connector, Positioned};
use tracing_subscriber::EnvFilter;

#[tokio::main(worker_threads = 1)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .with_writer(stderr)
        .init();
    let path = args().nth(1).ok_or_else(|| miette!("usage: rivule <application.properties>"))?;
    let text = read_to_string(&path).into_diagnostic().wrap_err(path)?;
    let properties = Properties::parse(&text).into_diagnostic()?;
    let config = Config::new(&properties).into_diagnostic()?;
    let stop = CancellationToken::new();
    let signal = stop.child_token();
    ctrlc::set_handler(move || stop.cancel()).into_diagnostic()?;
    let connector = tokio::select! {
        connector = position(&properties, &config) => connector?,
        () = signal.cancelled() => return Ok(()),
    };
    Box::pin(connector.stream(&signal)).await.into_diagnostic()
}

async fn position<'c>(
    properties: &Properties,
    config: &'c Config,
) -> Result<Connector<'c, Positioned>> {
    let engine = Engine::open(properties, Connector::<Positioned>::NAME).await.into_diagnostic()?;
    let connector = Connector::connect(config, engine).await.into_diagnostic()?;
    connector.position().await.into_diagnostic()
}
