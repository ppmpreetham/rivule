use std::env::args;
use std::fs::read_to_string;
use std::io::{BufWriter, Stdout, stderr, stdout};

use miette::{IntoDiagnostic, Result, WrapErr};
use pg_walstream::CancellationToken;
use rivule_postgres::{Config, Connector, Positioned};
use tracing_subscriber::EnvFilter;

#[tokio::main(worker_threads = 1)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .with_writer(stderr)
        .init();
    let path = args().nth(1).ok_or_else(|| miette::miette!("usage: rivule <config.properties>"))?;
    let properties = read_to_string(&path).into_diagnostic().wrap_err(path)?;
    let config = Config::parse(&properties).into_diagnostic()?;
    let stop = CancellationToken::new();
    let signal = stop.child_token();
    ctrlc::set_handler(move || stop.cancel()).into_diagnostic()?;
    let connector = tokio::select! {
        connector = position(&config) => connector?,
        () = signal.cancelled() => return Ok(()),
    };
    connector.stream(&signal).await.into_diagnostic()
}

async fn position(config: &Config) -> Result<Connector<'_, BufWriter<Stdout>, Positioned>> {
    let connector = Connector::connect(config, BufWriter::new(stdout())).await.into_diagnostic()?;
    connector.position().await.into_diagnostic()
}
