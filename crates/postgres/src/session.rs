use std::time::Duration;

use pg_walstream::{CancellationToken, Lsn};
use rivule_engine::Engine;
use tokio::time::{sleep, timeout};

use super::commands::remove;
use super::config::Config;
use super::connector::Connector;
use super::error::Error;
use super::offset::Saved;
use super::snapshot::interrupted;

const SAVE: Duration = Duration::from_secs(5);

pub async fn run(
    config: &Config,
    mut engine: Engine,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let result = retry(config, &mut engine, stop).await;
    config.signals.close();
    engine.close().await;
    if config.drop_slot && config.policy().streams {
        remove(config).await;
    }
    result
}

async fn retry(
    config: &Config,
    engine: &mut Engine,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let wait = Duration::from_millis(config.restart_wait.get());
    let limit = u32::try_from(config.max_retries).unwrap_or(u32::MAX);
    let (mut last, mut retries) = (None, 0);
    loop {
        let before = progress(last.as_ref());
        let error = match Box::pin(attempt(config, engine, &mut last, stop)).await {
            Err(error) if error.is_retriable() => error,
            result => return result,
        };
        retries = if progress(last.as_ref()) == before { retries + 1 } else { 1 };
        if retries > limit {
            save(engine, last.as_ref()).await;
            return Err(error);
        }
        let cause: &dyn std::error::Error = &error;
        tracing::warn!(error = cause, ?wait, "the database connection failed, trying again");
        tokio::select! {
            () = sleep(wait) => {}
            () = stop.cancelled() => {
                save(engine, last.as_ref()).await;
                return Ok(());
            }
        }
    }
}

async fn save(engine: &mut Engine, last: Option<&Saved>) {
    if let Some(offset) = last {
        let saved = timeout(SAVE, engine.commit(offset)).await;
        if !matches!(saved, Ok(Ok(()))) {
            tracing::warn!("the last offset was not saved, some changes are sent again");
        }
    }
}

fn progress(last: Option<&Saved>) -> Option<(Lsn, u64)> {
    last.map(|Saved { offset, .. }| (offset.lsn, offset.events))
}

async fn attempt(
    config: &Config,
    engine: &mut Engine,
    last: &mut Option<Saved>,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let meters = engine.meters();
    let result = Box::pin(work(config, engine, last, stop)).await;
    meters.unregister();
    result
}

async fn work(
    config: &Config,
    engine: &mut Engine,
    last: &mut Option<Saved>,
    stop: &CancellationToken,
) -> Result<(), Error> {
    engine.restart();
    let positioned = async { Connector::connect(config, engine).await?.position(last).await };
    let connector = tokio::select! {
        connector = positioned => Some(connector?),
        () = stop.cancelled() => None,
    };
    match connector {
        Some(Some(connector)) => Box::pin(connector.stream(stop)).await,
        Some(None) if config.exit_after_snapshot => Ok(()),
        Some(None) => {
            tracing::info!("Streaming is not enabled in current configuration");
            stop.cancelled().await;
            Ok(())
        }
        None => {
            let meters = engine.meters();
            if meters.is_registered() && meters.snapshot.is_running() {
                interrupted(engine, false).await;
            }
            save(engine, last.as_ref()).await;
            Ok(())
        }
    }
}
