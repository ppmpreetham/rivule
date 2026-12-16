use std::time::Duration;

use pg_walstream::{CancellationToken, Lsn};
use rivule_engine::Engine;
use tokio::time::{sleep, timeout};

use super::config::Config;
use super::connector::Connector;
use super::error::Error;
use super::offset::Offset;

const SAVE: Duration = Duration::from_secs(5);

pub async fn run(
    config: &Config,
    mut engine: Engine,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let wait = Duration::from_millis(config.restart_wait.get());
    let limit = u32::try_from(config.max_retries).unwrap_or(u32::MAX);
    let (mut last, mut retries) = (None, 0);
    loop {
        let before = progress(last);
        let error = match Box::pin(attempt(config, &mut engine, &mut last, stop)).await {
            Err(error) if error.is_retriable() => error,
            result => return result,
        };
        retries = if progress(last) == before { retries + 1 } else { 1 };
        if retries > limit {
            save(&mut engine, last).await;
            return Err(error);
        }
        let cause: &dyn std::error::Error = &error;
        tracing::warn!(error = cause, ?wait, "the database connection failed, trying again");
        tokio::select! {
            () = sleep(wait) => {}
            () = stop.cancelled() => {
                save(&mut engine, last).await;
                return Ok(());
            }
        }
    }
}

async fn save(engine: &mut Engine, last: Option<Offset>) {
    if let Some(offset) = last {
        let saved = timeout(SAVE, engine.commit(&offset)).await;
        if !matches!(saved, Ok(Ok(()))) {
            tracing::warn!("the last offset was not saved, some changes are sent again");
        }
    }
}

fn progress(last: Option<Offset>) -> Option<(Lsn, u64)> {
    last.map(|offset| (offset.lsn, offset.events))
}

async fn attempt(
    config: &Config,
    engine: &mut Engine,
    last: &mut Option<Offset>,
    stop: &CancellationToken,
) -> Result<(), Error> {
    engine.restart();
    let positioned = async { Connector::connect(config, engine).await?.position(last).await };
    let connector = tokio::select! {
        connector = positioned => Some(connector?),
        () = stop.cancelled() => None,
    };
    match connector {
        Some(Some(connector)) => connector.stream(stop, last).await,
        Some(None) => Ok(()),
        None => {
            save(engine, *last).await;
            Ok(())
        }
    }
}
