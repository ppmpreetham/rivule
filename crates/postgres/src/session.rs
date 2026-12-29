use std::iter::successors;
use std::time::Duration;

use pg_walstream::{CancellationToken, Lsn};
use rivule_config::java_int;
use rivule_engine::Engine;
use tokio::time::{sleep, timeout};

use super::commands::remove;
use super::config::Config;
use super::connector::Connector;
use super::error::Error;
use super::offset::{Kept, Saved};
use super::snapshot::interrupted;

const SAVE: Duration = Duration::from_secs(5);
const INITIAL: (&str, u16) = ("errors.retry.delay.initial.ms", 300);
const MAX: (&str, u16) = ("errors.retry.delay.max.ms", 10_000);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backoff {
    initial: u64,
    max: u64,
}

impl Default for Backoff {
    fn default() -> Self {
        Self { initial: INITIAL.1.into(), max: MAX.1.into() }
    }
}

impl Backoff {
    pub fn new(initial: Option<&str>, max: Option<&str>) -> Result<Self, &'static str> {
        let read = |text: Option<&str>, (key, default): (&str, u16)| {
            let default = i32::from(default);
            text.map_or(default, |text| {
                java_int(text).unwrap_or_else(|| {
                    tracing::warn!("'{key}' is not an integer, the default {default} is used");
                    default
                })
            })
        };
        let initial = u64::try_from(read(initial, INITIAL)).ok().filter(|&millis| millis > 0);
        let initial = initial.ok_or("Initial delay must be positive")?;
        let max = u64::try_from(read(max, MAX)).ok().filter(|&millis| millis > initial);
        let max = max.ok_or("Maximum delay must be greater than initial delay")?;
        Ok(Self { initial, max })
    }

    fn delays(self) -> impl Iterator<Item = u64> {
        successors(Some(self.initial), move |&delay| Some(delay.saturating_mul(2).min(self.max)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delays(Result<Backoff, &'static str>);

impl Default for Delays {
    fn default() -> Self {
        Self(Ok(Backoff::default()))
    }
}

impl Delays {
    pub fn read(initial: Option<&str>, max: Option<&str>) -> Self {
        Self(Backoff::new(initial, max))
    }

    pub fn checked(self) -> Result<Backoff, Error> {
        self.0.map_err(Error::Backoff)
    }
}

const fn pause(delay: u64, wait: u64) -> Duration {
    Duration::from_millis(if delay >= wait { delay } else { delay.saturating_add(wait) })
}

fn allowed(max_retries: i64) -> u32 {
    match max_retries {
        -1 => u32::MAX,
        retries => u32::try_from(retries).unwrap_or(0),
    }
}

pub async fn run(
    config: &Config,
    mut engine: Engine,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let mut kept = Kept::default();
    let result = retry(config, &mut engine, &mut kept, stop).await;
    config.signals.close();
    engine.close().await;
    if config.drop_slot && kept.replicated {
        remove(config).await;
    }
    result
}

async fn retry(
    config: &Config,
    engine: &mut Engine,
    kept: &mut Kept,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let wait = config.restart_wait.get();
    let limit = allowed(config.max_retries);
    let explained = if limit == u32::MAX { "infinity".into() } else { limit.to_string() };
    let (backoff, mut refused) = match config.backoff.checked() {
        Ok(backoff) => (backoff, None),
        Err(refused) => (Backoff::default(), Some(refused)),
    };
    let mut delays = backoff.delays();
    let (mut retries, mut failures) = (0, 0_u32);
    loop {
        let before = progress(kept.saved.as_ref());
        let (result, running) = Box::pin(attempt(config, engine, kept, stop)).await;
        let error = match result {
            Err(error) if error.is_retriable() => error,
            Err(error) => return Err(deliver(engine, error).await),
            result => return result,
        };
        if let Some(refused) = refused.take() {
            let cause: &dyn std::error::Error = &error;
            tracing::warn!(error = cause, "the connector failed to start");
            return Err(deliver(engine, refused).await);
        }
        retries = if progress(kept.saved.as_ref()) == before { retries + 1 } else { 1 };
        failures = failures.saturating_add(u32::from(running));
        if retries > limit || failures > limit {
            save(engine, kept.saved.as_ref()).await;
            return Err(deliver(engine, error).await);
        }
        let cause: &dyn std::error::Error = &error;
        let wait = match running.then(|| delays.next()).flatten() {
            Some(delay) => {
                tracing::info!(
                    error = cause,
                    "Callable failed with retriable exception, will retry later; attempt #{failures} out of {explained}"
                );
                pause(delay, wait)
            }
            None => Duration::from_millis(wait),
        };
        tracing::warn!(error = cause, ?wait, "the database connection failed, trying again");
        tokio::select! {
            () = sleep(wait) => {}
            () = stop.cancelled() => {
                save(engine, kept.saved.as_ref()).await;
                return Ok(());
            }
        }
    }
}

async fn deliver(engine: &mut Engine, error: Error) -> Error {
    if !matches!(error, Error::Engine(rivule_engine::Error::Sink(_))) {
        let written = timeout(SAVE, engine.flush()).await;
        if !matches!(written, Ok(Ok(()))) {
            tracing::warn!("the changes read before the failure were not written");
        }
    }
    error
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
    kept: &mut Kept,
    stop: &CancellationToken,
) -> (Result<(), Error>, bool) {
    let meters = engine.meters();
    let result = Box::pin(work(config, engine, kept, stop)).await;
    let running = meters.is_registered();
    meters.unregister();
    (result, running)
}

async fn work(
    config: &Config,
    engine: &mut Engine,
    kept: &mut Kept,
    stop: &CancellationToken,
) -> Result<(), Error> {
    engine.restart();
    let positioned = async { Connector::connect(config, engine).await?.position(kept).await };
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
            save(engine, kept.saved.as_ref()).await;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Backoff, Delays, allowed, pause};

    #[test]
    fn delays_double_up_to_the_maximum_as_java_exponential_delay() {
        let delays = Backoff::default().delays().take(8).collect::<Vec<_>>();
        assert_eq!(delays, [300, 600, 1200, 2400, 4800, 9600, 10_000, 10_000]);
        let odd = Backoff::new(Some("7"), Some("20")).expect("backoff");
        assert_eq!(odd.delays().take(4).collect::<Vec<_>>(), [7, 14, 20, 20]);
    }

    #[test]
    fn delays_are_checked_as_java_exponential_delay() {
        let positive = Err("Initial delay must be positive");
        assert_eq!(Backoff::new(Some("0"), None), positive);
        assert_eq!(Backoff::new(Some("-5"), Some("10")), positive);
        let greater = Err("Maximum delay must be greater than initial delay");
        assert_eq!(Backoff::new(Some("10000"), None), greater);
        assert_eq!(Backoff::new(Some("20000"), Some("-1")), greater);
        assert_eq!(Backoff::new(Some(" 5"), Some("x")), Ok(Backoff::default()));
        assert_eq!(Backoff::new(Some("+5"), None), Ok(Backoff { initial: 5, max: 10_000 }));
    }

    #[test]
    fn refused_delays_are_raised_only_when_checked() {
        let refused = Delays::read(Some("0"), None).checked().err().map(|error| error.to_string());
        assert_eq!(refused.as_deref(), Some("Initial delay must be positive"));
        assert_eq!(
            Delays::read(Some("7"), Some("20")).checked().ok(),
            Backoff::new(Some("7"), Some("20")).ok()
        );
    }

    #[test]
    fn the_restart_wait_follows_a_delay_shorter_than_it() {
        assert_eq!(pause(300, 10_000), Duration::from_millis(10_300));
        assert_eq!(pause(10_000, 10_000), Duration::from_millis(10_000));
        assert_eq!(pause(800, 500), Duration::from_millis(800));
    }

    #[test]
    fn retries_other_than_minus_one_below_zero_allow_none() {
        assert_eq!(allowed(-1), u32::MAX);
        assert_eq!(allowed(-2), 0);
        assert_eq!(allowed(3), 3);
    }
}
