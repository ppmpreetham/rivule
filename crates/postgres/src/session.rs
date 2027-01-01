use std::fmt::Display;
use std::iter::successors;
use std::mem::replace;
use std::time::Duration;

use pg_walstream::CancellationToken;
use rivule_config::java_int;
use rivule_engine::Engine;
use tokio::time::{Instant, sleep, timeout};

use super::commands::remove;
use super::config::Config;
use super::connector::Connector;
use super::error::Error;
use super::offset::{Kept, Saved};
use super::snapshot::{Carried, interrupted};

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

struct Restarts {
    every: Duration,
    limit: i64,
    next: Option<Instant>,
    failed: i64,
    first: bool,
}

impl Restarts {
    const fn new(config: &Config) -> Self {
        let every = Duration::from_millis(config.restart_wait.get());
        Self { every, limit: config.max_retries, next: None, failed: 0, first: true }
    }

    fn fail(
        &mut self,
        running: bool,
        now: Instant,
        cause: &(dyn std::error::Error + 'static),
    ) -> bool {
        let restarted = !replace(&mut self.first, false);
        if running {
            (self.next, self.failed) = (None, 0);
        } else if restarted {
            self.failed += 1;
            if self.limit != -1 && self.failed >= self.limit {
                tracing::error!(
                    "The maximum number of {} restart retries has been attempted",
                    self.limit
                );
                return false;
            }
            self.failed += 1;
            let limit: &dyn Display = if self.limit == -1 { &"unlimited" } else { &self.limit };
            tracing::warn!("Restart retry {} of {limit} will be attempted", self.failed);
            tracing::warn!(
                error = cause,
                "Failed to restart connector, will re-attempt during next polling."
            );
        } else {
            tracing::warn!(
                error = cause,
                "Failed to start connector, will re-attempt during polling."
            );
        }
        if running || restarted {
            tracing::warn!(
                "Going to restart connector after {} sec. after a retriable exception",
                self.every.as_secs()
            );
        }
        self.next.get_or_insert(now + self.every);
        true
    }

    fn wait(&self, at: Instant) -> Duration {
        if self.next.is_some_and(|next| at >= next) { Duration::ZERO } else { self.every }
    }

    fn elapse(&mut self, now: Instant) {
        let Some(next) = self.next.as_mut().filter(|next| now >= **next) else { return };
        let steps = (now - *next).as_nanos() / self.every.as_nanos().max(1) + 1;
        let ahead = self.every.saturating_mul(u32::try_from(steps).unwrap_or(u32::MAX));
        *next = next.checked_add(ahead).unwrap_or(now + self.every);
    }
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
    result
}

async fn retry(
    config: &Config,
    engine: &mut Engine,
    kept: &mut Kept,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let limit = allowed(config.max_retries);
    let explained = if limit == u32::MAX { "infinity".into() } else { limit.to_string() };
    let (backoff, mut refused) = match config.backoff.checked() {
        Ok(backoff) => (backoff, None),
        Err(refused) => (Backoff::default(), Some(refused)),
    };
    let mut delays = backoff.delays();
    let mut restarts = Restarts::new(config);
    let mut failures = 0_u32;
    loop {
        let (result, running) = Box::pin(attempt(config, engine, kept, stop)).await;
        let error = match result {
            Err(error) if error.is_retriable() => error,
            Err(error) if running && !matches!(error, Error::Engine(_)) => {
                failed(&error);
                return Err(Error::Producer(Box::new(deliver(engine, error).await)));
            }
            Err(error) => return Err(deliver(engine, error).await),
            result => return result,
        };
        if let Some(refused) = refused.take() {
            let cause: &dyn std::error::Error = &error;
            tracing::warn!(error = cause, "the connector failed to start");
            return Err(deliver(engine, refused).await);
        }
        let now = Instant::now();
        if running {
            failed(&error);
        }
        failures = failures.saturating_add(u32::from(running));
        let exhausted = failures > limit;
        if exhausted || !restarts.fail(running, now, &error) {
            save(engine, kept.saved.as_ref()).await;
            let error = deliver(engine, error).await;
            return Err(if !exhausted {
                Error::Restarts(Box::new(error))
            } else if matches!(error, Error::Engine(_)) {
                error
            } else {
                Error::Producer(Box::new(error))
            });
        }
        let delay = match running.then(|| delays.next()).flatten() {
            Some(delay) => {
                let cause: &dyn std::error::Error = &error;
                tracing::info!(
                    error = cause,
                    "Callable failed with retriable exception, will retry later; attempt #{failures} out of {explained}"
                );
                Duration::from_millis(delay)
            }
            None => Duration::ZERO,
        };
        let parked = restarts.wait(now + delay);
        if !parked.is_zero() {
            tracing::info!("Awaiting end of restart backoff period after a retriable error");
        }
        tokio::select! {
            () = sleep(delay + parked) => {}
            () = stop.cancelled() => {
                save(engine, kept.saved.as_ref()).await;
                return Ok(());
            }
        }
        restarts.elapse(Instant::now());
        tracing::info!("Attempting to restart task.");
    }
}

fn failed(error: &Error) {
    let cause: &dyn std::error::Error = error;
    tracing::error!(error = cause, "Producer failure");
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
    if config.drop_slot && replace(&mut kept.replicated, false) {
        remove(config).await;
    }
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
        Some(None) if config.exit_after_snapshot => {
            tracing::info!("Initial snapshot delivered to the sink, stopping the engine");
            Ok(())
        }
        Some(None) => {
            tracing::info!("Streaming is not enabled in current configuration");
            stop.cancelled().await;
            Ok(())
        }
        None => {
            let meters = engine.meters();
            if meters.is_registered() && meters.snapshot.is_running() {
                interrupted(engine, Carried::Fixed(0, None)).await;
            }
            save(engine, kept.saved.as_ref()).await;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Error as Cause;
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{Backoff, Delays, Restarts, allowed};

    fn restarts(limit: i64) -> Restarts {
        let every = Duration::from_secs(10);
        Restarts { every, limit, next: None, failed: 0, first: true }
    }

    fn failed_restarts(limit: i64) -> usize {
        let mut restarts = restarts(limit);
        let now = Instant::now();
        assert!(restarts.fail(false, now, &Cause));
        (0..10).take_while(|_| restarts.fail(false, now, &Cause)).count()
    }

    #[test]
    fn each_failed_restart_is_counted_twice_as_java() {
        assert_eq!(failed_restarts(4), 2);
        assert_eq!(failed_restarts(5), 2);
        assert_eq!(failed_restarts(6), 3);
        assert_eq!(failed_restarts(1), 0);
        assert_eq!(failed_restarts(0), 0);
        assert_eq!(failed_restarts(-2), 0);
        assert_eq!(failed_restarts(-1), 10);
    }

    #[test]
    fn a_started_connector_counts_its_restarts_again() {
        let mut restarts = restarts(3);
        let now = Instant::now();
        assert!(restarts.fail(false, now, &Cause));
        assert!(restarts.fail(false, now, &Cause));
        assert_eq!(restarts.failed, 2);
        assert!(restarts.fail(true, now, &Cause));
        assert_eq!(restarts.failed, 0);
        assert!(restarts.fail(false, now, &Cause));
        assert!(!restarts.fail(false, now, &Cause));
    }

    #[test]
    fn restarts_keep_their_schedule_after_a_failed_restart() {
        let mut restarts = restarts(-1);
        let every = restarts.every;
        let start = Instant::now();
        assert!(restarts.fail(false, start, &Cause));
        assert_eq!(restarts.wait(start), every);
        restarts.elapse(start + every);
        assert_eq!(restarts.next, Some(start + every * 2));
        let slow = start + every * 2 + Duration::from_secs(3);
        assert!(restarts.fail(false, slow, &Cause));
        assert_eq!(restarts.wait(slow), Duration::ZERO);
        restarts.elapse(slow);
        assert_eq!(restarts.next, Some(start + every * 3));
        let quick = slow + Duration::from_secs(1);
        assert!(restarts.fail(false, quick, &Cause));
        assert_eq!(restarts.wait(quick), every);
    }

    #[test]
    fn a_failure_while_running_starts_a_new_schedule() {
        let mut restarts = restarts(-1);
        let start = Instant::now();
        assert!(restarts.fail(false, start, &Cause));
        restarts.elapse(start + restarts.every);
        let later = start + Duration::from_secs(95);
        assert!(restarts.fail(true, later, &Cause));
        assert_eq!(restarts.next, Some(later + restarts.every));
        assert_eq!(restarts.wait(later + Duration::from_millis(300)), restarts.every);
        assert_eq!(restarts.wait(later + restarts.every), Duration::ZERO);
    }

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
    fn retries_other_than_minus_one_below_zero_allow_none() {
        assert_eq!(allowed(-1), u32::MAX);
        assert_eq!(allowed(-2), 0);
        assert_eq!(allowed(3), 3);
    }
}
