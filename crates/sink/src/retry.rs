use std::error::Error;
use std::fmt::{Display, Formatter, Result as Formatted};
use std::iter::successors;
use std::time::Duration;

use tokio::time::error::Elapsed;
use tokio::time::{sleep, timeout};

#[derive(Debug, Clone, Copy)]
pub struct Retry {
    pub attempts: u32,
    pub delay: Duration,
    pub longest: Duration,
    pub factor: f64,
}

pub struct Chain<'a>(pub &'a (dyn Error + 'static));

impl Display for Chain<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Formatted {
        write!(f, "{}", self.0)?;
        successors(self.0.source(), |&error| error.source())
            .try_for_each(|error| write!(f, ": {error}"))
    }
}

pub async fn within<T, E: From<Elapsed>>(
    limit: Duration,
    work: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    timeout(limit, work).await?
}

impl Retry {
    pub const fn constant(attempts: u32, delay: Duration) -> Self {
        Self { attempts, delay, longest: delay, factor: 1.0 }
    }

    pub fn pauses(&self) -> impl Iterator<Item = Duration> + use<> {
        let Self { attempts, delay, longest, factor } = *self;
        let next = move |delay: &Duration| Some(delay.mul_f64(factor).min(longest));
        successors(Some(delay), next).take(attempts.saturating_sub(1) as usize)
    }

    pub async fn run<T, E: Error + 'static>(
        &self,
        mut action: impl AsyncFnMut() -> Result<T, E>,
        is_temporary: impl Fn(&E) -> bool,
    ) -> Result<T, E> {
        let mut pauses = self.pauses().zip(1_u32..);
        loop {
            let error = match action().await {
                Err(error) if is_temporary(&error) => error,
                result => return result,
            };
            let Some((pause, attempt)) = pauses.next() else { return Err(error) };
            tracing::warn!(error = %Chain(&error), attempt, "the sink failed, it is tried again");
            sleep(pause).await;
        }
    }
}
