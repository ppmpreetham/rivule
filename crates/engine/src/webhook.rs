use std::fmt::Display;
use std::num::NonZeroU32;
use std::time::Duration;

use rivule_sink::{Chain, Failure, Hook};
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::notification::Status;

const QUEUE: usize = 1000;
const SHUTDOWN: Duration = Duration::from_secs(5);
const TERMINAL_RETRIES: u32 = 3;

pub struct Webhook {
    url: Box<str>,
    retries: u32,
    queue: Sender<Delivery>,
    stop: oneshot::Sender<()>,
    worker: JoinHandle<()>,
}

struct Delivery {
    status: Status,
    body: Vec<u8>,
    attempts: NonZeroU32,
}

impl Webhook {
    pub fn start(hook: Hook, retries: u32) -> Self {
        let url = hook.target().to_string().into();
        let (queue, waiting) = channel(QUEUE);
        let (stop, stopped) = oneshot::channel();
        let worker = tokio::spawn(deliver(hook, waiting, stopped));
        Self { url, retries, queue, stop, worker }
    }

    pub fn send(&self, status: Status, body: Vec<u8>) {
        let retries =
            if status.is_terminal() { self.retries.max(TERMINAL_RETRIES) } else { self.retries };
        let attempts = NonZeroU32::MIN.saturating_add(retries);
        if self.queue.try_send(Delivery { status, body, attempts }).is_err() {
            tracing::warn!(
                "Dropped snapshot notification {} to {}: delivery queue is full or the channel is closed",
                status.name(),
                self.url
            );
        }
    }

    pub async fn close(self) {
        let Self { queue, stop, mut worker, .. } = self;
        drop(queue);
        let finished = if let Ok(finished) = timeout(SHUTDOWN, &mut worker).await {
            finished
        } else {
            stop.send(()).unwrap_or_default();
            worker.await
        };
        if let Err(error) = finished {
            tracing::warn!(%error, "the HTTP notification delivery stopped");
        }
    }
}

async fn deliver(hook: Hook, mut queue: Receiver<Delivery>, mut stop: oneshot::Receiver<()>) {
    let url = hook.target();
    while let Some(Delivery { status, body, attempts }) = queue.recv().await {
        tokio::select! {
            result = hook.post(body, attempts) => {
                if let Err(failure) = result {
                    failed(&failure, status, url, attempts);
                }
            }
            Ok(()) = &mut stop => {
                tracing::warn!("Interrupted while delivering notification {} to {url}", status.name());
                break;
            }
        }
    }
    let left = queue.len();
    if left > 0 {
        tracing::warn!("{left} queued notifications to {url} were not delivered before shutdown");
    }
}

fn failed(failure: &Failure, status: Status, url: &impl Display, attempts: NonZeroU32) {
    let kind = status.name();
    if status.is_terminal() {
        tracing::error!(
            error = %Chain(failure),
            "Failed to deliver terminal snapshot notification {kind} to {url} after {attempts} attempts"
        );
    } else {
        tracing::warn!(
            "Dropped snapshot notification {kind} to {url} after {attempts} attempts: {}",
            Chain(failure)
        );
    }
}
