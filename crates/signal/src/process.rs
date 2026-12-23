use std::sync::Mutex;

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::{Error, Signal};

#[derive(Debug, Clone)]
pub struct Signaler(UnboundedSender<Signal>);

#[derive(Debug)]
pub struct InProcess {
    signaler: Signaler,
    signals: Mutex<UnboundedReceiver<Signal>>,
}

impl InProcess {
    pub(super) fn new(open: bool) -> Self {
        let (sender, mut receiver) = unbounded_channel();
        if !open {
            receiver.close();
        }
        Self { signaler: Signaler(sender), signals: Mutex::new(receiver) }
    }

    pub(super) const fn signaler(&self) -> &Signaler {
        &self.signaler
    }

    pub(super) fn read(&self) -> Option<Signal> {
        self.signals.lock().ok()?.try_recv().ok()
    }

    pub(super) fn close(&self) {
        if let Ok(mut signals) = self.signals.lock() {
            signals.close();
            while signals.try_recv().is_ok() {}
        }
    }
}

impl Default for InProcess {
    fn default() -> Self {
        Self::new(false)
    }
}

impl Signaler {
    pub fn signal(&self, id: &str, kind: &str, data: &str) -> Result<(), Error> {
        if self.0.is_closed() {
            return Err(Error::Closed);
        }
        match Signal::new(id, kind, data) {
            Ok(signal) => self.0.send(signal).map_err(|_| Error::Closed),
            Err(error) => {
                let cause: &dyn std::error::Error = &error;
                tracing::warn!(
                    error = cause,
                    "Signal '{id}' has been received but the data '{data}' cannot be parsed"
                );
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Error, InProcess};

    #[test]
    fn signals_are_read_one_at_a_time_in_order() {
        let channel = InProcess::new(true);
        channel.signaler().signal("1", "log", r#"{"message":"a"}"#).expect("open");
        channel.signaler().signal("2", "pause-snapshot", "").expect("open");
        let first = channel.read().expect("first");
        assert_eq!((first.id.as_str(), first.kind.as_str()), ("1", "log"));
        let second = channel.read().expect("second");
        assert_eq!((second.id.as_str(), second.kind.as_str()), ("2", "pause-snapshot"));
        assert!(channel.read().is_none());
    }

    #[test]
    fn a_channel_that_is_not_enabled_is_closed() {
        let channel = InProcess::new(false);
        assert!(matches!(channel.signaler().signal("1", "log", "{}"), Err(Error::Closed)));
        assert!(channel.read().is_none());
    }

    #[test]
    fn a_closed_channel_drops_its_queue_and_refuses_signals() {
        let channel = InProcess::new(true);
        channel.signaler().signal("1", "log", "{}").expect("open");
        channel.close();
        assert!(channel.read().is_none());
        assert!(matches!(channel.signaler().signal("2", "log", "{}"), Err(Error::Closed)));
    }

    #[test]
    fn data_that_cannot_be_parsed_is_not_queued() {
        let channel = InProcess::new(true);
        channel.signaler().signal("1", "log", "{").expect("accepted");
        assert!(channel.read().is_none());
    }
}
