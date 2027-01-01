use std::sync::Mutex;

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use super::{Error, Signal};

#[derive(Debug, Clone)]
pub struct Signaler(UnboundedSender<Sent>);

#[derive(Debug)]
struct Sent {
    id: Box<str>,
    kind: Box<str>,
    data: Box<str>,
}

#[derive(Debug)]
pub struct InProcess {
    signaler: Signaler,
    signals: Mutex<UnboundedReceiver<Sent>>,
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
        let Sent { id, kind, data } = self.signals.lock().ok()?.try_recv().ok()?;
        match Signal::new(&*id, &kind, &data) {
            Ok(signal) => Some(signal),
            Err(_) if !Signal::known(&kind) => {
                tracing::warn!(
                    "Signal '{id}' has been received but the type '{kind}' is not recognized"
                );
                None
            }
            Err(error) => {
                let cause: &dyn std::error::Error = &error;
                tracing::warn!(
                    error = cause,
                    "Signal '{id}' has been received but the data '{data}' cannot be parsed"
                );
                None
            }
        }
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
        let sent = Sent { id: id.into(), kind: kind.into(), data: data.into() };
        self.0.send(sent).map_err(|_| Error::Closed)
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
        assert_eq!((first.id(), first.kind.as_str()), ("1", "log"));
        let second = channel.read().expect("second");
        assert_eq!((second.id(), second.kind.as_str()), ("2", "pause-snapshot"));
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
    fn data_is_parsed_when_read_after_the_type_is_checked() {
        let channel = InProcess::new(true);
        channel.signaler().signal("1", "log", "{").expect("accepted");
        channel.signaler().signal("2", "custom", "{").expect("accepted");
        channel.signaler().signal("3", "custom", "{}").expect("accepted");
        channel.signaler().signal("4", "log", r#"{"message":"a"}"#).expect("accepted");
        assert!(channel.read().is_none());
        assert!(channel.read().is_none());
        assert_eq!(channel.read().expect("unknown types pass").kind, "custom");
        assert_eq!(channel.read().expect("parsed").id(), "4");
        assert!(channel.read().is_none());
    }
}
