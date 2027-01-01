use std::pin::pin;
use std::time::Duration;

use pg_walstream::Lsn;
use rivule_core::{JavaOrder, java_hash};
use tokio::time::{sleep, timeout};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use super::catalog::{self, Usage};
use super::config::Config;
use super::error::Error;
use super::replication::{Replication, Rows};
use super::slot::allows_failover;

pub async fn create(
    client: &Client,
    replication: &mut Replication,
    config: &Config,
) -> Result<(String, Option<String>), Error> {
    let failover = config.failover && allows_failover(client).await?;
    let command = format!(
        "CREATE_REPLICATION_SLOT \"{}\"  LOGICAL pgoutput {}",
        config.slot,
        if failover { "( FAILOVER )" } else { "" }
    );
    let limit = config.slot_command_timeout()?;
    tracing::info!("Creating replication slot with command {command}");
    let delay = Duration::from_millis(config.slot_delay);
    let mut tries = 0;
    loop {
        tries += 1;
        let error = match create_once(replication, limit, &command).await {
            Err(error) if error.timed_out() => error,
            created => return created,
        };
        if tries > config.slot_retries {
            return Err(Error::SlotTimeout(Box::new(error)));
        }
        tracing::warn!(
            %error,
            "Creation of replication slot failed; query to create replication slot timed out, please make sure that there are no long running queries on the database. Waiting for {delay:?} and retrying, attempt number {tries} over {}",
            config.slot_retries
        );
        sleep(delay).await;
    }
}

async fn create_once(
    replication: &mut Replication,
    limit: Option<Duration>,
    command: &str,
) -> Result<(String, Option<String>), Error> {
    let key = replication.cancel();
    if limit.is_some() && key.is_none() {
        tracing::debug!(
            "FE=> Can't send cancel request since cancelKey is null. It might be the cancel key is not received yet"
        );
    }
    let cancel = limit.zip(key);
    let created = replication.query(command);
    let mut created = pin!(created);
    let Some((limit, cancel)) = cancel else { return slot_created(&created.await?) };
    if let Ok(created) = timeout(limit, &mut created).await {
        return slot_created(&created?);
    }
    cancel.send().await;
    slot_created(&created.await?)
}

fn slot_created(created: &Rows) -> Result<(String, Option<String>), Error> {
    let start = created.value(0, 1).ok_or(Error::Malformed)?;
    Ok((start.to_owned(), created.value(0, 2).map(str::to_owned)))
}

pub async fn remove(config: &Config) {
    let slot = config.slot.as_str();
    let client = match catalog::connect(config, Usage::DropSlot).await {
        Ok((client, _)) => client,
        Err(error) => {
            let cause: &dyn std::error::Error = &error;
            tracing::error!(error = cause, "Unexpected error while dropping replication slot");
            return;
        }
    };
    for attempt in 1..=DROP_ATTEMPTS {
        let query = "SELECT pg_drop_replication_slot($1)";
        let Err(error) = client.execute(query, &[&slot]).await else { return };
        match error.code() {
            Some(&SqlState::OBJECT_IN_USE) if attempt < DROP_ATTEMPTS => {
                tracing::debug!("Cannot drop replication slot '{slot}' because it's still in use");
            }
            Some(&SqlState::OBJECT_IN_USE) => {
                tracing::warn!("Cannot drop replication slot '{slot}' because it's still in use");
                return;
            }
            Some(&SqlState::UNDEFINED_OBJECT) => {
                tracing::debug!("Replication slot {slot} has already been dropped");
                return;
            }
            _ => {
                let cause: &dyn std::error::Error = &error;
                tracing::error!(
                    error = cause,
                    "Unexpected error while attempting to drop replication slot"
                );
                return;
            }
        }
        sleep(Duration::from_secs(1)).await;
    }
}

const DROP_ATTEMPTS: u32 = 3;

pub fn start_command(slot: &str, from: Lsn, params: &str, fixed: &[(&str, &str)]) -> String {
    let params = params.trim_end_matches(';');
    let pairs = params.split(';').filter(|_| !params.is_empty()).filter_map(|pair| {
        let parsed = pair.trim_end_matches('=').split_once('=');
        let parsed = parsed.filter(|(_, value)| !value.contains('='));
        if parsed.is_none() {
            tracing::warn!("The following STREAM_PARAMS value is invalid: {pair}");
        }
        parsed
    });
    let mut options: Vec<(&str, &str)> = Vec::new();
    for (key, value) in pairs.chain(fixed.iter().copied()) {
        match options.iter_mut().find(|(name, _)| *name == key) {
            Some(option) => option.1 = value,
            None => options.push((key, value)),
        }
    }
    let mut order = JavaOrder::default();
    order.sort(BUCKETS, options.iter().map(|(key, _)| java_hash(key).unwrap_or_default()));
    let mut command = format!("START_REPLICATION SLOT \"{slot}\" LOGICAL {from}");
    for (at, index) in order.order().enumerate() {
        let (key, value) = options[index];
        let separator = if at == 0 { " (" } else { ", " };
        for part in [separator, "\"", key, "\" '", value, "'"] {
            command.push_str(part);
        }
    }
    if !options.is_empty() {
        command.push(')');
    }
    command
}

const BUCKETS: u32 = 16;

#[cfg(test)]
mod tests {
    use pg_walstream::Lsn;

    use super::start_command;

    const FIXED: [(&str, &str); 2] = [("proto_version", "1"), ("publication_names", "pub")];

    #[test]
    fn stream_params_are_split_and_ordered_like_java_properties() {
        let command = start_command(
            "s",
            Lsn(0x1_0000_00a0),
            "a=1;b=2=;c;=d;e=f=g;a=3;proto_version=2;;",
            &FIXED,
        );
        assert_eq!(
            command,
            "START_REPLICATION SLOT \"s\" LOGICAL 1/A0 (\"\" 'd', \"a\" '3', \"proto_version\" '1', \"publication_names\" 'pub', \"b\" '2')"
        );
        let fixed = [FIXED[0], ("publication_names", "p"), ("messages", "true")];
        assert_eq!(
            start_command("s", Lsn(0), "streaming=on;binary=true", &fixed),
            "START_REPLICATION SLOT \"s\" LOGICAL 0/0 (\"proto_version\" '1', \"publication_names\" 'p', \"streaming\" 'on', \"binary\" 'true', \"messages\" 'true')"
        );
        assert_eq!(
            start_command("s", Lsn(0), ";", &FIXED),
            "START_REPLICATION SLOT \"s\" LOGICAL 0/0 (\"proto_version\" '1', \"publication_names\" 'pub')"
        );
    }

    #[test]
    fn values_are_written_between_quotes_as_they_are() {
        assert_eq!(
            start_command("s", Lsn(0), "k=it's", &[]),
            "START_REPLICATION SLOT \"s\" LOGICAL 0/0 (\"k\" 'it's')"
        );
    }
}
