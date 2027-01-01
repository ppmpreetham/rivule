use std::pin::pin;
use std::time::Duration;

use pg_walstream::{PgReplicationConnection, PgResult, ReplicationSlotOptions, SlotType};
use tokio::time::{sleep, timeout};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use super::catalog::{self, Usage};
use super::config::Config;
use super::error::Error;
use super::slot::allows_failover;

pub async fn create(
    client: &Client,
    replication: &mut PgReplicationConnection,
    config: &Config,
) -> Result<(String, Option<String>), Error> {
    let failover = config.failover && allows_failover(client).await?;
    let snapshot = Some("export".into());
    let options = ReplicationSlotOptions { snapshot, failover, ..Default::default() };
    let limit = config.slot_command_timeout()?;
    tracing::info!(
        "Creating replication slot with command CREATE_REPLICATION_SLOT \"{}\"  LOGICAL pgoutput {}",
        config.slot,
        if failover { "( FAILOVER )" } else { "" }
    );
    let delay = Duration::from_millis(config.slot_delay);
    let mut tries = 0;
    loop {
        tries += 1;
        let error = match create_once(client, replication, (config, limit), &options).await {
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
    client: &Client,
    replication: &mut PgReplicationConnection,
    (config, limit): (&Config, Option<Duration>),
    options: &ReplicationSlotOptions,
) -> Result<(String, Option<String>), Error> {
    let slot = config.slot.as_str();
    let backend = match limit {
        Some(_) => {
            let found = replication.exec_async("SELECT pg_backend_pid()").await?;
            let pid = found.get_value(0, 0).and_then(|pid| pid.parse::<i32>().ok());
            Some(pid.ok_or(Error::Malformed)?)
        }
        None => None,
    };
    let created = replication.create_replication_slot_with_options_async(
        slot,
        SlotType::Logical,
        Some("pgoutput"),
        options,
    );
    let mut created = pin!(created);
    let Some((limit, pid)) = limit.zip(backend) else { return slot_created(&created.await?) };
    if let Ok(created) = timeout(limit, &mut created).await {
        return slot_created(&created?);
    }
    let query = "SELECT pg_cancel_backend($1)";
    if !client.query_one(query, &[&pid]).await?.get::<_, bool>(0) {
        tracing::warn!("the creation of replication slot '{slot}' could not be cancelled");
    }
    match timeout(limit, created).await {
        Ok(created) => slot_created(&created?),
        Err(_) => Err(Error::SlotStuck(slot.into())),
    }
}

fn slot_created(created: &PgResult) -> Result<(String, Option<String>), Error> {
    let start = created.get_value(0, 1).ok_or(Error::Malformed)?;
    Ok((start, created.get_value(0, 2)))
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

pub fn stream_options<'c>(
    params: &'c str,
    fixed: &[(&'c str, &'c str)],
) -> Vec<(&'c str, &'c str)> {
    let params = params.trim_end_matches(';');
    let pairs = params.split(';').filter(|_| !params.is_empty()).filter_map(|pair| {
        let parsed = pair.trim_end_matches('=').split_once('=');
        let parsed = parsed.filter(|(_, value)| !value.contains('='));
        if parsed.is_none() {
            tracing::warn!("The following STREAM_PARAMS value is invalid: {pair}");
        }
        parsed
    });
    let pairs = pairs.collect::<Vec<_>>();
    let kept = pairs.iter().enumerate().filter(|&(at, (key, _))| {
        !fixed.iter().chain(&pairs[at + 1..]).any(|(name, _)| name == key)
    });
    kept.map(|(_, &pair)| pair).chain(fixed.iter().copied()).collect()
}

#[cfg(test)]
mod tests {
    use super::stream_options;

    const FIXED: [(&str, &str); 2] = [("proto_version", "1"), ("publication_names", "pub")];

    #[test]
    fn stream_params_are_split_like_java() {
        let options = stream_options("a=1;b=2=;c;=d;e=f=g;a=3;proto_version=2;;", &FIXED);
        assert_eq!(options, [("b", "2"), ("", "d"), ("a", "3"), FIXED[0], FIXED[1]]);
        assert_eq!(stream_options(";", &FIXED), FIXED);
        assert_eq!(stream_options("", &FIXED), FIXED);
    }
}
