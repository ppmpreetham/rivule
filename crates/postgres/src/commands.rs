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
    let mut params: Vec<(&str, &str)> = Vec::new();
    for (key, value) in pairs {
        upsert(&mut params, key, value);
    }
    let mut options: Vec<(&str, &str)> = properties(&params).map(|at| params[at]).collect();
    for &(key, value) in fixed {
        upsert(&mut options, key, value);
    }
    let order: Vec<usize> = properties(&options).collect();
    let mut command = format!("START_REPLICATION SLOT \"{slot}\" LOGICAL {from}");
    for (at, &index) in order.iter().enumerate() {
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
const BINS: usize = 16;
const HASH_BITS: u32 = 0x7fff_ffff;

type Node = (u32, usize);

fn upsert<'a>(options: &mut Vec<(&'a str, &'a str)>, key: &'a str, value: &'a str) {
    match options.iter_mut().find(|(name, _)| *name == key) {
        Some(option) => option.1 = value,
        None => options.push((key, value)),
    }
}

fn properties(options: &[(&str, &str)]) -> impl Iterator<Item = usize> {
    let hash = |at: usize| java_hash(options[at].0).unwrap_or_default();
    let stored = concurrent((0..options.len()).map(hash));
    let mut order = JavaOrder::default();
    order.sort(BUCKETS, stored.iter().map(|&at| hash(at)));
    order.into_order().map(move |at| stored[at])
}

fn concurrent(hashes: impl Iterator<Item = i32>) -> Vec<usize> {
    let mut table: Vec<Vec<Node>> = (0..BINS).map(|_| Vec::new()).collect();
    for (at, hash) in hashes.enumerate() {
        let hash = hash.cast_unsigned();
        let spread = (hash ^ hash >> 16) & HASH_BITS;
        let bins = table.len();
        table[spread as usize & (bins - 1)].push((spread, at));
        if at + 1 >= bins - bins / 4 {
            table = transferred(table);
        }
    }
    table.into_iter().flatten().map(|(_, at)| at).collect()
}

fn transferred(table: Vec<Vec<Node>>) -> Vec<Vec<Node>> {
    let bins = table.len();
    let mut next: Vec<Vec<Node>> = (0..bins * 2).map(|_| Vec::new()).collect();
    for (index, bin) in table.into_iter().enumerate() {
        let high = |&(spread, _): &Node| spread as usize & bins != 0;
        let Some(first) = bin.first() else { continue };
        let (mut run, mut bit) = (0, high(first));
        for (at, node) in bin.iter().enumerate().skip(1) {
            if high(node) != bit {
                (run, bit) = (at, high(node));
            }
        }
        for node in bin[..run].iter().rev() {
            next[index + if high(node) { bins } else { 0 }].push(*node);
        }
        next[index + if bit { bins } else { 0 }].extend_from_slice(&bin[run..]);
    }
    next
}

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
    fn many_stream_params_follow_the_resized_java_properties() {
        let fixed = [FIXED[0], FIXED[1], ("messages", "true")];
        let names = |params: &str| {
            let command = start_command("s", Lsn(0), params, &fixed);
            let options = command.split_once(" (").map_or("", |(_, options)| options);
            let names = options.split(", ").filter_map(|option| option.split('"').nth(1));
            names.collect::<Vec<_>>().join(",")
        };
        assert_eq!(
            names("a=1;b=2;c=3;d=4;e=5;f=6;g=7;h=8;i=9;j=10;k=11;l=12;m=13"),
            "a,b,c,d,e,f,g,h,i,j,k,l,m,proto_version,publication_names,messages"
        );
        assert_eq!(
            names(
                "streaming=on;binary=true;origin=any;two_phase=off;x1=1;x2=2;x3=3;x4=4;x5=5;x6=6;x7=7;x8=8;x9=9;y1=1"
            ),
            "x8,x9,origin,two_phase,proto_version,publication_names,streaming,binary,y1,x1,messages,x2,x3,x4,x5,x6,x7"
        );
        assert_eq!(
            names("Aa=1;BB=2;AaAa=3;BBBB=4;AaBB=5;BBAa=6;q=1;r=2;s=3;t=4"),
            "Aa,BB,q,proto_version,publication_names,r,s,t,messages,AaAa,BBBB,AaBB,BBAa"
        );
        assert_eq!(names("a=1;b=2"), "a,proto_version,publication_names,b,messages");
    }

    #[test]
    fn values_are_written_between_quotes_as_they_are() {
        assert_eq!(
            start_command("s", Lsn(0), "k=it's", &[]),
            "START_REPLICATION SLOT \"s\" LOGICAL 0/0 (\"k\" 'it's')"
        );
    }
}
