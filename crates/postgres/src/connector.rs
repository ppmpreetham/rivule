use pg_walstream::PgReplicationConnection;
use rivule_engine::Engine;
use tokio_postgres::Client;

use super::catalog::{self, Catalog};
use super::config::{Config, Filters, SESSION_OPTIONS};
use super::error::Error;
use super::offset::Offset;
use super::source::Source;

pub struct Connector<'c, S> {
    pub(super) config: &'c Config,
    pub(super) filters: Filters,
    pub(super) client: Client,
    pub(super) replication: PgReplicationConnection,
    pub(super) engine: Engine,
    pub(super) state: S,
}

pub struct Connected(());

pub struct Positioned {
    pub(super) offset: Offset,
    pub(super) saved: Offset,
}

impl<'c> Connector<'c, Connected> {
    pub async fn connect(config: &'c Config, engine: Engine) -> Result<Self, Error> {
        let filters = config.filters()?;
        let client = catalog::connect(config).await?;
        catalog::ensure_publication(&client, config, &filters).await?;
        let replication = PgReplicationConnection::connect_async(&conninfo(config)).await?;
        Ok(Self { config, filters, client, replication, engine, state: Connected(()) })
    }
}

impl<S> Connector<'_, S> {
    pub const NAME: &'static str = Source::CONNECTOR;

    pub(super) const fn catalog(&mut self) -> Catalog<'_> {
        Catalog {
            client: &self.client,
            config: self.config,
            filters: &self.filters,
            engine: &mut self.engine,
        }
    }
}

fn conninfo(config: &Config) -> String {
    let quote = |value: &str| value.replace('\'', "''");
    let files = [
        ("sslrootcert", &config.root_certificate),
        ("sslcert", &config.certificate),
        ("sslkey", &config.private_key),
    ];
    let files = files.into_iter().filter_map(|(name, path)| Some((name, path.as_deref()?)));
    let start = format!(
        "host='{}' port={} user='{}' password='{}' dbname='{}' sslmode={} \
         replication=database options='{SESSION_OPTIONS}'",
        quote(&config.host),
        config.port,
        quote(&config.user),
        quote(&config.password),
        quote(&config.database),
        config.tls.name(),
    );
    files.fold(start, |text, (name, path)| format!("{text} {name}='{}'", quote(path)))
}
