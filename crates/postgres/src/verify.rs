use std::error::Error as _;
use std::fmt::{self, Display, Formatter};
use std::iter::successors;
use std::time::Duration;

use rivule_engine::Problems;
use tokio::time::timeout;
use tokio_postgres::error::DbError;

use super::catalog::{self, Usage};
use super::config::Config;
use super::error::Error;

const HOST: &str = "database.hostname";
const SKIPPED: [&str; 3] = ["database.dbname", "slot.name", "plugin.name"];
const READ_ONLY_VERSION: i32 = 13;
const ROLES: &str = "SELECT r.rolcanlogin AS rolcanlogin, r.rolreplication AS rolreplication, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rds_superuser') AS BOOL) IS TRUE AS aws_superuser, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rdsadmin') AS BOOL) IS TRUE AS aws_admin, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rdsrepladmin') AS BOOL) IS TRUE AS aws_repladmin, \
    CAST(array_position(ARRAY(SELECT b.rolname FROM pg_catalog.pg_auth_members m \
    JOIN pg_catalog.pg_roles b ON (m.roleid = b.oid) WHERE m.member = r.oid), 'rds_replication') AS BOOL) IS TRUE AS aws_replication \
    FROM pg_roles r WHERE r.rolname = current_user";

enum Failure {
    Sql(Error),
    ReadOnly,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Sql(error)
    }
}

impl From<tokio_postgres::Error> for Failure {
    fn from(error: tokio_postgres::Error) -> Self {
        Self::Sql(error.into())
    }
}

struct Jdbc<'c>(&'c Config);

impl Display for Jdbc<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let Config { host, port, database, .. } = self.0;
        write!(formatter, "jdbc:postgresql://{host}:{port}/{database}")
    }
}

struct Server<'e>(&'e DbError);

impl Display for Server<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        let error = self.0;
        write!(formatter, "{}: {}", error.severity(), error.message())?;
        let parts = [("Detail", error.detail()), ("Hint", error.hint()), ("Where", error.where_())];
        for (name, part) in parts {
            if let Some(part) = part {
                write!(formatter, "\n  {name}: {part}")?;
            }
        }
        Ok(())
    }
}

struct Cause<'e>(&'e Error);

impl Display for Cause<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        if let Error::Query(error) = self.0
            && let Some(server) = error.as_db_error()
        {
            return Server(server).fmt(formatter);
        }
        write!(formatter, "{}", self.0)?;
        for cause in successors(self.0.source(), |&cause| cause.source()) {
            write!(formatter, ": {cause}")?;
        }
        Ok(())
    }
}

impl Config {
    pub async fn verify(&self, mut problems: Problems) -> Result<(), Error> {
        if !problems.concerns(&SKIPPED) {
            let millis = self.validation_timeout;
            let limit = Duration::from_millis(u64::try_from(millis).unwrap_or_default());
            match timeout(limit, self.test()).await {
                Ok(Ok(())) => {}
                Ok(Err(Failure::Sql(error))) => {
                    let cause: &dyn std::error::Error = &error;
                    tracing::error!(
                        error = cause,
                        "Failed testing connection for {} with user '{}'",
                        Jdbc(self),
                        self.user
                    );
                    let cause = Cause(&error);
                    problems.report(
                        HOST,
                        format_args!("Error while validating connector config: {cause}"),
                    );
                }
                Ok(Err(Failure::ReadOnly)) => {
                    tracing::error!("Operation connection-validation failed");
                    problems.report(
                        HOST,
                        format_args!(
                            "Error during connection validation: io.debezium.DebeziumException: Read only is not supported for version minor to {READ_ONLY_VERSION}"
                        ),
                    );
                }
                Err(_) => {
                    tracing::error!("Operation connection-validation timed out after {millis} ms");
                    problems.report(
                        HOST,
                        format_args!("Connection validation timed out after {millis} ms"),
                    );
                }
            }
        }
        Ok(problems.finish()?)
    }

    async fn test(&self) -> Result<(), Failure> {
        let (client, _shutdown) = catalog::connect(self, Usage::General).await?;
        client.simple_query("SELECT version()").await?;
        tracing::info!(
            "Successfully tested connection for {} with user '{}'",
            Jdbc(self),
            self.user
        );
        let version = "SELECT current_setting('server_version_num')::int4 / 10000";
        let major: i32 = client.query_one(version, &[]).await?.get(0);
        if self.read_only && major < READ_ONLY_VERSION {
            return Err(Failure::ReadOnly);
        }
        let row = client.query_opt(ROLES, &[]).await?;
        let granted = row.is_some_and(|row| {
            row.get::<_, bool>(0) && (1..6).any(|column| row.get::<_, bool>(column))
        });
        if !granted {
            tracing::error!(
                "Postgres roles LOGIN and REPLICATION are not assigned to user: {}",
                self.user
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rivule_config::Properties;
    use rivule_engine::Problems;

    use super::Config;

    #[tokio::test]
    async fn a_bad_option_skips_the_connection_check() -> Result<(), Box<dyn std::error::Error>> {
        let text = "debezium.source.topic.prefix=t\ndebezium.source.database.hostname=127.0.0.1\n\
            debezium.source.database.port=1\ndebezium.source.database.user=u\n\
            debezium.source.database.dbname=d\ndebezium.source.snapshot.delay.ms=-1\n";
        let mut problems = Problems::default();
        let config = Config::read(&mut Properties::parse(text)?, &mut problems)?;
        problems.invalid("plugin.name", "x");
        let text = config.verify(problems).await.err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected The 'plugin.name' value is invalid: x"
            )
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_connection_is_a_problem_of_the_host()
    -> Result<(), Box<dyn std::error::Error>> {
        let text = "debezium.source.topic.prefix=t\ndebezium.source.database.hostname=127.0.0.1\n\
            debezium.source.database.port=1\ndebezium.source.database.user=u\n\
            debezium.source.database.dbname=d\n";
        let config = Config::new(&mut Properties::parse(text)?)?;
        let text = config.verify(Problems::default()).await.err().map(|error| error.to_string());
        let text = text.unwrap_or_default();
        assert!(
            text.starts_with(
                "Connector configuration is not valid. Error while validating connector config: "
            ),
            "{text}"
        );
        Ok(())
    }
}
