use std::error::Error as StdError;
use std::fmt::Display;

use rivule_core::{JavaOrder, java_compare, java_hash};

use super::Error;

const BUCKETS: u32 = 256;
const PREFIX: &str = "Connector configuration is not valid.";
const FIELDS: [&str; 144] = [
    "database.hostname",
    "database.port",
    "database.user",
    "database.password",
    "database.dbname",
    "database.query.timeout.ms",
    "skip.messages.without.change",
    "database.initial.statements",
    "database.tcpKeepAlive",
    "topic.prefix",
    "topic.naming.strategy",
    "tombstones.on.delete",
    "binary.handling.mode",
    "schema.name.adjustment.mode",
    "field.name.adjustment.mode",
    "event.converting.failure.handling.mode",
    "decimal.handling.mode",
    "time.precision.mode",
    "include.schema.comments",
    "hstore.handling.mode",
    "interval.handling.mode",
    "message.prefix.include.list",
    "message.prefix.exclude.list",
    "publish.via.partition.root",
    "lsn.flush.mode",
    "flush.lsn.source",
    "unavailable.value.placeholder",
    "skipped.operations",
    "provide.transaction.metadata",
    "converters",
    "post.processors",
    "incremental.snapshot.allow.schema.changes",
    "signal.data.collection",
    "signal.data.collection.validation.enabled",
    "signal.enabled.channels",
    "notification.enabled.channels",
    "notification.sink.topic.name",
    "notification.http.url",
    "notification.http.timeout.ms",
    "notification.http.retries",
    "notification.http.allow.private.networks",
    "notification.http.authorization",
    "transaction.metadata.factory",
    "message.key.columns",
    "column.mask.hash.([^.]+).with.salt.(.+)",
    "column.mask.with.(d+).chars",
    "column.truncate.to.(d+).chars",
    "column.propagate.source.type",
    "datatype.propagate.source.type",
    "memory.management.schemas.class",
    "memory.management.tables.class",
    "schema.refresh.mode",
    "include.unknown.datatypes",
    "sourceinfo.struct.maker",
    "snapshot.delay.ms",
    "snapshot.fetch.size",
    "snapshot.include.collection.list",
    "snapshot.mode.custom.name",
    "snapshot.mode.configuration.based.snapshot.data",
    "snapshot.mode.configuration.based.snapshot.schema",
    "snapshot.mode.configuration.based.start.stream",
    "snapshot.mode.configuration.based.snapshot.on.schema.error",
    "snapshot.mode.configuration.based.snapshot.on.data.error",
    "snapshot.max.threads",
    "snapshot.max.threads.multiplier",
    "legacy.snapshot.max.threads",
    "streaming.delay.ms",
    "query.fetch.size",
    "incremental.snapshot.watermarking.strategy",
    "snapshot.lock.timeout.ms",
    "snapshot.select.statement.overrides",
    "internal.snapshot.scan.all.columns.force",
    "snapshot.tables.order.by.row.count",
    "snapshot.mode",
    "snapshot.isolation.mode",
    "snapshot.query.mode",
    "snapshot.query.mode.custom.name",
    "snapshot.locking.mode",
    "snapshot.locking.mode.custom.name",
    "incremental.snapshot.chunk.size",
    "retriable.restart.connector.wait.ms",
    "max.queue.size",
    "max.batch.size",
    "poll.interval.ms",
    "max.queue.size.in.bytes",
    "event.processing.failure.handling.mode",
    "errors.max.retries",
    "internal.log.position.check.enable",
    "internal.advanced.metrics.enable",
    "connection.validation.timeout.ms",
    "executor.shutdown.timeout.ms",
    "openlineage.integration.enabled",
    "openlineage.integration.config.file.path",
    "openlineage.integration.job.namespace",
    "openlineage.integration.job.description",
    "openlineage.integration.job.tags",
    "openlineage.integration.job.owners",
    "openlineage.integration.dataset.kafka.bootstrap.servers",
    "extended.headers.enabled",
    "guardrail.collections.max",
    "guardrail.collections.limit.action",
    "custom.sanitize.pattern",
    "signal.emit.failure.max.retries",
    "signal.emit.failure.backoff.ms",
    "statistics.metrics.enabled",
    "internal.offset.activity.monitor.interval.ms",
    "custom.metric.tags",
    "internal.signal.synchronous.batch.size",
    "internal.signal.processor.semaphore.wait.ms",
    "heartbeat.interval.ms",
    "heartbeat.topics.prefix",
    "signal.poll.interval.ms",
    "heartbeat.action.query",
    "table.include.list",
    "table.exclude.list",
    "table.ignore.builtin",
    "column.exclude.list",
    "column.include.list",
    "schema.include.list",
    "schema.exclude.list",
    "database.include.list",
    "database.exclude.list",
    "table.filter.excluded.cache.size",
    "database.sslmode",
    "database.sslcert",
    "database.sslkey",
    "database.sslpassword",
    "database.sslrootcert",
    "database.sslfactory",
    "plugin.name",
    "slot.name",
    "publication.name",
    "publication.autocreate.mode",
    "replica.identity.autoset.values",
    "slot.drop.on.stop",
    "slot.failover",
    "slot.stream.params",
    "slot.max.retries",
    "slot.retry.delay.ms",
    "status.update.interval.ms",
    "lsn.flush.timeout.ms",
    "lsn.flush.timeout.action",
    "xmin.fetch.interval.ms",
    "database.shutdown.drain.timeout.ms",
];

type Refusal = Box<dyn StdError + Send + Sync>;

#[derive(Debug, Default)]
pub struct Problems {
    found: Vec<(&'static str, String)>,
    refused: Option<Refusal>,
}

impl Problems {
    pub fn report(&mut self, field: &'static str, problem: impl Display) {
        self.found.push((field, problem.to_string()));
    }

    pub fn refuse(&mut self, refusal: impl Into<Refusal>) {
        self.refused.get_or_insert_with(|| refusal.into());
    }

    pub fn invalid(&mut self, field: &'static str, problem: &str) {
        self.report(field, format_args!("The '{field}' value is invalid: {problem}"));
    }

    pub fn check<T, E: Display>(
        &mut self,
        field: &'static str,
        checked: Result<T, E>,
    ) -> Option<T> {
        checked.map_err(|problem| self.report(field, problem)).ok()
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.found.is_empty()
    }

    pub fn finish(self) -> Result<(), Error> {
        let Self { mut found, refused } = self;
        if found.is_empty() {
            return refused.map_or(Ok(()), |refusal| Err(Error::Refused(refusal)));
        }
        let rank = |field| FIELDS.iter().position(|known| *known == field).unwrap_or(FIELDS.len());
        found.sort_by_key(|(field, _)| rank(*field));
        let mut order = JavaOrder::default();
        let hashes = found.iter().map(|(field, _)| java_hash(field).unwrap_or_default());
        order.sort_by(BUCKETS, hashes, |left, right| java_compare(found[left].0, found[right].0));
        let mut text = String::from(PREFIX);
        for at in order.order() {
            text.push(' ');
            text.push_str(&found[at].1);
        }
        Err(Error::Invalid(text.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::Problems;

    #[test]
    fn problems_join_in_java_hash_map_order() {
        let mut problems = Problems::default();
        problems.invalid("notification.http.retries", "An non-negative integer is expected");
        problems.report("database.hostname", "Error while validating connector config: x");
        problems.invalid("snapshot.delay.ms", "A non-negative long value is expected");
        assert!(!problems.is_empty());
        let text = problems.finish().err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected The 'notification.http.retries' value is invalid: An non-negative integer is expected Error while validating connector config: x"
            )
        );
        assert!(Problems::default().is_empty());
        assert!(Problems::default().finish().is_ok());
    }

    #[test]
    fn fields_sharing_a_bucket_keep_java_field_order() {
        let mut problems = Problems::default();
        problems.invalid("xmin.fetch.interval.ms", "A non-negative long value is expected");
        problems.invalid(
            "message.prefix.exclude.list",
            "\"message.prefix.include.list\" is already specified",
        );
        let text = problems.finish().err().map(|error| error.to_string());
        assert_eq!(
            text.as_deref(),
            Some(
                "Connector configuration is not valid. The 'message.prefix.exclude.list' value is invalid: \"message.prefix.include.list\" is already specified The 'xmin.fetch.interval.ms' value is invalid: A non-negative long value is expected"
            )
        );
    }

    #[test]
    fn a_refusal_waits_for_the_config_problems() {
        let mut problems = Problems::default();
        problems.refuse("first");
        problems.refuse("second");
        assert!(problems.is_empty());
        let mut reported = Problems::default();
        reported.refuse("first");
        reported.invalid("snapshot.delay.ms", "A non-negative long value is expected");
        let texts = [problems, reported]
            .map(|problems| problems.finish().err().map(|error| error.to_string()));
        assert_eq!(
            texts.each_ref().map(Option::as_deref),
            [
                Some("first"),
                Some(
                    "Connector configuration is not valid. The 'snapshot.delay.ms' value is invalid: A non-negative long value is expected"
                )
            ]
        );
    }
}
