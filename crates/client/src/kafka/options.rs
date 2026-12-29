use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaConfRes;
use rivule_config::java_trim;

use super::jaas::{Jaas, Module};
use crate::keystore::Keystore;

const SERIALIZERS: [&str; 4] =
    ["key.serializer", "value.serializer", "key.deserializer", "value.deserializer"];

const SAME: [&str; 43] = [
    "acks",
    "allow.auto.create.topics",
    "auto.commit.interval.ms",
    "batch.size",
    "bootstrap.servers",
    "check.crcs",
    "client.dns.lookup",
    "client.id",
    "client.rack",
    "compression.type",
    "connections.max.idle.ms",
    "delivery.timeout.ms",
    "enable.auto.commit",
    "enable.idempotence",
    "enable.metrics.push",
    "fetch.max.bytes",
    "fetch.min.bytes",
    "group.id",
    "group.instance.id",
    "group.protocol",
    "group.remote.assignor",
    "heartbeat.interval.ms",
    "isolation.level",
    "linger.ms",
    "max.in.flight.requests.per.connection",
    "max.partition.fetch.bytes",
    "max.poll.interval.ms",
    "max.poll.records",
    "metadata.max.age.ms",
    "metadata.recovery.rebootstrap.trigger.ms",
    "metadata.recovery.strategy",
    "reconnect.backoff.max.ms",
    "reconnect.backoff.ms",
    "request.timeout.ms",
    "retries",
    "retry.backoff.max.ms",
    "retry.backoff.ms",
    "security.protocol",
    "session.timeout.ms",
    "share.acknowledgement.mode",
    "socket.connection.setup.timeout.ms",
    "transaction.timeout.ms",
    "transactional.id",
];

const SAME_SASL: [&str; 16] = [
    "sasl.mechanism",
    "sasl.kerberos.min.time.before.relogin",
    "sasl.kerberos.service.name",
    "sasl.oauthbearer.assertion.algorithm",
    "sasl.oauthbearer.assertion.claim.aud",
    "sasl.oauthbearer.assertion.claim.exp.seconds",
    "sasl.oauthbearer.assertion.claim.iss",
    "sasl.oauthbearer.assertion.claim.jti.include",
    "sasl.oauthbearer.assertion.claim.nbf.seconds",
    "sasl.oauthbearer.assertion.claim.sub",
    "sasl.oauthbearer.assertion.file",
    "sasl.oauthbearer.assertion.private.key.file",
    "sasl.oauthbearer.assertion.private.key.passphrase",
    "sasl.oauthbearer.client.credentials.client.id",
    "sasl.oauthbearer.client.credentials.client.secret",
    "sasl.oauthbearer.scope",
];

const RENAMED: [(&str, &str); 4] = [
    ("max.request.size", "message.max.bytes"),
    ("fetch.max.wait.ms", "fetch.wait.max.ms"),
    ("receive.buffer.bytes", "socket.receive.buffer.bytes"),
    ("send.buffer.bytes", "socket.send.buffer.bytes"),
];

const COMPRESSION_LEVELS: [(&str, &str); 3] = [
    ("compression.gzip.level", "gzip"),
    ("compression.lz4.level", "lz4"),
    ("compression.zstd.level", "zstd"),
];

const SSL_READ: [&str; 9] = [
    "ssl.truststore.type",
    "ssl.truststore.location",
    "ssl.truststore.password",
    "ssl.truststore.certificates",
    "ssl.keystore.type",
    "ssl.keystore.location",
    "ssl.keystore.password",
    "ssl.keystore.key",
    "ssl.keystore.certificate.chain",
];

const NO_EFFECT: [&str; 51] = [
    "bootstrap.controllers",
    "bootstrap.resolve.timeout.ms",
    "buffer.memory.allocation.strategy",
    "exclude.internal.topics",
    "interceptor.classes",
    "internal.leave.group.on.close",
    "internal.throw.on.fetch.stable.offset.unsupported",
    "max.block.ms",
    "metadata.cluster.check.enable",
    "metadata.max.idle.ms",
    "metric.reporters",
    "metrics.num.samples",
    "metrics.recording.level",
    "metrics.sample.window.ms",
    "partitioner.adaptive.partitioning.enable",
    "partitioner.availability.timeout.ms",
    "partitioner.class",
    "partitioner.ignore.keys",
    "partitioner.rack.aware",
    "rebalance.timeout.ms",
    "security.providers",
    "share.acquire.mode",
    "socket.connection.setup.timeout.max.ms",
    "transaction.two.phase.commit.enable",
    "sasl.client.callback.handler.class",
    "sasl.kerberos.kinit.cmd",
    "sasl.kerberos.ticket.renew.jitter",
    "sasl.kerberos.ticket.renew.window.factor",
    "sasl.login.class",
    "sasl.login.connect.timeout.ms",
    "sasl.login.read.timeout.ms",
    "sasl.login.refresh.buffer.seconds",
    "sasl.login.refresh.min.period.seconds",
    "sasl.login.refresh.window.factor",
    "sasl.login.refresh.window.jitter",
    "sasl.login.retry.backoff.max.ms",
    "sasl.login.retry.backoff.ms",
    "sasl.oauthbearer.allow.unverified.audience",
    "sasl.oauthbearer.allow.unverified.issuer",
    "sasl.oauthbearer.assertion.template.file",
    "sasl.oauthbearer.clock.skew.seconds",
    "sasl.oauthbearer.expected.audience",
    "sasl.oauthbearer.expected.issuer",
    "sasl.oauthbearer.header.urlencode",
    "sasl.oauthbearer.jwks.endpoint.refresh.ms",
    "sasl.oauthbearer.jwks.endpoint.retry.backoff.max.ms",
    "sasl.oauthbearer.jwks.endpoint.retry.backoff.ms",
    "sasl.oauthbearer.jwks.endpoint.url",
    "sasl.oauthbearer.jwt.retriever.class",
    "sasl.oauthbearer.jwt.validator.class",
    "sasl.oauthbearer.scope.claim.name",
];

const NO_EFFECT_SSL: [&str; 8] = [
    "ssl.cipher.suites",
    "ssl.enabled.protocols",
    "ssl.engine.factory.class",
    "ssl.keymanager.algorithm",
    "ssl.protocol",
    "ssl.provider",
    "ssl.secure.random.implementation",
    "ssl.trustmanager.algorithm",
];

const ASSIGNORS: [(&str, &str); 3] = [
    ("RangeAssignor", "range"),
    ("RoundRobinAssignor", "roundrobin"),
    ("CooperativeStickyAssignor", "cooperative-sticky"),
];

const OIDC_HANDLER: &str =
    "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler";

#[derive(Debug, Default)]
pub struct KafkaOptions(Vec<(Box<str>, Box<str>)>);

#[derive(Clone, Copy)]
struct Java<'j>(&'j [(&'j str, &'j str)]);

impl<'j> Java<'j> {
    fn get(self, key: &str) -> Option<&'j str> {
        self.0.iter().rfind(|(name, _)| *name == key).map(|&(_, value)| java_trim(value))
    }

    fn uses(self, kind: &str) -> bool {
        let protocol = self.get("security.protocol").unwrap_or("PLAINTEXT");
        let protocol = protocol.to_ascii_uppercase();
        match kind {
            "SSL" => protocol == "SSL" || protocol == "SASL_SSL",
            _ => protocol.starts_with("SASL_"),
        }
    }
}

fn invalid(key: &str, value: &str, text: impl Into<String>) -> KafkaError {
    KafkaError::ClientConfig(
        RDKafkaConfRes::RD_KAFKA_CONF_INVALID,
        text.into(),
        key.into(),
        value.into(),
    )
}

fn known_to_librdkafka(key: &str, value: &str) -> bool {
    let probe = ClientConfig::new().set(key, value).create_native_config();
    !matches!(probe, Err(KafkaError::ClientConfig(RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN, ..)))
}

#[must_use]
pub fn is_java_client_key(key: &str) -> bool {
    SERIALIZERS.contains(&key)
        || SAME.contains(&key)
        || SAME_SASL.contains(&key)
        || SSL_READ.contains(&key)
        || NO_EFFECT.contains(&key)
        || NO_EFFECT_SSL.contains(&key)
        || RENAMED.iter().any(|(java, _)| *java == key)
        || COMPRESSION_LEVELS.iter().any(|(java, _)| *java == key)
        || [
            "buffer.memory",
            "auto.offset.reset",
            "partition.assignment.strategy",
            "sasl.jaas.config",
            "sasl.login.callback.handler.class",
            "sasl.oauthbearer.token.endpoint.url",
            "sasl.oauthbearer.sub.claim.name",
            "ssl.key.password",
            "ssl.endpoint.identification.algorithm",
        ]
        .contains(&key)
}

impl KafkaOptions {
    pub fn from_java<'a>(
        java: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Self, KafkaError> {
        let pairs = java.into_iter().collect::<Vec<_>>();
        let java = Java(&pairs);
        let mut options = Self::default();
        for (at, &(key, _)) in pairs.iter().enumerate() {
            if pairs[at + 1..].iter().any(|(later, _)| *later == key) {
                continue;
            }
            let value = java.get(key).unwrap_or_default();
            options.translate(java, key, value)?;
        }
        if java.uses("SSL") {
            options.stores(java)?;
        }
        Ok(options)
    }

    pub fn pairs(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(key, value)| (&**key, &**value))
    }

    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.iter().rfind(|(name, _)| **name == *key).map(|(_, value)| &**value)
    }

    fn put(&mut self, key: &str, value: impl Into<Box<str>>) {
        let value = value.into();
        match self.0.iter_mut().find(|(name, _)| **name == *key) {
            Some((_, old)) => *old = value,
            None => self.0.push((key.into(), value)),
        }
    }

    fn translate(&mut self, java: Java<'_>, key: &str, value: &str) -> Result<(), KafkaError> {
        let ssl = java.uses("SSL");
        let sasl = java.uses("SASL");
        if let Some((_, renamed)) = RENAMED.iter().find(|(name, _)| *name == key) {
            let value = if value == "-1" && renamed.starts_with("socket.") { "0" } else { value };
            self.put(renamed, value);
        } else if let Some((_, codec)) = COMPRESSION_LEVELS.iter().find(|(name, _)| *name == key) {
            if java.get("compression.type").is_some_and(|kind| kind.eq_ignore_ascii_case(codec)) {
                self.put("compression.level", value);
            }
        } else if SAME.contains(&key) {
            self.put(key, value);
        } else if SAME_SASL.contains(&key) || key == "sasl.oauthbearer.sub.claim.name" {
            if sasl {
                self.put(key, value);
            }
        } else if NO_EFFECT.contains(&key) || (NO_EFFECT_SSL.contains(&key) && ssl) {
            tracing::warn!(key, "the Kafka client option has no effect in Rivule and is ignored");
        } else if !SERIALIZERS.contains(&key)
            && !SSL_READ.contains(&key)
            && (ssl || !key.starts_with("ssl."))
        {
            self.special(java, key, value)?;
        }
        Ok(())
    }

    fn special(&mut self, java: Java<'_>, key: &str, value: &str) -> Result<(), KafkaError> {
        match key {
            "buffer.memory" => {
                let bytes = value.parse::<i64>().map_err(|_| {
                    invalid(key, value, "Invalid value for configuration buffer.memory")
                })?;
                let kbytes =
                    u64::try_from(bytes.max(1)).unwrap_or(1).div_ceil(1024).min(2_147_483_647);
                self.put("queue.buffering.max.kbytes", kbytes.to_string());
            }
            "auto.offset.reset" => match value.to_ascii_lowercase().as_str() {
                "none" => self.put(key, "error"),
                lower if lower.starts_with("by_duration:") => tracing::warn!(
                    key,
                    value,
                    "the Kafka client option has no effect in Rivule and is ignored"
                ),
                _ => self.put(key, value),
            },
            "partition.assignment.strategy" => {
                let mut names = Vec::new();
                for class in value.split(',').map(java_trim).filter(|class| !class.is_empty()) {
                    let simple = class.rsplit('.').next().unwrap_or(class);
                    if let Some((_, name)) = ASSIGNORS.iter().find(|(java, _)| *java == simple) {
                        names.push(*name);
                    } else {
                        tracing::warn!(
                            assignor = class,
                            "the Kafka partition assignor is not supported by Rivule and is ignored"
                        );
                    }
                }
                let cooperative = |name: &&str| *name == "cooperative-sticky";
                if names.iter().any(cooperative) && !names.iter().all(cooperative) {
                    tracing::warn!(
                        key,
                        "librdkafka cannot mix eager and cooperative assignors; the cooperative assignor is ignored"
                    );
                    names.retain(|name| !cooperative(name));
                }
                if !names.is_empty() {
                    self.put(key, names.join(","));
                }
            }
            "ssl.endpoint.identification.algorithm" => {
                self.put(key, if value.is_empty() { "none" } else { value });
            }
            "ssl.key.password" => {
                if java
                    .get("ssl.keystore.type")
                    .is_some_and(|kind| kind.eq_ignore_ascii_case("PEM"))
                {
                    self.put(key, value);
                }
            }
            "sasl.jaas.config" => {
                if java.uses("SASL") {
                    self.jaas(java, value)?;
                }
            }
            "sasl.login.callback.handler.class" => {
                if java.uses("SASL") && value == OIDC_HANDLER {
                    self.put("sasl.oauthbearer.method", "oidc");
                } else if java.uses("SASL") {
                    tracing::warn!(
                        key,
                        "the Kafka client option has no effect in Rivule and is ignored"
                    );
                }
            }
            "sasl.oauthbearer.token.endpoint.url" => {
                if java.uses("SASL") {
                    self.put(key, value);
                }
            }
            _ if known_to_librdkafka(key, value) => self.put(key, value),
            _ => tracing::warn!(
                key,
                "the Kafka client option is not known to Java's client or librdkafka and is ignored"
            ),
        }
        Ok(())
    }

    fn jaas(&mut self, java: Java<'_>, text: &str) -> Result<(), KafkaError> {
        let failed = |message: String| invalid("sasl.jaas.config", "", message);
        let Jaas { module, options } = Jaas::parse(text).map_err(failed)?;
        let oidc = java.get("sasl.login.callback.handler.class") == Some(OIDC_HANDLER);
        for (name, value) in options {
            let target = match (module, &*name) {
                (Module::Plain | Module::Scram, "username") => "sasl.username",
                (Module::Plain | Module::Scram, "password") => "sasl.password",
                (Module::OAuthBearer, "clientId") if oidc => {
                    "sasl.oauthbearer.client.credentials.client.id"
                }
                (Module::OAuthBearer, "clientSecret") if oidc => {
                    "sasl.oauthbearer.client.credentials.client.secret"
                }
                (Module::OAuthBearer, "scope") if oidc => "sasl.oauthbearer.scope",
                (Module::OAuthBearer, "unsecuredLoginStringClaim_sub") if !oidc => {
                    self.put("enable.sasl.oauthbearer.unsecure.jwt", "true");
                    self.put("sasl.oauthbearer.config", format!("principal={value}"));
                    continue;
                }
                (Module::Kerberos, "keyTab") => "sasl.kerberos.keytab",
                (Module::Kerberos, "principal") => "sasl.kerberos.principal",
                (
                    Module::Kerberos,
                    "useKeyTab" | "storeKey" | "useTicketCache" | "debug" | "doNotPrompt",
                ) => continue,
                _ => {
                    tracing::warn!(
                        option = &*name,
                        "the JAAS login option has no effect in Rivule and is ignored"
                    );
                    continue;
                }
            };
            if java.get(target).is_some() {
                tracing::warn!(
                    option = &*name,
                    setting = target,
                    "both the Kafka client setting and the deprecated JAAS option are given; the JAAS option is ignored, as in Java"
                );
                continue;
            }
            self.put(target, value);
        }
        if module == Module::OAuthBearer && !oidc && self.get("sasl.oauthbearer.config").is_none() {
            return Err(failed(
                "the OAUTHBEARER login needs unsecuredLoginStringClaim_sub or the OAuthBearerLoginCallbackHandler"
                    .into(),
            ));
        }
        Ok(())
    }

    fn stores(&mut self, java: Java<'_>) -> Result<(), KafkaError> {
        let pem = |kind: &str| java.get(kind).is_some_and(|kind| kind.eq_ignore_ascii_case("PEM"));
        let trust_location = java.get("ssl.truststore.location");
        let trust_password = java.get("ssl.truststore.password");
        if pem("ssl.truststore.type") {
            if let Some(certificates) = java.get("ssl.truststore.certificates") {
                self.put("ssl.ca.pem", certificates);
            } else if let Some(location) = trust_location {
                self.put("ssl.ca.location", location);
            }
        } else if let Some(location) = trust_location {
            let read = match trust_password {
                Some(password) => Keystore::read(location, password, password),
                None => Keystore::read_without_password(location),
            };
            let store = read.map_err(|error| {
                invalid(
                    "ssl.truststore.location",
                    location,
                    format!("Failed to load SSL keystore {location}: {error}"),
                )
            })?;
            self.put("ssl.ca.pem", store.trusted);
        } else if trust_password.is_some() {
            return Err(invalid(
                "ssl.truststore.password",
                "",
                "SSL trust store is not specified, but trust store password is specified.",
            ));
        }
        let key_location = java.get("ssl.keystore.location");
        let key_password = java.get("ssl.keystore.password");
        if pem("ssl.keystore.type") {
            match (java.get("ssl.keystore.key"), java.get("ssl.keystore.certificate.chain")) {
                (Some(key), Some(chain)) => {
                    self.put("ssl.key.pem", key);
                    self.put("ssl.certificate.pem", chain);
                }
                _ => {
                    if let Some(location) = key_location {
                        self.put("ssl.key.location", location);
                        self.put("ssl.certificate.location", location);
                    }
                }
            }
        } else if let Some(location) = key_location {
            let password = key_password.ok_or_else(|| {
                invalid(
                    "ssl.keystore.location",
                    location,
                    "SSL key store is specified, but key store password is not specified.",
                )
            })?;
            let key = java.get("ssl.key.password").unwrap_or(password);
            let store = Keystore::read(location, password, key).map_err(|error| {
                invalid(
                    "ssl.keystore.location",
                    location,
                    format!("Failed to load SSL keystore {location}: {error}"),
                )
            })?;
            if !store.key.is_empty() {
                self.put("ssl.key.pem", store.key);
                self.put("ssl.certificate.pem", store.chain);
            }
        } else if key_password.is_some() {
            return Err(invalid(
                "ssl.keystore.password",
                "",
                "SSL key store is not specified, but key store password is specified.",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::SystemTime;

    use jks::{Certificate, KeyStore, PrivateKeyEntry, TrustedCertificateEntry};
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;

    use super::{KafkaOptions, is_java_client_key};

    fn translated(java: &[(&str, &str)]) -> Result<Vec<(String, String)>, Box<dyn Error>> {
        let options = KafkaOptions::from_java(java.iter().copied())?;
        Ok(options.pairs().map(|(key, value)| (key.into(), value.into())).collect())
    }

    fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected.iter().map(|&(key, value)| (key.into(), value.into())).collect()
    }

    #[test]
    fn java_client_keys_become_librdkafka_keys() -> Result<(), Box<dyn Error>> {
        let java = [
            ("bootstrap.servers", " b:9092 "),
            ("security.protocol", "SASL_PLAINTEXT"),
            ("sasl.mechanism", "PLAIN"),
            (
                "sasl.jaas.config",
                r#"org.apache.kafka.common.security.plain.PlainLoginModule required username="u" password="p";"#,
            ),
            ("key.serializer", "org.apache.kafka.common.serialization.StringSerializer"),
            ("buffer.memory", "1048577"),
            ("receive.buffer.bytes", "-1"),
            ("max.request.size", "2000000"),
            ("fetch.max.wait.ms", "250"),
            ("max.block.ms", "10000"),
            ("auto.offset.reset", "none"),
            (
                "partition.assignment.strategy",
                "org.apache.kafka.clients.consumer.RangeAssignor, org.apache.kafka.clients.consumer.StickyAssignor",
            ),
            ("compression.type", "zstd"),
            ("compression.zstd.level", "7"),
            ("compression.gzip.level", "2"),
            ("ssl.truststore.location", "/missing.jks"),
            ("ssl.endpoint.identification.algorithm", ""),
            ("queue.buffering.max.messages", "5"),
            ("not.a.kafka.option", "x"),
            ("linger.ms", "1"),
            ("linger.ms", "3"),
        ];
        assert_eq!(
            translated(&java)?,
            pairs(&[
                ("bootstrap.servers", "b:9092"),
                ("security.protocol", "SASL_PLAINTEXT"),
                ("sasl.mechanism", "PLAIN"),
                ("sasl.username", "u"),
                ("sasl.password", "p"),
                ("queue.buffering.max.kbytes", "1025"),
                ("socket.receive.buffer.bytes", "0"),
                ("message.max.bytes", "2000000"),
                ("fetch.wait.max.ms", "250"),
                ("auto.offset.reset", "error"),
                ("partition.assignment.strategy", "range"),
                ("compression.type", "zstd"),
                ("compression.level", "7"),
                ("queue.buffering.max.messages", "5"),
                ("linger.ms", "3"),
            ])
        );
        assert!(is_java_client_key("ssl.truststore.location"));
        assert!(!is_java_client_key("queue.buffering.max.messages"));
        Ok(())
    }

    #[test]
    fn oauthbearer_logins_choose_oidc_or_an_unsecured_token() -> Result<(), Box<dyn Error>> {
        let module = "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required";
        let unsecured = format!(r#"{module} unsecuredLoginStringClaim_sub="admin";"#);
        let java = [("security.protocol", "sasl_plaintext"), ("sasl.jaas.config", &*unsecured)];
        assert_eq!(
            translated(&java)?,
            pairs(&[
                ("security.protocol", "sasl_plaintext"),
                ("enable.sasl.oauthbearer.unsecure.jwt", "true"),
                ("sasl.oauthbearer.config", "principal=admin"),
            ])
        );
        let oidc = format!(r#"{module} clientId="c" clientSecret="s" scope="x";"#);
        let java = [
            ("security.protocol", "SASL_SSL"),
            ("sasl.oauthbearer.token.endpoint.url", "https://idp/token"),
            (
                "sasl.login.callback.handler.class",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
            ),
            ("sasl.oauthbearer.scope", "y"),
            ("sasl.jaas.config", &*oidc),
        ];
        assert_eq!(
            translated(&java)?,
            pairs(&[
                ("security.protocol", "SASL_SSL"),
                ("sasl.oauthbearer.token.endpoint.url", "https://idp/token"),
                ("sasl.oauthbearer.method", "oidc"),
                ("sasl.oauthbearer.scope", "y"),
                ("sasl.oauthbearer.client.credentials.client.id", "c"),
                ("sasl.oauthbearer.client.credentials.client.secret", "s"),
            ])
        );
        Ok(())
    }

    fn store(path: &std::path::Path) -> Result<(), Box<dyn Error>> {
        let certificate = |pem: &[u8]| -> Result<Certificate, Box<dyn Error>> {
            let content = CertificateDer::from_pem_slice(pem)?.to_vec();
            Ok(Certificate { cert_type: "X.509".into(), content })
        };
        let creation_time = SystemTime::now();
        let certificate_chain = vec![certificate(include_bytes!("../testdata/server.crt"))?];
        let key = PrivateKeyEntry { creation_time, private_key: vec![1; 32], certificate_chain };
        let ca = certificate(include_bytes!("../testdata/ca.crt"))?;
        let mut store = KeyStore::new();
        store.set_trusted_certificate_entry(
            "ca",
            TrustedCertificateEntry { creation_time, certificate: ca },
        )?;
        store.set_private_key_entry("client", key, b"keypass")?;
        let mut bytes = Vec::new();
        store.store(&mut bytes, b"storepass")?;
        std::fs::write(path, bytes)?;
        Ok(())
    }

    #[test]
    fn java_stores_become_pem_for_ssl_only() -> Result<(), Box<dyn Error>> {
        let path = std::env::temp_dir().join(format!("rivule-kafka-{}.jks", std::process::id()));
        store(&path)?;
        let location = path.to_string_lossy();
        let java = [
            ("security.protocol", "SSL"),
            ("ssl.truststore.location", &*location),
            ("ssl.keystore.location", &*location),
            ("ssl.keystore.password", "storepass"),
            ("ssl.key.password", "keypass"),
            ("ssl.endpoint.identification.algorithm", ""),
            ("ssl.protocol", "TLSv1.3"),
        ];
        let options = KafkaOptions::from_java(java)?;
        assert_eq!(options.get("ssl.endpoint.identification.algorithm"), Some("none"));
        let count = |key| options.get(key).map(|pem: &str| pem.matches("-----BEGIN").count());
        assert_eq!(count("ssl.ca.pem"), Some(2));
        assert_eq!(count("ssl.certificate.pem"), Some(1));
        assert!(options.get("ssl.key.pem").is_some_and(|key| key.contains("PRIVATE KEY")));
        assert_eq!(options.get("ssl.key.password"), None);
        assert_eq!(options.get("ssl.protocol"), None);
        let missing = KafkaOptions::from_java([
            ("security.protocol", "SSL"),
            ("ssl.keystore.location", &*location),
        ]);
        let text = missing.err().map(|error| error.to_string()).unwrap_or_default();
        assert!(
            text.contains("SSL key store is specified, but key store password is not specified."),
            "{text}"
        );
        let lone = KafkaOptions::from_java([
            ("security.protocol", "SSL"),
            ("ssl.truststore.password", "x"),
        ]);
        let text = lone.err().map(|error| error.to_string()).unwrap_or_default();
        assert!(
            text.contains(
                "SSL trust store is not specified, but trust store password is specified."
            ),
            "{text}"
        );
        let plain = KafkaOptions::from_java([("ssl.keystore.location", &*location)])?;
        assert_eq!(plain.pairs().count(), 0);
        std::fs::remove_file(&path)?;
        Ok(())
    }

    #[test]
    fn pem_stores_are_passed_as_text_or_files() -> Result<(), Box<dyn Error>> {
        let java = [
            ("security.protocol", "SSL"),
            ("ssl.truststore.type", "PEM"),
            ("ssl.truststore.certificates", "CA"),
            ("ssl.keystore.type", "pem"),
            ("ssl.keystore.location", "/k.pem"),
            ("ssl.key.password", "kp"),
        ];
        assert_eq!(
            translated(&java)?,
            pairs(&[
                ("security.protocol", "SSL"),
                ("ssl.key.password", "kp"),
                ("ssl.ca.pem", "CA"),
                ("ssl.key.location", "/k.pem"),
                ("ssl.certificate.location", "/k.pem"),
            ])
        );
        Ok(())
    }
}
