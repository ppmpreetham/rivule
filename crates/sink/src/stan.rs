use std::time::Duration;

use async_nats::{Client, ConnectOptions, Subject};
use futures_util::StreamExt;
use prost::Message as _;
use prost::encoding::encode_varint;
use serde::Deserialize;
use uuid::Uuid;

use super::batch::{Batch, Message};
use super::error::Error;
use super::nats::{Watched, connect};
use super::retry::within;

const TIMEOUT: Duration = Duration::from_secs(30);
const PROTOCOL: i32 = 1;
const CLOSING: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    url: String,
    #[serde(rename = "cluster.id")]
    cluster: String,
    #[serde(rename = "client.id")]
    client: String,
}

#[derive(prost::Message)]
struct Connect {
    #[prost(string, tag = "1")]
    client: String,
    #[prost(string, tag = "2")]
    heartbeats: String,
    #[prost(int32, tag = "3")]
    protocol: i32,
    #[prost(string, tag = "4")]
    connection: String,
}

#[derive(prost::Message)]
struct Connected {
    #[prost(string, tag = "1")]
    prefix: String,
    #[prost(string, tag = "4")]
    close: String,
    #[prost(string, tag = "5")]
    error: String,
}

#[derive(prost::Message)]
struct Close {
    #[prost(string, tag = "1")]
    client: String,
}

#[derive(prost::Message)]
struct Closed {
    #[prost(string, tag = "1")]
    error: String,
}

#[derive(prost::Message)]
struct Acknowledged {
    #[prost(string, tag = "2")]
    error: String,
}

pub struct Stan {
    client: Client,
    watched: [Watched; 2],
    name: Box<str>,
    connection: Box<str>,
    prefix: Box<str>,
    close: Box<str>,
}

fn check(error: String) -> Result<(), Error> {
    if error.is_empty() { Ok(()) } else { Err(Error::nats(error)) }
}

async fn answer_heartbeats(client: Client, inbox: String) -> Result<(), Error> {
    let mut heartbeats = client.subscribe(inbox).await.map_err(Error::nats)?;
    client.flush().await.map_err(Error::nats)?;
    tokio::spawn(async move {
        while let Some(heartbeat) = heartbeats.next().await {
            if let Some(reply) = heartbeat.reply
                && let Err(error) = client.publish(reply, "".into()).await
            {
                tracing::warn!(%error, "cannot answer a NATS Streaming heartbeat");
            }
        }
    });
    Ok(())
}

impl Stan {
    pub async fn connect(settings: Settings) -> Result<Self, Error> {
        let Settings { url, cluster, client: name } = settings;
        let open = async || {
            let options = ConnectOptions::new().request_timeout(Some(TIMEOUT));
            connect(options, String::from(url.as_str())).await
        };
        let (client, publishing) = open().await?;
        let (inbox, connection) = (client.new_inbox(), Uuid::now_v7().simple().to_string());
        let request = Connect {
            client: name.as_str().into(),
            heartbeats: inbox.as_str().into(),
            protocol: PROTOCOL,
            connection: connection.as_str().into(),
        };
        let (listener, heartbeats) = open().await?;
        answer_heartbeats(listener, inbox).await?;
        let subject = format!("_STAN.discover.{cluster}");
        let answer = client.request(subject, request.encode_to_vec().into()).await;
        let answer = Connected::decode(answer.map_err(Error::nats)?.payload);
        let Connected { prefix, close, error } = answer.map_err(Error::nats)?;
        check(error)?;
        Ok(Self {
            client,
            watched: [publishing, heartbeats],
            name: name.into(),
            connection: connection.into(),
            prefix: prefix.into(),
            close: close.into(),
        })
    }

    pub async fn write(&self, batch: &Batch) -> Result<(), Error> {
        self.watched.iter().try_for_each(Watched::check)?;
        for (message, value) in batch.messages().filter_map(|of| Some((of, of.value?))) {
            self.watched.iter().try_for_each(Watched::check)?;
            self.publish(message, value).await?;
        }
        self.watched.iter().try_for_each(Watched::check)
    }

    pub async fn close(&self) -> Result<(), Error> {
        let request = Close { client: self.name.as_ref().into() }.encode_to_vec();
        let answer = self.client.request(self.close.to_string(), request.into());
        let answer = within(CLOSING, async { answer.await.map_err(Error::nats) }).await?;
        check(Closed::decode(answer.payload).map_err(Error::nats)?.error)
    }

    async fn publish(&self, message: Message<'_>, value: &[u8]) -> Result<(), Error> {
        let mut id = Uuid::encode_buffer();
        let id = Uuid::now_v7().simple().encode_lower(&mut id).as_bytes();
        let mut payload = Vec::with_capacity(value.len() + message.topic.len() + 128);
        let name = self.name.as_bytes();
        for (tag, field) in [
            (1, name),
            (2, id),
            (3, message.topic.as_bytes()),
            (5, value),
            (6, self.connection.as_bytes()),
        ] {
            encode_varint(tag << 3 | 2, &mut payload);
            encode_varint(field.len() as u64, &mut payload);
            payload.extend_from_slice(field);
        }
        let subject = Subject::from(format!("{}.{}", self.prefix, message.topic));
        let answer = self.client.request(subject, payload.into()).await.map_err(Error::nats)?;
        check(Acknowledged::decode(answer.payload).map_err(Error::nats)?.error)
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::error::Error as StdError;

    use async_nats::ConnectOptions;
    use prost::Message as _;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufStream};
    use tokio::net::TcpListener;
    use tokio::time::{Duration, Instant, timeout, timeout_at};

    use super::{Batch, Close, Connected, Stan, connect};

    const INFO: &[u8] = b"INFO {\"server_id\":\"s\",\"version\":\"2.10.0\",\"proto\":1,\"max_payload\":1048576,\"headers\":true}\r\n";

    #[tokio::test]
    async fn each_message_waits_for_its_acknowledgement() -> Result<(), Box<dyn StdError>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut socket = BufStream::new(socket);
            socket.write_all(INFO).await?;
            socket.flush().await?;
            let (mut line, mut sid, mut published, mut overlapped) =
                (String::new(), String::new(), 0, false);
            while published < 2 {
                line.clear();
                if socket.read_line(&mut line).await? == 0 {
                    break;
                }
                let words = line.split_whitespace().collect::<Vec<_>>();
                match words.as_slice() {
                    ["PING"] => socket.write_all(b"PONG\r\n").await?,
                    ["SUB", _, id] => sid = (*id).to_owned(),
                    ["PUB", "pub.t", reply, size] => {
                        let (reply, size) = ((*reply).to_owned(), size.parse::<usize>()?);
                        let mut payload = vec![0; size + 2];
                        socket.read_exact(&mut payload).await?;
                        published += 1;
                        let deadline = Instant::now() + Duration::from_millis(300);
                        while published == 1 && !overlapped {
                            line.clear();
                            let Ok(read) = timeout_at(deadline, socket.read_line(&mut line)).await
                            else {
                                break;
                            };
                            read?;
                            overlapped = line.starts_with("PUB");
                            if line.starts_with("PING") {
                                socket.write_all(b"PONG\r\n").await?;
                                socket.flush().await?;
                            }
                        }
                        socket.write_all(format!("MSG {reply} {sid} 0\r\n\r\n").as_bytes()).await?;
                    }
                    _ => {}
                }
                socket.flush().await?;
            }
            line.clear();
            while socket.read_line(&mut line).await? > 0 {
                line.clear();
            }
            Ok::<_, Box<dyn StdError + Send + Sync>>((published, overlapped))
        });
        let (client, publishing) = connect(ConnectOptions::new(), address.to_string()).await?;
        let idle = TcpListener::bind("127.0.0.1:0").await?;
        let other = idle.local_addr()?;
        let idle = tokio::spawn(async move {
            let (socket, _) = idle.accept().await?;
            let mut socket = BufStream::new(socket);
            socket.write_all(INFO).await?;
            socket.flush().await?;
            let mut line = String::new();
            while socket.read_line(&mut line).await? > 0 {
                if line.starts_with("PING") {
                    socket.write_all(b"PONG\r\n").await?;
                    socket.flush().await?;
                }
                line.clear();
            }
            Ok::<_, std::io::Error>(())
        });
        let (_listening, heartbeats) = connect(ConnectOptions::new(), other.to_string()).await?;
        let stan = Stan {
            client,
            watched: [publishing, heartbeats],
            name: "c".into(),
            connection: "n".into(),
            prefix: "pub".into(),
            close: "close".into(),
        };
        let mut batch = Batch::default();
        for value in ["1", "2"] {
            let mut draft = batch.draft("t");
            draft.value(|out| {
                out.extend_from_slice(value.as_bytes());
                Ok::<_, Infallible>(())
            })?;
            draft.finish();
        }
        batch.seal();
        timeout(Duration::from_secs(5), stan.write(&batch)).await??;
        drop(stan);
        let (published, overlapped) = server.await?.map_err(|error| error.to_string())?;
        assert_eq!((published, overlapped), (2, false));
        timeout(Duration::from_secs(5), idle).await???;
        Ok(())
    }

    #[test]
    fn the_close_subject_and_request_follow_the_streaming_protocol()
    -> Result<(), prost::DecodeError> {
        let answer = b"\x0a\x03pub\x22\x05close\x2a\x00";
        let Connected { prefix, close, error } = Connected::decode(&answer[..])?;
        assert_eq!((&*prefix, &*close, &*error), ("pub", "close", ""));
        assert_eq!(Close { client: "c".into() }.encode_to_vec(), b"\x0a\x01c");
        Ok(())
    }
}
