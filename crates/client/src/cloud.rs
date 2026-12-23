use std::time::Duration;

use bytes::Bytes;
use http::{Method, StatusCode};
use reqsign::{Signer, SigningCredential};
use reqwest::redirect::Policy;
use reqwest::{Client, ClientBuilder};

const CONNECT: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum CloudError {
    #[error("the request failed")]
    Http(#[source] reqwest::Error),
    #[error("the request cannot be signed")]
    Sign(#[from] reqsign::Error),
    #[error("the request is not valid")]
    Request(#[from] http::Error),
}

impl From<reqwest::Error> for CloudError {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}

pub fn http_client(answer: Duration) -> reqwest::Result<Client> {
    http_builder(CONNECT, answer).build()
}

pub fn http_builder(connect: Duration, answer: Duration) -> ClientBuilder {
    Client::builder().redirect(Policy::none()).connect_timeout(connect).timeout(answer)
}

pub async fn exchange<K: SigningCredential>(
    client: &Client,
    signer: Option<&Signer<K>>,
    method: &Method,
    url: &str,
    headers: &[(&str, &str)],
    body: Bytes,
) -> Result<(StatusCode, Bytes), CloudError> {
    let request = http::Request::builder().method(method).uri(url);
    let request =
        headers.iter().fold(request, |request, (name, value)| request.header(*name, *value));
    let (mut parts, body) = request.body(body)?.into_parts();
    if let Some(signer) = signer {
        signer.sign(&mut parts, None).await?;
    }
    let request = http::Request::from_parts(parts, body).try_into()?;
    let answer = client.execute(request).await?;
    let status = answer.status();
    Ok((status, answer.bytes().await?))
}
