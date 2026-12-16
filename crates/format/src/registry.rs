use reqwest::Client;
use serde::Deserialize;
use serde_json::json;

use super::Error;

const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Key,
    Value,
}

impl Role {
    #[must_use]
    pub const fn suffix(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Value => "value",
        }
    }
}

#[derive(Debug)]
pub struct Registry {
    client: Client,
    url: Box<str>,
}

#[derive(Debug, Deserialize)]
struct Registered {
    id: u32,
}

impl Registry {
    pub fn new(url: &str) -> Self {
        Self { client: Client::new(), url: url.trim_end_matches('/').into() }
    }

    pub async fn register(
        &self,
        topic: &str,
        role: Role,
        kind: &str,
        schema: &str,
    ) -> Result<u32, Error> {
        let Registered { id } = self
            .client
            .post(format!("{}/subjects/{topic}-{}/versions", self.url, role.suffix()))
            .header("content-type", CONTENT_TYPE)
            .body(json!({ "schemaType": kind, "schema": schema }).to_string())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(id)
    }
}
