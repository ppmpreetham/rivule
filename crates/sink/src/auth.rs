use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::digest::FixedOutputReset;
use hmac::{HmacReset, KeyInit, Mac};
use reqwest::header::AUTHORIZATION;
use reqwest::{Client, Method, RequestBuilder, Response};
use rivule_config::{JavaUri, Properties, any_case};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize};
use sha2::Sha256;
use uuid::Uuid;

use super::error::Error;

const SECRET_PREFIX: &str = "whsec_";
const JWT_TIMEOUT: Duration = Duration::from_secs(60);
const FRESH: f64 = 0.9;
const OAUTH_TIMEOUT: Duration = Duration::from_secs(30);

pub enum Auth {
    Webhook(HmacReset<Sha256>),
    Token { grant: Grant, token: Option<Token> },
}

pub struct Token {
    header: String,
    refresh: String,
    until: Instant,
}

pub enum Grant {
    Jwt(Jwt),
    OAuth { settings: OAuth, params: Vec<(String, String)> },
}

#[derive(Deserialize)]
struct Webhook {
    secret: String,
}

#[derive(Deserialize)]
pub struct Jwt {
    username: String,
    password: String,
    url: String,
    #[serde(default = "default::minutes")]
    token_expiration: i64,
    #[serde(default = "default::refresh_minutes")]
    refresh_token_expiration: i64,
}

#[derive(Deserialize)]
pub struct OAuth {
    #[serde(alias = "client-id")]
    client_id: String,
    #[serde(alias = "client-secret")]
    client_secret: String,
    #[serde(alias = "token-url")]
    token_url: String,
    #[serde(default, deserialize_with = "any_case")]
    client_auth_method: ClientAuth,
    #[serde(rename = "token_url.http_method", default, deserialize_with = "any_case")]
    method: TokenMethod,
    #[serde(default)]
    scope: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ClientAuth {
    #[default]
    ClientSecretBasic,
    ClientSecretPost,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum TokenMethod {
    #[default]
    Post,
    Get,
}

#[derive(Serialize)]
struct Login<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    password: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    jwt_refresh_token: Option<&'a str>,
    token_expiry_in_minutes: i64,
    refresh_token_expiry_in_minutes: i64,
}

#[derive(Deserialize)]
struct JwtAnswer {
    #[serde(default, deserialize_with = "number")]
    expires_in: u64,
    jwt: String,
    #[serde(default)]
    jwt_refresh_token: String,
}

#[derive(Deserialize)]
struct OAuthAnswer {
    access_token: String,
    #[serde(default, deserialize_with = "number")]
    expires_in: u64,
}

mod default {
    pub const fn minutes() -> i64 {
        60
    }

    pub const fn refresh_minutes() -> i64 {
        1440
    }
}

fn number<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    let value = serde_json::Value::deserialize(deserializer)?;
    let number = value.as_u64().or_else(|| value.as_str()?.trim().parse().ok());
    number.ok_or_else(|| D::Error::custom("the lifetime of the token is not a number"))
}

impl Token {
    fn new(header: String, refresh: String, lifetime: Duration) -> Self {
        Self { header, refresh, until: Instant::now() + lifetime.mul_f64(FRESH) }
    }
}

async fn answer(request: RequestBuilder) -> Result<Response, Error> {
    let response = request.send().await.map_err(Error::LoginAnswer)?;
    if !response.status().is_success() {
        return Err(Error::Login(response.status()));
    }
    Ok(response)
}

impl Grant {
    async fn token(&self, client: &Client, refresh: Option<&str>) -> Result<Token, Error> {
        match self {
            Self::Jwt(jwt) => jwt.token(client, refresh).await,
            Self::OAuth { settings, params } => settings.token(client, params).await,
        }
    }
}

impl Jwt {
    async fn token(&self, client: &Client, refresh: Option<&str>) -> Result<Token, Error> {
        let first = refresh.is_none();
        let path = if first { "authenticate" } else { "refreshToken" };
        let login = Login {
            username: first.then_some(&self.username),
            password: first.then_some(&self.password),
            jwt_refresh_token: refresh,
            token_expiry_in_minutes: self.token_expiration,
            refresh_token_expiry_in_minutes: self.refresh_token_expiration,
        };
        let request = client.post(format!("{}auth/{path}", self.url)).json(&login);
        let found = answer(request.timeout(JWT_TIMEOUT)).await?.json::<JwtAnswer>().await;
        let found = found.map_err(Error::LoginAnswer)?;
        let lifetime = Duration::from_millis(found.expires_in);
        Ok(Token::new(format!("Bearer: {}", found.jwt), found.jwt_refresh_token, lifetime))
    }
}

impl OAuth {
    async fn token(&self, client: &Client, params: &[(String, String)]) -> Result<Token, Error> {
        let (id, secret) = (self.client_id.as_str(), self.client_secret.as_str());
        let in_body = self.method == TokenMethod::Post
            && self.client_auth_method == ClientAuth::ClientSecretPost;
        let request = match self.method {
            TokenMethod::Get => client.request(Method::GET, &self.token_url),
            TokenMethod::Post => {
                let scope = Some(("scope", self.scope.as_str())).filter(|(_, of)| !of.is_empty());
                let login = [("client_id", id), ("client_secret", secret)];
                let login = login.into_iter().filter(|_| in_body);
                let params = params.iter().map(|(name, value)| (name.as_str(), value.as_str()));
                let form = [("grant_type", "client_credentials")].into_iter();
                let form = form.chain(scope).chain(login).chain(params);
                client.post(&self.token_url).form(&form.collect::<Vec<_>>())
            }
        };
        let request = if in_body { request } else { request.basic_auth(id, Some(secret)) };
        let found = answer(request.timeout(OAUTH_TIMEOUT)).await?.json::<OAuthAnswer>().await;
        let found = found.map_err(Error::LoginAnswer)?;
        if found.access_token.is_empty() {
            return Err(Error::NoToken);
        }
        let lifetime = Duration::from_secs(found.expires_in);
        Ok(Token::new(format!("Bearer {}", found.access_token), String::new(), lifetime))
    }
}

fn ignored<'p>(
    properties: &'p Properties,
    prefix: &'p str,
    kind: Option<&str>,
) -> impl Iterator<Item = &'p str> {
    let used = match kind {
        Some("jwt") => "jwt.",
        Some("oauth2") => "oauth2.",
        Some("standard-webhooks") => "webhook.",
        Some(_) => "",
        None => "type",
    };
    properties
        .pairs(prefix)
        .map(|(name, _)| name)
        .filter(move |name| *name != "type" && !name.starts_with(used))
}

impl Auth {
    pub fn new(properties: &Properties, prefix: &str) -> Result<Option<Self>, Error> {
        let kind = properties.get(&format!("{prefix}type"));
        let chosen = kind.map(|kind| kind.trim().to_ascii_lowercase());
        for name in ignored(properties, prefix, chosen.as_deref()) {
            let option = format_args!("{prefix}{name}");
            tracing::warn!(%option, "the option is not used by the authentication type, it is ignored");
        }
        let (Some(kind), Some(chosen)) = (kind, chosen) else { return Ok(None) };
        let token = |grant| Self::Token { grant, token: None };
        Ok(Some(match chosen.as_str() {
            "jwt" => {
                let jwt = properties.lenient::<Jwt>(&format!("{prefix}jwt."), &[])?;
                for path in ["authenticate", "refreshToken"] {
                    JavaUri::parse(&format!("{}auth/{path}", jwt.url)).map_err(|error| {
                        let text = format!("Could not parse JWT authentication URL: {}", jwt.url);
                        Error::Url(text.into(), error)
                    })?;
                }
                token(Grant::Jwt(jwt))
            }
            "oauth2" => {
                let prefix = format!("{prefix}oauth2.");
                let params = format!("{prefix}params.");
                let params = properties.pairs(&params);
                let settings = properties.lenient::<OAuth>(&prefix, &["params."])?;
                JavaUri::parse(&settings.token_url).map_err(|error| {
                    let text = format!("Could not parse OAuth2 token URL: {}", settings.token_url);
                    Error::Url(text.into(), error)
                })?;
                token(Grant::OAuth {
                    settings,
                    params: params.map(|(name, value)| (name.into(), value.into())).collect(),
                })
            }
            "standard-webhooks" => {
                let Webhook { secret } = properties.lenient(&format!("{prefix}webhook."), &[])?;
                let secret = secret.strip_prefix(SECRET_PREFIX).unwrap_or(&secret);
                let key = STANDARD.decode(secret).ok().filter(|key| (24..=64).contains(&key.len()));
                let mac = key.and_then(|key| HmacReset::new_from_slice(&key).ok());
                Self::Webhook(mac.ok_or(Error::Secret)?)
            }
            _ => return Err(Error::Authentication(kind.into())),
        }))
    }

    pub async fn sign(
        &mut self,
        client: &Client,
        id: Uuid,
        body: &[u8],
        request: RequestBuilder,
    ) -> Result<RequestBuilder, Error> {
        Ok(match self {
            Self::Webhook(mac) => {
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
                let (id, time) = (format!("msg_{id}"), now.as_secs().to_string());
                for part in [id.as_bytes(), b".", time.as_bytes(), b".", body] {
                    Mac::update(mac, part);
                }
                let signature = format!("v1,{}", STANDARD.encode(mac.finalize_fixed_reset()));
                request
                    .header("webhook-id", id)
                    .header("webhook-signature", signature)
                    .header("webhook-timestamp", time)
            }
            Self::Token { grant, token } => {
                let expired = token.take_if(|token| token.until <= Instant::now());
                let token = match token {
                    Some(token) => token,
                    none => {
                        let refresh = expired.as_ref().map(|token| token.refresh.as_str());
                        none.insert(grant.token(client, refresh).await?)
                    }
                };
                request.header(AUTHORIZATION, &*token.header)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use rivule_config::Properties;

    use super::{Auth, ignored};

    #[test]
    fn options_of_other_types_are_named() -> Result<(), Box<dyn StdError>> {
        let text = "a.type=jwt\na.jwt.url=u\na.oauth2.scope=s\na.webhook.secret=w\nb.x=1";
        let properties = Properties::parse(text)?;
        let names = |kind| ignored(&properties, "a.", kind).collect::<Vec<_>>();
        assert_eq!(names(Some("jwt")), ["oauth2.scope", "webhook.secret"]);
        assert_eq!(names(Some("oauth2")), ["jwt.url", "webhook.secret"]);
        assert_eq!(names(Some("standard-webhooks")), ["jwt.url", "oauth2.scope"]);
        assert_eq!(names(None), ["jwt.url", "oauth2.scope", "webhook.secret"]);
        assert_eq!(names(Some("basic")), Vec::<&str>::new());
        Ok(())
    }

    #[test]
    fn urls_are_parsed_like_java_net_uri() -> Result<(), Box<dyn StdError>> {
        let failure = |text: &str| -> Result<String, Box<dyn StdError>> {
            let properties = Properties::parse(text)?;
            Ok(Auth::new(&properties, "a.")
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default())
        };
        let jwt = "a.type=jwt\na.jwt.username=u\na.jwt.password=p\na.jwt.url=http://h/a b/";
        let text = "Could not parse JWT authentication URL: http://h/a b/";
        assert_eq!(failure(jwt)?, text);
        let oauth = "a.type=oauth2\na.oauth2.client_id=i\na.oauth2.client_secret=s\n\
                     a.oauth2.token_url=http://h/%zz";
        assert_eq!(failure(oauth)?, "Could not parse OAuth2 token URL: http://h/%zz");
        assert_eq!(failure(&oauth.replace("%zz", "t"))?, "");
        Ok(())
    }
}
