mod catalog;
mod config;
mod connector;
mod error;
mod incremental;
mod kind;
mod literal;
mod mapping;
mod message;
mod notice;
mod offset;
mod pgoutput;
mod session;
mod snapshot;
mod source;
mod stream;
mod table;
mod tls;
mod validation;
mod value;

pub use config::Config;
pub use error::Error;
pub use session::run;

pub const NAME: &str = source::Source::CONNECTOR;
