use std::borrow::Cow;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Module {
    Plain,
    Scram,
    OAuthBearer,
    Kerberos,
}

const MODULES: [(&str, Module); 4] = [
    ("org.apache.kafka.common.security.plain.PlainLoginModule", Module::Plain),
    ("org.apache.kafka.common.security.scram.ScramLoginModule", Module::Scram),
    ("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule", Module::OAuthBearer),
    ("com.sun.security.auth.module.Krb5LoginModule", Module::Kerberos),
];

const FLAGS: [&str; 4] = ["REQUIRED", "REQUISITE", "SUFFICIENT", "OPTIONAL"];

#[derive(Debug, PartialEq, Eq)]
enum Token<'t> {
    Word(&'t str),
    Quoted(Cow<'t, str>),
    Number,
    Char(char),
}

impl<'t> Token<'t> {
    fn text(self) -> Option<Cow<'t, str>> {
        match self {
            Self::Word(word) => Some(Cow::Borrowed(word)),
            Self::Quoted(text) => Some(text),
            Self::Number | Self::Char(_) => None,
        }
    }
}

struct Tokens<'t>(&'t str);

const fn is_word_start(char: char) -> bool {
    char.is_ascii_alphabetic() || matches!(char, '_' | '$') || char as u32 >= 0xA0
}

const fn is_word(char: char) -> bool {
    is_word_start(char) || char.is_ascii_digit() || matches!(char, '.' | '-')
}

impl<'t> Tokens<'t> {
    fn skip(&mut self) {
        loop {
            self.0 = self.0.trim_start_matches(|char| char <= ' ');
            if let Some(rest) = self.0.strip_prefix("/*") {
                self.0 = rest.find("*/").map_or("", |end| &rest[end + 2..]);
            } else if let Some(rest) = self.0.strip_prefix('/') {
                self.0 = rest.find(['\n', '\r']).map_or("", |end| &rest[end..]);
            } else {
                return;
            }
        }
    }

    fn quoted(&mut self, quote: char) -> Cow<'t, str> {
        let body = &self.0[1..];
        let end = body.find([quote, '\n', '\r']).unwrap_or(body.len());
        if !body[..end].contains('\\') {
            self.0 = body[end..].strip_prefix(quote).unwrap_or_else(|| &body[end..]);
            return Cow::Borrowed(&body[..end]);
        }
        let mut text = String::new();
        let mut chars = body.char_indices().peekable();
        while let Some((at, char)) = chars.next() {
            if char == quote || char == '\n' || char == '\r' {
                self.0 = &body[at + usize::from(char == quote)..];
                return Cow::Owned(text);
            }
            if char != '\\' {
                text.push(char);
                continue;
            }
            let Some((_, escaped)) = chars.next() else { break };
            match escaped {
                'a' => text.push('\u{7}'),
                'b' => text.push('\u{8}'),
                'f' => text.push('\u{c}'),
                'n' => text.push('\n'),
                'r' => text.push('\r'),
                't' => text.push('\t'),
                'v' => text.push('\u{b}'),
                '0'..='7' => {
                    let mut code = escaped.to_digit(8).unwrap_or_default();
                    let limit = if escaped <= '3' { 2 } else { 1 };
                    for _ in 0..limit {
                        match chars.peek().and_then(|(_, next)| next.to_digit(8)) {
                            Some(digit) => {
                                code = code * 8 + digit;
                                chars.next();
                            }
                            None => break,
                        }
                    }
                    text.extend(char::from_u32(code));
                }
                other => text.push(other),
            }
        }
        self.0 = "";
        Cow::Owned(text)
    }

    fn next(&mut self) -> Option<Token<'t>> {
        self.skip();
        let first = self.0.chars().next()?;
        let unsigned = self.0.strip_prefix('-').unwrap_or(self.0);
        if unsigned.starts_with(|char: char| char.is_ascii_digit() || char == '.') {
            let mut dot = false;
            let end = unsigned
                .find(|char: char| {
                    let first_dot = char == '.' && !dot;
                    dot |= first_dot;
                    !first_dot && !char.is_ascii_digit()
                })
                .unwrap_or(unsigned.len());
            self.0 = &unsigned[end..];
            return Some(Token::Number);
        }
        if is_word_start(first) {
            let end = self.0.find(|char| !is_word(char)).unwrap_or(self.0.len());
            let (word, rest) = self.0.split_at(end);
            self.0 = rest;
            return Some(Token::Word(word));
        }
        if first == '"' || first == '\'' {
            return Some(Token::Quoted(self.quoted(first)));
        }
        self.0 = &self.0[first.len_utf8()..];
        Some(Token::Char(first))
    }
}

pub struct Jaas<'t> {
    pub module: Module,
    pub options: Vec<(Cow<'t, str>, Cow<'t, str>)>,
}

impl<'t> Jaas<'t> {
    pub fn parse(text: &'t str) -> Result<Self, String> {
        let mut tokens = Tokens(text);
        let mut entries = Vec::new();
        while let Some(token) = tokens.next() {
            let name = token.text();
            let flag = tokens
                .next()
                .ok_or("Login module control flag not specified in JAAS config")?
                .text()
                .ok_or("Login module control flag is not available in the JAAS config")?;
            if !FLAGS.contains(&flag.to_uppercase().as_str()) {
                return Err(format!("Invalid login module control flag '{flag}' in JAAS config"));
            }
            let mut options = Vec::new();
            let ended = loop {
                match tokens.next() {
                    None => break false,
                    Some(Token::Char(';')) => break true,
                    Some(key) => {
                        let key = key.text().unwrap_or(Cow::Borrowed("null"));
                        let value = match (tokens.next(), tokens.next()) {
                            (Some(Token::Char('=')), Some(value)) => value.text(),
                            _ => None,
                        };
                        let value = value.ok_or_else(|| {
                            format!("Value not specified for key '{key}' in JAAS config")
                        })?;
                        match options
                            .iter_mut()
                            .find(|(known, _): &&mut (Cow<'t, str>, _)| *known == key)
                        {
                            Some((_, old)) => *old = value,
                            None => options.push((key, value)),
                        }
                    }
                }
            };
            if !ended {
                return Err("JAAS config entry not terminated by semi-colon".into());
            }
            entries.push((name.unwrap_or_default(), options));
        }
        let count = entries.len();
        let Some((name, options)) = entries.pop().filter(|_| count == 1) else {
            return Err(if count == 0 {
                "Login module not specified in JAAS config".into()
            } else {
                format!("JAAS config property contains {count} login modules, should be 1 module")
            });
        };
        let module = MODULES
            .iter()
            .find(|(class, _)| *class == name)
            .map(|&(_, module)| module)
            .ok_or_else(|| format!("the JAAS login module {name} is not supported by Rivule"))?;
        Ok(Self { module, options })
    }
}

#[cfg(test)]
mod tests {
    use super::{Jaas, Module};

    #[test]
    fn a_plain_login_is_read_like_kafkas_jaas_config() -> Result<(), String> {
        let text = r#" org.apache.kafka.common.security.plain.PlainLoginModule Required
            username="alice" /* note */ password='s\"e\tc\101' // end
            ;"#;
        let jaas = Jaas::parse(text)?;
        assert_eq!(jaas.module, Module::Plain);
        let options =
            jaas.options.iter().map(|(key, value)| (&**key, &**value)).collect::<Vec<_>>();
        assert_eq!(options, [("username", "alice"), ("password", "s\"e\tcA")]);
        Ok(())
    }

    #[test]
    fn malformed_jaas_texts_fail_with_kafkas_messages() {
        let plain = "org.apache.kafka.common.security.plain.PlainLoginModule";
        let cases = [
            (String::new(), "Login module not specified in JAAS config"),
            (plain.into(), "Login module control flag not specified in JAAS config"),
            (format!("{plain} maybe;"), "Invalid login module control flag 'maybe' in JAAS config"),
            (
                format!("{plain} required username=1;"),
                "Value not specified for key 'username' in JAAS config",
            ),
            (
                format!("{plain} required username=a"),
                "JAAS config entry not terminated by semi-colon",
            ),
            (
                format!("{plain} required; {plain} required;"),
                "JAAS config property contains 2 login modules, should be 1 module",
            ),
            (
                "x.Other required;".into(),
                "the JAAS login module x.Other is not supported by Rivule",
            ),
            (
                format!("{plain} required password=abc/def;"),
                "JAAS config entry not terminated by semi-colon",
            ),
            (
                format!("{plain} required 1.2.3=x;"),
                "Value not specified for key 'null' in JAAS config",
            ),
        ];
        for (text, message) in cases {
            assert_eq!(Jaas::parse(&text).err().as_deref(), Some(message), "{text}");
        }
    }
}
