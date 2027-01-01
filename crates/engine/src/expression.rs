use std::borrow::Cow;
use std::fmt::Write;

use fancy_regex::{Captures, Regex};

use super::Error;
use super::blocks::BLOCKS;

const CASE: u8 = 1;
const LINES: u8 = 2;
const MULTI: u8 = 4;
const DOT_ALL: u8 = 8;
const UNICODE_CASE: u8 = 16;
const COMMENTS: u8 = 32;
const UNICODE: u8 = 64;

const WORD: &str = "0-9A-Za-z_";
const SPACE: &str = r"\t\n\x0B\f\r\x20";
const HORIZONTAL: &str = r"\x20\t\xA0\x{1680}\x{180E}\x{2000}-\x{200A}\x{202F}\x{205F}\x{3000}";
const VERTICAL: &str = r"\n\x0B\f\r\x{85}\x{2028}\x{2029}";

#[derive(Debug)]
pub struct Expression(Box<(Regex, Box<str>)>);

#[derive(Debug)]
pub struct Replacement(Box<[Part]>);

#[derive(Debug)]
enum Part {
    Text(Box<str>),
    Group(usize),
    Named(Box<str>),
}

enum Atom {
    Char(char),
    Set,
}

struct Reader<'p> {
    text: &'p str,
    at: usize,
    out: String,
    flags: u8,
    groups: usize,
}

type Failure = &'static str;

impl Expression {
    pub fn whole(java: &str, case: bool) -> Result<Self, Error> {
        Self::build(java, case, true)
    }

    pub fn find(java: &str) -> Result<Self, Error> {
        Self::build(java, false, false)
    }

    fn build(java: &str, case: bool, whole: bool) -> Result<Self, Error> {
        let fail = |reason: &str| Error::Expression(java.into(), reason.into());
        let mut reader = Reader {
            text: java,
            at: 0,
            out: String::with_capacity(java.len() + 16),
            flags: if case { CASE } else { 0 },
            groups: 0,
        };
        if whole {
            reader.out.push_str(r"\A(?:");
        }
        reader.sequence(true).map_err(fail)?;
        if whole {
            reader.out.push_str(r")\z");
        }
        let regex = Regex::new(&reader.out).map_err(|error| fail(&error.to_string()))?;
        Ok(Self(Box::new((regex, java.into()))))
    }

    pub fn try_match(&self, text: &str) -> Result<bool, Error> {
        let (regex, java) = &*self.0;
        regex.is_match(text).map_err(|error| {
            Error::Unmatched(java.as_ref().into(), text.into(), error.to_string().into())
        })
    }

    #[must_use]
    pub fn is_match(&self, text: &str) -> bool {
        self.0.0.is_match(text).unwrap_or_else(|error| {
            tracing::warn!(%error, "a pattern gave up on a text, so it does not match");
            false
        })
    }

    fn first<'t>(&self, text: &'t str) -> Option<Captures<'t, str>> {
        self.0.0.captures(text).unwrap_or_else(|error| {
            tracing::warn!(%error, "a pattern gave up on a text, so it does not match");
            None
        })
    }

    fn groups(&self) -> usize {
        self.0.0.captures_len() - 1
    }
}

impl Replacement {
    pub fn new(text: &str, pattern: &Expression) -> Result<Self, Error> {
        let fail = |reason: String| Error::Expression(text.into(), reason.into());
        let count = pattern.groups();
        let mut parts = Vec::new();
        let mut literal = String::new();
        let mut chars = text.chars().peekable();
        while let Some(char) = chars.next() {
            let part = match char {
                '\\' => {
                    let escaped = chars.next().ok_or("character to be escaped is missing");
                    literal.push(escaped.map_err(|reason| fail(reason.into()))?);
                    continue;
                }
                '$' => match chars.next() {
                    Some('{') => {
                        let mut closed = false;
                        let name = chars
                            .by_ref()
                            .take_while(|&char| {
                                closed = char == '}';
                                !closed
                            })
                            .collect::<String>();
                        if !closed {
                            return Err(fail(
                                "named capturing group is missing trailing '}'".into(),
                            ));
                        }
                        if !pattern.0.0.capture_names().flatten().any(|known| known == name) {
                            return Err(fail(format!("No group with name {{{name}}}")));
                        }
                        Part::Named(name.into())
                    }
                    Some(digit @ '0'..='9') => {
                        let mut number = digit as usize - '0' as usize;
                        while let Some(next) = chars.peek().and_then(|char| char.to_digit(10)) {
                            let longer = number * 10 + next as usize;
                            if longer > count {
                                break;
                            }
                            number = longer;
                            chars.next();
                        }
                        if number > count {
                            return Err(fail(format!("No group {number}")));
                        }
                        Part::Group(number)
                    }
                    None => return Err(fail("group index is missing".into())),
                    Some(_) => return Err(fail("Illegal group reference".into())),
                },
                char => {
                    literal.push(char);
                    continue;
                }
            };
            if !literal.is_empty() {
                parts.push(Part::Text(std::mem::take(&mut literal).into()));
            }
            parts.push(part);
        }
        if !literal.is_empty() {
            parts.push(Part::Text(literal.into()));
        }
        Ok(Self(parts.into()))
    }

    pub fn first(&self, pattern: &Expression, text: &str) -> String {
        let Some(found) = pattern.first(text) else { return text.into() };
        let whole = found.get(0).map_or(0..0, |whole| whole.range());
        let mut out = String::with_capacity(text.len());
        out.push_str(&text[..whole.start]);
        for part in &self.0 {
            let group = match part {
                Part::Text(text) => {
                    out.push_str(text);
                    continue;
                }
                Part::Group(at) => found.get(*at),
                Part::Named(name) => found.name(name),
            };
            out.push_str(group.map_or("", |group| group.as_str()));
        }
        out.push_str(&text[whole.end..]);
        out
    }
}

impl Reader<'_> {
    fn peek(&self) -> Option<char> {
        self.text[self.at..].chars().next()
    }

    fn next(&mut self) -> Option<char> {
        let char = self.peek()?;
        self.at += char.len_utf8();
        Some(char)
    }

    fn eat(&mut self, text: &str) -> bool {
        let found = self.text[self.at..].starts_with(text);
        if found {
            self.at += text.len();
        }
        found
    }

    const fn has(&self, flag: u8) -> bool {
        self.flags & flag != 0
    }

    const fn folds(&self) -> bool {
        self.has(CASE) && !self.has(UNICODE_CASE | UNICODE)
    }

    fn sequence(&mut self, top: bool) -> Result<(), Failure> {
        while let Some(char) = self.next() {
            match char {
                '\\' => {
                    if let Atom::Char(char) = self.escape(false)? {
                        self.literal(char);
                    }
                }
                '[' => self.class()?,
                '(' => self.group()?,
                ')' if top => return Err("Unmatched closing ')'"),
                ')' => {
                    self.out.push(')');
                    return Ok(());
                }
                '.' => self.out.push_str(match (self.has(DOT_ALL), self.has(LINES)) {
                    (true, _) => "(?s:.)",
                    (false, true) => r"[^\n]",
                    (false, false) => r"[^\n\r\x{85}\x{2028}\x{2029}]",
                }),
                '^' => self.caret(),
                '$' => self.dollar(self.has(MULTI)),
                '#' if self.has(COMMENTS) => self.comment(),
                char if self.has(COMMENTS) && is_space(char) => {}
                '{' => self.repeat()?,
                '*' | '+' | '?' | '|' => self.out.push(char),
                char => self.literal(char),
            }
        }
        if top { Ok(()) } else { Err("Unclosed group") }
    }

    fn comment(&mut self) {
        let lines = self.has(LINES);
        let ends = |char| {
            char == '\n' || !lines && matches!(char, '\r' | '\u{85}' | '\u{2028}' | '\u{2029}')
        };
        while self.next().is_some_and(|char| !ends(char)) {}
    }

    fn repeat(&mut self) -> Result<(), Failure> {
        let end = self.text[self.at..].find('}').ok_or("Unclosed counted closure")?;
        let bounds = &self.text[self.at..self.at + end];
        let (low, high) = bounds.split_once(',').unwrap_or((bounds, "0"));
        let digits = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit());
        if low.is_empty() || !digits(low) || !digits(high) {
            return Err("Illegal repetition");
        }
        let _ = write!(self.out, "{{{bounds}}}");
        self.at += end + 1;
        Ok(())
    }

    fn caret(&mut self) {
        self.out.push_str(match (self.has(MULTI), self.has(LINES)) {
            (false, _) => r"\A",
            (true, true) => r"(?:\A|(?<=\n)(?!\z))",
            (true, false) => r"(?:\A|(?<=[\n\x{85}\x{2028}\x{2029}])(?!\z)|(?<=\r)(?!\n|\z))",
        });
    }

    fn dollar(&mut self, multi: bool) {
        self.out.push_str(match (multi, self.has(LINES)) {
            (false, true) => r"(?=\n?\z)",
            (false, false) => r"(?:\z|(?=\r\n\z)|(?<!\r)(?=\n\z)|(?=[\r\x{85}\x{2028}\x{2029}]\z))",
            (true, true) => r"(?=\n|\z)",
            (true, false) => r"(?:\z|(?<!\r)(?=\n)|(?=[\r\x{85}\x{2028}\x{2029}]))",
        });
    }

    fn group(&mut self) -> Result<(), Failure> {
        let saved = self.flags;
        if !self.eat("?") {
            self.groups += 1;
            self.out.push('(');
        } else if let Some(kind) =
            [":", "=", "!", ">", "<=", "<!"].into_iter().find(|kind| self.eat(kind))
        {
            let _ = write!(self.out, "(?{kind}");
        } else if self.eat("<") {
            let end = self.text[self.at..]
                .find('>')
                .ok_or("named capturing group is missing trailing '>'")?;
            let name = &self.text[self.at..self.at + end];
            if !name.starts_with(|char: char| char.is_ascii_alphabetic())
                || !name.chars().all(|char| char.is_ascii_alphanumeric())
            {
                return Err("capturing group name does not start with a Latin letter");
            }
            self.at += end + 1;
            self.groups += 1;
            let _ = write!(self.out, "(?<{name}>");
        } else {
            let mut on = true;
            loop {
                let flag = match self.next().ok_or("Unknown inline modifier")? {
                    '-' if on => {
                        on = false;
                        continue;
                    }
                    ')' => {
                        self.fancy_flags(')');
                        return Ok(());
                    }
                    ':' => break,
                    'i' => CASE,
                    'd' => LINES,
                    'm' => MULTI,
                    's' => DOT_ALL,
                    'u' => UNICODE_CASE,
                    'x' => COMMENTS,
                    'U' => UNICODE | UNICODE_CASE,
                    _ => return Err("Unknown inline modifier"),
                };
                self.flags = if on { self.flags | flag } else { self.flags & !flag };
            }
            self.fancy_flags(':');
        }
        self.sequence(false)?;
        self.flags = saved;
        Ok(())
    }

    fn fancy_flags(&mut self, open: char) {
        let case = if self.has(CASE) && !self.folds() { "i" } else { "-i" };
        let _ = write!(self.out, "(?{case}{open}");
    }

    fn literal(&mut self, char: char) {
        if self.folds() && char.is_ascii_alphabetic() {
            let _ =
                write!(self.out, "[{}{}]", char.to_ascii_lowercase(), char.to_ascii_uppercase());
        } else {
            push_char(&mut self.out, char);
        }
    }

    fn set(&mut self, class: &str, negated: bool) {
        let _ = write!(self.out, "[{}{class}]", if negated { "^" } else { "" });
    }

    fn escape(&mut self, in_class: bool) -> Result<Atom, Failure> {
        let char = self.next().ok_or("Unexpected internal error")?;
        let unicode = self.has(UNICODE);
        let shorthand = match char {
            'd' | 'D' if !unicode => Some(("0-9", char == 'D')),
            'w' | 'W' if !unicode => Some((WORD, char == 'W')),
            's' | 'S' if !unicode => Some((SPACE, char == 'S')),
            'h' | 'H' => Some((HORIZONTAL, char == 'H')),
            'v' | 'V' => Some((VERTICAL, char == 'V')),
            _ => None,
        };
        if let Some((class, negated)) = shorthand {
            self.set(class, negated);
            return Ok(Atom::Set);
        }
        let atom = match char {
            'd' | 'D' | 'w' | 'W' | 's' | 'S' => {
                let _ = write!(self.out, r"\{char}");
                Atom::Set
            }
            '0' => Atom::Char(self.octal()?),
            '1'..='9' if !in_class => {
                let mut number = char as usize - '0' as usize;
                while let Some(digit) = self.peek().and_then(|char| char.to_digit(10)) {
                    let longer = number * 10 + digit as usize;
                    if longer > self.groups {
                        break;
                    }
                    number = longer;
                    self.next();
                }
                let case = if self.folds() { "i" } else { "" };
                let _ = write!(self.out, r"(?{case}:\{number})");
                Atom::Set
            }
            'a' => Atom::Char('\x07'),
            'e' => Atom::Char('\x1B'),
            'f' => Atom::Char('\x0C'),
            'n' => Atom::Char('\n'),
            'r' => Atom::Char('\r'),
            't' => Atom::Char('\t'),
            'c' => {
                let control = self.next().ok_or("Illegal control escape sequence")?;
                Atom::Char(
                    char::from_u32(control as u32 ^ 64).ok_or("Illegal control escape sequence")?,
                )
            }
            'x' => Atom::Char(self.hex()?),
            'u' => Atom::Char(self.unicode()?),
            'p' | 'P' => {
                self.property(char == 'P', in_class)?;
                Atom::Set
            }
            'Q' => {
                let end =
                    self.text[self.at..].find(r"\E").map_or(self.text.len(), |end| self.at + end);
                let quoted = &self.text[self.at..end];
                self.at = (end + 2).min(self.text.len());
                for char in quoted.chars() {
                    if in_class {
                        self.class_char(char);
                    } else {
                        self.literal(char);
                    }
                }
                Atom::Set
            }
            'b' | 'B' if !in_class => {
                if self.eat("{") {
                    return Err("\\b{g} is not supported");
                }
                self.out.push_str(boundary(char == 'B', unicode));
                Atom::Set
            }
            'A' | 'G' | 'z' if !in_class => {
                let _ = write!(self.out, r"\{char}");
                Atom::Set
            }
            'Z' if !in_class => {
                self.dollar(false);
                Atom::Set
            }
            'R' if !in_class => {
                self.out.push_str(r"(?:\r\n|[\n\x0B\f\r\x{85}\x{2028}\x{2029}])");
                Atom::Set
            }
            'k' if !in_class => {
                let end =
                    self.text[self.at..].find('>').ok_or("named group is missing trailing '>'")?;
                let case = if self.folds() { "i" } else { "" };
                let _ = write!(self.out, r"(?{case}:\k{})", &self.text[self.at..=self.at + end]);
                self.at += end + 1;
                Atom::Set
            }
            char if char.is_ascii_alphanumeric() => {
                return Err("Illegal/unsupported escape sequence");
            }
            char => Atom::Char(char),
        };
        Ok(atom)
    }

    fn octal(&mut self) -> Result<char, Failure> {
        let digits = self.text[self.at..].bytes().take_while(|byte| (b'0'..=b'7').contains(byte));
        let mut length = digits.count().min(3);
        if length == 3 && self.text.as_bytes()[self.at] > b'3' {
            length = 2;
        }
        if length == 0 {
            return Err("Illegal octal escape sequence");
        }
        let value = u32::from_str_radix(&self.text[self.at..self.at + length], 8);
        self.at += length;
        value.ok().and_then(char::from_u32).ok_or("Illegal octal escape sequence")
    }

    fn hex(&mut self) -> Result<char, Failure> {
        let (digits, skip) = if self.eat("{") {
            let end =
                self.text[self.at..].find('}').ok_or("Unclosed hexadecimal escape sequence")?;
            (&self.text[self.at..self.at + end], end + 1)
        } else {
            (self.text.get(self.at..self.at + 2).ok_or("Illegal hexadecimal escape sequence")?, 2)
        };
        let value = u32::from_str_radix(digits, 16).ok().filter(|_| !digits.starts_with('+'));
        self.at += skip;
        value.and_then(char::from_u32).ok_or("Illegal hexadecimal escape sequence")
    }

    fn code_unit(&mut self) -> Result<u32, Failure> {
        let digits =
            self.text.get(self.at..self.at + 4).ok_or("Illegal Unicode escape sequence")?;
        let value = u32::from_str_radix(digits, 16).ok().filter(|_| !digits.starts_with('+'));
        self.at += 4;
        value.ok_or("Illegal Unicode escape sequence")
    }

    fn unicode(&mut self) -> Result<char, Failure> {
        let high = self.code_unit()?;
        let value = if (0xD800..0xDC00).contains(&high) && self.eat(r"\u") {
            let low = self.code_unit()?;
            if !(0xDC00..0xE000).contains(&low) {
                return Err("a lone surrogate is not supported");
            }
            0x10000 + ((high - 0xD800) << 10) + low.wrapping_sub(0xDC00)
        } else {
            high
        };
        char::from_u32(value).ok_or("a lone surrogate is not supported")
    }

    fn property(&mut self, negated: bool, in_class: bool) -> Result<(), Failure> {
        let name = if self.eat("{") {
            let end = self.text[self.at..].find('}').ok_or("Unclosed character family")?;
            let name = &self.text[self.at..self.at + end];
            self.at += end + 1;
            name
        } else {
            let start = self.at;
            self.next().ok_or("Illegal character family")?;
            &self.text[start..self.at]
        };
        let (set, closed) = self.family(name)?;
        let not = if negated { "^" } else { "" };
        let folding = self.has(CASE) && !self.folds();
        if in_class && folding && !closed {
            return Err(
                "a block or ASCII class inside a character class under UNICODE_CASE is not supported",
            );
        }
        if in_class || !self.has(CASE) {
            let _ = write!(self.out, "[{not}{set}]");
        } else {
            let _ = write!(self.out, "(?-i:[{not}{set}])");
        }
        Ok(())
    }

    fn family(&self, name: &str) -> Result<(Cow<'static, str>, bool), Failure> {
        let caseless = self.has(CASE);
        if let Some((key, value)) = name.split_once('=') {
            return match key.to_ascii_lowercase().as_str() {
                "blk" | "block" => Ok((block(value)?, false)),
                "gc" | "general_category" => {
                    java_property(value, caseless).ok_or("Unknown Unicode property")
                }
                "sc" | "script" => Ok((format!(r"\p{{sc={value}}}").into(), true)),
                _ => Err("Unknown Unicode property"),
            };
        }
        if let Some(name) = name.strip_prefix("In") {
            return Ok((block(name)?, false));
        }
        if let Some(name) = name.strip_prefix("Is") {
            let upper = name.to_uppercase();
            let found = unicode_property(&upper, caseless)
                .or_else(|| unicode_posix(&upper, caseless))
                .map(|set| (Cow::Borrowed(set), true))
                .or_else(|| java_property(name, caseless));
            return Ok(found.unwrap_or_else(|| (format!(r"\p{{sc={name}}}").into(), true)));
        }
        if self.has(UNICODE)
            && let Some(set) = unicode_posix(&name.to_uppercase(), caseless)
        {
            return Ok((set.into(), true));
        }
        java_property(name, caseless).ok_or("Unknown character property name")
    }

    fn class(&mut self) -> Result<(), Failure> {
        self.out.push('[');
        if self.eat("^") {
            self.out.push('^');
        }
        if self.eat("]") {
            self.class_char(']');
        }
        loop {
            let char = self.next().ok_or("Unclosed character class")?;
            let low = match char {
                ']' => {
                    self.out.push(']');
                    return Ok(());
                }
                '[' => {
                    self.class()?;
                    continue;
                }
                '&' if self.eat("&") => {
                    self.out.push_str("&&");
                    continue;
                }
                '#' if self.has(COMMENTS) => {
                    self.comment();
                    continue;
                }
                char if self.has(COMMENTS) && is_space(char) => continue,
                '\\' => match self.escape(true)? {
                    Atom::Char(char) => char,
                    Atom::Set => continue,
                },
                char => char,
            };
            let rest = &self.text[self.at..];
            if !rest.starts_with('-') || rest[1..].starts_with([']', '[']) || rest.len() == 1 {
                self.class_char(low);
                continue;
            }
            self.at += 1;
            let high = match self.next().ok_or("Unclosed character class")? {
                '\\' => match self.escape(true)? {
                    Atom::Char(char) => char,
                    Atom::Set => return Err("Illegal character range"),
                },
                char => char,
            };
            if high < low {
                return Err("Illegal character range");
            }
            self.range(low, high);
        }
    }

    fn class_char(&mut self, char: char) {
        push_char(&mut self.out, char);
        if self.folds() && char.is_ascii_alphabetic() {
            push_char(&mut self.out, swap_case(char));
        }
    }

    fn range(&mut self, low: char, high: char) {
        push_char(&mut self.out, low);
        self.out.push('-');
        push_char(&mut self.out, high);
        if !self.folds() {
            return;
        }
        for (from, to) in [('a', 'z'), ('A', 'Z')] {
            let (start, end) = (low.max(from), high.min(to));
            if start <= end {
                push_char(&mut self.out, swap_case(start));
                self.out.push('-');
                push_char(&mut self.out, swap_case(end));
            }
        }
    }
}

const fn boundary(negated: bool, unicode: bool) -> &'static str {
    match (negated, unicode) {
        (false, true) => r"\b",
        (true, true) => r"\B",
        (false, false) => {
            r"(?:(?<=[0-9A-Za-z_])(?![0-9A-Za-z_])|(?<![0-9A-Za-z_])(?=[0-9A-Za-z_]))"
        }
        (true, false) => r"(?:(?<=[0-9A-Za-z_])(?=[0-9A-Za-z_])|(?<![0-9A-Za-z_])(?![0-9A-Za-z_]))",
    }
}

const CASED: &str = r"\p{Lowercase}\p{Uppercase}\p{Lt}";
const IGNORABLE: &str = r"\x00-\x08\x0E-\x1B\x7F-\x9F\p{Cf}";
const GRAPH: &str = r"[^\p{Z}\p{Cc}\p{Cs}\p{Cn}]";

fn block(name: &str) -> Result<Cow<'static, str>, Failure> {
    let name = name.to_uppercase();
    let (_, low, high) = BLOCKS
        .iter()
        .find(|(names, ..)| names.split('|').any(|known| known == name))
        .ok_or("Unknown character block name")?;
    Ok(if (0xD800..=0xDFFF).contains(low) {
        Cow::Borrowed(r"[^\x00-\x{10FFFF}]")
    } else {
        Cow::Owned(format!(r"\x{{{low:X}}}-\x{{{high:X}}}"))
    })
}

const CATEGORIES: [&str; 38] = [
    "Cn", "Lu", "Ll", "Lt", "Lm", "Lo", "Mn", "Me", "Mc", "Nd", "Nl", "No", "Zs", "Zl", "Zp", "Cc",
    "Cf", "Co", "Cs", "Pd", "Ps", "Pe", "Pc", "Po", "Sm", "Sc", "Sk", "So", "Pi", "Pf", "L", "M",
    "N", "Z", "C", "P", "S", "LC",
];

fn java_property(name: &str, caseless: bool) -> Option<(Cow<'static, str>, bool)> {
    let set = match name {
        "Lu" | "Ll" | "Lt" | "LC" if caseless => r"\p{Lu}\p{Ll}\p{Lt}",
        "LC" => r"\p{Lu}\p{Ll}\p{Lt}",
        "LD" => r"\p{L}\p{Nd}",
        "L1" => return Some((Cow::Borrowed(r"\x00-\xFF"), false)),
        "all" => r"\x00-\x{10FFFF}",
        name if CATEGORIES.contains(&name) => {
            return Some((format!(r"\p{{gc={name}}}").into(), true));
        }
        name => {
            if let Some(set) = ascii_posix(name, caseless) {
                return Some((Cow::Borrowed(set), false));
            }
            return java_family(name, caseless).map(|set| (set, true));
        }
    };
    Some((Cow::Borrowed(set), true))
}

fn unicode_property(name: &str, caseless: bool) -> Option<&'static str> {
    Some(match name.replace('_', "").as_str() {
        "LOWERCASE" | "UPPERCASE" | "TITLECASE" if caseless => CASED,
        "LOWERCASE" => r"\p{Lowercase}",
        "UPPERCASE" => r"\p{Uppercase}",
        "TITLECASE" => r"\p{Lt}",
        "ALPHABETIC" => r"\p{Alphabetic}",
        "ASSIGNED" => r"\P{Cn}",
        "CONTROL" => r"\p{Cc}",
        "HEXDIGIT" => r"\p{Nd}\p{Hex_Digit}",
        "IDEOGRAPHIC" => r"\p{Ideographic}",
        "JOINCONTROL" => r"\p{Join_Control}",
        "LETTER" => r"\p{L}",
        "NONCHARACTERCODEPOINT" => r"\p{Noncharacter_Code_Point}",
        "PUNCTUATION" => r"\p{P}",
        "WHITESPACE" => r"\p{White_Space}",
        "WORD" => r"\p{Alphabetic}\p{Mn}\p{Me}\p{Mc}\p{Nd}\p{Pc}\p{Join_Control}",
        "EMOJI" => r"\p{Emoji}",
        "EMOJIPRESENTATION" => r"\p{Emoji_Presentation}",
        "EMOJIMODIFIER" => r"\p{Emoji_Modifier}",
        "EMOJIMODIFIERBASE" => r"\p{Emoji_Modifier_Base}",
        "EMOJICOMPONENT" => r"\p{Emoji_Component}",
        "EXTENDEDPICTOGRAPHIC" => r"\p{Extended_Pictographic}",
        _ => return None,
    })
}

fn ascii_posix(name: &str, caseless: bool) -> Option<&'static str> {
    Some(match name {
        "Lower" | "Upper" if caseless => "[:alpha:]",
        "Lower" => "[:lower:]",
        "Upper" => "[:upper:]",
        "ASCII" => "[:ascii:]",
        "Alpha" => "[:alpha:]",
        "Digit" => "[:digit:]",
        "Alnum" => "[:alnum:]",
        "Punct" => "[:punct:]",
        "Graph" => "[:graph:]",
        "Print" => "[:print:]",
        "Blank" => "[:blank:]",
        "Cntrl" => "[:cntrl:]",
        "XDigit" => "[:xdigit:]",
        "Space" => "[:space:]",
        _ => return None,
    })
}

fn unicode_posix(name: &str, caseless: bool) -> Option<&'static str> {
    Some(match name {
        "LOWER" | "UPPER" if caseless => CASED,
        "LOWER" => r"\p{Lowercase}",
        "UPPER" => r"\p{Uppercase}",
        "ALPHA" => r"\p{Alphabetic}",
        "DIGIT" => r"\p{Nd}",
        "ALNUM" => r"\p{Alphabetic}\p{Nd}",
        "PUNCT" => r"\p{P}",
        "GRAPH" => GRAPH,
        "PRINT" => r"[^\p{Z}\p{Cc}\p{Cs}\p{Cn}]\p{Zs}",
        "BLANK" => r"\p{Zs}\t",
        "CNTRL" => r"\p{Cc}",
        "XDIGIT" => r"\p{Nd}\p{Hex_Digit}",
        "SPACE" => r"\p{White_Space}",
        _ => return None,
    })
}

fn java_family(name: &str, caseless: bool) -> Option<Cow<'static, str>> {
    let set = match name {
        "javaLowerCase" | "javaUpperCase" | "javaTitleCase" if caseless => CASED,
        "javaLowerCase" => r"\p{Lowercase}",
        "javaUpperCase" => r"\p{Uppercase}",
        "javaTitleCase" => r"\p{Lt}",
        "javaDigit" => r"\p{Nd}",
        "javaDefined" => r"\P{Cn}",
        "javaLetter" => r"\p{L}",
        "javaLetterOrDigit" => r"\p{L}\p{Nd}",
        "javaJavaIdentifierStart" => r"\p{L}\p{Nl}\p{Sc}\p{Pc}",
        "javaJavaIdentifierPart" => {
            return Some(
                format!(r"\p{{L}}\p{{Nl}}\p{{Sc}}\p{{Pc}}\p{{Nd}}\p{{Mn}}\p{{Mc}}{IGNORABLE}")
                    .into(),
            );
        }
        "javaUnicodeIdentifierStart" => r"\p{ID_Start}\x{2E2F}",
        "javaUnicodeIdentifierPart" => {
            return Some(format!(r"\p{{ID_Continue}}\x{{2E2F}}{IGNORABLE}").into());
        }
        "javaIdentifierIgnorable" => IGNORABLE,
        "javaSpaceChar" => r"\p{Z}",
        "javaWhitespace" => r"\t-\r\x1C-\x1F[\p{Z}&&[^\xA0\x{2007}\x{202F}]]",
        "javaISOControl" => r"\x00-\x1F\x7F-\x9F",
        "javaMirrored" => r"\p{Bidi_Mirrored}",
        "javaAlphabetic" => r"\p{Alphabetic}",
        "javaIdeographic" => r"\p{Ideographic}",
        _ => return None,
    };
    Some(set.into())
}

const fn swap_case(char: char) -> char {
    if char.is_ascii_lowercase() { char.to_ascii_uppercase() } else { char.to_ascii_lowercase() }
}

const fn is_space(char: char) -> bool {
    matches!(char, ' ' | '\t' | '\n' | '\x0B' | '\x0C' | '\r')
}

fn push_char(out: &mut String, char: char) {
    if char.is_alphanumeric() {
        out.push(char);
    } else {
        let _ = write!(out, r"\x{{{:X}}}", char as u32);
    }
}

#[cfg(test)]
mod tests {
    use super::{Expression, Replacement};

    fn whole(pattern: &str, text: &str) -> bool {
        Expression::whole(pattern, false).expect("a valid pattern").is_match(text)
    }

    fn find(pattern: &str, text: &str) -> bool {
        Expression::find(pattern).expect("a valid pattern").is_match(text)
    }

    #[test]
    fn shorthand_classes_are_ascii_like_java() {
        assert!(!whole(r"\w+", "é"));
        assert!(!whole(r"\d", "\u{661}"));
        assert!(!whole(r"\s", "\u{3000}"));
        assert!(whole(r"(?U)\w+", "é"));
        assert!(whole(r"[\w-]+", "a-b_9"));
        assert!(whole(r"[^\d]", "x"));
        assert!(whole(r"\h\v", "\u{a0}\u{85}"));
        assert!(whole(r"\p{Lower}+", "abc"));
        assert!(!whole(r"\p{Lower}", "é"));
        assert!(whole(r"\p{IsLatin}\p{L}", "éé"));
    }

    #[test]
    fn dots_and_anchors_follow_java_line_terminators() {
        assert!(!whole(".", "\r"));
        assert!(!whole(".", "\u{2028}"));
        assert!(whole("(?s).", "\r"));
        assert!(whole("(?d).", "\r"));
        assert!(find("a$", "a\n"));
        assert!(find("a$", "a\r\n"));
        assert!(!find("a$", "a\n\n"));
        assert!(find("(?m)a$", "a\rb"));
        assert!(find("(?m)^b", "a\rb"));
        assert!(!find("(?m)^b", "a\r\nxb"));
        assert!(find(r"a\Z", "a\u{85}"));
    }

    #[test]
    fn case_insensitivity_is_ascii_unless_unicode_case() {
        assert!(whole("(?i)abc", "ABC"));
        assert!(!whole("(?i)é", "É"));
        assert!(whole("(?iu)é", "É"));
        assert!(!whole("(?i)k", "\u{212a}"));
        assert!(whole("(?i)[a-c]+", "AbC"));
        assert!(whole("(?i)[X-c]+", "xYzAbC_^"));
        assert!(Expression::whole("ab", true).expect("valid").is_match("AB"));
        assert!(whole("(?i:a)b", "Ab"));
        assert!(!whole("(?i:a)b", "AB"));
    }

    #[test]
    fn java_syntax_is_translated() {
        assert!(whole(r"\Qa.b\E", "a.b"));
        assert!(!whole(r"\Qa.b\E", "axb"));
        assert!(whole(r"\x41\u0042\0103\cJ", "ABC\n"));
        assert!(whole(r"\uD83D\uDE00", "😀"));
        assert!(whole(r"(a)\1", "aa"));
        assert!(whole(r"(?<word>a)\k<word>", "aa"));
        assert!(whole(r"(?=a)\w(?!b)\w", "ac"));
        assert!(whole(r"(?<=a)b|ab", "ab"));
        assert!(whole(r"a++b", "aab"));
        assert!(whole(r"(?x) a b # note", "ab"));
        assert!(whole(r"[]a]+", "]a"));
        assert!(whole(r"[a-c&&[^b]]+", "ac"));
        assert!(whole(r"\bab\b", "ab"));
        assert!(whole(r"a<b>", "a<b>"));
        assert!(whole("a{2,3}?b{1,}c{2}", "aabbcc"));
        assert!(whole(r"(?i)(a)\1", "aA"));
        assert!(whole(r"(?i)\p{Lower}", "A"));
        assert!(whole("(?x)a#c\rb", "ab"));
        for wrong in [r"\y", r"(a", "a)", r"[a", r"[\1]", "(?q)"] {
            assert!(Expression::find(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn replacements_follow_java_matcher() {
        let pattern = Expression::find("(a)(b)?").expect("valid");
        let replace =
            |text: &str| Replacement::new(text, &pattern).map(|it| it.first(&pattern, "xaay"));
        assert_eq!(replace("[$1$2$10]").expect("valid"), "x[aa0]ay");
        assert_eq!(replace(r"\$1\\").expect("valid"), r"x$1\ay");
        assert!(replace("$3").is_err());
        assert!(replace("$").is_err());
        assert!(replace("${x}").is_err());
        assert!(Replacement::new("${x", &Expression::find("(?<x>a)").expect("valid")).is_err());
        let named = Expression::find("(?<x>a)").expect("valid");
        let text = Replacement::new("${x}!", &named).expect("valid").first(&named, "ba");
        assert_eq!(text, "ba!");
        let alternation = Expression::find("a|ab").expect("valid");
        let text = Replacement::new("z", &alternation).expect("valid").first(&alternation, "ab");
        assert_eq!(text, "zb");
    }

    #[test]
    fn java_families_blocks_and_unicode_classes_match_java() {
        assert!(whole(r"\p{javaLowerCase}\p{javaUpperCase}", "\u{aa}A"));
        assert!(!whole(r"\p{javaLowerCase}", "A"));
        assert!(whole(r"(?i)\p{javaLowerCase}", "A"));
        assert!(whole(r"\p{javaWhitespace}+", "\u{1c}\u{2000}"));
        assert!(!whole(r"\p{javaWhitespace}", "\u{a0}"));
        assert!(whole(r"\p{javaJavaIdentifierStart}\p{javaJavaIdentifierPart}", "$\u{0}"));
        assert!(whole(r"\p{InGreek}\p{Ingreek and coptic}\p{blk=Greek}", "\u{3b1}\u{3b1}\u{3b1}"));
        assert!(whole(r"\p{InLatin-1 Supplement}[^\p{InGreek}]", "\u{e9}a"));
        assert!(!whole(r"\p{InHighSurrogates}", "a"));
        assert!(whole(r"(?U)\p{Alpha}\p{Lower}\p{Space}", "\u{e9}\u{3b1}\u{3000}"));
        assert!(!whole(r"\p{Alpha}", "\u{e9}"));
        assert!(whole(r"(?i)\p{Lu}(?i)\p{IsLowercase}", "aA"));
        assert!(whole(r"\p{IsAlnum}\p{L1}\p{IsLatin}\p{all}", "\u{e9}\u{e9}a\u{1F600}"));
        assert!(!whole(r"(?iu)\p{InBasicLatin}", "\u{212a}"));
        for wrong in [
            r"\p{javaNoSuch}",
            r"\p{InNoSuchBlock}",
            r"\p{InGREEK_AND_COPTIC}",
            r"\p{Lowercase}",
            r"\p{scx=Greek}",
            r"(?U)\p{ascii}",
            r"(?iu)[\p{InBasicLatin}]",
        ] {
            assert!(Expression::find(wrong).is_err(), "{wrong}");
        }
    }
}
