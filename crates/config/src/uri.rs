use std::fmt::{self, Display, Formatter};

use crate::java_int;

const fn range(low: u8, high: u8) -> u128 {
    let mut mask = 0;
    let mut c = low;
    while c <= high {
        mask |= 1 << c;
        c += 1;
    }
    mask
}

const fn chars(text: &[u8]) -> u128 {
    let mut mask = 0;
    let mut at = 0;
    while at < text.len() {
        mask |= 1 << text[at];
        at += 1;
    }
    mask
}

const ESCAPED: u128 = 1;
const DIGIT: u128 = range(b'0', b'9');
const ALPHA: u128 = range(b'a', b'z') | range(b'A', b'Z');
const ALPHANUM: u128 = DIGIT | ALPHA;
const HEX: u128 = DIGIT | range(b'a', b'f') | range(b'A', b'F');
const UNRESERVED: u128 = ALPHANUM | chars(b"-_.!~*'()");
const URIC: u128 = chars(b";/?:@&=+$,[]") | UNRESERVED | ESCAPED;
const PATH: u128 = UNRESERVED | ESCAPED | chars(b":@&=+$,;/");
const USER_INFO: u128 = UNRESERVED | ESCAPED | chars(b";:&=+$,");
const REG_NAME: u128 = UNRESERVED | ESCAPED | chars(b"$,;:@&=+");
const SERVER: u128 = USER_INFO | ALPHANUM | chars(b"-.:@[]");
const SERVER_PERCENT: u128 = SERVER | chars(b"%");
const SCHEME: u128 = ALPHA | DIGIT | chars(b"+-.");
const SCOPE_ID: u128 = ALPHANUM | chars(b"_.");

#[derive(Debug, Default, PartialEq, Eq)]
pub struct JavaUri<'u> {
    pub scheme: Option<&'u str>,
    pub opaque: Option<&'u str>,
    pub authority: Option<&'u str>,
    pub user_info: Option<&'u str>,
    pub host: Option<&'u str>,
    pub port: Option<i32>,
    pub path: Option<&'u str>,
    pub query: Option<&'u str>,
    pub fragment: Option<&'u str>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct UriError(Box<str>);

enum Reason {
    Illegal(&'static str),
    Expected(&'static str),
    Text(&'static str),
    Number { at: usize, start: usize, end: usize },
}

struct Failure {
    reason: Reason,
    at: Option<usize>,
}

type Parsed<T> = Result<T, Failure>;

const fn illegal(what: &'static str, at: usize) -> Failure {
    Failure { reason: Reason::Illegal(what), at: Some(at) }
}

const fn expected(what: &'static str, at: usize) -> Failure {
    Failure { reason: Reason::Expected(what), at: Some(at) }
}

const fn text(what: &'static str, at: usize) -> Failure {
    Failure { reason: Reason::Text(what), at: Some(at) }
}

const fn matches(c: u8, mask: u128) -> bool {
    c != 0 && c < 128 && mask & (1 << c) != 0
}

struct Explained<'f> {
    failure: &'f Failure,
    input: &'f str,
}

impl Display for Explained<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Self { failure, input } = self;
        match failure.reason {
            Reason::Illegal(what) => write!(f, "Illegal character in {what}")?,
            Reason::Expected(what) => write!(f, "Expected {what}")?,
            Reason::Text(what) => f.write_str(what)?,
            Reason::Number { at, start, end } => {
                return write!(f, "Error at index {at} in: \"{}\"", &input[start..end]);
            }
        }
        if let Some(at) = failure.at {
            write!(f, " at index {}", input[..at].encode_utf16().count())?;
        }
        write!(f, ": {input}")
    }
}

impl<'u> JavaUri<'u> {
    pub fn parse(input: &'u str) -> Result<Self, UriError> {
        let mut parser = Parser { input, bytes: input.as_bytes(), uri: Self::default(), ipv6: 0 };
        match parser.parse() {
            Ok(()) => Ok(parser.uri),
            Err(failure) => {
                Err(UriError(Explained { failure: &failure, input }.to_string().into()))
            }
        }
    }
}

struct Parser<'u> {
    input: &'u str,
    bytes: &'u [u8],
    uri: JavaUri<'u>,
    ipv6: u32,
}

impl<'u> Parser<'u> {
    const fn at(&self, p: usize, end: usize, c: u8) -> bool {
        p < end && self.bytes[p] == c
    }

    const fn at_pair(&self, p: usize, end: usize) -> bool {
        self.at(p, end, b':') && self.at(p + 1, end, b':')
    }

    fn find(&self, start: usize, end: usize, err: &[u8], stop: &[u8]) -> Option<usize> {
        let span = self.bytes.get(start..end).unwrap_or_default();
        match span.iter().position(|c| err.contains(c) || stop.contains(c)) {
            Some(at) if err.contains(&span[at]) => None,
            Some(at) => Some(start + at),
            None => Some(start.max(end)),
        }
    }

    fn stop(&self, start: usize, end: usize, stop: &[u8]) -> usize {
        self.find(start, end, &[], stop).unwrap_or(start)
    }

    fn escape(&self, p: usize, end: usize) -> Parsed<usize> {
        let Some(c) = self.input[p..].chars().next() else { return Ok(p) };
        if c == '%' {
            let hex = |at: usize| at < end && matches(self.bytes[at], HEX);
            return if hex(p + 1) && hex(p + 2) {
                Ok(p + 3)
            } else {
                Err(text("Malformed escape pair", p))
            };
        }
        let other = u32::from(c) > 128 && !c.is_whitespace() && !c.is_control();
        Ok(if other { p + c.len_utf8() } else { p })
    }

    fn scan(&self, start: usize, end: usize, mask: u128) -> Parsed<usize> {
        let mut p = start;
        while p < end {
            if matches(self.bytes[p], mask) {
                p += 1;
                continue;
            }
            if mask & ESCAPED != 0 {
                let q = self.escape(p, end)?;
                if q > p {
                    p = q;
                    continue;
                }
            }
            break;
        }
        Ok(p)
    }

    fn check(&self, start: usize, end: usize, mask: u128, what: &'static str) -> Parsed<()> {
        let p = self.scan(start, end, mask)?;
        if p < end { Err(illegal(what, p)) } else { Ok(()) }
    }

    fn slice(&self, start: usize, end: usize) -> Option<&'u str> {
        self.input.get(start..end)
    }

    fn parse(&mut self) -> Parsed<()> {
        let n = self.bytes.len();
        let mut p = match self.find(0, n, b"/?#", b":") {
            Some(p) if self.at(p, n, b':') => {
                if p == 0 {
                    return Err(expected("scheme name", 0));
                }
                self.check(0, 1, ALPHA, "scheme name")?;
                self.check(1, p, SCHEME, "scheme name")?;
                self.uri.scheme = self.slice(0, p);
                let p = p + 1;
                if self.at(p, n, b'/') {
                    self.hierarchical(p, n)?
                } else {
                    let q = self.stop(p, n, b"#");
                    if q == p {
                        return Err(expected("scheme-specific part", p));
                    }
                    self.check(p, q, URIC, "opaque part")?;
                    self.uri.opaque = self.slice(p, q);
                    q
                }
            }
            _ => self.hierarchical(0, n)?,
        };
        if self.at(p, n, b'#') {
            self.check(p + 1, n, URIC, "fragment")?;
            self.uri.fragment = self.slice(p + 1, n);
            p = n;
        }
        if p < n { Err(expected("end of URI", p)) } else { Ok(()) }
    }

    fn hierarchical(&mut self, start: usize, n: usize) -> Parsed<usize> {
        let mut p = start;
        if self.at(p, n, b'/') && self.at(p + 1, n, b'/') {
            p += 2;
            let q = self.stop(p, n, b"/?#");
            if q > p {
                p = self.authority(p, q)?;
            } else if q >= n {
                return Err(expected("authority", p));
            }
        }
        let q = self.stop(p, n, b"?#");
        self.check(p, q, PATH, "path")?;
        self.uri.path = self.slice(p, q);
        p = q;
        if self.at(p, n, b'?') {
            p += 1;
            let q = self.stop(p, n, b"#");
            self.check(p, q, URIC, "query")?;
            self.uri.query = self.slice(p, q);
            p = q;
        }
        Ok(p)
    }

    fn authority(&mut self, p: usize, n: usize) -> Parsed<usize> {
        let mask = if self.stop(p, n, b"]") > p { SERVER_PERCENT } else { SERVER };
        let server = self.scan(p, n, mask)? == n;
        let registry_end = self.scan(p, n, REG_NAME)?;
        let registry = registry_end == n;
        if registry && !server {
            self.uri.authority = self.slice(p, n);
            return Ok(n);
        }
        let mut q = p;
        let mut failed = None;
        if server {
            let parsed = self
                .server(p, n)
                .and_then(|q| if q < n { Err(expected("end of authority", q)) } else { Ok(q) });
            match parsed {
                Ok(end) => {
                    q = end;
                    self.uri.authority = self.slice(p, n);
                }
                Err(failure) => {
                    self.uri.user_info = None;
                    self.uri.host = None;
                    self.uri.port = None;
                    failed = Some(failure);
                }
            }
        }
        if q < n {
            if registry {
                self.uri.authority = self.slice(p, n);
            } else if let Some(failure) = failed {
                return Err(failure);
            } else {
                return Err(illegal("authority", if server { q } else { registry_end }));
            }
        }
        Ok(n)
    }

    fn server(&mut self, start: usize, n: usize) -> Parsed<usize> {
        let mut p = start;
        if let Some(q) = self.find(p, n, b"/?#", b"@")
            && self.at(q, n, b'@')
        {
            self.check(p, q, USER_INFO, "user info")?;
            self.uri.user_info = self.slice(p, q);
            p = q + 1;
        }
        if self.at(p, n, b'[') {
            p += 1;
            match self.find(p, n, b"/?#", b"]") {
                Some(q) if q > p && self.at(q, n, b']') => {
                    let r = self.stop(p, q, b"%");
                    if r > p {
                        self.ipv6(p, r)?;
                        if r + 1 == q {
                            return Err(Failure {
                                reason: Reason::Text("scope id expected"),
                                at: None,
                            });
                        }
                        self.check(r + 1, q, SCOPE_ID, "scope id")?;
                    } else {
                        self.ipv6(p, q)?;
                    }
                    self.uri.host = self.slice(p - 1, q + 1);
                    p = q + 1;
                }
                q => {
                    let reason = Reason::Expected("closing bracket for IPv6 address");
                    return Err(Failure { reason, at: q });
                }
            }
        } else {
            p = match self.ipv4(p, n) {
                Some(q) if q > p => q,
                _ => self.hostname(p, n)?,
            };
        }
        if self.at(p, n, b':') {
            p += 1;
            let q = self.stop(p, n, b"/");
            if q > p {
                self.check(p, q, DIGIT, "port number")?;
                let port = java_int(&self.input[p..q]);
                self.uri.port = Some(port.ok_or_else(|| text("Malformed port number", p))?);
                p = q;
            }
        }
        if p < n { Err(expected("port number", p)) } else { Ok(p) }
    }

    fn byte(&self, start: usize, n: usize) -> Parsed<usize> {
        let q = self.scan(start, n, DIGIT)?;
        if q <= start {
            return Ok(q);
        }
        let digits = &self.input[start..q];
        let Some(value) = java_int::<i32>(digits) else {
            let mut value = 0_i32;
            let at = digits.bytes().position(|digit| {
                let next =
                    value.checked_mul(10).and_then(|v| v.checked_add(i32::from(digit - b'0')));
                next.inspect(|&next| value = next).is_none()
            });
            let reason = Reason::Number { at: at.unwrap_or_default(), start, end: q };
            return Err(Failure { reason, at: None });
        };
        Ok(if value > 255 { start } else { q })
    }

    fn scan_ipv4(&self, start: usize, n: usize, strict: bool) -> Parsed<Option<usize>> {
        let m = self.scan(start, n, DIGIT | chars(b"."))?;
        if m <= start || (strict && m != n) {
            return Ok(None);
        }
        let mut p = start;
        let mut q = p;
        for part in 0..4 {
            if part > 0 {
                q = if self.at(p, m, b'.') { p + 1 } else { p };
                if q <= p {
                    return Err(text("Malformed IPv4 address", q));
                }
                p = q;
            }
            q = self.byte(p, m)?;
            if q <= p {
                return Err(text("Malformed IPv4 address", q));
            }
            p = q;
        }
        if q < m { Err(text("Malformed IPv4 address", q)) } else { Ok(Some(q)) }
    }

    fn take_ipv4(&self, start: usize, n: usize, what: &'static str) -> Parsed<usize> {
        match self.scan_ipv4(start, n, true)? {
            Some(p) if p > start => Ok(p),
            _ => Err(expected(what, start)),
        }
    }

    fn ipv4(&mut self, start: usize, n: usize) -> Option<usize> {
        let p = self.scan_ipv4(start, n, false).ok().flatten()?;
        if p > start && p < n && self.bytes[p] != b':' {
            return None;
        }
        if p > start {
            self.uri.host = self.slice(start, p);
        }
        Some(p)
    }

    fn hostname(&mut self, start: usize, n: usize) -> Parsed<usize> {
        let mut p = start;
        let mut last = None;
        loop {
            let q = self.scan(p, n, ALPHANUM)?;
            if q <= p {
                break;
            }
            last = Some(p);
            p = q;
            let q = self.scan(p, n, ALPHANUM | chars(b"-"))?;
            if q > p {
                if self.bytes[q - 1] == b'-' {
                    return Err(illegal("hostname", q - 1));
                }
                p = q;
            }
            if !self.at(p, n, b'.') {
                break;
            }
            p += 1;
            if p >= n {
                break;
            }
        }
        if p < n && !self.at(p, n, b':') {
            return Err(illegal("hostname", p));
        }
        let Some(last) = last else { return Err(expected("hostname", start)) };
        if last > start && !matches(self.bytes[last], ALPHA) {
            return Err(illegal("hostname", last));
        }
        self.uri.host = self.slice(start, p);
        Ok(p)
    }

    fn ipv6(&mut self, start: usize, n: usize) -> Parsed<usize> {
        let mut p = start;
        let mut compressed = false;
        match self.hex_sequence(p, n)? {
            Some(q) => {
                p = q;
                if self.at_pair(p, n) {
                    compressed = true;
                    p = self.hex_post(p + 2, n)?;
                } else if self.at(p, n, b':') {
                    p = self.take_ipv4(p + 1, n, "IPv4 address")?;
                    self.ipv6 += 4;
                }
            }
            None if self.at_pair(p, n) => {
                compressed = true;
                p = self.hex_post(p + 2, n)?;
            }
            None => {}
        }
        let malformed = if p < n {
            "Malformed IPv6 address"
        } else if self.ipv6 > 16 {
            "IPv6 address too long"
        } else if !compressed && self.ipv6 < 16 {
            "IPv6 address too short"
        } else if compressed && self.ipv6 == 16 {
            "Malformed IPv6 address"
        } else {
            return Ok(p);
        };
        Err(text(malformed, start))
    }

    fn hex_post(&mut self, start: usize, n: usize) -> Parsed<usize> {
        if start == n {
            return Ok(start);
        }
        match self.hex_sequence(start, n)? {
            Some(q) if !self.at(q, n, b':') => Ok(q),
            Some(q) => self.embedded(q + 1, n),
            None => self.embedded(start, n),
        }
    }

    fn embedded(&mut self, start: usize, n: usize) -> Parsed<usize> {
        let p = self.take_ipv4(start, n, "hex digits or IPv4 address")?;
        self.ipv6 += 4;
        Ok(p)
    }

    fn hex_sequence(&mut self, start: usize, n: usize) -> Parsed<Option<usize>> {
        let q = self.scan(start, n, HEX)?;
        if q <= start || self.at(q, n, b'.') {
            return Ok(None);
        }
        if q > start + 4 {
            return Err(text("IPv6 hexadecimal digit sequence too long", start));
        }
        self.ipv6 += 2;
        let mut p = q;
        while p < n && self.at(p, n, b':') && !self.at(p + 1, n, b':') {
            p += 1;
            let q = self.scan(p, n, HEX)?;
            if q <= p {
                return Err(expected("digits for an IPv6 address", p));
            }
            if self.at(q, n, b'.') {
                p -= 1;
                break;
            }
            if q > p + 4 {
                return Err(text("IPv6 hexadecimal digit sequence too long", p));
            }
            self.ipv6 += 2;
            p = q;
        }
        Ok(Some(p))
    }
}

#[cfg(test)]
mod tests {
    use super::JavaUri;

    const JAVA: &[(&str, &str)] = &[
        ("", "~|~|~|~|-1||~|~|~"),
        (" http://h", "Illegal character in scheme name at index 0:  http://h"),
        ("#", "~|~|~|~|-1||~||~"),
        ("//", "Expected authority at index 2: //"),
        ("///", "~|~|~|~|-1|/|~|~|~"),
        ("//h/x", "~|h|~|h|-1|/x|~|~|~"),
        ("/x", "~|~|~|~|-1|/x|~|~|~"),
        (":x", "Expected scheme name at index 0: :x"),
        ("?", "~|~|~|~|-1|||~|~"),
        ("1http://h", "Illegal character in scheme name at index 0: 1http://h"),
        ("\u{e9}://h", "Illegal character in scheme name at index 0: \u{e9}://h"),
        ("h\u{20ac}:x", "Illegal character in scheme name at index 1: h\u{20ac}:x"),
        ("ht%tp://h", "Illegal character in scheme name at index 2: ht%tp://h"),
        ("http:", "Expected scheme-specific part at index 5: http:"),
        ("http://", "Expected authority at index 7: http://"),
        ("http://#x", "http|~|~|~|-1||~|x|~"),
        ("http:///x", "http|~|~|~|-1|/x|~|~|~"),
        ("http://:80/x", "http|:80|~|~|-1|/x|~|~|~"),
        ("http://?x", "http|~|~|~|-1||x|~|~"),
        ("http://@h/x", "http|@h||h|-1|/x|~|~|~"),
        ("http://[%x]/x", "Malformed IPv6 address at index 8: http://[%x]/x"),
        ("http://[::]/x", "http|[::]|~|[::]|-1|/x|~|~|~"),
        ("http://[::1", "Expected closing bracket for IPv6 address at index 11: http://[::1"),
        ("http://[::1%]/x", "scope id expected: http://[::1%]/x"),
        ("http://[::1%25]/x", "http|[::1%25]|~|[::1%25]|-1|/x|~|~|~"),
        ("http://[::1%a_b.c]/x", "http|[::1%a_b.c]|~|[::1%a_b.c]|-1|/x|~|~|~"),
        ("http://[::1%a-b]/x", "Illegal character in scope id at index 13: http://[::1%a-b]/x"),
        ("http://[::1%e th]/x", "Illegal character in authority at index 7: http://[::1%e th]/x"),
        (
            "http://[::1%\u{e9}]/x",
            "Illegal character in scope id at index 12: http://[::1%\u{e9}]/x",
        ),
        ("http://[::1%eth0:]/x", "Illegal character in scope id at index 16: http://[::1%eth0:]/x"),
        ("http://[::1%eth0]/x", "http|[::1%eth0]|~|[::1%eth0]|-1|/x|~|~|~"),
        ("http://[::1.2.3.4.5]/x", "Malformed IPv4 address at index 17: http://[::1.2.3.4.5]/x"),
        ("http://[::1.2.3.4]/x", "http|[::1.2.3.4]|~|[::1.2.3.4]|-1|/x|~|~|~"),
        ("http://[::1.2.3.999]/x", "Malformed IPv4 address at index 16: http://[::1.2.3.999]/x"),
        ("http://[::1]/x", "http|[::1]|~|[::1]|-1|/x|~|~|~"),
        ("http://[::1]:/x", "http|[::1]:|~|[::1]|-1|/x|~|~|~"),
        ("http://[::1]:8080/x", "http|[::1]:8080|~|[::1]|8080|/x|~|~|~"),
        ("http://[::1]:x/x", "Illegal character in port number at index 13: http://[::1]:x/x"),
        ("http://[::1]]/x", "Expected port number at index 12: http://[::1]]/x"),
        ("http://[::1]x", "Expected port number at index 12: http://[::1]x"),
        ("http://[::1]x/x", "Expected port number at index 12: http://[::1]x/x"),
        ("http://[::99999999999.1.1.1]/x", "Error at index 9 in: \"99999999999\""),
        ("http://[::ffff:1.2.3.4]/x", "http|[::ffff:1.2.3.4]|~|[::ffff:1.2.3.4]|-1|/x|~|~|~"),
        ("http://[::ffff:1.2.3]/x", "Malformed IPv4 address at index 20: http://[::ffff:1.2.3]/x"),
        ("http://[]/x", "Expected closing bracket for IPv6 address at index 8: http://[]/x"),
        ("http://[1::]/x", "http|[1::]|~|[1::]|-1|/x|~|~|~"),
        (
            "http://[1::2:3:4:5:6:7:8]/x",
            "Malformed IPv6 address at index 8: http://[1::2:3:4:5:6:7:8]/x",
        ),
        (
            "http://[1:2:3:4:5:6:1.2.3.4]/x",
            "http|[1:2:3:4:5:6:1.2.3.4]|~|[1:2:3:4:5:6:1.2.3.4]|-1|/x|~|~|~",
        ),
        ("http://[1:2:3:4:5:6:7::]/x", "http|[1:2:3:4:5:6:7::]|~|[1:2:3:4:5:6:7::]|-1|/x|~|~|~"),
        (
            "http://[1:2:3:4:5:6:7:1.2.3.4]/x",
            "IPv6 address too long at index 8: http://[1:2:3:4:5:6:7:1.2.3.4]/x",
        ),
        (
            "http://[1:2:3:4:5:6:7:8%x]/x",
            "http|[1:2:3:4:5:6:7:8%x]|~|[1:2:3:4:5:6:7:8%x]|-1|/x|~|~|~",
        ),
        (
            "http://[1:2:3:4:5:6:7:8::]/x",
            "Malformed IPv6 address at index 8: http://[1:2:3:4:5:6:7:8::]/x",
        ),
        (
            "http://[1:2:3:4:5:6:7:8:9]/x",
            "IPv6 address too long at index 8: http://[1:2:3:4:5:6:7:8:9]/x",
        ),
        ("http://[1:2:3:4:5:6:7:8]/x", "http|[1:2:3:4:5:6:7:8]|~|[1:2:3:4:5:6:7:8]|-1|/x|~|~|~"),
        ("http://[1:2:3:4:5:6:7]/x", "IPv6 address too short at index 8: http://[1:2:3:4:5:6:7]/x"),
        (
            "http://[12345::1]/x",
            "IPv6 hexadecimal digit sequence too long at index 8: http://[12345::1]/x",
        ),
        (
            "http://[a:b:c:d:e:f:1.2.3.4]/x",
            "http|[a:b:c:d:e:f:1.2.3.4]|~|[a:b:c:d:e:f:1.2.3.4]|-1|/x|~|~|~",
        ),
        (
            "http://[a:b:c:d:e:f:a.b.c.d]/x",
            "Expected IPv4 address at index 20: http://[a:b:c:d:e:f:a.b.c.d]/x",
        ),
        ("http://[fe80::1%25eth0]/x", "http|[fe80::1%25eth0]|~|[fe80::1%25eth0]|-1|/x|~|~|~"),
        ("http://[g::1]/x", "Malformed IPv6 address at index 8: http://[g::1]/x"),
        ("http://[v1.x]/x", "Malformed IPv6 address at index 8: http://[v1.x]/x"),
        ("http://]h%4/x", "Malformed escape pair at index 9: http://]h%4/x"),
        ("http://]h/x", "Illegal character in hostname at index 7: http://]h/x"),
        ("http://0001.2.3.4/x", "http|0001.2.3.4|~|0001.2.3.4|-1|/x|~|~|~"),
        ("http://1.2.3.256/x", "http|1.2.3.256|~|~|-1|/x|~|~|~"),
        ("http://1.2.3.4/x", "http|1.2.3.4|~|1.2.3.4|-1|/x|~|~|~"),
        ("http://1.2.3.4a/x", "http|1.2.3.4a|~|~|-1|/x|~|~|~"),
        ("http://1.2.3/x", "http|1.2.3|~|~|-1|/x|~|~|~"),
        ("http://123/x", "http|123|~|123|-1|/x|~|~|~"),
        ("http://1a.b/x", "http|1a.b|~|1a.b|-1|/x|~|~|~"),
        ("http://99999999999.1.1.1/x", "http|99999999999.1.1.1|~|~|-1|/x|~|~|~"),
        ("http://a b", "Illegal character in authority at index 8: http://a b"),
        ("http://a b@c", "Illegal character in authority at index 8: http://a b@c"),
        ("http://a..b/x", "http|a..b|~|~|-1|/x|~|~|~"),
        ("http://a.1/x", "http|a.1|~|~|-1|/x|~|~|~"),
        ("http://a.1b/x", "http|a.1b|~|~|-1|/x|~|~|~"),
        ("http://a.b./x", "http|a.b.|~|a.b.|-1|/x|~|~|~"),
        ("http://a.b.c.d.e/x", "http|a.b.c.d.e|~|a.b.c.d.e|-1|/x|~|~|~"),
        ("http://a.b-/x", "http|a.b-|~|~|-1|/x|~|~|~"),
        ("http://a.-b/x", "http|a.-b|~|~|-1|/x|~|~|~"),
        ("http://a.b-c.d/x", "http|a.b-c.d|~|a.b-c.d|-1|/x|~|~|~"),
        ("http://a\tb", "Illegal character in authority at index 8: http://a\tb"),
        ("http://h", "http|h|~|h|-1||~|~|~"),
        ("HTTP://h", "HTTP|h|~|h|-1||~|~|~"),
        ("http://h ", "Illegal character in authority at index 8: http://h "),
        ("http://h#x", "http|h|~|h|-1||~|x|~"),
        ("http://h%4/x", "Malformed escape pair at index 8: http://h%4/x"),
        ("http://h%41/x", "http|h%41|~|~|-1|/x|~|~|~"),
        ("http://h.:8/x", "http|h.:8|~|h.|8|/x|~|~|~"),
        (
            "http://H.example.COM:8080/a/b?c=d#e",
            "http|H.example.COM:8080|~|H.example.COM|8080|/a/b|c=d|e|~",
        ),
        ("http://h/", "http|h|~|h|-1|/|~|~|~"),
        ("http://h/ x", "Illegal character in path at index 9: http://h/ x"),
        ("http://h/\tx", "Illegal character in path at index 9: http://h/\tx"),
        ("http://h/#%zz", "Malformed escape pair at index 10: http://h/#%zz"),
        ("http://h/#[x]", "http|h|~|h|-1|/|~|[x]|~"),
        ("http://h/#a#b", "Illegal character in fragment at index 11: http://h/#a#b"),
        ("http://h/#\u{e9} z", "Illegal character in fragment at index 11: http://h/#\u{e9} z"),
        ("http://h/%", "Malformed escape pair at index 9: http://h/%"),
        ("http://h/%%", "Malformed escape pair at index 9: http://h/%%"),
        ("http://h/%41%", "Malformed escape pair at index 12: http://h/%41%"),
        ("http://h/?%zz", "Malformed escape pair at index 10: http://h/?%zz"),
        ("http://h/?[x]", "http|h|~|h|-1|/|[x]|~|~"),
        ("http://h/?a b", "Illegal character in query at index 11: http://h/?a b"),
        ("http://h/?\u{e9}", "http|h|~|h|-1|/|\u{e9}|~|~"),
        ("http://h/[x]", "Illegal character in path at index 9: http://h/[x]"),
        ("http://h/\t", "Illegal character in path at index 9: http://h/\t"),
        ("http://h/\u{80}x", "Illegal character in path at index 9: http://h/\u{80}x"),
        ("http://h/\u{a0}", "Illegal character in path at index 9: http://h/\u{a0}"),
        ("http://h/\u{a0}x", "Illegal character in path at index 9: http://h/\u{a0}x"),
        ("http://h/\u{2028}x", "Illegal character in path at index 9: http://h/\u{2028}x"),
        ("http://h/~user/!$&'()*+,;=:@", "http|h|~|h|-1|/~user/!$&'()*+,;=:@|~|~|~"),
        ("http://h/\u{20ac}x y", "Illegal character in path at index 11: http://h/\u{20ac}x y"),
        ("http://h/a b", "Illegal character in path at index 10: http://h/a b"),
        ("http://h/a\"b", "Illegal character in path at index 10: http://h/a\"b"),
        ("http://h/a%2", "Malformed escape pair at index 10: http://h/a%2"),
        ("http://h/a%2Fb", "http|h|~|h|-1|/a%2Fb|~|~|~"),
        ("http://h/a%zz", "Malformed escape pair at index 10: http://h/a%zz"),
        ("http://h/a;b=c/d", "http|h|~|h|-1|/a;b=c/d|~|~|~"),
        ("http://h/a?b?c", "http|h|~|h|-1|/a|b?c|~|~"),
        ("http://h/a\\b", "Illegal character in path at index 10: http://h/a\\b"),
        ("http://h/a^b", "Illegal character in path at index 10: http://h/a^b"),
        ("http://h/a`b", "Illegal character in path at index 10: http://h/a`b"),
        ("http://h/a{b", "Illegal character in path at index 10: http://h/a{b"),
        ("http://h/a|b", "Illegal character in path at index 10: http://h/a|b"),
        ("http://h/a<b", "Illegal character in path at index 10: http://h/a<b"),
        ("http://h/\u{e9}", "http|h|~|h|-1|/\u{e9}|~|~|~"),
        ("http://h/x", "http|h|~|h|-1|/x|~|~|~"),
        ("http://h-/x", "http|h-|~|~|-1|/x|~|~|~"),
        ("http://-h/x", "http|-h|~|~|-1|/x|~|~|~"),
        ("http://h/\u{1f600} y", "Illegal character in path at index 11: http://h/\u{1f600} y"),
        ("http://h/\u{1f600}/%zz", "Malformed escape pair at index 12: http://h/\u{1f600}/%zz"),
        ("http://h:/", "http|h:|~|h|-1|/|~|~|~"),
        ("http://h:/x", "http|h:|~|h|-1|/x|~|~|~"),
        ("http://h:0/x", "http|h:0|~|h|0|/x|~|~|~"),
        ("http://h:00080/x", "http|h:00080|~|h|80|/x|~|~|~"),
        ("http://h:-1/x", "http|h:-1|~|~|-1|/x|~|~|~"),
        ("http://h:1/x?#", "http|h:1|~|h|1|/x|||~"),
        ("http://h:1:2/x", "http|h:1:2|~|~|-1|/x|~|~|~"),
        ("http://h:2147483647/x", "http|h:2147483647|~|h|2147483647|/x|~|~|~"),
        ("http://h:2147483648/x", "http|h:2147483648|~|~|-1|/x|~|~|~"),
        ("http://h:70000/x", "http|h:70000|~|h|70000|/x|~|~|~"),
        ("http://h:8 /x", "Illegal character in authority at index 10: http://h:8 /x"),
        ("http://h:8080", "http|h:8080|~|h|8080||~|~|~"),
        ("http://h:99999999999/x", "http|h:99999999999|~|~|-1|/x|~|~|~"),
        ("http://h:x/x", "http|h:x|~|~|-1|/x|~|~|~"),
        ("http://h?x", "http|h|~|h|-1||x|~|~"),
        ("http://h@[::1]/x", "http|h@[::1]|h|[::1]|-1|/x|~|~|~"),
        ("http://h[/x", "Illegal character in hostname at index 8: http://h[/x"),
        ("http://h]/x", "Illegal character in hostname at index 8: http://h]/x"),
        ("http://h_1/x", "http|h_1|~|~|-1|/x|~|~|~"),
        ("http://h\u{e9}/x", "http|h\u{e9}|~|~|-1|/x|~|~|~"),
        ("http://localhost:8080", "http|localhost:8080|~|localhost|8080||~|~|~"),
        ("http://u p@h/x", "Illegal character in authority at index 8: http://u p@h/x"),
        ("http://u%40@h/x", "http|u%40@h|u%40|h|-1|/x|~|~|~"),
        ("http://u:%zz@h/x", "Malformed escape pair at index 9: http://u:%zz@h/x"),
        ("http://u:p@h:1/x", "http|u:p@h:1|u:p|h|1|/x|~|~|~"),
        ("http://u@/x", "http|u@|~|~|-1|/x|~|~|~"),
        ("http://u@@h/x", "http|u@@h|~|~|-1|/x|~|~|~"),
        ("http://u[@h/x", "Illegal character in user info at index 8: http://u[@h/x"),
        ("http://u\u{20ac}@h/x", "http|u\u{20ac}@h|u\u{20ac}|h|-1|/x|~|~|~"),
        ("http:/h/x", "http|~|~|~|-1|/h/x|~|~|~"),
        ("http:h/x", "http|~|~|~|-1|~|~|~|h/x"),
        ("https://example.com:443", "https|example.com:443|~|example.com|443||~|~|~"),
        (
            "https://hooks.example.com/services/T000/B000/XXXX",
            "https|hooks.example.com|~|hooks.example.com|-1|/services/T000/B000/XXXX|~|~|~",
        ),
        ("mailto:a@b", "mailto|~|~|~|-1|~|~|~|a@b"),
        ("mailto:\u{e9} b", "Illegal character in opaque part at index 8: mailto:\u{e9} b"),
        ("x", "~|~|~|~|-1|x|~|~|~"),
        ("x:/", "x|~|~|~|-1|/|~|~|~"),
    ];

    fn shape(input: &str) -> String {
        let shown = |part: Option<&str>| part.unwrap_or("~").to_owned();
        match JavaUri::parse(input) {
            Ok(uri) => [
                shown(uri.scheme),
                shown(uri.authority),
                shown(uri.user_info),
                shown(uri.host),
                uri.port.unwrap_or(-1).to_string(),
                shown(uri.path),
                shown(uri.query),
                shown(uri.fragment),
                shown(uri.opaque),
            ]
            .join("|"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn uris_are_parsed_like_java_net_uri() {
        for (input, java) in JAVA {
            assert_eq!(shape(input), *java, "{input}");
        }
    }
}
