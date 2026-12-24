//! Subjects: which strings are valid, and which subscriptions a subject
//! reaches.
//!
//! Surface:
//! - `valid_subject(s)`: a subject a client may publish to.
//! - `valid_filter(s)`: a subject a client may subscribe to; it may hold
//!   the wildcards `*` (one token) and `>` (one or more tokens, last only).
//! - `valid_token(s)`: one token, such as a queue group name.
//! - `matches(filter, subject)`: whether a subscription reaches a subject.
//! - `covers(outer, inner)`: whether everything `inner` reaches, `outer`
//!   reaches too. What an allow-list of filters is judged with.
//!
//! A token holding a wildcard character with other characters, such as
//! `foo*`, is a literal, as in nats-server.

/// A subject a client may publish to: tokens split by `.`, none empty, no
/// whitespace, no wildcard tokens.
pub fn valid_subject(s: &str) -> bool {
    !s.is_empty() && s.split('.').all(|t| valid_token(t) && t != "*" && t != ">")
}

/// A subject a client may subscribe to. `>` is allowed only as the last
/// token.
pub fn valid_filter(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let tokens: Vec<&str> = s.split('.').collect();
    let last = tokens.len() - 1;
    tokens
        .iter()
        .enumerate()
        .all(|(i, t)| valid_token(t) && (*t != ">" || i == last))
}

/// One token: not empty, no whitespace, no `.`.
pub fn valid_token(t: &str) -> bool {
    !t.is_empty() && !t.bytes().any(|b| b == b'.' || b.is_ascii_whitespace())
}

/// Whether `filter` (a valid filter) reaches `subject` (a valid subject).
pub fn matches(filter: &str, subject: &str) -> bool {
    let mut f = filter.split('.');
    let mut s = subject.split('.');
    loop {
        match (f.next(), s.next()) {
            (Some(">"), Some(_)) => return true,
            (Some("*"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

/// Whether `outer` (a valid filter) reaches every subject `inner` (a valid
/// filter) does. A `*` covers one token that is not `>`; a `>` covers
/// whatever is left, which must be something.
pub fn covers(outer: &str, inner: &str) -> bool {
    let mut o = outer.split('.');
    let mut i = inner.split('.');
    loop {
        match (o.next(), i.next()) {
            (Some(">"), Some(_)) => return true,
            (Some("*"), Some(t)) if t != ">" => {}
            (Some(a), Some(b)) if a == b && a != "*" => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects() {
        assert!(valid_subject("foo"));
        assert!(valid_subject("foo.bar.baz"));
        assert!(valid_subject("foo*"));
        assert!(!valid_subject(""));
        assert!(!valid_subject("foo..bar"));
        assert!(!valid_subject(".foo"));
        assert!(!valid_subject("foo."));
        assert!(!valid_subject("foo bar"));
        assert!(!valid_subject("foo.*"));
        assert!(!valid_subject("foo.>"));
    }

    #[test]
    fn filters() {
        assert!(valid_filter("foo.*.baz"));
        assert!(valid_filter("foo.>"));
        assert!(valid_filter(">"));
        assert!(!valid_filter("foo.>.bar"));
        assert!(!valid_filter("foo..*"));
        assert!(!valid_filter(""));
    }

    #[test]
    fn matching() {
        assert!(matches("foo", "foo"));
        assert!(!matches("foo", "foo.bar"));
        assert!(matches("foo.*", "foo.bar"));
        assert!(!matches("foo.*", "foo"));
        assert!(!matches("foo.*", "foo.bar.baz"));
        assert!(matches("foo.>", "foo.bar.baz"));
        assert!(!matches("foo.>", "foo"));
        assert!(matches(">", "anything.at.all"));
        assert!(matches("*.bar", "foo.bar"));
        assert!(!matches("foo*", "foox"));
    }

    #[test]
    fn covering() {
        assert!(covers("orders.>", "orders.new"));
        assert!(covers("orders.>", "orders.*.eu"));
        assert!(covers("orders.>", "orders.>"));
        assert!(!covers("orders.>", "orders"));
        assert!(covers("orders.*", "orders.new"));
        assert!(covers("orders.*", "orders.*"));
        assert!(!covers("orders.*", "orders.>"));
        assert!(!covers("orders.*", "orders.a.b"));
        assert!(!covers("orders.new", "orders.*"));
        assert!(covers(">", "a"));
        assert!(!covers("a.b", "a"));
    }
}
