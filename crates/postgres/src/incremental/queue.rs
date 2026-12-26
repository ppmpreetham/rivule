use std::collections::VecDeque;
use std::fmt::{self, Display, Formatter};

use rivule_signal::Signal;
use serde::{Deserialize, Serialize};

pub type Edge = Box<[Option<Box<str>>]>;

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Queue {
    pub(super) signals: VecDeque<Signal>,
    pub(super) tables: VecDeque<Request>,
    pub(super) position: Option<Position>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) correlation: Option<Box<str>>,
    #[serde(skip)]
    pub changed: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Position {
    pub keys: Box<[Box<str>]>,
    pub last: Option<Edge>,
    pub end: Edge,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Request {
    pub schema: Box<str>,
    pub table: Box<str>,
    pub condition: Option<Box<str>>,
    pub surrogate: Option<Box<str>>,
    pub signal: Box<str>,
}

impl Request {
    pub fn name(&self) -> String {
        self.to_string()
    }

    pub fn is(&self, name: &str) -> bool {
        let table = name.strip_prefix(&*self.schema).and_then(|rest| rest.strip_prefix('.'));
        table == Some(&*self.table)
    }
}

impl Display for Request {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.schema, self.table)
    }
}

impl Queue {
    pub fn is_empty(&self) -> bool {
        self.signals.is_empty() && self.tables.is_empty()
    }

    pub fn first(&self) -> Option<&Request> {
        self.tables.front()
    }

    pub fn skip(&mut self) {
        self.tables.pop_front();
        (self.position, self.changed) = (None, true);
    }

    pub fn remove(&mut self, stops: impl Fn(&str) -> bool) -> bool {
        let first = self.tables.front().is_some_and(|request| stops(&request.name()));
        if first {
            self.skip();
        }
        self.tables.retain(|request| !stops(&request.name()));
        self.changed = true;
        first
    }
}

#[cfg(test)]
mod tests {
    use super::{Position, Queue, Request};

    fn queue(tables: &[&str]) -> Queue {
        let position = Position { keys: [].into(), last: None, end: [None].into(), rows: None };
        let mut queue = Queue { position: Some(position), ..Queue::default() };
        for &table in tables {
            let (schema, signal) = ("s".into(), "1".into());
            let table = table.into();
            queue.tables.push_back(Request {
                schema,
                table,
                condition: None,
                surrogate: None,
                signal,
            });
        }
        queue
    }

    #[test]
    fn stopping_a_waiting_table_keeps_the_current_position() {
        let mut queue = queue(&["a", "b", "c"]);
        assert!(!queue.remove(|name| name == "s.b"));
        assert!(queue.position.is_some() && queue.tables.len() == 2);
    }

    #[test]
    fn stopping_the_current_table_starts_the_next_one_afresh() {
        let mut queue = queue(&["a", "b", "a"]);
        assert!(queue.remove(|name| name == "s.a"));
        assert_eq!(queue.first().map(|request| &*request.table), Some("b"));
        assert!(queue.position.is_none() && queue.tables.len() == 1);
    }
}
