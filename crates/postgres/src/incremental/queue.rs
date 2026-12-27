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

    pub fn stop<'a>(&mut self, expanded: &[&'a str]) -> (Vec<&'a str>, bool) {
        let mut current = false;
        let mut stopped = Vec::with_capacity(expanded.len());
        for &id in expanded {
            if self.first().is_some_and(|request| request.is(id)) {
                current = true;
                continue;
            }
            let before = self.tables.len();
            self.tables.retain(|request| !request.is(id));
            if self.tables.len() < before {
                tracing::info!("Removed '{id}' from incremental snapshot collection list.");
                stopped.push(id);
            } else {
                tracing::warn!(
                    "Could not remove '{id}', collection is not part of the incremental snapshot."
                );
            }
        }
        if current {
            self.skip();
        }
        self.changed = true;
        (stopped, current)
    }
}

#[cfg(test)]
mod tests {
    use super::{Position, Queue, Request};

    fn queue(tables: &[&str]) -> Queue {
        let position = Position { last: None, end: [None].into(), rows: None };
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

    fn names(queue: &Queue) -> Vec<&str> {
        queue.tables.iter().map(|request| &*request.table).collect()
    }

    #[test]
    fn stopping_a_waiting_table_keeps_the_current_position() {
        let mut queue = queue(&["a", "b", "c", "b"]);
        assert_eq!(queue.stop(&["s.b", "s.x"]), (vec!["s.b"], false));
        assert!(queue.position.is_some());
        assert_eq!(names(&queue), ["a", "c"]);
    }

    #[test]
    fn stopping_the_current_table_removes_only_its_head_copy_like_java() {
        let mut queue = queue(&["a", "b", "a", "c"]);
        assert_eq!(queue.stop(&["s.a", "s.c"]), (vec!["s.c"], true));
        assert!(queue.position.is_none());
        assert_eq!(names(&queue), ["b", "a"]);
    }
}
