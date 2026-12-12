//! Answers Discord gave to a live read moments ago, given again to an
//! identical read instead of sending it. The web client refetches a loaded
//! channel at most once per 10 s and otherwise answers from memory.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use serde_json::Value;
use tokio::time::Instant;

/// Recent live answers, keyed by the read that produced them.
pub(crate) struct FreshAnswers {
    window: Duration,
    capacity: usize,
    answers: Mutex<HashMap<String, (Instant, Value)>>,
}

impl FreshAnswers {
    /// The web client's least spacing between two reads of one channel's page.
    pub(crate) const WINDOW: Duration = Duration::from_secs(10);
    /// Most answers kept at once.
    pub(crate) const CAPACITY: usize = 64;

    pub(crate) fn new(window: Duration, capacity: usize) -> Self {
        Self {
            window,
            capacity,
            answers: Mutex::new(HashMap::new()),
        }
    }

    /// Discord's answer to `read`, and how long ago it was given, while that
    /// is within the window.
    pub(crate) fn get(&self, read: &str) -> Option<(Value, Duration)> {
        let answers = self.answers.lock().expect("fresh answers lock");
        let (at, answer) = answers.get(read)?;
        let age = at.elapsed();
        (age < self.window).then(|| (answer.clone(), age))
    }

    /// Keep Discord's answer to `read`. Expired answers are dropped first;
    /// when the store is still full, the oldest answer gives way.
    pub(crate) fn keep(&self, read: String, answer: &Value) {
        let mut answers = self.answers.lock().expect("fresh answers lock");
        let window = self.window;
        answers.retain(|_, (at, _)| at.elapsed() < window);
        if answers.len() >= self.capacity && !answers.contains_key(&read) {
            let oldest = answers
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(read, _)| read.clone());
            if let Some(oldest) = oldest {
                answers.remove(&oldest);
            }
        }
        answers.insert(read, (Instant::now(), answer.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test(start_paused = true)]
    async fn an_answer_is_given_again_only_within_the_window() {
        let answers = FreshAnswers::new(Duration::from_secs(10), 4);
        answers.keep("recent 1".into(), &json!({"n":1}));
        tokio::time::advance(Duration::from_secs(9)).await;
        let (answer, age) = answers.get("recent 1").unwrap();
        assert_eq!(answer, json!({"n":1}));
        assert_eq!(age, Duration::from_secs(9));
        assert!(answers.get("recent 2").is_none());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(answers.get("recent 1").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_store_lets_the_oldest_answer_go() {
        let answers = FreshAnswers::new(Duration::from_secs(10), 2);
        answers.keep("a".into(), &json!(1));
        tokio::time::advance(Duration::from_millis(1)).await;
        answers.keep("b".into(), &json!(2));
        tokio::time::advance(Duration::from_millis(1)).await;
        answers.keep("c".into(), &json!(3));
        assert!(answers.get("a").is_none());
        assert_eq!(answers.get("b").unwrap().0, json!(2));
        assert_eq!(answers.get("c").unwrap().0, json!(3));
        answers.keep("c".into(), &json!(4));
        assert_eq!(answers.get("b").unwrap().0, json!(2));
        assert_eq!(answers.get("c").unwrap().0, json!(4));
    }
}
