use aws_lambda_events::sqs::SqsMessageAttribute;
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, Clone)]
pub struct MessageHeaders {
    inner: BTreeMap<String, Option<String>>,
}

impl MessageHeaders {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.inner.get(key).and_then(|opt| opt.as_deref())
    }

    pub fn get_or(&self, key: &str, default: &str) -> String {
        self.get(key).unwrap_or(default).to_string()
    }
}

impl From<HashMap<String, SqsMessageAttribute>> for MessageHeaders {
    fn from(map: HashMap<String, SqsMessageAttribute>) -> Self {
        let mut this = BTreeMap::new();

        for (key, value) in map.into_iter() {
            this.insert(key, value.string_value.clone());
        }

        Self { inner: this }
    }
}
