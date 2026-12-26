use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct Batch {
    pub job: String,
    pub server: usize,
    pub ids: Vec<String>,
    #[serde(default)]
    pub posted_at: u64,
    #[serde(default)]
    pub stat: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
    #[serde(default)]
    pub return_counters: bool,
    #[serde(default)]
    pub opaque_names: bool,
    #[serde(default)]
    pub lanes: u32,
    /// The provider object that reads this part of a grouped batch; zero is the provider's
    /// original object.
    #[serde(default)]
    pub shard: u8,
    /// Objects that grouped batches are spread over.
    #[serde(default)]
    pub shards: u8,
}

impl Batch {
    pub fn send_raw(&self, direct_decode: bool) -> bool {
        // Older control treats the entire opaque identity as an output filename.
        self.stat || !direct_decode || !self.opaque_names
    }
}

#[cfg(test)]
mod tests {
    use super::Batch;

    #[test]
    fn direct_decode_requires_a_consumer_that_understands_opaque_names() {
        let legacy = r#"{"job":"fixture","server":0,"ids":["<abc>"],"return_counters":true}"#;
        let mut request: Batch = serde_json::from_str(legacy).unwrap();
        assert!(request.send_raw(true));

        request.opaque_names = true;
        let current: Batch =
            serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
        assert!(!current.send_raw(true));
        assert!(current.send_raw(false));

        request.stat = true;
        assert!(request.send_raw(true));
    }
}
