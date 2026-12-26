use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(super) struct Batch {
    pub(super) job: String,
    pub(super) server: usize,
    pub(super) ids: Vec<String>,
    #[serde(default)]
    pub(super) posted_at: u64,
    #[serde(default)]
    pub(super) stat: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) snapshot: Option<String>,
    #[serde(default)]
    pub(super) return_counters: bool,
    #[serde(default)]
    pub(super) opaque_names: bool,
    #[serde(default)]
    pub(super) lanes: u32,
    /// The provider object that reads this part of a grouped batch; zero is the provider's
    /// original object.
    #[serde(default)]
    pub(super) shard: u8,
    /// Objects that grouped batches are spread over.
    #[serde(default)]
    pub(super) shards: u8,
}

impl Batch {
    pub(super) fn send_raw(&self, direct_decode: bool) -> bool {
        // Older control treats the entire opaque identity as an output filename.
        self.stat || !direct_decode || !self.opaque_names
    }
}
