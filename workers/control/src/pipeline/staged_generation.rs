use serde::{Deserialize, Serialize};

/// Identity returned by the write that staged a file's object.
#[derive(Serialize, Deserialize)]
pub(super) struct StagedGeneration {
    pub(super) etag: String,
    pub(super) version: String,
    /// Size and upload time the single put returned. `None` in a checkpoint journaled before
    /// they were kept, and for a completed multipart upload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) uploaded_ms: Option<u64>,
}

impl StagedGeneration {
    /// When this write landed, if it staged exactly `bytes`. Otherwise the caller must HEAD
    /// the object to confirm it.
    pub(super) fn landed(&self, bytes: u64) -> Option<u64> {
        self.uploaded_ms.filter(|_| self.size == Some(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::StagedGeneration;

    fn parse(json: &str) -> StagedGeneration {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn a_put_that_kept_its_size_needs_no_head() {
        let put = parse(r#"{"etag":"e","version":"v","size":20480,"uploaded_ms":1700}"#);
        assert_eq!(put.landed(20480), Some(1700));
        assert_eq!(
            put.landed(20481),
            None,
            "a size mismatch is confirmed by HEAD"
        );
    }

    #[test]
    fn an_empty_put_needs_no_head() {
        let put = parse(r#"{"etag":"e","version":"v","size":0,"uploaded_ms":5}"#);
        assert_eq!(put.landed(0), Some(5));
    }

    #[test]
    fn an_older_checkpoint_keeps_the_head() {
        let legacy = parse(r#"{"etag":"e","version":"v"}"#);
        assert_eq!(legacy.landed(0), None);
        assert_eq!(legacy.landed(20480), None);
        let json = serde_json::to_string(&legacy).unwrap();
        assert_eq!(json, r#"{"etag":"e","version":"v"}"#);
    }
}
