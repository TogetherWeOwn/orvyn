//! Parsed NZB indexes kept for the life of an isolate.
//!
//! Every download step reads the job's index, and a large job runs about a
//! thousand steps. The Files dialog and the queue file move and exclude modes
//! read it again after every edit. Each entry remembers the R2 etag it was parsed from, so a
//! step can fetch with `etagDoesNotMatch` and reuse the parsed copy when R2
//! returns no body. A replaced index has a new etag and is parsed again.

use std::rc::Rc;

use nzb_index::NzbDocument;

const ENTRIES: usize = 4;

/// What a conditional index read returned.
pub enum Fetched {
    /// R2 skipped the body because the etag still matches the cached copy.
    Unchanged { etag: String },
    /// The full index, fetched because nothing was cached or it changed.
    Fresh { etag: String, xml: String },
}

#[derive(Debug, PartialEq, Eq)]
pub enum CacheError {
    /// R2 sent no body for an etag this cache does not hold.
    MissingBody,
    InvalidIndex,
    InvalidOrder,
}

struct Entry {
    key: String,
    order: Option<Vec<usize>>,
    etag: String,
    index: Rc<NzbDocument>,
}

#[derive(Default)]
pub struct IndexCache {
    entries: Vec<Entry>,
}

impl IndexCache {
    /// The etag to send as `etagDoesNotMatch`, if this key and order are cached.
    pub fn etag(&self, key: &str, order: Option<&[usize]>) -> Option<String> {
        self.find(key, order).map(|entry| entry.etag.clone())
    }

    /// Returns the index for a fetch result, parsing only when R2 sent a body.
    pub fn resolve(
        &mut self,
        key: &str,
        order: Option<&[usize]>,
        fetched: Fetched,
    ) -> Result<Rc<NzbDocument>, CacheError> {
        let (etag, xml) = match fetched {
            Fetched::Unchanged { etag } => {
                return match self.find(key, order) {
                    Some(entry) if entry.etag == etag => Ok(entry.index.clone()),
                    _ => Err(CacheError::MissingBody),
                };
            }
            Fetched::Fresh { etag, xml } => (etag, xml),
        };
        let index = NzbDocument::parse(&xml).map_err(|_| CacheError::InvalidIndex)?;
        let index = Rc::new(match order {
            Some(order) => index
                .into_selection(order)
                .ok_or(CacheError::InvalidOrder)?,
            None => index,
        });
        self.entries
            .retain(|entry| !(entry.key == key && entry.order.as_deref() == order));
        if self.entries.len() >= ENTRIES {
            self.entries.remove(0);
        }
        self.entries.push(Entry {
            key: key.to_owned(),
            order: order.map(<[usize]>::to_vec),
            etag,
            index: index.clone(),
        });
        Ok(index)
    }

    /// Drops every cached order of a key that no longer exists.
    pub fn forget(&mut self, key: &str) {
        self.entries.retain(|entry| entry.key != key);
    }

    fn find(&self, key: &str, order: Option<&[usize]>) -> Option<&Entry> {
        self.entries
            .iter()
            .find(|entry| entry.key == key && entry.order.as_deref() == order)
    }
}
