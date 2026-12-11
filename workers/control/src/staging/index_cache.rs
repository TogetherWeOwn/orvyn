use std::rc::Rc;

use nzb_index::NzbDocument;

const ENTRIES: usize = 4;

pub enum Fetched {
    Unchanged { etag: String },
    Fresh { etag: String, xml: String },
}

#[derive(Debug, PartialEq, Eq)]
pub enum CacheError {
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
    pub fn etag(&self, key: &str, order: Option<&[usize]>) -> Option<String> {
        self.find(key, order).map(|entry| entry.etag.clone())
    }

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

    pub fn forget(&mut self, key: &str) {
        self.entries.retain(|entry| entry.key != key);
    }

    fn find(&self, key: &str, order: Option<&[usize]>) -> Option<&Entry> {
        self.entries
            .iter()
            .find(|entry| entry.key == key && entry.order.as_deref() == order)
    }
}
