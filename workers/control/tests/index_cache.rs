#[path = "../src/staging/index_cache.rs"]
mod index_cache;

use std::rc::Rc;

use index_cache::{CacheError, Fetched, IndexCache};

const KEY: &str = "_indexes/job.nzb";

fn nzb(subjects: &[&str]) -> String {
    let files: String = subjects
        .iter()
        .enumerate()
        .map(|(n, subject)| {
            format!(
                r#"<file poster="p" date="1" subject="{subject}"><groups><group>a.b</group></groups>
<segments><segment bytes="10" number="1">m{n}@x</segment></segments></file>"#
            )
        })
        .collect();
    format!(
        r#"<?xml version="1.0"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">{files}</nzb>"#
    )
}

fn fresh(etag: &str, xml: &str) -> Fetched {
    Fetched::Fresh {
        etag: etag.into(),
        xml: xml.into(),
    }
}

fn unchanged(etag: &str) -> Fetched {
    Fetched::Unchanged { etag: etag.into() }
}

#[test]
fn unchanged_etag_reuses_the_parsed_index() {
    let mut cache = IndexCache::default();
    assert_eq!(cache.etag(KEY, None), None);
    let first = cache
        .resolve(KEY, None, fresh("e1", &nzb(&["a", "b"])))
        .unwrap();
    assert_eq!(cache.etag(KEY, None).as_deref(), Some("e1"));
    for _ in 0..3 {
        let again = cache.resolve(KEY, None, unchanged("e1")).unwrap();
        assert!(Rc::ptr_eq(&first, &again));
    }
}

#[test]
fn changed_etag_parses_the_new_index() {
    let mut cache = IndexCache::default();
    let first = cache.resolve(KEY, None, fresh("e1", &nzb(&["a"]))).unwrap();
    let second = cache
        .resolve(KEY, None, fresh("e2", &nzb(&["a", "b"])))
        .unwrap();
    assert!(!Rc::ptr_eq(&first, &second));
    assert_eq!(second.files().len(), 2);
    assert_eq!(cache.etag(KEY, None).as_deref(), Some("e2"));
    assert_eq!(
        cache.resolve(KEY, None, unchanged("e1")).err(),
        Some(CacheError::MissingBody)
    );
}

#[test]
fn malformed_refresh_preserves_a_full_cache_until_a_valid_retry() {
    let mut cache = IndexCache::default();
    let others = ["k0", "k1", "k2"];
    for key in others {
        cache.resolve(key, None, fresh(key, &nzb(&[key]))).unwrap();
    }
    let first = cache.resolve(KEY, None, fresh("e1", &nzb(&["a"]))).unwrap();

    for _ in 0..2 {
        assert_eq!(
            cache.resolve(KEY, None, fresh("e2", "not xml")).err(),
            Some(CacheError::InvalidIndex)
        );
        for key in others {
            assert_eq!(cache.etag(key, None).as_deref(), Some(key));
        }
        assert_eq!(cache.etag(KEY, None).as_deref(), Some("e1"));
        let cached = cache.resolve(KEY, None, unchanged("e1")).unwrap();
        assert!(Rc::ptr_eq(&first, &cached));
        assert_eq!(cached.files()[0].subject, "a");
    }

    let second = cache.resolve(KEY, None, fresh("e2", &nzb(&["b"]))).unwrap();
    assert!(!Rc::ptr_eq(&first, &second));
    assert_eq!(second.files()[0].subject, "b");
    assert_eq!(cache.etag(KEY, None).as_deref(), Some("e2"));
    let cached = cache.resolve(KEY, None, unchanged("e2")).unwrap();
    assert!(Rc::ptr_eq(&second, &cached));
}

#[test]
fn file_order_is_part_of_the_key() {
    let mut cache = IndexCache::default();
    let xml = nzb(&["a", "b", "c"]);
    let all = cache.resolve(KEY, None, fresh("e1", &xml)).unwrap();
    let picked = cache
        .resolve(KEY, Some(&[2, 0]), fresh("e1", &xml))
        .unwrap();
    assert_eq!(all.files().len(), 3);
    assert_eq!(picked.files().len(), 2);
    assert_eq!(picked.files()[0].subject, "c");
    assert_eq!(cache.etag(KEY, Some(&[0, 2])), None);
    let again = cache.resolve(KEY, Some(&[2, 0]), unchanged("e1")).unwrap();
    assert!(Rc::ptr_eq(&picked, &again));
    assert_eq!(
        cache.resolve(KEY, Some(&[9]), fresh("e1", &xml)).err(),
        Some(CacheError::InvalidOrder)
    );
}

#[test]
fn unchanged_without_an_entry_is_an_error() {
    let mut cache = IndexCache::default();
    assert_eq!(
        cache.resolve(KEY, None, unchanged("e1")).err(),
        Some(CacheError::MissingBody)
    );
    assert_eq!(
        cache.resolve(KEY, None, fresh("e1", "not xml")).err(),
        Some(CacheError::InvalidIndex)
    );
}

#[test]
fn forget_and_capacity_bound_the_cache() {
    let mut cache = IndexCache::default();
    let xml = nzb(&["a"]);
    for n in 0..5 {
        cache
            .resolve(&format!("k{n}"), None, fresh("e", &xml))
            .unwrap();
    }
    assert_eq!(cache.etag("k0", None), None);
    assert_eq!(cache.etag("k4", None).as_deref(), Some("e"));
    cache.forget("k4");
    assert_eq!(cache.etag("k4", None), None);
}
