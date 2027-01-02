#![allow(clippy::disallowed_methods, reason = "tests drive stores directly")]
#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    future::{poll_fn, Future},
    pin::pin,
    task::{Context, Poll, Waker},
};

use chrono::{DateTime, Utc};
use futures_executor::block_on;
use futures_util::{stream, Stream, StreamExt};

use super::*;
use crate::multipart::TransferWindow;
use crate::s3::{
    AddressingStyle, Credentials, Method, S3Config, S3Http, S3Reply, S3Request, S3Store,
};

#[derive(Debug, PartialEq, Eq)]
enum Call {
    Begin(String),
    Part(u16, usize),
    Complete,
    Abort(String, String),
    Empty(String),
    Delete(String),
}

#[derive(Default)]
struct MockStore {
    state: RefCell<StoreState>,
}

#[derive(Default)]
struct StoreState {
    next_id: usize,
    uploads: BTreeMap<String, Vec<Vec<u8>>>,
    files: BTreeMap<String, Vec<u8>>,
    calls: Vec<Call>,
    hold_part: bool,
    borrowed_parts: usize,
    fail_abort: bool,
    fail_delete: bool,
    fail_complete_response: bool,
    /// The streamed part that fails after its first chunk.
    refuse_part: Option<u16>,
    /// The chunks of all streamed parts.
    streamed: Vec<usize>,
}

fn etag(object: &[u8]) -> String {
    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(object))
}

impl MultipartStore for MockStore {
    async fn begin(&self, key: &str) -> Result<String> {
        let mut state = self.state.borrow_mut();
        state.next_id += 1;
        let id = state.next_id.to_string();
        state.uploads.insert(id.clone(), Vec::new());
        state.calls.push(Call::Begin(key.into()));
        Ok(id)
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: &[u8],
    ) -> Result<String> {
        self.state.borrow_mut().borrowed_parts += 1;
        let (_, etag) = self
            .upload_owned_part(key, upload_id, number, bytes.to_vec())
            .await;
        etag
    }

    async fn upload_owned_part(
        &self,
        _: &str,
        upload_id: &str,
        number: u16,
        bytes: Vec<u8>,
    ) -> (Option<Vec<u8>>, Result<String>) {
        if self.state.borrow().hold_part {
            std::future::pending::<()>().await;
        }
        let mut state = self.state.borrow_mut();
        state.calls.push(Call::Part(number, bytes.len()));
        let parts = state.uploads.get_mut(upload_id).unwrap();
        assert_eq!(number as usize, parts.len() + 1);
        parts.push(bytes);
        (None, Ok(format!("etag-{number}")))
    }

    async fn complete(&self, key: &str, upload_id: &str, parts: &[Part]) -> Result<String> {
        let mut state = self.state.borrow_mut();
        let chunks = state.uploads.remove(upload_id).unwrap();
        assert_eq!(chunks.len(), parts.len());
        for (index, part) in parts.iter().enumerate() {
            assert_eq!(usize::from(part.number), index + 1);
            assert_eq!(part.etag, format!("etag-{}", index + 1));
        }
        let object = chunks.concat();
        let etag = etag(&object);
        state.files.insert(key.into(), object);
        state.calls.push(Call::Complete);
        if state.fail_complete_response {
            return Err(failure("complete response lost"));
        }
        Ok(etag)
    }

    async fn abort(&self, key: &str, upload_id: &str) -> Result<()> {
        let mut state = self.state.borrow_mut();
        state.calls.push(Call::Abort(key.into(), upload_id.into()));
        if state.fail_abort {
            return Err(failure("abort"));
        }
        state.uploads.remove(upload_id);
        Ok(())
    }

    async fn put_empty(&self, key: &str) -> Result<()> {
        let mut state = self.state.borrow_mut();
        state.calls.push(Call::Empty(key.into()));
        state.files.insert(key.into(), Vec::new());
        Ok(())
    }
}

impl StagingStore for MockStore {
    async fn read(&self, key: &str) -> Result<(String, ByteStream<'_>)> {
        let key = key.to_owned();
        let etag = etag(
            self.state
                .borrow()
                .files
                .get(&key)
                .ok_or(StorageError::MissingObject)?,
        );
        let body = stream::unfold((key, 0), move |(key, offset)| async move {
            let state = self.state.borrow();
            let file = state.files.get(&key).unwrap();
            if offset == file.len() {
                None
            } else {
                let end = (offset + 127 * 1024).min(file.len());
                Some((Ok(file[offset..end].to_vec()), (key, end)))
            }
        });
        Ok((etag, Box::pin(body)))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let mut state = self.state.borrow_mut();
        state.calls.push(Call::Delete(key.into()));
        if state.fail_delete {
            return Err(failure("delete"));
        }
        state.files.remove(key);
        Ok(())
    }
}

#[derive(Default)]
struct Journal {
    entries: RefCell<BTreeMap<String, Option<String>>>,
    fail_record_id: bool,
}

impl CleanupJournal for Journal {
    async fn pending(&self, job_prefix: &str) -> Result<BTreeMap<String, Option<String>>> {
        Ok(self
            .entries
            .borrow()
            .iter()
            .filter(|(key, _)| key.starts_with(job_prefix))
            .map(|(key, id)| (key.clone(), id.clone()))
            .collect())
    }

    async fn track(&self, key: &str, upload_id: Option<&str>) -> Result<()> {
        if self.fail_record_id && upload_id.is_some() {
            return Err(failure("save upload ID"));
        }
        self.entries
            .borrow_mut()
            .insert(key.into(), upload_id.map(str::to_owned));
        Ok(())
    }

    async fn forget(&self, key: &str) -> Result<()> {
        self.entries.borrow_mut().remove(key);
        Ok(())
    }
}

impl PublicationJournal for Journal {
    async fn reserve(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .entries
            .borrow_mut()
            .entry(key.into())
            .or_default()
            .clone())
    }

    async fn record_upload(&self, key: &str, upload_id: &str) -> Result<()> {
        self.track(key, Some(upload_id)).await
    }
}

fn failure(operation: &'static str) -> StorageError {
    StorageError::Backend {
        operation,
        message: "injected failure".into(),
    }
}

fn assert_clean(store: &MockStore, journal: &Journal) {
    assert!(store.state.borrow().files.is_empty());
    assert!(store.state.borrow().uploads.is_empty());
    assert!(journal.entries.borrow().is_empty());
}

#[test]
fn coalesces_articles_and_retains_only_the_final_r2_object() {
    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    let artifact_bytes = 23 * 750 * 1024;
    let remainder = artifact_bytes - PART_SIZE;
    let destination: Destination<'_, MockStore, MockStore> = Destination::R2(&store);
    let bytes = block_on(run_job(&store, &journal, "job-1", &cancel, async |job| {
        let payloads = stream::iter((0..23).map(|number| Ok(vec![number; 750 * 1024])));
        let artifact = job.stage("archive", payloads).await?;
        assert_eq!(artifact.key(), "_staging/job-1/archive");
        assert_eq!(artifact.bytes(), artifact_bytes as u64);
        assert_eq!(journal.entries.borrow().get(artifact.key()), Some(&None));
        job.publish(&artifact, "downloads/archive", &destination)
            .await?;
        Ok(artifact.bytes())
    }))
    .unwrap();
    assert_eq!(bytes, artifact_bytes as u64);

    let state = store.state.borrow();
    assert!(journal.entries.borrow().is_empty());
    assert!(state.uploads.is_empty());
    assert_eq!(state.borrowed_parts, 0);
    assert_eq!(state.files.len(), 1);
    let output = &state.files["downloads/archive"];
    assert_eq!(output.len(), artifact_bytes);
    for (number, article) in output.as_chunks::<{ 750 * 1024 }>().0.iter().enumerate() {
        assert!(article.iter().all(|&byte| byte == number as u8));
    }
    assert_eq!(
        state.calls,
        [
            Call::Begin("_staging/job-1/archive".into()),
            Call::Part(1, PART_SIZE),
            Call::Part(2, remainder),
            Call::Complete,
            Call::Begin("downloads/archive".into()),
            Call::Part(1, PART_SIZE),
            Call::Part(2, remainder),
            Call::Complete,
            Call::Delete("_staging/job-1/archive".into())
        ]
    );
}

#[test]
fn cleans_completed_and_inflight_staging_on_source_failure() {
    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    let result = block_on(run_job(&store, &journal, "failure", &cancel, async |job| {
        let _ = job
            .stage("file-a", stream::iter([Ok(vec![1, 2, 3])]))
            .await?;
        let chunks = stream::iter([Ok(vec![3; PART_SIZE]), Err(failure("decode"))]);
        let _ = job.stage("file-b", chunks).await?;
        Ok(())
    }));
    assert!(matches!(
        result,
        Err(StorageError::Backend {
            operation: "decode",
            ..
        })
    ));
    assert_clean(&store, &journal);
    let state = store.state.borrow();
    assert!(state.calls.ends_with(&[
        Call::Part(1, PART_SIZE),
        Call::Delete("_staging/failure/file-a".into()),
        Call::Abort("_staging/failure/file-b".into(), "2".into()),
        Call::Delete("_staging/failure/file-b".into()),
    ]));
}

#[test]
fn cancellation_wakes_a_stalled_input_and_waits_for_cleanup() {
    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    let result = block_on(run_job(&store, &journal, "cancel", &cancel, async |job| {
        let input = stream::poll_fn(|_| {
            assert_eq!(
                journal.entries.borrow()["_staging/cancel/file"].as_deref(),
                Some("1")
            );
            cancel.cancel();
            Poll::Pending
        });
        let _ = job.stage("file", input).await?;
        Ok(())
    }));
    assert!(matches!(result, Err(StorageError::Cancelled)));
    assert_clean(&store, &journal);
    assert!(store.state.borrow().calls.ends_with(&[
        Call::Abort("_staging/cancel/file".into(), "1".into()),
        Call::Delete("_staging/cancel/file".into()),
    ]));
}

#[test]
fn preserves_cleanup_records_on_errors_and_retries_only_this_job() {
    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    store.state.borrow_mut().fail_delete = true;
    store.state.borrow_mut().fail_abort = true;
    let result = block_on(run_job(&store, &journal, "retry", &cancel, async |job| {
        let _ = job.stage("file-a", stream::iter([Ok(vec![1])])).await?;
        let _ = job
            .stage("file-b", stream::iter([Err(failure("decode"))]))
            .await?;
        Ok(())
    }));
    let Err(StorageError::Cleanup {
        operation,
        failures,
    }) = result
    else {
        panic!("expected combined operation and cleanup errors");
    };
    assert!(matches!(
        *operation.unwrap(),
        StorageError::Backend {
            operation: "decode",
            ..
        }
    ));
    assert_eq!(failures.len(), 3);
    assert_eq!(journal.entries.borrow().len(), 2);
    assert!(matches!(
        block_on(run_job(
            &store,
            &journal,
            "retry",
            &cancel,
            async |_| Ok(())
        )),
        Err(StorageError::PendingCleanup)
    ));

    store.state.borrow_mut().fail_delete = false;
    store.state.borrow_mut().fail_abort = false;
    block_on(journal.track("_staging/retry-other/file", Some("other"))).unwrap();
    block_on(cleanup_job(&store, &journal, "retry")).unwrap();
    block_on(cleanup_job(&store, &journal, "retry")).unwrap();
    assert_eq!(journal.entries.borrow().len(), 1);
    assert_eq!(
        journal.entries.borrow()["_staging/retry-other/file"].as_deref(),
        Some("other")
    );
    block_on(cleanup_job(&store, &journal, "retry-other")).unwrap();
    assert_clean(&store, &journal);
}

#[test]
fn aborts_known_upload_when_journal_update_fails() {
    let store = MockStore::default();
    let journal = Journal {
        fail_record_id: true,
        ..Default::default()
    };
    let cancel = CancellationToken::new();
    let result = block_on(run_job(
        &store,
        &journal,
        "record-error",
        &cancel,
        async |job| {
            let _ = job.stage("file", stream::iter([Ok(vec![1, 2, 3])])).await?;
            Ok(())
        },
    ));
    assert!(matches!(
        result,
        Err(StorageError::Backend {
            operation: "save upload ID",
            ..
        })
    ));
    assert_clean(&store, &journal);
    assert!(store.state.borrow().calls.contains(&Call::Abort(
        "_staging/record-error/file".into(),
        "1".into()
    )));
}

#[test]
fn durable_stage_aborts_upload_whose_id_was_not_saved() {
    let store = MockStore::default();
    let journal = Journal {
        fail_record_id: true,
        ..Default::default()
    };
    let cancel = CancellationToken::new();
    let result = block_on(async {
        let mut job = StagingJob::resume(&store, &journal, "durable-error", &cancel).await?;
        job.stage("file", stream::iter([Ok(vec![1, 2, 3])])).await
    });
    assert!(matches!(
        result,
        Err(StorageError::Backend {
            operation: "save upload ID",
            ..
        })
    ));
    assert!(store.state.borrow().uploads.is_empty());
    block_on(cleanup_job(&store, &journal, "durable-error")).unwrap();
    assert_clean(&store, &journal);
}

#[test]
fn deletes_object_when_complete_response_is_lost() {
    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    store.state.borrow_mut().fail_complete_response = true;
    let result = block_on(run_job(
        &store,
        &journal,
        "ambiguous",
        &cancel,
        async |job| {
            let _ = job.stage("file", stream::iter([Ok(vec![1])])).await?;
            Ok(())
        },
    ));
    assert!(matches!(
        result,
        Err(StorageError::Backend {
            operation: "complete response lost",
            ..
        })
    ));
    assert_clean(&store, &journal);
    assert!(store.state.borrow().calls.ends_with(&[
        Call::Abort("_staging/ambiguous/file".into(), "1".into()),
        Call::Delete("_staging/ambiguous/file".into())
    ]));
}

#[test]
fn recovers_a_stale_upload_id_after_staging_completed() {
    let store = MockStore::default();
    let journal = Journal::default();
    let key = "_staging/interrupted/file";
    block_on(async {
        let upload_id = store.begin(key).await.unwrap();
        journal.track(key, Some(&upload_id)).await.unwrap();
        let etag = store.upload_part(key, &upload_id, 1, &[1]).await.unwrap();
        store
            .complete(key, &upload_id, &[Part { number: 1, etag }])
            .await
            .unwrap();
        assert!(store.state.borrow().uploads.is_empty());
        assert_eq!(
            journal.entries.borrow()[key].as_deref(),
            Some(upload_id.as_str())
        );

        cleanup_job(&store, &journal, "interrupted").await.unwrap();
        assert_clean(&store, &journal);
        assert!(store
            .state
            .borrow()
            .calls
            .ends_with(&[Call::Abort(key.into(), upload_id), Call::Delete(key.into()),]));
    });
}

struct RequestLog {
    method: Method,
    url: String,
    bytes: usize,
    body_under_1k: Vec<u8>,
}

struct TestHttp {
    replies: RefCell<VecDeque<S3Reply>>,
    calls: RefCell<Vec<RequestLog>>,
    held_parts: RefCell<BTreeMap<u16, Option<Waker>>>,
}

impl TestHttp {
    fn hold_first_two_parts(&self) {
        self.held_parts.borrow_mut().extend([(1, None), (2, None)]);
    }

    fn release_part(&self, part: u16) {
        self.held_parts
            .borrow_mut()
            .remove(&part)
            .unwrap()
            .unwrap()
            .wake();
    }
}

impl S3Http for &TestHttp {
    fn now(&self) -> DateTime<Utc> {
        "2025-03-04T05:06:07Z".parse().unwrap()
    }

    async fn send(&self, request: S3Request<'_>) -> Result<S3Reply> {
        assert_eq!(request.timestamp, "20250304T050607Z");
        assert!(request
            .authorization
            .starts_with("AWS4-HMAC-SHA256 Credential=test-access/"));
        if request.body.len() > 64 * 1024 {
            assert_eq!(request.payload_hash, "UNSIGNED-PAYLOAD");
        } else {
            assert_eq!(request.payload_hash.len(), 64);
        }
        let part = request
            .url
            .split_once("?partNumber=")
            .map(|(_, suffix)| suffix.split_once('&').unwrap().0.parse().unwrap());
        self.calls.borrow_mut().push(RequestLog {
            method: request.method,
            url: request.url,
            bytes: request.body.len(),
            body_under_1k: if request.body.len() < 1024 {
                request.body.to_vec()
            } else {
                Vec::new()
            },
        });
        let response = self
            .replies
            .borrow_mut()
            .pop_front()
            .expect("unexpected request");
        if let Some(part) = part {
            poll_fn(|cx| {
                if let Some(waker) = self.held_parts.borrow_mut().get_mut(&part) {
                    *waker = Some(cx.waker().clone());
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
        }
        Ok(response)
    }
}

fn reply(status: u16, etag: Option<&str>, body: &str) -> S3Reply {
    S3Reply {
        status,
        etag: etag.map(str::to_owned),
        body: body.into(),
    }
}

fn http(replies: impl IntoIterator<Item = S3Reply>) -> TestHttp {
    TestHttp {
        replies: RefCell::new(replies.into_iter().collect()),
        calls: RefCell::new(Vec::new()),
        held_parts: RefCell::default(),
    }
}

fn s3(http: &TestHttp) -> S3Store<&TestHttp> {
    let config = S3Config::new(
        "https://object.example:8443/storage",
        "eu-west-2",
        "test-bucket",
        AddressingStyle::Path,
        Credentials::new("test-access", "test-signing-key"),
    )
    .unwrap();
    S3Store::new(config, http)
}

const INITIATE: &str = r#"<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><UploadId>u+/=&amp;</UploadId></InitiateMultipartUploadResult>"#;
const COMPLETE: &str = r#"<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ETag>"final"</ETag></CompleteMultipartUploadResult>"#;

#[test]
fn overlaps_external_uploads_with_backpressure_and_completes_in_part_order() {
    const SIZE: usize = 8 * 1024 * 1024;
    let cancel = CancellationToken::new();
    let journal = Journal::default();
    let http = http([
        reply(200, None, INITIATE),
        reply(200, Some("first"), ""),
        reply(200, Some("second"), ""),
        reply(200, Some("third"), ""),
        reply(200, None, COMPLETE),
    ]);
    http.hold_first_two_parts();
    let external = s3(&http);
    let destination: Destination<'_, MockStore, _> = Destination::ExternalS3(&external);
    let chunks = Cell::new(0);
    let body = stream::iter([SIZE, SIZE, 3]).map(|size| {
        chunks.set(chunks.get() + 1);
        Ok(vec![17; size])
    });
    let mut transfer = pin!(destination.upload(
        "output",
        Box::pin(body),
        (2 * SIZE + 3) as u64,
        &cancel,
        &journal
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(transfer.as_mut().poll(&mut cx).is_pending());
    assert_eq!(http.calls.borrow().len(), 3);
    assert_eq!(chunks.get(), 2);

    http.release_part(2);
    assert!(transfer.as_mut().poll(&mut cx).is_pending());
    assert_eq!(chunks.get(), 3);
    assert!(http.calls.borrow()[3].url.contains("?partNumber=3&"));

    http.release_part(1);
    assert!(matches!(
        transfer.as_mut().poll(&mut cx),
        Poll::Ready(Ok(()))
    ));
    let calls = http.calls.borrow();
    assert_eq!(
        String::from_utf8_lossy(&calls[4].body_under_1k),
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>first</ETag></Part><Part><PartNumber>2</PartNumber><ETag>second</ETag></Part><Part><PartNumber>3</PartNumber><ETag>third</ETag></Part></CompleteMultipartUpload>"
    );
}

#[test]
fn waits_for_active_external_parts_before_abort_on_failure_or_cancel() {
    const SIZE: usize = 8 * 1024 * 1024;
    for cancel_during_upload in [false, true] {
        let cancel = CancellationToken::new();
        let journal = Journal::default();
        let second = if cancel_during_upload {
            reply(200, Some("second"), "")
        } else {
            reply(503, None, "")
        };
        let http = http([
            reply(200, None, INITIATE),
            reply(200, Some("first"), ""),
            second,
            reply(204, None, ""),
        ]);
        http.hold_first_two_parts();
        let external = s3(&http);
        let destination: Destination<'_, MockStore, _> = Destination::ExternalS3(&external);
        let body = stream::iter((0..3).map(|_| Ok(vec![42; SIZE])));
        let mut transfer = pin!(destination.upload(
            "output",
            Box::pin(body),
            (3 * SIZE) as u64,
            &cancel,
            &journal
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(transfer.as_mut().poll(&mut cx).is_pending());
        if cancel_during_upload {
            cancel.cancel();
        }
        http.release_part(2);
        assert!(transfer.as_mut().poll(&mut cx).is_pending());
        assert_eq!(http.calls.borrow().len(), 3);

        http.release_part(1);
        let result = transfer.as_mut().poll(&mut cx);
        if cancel_during_upload {
            assert!(matches!(result, Poll::Ready(Err(StorageError::Cancelled))));
        } else {
            assert!(matches!(
                result,
                Poll::Ready(Err(StorageError::S3Status {
                    operation: "UploadPart",
                    status: 503
                }))
            ));
        }
        let calls = http.calls.borrow();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[3].method, Method::Delete);
    }
}

#[test]
fn streams_staged_artifact_to_external_s3_and_removes_temporary_r2_data() {
    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    let http = http([
        reply(200, None, INITIATE),
        reply(200, Some("\"etag&1\""), ""),
        reply(200, Some("\"etag2\""), ""),
        reply(200, Some("\"etag3\""), ""),
        reply(200, None, COMPLETE),
    ]);
    let external = s3(&http);
    let destination: Destination<'_, MockStore, _> = Destination::ExternalS3(&external);
    block_on(run_job(
        &store,
        &journal,
        "external",
        &cancel,
        async |job| {
            let input = stream::iter((0..17).map(|_| Ok(vec![23; 1024 * 1024])));
            let artifact = job.stage("video", input).await?;
            job.publish(&artifact, "files/video + part", &destination)
                .await
        },
    ))
    .unwrap();
    assert_clean(&store, &journal);

    assert!(http.replies.borrow().is_empty());
    let calls = http.calls.borrow();
    let object = "https://object.example:8443/storage/test-bucket/files/video%20%2B%20part";
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0].method, Method::Post);
    assert_eq!(calls[0].url, format!("{object}?uploads="));
    assert_eq!(calls[1].method, Method::Put);
    assert_eq!(
        calls[1].url,
        format!("{object}?partNumber=1&uploadId=u%2B%2F%3D%26")
    );
    assert_eq!(calls[1].bytes, PART_SIZE / 2);
    assert_eq!(calls[2].method, Method::Put);
    assert_eq!(
        calls[2].url,
        format!("{object}?partNumber=2&uploadId=u%2B%2F%3D%26")
    );
    assert_eq!(calls[2].bytes, PART_SIZE / 2);
    assert_eq!(calls[3].method, Method::Put);
    assert_eq!(
        calls[3].url,
        format!("{object}?partNumber=3&uploadId=u%2B%2F%3D%26")
    );
    assert_eq!(calls[3].bytes, 1024 * 1024);
    assert_eq!(calls[4].method, Method::Post);
    assert_eq!(calls[4].url, format!("{object}?uploadId=u%2B%2F%3D%26"));
    assert_eq!(
        String::from_utf8_lossy(&calls[4].body_under_1k),
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>&quot;etag&amp;1&quot;</ETag></Part><Part><PartNumber>2</PartNumber><ETag>&quot;etag2&quot;</ETag></Part><Part><PartNumber>3</PartNumber><ETag>&quot;etag3&quot;</ETag></Part></CompleteMultipartUpload>"
    );
}

#[test]
fn aborts_destination_on_part_and_embedded_completion_failures() {
    for (failure_response, expected_operation) in [
        (reply(503, None, ""), "UploadPart"),
        (
            reply(200, None, " \n<Error><Code>InternalError</Code></Error>"),
            "CompleteMultipartUpload",
        ),
    ] {
        let store = MockStore::default();
        let journal = Journal::default();
        let cancel = CancellationToken::new();
        let mut replies = vec![reply(200, None, INITIATE)];
        if expected_operation == "CompleteMultipartUpload" {
            replies.push(reply(200, Some("\"tag\""), ""));
        }
        replies.push(failure_response);
        replies.push(reply(404, None, "<Error><Code>NoSuchUpload</Code></Error>"));
        let http = http(replies);
        let external = s3(&http);
        let destination: Destination<'_, MockStore, _> = Destination::ExternalS3(&external);
        let err = block_on(run_job(
            &store,
            &journal,
            "s3-error",
            &cancel,
            async |job| {
                let artifact = job.stage("file", stream::iter([Ok(vec![42])])).await?;
                job.publish(&artifact, "file", &destination).await
            },
        ))
        .unwrap_err();

        match err {
            StorageError::S3Status {
                operation,
                status: 503,
            }
            | StorageError::S3Response(operation) => assert_eq!(operation, expected_operation),
            other => panic!("unexpected error: {other:?}"),
        }
        assert_clean(&store, &journal);
        let calls = http.calls.borrow();
        let abort = calls.last().unwrap();
        assert_eq!(abort.method, Method::Delete);
        assert!(abort.url.ends_with("?uploadId=u%2B%2F%3D%26"));
    }
}

#[test]
fn publishes_empty_objects_and_rejects_reserved_final_keys() {
    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    let http = http([reply(200, None, "")]);
    let external = s3(&http);
    let destination: Destination<'_, MockStore, _> = Destination::ExternalS3(&external);
    block_on(run_job(&store, &journal, "empty", &cancel, async |job| {
        let artifact = job.stage("file", stream::empty()).await?;
        assert_eq!(artifact.bytes(), 0);
        assert!(matches!(
            job.publish(&artifact, artifact.key(), &destination).await,
            Err(StorageError::InvalidKey)
        ));
        job.publish(&artifact, "file", &destination).await
    }))
    .unwrap();
    assert_clean(&store, &journal);
    let calls = http.calls.borrow();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].method, Method::Put);
    assert_eq!(calls[0].bytes, 0);
}

#[test]
fn publishes_a_staged_object_only_while_it_is_unchanged() {
    let store = MockStore::default();
    let destination: Destination<'_, MockStore, MockStore> = Destination::R2(&store);
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    let mut job = block_on(StagingJob::resume(&store, &journal, "job", &cancel)).unwrap();
    let staged = block_on(job.stage("file", stream::iter([Ok(vec![1, 2, 3])]))).unwrap();
    let scopes = block_on(StagedScopes::load(&journal, [("job", "file")])).unwrap();
    let resumed = scopes.artifact("job", "file", 3).unwrap().unwrap();
    let resumed = resumed.with_etag(staged.etag().map(str::to_owned));
    let set = |bytes: [u8; 3]| {
        let mut state = store.state.borrow_mut();
        state.files.insert(staged.key().to_owned(), bytes.into());
    };

    set([1, 2, 4]);
    for artifact in [&staged, &resumed] {
        assert!(matches!(
            block_on(job.publish(artifact, "files/file", &destination)),
            Err(StorageError::ChangedObject)
        ));
    }
    assert!(!store.state.borrow().files.contains_key("files/file"));
    assert!(store.state.borrow().uploads.is_empty());

    set([1, 2, 3]);
    block_on(job.publish(&resumed, "files/file", &destination)).unwrap();
    assert_eq!(store.state.borrow().files["files/file"], [1, 2, 3]);
}

#[test]
fn interrupted_publication_keeps_the_upload_id_for_cleanup() {
    let staging = MockStore::default();
    let final_store = MockStore::default();
    final_store.state.borrow_mut().hold_part = true;
    let journal = Journal::default();
    let final_journal = Journal::default();
    let cancel = CancellationToken::new();
    let destination: Destination<'_, MockStore, MockStore> = Destination::ExternalS3(&final_store);
    let mut job = block_on(StagingJob::resume(
        &staging,
        &journal,
        "interrupted",
        &cancel,
    ))
    .unwrap();
    let artifact = block_on(job.stage("file", stream::iter([Ok(vec![42])]))).unwrap();

    {
        let mut publish =
            pin!(job.publish_journaled(&artifact, "files/file", &destination, &final_journal,));
        let mut context = Context::from_waker(Waker::noop());
        assert!(publish.as_mut().poll(&mut context).is_pending());
    }

    assert!(final_store.state.borrow().uploads.contains_key("1"));
    assert_eq!(
        final_journal.entries.borrow().get("files/file"),
        Some(&Some("1".to_owned()))
    );

    final_store.state.borrow_mut().hold_part = false;
    block_on(job.publish_journaled(&artifact, "files/file", &destination, &final_journal)).unwrap();
    let state = final_store.state.borrow();
    assert!(state.uploads.is_empty());
    assert_eq!(state.files["files/file"], [42]);
    assert_eq!(
        state.calls[..3],
        [
            Call::Begin("files/file".into()),
            Call::Abort("files/file".into(), "1".into()),
            Call::Begin("files/file".into()),
        ]
    );
}

#[test]
fn publishes_externally_copied_parts_only_after_they_are_accepted() {
    use std::{cell::Cell, future::Future, task::Waker};

    let store = MockStore::default();
    let journal = Journal::default();
    let cancel = CancellationToken::new();
    let bytes = 2 * PART_SIZE as u64 + 5;
    let first_ready = Cell::new(false);
    let first_waker = RefCell::<Option<Waker>>::default();
    let copy = |upload_id: &str, number: u16, offset: u64, length: usize| {
        let (store, upload_id) = (&store, upload_id.to_owned());
        let (first_ready, first_waker) = (&first_ready, &first_waker);
        async move {
            let etag = store
                .upload_part("out/file", &upload_id, number, &vec![number as u8; length])
                .await?;
            if number == 1 {
                std::future::poll_fn(|context| {
                    if first_ready.get() {
                        Poll::Ready(())
                    } else {
                        first_waker.replace(Some(context.waker().clone()));
                        Poll::Pending
                    }
                })
                .await;
            }
            Ok((etag, (offset, length)))
        }
    };
    let mut accepted = std::pin::pin!(publish_parts(
        &store,
        "out/file",
        bytes,
        2,
        &cancel,
        &journal,
        copy,
        |parts| {
            assert_eq!(
                parts,
                [
                    (0, PART_SIZE),
                    (PART_SIZE as u64, PART_SIZE),
                    (2 * PART_SIZE as u64, 5)
                ]
            );
            Ok(())
        },
    ));
    let mut context = std::task::Context::from_waker(Waker::noop());
    assert!(accepted.as_mut().poll(&mut context).is_pending());
    assert!(store.state.borrow().calls.contains(&Call::Part(3, 5)));
    first_ready.set(true);
    first_waker.take().unwrap().wake();
    assert!(block_on(accepted).is_ok());
    assert_eq!(store.state.borrow().files["out/file"].len() as u64, bytes);
    assert!(store.state.borrow().uploads.is_empty());

    let rejected = block_on(publish_parts(
        &store,
        "out/other",
        bytes,
        2,
        &cancel,
        &journal,
        copy,
        |_| Err(failure("checksum")),
    ));
    assert!(matches!(
        rejected,
        Err(StorageError::Backend {
            operation: "checksum",
            ..
        })
    ));
    let state = store.state.borrow();
    assert!(!state.files.contains_key("out/other"));
    assert!(state.uploads.is_empty());
    assert!(matches!(state.calls.last(), Some(Call::Abort(key, _)) if key == "out/other"));
    drop(state);

    block_on(publish_parts(
        &store,
        "out/empty",
        0,
        2,
        &cancel,
        &journal,
        copy,
        |parts| {
            assert!(parts.is_empty());
            Ok(())
        },
    ))
    .unwrap();
    assert_eq!(
        store.state.borrow().calls.last(),
        Some(&Call::Empty("out/empty".into()))
    );
}

#[test]
fn rehydrates_requested_artifacts_from_their_journal_records() {
    let journal = Journal::default();
    for (key, upload) in [
        ("_staging/job-1-d0/a", None),
        ("_staging/job-1-d1/b", None),
        ("_staging/job-1-d1/open", Some("upload")),
        ("_staging/job-1-d10/c", None),
        ("_staging/job-1-repair/d", None),
    ] {
        journal
            .entries
            .borrow_mut()
            .insert(key.into(), upload.map(str::to_owned));
    }
    let requested = [
        ("job-1-d1", "b"),
        ("job-1-d0", "a"),
        ("job-1-d10", "c"),
        ("job-1-d1", "open"),
        ("job-1-d0", "gone"),
    ];
    let scopes = block_on(StagedScopes::load(&journal, requested)).unwrap();
    let artifact = scopes.artifact("job-1-d1", "b", 7).unwrap().unwrap();
    assert_eq!(
        (artifact.key(), artifact.bytes()),
        ("_staging/job-1-d1/b", 7)
    );
    assert_eq!(
        scopes.artifact("job-1-d10", "c", 1).unwrap().unwrap().key(),
        "_staging/job-1-d10/c"
    );
    for (scope, name) in [("job-1-d1", "open"), ("job-1-d0", "gone")] {
        assert!(matches!(
            scopes.artifact(scope, name, 1),
            Some(Err(StorageError::ForeignArtifact))
        ));
    }
    assert!(scopes.artifact("job-1-repair", "d", 1).is_none());
    assert!(scopes.artifact("job-1-d0", "b", 1).is_none());

    let empty = block_on(StagedScopes::load(&journal, [])).unwrap();
    assert!(empty.artifact("job-1-d0", "a", 1).is_none());
    assert!(block_on(StagedScopes::load(&journal, [("bad/scope", "a")])).is_err());
}

struct Lending<'a, const STREAMS: bool>(&'a MockStore);

impl<const STREAMS: bool> MultipartStore for Lending<'_, STREAMS> {
    const STREAMS_PARTS: bool = STREAMS;

    async fn begin(&self, key: &str) -> Result<String> {
        self.0.begin(key).await
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: &[u8],
    ) -> Result<String> {
        self.0.upload_part(key, upload_id, number, bytes).await
    }

    async fn upload_stream(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        length: usize,
        mut chunks: PartChunks,
    ) -> Result<String> {
        let mut bytes = Vec::new();
        while let Some(chunk) = chunks.next().await {
            self.0.state.borrow_mut().streamed.push(chunk.len());
            bytes.extend_from_slice(&chunk);
            if self.0.state.borrow().refuse_part == Some(number) {
                return Err(failure("upload"));
            }
        }
        if bytes.len() != length {
            return Err(failure("body ended early"));
        }
        self.upload_part(key, upload_id, number, &bytes).await
    }

    async fn complete(&self, key: &str, upload_id: &str, parts: &[Part]) -> Result<String> {
        self.0.complete(key, upload_id, parts).await
    }

    async fn abort(&self, key: &str, upload_id: &str) -> Result<()> {
        self.0.abort(key, upload_id).await
    }

    async fn put_empty(&self, key: &str) -> Result<()> {
        self.0.put_empty(key).await
    }
}

#[test]
fn borrowing_stores_get_reused_part_buffers_back() {
    const SIZE: usize = 64;
    let store = MockStore::default();
    let lending = Lending::<false>(&store);
    let cancel = CancellationToken::new();
    let chunks = (0..7u8).map(|number| Ok(vec![number; 40]));
    block_on(async {
        let upload_id = lending.begin("out").await?;
        crate::multipart::transfer(
            &lending,
            "out",
            &upload_id,
            stream::iter(chunks),
            280,
            &cancel,
            TransferWindow {
                part_size: SIZE,
                buffers: 2,
            },
        )
        .await
    })
    .unwrap();
    let state = store.state.borrow();
    assert_eq!(state.borrowed_parts, 5);
    let expected: Vec<u8> = (0..7u8).flat_map(|number| [number; 40]).collect();
    assert_eq!(state.files["out"], expected);
    assert_eq!(
        state.calls[1..6],
        [
            Call::Part(1, SIZE),
            Call::Part(2, SIZE),
            Call::Part(3, SIZE),
            Call::Part(4, SIZE),
            Call::Part(5, 24),
        ]
    );
}

/// Uploads `input` to a store that takes parts while they are produced.
fn stream_to(
    store: &MockStore,
    input: impl Stream<Item = Result<Vec<u8>>>,
    bytes: u64,
    cancel: &CancellationToken,
) -> Result<Option<String>> {
    let store = Lending::<true>(store);
    block_on(async {
        let upload_id = store.begin("out").await?;
        let window = TransferWindow::SERIAL;
        crate::multipart::transfer(&store, "out", &upload_id, input, bytes, cancel, window).await
    })
}

/// Chunks that don't line up with the parts, and the most of them that were waiting for the store at once.
fn odd_chunks<'a>(
    store: &'a MockStore,
    total: usize,
    waiting: &'a Cell<usize>,
) -> impl Stream<Item = Result<Vec<u8>>> + 'a {
    stream::unfold(0, move |start| async move {
        let end = total.min(start + 1_000_003);
        waiting.set(
            waiting
                .get()
                .max(end - store.state.borrow().streamed.iter().sum::<usize>()),
        );
        (start < end).then(|| (Ok((start..end).map(|at| (at / 7) as u8).collect()), end))
    })
}

#[test]
fn a_store_that_streams_gets_each_part_while_it_is_produced() {
    let store = MockStore::default();
    let total = 2 * PART_SIZE + 5;
    let waiting = Cell::new(0);
    let input = odd_chunks(&store, total, &waiting);
    stream_to(&store, input, total as u64, &CancellationToken::new()).unwrap();
    let state = store.state.borrow();
    let expected: Vec<u8> = (0..total).map(|at| (at / 7) as u8).collect();
    assert!(state.files["out"] == expected);
    assert_eq!(
        state.calls[1..],
        [
            Call::Part(1, PART_SIZE),
            Call::Part(2, PART_SIZE),
            Call::Part(3, 5),
            Call::Complete,
        ]
    );
    assert!(waiting.get() <= 3 * 1_000_003, "{} bytes", waiting.get());
}

#[test]
fn a_streamed_part_gathers_small_chunks_and_passes_large_ones_on() {
    const SMALL: usize = 4096;
    const LARGE: usize = 3 << 20;
    let store = MockStore::default();
    // One small chunk is left over in the second part.
    let small = (0..=PART_SIZE / SMALL).map(|at| vec![at as u8; SMALL]);
    let input: Vec<_> = small.chain((0..2).map(|at| vec![at; LARGE])).collect();
    let expected = input.concat();
    let total = expected.len() as u64;
    let chunks = stream::iter(input.into_iter().map(Ok));
    stream_to(&store, chunks, total, &CancellationToken::new()).unwrap();
    let state = store.state.borrow();
    let (gathered, rest) = state.streamed.split_at(state.streamed.len() - 3);
    assert!(gathered.len() <= 64, "{} chunks", gathered.len());
    assert_eq!(rest, [SMALL, LARGE, LARGE]);
    assert!(state.files["out"] == expected);
}

#[test]
fn a_streamed_part_reports_what_stopped_it() {
    let stopped = |refuse_part, input: Vec<Result<Vec<u8>>>| {
        let store = MockStore::default();
        store.state.borrow_mut().refuse_part = refuse_part;
        let result = stream_to(&store, stream::iter(input), 20, &CancellationToken::new());
        assert!(store.state.borrow().files.is_empty());
        result.unwrap_err().to_string()
    };
    let decoder = stopped(None, vec![Ok(vec![1; 9]), Err(failure("decode"))]);
    assert_eq!(decoder, failure("decode").to_string());
    let chunks = vec![Ok(vec![1; 9]), Ok(vec![1; 9]), Ok(vec![1; 2])];
    assert_eq!(stopped(Some(1), chunks), failure("upload").to_string());
    for actual in [19, 21] {
        let expected = StorageError::SizeMismatch {
            expected: 20,
            actual: actual as u64,
        };
        let found = stopped(None, vec![Ok(vec![1; actual])]);
        assert_eq!(found, expected.to_string());
    }
}

#[test]
fn upload_rejection_stops_waiting_for_stalled_input() {
    struct ImmediateReject;

    impl MultipartStore for ImmediateReject {
        const STREAMS_PARTS: bool = true;

        async fn begin(&self, _key: &str) -> Result<String> {
            Ok("u-1".to_owned())
        }

        async fn upload_part(
            &self,
            _key: &str,
            _upload_id: &str,
            _number: u16,
            _bytes: &[u8],
        ) -> Result<String> {
            unreachable!()
        }

        async fn upload_stream(
            &self,
            _key: &str,
            _upload_id: &str,
            _number: u16,
            _length: usize,
            chunks: PartChunks,
        ) -> Result<String> {
            drop(chunks);
            Err(failure("upload rejected immediately"))
        }

        async fn complete(&self, _key: &str, _upload_id: &str, _parts: &[Part]) -> Result<String> {
            unreachable!()
        }

        async fn abort(&self, _key: &str, _upload_id: &str) -> Result<()> {
            Ok(())
        }

        async fn put_empty(&self, _key: &str) -> Result<()> {
            unreachable!()
        }
    }

    let store = ImmediateReject;
    let cancel = CancellationToken::new();
    let input = stream::pending::<Result<Vec<u8>>>();
    let result = block_on(crate::multipart::transfer(
        &store,
        "out",
        "u-1",
        input,
        20,
        &cancel,
        TransferWindow::SERIAL,
    ));
    assert_eq!(
        result.unwrap_err().to_string(),
        failure("upload rejected immediately").to_string()
    );
}

#[test]
fn cancelling_a_streamed_part_ends_its_upload() {
    let store = MockStore::default();
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let input = stream::unfold(0, move |sent| {
        let stop = stop.clone();
        async move {
            if sent == 3 {
                stop.cancel();
                std::future::pending::<()>().await;
            }
            Some((Ok(vec![0; 1 << 20]), sent + 1))
        }
    });
    let result = stream_to(&store, input, 1 << 30, &cancel);
    assert!(matches!(result, Err(StorageError::Cancelled)));
    assert_eq!(store.state.borrow().calls.len(), 1);
}

#[test]
fn transfers_shrink_to_the_room_that_is_left() {
    const MIB: usize = 1024 * 1024;
    let pair = TransferWindow {
        part_size: 16 * MIB,
        buffers: 2,
    };
    let four = TransferWindow {
        part_size: 8 * MIB,
        buffers: 4,
    };
    let fitted = |window: TransferWindow, bytes, room: usize| {
        let window = window.fitted(bytes, |needed| needed <= room * MIB);
        (window.part_size / MIB, window.buffers)
    };
    let known = Some(1 << 30);
    assert_eq!(fitted(pair, known, 48), (16, 2));
    assert_eq!(fitted(pair, known, 47), (16, 1));
    assert_eq!(fitted(pair, known, 31), (8, 1));
    assert_eq!(fitted(four, known, 33), (8, 3));
    assert_eq!(fitted(four, known, 0), (8, 1));
    // 10,000 parts of 8 MiB hold 84 GB.
    assert_eq!(fitted(TransferWindow::SERIAL, None, 0), (16, 1));
    assert_eq!(
        fitted(TransferWindow::SERIAL, Some(90_000_000_000), 0),
        (16, 1)
    );
}
