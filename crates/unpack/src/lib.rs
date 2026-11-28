//! Extract staged archive volumes into the job's configured R2 or S3 destination.

mod bridge;
mod codecs;
mod input;

use std::{collections::BTreeSet, io, pin::pin};

use futures_channel::mpsc;
use futures_util::{
    future::{select, Either},
    stream, StreamExt,
};
use nzb_storage::{
    CancellationToken, CleanupJournal, Destination, MultipartStore, RangeStore, StagedArtifact,
    StagingJob, StagingStore, StorageError,
};

use bridge::Event;

pub type Result<T> = std::result::Result<T, Error>;

pub const MAX_DICTIONARY_BYTES: u64 = 48 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;
const MAX_VOLUMES: usize = 1024;
const OUTPUT_CHUNK: usize = 128 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Rar,
    SevenZip,
    Zip,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("archive I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("invalid archive: {0}")]
    Invalid(&'static str),
    #[error("archive format is unsupported")]
    Format,
    #[error("an archive password is required")]
    PasswordRequired,
    #[error("archive dictionary or decoder memory requires {required} bytes (limit {limit})")]
    DictionaryTooLarge { required: u64, limit: u64 },
    #[error("RAR extraction failed: {0}")]
    Rar(#[source] unrar_rs::RarError),
    #[error("7z extraction failed: {0}")]
    SevenZip(#[source] sevenz_rust2::Error),
    #[error("ZIP extraction failed: {0}")]
    Zip(#[source] zip::result::ZipError),
    #[error("archive decoder runtime failed")]
    Runtime,
}

/// The password provider is called once after format detection. Volume
/// order is supplied by the caller, with index zero as the first volume.
pub async fn extract<B: StagingStore + RangeStore, J: CleanupJournal>(
    store: &B,
    job: &mut StagingJob<'_, B, J>,
    volumes: &[&StagedArtifact],
    destination: &Destination<'_, impl MultipartStore, impl MultipartStore>,
    prefix: &str,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
) -> Result<usize> {
    let staged = stage_archive(store, job, volumes, prefix, password, cancel).await?;
    for (key, artifact) in &staged {
        job.publish(artifact, key, destination).await?;
    }
    Ok(staged.len())
}

/// Decode and validate an entire archive group before returning any publishable outputs.
pub async fn stage_archive<B: StagingStore + RangeStore, J: CleanupJournal>(
    store: &B,
    job: &mut StagingJob<'_, B, J>,
    volumes: &[&StagedArtifact],
    prefix: &str,
    password: impl FnOnce(Format) -> Option<String>,
    cancel: &CancellationToken,
) -> Result<Vec<(String, StagedArtifact)>> {
    if volumes.is_empty()
        || volumes.len() > MAX_VOLUMES
        || volumes.iter().any(|volume| volume.bytes() == 0)
    {
        return Err(Error::Invalid("invalid archive volume list"));
    }
    if !prefix.is_empty() {
        validate_path(prefix)?;
    }
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled.into());
    }
    let first = volumes[0];
    let signature = store
        .read_range(first.key(), 0, first.bytes().min(8) as usize)
        .await?;
    let format = match signature.as_slice() {
        [b'R', b'a', b'r', b'!', 0x1a, 7, 0 | 1, ..] => Format::Rar,
        [b'7', b'z', 0xbc, 0xaf, 0x27, 0x1c, ..] => Format::SevenZip,
        [b'P', b'K', 3 | 5 | 7, 4 | 6 | 8, ..] => Format::Zip,
        _ => return Err(Error::Format),
    };
    let password = password(format);
    let sizes: Vec<_> = volumes.iter().map(|volume| volume.bytes()).collect();
    let receiver =
        bridge::start(move |bridge| codecs::decode(format, sizes, password.as_deref(), bridge))?;
    let mut events = Events {
        store,
        volumes,
        receiver,
        cancel,
    };
    let mut paths = BTreeSet::new();
    let mut staged = Vec::new();

    loop {
        match events.next().await? {
            Event::Begin(path, size, ack) => {
                validate_path(&path)?;
                if paths.len() == MAX_ENTRIES || !paths.insert(path.clone()) {
                    return Err(Error::Invalid("duplicate path or too many entries"));
                }
                let key = if prefix.is_empty() {
                    path
                } else {
                    format!("{prefix}/{path}")
                };
                let _ = ack.send(Ok(()));
                let mut end = None;
                let mut decode_error = None;
                let output = stream::unfold(
                    (&mut events, &mut end, &mut decode_error),
                    |(events, end, decode_error)| async move {
                        match events.next().await {
                            Ok(Event::Write(bytes, ack)) => {
                                let _ = ack.send(Ok(()));
                                Some((Ok(bytes), (events, end, decode_error)))
                            }
                            Ok(Event::End(ack)) => {
                                *end = Some(ack);
                                None
                            }
                            event => {
                                let error = match event {
                                    Ok(Event::Done(Err(error))) | Err(error) => error,
                                    _ => Error::Invalid("entry ended before checksum verification"),
                                };
                                let message = error.to_string();
                                *decode_error = Some(error);
                                Some((
                                    Err(StorageError::Backend {
                                        operation: "extract archive",
                                        message,
                                    }),
                                    (events, end, decode_error),
                                ))
                            }
                        }
                    },
                );
                match job.stage(&format!("unpacked/{key}"), output).await {
                    Ok(artifact) => {
                        if artifact.bytes() != size {
                            return Err(Error::Invalid("decoded entry size mismatch"));
                        }
                        staged.push((key, artifact));
                        let ack = end.ok_or(Error::Invalid("entry ended without verification"))?;
                        let _ = ack.send(Ok(()));
                    }
                    Err(error) => return Err(decode_error.unwrap_or_else(|| error.into())),
                }
            }
            Event::Done(result) => {
                result?;
                return Ok(staged);
            }
            _ => return Err(Error::Invalid("unexpected decoder output")),
        }
    }
}

struct Events<'a, S> {
    store: &'a S,
    volumes: &'a [&'a StagedArtifact],
    receiver: mpsc::UnboundedReceiver<Event>,
    cancel: &'a CancellationToken,
}

impl<S: RangeStore> Events<'_, S> {
    async fn next(&mut self) -> Result<Event> {
        loop {
            let event = match select(pin!(self.cancel.cancelled()), self.receiver.next()).await {
                Either::Left(_) => return Err(StorageError::Cancelled.into()),
                Either::Right((event, _)) => event.ok_or(Error::Runtime)?,
            };
            match event {
                Event::Read(volume, offset, length, reply) => {
                    let artifact = self
                        .volumes
                        .get(volume)
                        .ok_or(Error::Invalid("missing archive volume"))?;
                    let bytes = self
                        .store
                        .read_range(artifact.key(), offset, length)
                        .await?;
                    let _ = reply.send(Ok(bytes));
                }
                event => return Ok(event),
            }
        }
    }
}

fn validate_path(path: &str) -> Result<()> {
    if path.len() > 1024
        || path.contains(['\\', ':'])
        || path.chars().any(char::is_control)
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
        || path.starts_with("_staging/")
        || path == "_staging"
    {
        return Err(Error::Invalid("unsafe output path"));
    }
    Ok(())
}

struct Output<'a> {
    bridge: &'a bridge::Bridge,
    buffer: Vec<u8>,
    remaining: u64,
}

impl<'a> Output<'a> {
    fn begin(bridge: &'a bridge::Bridge, path: String, size: u64) -> io::Result<Self> {
        bridge.call(|reply| Event::Begin(path, size, reply))?;
        Ok(Self {
            bridge,
            buffer: Vec::with_capacity(OUTPUT_CHUNK),
            remaining: size,
        })
    }

    fn finish(mut self) -> io::Result<()> {
        if self.remaining != 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "decoded entry was shorter than declared",
            ));
        }
        io::Write::flush(&mut self)?;
        self.bridge.call(Event::End)
    }
}

impl io::Write for Output<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "decoded entry exceeded declared size",
            ));
        }
        let count = bytes.len().min(OUTPUT_CHUNK - self.buffer.len());
        self.buffer.extend_from_slice(&bytes[..count]);
        self.remaining -= count as u64;
        if self.buffer.len() == OUTPUT_CHUNK {
            self.flush()?;
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.buffer.is_empty() {
            let bytes = std::mem::replace(&mut self.buffer, Vec::with_capacity(OUTPUT_CHUNK));
            self.bridge.call(|reply| Event::Write(bytes, reply))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
