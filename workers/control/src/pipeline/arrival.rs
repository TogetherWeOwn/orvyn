//! Which downloads are the files that a PAR2 set describes.

use std::collections::{BTreeMap, BTreeSet};

use nzb_par2::{workers::ServiceExecutor, File, FileChecksum};
use worker::Result;

use super::{checks, is_named, safe_name, Artifact, Downloads, Phase};
use crate::error;

/// The scope and the key of a staged object.
type Object = (String, String);

fn object(artifact: &Artifact) -> Object {
    (artifact.scope.clone(), artifact.key.clone())
}

/// A file of a set that is not used.
pub(super) struct Skipped {
    /// Without its slices, because there can be many sets.
    file: File,
    checksum: Option<FileChecksum>,
}

impl Skipped {
    pub(super) fn new(file: &File, block_size: Option<u64>) -> Self {
        Self {
            file: File {
                id: file.id,
                name: file.name.clone(),
                length: file.length,
                md5: file.md5,
                first_16k_md5: file.first_16k_md5,
                slices: Vec::new(),
            },
            checksum: block_size.and_then(|size| file.checksum(size)),
        }
    }

    pub(super) fn name(&self) -> Option<&str> {
        std::str::from_utf8(&self.file.name).ok()
    }
}

/// Only a checksum of the whole file proves that a download is a described file. Two files can have the
/// same length and the same first 16 KiB, so these only select what to compare.
#[derive(Default)]
pub(super) struct Arrivals {
    /// The names of the files that a set has verified or repaired, by their length and MD5.
    verified: BTreeMap<(u64, [u8; 16]), Option<String>>,
    proven: BTreeSet<Object>,
    crcs: BTreeMap<Object, u32>,
    md5s: BTreeMap<Object, [u8; 16]>,
}

impl Arrivals {
    /// Adds the files of a set that is used. The job goes on only if all of them are complete.
    pub(super) fn verify(&mut self, files: &[File]) {
        self.verified.extend(files.iter().map(|file| {
            let name = std::str::from_utf8(&file.name).ok().map(str::to_owned);
            ((file.length, file.md5), name)
        }));
    }

    /// Whether the download is, byte for byte, a file that a set describes.
    pub(super) fn is_proven(&self, artifact: &Artifact) -> bool {
        self.proven.contains(&object(artifact))
    }

    /// Whether a set has verified or repaired a file with this content.
    pub(super) fn is_verified(&self, file: &File) -> bool {
        self.verified.contains_key(&(file.length, file.md5))
    }

    /// The downloads with the content of the file. Without a checksum, the MD5 decides.
    pub(super) async fn find(
        &mut self,
        context: &Phase<'_>,
        origins: &Downloads,
        (file, checksum): (&File, Option<&FileChecksum>),
        downloads: impl Iterator<Item = &Artifact>,
    ) -> Result<Vec<Artifact>> {
        let mut found = Vec::new();
        for artifact in downloads {
            if artifact.complete
                && artifact.is_described(origins, file)
                && self.is(context, artifact, (file, checksum)).await?
            {
                self.proven.insert(object(artifact));
                found.push(artifact.clone());
            }
        }
        Ok(found)
    }

    /// Gives every described file a download of its own. Two names can have the same content, so one
    /// download does not show that both arrived. A name without a download gets a copy. Returns the
    /// copies, or `None` if the content of a file is nowhere.
    pub(super) async fn account(
        &mut self,
        context: &Phase<'_>,
        origins: &Downloads,
        described: &[Skipped],
        covered: &mut BTreeSet<String>,
        files: &mut BTreeMap<String, Artifact>,
    ) -> Result<Option<Vec<Artifact>>> {
        let (named, others): (Vec<_>, Vec<_>) = described
            .iter()
            .partition(|Skipped { file, .. }| is_named(files, file, |_| true));
        let named: BTreeSet<_> = named
            .iter()
            .map(|Skipped { file, .. }| (file.name.as_slice(), file.md5))
            .collect();
        let mut taken = BTreeMap::<Object, &[u8]>::new();
        let mut copies = Vec::new();
        for Skipped { file, checksum } in others {
            // An earlier copy can have this name.
            if is_named(files, file, |_| true) {
                continue;
            }
            let found = self
                .find(context, origins, (file, checksum.as_ref()), files.values())
                .await?;
            let own = files.iter().find(|(key, artifact)| {
                found.iter().any(|found| found.is(artifact))
                    && !covered.contains(*key)
                    && !named.contains(&(key.as_bytes(), file.md5))
                    && taken
                        .get(&object(artifact))
                        .is_none_or(|name| *name == file.name)
            });
            if let Some((_, artifact)) = own {
                taken.insert(object(artifact), &file.name);
                continue;
            }
            let verified = self.verified.get(&(file.length, file.md5));
            let Some(source) = found
                .first()
                .or_else(|| files.get(verified?.as_ref()?))
                .cloned()
            else {
                return Ok(None);
            };
            let Some(name) = std::str::from_utf8(&file.name)
                .ok()
                .filter(|name| safe_name(name))
            else {
                continue;
            };
            // Output filenames and archive volumes are case-insensitively unique, so an unused
            // set cannot publish a copy that collides with a file that is already present.
            let lower = name.to_lowercase();
            if files
                .keys()
                .any(|existing| existing.to_lowercase() == lower)
            {
                continue;
            }
            covered.insert(name.to_owned());
            let copy = Artifact {
                name: name.to_owned(),
                ..source
            };
            files.insert(name.to_owned(), copy.clone());
            copies.push(copy);
        }
        Ok(Some(copies))
    }

    async fn is(
        &mut self,
        context: &Phase<'_>,
        artifact: &Artifact,
        (file, checksum): (&File, Option<&FileChecksum>),
    ) -> Result<bool> {
        let object = object(artifact);
        if let Some(checksum) = checksum {
            let crc32 = match self.crcs.get(&object) {
                Some(&crc32) => crc32,
                None => checks::sfv_crc(context, artifact, None).await?,
            };
            self.crcs.insert(object, crc32);
            return Ok(checksum.matches(artifact.bytes, crc32));
        }
        let md5 = match self.md5s.get(&object) {
            Some(&md5) => md5,
            None => {
                let executor =
                    ServiceExecutor(context.env.service("PAR2")?, crate::meter::service_call);
                let staged = context.open(artifact).await?;
                nzb_par2::file_md5(&executor, &staged, &context.cancel)
                    .await
                    .map_err(|err| error(err.to_string()))?
            }
        };
        self.md5s.insert(object, md5);
        Ok(md5 == file.md5)
    }
}
