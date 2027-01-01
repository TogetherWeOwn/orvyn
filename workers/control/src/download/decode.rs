use nzb_core::observability::ArticleRejection;
use nzb_transport::yenc;

pub(super) struct DecodedArticle {
    pub name: String,
    pub decoded: Vec<u8>,
    pub info: yenc::Decoded,
}

pub(super) fn decode(body: &[u8], max_file_size: u64) -> Result<DecodedArticle, ArticleRejection> {
    let begin = yenc::begin(body).ok_or(ArticleRejection::Framing)?;
    let name =
        String::from_utf8_lossy(begin.filename().ok_or(ArticleRejection::Name)?).into_owned();
    if name.len() > 240
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
        || matches!(name.as_str(), "." | "..")
    {
        return Err(ArticleRejection::Name);
    }
    let (decoded, info) = begin.decode_owned().map_err(|err| match err {
        yenc::Error::Checksum { .. } => ArticleRejection::Checksum,
        yenc::Error::Size | yenc::Error::Output => ArticleRejection::Size,
        yenc::Error::Framing(_) => ArticleRejection::Framing,
    })?;
    if info.file_size > max_file_size {
        return Err(ArticleRejection::Size);
    }
    Ok(DecodedArticle {
        name,
        decoded,
        info,
    })
}
