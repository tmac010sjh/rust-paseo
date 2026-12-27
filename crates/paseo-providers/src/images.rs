//! Private, content-addressed image attachments. Never inline base64 in timeline text.
use std::{
    fs,
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::ProviderError;

pub(crate) struct Image {
    data: String,
    mime: String,
}

pub(crate) fn split_images(value: &mut Value) -> Vec<Image> {
    let mut images = vec![];
    if let Some(content) = value.get_mut("content").and_then(Value::as_array_mut) {
        for block in content {
            if block["type"] == "image"
                && let Some(data) = block["data"].as_str().filter(|s| !s.is_empty())
            {
                images.push(Image {
                    data: data.into(),
                    mime: block["mimeType"].as_str().unwrap_or("image/png").into(),
                });
                *block = json!({"type":"text", "text":"[image]"});
            }
        }
    }
    if !images.is_empty()
        && let Some(structured) = value.get_mut("structuredContent")
    {
        redact_images(structured);
    }
    images
}

fn redact_images(value: &mut Value) {
    match value {
        Value::Array(array) => array.iter_mut().for_each(redact_images),
        Value::Object(map) => {
            if map.get("type").is_some_and(|v| v == "image") && map.contains_key("data") {
                map.insert("data".into(), json!("[image]"));
            }
            map.values_mut().for_each(redact_images);
        }
        _ => {}
    }
}

pub(crate) fn materialize(directory: &Path, image: Image) -> Result<PathBuf, ProviderError> {
    const MAX: usize = 128 * 1024 * 1024;
    if image.data.len() > MAX.div_ceil(3) * 4 + 256 {
        return Err(ProviderError::Config(
            "image exceeds attachment limit".into(),
        ));
    }
    let mut data = image.data.as_str();
    let mut mime = image.mime.as_str();
    if data.starts_with("data:")
        && let Some(separator) = data.find(";base64,").filter(|n| *n < 256)
    {
        mime = &data[5..separator];
        data = &data[separator + 8..];
    }
    // Match Node Buffer.from: accept URL alphabet, whitespace and missing padding.
    let mut normalized: String = data
        .chars()
        .take_while(|c| *c != '=')
        .filter_map(|c| match c {
            '-' => Some('+'),
            '_' => Some('/'),
            c if c.is_ascii_alphanumeric() || c == '+' || c == '/' => Some(c),
            _ => None,
        })
        .collect();
    if normalized.len() % 4 == 1 {
        normalized.pop();
    }
    while !normalized.len().is_multiple_of(4) {
        normalized.push('=');
    }
    let bytes = STANDARD
        .decode(&normalized)
        .map_err(|_| ProviderError::InvalidFrame)?;
    if bytes.len() > MAX {
        return Err(ProviderError::FrameTooLarge);
    }
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(directory)?;
    let meta = fs::symlink_metadata(directory)?;
    // SAFETY: geteuid has no arguments and no side effects.
    let uid = unsafe { libc::geteuid() };
    if !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(ProviderError::Config(
            "private attachment directory unavailable".into(),
        ));
    }
    let extension = match mime {
        "image/jpeg" => "jpg",
        "image/png" => "png",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "image/bmp" => "bmp",
        "image/tiff" => "tiff",
        _ => "bin",
    };
    let filename = format!("{:x}.{extension}", Sha256::digest(&bytes));
    let path = directory.join(filename);
    // Existing content must be a private regular file; never follow a planted symlink.
    if let Ok(meta) = fs::symlink_metadata(&path) {
        if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
            return Err(ProviderError::Config(
                "private attachment file unavailable".into(),
            ));
        }
        return Ok(path);
    }
    let mut pending = tempfile::Builder::new()
        .prefix(".pending-")
        .tempfile_in(directory)?;
    // NamedTempFile uses O_EXCL and mode 0600; retain that mode across atomic publication.
    pending.write_all(&bytes)?;
    pending.persist_noclobber(&path).or_else(|e| {
        if e.error.kind() == std::io::ErrorKind::AlreadyExists {
            fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&path)
        } else {
            Err(e.error)
        }
    })?;
    Ok(path)
}

pub(crate) fn encode_path(path: &Path) -> String {
    let mut out = String::new();
    for byte in path.to_string_lossy().as_bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
            | b'/'
            | b'!'
            | b'\''
            | b'('
            | b')'
            | b'*' => {
                if *byte == b')' {
                    out.push('\\');
                }
                out.push(*byte as char);
            }
            byte => {
                use std::fmt::Write;
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
    out
}

#[cfg(test)]
#[path = "attachment_tests.rs"]
mod boundary_tests;
