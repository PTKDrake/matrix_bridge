//! Files the app encrypts for a message of its own making, as the picture of a link preview.

use std::{
    fs,
    io::{self, Cursor, Read},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use matrix_sdk::{
    config::RequestConfig,
    media::{MediaFormat, MediaRequestParameters},
    ruma::events::room::{EncryptedFile, MediaSource},
};
use matrix_sdk_base::{
    crypto::{AttachmentDecryptor, MediaEncryptionInfo},
    media::store::IgnoreMediaRetentionPolicy,
};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::{
    BridgeClient, BridgeError,
    error::{Result, sdk},
};

/// The SDK waits for a file without end.
const DOWNLOAD_TIME: Duration = Duration::from_secs(600);

/// How long `download_file` waits for the next bytes.
const STALL_TIME: Duration = Duration::from_secs(60);

impl BridgeClient {
    /// Encrypts a file and uploads it. Returns the `EncryptedFile` of Matrix, with its key: only an encrypted
    /// message may carry it.
    pub async fn upload_encrypted(&self, data: Vec<u8>) -> Result<Value> {
        let file = self
            .client
            .upload_encrypted_file(&mut Cursor::new(data))
            // The SDK gives each attempt the time its size takes.
            .with_request_config(RequestConfig::new().retry_limit(2))
            .await
            .map_err(sdk)?;
        serde_json::to_value(file).map_err(sdk)
    }

    /// The content of an `EncryptedFile` of a message. The store keeps one of up to 20 MB, encrypted as everything in
    /// it, until it was not asked for in a long time or others need the room.
    pub async fn download_encrypted(&self, file: Value) -> Result<Vec<u8>> {
        let file: EncryptedFile = serde_json::from_value(file).map_err(sdk)?;
        let request = MediaRequestParameters {
            source: MediaSource::Encrypted(Box::new(file.clone())),
            format: MediaFormat::File,
        };
        let media = self.client.media();
        let download = async |use_cache| {
            let content = media.get_media_content(&request, use_cache);
            let content = tokio::time::timeout(DOWNLOAD_TIME, content).await;
            content.map_err(sdk)?.map_err(sdk)
        };
        let content = download(true).await?;
        if belongs(&content, &file)? {
            return Ok(content);
        }
        // The store knows a file by its address only, which someone else sent with another key.
        let content = download(false).await?;
        let store = self.client.media_store().lock().await.map_err(sdk)?;
        store
            .add_media_content(&request, content.clone(), IgnoreMediaRetentionPolicy::No)
            .await
            .map_err(sdk)?;
        Ok(content)
    }

    /// Writes the content of an `EncryptedFile` of a message to `target`, whatever its size, without holding it in
    /// memory. `received` counts what the homeserver sent. Only when it answers is `target` whole and checked against
    /// the hash; after an error, or when the future is dropped, it is removed. `BrokenFile`: what was sent is not what
    /// the message says. The store keeps what `download_encrypted` would, and is asked first.
    pub async fn download_file(
        &self,
        file: Value,
        target: &Path,
        received: &AtomicU64,
    ) -> Result<()> {
        let file: EncryptedFile =
            serde_json::from_value(file).map_err(|_| BridgeError::BrokenFile)?;
        let request = MediaRequestParameters {
            source: MediaSource::Encrypted(Box::new(file.clone())),
            format: MediaFormat::File,
        };
        let media = self.client.media();
        if let Some(content) = media
            .get_cached_media_content(&request)
            .await
            .map_err(sdk)?
            && belongs(&content, &file)?
        {
            return fs::write(target, content).map_err(sdk);
        }

        let (server_name, media_id) = file.url.parts().map_err(|_| BridgeError::BrokenFile)?;
        let mut url = self.client.homeserver();
        url.path_segments_mut()
            .expect("a homeserver has a path")
            .pop_if_empty()
            .extend(["_matrix", "client", "v1", "media", "download"])
            .extend([server_name.as_str(), media_id]);
        let token = self
            .client
            .access_token()
            .ok_or(BridgeError::OtherSession)?;
        let http = self.client.http_client().raw();
        // The whole of it may take long, but not the wait for the next bytes.
        let answer = http
            .get(url)
            .bearer_auth(token)
            .timeout(Duration::MAX)
            .send();
        let answer = tokio::time::timeout(STALL_TIME, answer).await;
        let answer = answer.map_err(sdk)?.map_err(sdk)?;
        let mut answer = answer.error_for_status().map_err(sdk)?;

        let (chunks, from_chunks) = mpsc::channel(4);
        let info = MediaEncryptionInfo::from(file);
        let path = target.to_owned();
        let writing = tokio::task::spawn_blocking(move || decrypt_to(path, from_chunks, info));
        let failed = loop {
            match tokio::time::timeout(STALL_TIME, answer.chunk()).await {
                Ok(Ok(Some(chunk))) => {
                    received.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                    // It is no longer read when it cannot be written: `writing` tells why.
                    if chunks.send(chunk.to_vec()).await.is_err() {
                        break None;
                    }
                }
                Ok(Ok(None)) => break None,
                Ok(Err(error)) => break Some(sdk(error)),
                Err(error) => break Some(sdk(error)),
            }
        };
        drop(chunks);
        let written = writing.await.map_err(sdk)?;
        if let Some(error) = failed {
            return Err(error);
        }
        let size = written?;

        let store = self.client.media_store().lock().await.map_err(sdk)?;
        if !store.media_retention_policy().exceeds_max_file_size(size) {
            let content = fs::read(target).map_err(sdk)?;
            store
                .add_media_content(&request, content, IgnoreMediaRetentionPolicy::No)
                .await
                .map_err(sdk)?;
        }
        Ok(())
    }
}

/// Decrypts what comes from `chunks` into a file and returns its size. What ends too early has another hash.
fn decrypt_to(
    target: PathBuf,
    chunks: mpsc::Receiver<Vec<u8>>,
    info: MediaEncryptionInfo,
) -> Result<u64> {
    let mut chunks = Chunks {
        chunks,
        current: Cursor::default(),
    };
    let mut content =
        AttachmentDecryptor::new(&mut chunks, info).map_err(|_| BridgeError::BrokenFile)?;
    let mut file = fs::File::create(&target).map_err(sdk)?;
    io::copy(&mut content, &mut file).map_err(|error| {
        let _ = fs::remove_file(&target);
        // Writing fails with an error of the system, reading only with that of the hash.
        match error.raw_os_error() {
            Some(_) => sdk(error),
            None => BridgeError::BrokenFile,
        }
    })
}

struct Chunks {
    chunks: mpsc::Receiver<Vec<u8>>,
    current: Cursor<Vec<u8>>,
}

impl Read for Chunks {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let read = self.current.read(buffer)?;
            if read > 0 || buffer.is_empty() {
                return Ok(read);
            }
            match self.chunks.blocking_recv() {
                Some(chunk) => self.current = Cursor::new(chunk),
                None => return Ok(0),
            }
        }
    }
}

/// Whether `file` decrypts to `content`: its key turns the content back into what was uploaded, whose hash it has.
fn belongs(mut content: &[u8], file: &EncryptedFile) -> Result<bool> {
    let info = || MediaEncryptionInfo::from(file.clone());
    let mut encrypted = Vec::with_capacity(content.len());
    let mut back = AttachmentDecryptor::new(&mut content, info()).map_err(sdk)?;
    // It fails at the very end, as what it read has not the hash of an encrypted file.
    let _ = back.read_to_end(&mut encrypted);
    let mut encrypted = encrypted.as_slice();
    let mut again = AttachmentDecryptor::new(&mut encrypted, info()).map_err(sdk)?;
    Ok(io::copy(&mut again, &mut io::sink()).is_ok())
}
