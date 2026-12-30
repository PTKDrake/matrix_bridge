//! Files the app encrypts for a message of its own making, as the picture of a link preview.

use std::{
    borrow::Cow,
    fs,
    io::{self, Cursor, Read, Write},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use matrix_sdk::{
    config::RequestConfig,
    media::{MediaFormat, MediaRequestParameters},
    reqwest,
    ruma::{
        MxcUri, OwnedMxcUri,
        api::{
            Metadata, OutgoingRequestExt, auth_scheme::SendAccessToken, client::authenticated_media,
        },
        events::room::{EncryptedFile, MediaSource},
    },
};
use matrix_sdk_base::{
    crypto::{AttachmentDecryptor, MediaEncryptionInfo},
    media::store::IgnoreMediaRetentionPolicy,
};
use serde_json::Value;
use tempfile::NamedTempFile;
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

    /// Uploads a file that everyone who knows its address can read, the homeserver too, as state needs it: the avatar of
    /// a room. Returns its `mxc://` address.
    pub async fn upload_public(&self, data: Vec<u8>, content_type: &str) -> Result<String> {
        let content_type = content_type.parse().map_err(sdk)?;
        let time = Duration::from_secs(60).max(Duration::from_secs(data.len() as u64 / 50_000));
        let config = RequestConfig::new().retry_limit(2).timeout(time);
        let media = self.client.media();
        let uploaded = media.upload(&content_type, data, Some(config)).await;
        Ok(uploaded.map_err(sdk)?.content_uri.to_string())
    }

    /// A file that is not encrypted, by its `mxc://` address, just as it was uploaded. Whoever chose the address chose the
    /// file too, so one of more than `max_size` bytes is `FileTooLarge` and not read further. `BrokenFile`: that is no
    /// address. The store keeps the file as `download_encrypted` would, but apart from what that one decrypted.
    pub async fn download_public(&self, url: &str, max_size: u64) -> Result<Vec<u8>> {
        let url = OwnedMxcUri::from(url);
        url.parts().map_err(|_| BridgeError::BrokenFile)?;
        // The store knows a file by its address only, and under that one it may have what `download_encrypted` decrypted.
        let request = MediaRequestParameters {
            source: MediaSource::Plain(format!("public:{url}").into()),
            format: MediaFormat::File,
        };
        let media = self.client.media();
        let cached = media.get_cached_media_content(&request).await;
        if let Some(content) = cached.map_err(sdk)? {
            return if content.len() as u64 > max_size {
                Err(BridgeError::FileTooLarge)
            } else {
                Ok(content)
            };
        }
        let answer = tokio::time::timeout(STALL_TIME, self.ask_for(&url)).await;
        let mut answer = answer.map_err(sdk)??;
        let mut content = Vec::new();
        while let Some(chunk) = tokio::time::timeout(STALL_TIME, answer.chunk())
            .await
            .map_err(sdk)?
            .map_err(sdk)?
        {
            if (content.len() + chunk.len()) as u64 > max_size {
                return Err(BridgeError::FileTooLarge);
            }
            content.extend_from_slice(&chunk);
        }
        let store = self.client.media_store().lock().await.map_err(sdk)?;
        store
            .add_media_content(&request, content.clone(), IgnoreMediaRetentionPolicy::No)
            .await
            .map_err(sdk)?;
        Ok(content)
    }

    /// The content of an `EncryptedFile` of a message. The store keeps one of up to 20 MB, encrypted as everything in
    /// it, until it was not asked for in a long time or others need the room. `BrokenFile`: what the homeserver has is
    /// not what the message tells of.
    pub async fn download_encrypted(&self, file: Value) -> Result<Vec<u8>> {
        let file = encrypted_file(file)?;
        let request = MediaRequestParameters {
            source: MediaSource::Encrypted(Box::new(file.clone())),
            format: MediaFormat::File,
        };
        let media = self.client.media();
        let download = async |use_cache| {
            let content = media.get_media_content(&request, use_cache);
            let content = tokio::time::timeout(DOWNLOAD_TIME, content).await;
            content.map_err(sdk)?.map_err(|error| match error {
                // Of the hash: that of the network is another.
                matrix_sdk::Error::Io(_) => BridgeError::BrokenFile,
                error => sdk(error),
            })
        };
        let content = download(true).await?;
        if belongs(&content, &file) {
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
    /// memory. `received` counts what the homeserver sent. It comes to `target` at the very end, whole and checked
    /// against the hash; until then it is a file with a random name beside it, removed after an error or when the future
    /// is dropped. It is an error when something is at `target` already, which stays. `BrokenFile`: what the homeserver
    /// has is not what the message tells of.
    ///
    /// The store is asked first and keeps what `download_encrypted` would. It gives a file only as a whole, so it is
    /// not asked for one whose `size`, as the message tells it, is more than it should have.
    pub async fn download_file(
        &self,
        file: Value,
        size: Option<u64>,
        target: &Path,
        received: &AtomicU64,
    ) -> Result<()> {
        let file = encrypted_file(file)?;
        let request = MediaRequestParameters {
            source: MediaSource::Encrypted(Box::new(file.clone())),
            format: MediaFormat::File,
        };
        // It is removed when it is dropped, wherever that happens.
        let mut whole = NamedTempFile::new_in(target.parent().unwrap_or(target)).map_err(sdk)?;
        let media = self.client.media();
        let policy = media.media_retention_policy().await.map_err(sdk)?;
        if !size.is_some_and(|size| policy.exceeds_max_file_size(size))
            && let Some(content) = media
                .get_cached_media_content(&request)
                .await
                .map_err(sdk)?
            && belongs(&content, &file)
        {
            whole.write_all(&content).map_err(sdk)?;
        } else {
            whole = self.fetch(&file, whole, received).await?;
            let size = whole.as_file().metadata().map_err(sdk)?.len();
            if !policy.exceeds_max_file_size(size) {
                let content = fs::read(whole.path()).map_err(sdk)?;
                let store = self.client.media_store().lock().await.map_err(sdk)?;
                store
                    .add_media_content(&request, content, IgnoreMediaRetentionPolicy::No)
                    .await
                    .map_err(sdk)?;
            }
        }
        // It takes a place that was free: renaming without replacing is not allowed to an app on every Android.
        fs::File::create_new(target).map_err(sdk)?;
        whole.persist(target).map_err(|error| {
            let _ = fs::remove_file(target);
            sdk(error)
        })?;
        Ok(())
    }

    /// Fills `whole` with what the homeserver has, decrypted.
    async fn fetch(
        &self,
        file: &EncryptedFile,
        mut whole: NamedTempFile,
        received: &AtomicU64,
    ) -> Result<NamedTempFile> {
        // The whole of it may take long, but not the wait for the next bytes.
        let answer = tokio::time::timeout(STALL_TIME, self.ask_for(&file.url)).await;
        let mut answer = answer.map_err(sdk)??;

        let (chunks, from_chunks) = mpsc::channel(4);
        let info = MediaEncryptionInfo::from(file.clone());
        let writing = tokio::task::spawn_blocking(move || {
            let mut chunks = Chunks {
                chunks: from_chunks,
                current: Cursor::default(),
            };
            let mut content =
                AttachmentDecryptor::new(&mut chunks, info).map_err(|_| BridgeError::BrokenFile)?;
            match io::copy(&mut content, &mut whole) {
                Ok(_) => Ok(whole),
                // Writing fails with an error of the system, reading only with that of the hash.
                Err(error) if error.raw_os_error().is_some() => Err(sdk(error)),
                Err(_) => Err(BridgeError::BrokenFile),
            }
        });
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
        // What ends too early has another hash.
        drop(chunks);
        let whole = writing.await.map_err(sdk)?;
        match failed {
            Some(error) => Err(error),
            None => whole,
        }
    }

    /// Asks for a file where the SDK would, which gives an answer only as a whole.
    async fn ask_for(&self, url: &MxcUri) -> Result<reqwest::Response> {
        let versions = self.client.supported_versions().await.map_err(sdk)?;
        let homeserver = self.client.homeserver();
        let token = self
            .client
            .access_token()
            .ok_or(BridgeError::OtherSession)?;
        let request = if authenticated_media::get_content::v1::Request::PATH_BUILDER
            .is_supported(&versions)
        {
            authenticated_media::get_content::v1::Request::from_uri(url)
                .map_err(|_| BridgeError::BrokenFile)?
                .try_into_http_request::<Vec<u8>>(
                    homeserver.as_str(),
                    SendAccessToken::IfRequired(&token),
                    Cow::Owned(versions),
                )
        } else {
            #[allow(deprecated)]
            matrix_sdk::ruma::api::client::media::get_content::v3::Request::from_url(url)
                .map_err(|_| BridgeError::BrokenFile)?
                .try_into_http_request::<Vec<u8>>(
                    homeserver.as_str(),
                    SendAccessToken::None,
                    Cow::Owned(versions),
                )
        };
        let mut request = reqwest::Request::try_from(request.map_err(sdk)?).map_err(sdk)?;
        *request.timeout_mut() = Some(Duration::MAX);
        let http = self.client.http_client().raw();
        let answer = http.execute(request).await.map_err(sdk)?;
        answer.error_for_status().map_err(sdk)
    }
}

/// One whose key, hash and address can be read.
fn encrypted_file(file: Value) -> Result<EncryptedFile> {
    let file: EncryptedFile = serde_json::from_value(file).map_err(|_| BridgeError::BrokenFile)?;
    AttachmentDecryptor::new(&mut io::empty(), file.clone().into())
        .map_err(|_| BridgeError::BrokenFile)?;
    file.url.parts().map_err(|_| BridgeError::BrokenFile)?;
    Ok(file)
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
fn belongs(mut content: &[u8], file: &EncryptedFile) -> bool {
    let info = || MediaEncryptionInfo::from(file.clone());
    let Ok(back) = AttachmentDecryptor::new(&mut content, info()) else {
        return false;
    };
    let mut encrypted = Encrypted(back);
    AttachmentDecryptor::new(&mut encrypted, info())
        .is_ok_and(|mut again| io::copy(&mut again, &mut io::sink()).is_ok())
}

/// It fails at the very end, as what it read has not the hash of an encrypted file.
struct Encrypted<R>(R);

impl<R: Read> Read for Encrypted<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.read(buffer).or(Ok(0))
    }
}
