//! Files the app encrypts for a message of its own making, as the picture of a link preview.

use std::{
    io::{self, Cursor, Read},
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

use crate::{
    BridgeClient,
    error::{Result, sdk},
};

/// The SDK waits for a file without end.
const DOWNLOAD_TIME: Duration = Duration::from_secs(600);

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
