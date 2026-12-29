//! Files the app encrypts for a message of its own making, as the picture of a link preview.

use std::io::Cursor;

use matrix_sdk::{
    media::{MediaFormat, MediaRequestParameters},
    ruma::events::room::{EncryptedFile, MediaSource},
};
use serde_json::Value;

use crate::{
    BridgeClient,
    error::{Result, sdk},
};

impl BridgeClient {
    /// Encrypts a file and uploads it. Returns the `EncryptedFile` of Matrix, with its key: only an encrypted
    /// message may carry it.
    pub async fn upload_encrypted(&self, data: Vec<u8>) -> Result<Value> {
        let file = self
            .client
            .upload_encrypted_file(&mut Cursor::new(data))
            .await
            .map_err(sdk)?;
        serde_json::to_value(file).map_err(sdk)
    }

    /// The content of an `EncryptedFile` of a message. The store keeps it, encrypted as everything in it.
    pub async fn download_encrypted(&self, file: Value) -> Result<Vec<u8>> {
        let file: EncryptedFile = serde_json::from_value(file).map_err(sdk)?;
        let request = MediaRequestParameters {
            source: MediaSource::Encrypted(Box::new(file)),
            format: MediaFormat::File,
        };
        self.client
            .media()
            .get_media_content(&request, true)
            .await
            .map_err(sdk)
    }
}
