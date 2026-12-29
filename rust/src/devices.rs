use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use futures_util::StreamExt;
use matrix_sdk::{
    Client,
    encryption::VerificationState,
    ruma::{
        TransactionId,
        api::client::to_device::send_event_to_device,
        events::{
            ToDeviceEventType,
            secret::request::{
                RequestAction, SecretName, SecretRequestAction, ToDeviceSecretRequestEventContent,
            },
        },
        serde::Raw,
        to_device::DeviceIdOrAllDevices,
    },
};
use matrix_sdk_base::crypto::store::CryptoStore;
use matrix_sdk_sqlite::SqliteCryptoStore;
use tokio::sync::{mpsc, watch};

use crate::{
    client::{BridgeClient, SyncState},
    error::{BridgeError, Result, sdk},
};

/// How long to wait for a private key before asking for it again, each time; the last one repeats.
const ASK_AGAIN: [Duration; 5] = [
    Duration::from_secs(5),
    Duration::from_secs(15),
    Duration::from_secs(60),
    Duration::from_secs(5 * 60),
    Duration::from_secs(60 * 60),
];

/// A device of the account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountDevice {
    pub device_id: String,
    pub display_name: Option<String>,
    pub is_current: bool,
    /// Whether the identity of the account signed it.
    pub is_verified: bool,
    /// Milliseconds since 1970.
    pub last_seen_at: Option<u64>,
}

impl BridgeClient {
    /// The devices of the account, as the homeserver lists them now.
    ///
    /// One that logged in a moment ago may count as not verified until its keys arrive; `device_changes` tells then.
    pub async fn devices(&self) -> Result<Vec<AccountDevice>> {
        let client = self.sdk();
        let user_id = client.user_id().ok_or(BridgeError::NotVerified)?;
        let listed = client.devices().await.map_err(sdk)?.devices;
        let known = client
            .encryption()
            .get_user_devices(user_id)
            .await
            .map_err(sdk)?;
        Ok(listed
            .into_iter()
            .map(|device| AccountDevice {
                is_current: client.device_id() == Some(&device.device_id),
                is_verified: known
                    .get(&device.device_id)
                    .is_some_and(|known| known.is_cross_signed_by_owner()),
                device_id: device.device_id.to_string(),
                display_name: device.display_name,
                last_seen_at: device.last_seen_ts.map(|at| at.get().into()),
            })
            .collect())
    }

    /// The IDs of the devices of the account that logged in, were signed, or changed otherwise, as this device hears
    /// of them, until this client or the receiver is dropped. A device that logged out is not told.
    pub async fn device_changes(&self) -> Result<mpsc::UnboundedReceiver<Vec<String>>> {
        let client = self.sdk();
        let user_id = client.user_id().ok_or(BridgeError::NotVerified)?.to_owned();
        let updates = client.encryption().devices_stream().await.map_err(sdk)?;
        let changes = updates.filter_map(move |updates| {
            let changed: Vec<String> = [&updates.new, &updates.changed]
                .into_iter()
                .filter_map(|devices| devices.get(&user_id))
                .flat_map(BTreeMap::keys)
                .map(ToString::to_string)
                .collect();
            std::future::ready((!changed.is_empty()).then_some(changed))
        });
        Ok(self.watch(changes))
    }
}

/// Asks the other devices for the private keys of the identity and of the key backup until this one has them.
///
/// The SDK asks once, beside telling that a verification is done. A device refuses what arrives before that, and one
/// that is offline may have been signed out since. Without the keys this device cannot verify another, and does not
/// find the older keys of the history.
pub(crate) async fn keep_asking_for_secrets(
    client: Client,
    store_path: PathBuf,
    store_key: String,
    mut sync_state: watch::Receiver<SyncState>,
) {
    let encryption = client.encryption();
    encryption.wait_for_e2ee_initialization_tasks().await;
    let mut trust = encryption.verification_state();
    loop {
        while trust.get() != VerificationState::Verified {
            if trust.next().await.is_none() {
                return;
            }
        }
        // Opened at the first need: that derives its key, which takes a phone a moment.
        let mut store = None;
        for delay in ASK_AGAIN.iter().chain(std::iter::repeat(&ASK_AGAIN[4])) {
            tokio::time::sleep(*delay).await;
            if sync_state
                .wait_for(|state| *state == SyncState::Online)
                .await
                .is_err()
            {
                return;
            }
            let missing = missing_secrets(&client).await;
            if missing.is_empty() || trust.get() != VerificationState::Verified {
                break;
            }
            if store.is_none() {
                store = SqliteCryptoStore::open(&store_path, Some(&store_key))
                    .await
                    .ok();
            }
            if let Some(store) = &store {
                // Without an answer it is asked again.
                let _ = ask(&client, store, missing).await;
            }
        }
        // An identity that takes the place of this one changes the trust.
        if trust.next().await.is_none() {
            return;
        }
    }
}

async fn missing_secrets(client: &Client) -> Vec<SecretName> {
    let encryption = client.encryption();
    let mut missing = Vec::new();
    if let Some(status) = encryption.cross_signing_status().await {
        for (has, name) in [
            (status.has_master, SecretName::CrossSigningMasterKey),
            (
                status.has_self_signing,
                SecretName::CrossSigningSelfSigningKey,
            ),
            (
                status.has_user_signing,
                SecretName::CrossSigningUserSigningKey,
            ),
        ] {
            if !has {
                missing.push(name);
            }
        }
    }
    if !encryption.backups().are_enabled().await {
        missing.push(SecretName::RecoveryKey);
    }
    missing
}

/// Sends the requests of the SDK again. The SDK takes a secret only as the answer to a request it knows, so these keep
/// their IDs, which are in its store.
async fn ask(client: &Client, store: &SqliteCryptoStore, secrets: Vec<SecretName>) -> Result<()> {
    let (Some(user_id), Some(device_id)) = (client.user_id(), client.device_id()) else {
        return Ok(());
    };
    for name in secrets {
        let Some(request) = store
            .get_secret_request_by_info(&name.clone().into())
            .await
            .map_err(sdk)?
        else {
            continue;
        };
        let content = ToDeviceSecretRequestEventContent::new(
            RequestAction::Request(SecretRequestAction::new(name)),
            device_id.to_owned(),
            request.request_id,
        );
        let content = Raw::new(&content).map_err(sdk)?.cast_unchecked();
        client
            .send(send_event_to_device::v3::Request::new_raw(
                ToDeviceEventType::SecretRequest,
                TransactionId::new(),
                BTreeMap::from([(
                    user_id.to_owned(),
                    BTreeMap::from([(DeviceIdOrAllDevices::AllDevices, content)]),
                )]),
            ))
            .await
            .map_err(sdk)?;
    }
    Ok(())
}
