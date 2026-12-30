#[derive(Debug, thiserror::Error)]
pub enum BridgeError {
    #[error("the account already has a chat identity; this device must be verified instead")]
    IdentityExists,
    #[error("the account has no chat identity yet")]
    NoIdentity,
    #[error("the chat identity is incomplete on this device, so its recovery key would not work")]
    IdentityIncomplete,
    #[error("this device is not verified")]
    NotVerified,
    #[error("the room is not encrypted")]
    RoomNotEncrypted,
    #[error("events of this type are always sent in clear")]
    NeverEncrypted,
    #[error("the room is not known to this device")]
    UnknownRoom,
    #[error("the room with this alias is not one of only these two people")]
    InvalidDirectRoom,
    #[error("the other person left the room, or was never invited")]
    PeerNotInRoom,
    #[error("no sync brought what was waited for")]
    SyncTimeout,
    #[error("the client runs another session")]
    OtherSession,
    #[error(
        "a member of the room replaced their chat identity, and the user did not accept the new one"
    )]
    IdentityChanged,
    #[error("this device has not joined the room")]
    NotJoined,
    #[error("the room keys are malformed, or not all of the room")]
    InvalidRoomKeys,
    #[error("the other device cannot do this kind of verification")]
    UnsupportedVerification,
    #[error("the verification was cancelled: {0}")]
    VerificationCancelled(String),
    #[error("the other device did not answer in time")]
    VerificationTimedOut,
    #[error("another device took the verification")]
    VerificationTaken,
    #[error("the code is not one of this verification")]
    InvalidQrCode,
    #[error("the text is not a recovery key")]
    MalformedRecoveryKey,
    #[error("the recovery key does not open the chat identity of this account")]
    WrongRecoveryKey,
    #[error("the file is not the one its message tells of")]
    BrokenFile,
    #[error("the file is larger than what was asked for")]
    FileTooLarge,
    #[error("the homeserver asked for an authentication this library does not know")]
    UnsupportedAuth,
    #[error(transparent)]
    Sdk(Box<dyn std::error::Error + Send + Sync>),
}

pub type Result<T> = std::result::Result<T, BridgeError>;

pub(crate) fn sdk<E: std::error::Error + Send + Sync + 'static>(error: E) -> BridgeError {
    BridgeError::Sdk(Box::new(error))
}
