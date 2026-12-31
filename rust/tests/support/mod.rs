//! Runs a real tuwunel homeserver (`TUWUNEL_BIN`) whose accounts log in with a JWT.

use std::{
    net::TcpListener,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, KeyInit, Mac};
use matrix_bridge::{
    BridgeClient, ClientConfig, Message, OutgoingFile, Session,
    matrix_sdk::{
        Client,
        ruma::{
            EventId, OwnedRoomId, RoomId, UserId,
            api::client::room::create_room::v3::Request as CreateRoom,
            events::{
                InitialStateEvent,
                room::{
                    encryption::RoomEncryptionEventContent,
                    history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
                },
            },
            serde::Raw,
        },
    },
};
use serde_json::json;
use sha2::Sha256;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const SECRET: &str = "matrix-bridge-test-secret-that-is-long-enough";
pub const JWT_LOGIN: &str = "org.matrix.login.jwt";

pub struct Homeserver {
    process: Child,
    data: TempDir,
    pub url: String,
}

impl Homeserver {
    pub async fn start() -> Self {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
        let binary =
            std::env::var("TUWUNEL_BIN").expect("TUWUNEL_BIN must point to a tuwunel binary");
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let data = tempfile::tempdir().unwrap();
        let config = data.path().join("tuwunel.toml");
        std::fs::write(
            &config,
            format!(
                r#"[global]
server_name = "bridge.test"
database_path = "{}"
address = ["127.0.0.1"]
port = {port}
allow_registration = false
login_with_password = false
allow_federation = false
allow_legacy_media = true
allow_encryption = true
trusted_servers = []
new_user_displayname_suffix = ""
grant_admin_to_first_user = false
log = "error"

[global.jwt]
enable = true
key = "{SECRET}"
algorithm = "HS256"
require_exp = true
"#,
                data.path().join("db").display()
            ),
        )
        .unwrap();
        let homeserver = Self {
            process: run(&binary, &config),
            data,
            url: format!("http://127.0.0.1:{port}"),
        };
        homeserver.answers().await;
        homeserver
    }

    /// After `stop`, as when the network is back.
    #[allow(dead_code)] // Every test file has a copy of this module, and only one goes offline.
    pub async fn start_again(&mut self) {
        let binary = std::env::var("TUWUNEL_BIN").unwrap();
        self.process = run(&binary, &self.data.path().join("tuwunel.toml"));
        self.answers().await;
    }

    async fn answers(&self) {
        eventually("the homeserver answers", || async {
            std::net::TcpStream::connect(self.url.trim_start_matches("http://")).is_ok()
        })
        .await;
    }

    /// Logs a device in, as the backend of an app does, and returns what the backend gives the app.
    pub async fn session(&self, user: &str, device_id: &str) -> Session {
        login(&self.url, user, device_id).await
    }

    /// A new device of `user`, logged in and syncing.
    pub async fn device(&self, user: &str, device_id: &str) -> BridgeClient {
        let client = self.open(device_id, "store key").await.unwrap();
        client
            .restore(self.session(user, device_id).await)
            .await
            .unwrap();
        client.start_sync();
        client
    }

    /// `device`, straight to the homeserver when others go through a proxy.
    #[allow(dead_code)] // Not every test has a proxy.
    pub async fn device_beside(&self, proxy: &Proxy, user: &str, device_id: &str) -> BridgeClient {
        let beside = proxy.homeserver.clone();
        let client = BridgeClient::open(ClientConfig {
            homeserver_url: beside.clone(),
            store_path: self.store(device_id),
            store_key: "store key".to_owned(),
        })
        .await
        .unwrap();
        client
            .restore(login(&beside, user, device_id).await)
            .await
            .unwrap();
        client.start_sync();
        client
    }

    pub async fn open(&self, device_id: &str, key: &str) -> matrix_bridge::Result<BridgeClient> {
        BridgeClient::open(ClientConfig {
            homeserver_url: self.url.clone(),
            store_path: self.store(device_id),
            store_key: key.to_owned(),
        })
        .await
    }

    pub fn store(&self, device_id: &str) -> std::path::PathBuf {
        self.data.path().join("devices").join(device_id)
    }
}

async fn login(url: &str, user: &str, device_id: &str) -> Session {
    let client = Client::builder().homeserver_url(url).build().await.unwrap();
    let data = json!({ "token": token(user) }).as_object().unwrap().clone();
    let response = client
        .matrix_auth()
        .login_custom(JWT_LOGIN, data)
        .unwrap()
        .device_id(device_id)
        .initial_device_display_name(&format!("Test · {device_id}"))
        .send()
        .await
        .unwrap();
    Session {
        user_id: response.user_id.to_string(),
        device_id: response.device_id.to_string(),
        access_token: response.access_token,
    }
}

fn run(binary: &str, config: &std::path::Path) -> Child {
    Command::new(binary)
        .env("TUWUNEL_CONFIG", config)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap()
}

impl Homeserver {
    /// As when the network is gone. The stores of the devices stay.
    pub fn stop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Drop for Homeserver {
    fn drop(&mut self) {
        self.stop();
    }
}

pub fn token(user: &str) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let encode = |value: serde_json::Value| URL_SAFE_NO_PAD.encode(value.to_string());
    let unsigned = format!(
        "{}.{}",
        encode(json!({ "alg": "HS256", "typ": "JWT" })),
        encode(json!({ "sub": user, "iat": now, "exp": now + 60 }))
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(SECRET.as_bytes()).unwrap();
    mac.update(unsigned.as_bytes());
    format!(
        "{unsigned}.{}",
        URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
    )
}

pub async fn eventually<F, Fut>(what: &str, check: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..120 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("did not happen: {what}");
}

/// Creates an encrypted room and waits until `other` has joined it.
#[allow(dead_code)] // `tests/direct.rs` has the client make its rooms.
pub async fn encrypted_room(owner: &BridgeClient, other: &BridgeClient) -> OwnedRoomId {
    let mut request = CreateRoom::new();
    let encryption = InitialStateEvent::with_empty_state_key(
        RoomEncryptionEventContent::with_recommended_defaults(),
    );
    let visibility = InitialStateEvent::with_empty_state_key(
        RoomHistoryVisibilityEventContent::new(HistoryVisibility::Shared),
    );
    request.initial_state = vec![
        Raw::new(&encryption).unwrap().cast_unchecked(),
        Raw::new(&visibility).unwrap().cast_unchecked(),
    ];
    let room = owner.sdk().create_room(request).await.unwrap();
    let room_id = room.room_id().to_owned();
    invite(owner, other, &room_id).await;
    room_id
}

#[allow(dead_code)] // As above.
pub async fn invite(owner: &BridgeClient, other: &BridgeClient, room_id: &RoomId) {
    let user_id: &UserId = other.sdk().user_id().unwrap();
    let room = owner.sdk().get_room(room_id).unwrap();
    room.invite_user_by_id(user_id).await.unwrap();
    eventually("the invitation arrives", || async {
        other.invitations().iter().any(|id| id == room_id)
    })
    .await;
    other.sdk().get_room(room_id).unwrap().join().await.unwrap();
    eventually("the owner sees the member", || async {
        room.get_member_no_sync(user_id)
            .await
            .unwrap()
            .is_some_and(|member| {
                *member.membership()
                    == matrix_bridge::matrix_sdk::ruma::events::room::member::MembershipState::Join
            })
    })
    .await;
}

/// The text of a message as this device reads it; none when it cannot decrypt it.
pub async fn read(client: &BridgeClient, room_id: &RoomId, event_id: &str) -> Option<String> {
    match client
        .message(room_id, &EventId::parse(event_id).unwrap())
        .await
    {
        Ok(Message::Content(event)) => event["content"]["body"].as_str().map(str::to_owned),
        _ => None,
    }
}

pub async fn reads(client: &BridgeClient, room_id: &RoomId, event_id: &str, text: &str) {
    eventually(&format!("the device reads \"{text}\""), || async {
        read(client, room_id, event_id).await.as_deref() == Some(text)
    })
    .await;
}

#[allow(dead_code)] // Not every test sends files.
pub fn file(name: &str, mime_type: &str, data: Vec<u8>) -> OutgoingFile {
    OutgoingFile {
        name: name.to_owned(),
        mime_type: mime_type.to_owned(),
        data,
        ..OutgoingFile::default()
    }
}

/// What stands between a device and the homeserver, and fails as a network or a reverse proxy does.
#[allow(dead_code)] // Not every test needs one.
pub struct Proxy {
    homeserver: String,
    failing: Arc<Mutex<Option<(String, Failure)>>>,
    /// The method and the path of each request that failed.
    pub failed: Arc<Mutex<Vec<String>>>,
}

#[allow(dead_code)] // As above.
#[derive(Clone, Copy)]
pub enum Failure {
    /// The connection breaks.
    Break,
    /// No answer comes.
    Silence,
    /// The answer breaks after so many bytes.
    Cut(u64),
    /// Nothing more comes after so many bytes.
    Stall(u64),
    /// The proxy answers this itself, with a body that is no JSON.
    Status(&'static str),
    /// The proxy answers this JSON itself.
    Answer(&'static str),
    /// The proxy answers that this is forbidden.
    Refuse,
    /// It passes once something else fails, or nothing.
    Hold,
    /// It passes, and its answer is held as above. `failed` has it once more, with "answered", when the answer is there.
    HoldAnswer,
    /// It passes, and a challenge is answered for this user: as a homeserver that asks for no authentication.
    Authorize(&'static str),
}

#[allow(dead_code)] // As above.
impl Proxy {
    /// Devices that are opened from now on reach the homeserver through it.
    pub async fn before(server: &mut Homeserver) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let homeserver = server.url.trim_start_matches("http://").to_owned();
        server.url = format!("http://{address}");
        let proxy = Self {
            homeserver: format!("http://{homeserver}"),
            failing: Arc::default(),
            failed: Arc::default(),
        };
        let (failing, failed) = (proxy.failing.clone(), proxy.failed.clone());
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (failing, failed) = (failing.clone(), failed.clone());
                let homeserver = homeserver.clone();
                tokio::spawn(async move { pass(client, &homeserver, &failing, &failed).await });
            }
        });
        proxy
    }

    /// Fails every request whose method and path have `part` in them.
    pub fn fail(&self, part: &str, failure: Failure) {
        *self.failing.lock().unwrap() = Some((part.to_owned(), failure));
    }

    pub fn heal(&self) {
        *self.failing.lock().unwrap() = None;
    }
}

/// One request on each connection, so each can fail on its own.
async fn pass(
    mut client: TcpStream,
    homeserver: &str,
    failing: &Mutex<Option<(String, Failure)>>,
    failed: &Mutex<Vec<String>>,
) -> Option<()> {
    let mut read = Vec::new();
    let end = loop {
        if let Some(end) = read.windows(4).position(|four| four == b"\r\n\r\n") {
            break end;
        }
        if client.read_buf(&mut read).await.ok()? == 0 {
            return None;
        }
    };
    let head = String::from_utf8(read[..end].to_vec()).ok()?;
    let request = head.lines().next()?.to_owned();
    let failure = failing.lock().unwrap().clone();
    let mut most = u64::MAX;
    let mut stalls = false;
    if let Some((part, failure)) = failure
        && request.contains(&part)
    {
        failed.lock().unwrap().push(request.clone());
        let released = async || {
            let is_held = || {
                let failing = failing.lock().unwrap();
                failing.as_ref().is_some_and(|(now, _)| *now == part)
            };
            while is_held() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        match failure {
            Failure::Break => return None,
            Failure::Hold => released().await,
            Failure::HoldAnswer => {
                let answer = exchange(homeserver, &head, &serde_json::Value::Null).await?;
                failed.lock().unwrap().push(format!("{request} answered"));
                released().await;
                client.write_all(answer.as_bytes()).await.ok()?;
                return None;
            }
            Failure::Authorize(user) => {
                let length = head.lines().find_map(|line| {
                    let line = line.to_ascii_lowercase();
                    line.strip_prefix("content-length:")?.trim().parse().ok()
                });
                while read.len() < end + 4 + length.unwrap_or(0) {
                    client.read_buf(&mut read).await.ok()?;
                }
                let mut body: serde_json::Value = serde_json::from_slice(&read[end + 4..]).ok()?;
                let mut answer = exchange(homeserver, &head, &body).await?;
                // Past the size of the chunk it may come in.
                let json = answer.find('{')?..=answer.rfind('}')?;
                let challenge = serde_json::from_str::<serde_json::Value>(&answer[json]).ok()?;
                if let Some(session) = challenge["session"].as_str() {
                    body["auth"] =
                        json!({ "type": JWT_LOGIN, "session": session, "token": token(user) });
                    answer = exchange(homeserver, &head, &body).await?;
                }
                client.write_all(answer.as_bytes()).await.ok()?;
                return None;
            }
            Failure::Silence => std::future::pending().await,
            Failure::Cut(bytes) => most = bytes,
            Failure::Stall(bytes) => (most, stalls) = (bytes, true),
            Failure::Answer(json) => {
                let answer = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
                    json.len()
                );
                client.write_all(answer.as_bytes()).await.ok()?;
                return None;
            }
            Failure::Refuse => {
                let json = r#"{"errcode":"M_FORBIDDEN","error":"refused"}"#;
                let answer = format!(
                    "HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",
                    json.len()
                );
                client.write_all(answer.as_bytes()).await.ok()?;
                return None;
            }
            Failure::Status(status) => {
                let answer = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: 5\r\nConnection: close\r\n\r\nproxy"
                );
                client.write_all(answer.as_bytes()).await.ok()?;
                client.shutdown().await.ok()?;
                let _ = tokio::io::copy(&mut client, &mut tokio::io::sink()).await;
                return None;
            }
        }
    }
    let mut server = TcpStream::connect(homeserver).await.ok()?;
    let head: Vec<_> = head
        .lines()
        .filter(|line| !line.to_ascii_lowercase().starts_with("connection:"))
        .chain(["Connection: close"])
        .collect();
    server
        .write_all((head.join("\r\n") + "\r\n\r\n").as_bytes())
        .await
        .ok()?;
    server.write_all(&read[end + 4..]).await.ok()?;
    let (mut from_client, mut to_client) = client.split();
    let (from_server, mut to_server) = server.split();
    let mut from_server = from_server.take(most);
    let up = async {
        let _ = tokio::io::copy(&mut from_client, &mut to_server).await;
        std::future::pending::<()>().await;
    };
    tokio::select! {
        () = up => {}
        _ = tokio::io::copy(&mut from_server, &mut to_client) => {}
    }
    if stalls {
        std::future::pending::<()>().await;
    }
    to_client.shutdown().await.ok()
}

/// Sends a request with another body and returns the whole answer.
async fn exchange(homeserver: &str, head: &str, body: &serde_json::Value) -> Option<String> {
    let body = body.to_string();
    let length = format!("Content-Length: {}", body.len());
    let head: Vec<_> = head
        .lines()
        .filter(|line| {
            let line = line.to_ascii_lowercase();
            !line.starts_with("connection:") && !line.starts_with("content-length:")
        })
        .chain(["Connection: close", &length])
        .collect();
    let mut server = TcpStream::connect(homeserver).await.ok()?;
    let request = head.join("\r\n") + "\r\n\r\n" + body.as_str();
    server.write_all(request.as_bytes()).await.ok()?;
    let mut answer = String::new();
    server.read_to_string(&mut answer).await.ok()?;
    Some(answer)
}
