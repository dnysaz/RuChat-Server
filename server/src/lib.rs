//! RuChat server logic: WebSocket + API-key auth + rooms + DMs.

use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use ruchat_shared::{
    validate_content, validate_room_name, validate_username, ClientMessage, RoomInfo, ServerMessage,
    UserInfo, PROTOCOL_VERSION,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, RwLock};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::tls::{TlsServer, TLS_HANDSHAKE_TIMEOUT};

pub mod tls;

/// How long a connection may wait for its first Auth message.
pub const AUTH_TIMEOUT: Duration = Duration::from_secs(20);
/// Failed Auth attempts allowed before the connection is dropped.
const MAX_AUTH_ATTEMPTS: usize = 5;
/// Delay after a failed Auth to slow down brute force.
const AUTH_FAIL_DELAY: Duration = Duration::from_millis(500);
/// Interval for the idle-timeout check.
const TICK: Duration = Duration::from_secs(10);
/// Maximum accepted WebSocket frame/message size.
const MAX_FRAME_SIZE: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// API key every client must present.
    pub api_key: String,
    /// 0 = unlimited.
    pub max_clients: usize,
    /// None = no idle timeout.
    pub idle_timeout: Option<Duration>,
}

struct UserEntry {
    username: String,
    tx: mpsc::UnboundedSender<ServerMessage>,
    room: Option<String>,
}

struct Room {
    name: String,
    /// IDs of member users.
    members: Vec<String>,
}

#[derive(Default)]
struct Inner {
    users: HashMap<String, UserEntry>,
    rooms: HashMap<String, Room>,
}

impl Inner {
    fn user_list(&self) -> Vec<UserInfo> {
        let mut list: Vec<UserInfo> = self
            .users
            .values()
            .map(|u| UserInfo {
                username: u.username.clone(),
                room: u
                    .room
                    .as_ref()
                    .and_then(|id| self.rooms.get(id))
                    .map(|r| r.name.clone()),
            })
            .collect();
        list.sort_by(|a, b| a.username.to_lowercase().cmp(&b.username.to_lowercase()));
        list
    }

    fn room_list(&self) -> Vec<RoomInfo> {
        let mut list: Vec<RoomInfo> = self
            .rooms
            .iter()
            .map(|(id, r)| RoomInfo {
                id: id.clone(),
                name: r.name.clone(),
                member_count: r.members.len(),
            })
            .collect();
        list.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
        list
    }

    fn broadcast(&self, msg: &ServerMessage, except_uid: Option<&str>) {
        for (uid, user) in &self.users {
            if Some(uid.as_str()) == except_uid {
                continue;
            }
            let _ = user.tx.send(msg.clone());
        }
    }

    fn send_to_room(&self, room_id: &str, msg: &ServerMessage, except_uid: Option<&str>) {
        let Some(room) = self.rooms.get(room_id) else {
            return;
        };
        for uid in &room.members {
            if Some(uid.as_str()) == except_uid {
                continue;
            }
            if let Some(user) = self.users.get(uid) {
                let _ = user.tx.send(msg.clone());
            }
        }
    }

    fn find_user(&self, name: &str) -> Option<String> {
        self.users
            .iter()
            .find(|(_, u)| u.username.eq_ignore_ascii_case(name))
            .map(|(uid, _)| uid.clone())
    }

    fn find_room_id(&self, key: &str) -> Option<String> {
        if let Some((id, _)) = self.rooms.get_key_value(key) {
            return Some(id.clone());
        }
        self.rooms
            .iter()
            .find(|(_, r)| r.name.eq_ignore_ascii_case(key))
            .map(|(id, _)| id.clone())
    }

    fn room_member_names(&self, room_id: &str) -> Vec<String> {
        let Some(room) = self.rooms.get(room_id) else {
            return Vec::new();
        };
        let mut names: Vec<String> = room
            .members
            .iter()
            .filter_map(|uid| self.users.get(uid).map(|u| u.username.clone()))
            .collect();
        names.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()));
        names
    }

    /// Remove the user from their room (empty rooms are deleted).
    fn leave_room(&mut self, uid: &str) -> Option<(String, String)> {
        let room_id = self.users.get_mut(uid)?.room.take()?;
        let mut name = String::new();
        if let Some(room) = self.rooms.get_mut(&room_id) {
            room.members.retain(|m| m != uid);
            name = room.name.clone();
        }
        if self
            .rooms
            .get(&room_id)
            .map(|r| r.members.is_empty())
            .unwrap_or(false)
        {
            self.rooms.remove(&room_id);
        }
        Some((room_id, name))
    }

    /// Re-send the room list and online-user list to every client.
    fn broadcast_directory(&self) {
        self.broadcast(
            &ServerMessage::RoomList {
                rooms: self.room_list(),
            },
            None,
        );
        self.broadcast(
            &ServerMessage::UserList {
                users: self.user_list(),
            },
            None,
        );
    }
}

struct State {
    inner: RwLock<Inner>,
}

fn now_ts() -> String {
    chrono::Utc::now().to_rfc3339()
}

fn error_msg(message: impl Into<String>) -> ServerMessage {
    ServerMessage::Error {
        message: message.into(),
    }
}

fn auth_error(message: impl Into<String>) -> ServerMessage {
    ServerMessage::AuthError {
        message: message.into(),
    }
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Accept connections forever on an already-bound listener.
///
/// When `tls` is set, every accepted TCP connection is upgraded to TLS before
/// the WebSocket handshake.
pub async fn serve(listener: TcpListener, cfg: ServerConfig, tls: Option<TlsServer>) -> Result<()> {
    let state = Arc::new(State {
        inner: RwLock::new(Inner::default()),
    });
    let cfg = Arc::new(cfg);

    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let state = Arc::clone(&state);
                let cfg = Arc::clone(&cfg);
                let tls = tls.clone();
                tokio::spawn(async move {
                    let result = async {
                        if let Some(tls_server) = tls {
                            let stream = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, tls_server.accept(stream))
                                .await
                                .context("TLS handshake timed out")??;
                            handle_connection(stream, peer.to_string(), state, cfg).await
                        } else {
                            handle_connection(stream, peer.to_string(), state, cfg).await
                        }
                    }
                    .await;
                    if let Err(e) = result {
                        debug!("connection {peer} ended: {e:#}");
                    }
                });
            }
            Err(e) => {
                warn!("failed to accept connection: {e}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

async fn handle_connection<S>(
    stream: S,
    peer: String,
    state: Arc<State>,
    cfg: Arc<ServerConfig>,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(MAX_FRAME_SIZE);
    ws_cfg.max_frame_size = Some(MAX_FRAME_SIZE);
    let ws = tokio_tungstenite::accept_async_with_config(stream, Some(ws_cfg))
        .await
        .context("websocket handshake failed")?;

    let (mut sink, mut incoming) = ws.split();
    let (tx, mut out_rx) = mpsc::unbounded_channel::<ServerMessage>();

    // Writer task: the only owner of the WebSocket sink.
    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let Ok(json) = serde_json::to_string(&msg) else {
                continue;
            };
            if sink.send(Message::Text(json)).await.is_err() {
                break;
            }
        }
        let _ = sink.close().await;
    });

    // ---------- Authentication phase ----------
    let mut attempts = 0usize;
    let mut uid = String::new();
    let mut username = String::new();

    while uid.is_empty() {
        if attempts >= MAX_AUTH_ATTEMPTS {
            let _ = tx.send(auth_error("too many attempts, closing connection"));
            break;
        }

        let frame = match tokio::time::timeout(AUTH_TIMEOUT, incoming.next()).await {
            Err(_) => {
                let _ = tx.send(auth_error("timeout: no auth message received"));
                break;
            }
            Ok(None) => break,
            Ok(Some(Err(e))) => {
                debug!("{peer}: read error during auth: {e}");
                break;
            }
            Ok(Some(Ok(frame))) => frame,
        };

        if frame.is_close() {
            break;
        }
        let Ok(text) = frame.to_text() else {
            continue;
        };

        let parsed: ClientMessage = match serde_json::from_str(text) {
            Ok(m) => m,
            Err(e) => {
                let _ = tx.send(error_msg(format!("invalid message format: {e}")));
                attempts += 1;
                continue;
            }
        };

        let ClientMessage::Auth {
            key,
            username: raw_name,
            version,
        } = parsed
        else {
            let _ = tx.send(error_msg("you must authenticate first"));
            attempts += 1;
            continue;
        };

        if version != PROTOCOL_VERSION {
            let _ = tx.send(auth_error(format!(
                "protocol version mismatch (server {PROTOCOL_VERSION}, client {version})"
            )));
            attempts += 1;
            continue;
        }

        if !constant_time_eq(&key, &cfg.api_key) {
            warn!("{peer}: authentication failed (wrong API key)");
            let _ = tx.send(auth_error("wrong API key"));
            attempts += 1;
            tokio::time::sleep(AUTH_FAIL_DELAY).await;
            continue;
        }

        let name = match validate_username(&raw_name) {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.send(auth_error(e));
                attempts += 1;
                continue;
            }
        };

        let new_uid = Uuid::new_v4().to_string();
        {
            let mut inner = state.inner.write().await;
            if cfg.max_clients != 0 && inner.users.len() >= cfg.max_clients {
                let _ = tx.send(auth_error("server is full, try again later"));
                break;
            }
            if inner
                .users
                .values()
                .any(|u| u.username.eq_ignore_ascii_case(&name))
            {
                let _ = tx.send(auth_error(
                    "username already taken, please choose another",
                ));
                attempts += 1;
                continue;
            }
            inner.users.insert(
                new_uid.clone(),
                UserEntry {
                    username: name.clone(),
                    tx: tx.clone(),
                    room: None,
                },
            );
        }

        uid = new_uid;
        username = name;
    }

    if uid.is_empty() {
        drop(tx);
        let _ = writer.await;
        return Ok(());
    }

    // ---------- Authentication succeeded ----------
    {
        let inner = state.inner.read().await;
        let _ = tx.send(ServerMessage::AuthOk {
            user_id: uid.clone(),
            username: username.clone(),
            users: inner.user_list(),
            rooms: inner.room_list(),
        });
        inner.broadcast(
            &ServerMessage::UserList {
                users: inner.user_list(),
            },
            Some(&uid),
        );
    }
    info!("user '{username}' connected from {peer}");

    // ---------- Main session loop ----------
    let mut last_seen = Instant::now();

    loop {
        tokio::select! {
            maybe = incoming.next() => {
                let Some(frame) = maybe else {
                    break;
                };
                let frame = match frame {
                    Ok(f) => f,
                    Err(e) => {
                        debug!("{peer}: read error: {e}");
                        break;
                    }
                };
                last_seen = Instant::now();
                if frame.is_close() {
                    break;
                }
                let Ok(text) = frame.to_text() else {
                    continue;
                };
                let parsed: ClientMessage = match serde_json::from_str(text) {
                    Ok(m) => m,
                    Err(e) => {
                        let _ = tx.send(error_msg(format!("invalid message format: {e}")));
                        continue;
                    }
                };

                match parsed {
                    ClientMessage::Auth { .. } => {
                        let _ = tx.send(error_msg("this session is already authenticated"));
                    }
                    ClientMessage::Ping => {
                        let _ = tx.send(ServerMessage::Pong);
                    }
                    ClientMessage::ListRooms => {
                        let inner = state.inner.read().await;
                        let _ = tx.send(ServerMessage::RoomList {
                            rooms: inner.room_list(),
                        });
                    }
                    ClientMessage::ListUsers => {
                        let inner = state.inner.read().await;
                        let _ = tx.send(ServerMessage::UserList {
                            users: inner.user_list(),
                        });
                    }
                    ClientMessage::SendMessage { content } => {
                        let content = match validate_content(&content) {
                            Ok(c) => c,
                            Err(e) => {
                                let _ = tx.send(error_msg(e));
                                continue;
                            }
                        };
                        let inner = state.inner.read().await;
                        let Some(room_id) = inner.users.get(&uid).and_then(|u| u.room.clone())
                        else {
                            let _ = tx.send(error_msg(
                                "you are not in a room. use /join <name> or /create <name>",
                            ));
                            continue;
                        };
                        let room_name = inner
                            .rooms
                            .get(&room_id)
                            .map(|r| r.name.clone())
                            .unwrap_or_default();
                        let msg = ServerMessage::Message {
                            room_id: room_id.clone(),
                            room_name,
                            sender: username.clone(),
                            content,
                            timestamp: now_ts(),
                        };
                        inner.send_to_room(&room_id, &msg, None);
                    }
                    ClientMessage::DirectMessage { to, content } => {
                        let content = match validate_content(&content) {
                            Ok(c) => c,
                            Err(e) => {
                                let _ = tx.send(error_msg(e));
                                continue;
                            }
                        };
                        let target = to.trim();
                        if target.is_empty() {
                            let _ = tx.send(error_msg("DM recipient must not be empty"));
                            continue;
                        }
                        if target.eq_ignore_ascii_case(&username) {
                            let _ = tx.send(error_msg("you cannot DM yourself"));
                            continue;
                        }
                        let inner = state.inner.read().await;
                        match inner.find_user(target) {
                            Some(target_uid) => {
                                let target_name = inner
                                    .users
                                    .get(&target_uid)
                                    .map(|u| u.username.clone())
                                    .unwrap_or_else(|| target.to_string());
                                let msg = ServerMessage::DirectMessage {
                                    sender: username.clone(),
                                    to: target_name,
                                    content,
                                    timestamp: now_ts(),
                                };
                                if let Some(user) = inner.users.get(&target_uid) {
                                    let _ = user.tx.send(msg.clone());
                                }
                                let _ = tx.send(msg);
                            }
                            None => {
                                let _ = tx.send(error_msg(format!(
                                    "user '{target}' is not online"
                                )));
                            }
                        }
                    }
                    ClientMessage::CreateRoom { name } => {
                        let name = match validate_room_name(&name) {
                            Ok(n) => n,
                            Err(e) => {
                                let _ = tx.send(error_msg(e));
                                continue;
                            }
                        };
                        let mut inner = state.inner.write().await;
                        if inner
                            .rooms
                            .values()
                            .any(|r| r.name.eq_ignore_ascii_case(&name))
                        {
                            let _ = tx.send(error_msg(format!(
                                "room '{name}' already exists, just /join {name}"
                            )));
                            continue;
                        }
                        let prev = inner.leave_room(&uid);
                        let room_id = Uuid::new_v4().to_string();
                        inner.rooms.insert(
                            room_id.clone(),
                            Room {
                                name: name.clone(),
                                members: vec![uid.clone()],
                            },
                        );
                        if let Some(user) = inner.users.get_mut(&uid) {
                            user.room = Some(room_id.clone());
                        }
                        let _ = tx.send(ServerMessage::RoomJoined {
                            room_id: room_id.clone(),
                            name,
                            members: vec![username.clone()],
                        });
                        if let Some((prev_id, _)) = prev {
                            inner.send_to_room(
                                &prev_id,
                                &ServerMessage::UserLeft {
                                    room_id: prev_id.clone(),
                                    username: username.clone(),
                                },
                                None,
                            );
                        }
                        inner.broadcast_directory();
                    }
                    ClientMessage::JoinRoom { room } => {
                        let key = room.trim();
                        if key.is_empty() {
                            let _ = tx.send(error_msg("usage: /join <room name>"));
                            continue;
                        }
                        let mut inner = state.inner.write().await;
                        let Some(room_id) = inner.find_room_id(key) else {
                            let _ = tx.send(error_msg(format!(
                                "room '{key}' not found. type /rooms to list rooms"
                            )));
                            continue;
                        };
                        if inner.users.get(&uid).and_then(|u| u.room.as_deref())
                            == Some(room_id.as_str())
                        {
                            let _ = tx.send(error_msg("you are already in that room"));
                            continue;
                        }
                        let prev = inner.leave_room(&uid);
                        if let Some(r) = inner.rooms.get_mut(&room_id) {
                            r.members.push(uid.clone());
                        }
                        let room_name = inner
                            .rooms
                            .get(&room_id)
                            .map(|r| r.name.clone())
                            .unwrap_or_else(|| room_id.clone());
                        let members = inner.room_member_names(&room_id);
                        if let Some(user) = inner.users.get_mut(&uid) {
                            user.room = Some(room_id.clone());
                        }
                        let _ = tx.send(ServerMessage::RoomJoined {
                            room_id: room_id.clone(),
                            name: room_name,
                            members,
                        });
                        inner.send_to_room(
                            &room_id,
                            &ServerMessage::UserJoined {
                                room_id: room_id.clone(),
                                username: username.clone(),
                            },
                            Some(&uid),
                        );
                        if let Some((prev_id, _)) = prev {
                            inner.send_to_room(
                                &prev_id,
                                &ServerMessage::UserLeft {
                                    room_id: prev_id.clone(),
                                    username: username.clone(),
                                },
                                None,
                            );
                        }
                        inner.broadcast_directory();
                    }
                    ClientMessage::LeaveRoom => {
                        let mut inner = state.inner.write().await;
                        match inner.leave_room(&uid) {
                            Some((room_id, name)) => {
                                inner.send_to_room(
                                    &room_id,
                                    &ServerMessage::UserLeft {
                                        room_id: room_id.clone(),
                                        username: username.clone(),
                                    },
                                    None,
                                );
                                let _ = tx.send(ServerMessage::RoomLeft { room_id, name });
                                inner.broadcast_directory();
                            }
                            None => {
                                let _ = tx.send(error_msg("you are not in a room"));
                            }
                        }
                    }
                }
            }
            _ = tokio::time::sleep(TICK) => {
                if let Some(idle) = cfg.idle_timeout {
                    if last_seen.elapsed() > idle {
                        let _ = tx.send(error_msg("idle timeout: no activity"));
                        break;
                    }
                }
            }
        }
    }

    // ---------- Cleanup ----------
    {
        let mut inner = state.inner.write().await;
        if let Some((room_id, _)) = inner.leave_room(&uid) {
            inner.send_to_room(
                &room_id,
                &ServerMessage::UserLeft {
                    room_id: room_id.clone(),
                    username: username.clone(),
                },
                None,
            );
        }
        inner.users.remove(&uid);
        inner.broadcast_directory();
    }

    info!("user '{username}' disconnected from {peer}");
    drop(tx);
    let _ = writer.await;
    Ok(())
}
