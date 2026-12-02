//! End-to-end tests: run the real server on a random port and talk over WebSocket.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use ruchat_server::{serve, ServerConfig};
use ruchat_shared::{ClientMessage, ServerMessage, PROTOCOL_VERSION};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

const KEY: &str = "test-key-0123456789abcdef";

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Conn {
    sink: futures_util::stream::SplitSink<Ws, Message>,
    stream: futures_util::stream::SplitStream<Ws>,
}

async fn start_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cfg = ServerConfig {
        api_key: KEY.to_string(),
        max_clients: 0,
        idle_timeout: None,
    };
    tokio::spawn(async move {
        let _ = serve(listener, cfg, None).await;
    });
    addr
}

impl Conn {
    async fn connect(addr: &str) -> Self {
        let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}"))
            .await
            .unwrap();
        let (sink, stream) = ws.split();
        Self { sink, stream }
    }

    async fn send(&mut self, msg: &ClientMessage) {
        let json = serde_json::to_string(msg).unwrap();
        self.sink.send(Message::Text(json)).await.unwrap();
    }

    async fn next(&mut self) -> ServerMessage {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(5), self.stream.next())
                .await
                .expect("timed out waiting for a server message")
                .expect("server closed the connection")
                .expect("websocket error");
            if let Ok(text) = frame.to_text() {
                return serde_json::from_str(text).unwrap();
            }
        }
    }

    async fn wait_for<F>(&mut self, pred: F) -> ServerMessage
    where
        F: Fn(&ServerMessage) -> bool,
    {
        for _ in 0..50 {
            let msg = self.next().await;
            if pred(&msg) {
                return msg;
            }
        }
        panic!("the expected message never arrived");
    }

    async fn auth(&mut self, username: &str) -> ServerMessage {
        self.send(&ClientMessage::Auth {
            key: KEY.to_string(),
            username: username.to_string(),
            version: PROTOCOL_VERSION,
        })
        .await;
        self.next().await
    }
}

fn is_auth_ok(msg: &ServerMessage) -> bool {
    matches!(msg, ServerMessage::AuthOk { .. })
}

#[tokio::test]
async fn rejects_wrong_api_key() {
    let addr = start_server().await;
    let mut conn = Conn::connect(&addr).await;

    conn.send(&ClientMessage::Auth {
        key: "wrong-api-key".to_string(),
        username: "intruder".to_string(),
        version: PROTOCOL_VERSION,
    })
    .await;

    match conn.next().await {
        ServerMessage::AuthError { .. } => {}
        other => panic!("expected AuthError, got {other:?}"),
    }
}

#[tokio::test]
async fn rejects_protocol_version_mismatch() {
    let addr = start_server().await;
    let mut conn = Conn::connect(&addr).await;

    conn.send(&ClientMessage::Auth {
        key: KEY.to_string(),
        username: "alice".to_string(),
        version: PROTOCOL_VERSION + 1,
    })
    .await;

    match conn.next().await {
        ServerMessage::AuthError { .. } => {}
        other => panic!("expected AuthError, got {other:?}"),
    }
}

#[tokio::test]
async fn rejects_duplicate_username() {
    let addr = start_server().await;

    let mut alice = Conn::connect(&addr).await;
    assert!(is_auth_ok(&alice.auth("alice").await));

    let mut impostor = Conn::connect(&addr).await;
    let reply = impostor.auth("ALICE").await;
    assert!(
        matches!(reply, ServerMessage::AuthError { .. }),
        "duplicate username must be rejected, got {reply:?}"
    );
}

#[tokio::test]
async fn room_chat_and_dm_flow() {
    let addr = start_server().await;

    // Alice connects and creates a room.
    let mut alice = Conn::connect(&addr).await;
    let welcome = alice.auth("alice").await;
    let ServerMessage::AuthOk { username, .. } = &welcome else {
        panic!("expected auth ok, got {welcome:?}");
    };
    assert_eq!(username, "alice");

    alice
        .send(&ClientMessage::CreateRoom {
            name: "General".to_string(),
        })
        .await;
    let joined = alice
        .wait_for(|m| matches!(m, ServerMessage::RoomJoined { .. }))
        .await;
    let ServerMessage::RoomJoined { room_id, name, .. } = joined else {
        unreachable!()
    };
    assert_eq!(name, "General");

    // Bob connects, sees alice online, then joins the same room by NAME.
    let mut bob = Conn::connect(&addr).await;
    let ServerMessage::AuthOk { users, rooms, .. } = bob.auth("bob").await else {
        panic!("bob failed to authenticate");
    };
    assert!(users.iter().any(|u| u.username == "alice"));
    assert!(rooms.iter().any(|r| r.name == "General"));

    bob.send(&ClientMessage::JoinRoom {
        room: "general".to_string(),
    })
    .await;
    let joined = bob
        .wait_for(|m| matches!(m, ServerMessage::RoomJoined { .. }))
        .await;
    let ServerMessage::RoomJoined { members, .. } = &joined else {
        unreachable!()
    };
    assert!(members.contains(&"alice".to_string()));
    assert!(members.contains(&"bob".to_string()));

    // Alice is notified that a user joined.
    alice
        .wait_for(|m| matches!(m, ServerMessage::UserJoined { username, .. } if username == "bob"))
        .await;

    // A room message reaches both of them.
    alice
        .send(&ClientMessage::SendMessage {
            content: "hello everyone".to_string(),
        })
        .await;
    let from_alice = bob
        .wait_for(|m| matches!(m, ServerMessage::Message { sender, .. } if sender == "alice"))
        .await;
    let ServerMessage::Message {
        content,
        room_id: msg_room,
        ..
    } = &from_alice
    else {
        unreachable!()
    };
    assert_eq!(content, "hello everyone");
    assert_eq!(msg_room, &room_id);

    // DM bob -> alice, with an echo back to bob.
    bob.send(&ClientMessage::DirectMessage {
        to: "alice".to_string(),
        content: "psst".to_string(),
    })
    .await;
    let dm = alice
        .wait_for(|m| matches!(m, ServerMessage::DirectMessage { sender, .. } if sender == "bob"))
        .await;
    let ServerMessage::DirectMessage { content, to, .. } = &dm else {
        unreachable!()
    };
    assert_eq!(content, "psst");
    assert_eq!(to, "alice");
    bob.wait_for(|m| matches!(m, ServerMessage::DirectMessage { .. }))
        .await;

    // Bob leaves -> alice gets a notification, the room stays because alice is still in it.
    bob.send(&ClientMessage::LeaveRoom).await;
    alice
        .wait_for(|m| matches!(m, ServerMessage::UserLeft { username, .. } if username == "bob"))
        .await;

    alice.send(&ClientMessage::ListRooms).await;
    let list = alice
        .wait_for(|m| matches!(m, ServerMessage::RoomList { .. }))
        .await;
    let ServerMessage::RoomList { rooms } = &list else {
        unreachable!()
    };
    assert_eq!(rooms.len(), 1);
    assert_eq!(rooms[0].member_count, 1);
}

#[tokio::test]
async fn empty_room_is_deleted_and_dm_to_offline_user_fails() {
    let addr = start_server().await;

    let mut alice = Conn::connect(&addr).await;
    alice.auth("alice").await;
    alice
        .send(&ClientMessage::CreateRoom {
            name: "temporary".to_string(),
        })
        .await;
    alice
        .wait_for(|m| matches!(m, ServerMessage::RoomJoined { .. }))
        .await;

    alice.send(&ClientMessage::LeaveRoom).await;
    alice
        .wait_for(|m| matches!(m, ServerMessage::RoomLeft { .. }))
        .await;

    alice.send(&ClientMessage::ListRooms).await;
    let ServerMessage::RoomList { rooms } = alice
        .wait_for(|m| matches!(m, ServerMessage::RoomList { .. }))
        .await
    else {
        unreachable!()
    };
    assert!(rooms.is_empty(), "an empty room must be deleted");

    alice
        .send(&ClientMessage::DirectMessage {
            to: "ghost".to_string(),
            content: "hello?".to_string(),
        })
        .await;
    let reply = alice
        .wait_for(|m| matches!(m, ServerMessage::Error { .. }))
        .await;
    let ServerMessage::Error { message } = reply else {
        unreachable!()
    };
    assert!(message.contains("is not online"));
}

#[tokio::test]
async fn sending_without_a_room_is_rejected() {
    let addr = start_server().await;

    let mut alice = Conn::connect(&addr).await;
    alice.auth("alice").await;
    alice
        .send(&ClientMessage::SendMessage {
            content: "hello".to_string(),
        })
        .await;

    let reply = alice
        .wait_for(|m| matches!(m, ServerMessage::Error { .. }))
        .await;
    let ServerMessage::Error { message } = reply else {
        unreachable!()
    };
    assert!(message.contains("not in a room"));
}
