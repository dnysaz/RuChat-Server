//! Protocol types shared by the RuChat server and client.

use serde::{Deserialize, Serialize};

/// Protocol version. Client and server must match.
pub const PROTOCOL_VERSION: u32 = 2;

/// Maximum length of a single chat message (characters).
pub const MAX_CONTENT_LEN: usize = 4096;

/// Maximum username length.
pub const MAX_USERNAME_LEN: usize = 24;

/// Maximum room name length.
pub const MAX_ROOM_LEN: usize = 32;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum ClientMessage {
    /// Must be the first message sent after the WebSocket opens.
    Auth {
        key: String,
        username: String,
        version: u32,
    },
    CreateRoom {
        name: String,
    },
    /// `room` may be a room ID or a room name (case-insensitive).
    JoinRoom {
        room: String,
    },
    LeaveRoom,
    SendMessage {
        content: String,
    },
    /// Private message to another online user (relayed by the server).
    DirectMessage {
        to: String,
        content: String,
    },
    ListRooms,
    ListUsers,
    Ping,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum ServerMessage {
    AuthOk {
        user_id: String,
        username: String,
        users: Vec<UserInfo>,
        rooms: Vec<RoomInfo>,
    },
    AuthError {
        message: String,
    },
    RoomList {
        rooms: Vec<RoomInfo>,
    },
    RoomJoined {
        room_id: String,
        name: String,
        members: Vec<String>,
    },
    RoomLeft {
        room_id: String,
        name: String,
    },
    Message {
        room_id: String,
        room_name: String,
        sender: String,
        content: String,
        timestamp: String,
    },
    DirectMessage {
        sender: String,
        to: String,
        content: String,
        timestamp: String,
    },
    UserJoined {
        room_id: String,
        username: String,
    },
    UserLeft {
        room_id: String,
        username: String,
    },
    UserList {
        users: Vec<UserInfo>,
    },
    Error {
        message: String,
    },
    Pong,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserInfo {
    pub username: String,
    /// Name of the room the user is currently in, if any.
    pub room: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomInfo {
    pub id: String,
    pub name: String,
    pub member_count: usize,
}

/// Validate + normalize a username: letters/digits/`_`/`-`/`.`, no spaces.
pub fn validate_username(raw: &str) -> Result<String, String> {
    let name = raw.trim();
    if name.is_empty() {
        return Err("username must not be empty".into());
    }
    if name.chars().count() > MAX_USERNAME_LEN {
        return Err(format!(
            "username must be at most {MAX_USERNAME_LEN} characters"
        ));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err("username may only contain letters, digits, '_', '-', '.'".into());
    }
    Ok(name.to_string())
}

/// Validate + normalize a room name (spaces allowed, no control characters).
pub fn validate_room_name(raw: &str) -> Result<String, String> {
    let name = raw.trim();
    if name.is_empty() {
        return Err("room name must not be empty".into());
    }
    if name.chars().count() > MAX_ROOM_LEN {
        return Err(format!("room name must be at most {MAX_ROOM_LEN} characters"));
    }
    if name.chars().any(|c| c.is_control()) {
        return Err("room name contains invalid characters".into());
    }
    if name.starts_with('/') {
        return Err("room name must not start with '/'".into());
    }
    Ok(name.to_string())
}

/// Validate the body of a chat / DM message.
pub fn validate_content(raw: &str) -> Result<String, String> {
    let content = raw.trim();
    if content.is_empty() {
        return Err("message must not be empty".into());
    }
    if content.chars().count() > MAX_CONTENT_LEN {
        return Err(format!(
            "message must be at most {MAX_CONTENT_LEN} characters"
        ));
    }
    if content.chars().any(|c| c.is_control() && c != '\n' && c != '\t') {
        return Err("message contains invalid characters".into());
    }
    Ok(content.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn username_rules() {
        assert!(validate_username("  alice ").is_ok());
        assert_eq!(validate_username("  alice ").unwrap(), "alice");
        assert!(validate_username("bob_99-x.y").is_ok());
        assert!(validate_username("").is_err());
        assert!(validate_username("a b").is_err());
        assert!(validate_username(&"x".repeat(MAX_USERNAME_LEN + 1)).is_err());
    }

    #[test]
    fn room_rules() {
        assert_eq!(validate_room_name("  General Chat ").unwrap(), "General Chat");
        assert!(validate_room_name("   ").is_err());
        assert!(validate_room_name("/join").is_err());
        assert!(validate_room_name("a\tb").is_err());
    }

    #[test]
    fn content_rules() {
        assert_eq!(validate_content(" hi ").unwrap(), "hi");
        assert!(validate_content("").is_err());
        assert!(validate_content(&"x".repeat(MAX_CONTENT_LEN + 1)).is_err());
    }

    #[test]
    fn protocol_roundtrip() {
        let msg = ClientMessage::Auth {
            key: "k".into(),
            username: "alice".into(),
            version: PROTOCOL_VERSION,
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"type\":\"Auth\""));
        let back: ClientMessage = serde_json::from_str(&json).unwrap();
        assert!(matches!(back, ClientMessage::Auth { .. }));

        let msg = ServerMessage::DirectMessage {
            sender: "a".into(),
            to: "b".into(),
            content: "hi".into(),
            timestamp: "t".into(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        let back: ServerMessage = serde_json::from_str(&json).unwrap();
        assert!(matches!(back, ServerMessage::DirectMessage { .. }));
    }
}
