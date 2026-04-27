use crate::{message::RedisMessage, server::{Role, ServerState}};
use anyhow::Result;

const EMPTY_RDB: &[u8] = &[
    0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, // REDIS0011
    0xfa, 0x09, b'r', b'e', b'd', b'i', b's', b'-', b'v', b'e', b'r',
    0x05, b'7', b'.', b'2', b'.', b'0',
    0xfa, 0x0a, b'r', b'e', b'd', b'i', b's', b'-', b'b', b'i', b't', b's',
    0xc0, 0x40,
    0xfa, 0x05, b'c', b't', b'i', b'm', b'e', 0xc2, 0x6d, 0x08, 0xbc, 0x65,
    0xfa, 0x08, b'u', b's', b'e', b'd', b'-', b'm', b'e', b'm',
    0xc2, 0xb0, 0xc4, 0x10, 0x00,
    0xfa, 0x08, b'a', b'o', b'f', b'-', b'b', b'a', b's', b'e', 0xc0, 0x00,
    0xff, 0xf0, 0x6e, 0x3b, 0xfe, 0xc0, 0xff, 0x5a, 0xa2,
];

pub struct PSync {
    replication_id: String,
    offset: i64,
}

impl PSync {
    pub fn new(replication_id: impl Into<String>, offset: i64) -> Self {
        Self { replication_id: replication_id.into(), offset }
    }

    pub fn parse(args: &[String]) -> Result<Self> {
        if args.len() < 3 {
            return Err(anyhow::anyhow!("PSYNC requires exactly 2 arguments"));
        }

        Ok(PSync {
            replication_id: args[1].clone(),
            offset: args[2].parse().unwrap(),
        })
    }

    pub fn to_message(self) -> RedisMessage {
        RedisMessage::Array(vec![
            RedisMessage::Bulk("PSYNC".to_string()),
            RedisMessage::Bulk(self.replication_id),
            RedisMessage::Bulk(self.offset.to_string()),
        ])
    }

    pub fn execute(&self, state: &ServerState) -> Vec<RedisMessage> {
        if let Role::Master(master) = &state.config.role {
            vec![
            RedisMessage::String(format!("FULLRESYNC {} 0", master.master_replid)),
            RedisMessage::RawBulk(EMPTY_RDB.to_vec()),
            ]
        } else {
            vec![RedisMessage::Error("ERR Only master can execute PSYNC".to_string())]
        }
    }
}

#[cfg(test)]
mod tests {
}
