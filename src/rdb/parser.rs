use std::collections::HashMap;
use std::io::{Cursor, Read};

use super::error::RdbError;
use super::types::{RdbDatabase, RdbEntry, RdbFile};

pub fn parse(data: &[u8]) -> Result<RdbFile, RdbError> {
    let mut cur = Cursor::new(data);

    let version = parse_header(&mut cur)?;
    let mut metadata = HashMap::new();
    let mut databases: Vec<RdbDatabase> = Vec::new();
    let mut current_db: Option<RdbDatabase> = None;

    loop {
        let marker = read_byte(&mut cur)?;

        match marker {
            0xFA => {
                let name = parse_string(&mut cur)?;
                let value = parse_string(&mut cur)?;
                metadata.insert(name, value);
            }
            0xFE => {
                if let Some(db) = current_db.take() {
                    databases.push(db);
                }
                let index = parse_length(&mut cur)?;
                current_db = Some(RdbDatabase {
                    index,
                    string_entries: HashMap::new(),
                });
            }
            0xFB => {
                // hash-table sizes — read and discard
                parse_length(&mut cur)?;
                parse_length(&mut cur)?;
            }
            0xFC => {
                let expiry_ms = read_u64_le(&mut cur)?;
                let db = current_db.get_or_insert_with(|| RdbDatabase {
                    index: 0,
                    string_entries: HashMap::new(),
                });
                read_key_value(db, &mut cur, Some(expiry_ms))?;
            }
            0xFD => {
                let expiry_s = read_u32_le(&mut cur)?;
                let expiry_ms = (expiry_s as u64) * 1000;
                let db = current_db.get_or_insert_with(|| RdbDatabase {
                    index: 0,
                    string_entries: HashMap::new(),
                });
                read_key_value(db, &mut cur, Some(expiry_ms))?;
            }
            0x00 => {
                // string key-value with no expiry (value-type byte already consumed)
                let db = current_db.get_or_insert_with(|| RdbDatabase {
                    index: 0,
                    string_entries: HashMap::new(),
                });
                let key = parse_string(&mut cur)?;
                let value = parse_string(&mut cur)?;
                db.string_entries.insert(key, RdbEntry { value, expiry_ms: None });
            }
            0xFF => break,
            other => return Err(RdbError::UnsupportedValueType(other)),
        }
    }

    if let Some(db) = current_db {
        databases.push(db);
    }

    Ok(RdbFile { version, metadata, databases })
}

fn parse_header(cur: &mut Cursor<&[u8]>) -> Result<u32, RdbError> {
    let mut buf = [0u8; 9];
    cur.read_exact(&mut buf).map_err(|_| RdbError::UnexpectedEof)?;
    if &buf[..5] != b"REDIS" {
        return Err(RdbError::InvalidMagic);
    }
    let version: u32 = std::str::from_utf8(&buf[5..9])
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(RdbError::InvalidMagic)?;
    Ok(version)
}

/// Reads a length-encoded value. Returns the length as u64.
/// For 0b11 prefix (special string encodings) this returns the type tag, not a length.
fn parse_length(cur: &mut Cursor<&[u8]>) -> Result<u64, RdbError> {
    let first = read_byte(cur)?;
    match first >> 6 {
        0b00 => Ok((first & 0x3F) as u64),
        0b01 => {
            let second = read_byte(cur)?;
            Ok((((first & 0x3F) as u64) << 8) | second as u64)
        }
        0b10 => {
            let mut buf = [0u8; 4];
            cur.read_exact(&mut buf).map_err(|_| RdbError::UnexpectedEof)?;
            Ok(u32::from_be_bytes(buf) as u64)
        }
        0b11 => Ok((first & 0x3F) as u64), // special encoding tag
        _ => unreachable!(),
    }
}

fn parse_string(cur: &mut Cursor<&[u8]>) -> Result<String, RdbError> {
    let first = read_byte(cur)?;
    match first >> 6 {
        0b11 => {
            // special integer encoding
            let tag = first & 0x3F;
            let n: i64 = match tag {
                0 => read_byte(cur)? as i8 as i64,
                1 => {
                    let mut b = [0u8; 2];
                    cur.read_exact(&mut b).map_err(|_| RdbError::UnexpectedEof)?;
                    i16::from_le_bytes(b) as i64
                }
                2 => {
                    let mut b = [0u8; 4];
                    cur.read_exact(&mut b).map_err(|_| RdbError::UnexpectedEof)?;
                    i32::from_le_bytes(b) as i64
                }
                _ => return Err(RdbError::InvalidEncoding(first)),
            };
            Ok(n.to_string())
        }
        _ => {
            // put the byte "back" by computing the length from the full byte
            let len = length_from_first_byte(first, cur)?;
            let mut buf = vec![0u8; len as usize];
            cur.read_exact(&mut buf).map_err(|_| RdbError::UnexpectedEof)?;
            String::from_utf8(buf).map_err(|_| RdbError::InvalidEncoding(first))
        }
    }
}

/// Like `parse_length` but re-uses a first byte we already read.
fn length_from_first_byte(first: u8, cur: &mut Cursor<&[u8]>) -> Result<u64, RdbError> {
    match first >> 6 {
        0b00 => Ok((first & 0x3F) as u64),
        0b01 => {
            let second = read_byte(cur)?;
            Ok((((first & 0x3F) as u64) << 8) | second as u64)
        }
        0b10 => {
            let mut buf = [0u8; 4];
            cur.read_exact(&mut buf).map_err(|_| RdbError::UnexpectedEof)?;
            Ok(u32::from_be_bytes(buf) as u64)
        }
        _ => Err(RdbError::InvalidEncoding(first)),
    }
}

fn read_key_value(
    db: &mut RdbDatabase,
    cur: &mut Cursor<&[u8]>,
    expiry_ms: Option<u64>,
) -> Result<(), RdbError> {
    let value_type = read_byte(cur)?;
    if value_type != 0x00 {
        return Err(RdbError::UnsupportedValueType(value_type));
    }
    let key = parse_string(cur)?;
    let value = parse_string(cur)?;
    db.string_entries.insert(key, RdbEntry { value, expiry_ms });
    Ok(())
}

fn read_byte(cur: &mut Cursor<&[u8]>) -> Result<u8, RdbError> {
    let mut b = [0u8; 1];
    cur.read_exact(&mut b).map_err(|_| RdbError::UnexpectedEof)?;
    Ok(b[0])
}

fn read_u64_le(cur: &mut Cursor<&[u8]>) -> Result<u64, RdbError> {
    let mut b = [0u8; 8];
    cur.read_exact(&mut b).map_err(|_| RdbError::UnexpectedEof)?;
    Ok(u64::from_le_bytes(b))
}

fn read_u32_le(cur: &mut Cursor<&[u8]>) -> Result<u32, RdbError> {
    let mut b = [0u8; 4];
    cur.read_exact(&mut b).map_err(|_| RdbError::UnexpectedEof)?;
    Ok(u32::from_le_bytes(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_test_rdb() -> Vec<u8> {
        let mut rdb = Vec::new();

        // Header: REDIS0011
        rdb.extend_from_slice(b"REDIS0011");

        // FA: redis-ver = 6.0.16
        rdb.push(0xFA);
        rdb.extend_from_slice(&[0x09]); // 9 bytes
        rdb.extend_from_slice(b"redis-ver");
        rdb.extend_from_slice(&[0x06]); // 6 bytes
        rdb.extend_from_slice(b"6.0.16");

        // FE: database 0
        rdb.push(0xFE);
        rdb.push(0x00); // index 0

        // FB: hash table sizes 3 / 2
        rdb.push(0xFB);
        rdb.push(0x03);
        rdb.push(0x02);

        // Plain string: foobar → bazqux
        rdb.push(0x00);
        rdb.extend_from_slice(&[0x06]);
        rdb.extend_from_slice(b"foobar");
        rdb.extend_from_slice(&[0x06]);
        rdb.extend_from_slice(b"bazqux");

        // FC expiry (ms): foo → bar, expires 1713824559637
        rdb.push(0xFC);
        rdb.extend_from_slice(&1713824559637u64.to_le_bytes());
        rdb.push(0x00);
        rdb.extend_from_slice(&[0x03]);
        rdb.extend_from_slice(b"foo");
        rdb.extend_from_slice(&[0x03]);
        rdb.extend_from_slice(b"bar");

        // FD expiry (s): baz → qux, expires 1714089298
        rdb.push(0xFD);
        rdb.extend_from_slice(&1714089298u32.to_le_bytes());
        rdb.push(0x00);
        rdb.extend_from_slice(&[0x03]);
        rdb.extend_from_slice(b"baz");
        rdb.extend_from_slice(&[0x03]);
        rdb.extend_from_slice(b"qux");

        // EOF + dummy checksum
        rdb.push(0xFF);
        rdb.extend_from_slice(&[0x89, 0x3b, 0xb7, 0x4e, 0xf8, 0x0f, 0x77, 0x19]);

        rdb
    }

    #[test]
    fn parses_header_version() {
        let rdb = build_test_rdb();
        let file = parse(&rdb).unwrap();
        assert_eq!(file.version, 11);
    }

    #[test]
    fn parses_metadata() {
        let rdb = build_test_rdb();
        let file = parse(&rdb).unwrap();
        assert_eq!(file.metadata.get("redis-ver").map(String::as_str), Some("6.0.16"));
    }

    #[test]
    fn parses_plain_string_entry() {
        let rdb = build_test_rdb();
        let file = parse(&rdb).unwrap();
        let db = &file.databases[0];
        let entry = db.string_entries.get("foobar").unwrap();
        assert_eq!(entry.value, "bazqux");
        assert_eq!(entry.expiry_ms, None);
    }

    #[test]
    fn parses_fc_expiry() {
        let rdb = build_test_rdb();
        let file = parse(&rdb).unwrap();
        let entry = file.databases[0].string_entries.get("foo").unwrap();
        assert_eq!(entry.value, "bar");
        assert_eq!(entry.expiry_ms, Some(1713824559637));
    }

    #[test]
    fn parses_fd_expiry_normalised_to_ms() {
        let rdb = build_test_rdb();
        let file = parse(&rdb).unwrap();
        let entry = file.databases[0].string_entries.get("baz").unwrap();
        assert_eq!(entry.value, "qux");
        assert_eq!(entry.expiry_ms, Some(1714089298 * 1000));
    }

    #[test]
    fn parses_integer_encoded_string() {
        // C0 7B → integer 123
        let mut rdb = b"REDIS0011".to_vec();
        rdb.push(0xFE); rdb.push(0x00);
        rdb.push(0xFB); rdb.push(0x01); rdb.push(0x00);
        rdb.push(0x00);
        rdb.extend_from_slice(&[0x03]); rdb.extend_from_slice(b"key");
        rdb.push(0xC0); rdb.push(0x7B); // value = 123
        rdb.push(0xFF);
        rdb.extend_from_slice(&[0; 8]);
        let file = parse(&rdb).unwrap();
        let entry = file.databases[0].string_entries.get("key").unwrap();
        assert_eq!(entry.value, "123");
    }

    #[test]
    fn errors_on_bad_magic() {
        let rdb = b"RDIS0011\xFF\x00\x00\x00\x00\x00\x00\x00\x00".to_vec();
        assert!(matches!(parse(&rdb), Err(RdbError::InvalidMagic)));
    }
}
