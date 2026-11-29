use std::{collections::HashMap, f32::consts::E, hash::Hash};

use chrono::Utc;

use crate::{Storage, resp::parser::RespParser};

#[derive(Debug)]
pub enum RdbError {
    Empty,
    MissingMagicBytes,
    InvalidRdbVersion,
    InvalidLengthEncoding,
    InvalidValueEncoding,
    MissingResizeField,
}

#[derive(Debug)]
enum RedisString {
    LengthPrefix(usize),
    Integer(usize),
}

#[derive(Debug)]
pub struct RdbParser<'a> {
    bytes: &'a [u8],
    pos: usize,
    current_byte: &'a u8,
    pub rdb_version: u8,
    pub auxiliary_data: HashMap<String, String>,
    pub storage_map: HashMap<usize, HashMap<String, Storage>>,
    pub expiries: Vec<ExpiryKeys>,
}

#[derive(Debug)]
pub struct ExpiryKeys {
    pub key: String,
    pub deadline: usize,
}

impl<'a> RdbParser<'a> {
    pub fn new(bytes: &'a [u8]) -> Result<Self, RdbError> {
        if bytes.is_empty() {
            Err(RdbError::Empty)?
        }
        Ok(Self {
            bytes,
            pos: 0,
            current_byte: &bytes[0],
            rdb_version: 0,
            auxiliary_data: HashMap::new(),
            storage_map: HashMap::new(),
            expiries: Vec::new(),
        })
    }
    pub fn process_rdb(&mut self) -> Result<(), RdbError> {
        self.check_magic_bytes()?;
        self.get_rdb_version()?;

        while *self.current_byte != 0xFF {
            if *self.current_byte == 0xFA {
                self.advance(1);
                self.get_auxiliary_data()?;
            } else if *self.current_byte == 0xFE {
                self.advance(1);
                self.get_db_info()?;
            }
        }
        assert!(self.rdb_version != 0);
        Ok(())
    }

    fn get_db_info(&mut self) -> Result<(), RdbError> {
        let db_number = enum_to_length(self.get_length()?);
        if *self.current_byte == 0xFB {
            self.advance(1);
            // can ignore table sizes right now. these are used to preallocate space to avoid reallocating and rehashing
            let hash_table_size = enum_to_length(self.get_length()?);
            let expiry_hash_table_size = enum_to_length(self.get_length()?);
            for _ in 0..hash_table_size {
                self.get_kv_pair(db_number)?;
            }

            Ok(())
        } else {
            Err(RdbError::MissingResizeField)?
        }
    }

    fn get_kv_pair(&mut self, db_index: usize) -> Result<(), RdbError> {
        let mut expiry_in_millis = None;
        if *self.current_byte == 0xFD {
            self.advance(1);
            expiry_in_millis.replace(
                (u32::from_le_bytes(convert_slice_to_fixed_array(
                    &self.bytes[self.pos..self.pos + 4],
                )?) * 1000) as usize,
            );
            self.advance(4);
        } else if *self.current_byte == 0xFC {
            self.advance(1);
            expiry_in_millis.replace(u64::from_le_bytes(convert_slice_to_fixed_array(
                &self.bytes[self.pos..self.pos + 8],
            )?) as usize);
            self.advance(8);
        }

        let value_type = self.current_byte;
        // string value type
        if *value_type == 0 {
            self.advance(1);
            let key_length = self.get_length()?;
            let key = self.get_string_from_enum(key_length)?;
            let value_length = self.get_length()?;
            let value = self.get_string_from_enum(value_length)?;
            if let Some(expiry) = expiry_in_millis {
                if (expiry as i64) > Utc::now().timestamp_millis() {
                    self.expiries.push(ExpiryKeys {
                        key: key.clone(),
                        deadline: expiry,
                    });
                } else {
                    return Ok(());
                }
            }
            let entry = self.storage_map.entry(db_index).or_default();
            let storage = Storage::new(crate::StorageType::String(value));
            entry.insert(key, storage);

            Ok(())
        } else {
            panic!("limited value types supported")
        }
    }

    fn get_auxiliary_data(&mut self) -> Result<(), RdbError> {
        let key_length = self.get_length()?;
        let key = self.get_string_from_enum(key_length)?;
        let value_length = self.get_length()?;
        let value = self.get_string_from_enum(value_length)?;
        self.auxiliary_data.insert(key, value);
        Ok(())
    }
    fn get_rdb_version(&mut self) -> Result<(), RdbError> {
        let ver: u8 = String::from_utf8(self.bytes[self.pos..self.pos + 4].to_vec())
            .unwrap()
            .parse()
            .map_err(|e| RdbError::InvalidRdbVersion)?;
        self.rdb_version = ver;
        self.advance(4);
        Ok(())
    }

    fn get_length(&mut self) -> Result<RedisString, RdbError> {
        let two_msb = *self.current_byte & 192;
        if two_msb == 0 {
            let length = (*self.current_byte & 63) as usize;
            println!("{}", length);
            self.advance(1);
            Ok(RedisString::LengthPrefix(length))
        } else if two_msb == 1 {
            let upper_length: usize = ((*self.current_byte & 63) as usize) << 8;
            self.advance(1);
            let lower_length = *self.current_byte as usize;
            let length = upper_length + lower_length;
            self.advance(1);
            Ok(RedisString::LengthPrefix(length))
        } else if two_msb == 2 {
            self.advance(1);
            let length = u32::from_be_bytes(convert_slice_to_fixed_array(
                &self.bytes[self.pos..self.pos + 4],
            )?) as usize;
            self.advance(4);
            Ok(RedisString::LengthPrefix(length))
        } else {
            let encoding_type = (*self.current_byte & 63) as usize;
            self.advance(1);
            if encoding_type == 0 {
                let u8 = u8::from_le_bytes(convert_slice_to_fixed_array(
                    &self.bytes[self.pos..self.pos + 1],
                )?) as usize;
                self.advance(1);
                Ok(RedisString::Integer(u8))
            } else if encoding_type == 1 {
                let u16 = u16::from_le_bytes(convert_slice_to_fixed_array(
                    &self.bytes[self.pos..self.pos + 2],
                )?) as usize;
                self.advance(2);
                Ok(RedisString::Integer(u16))
            } else if encoding_type == 2 {
                let u32 = u32::from_le_bytes(convert_slice_to_fixed_array(
                    &self.bytes[self.pos..self.pos + 4],
                )?) as usize;
                self.advance(4);
                Ok(RedisString::Integer(u32))
            } else {
                panic!("unsupported encoding type")
            }
        }
    }

    fn check_magic_bytes(&mut self) -> Result<(), RdbError> {
        assert!(self.pos == 0);
        if &self.bytes[0..5] == b"REDIS" {
            self.advance(5);
            return Ok(());
        }
        Err(RdbError::MissingMagicBytes)?
    }
    fn advance(&mut self, offset: usize) {
        self.pos += offset as usize;
        self.current_byte = &self.bytes[self.pos]
    }
    fn get_string_from_enum(&mut self, val: RedisString) -> Result<String, RdbError> {
        match val {
            RedisString::LengthPrefix(n) => {
                let str = String::from_utf8(self.bytes[self.pos..self.pos + n].to_vec())
                    .map_err(|e| RdbError::InvalidLengthEncoding);
                self.advance(n);
                str
            }
            RedisString::Integer(n) => Ok(n.to_string()),
        }
    }
}

fn convert_slice_to_fixed_array<const N: usize>(slice: &[u8]) -> Result<[u8; N], RdbError> {
    slice
        .try_into()
        .map_err(|e| RdbError::InvalidLengthEncoding)
}

fn enum_to_length(val: RedisString) -> usize {
    if let RedisString::LengthPrefix(n) = val {
        return n;
    }
    panic!("expected length prefix")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_rdb_with_auxiliary_data() {
        let rdb: &[u8] = b"REDIS0011\
                    \xFA\x09redis-ver\x057.2.0\
                    \xFA\x0Aredis-bits\xC0\x40\
                    \xFF\
                    \x00\x00\x00\x00\x00\x00\x00\x00";
        // redis-ver is a string; redis-bits is the 8-bit integer 64.
        let mut parser = RdbParser::new(rdb).expect("RDB parser should initialize");

        parser.process_rdb().expect("RDB file should parse");

        assert_eq!(parser.rdb_version, 11);
        assert_eq!(parser.auxiliary_data.len(), 2);
        assert_eq!(
            parser.auxiliary_data.get("redis-ver").map(String::as_str),
            Some("7.2.0")
        );
        assert_eq!(
            parser.auxiliary_data.get("redis-bits").map(String::as_str),
            Some("64")
        );
        assert!(parser.storage_map.is_empty());
        assert!(parser.expiries.is_empty());
    }

    #[test]
    fn test_parse_rdb_with_one_database_and_one_key_value_pair() {
        let rdb: &[u8; 32] = b"REDIS0011\
                    \xFE\x00\
                    \xFB\x01\x00\
                    \x00\x03foo\x03bar\
                    \xFF\
                    \x00\x00\x00\x00\x00\x00\x00\x00";
        // Database 0, one string entry (foo -> bar), no expiries, checksum disabled.
        let mut parser = RdbParser::new(rdb).expect("RDB parser should initialize");

        parser.process_rdb().expect("RDB file should parse");

        assert_eq!(parser.rdb_version, 11);
        assert_eq!(parser.storage_map.len(), 1);
        let database = parser.storage_map.get(&0).expect("Database 0 should exist");
        assert_eq!(database.len(), 1);
        assert_eq!(
            database.get("foo").expect("foo should exist").content,
            crate::StorageType::String("bar".to_string())
        );
        assert!(parser.expiries.is_empty());
    }

    #[test]
    fn test_parse_rdb_with_one_database_and_three_key_value_pairs() {
        let rdb: &[u8] = b"REDIS0011\
                    \xFE\x00\
                    \xFB\x03\x00\
                    \x00\x03foo\x03bar\
                    \x00\x05hello\x05world\
                    \x00\x04name\x05redis\
                    \xFF\
                    \x00\x00\x00\x00\x00\x00\x00\x00";
        // Database 0, three string entries, no expiries, checksum disabled.
        let mut parser = RdbParser::new(rdb).expect("RDB parser should initialize");

        parser.process_rdb().expect("RDB file should parse");

        assert_eq!(parser.rdb_version, 11);
        assert_eq!(parser.storage_map.len(), 1);
        let database = parser.storage_map.get(&0).expect("Database 0 should exist");
        assert_eq!(database.len(), 3);
        for (key, value) in [("foo", "bar"), ("hello", "world"), ("name", "redis")] {
            assert_eq!(
                database.get(key).expect("Key should exist").content,
                crate::StorageType::String(value.to_string())
            );
        }
        assert!(parser.expiries.is_empty());
    }

    #[test]
    fn test_parse_rdb_with_valid_expiry() {
        let deadline = (Utc::now().timestamp_millis() + 3_600_000) as u64;
        let mut rdb = b"REDIS0011\xFE\x00\xFB\x02\x01\xFC".to_vec();
        rdb.extend_from_slice(&deadline.to_le_bytes());
        rdb.extend_from_slice(
            b"\x00\x03foo\x03bar\
              \x00\x05hello\x05world\
              \xFF\x00\x00\x00\x00\x00\x00\x00\x00",
        );
        // foo expires in one hour; hello has no expiry.
        let mut parser = RdbParser::new(&rdb).expect("RDB parser should initialize");

        parser.process_rdb().expect("RDB file should parse");

        let database = parser.storage_map.get(&0).expect("Database 0 should exist");
        assert_eq!(database.len(), 2);
        assert_eq!(
            database.get("foo").expect("foo should exist").content,
            crate::StorageType::String("bar".to_string())
        );
        assert_eq!(
            database.get("hello").expect("hello should exist").content,
            crate::StorageType::String("world".to_string())
        );
        assert_eq!(parser.expiries.len(), 1);
        assert_eq!(parser.expiries[0].key, "foo");
        assert_eq!(parser.expiries[0].deadline, deadline as usize);
    }

    #[test]
    fn test_parse_rdb_with_lapsed_expiry() {
        let deadline = (Utc::now().timestamp_millis() - 3_600_000) as u64;
        let mut rdb = b"REDIS0011\xFE\x00\xFB\x02\x01\xFC".to_vec();
        rdb.extend_from_slice(&deadline.to_le_bytes());
        rdb.extend_from_slice(
            b"\x00\x03foo\x03bar\
              \x00\x05hello\x05world\
              \xFF\x00\x00\x00\x00\x00\x00\x00\x00",
        );
        // foo expired one hour ago; hello has no expiry.
        let mut parser = RdbParser::new(&rdb).expect("RDB parser should initialize");

        parser.process_rdb().expect("RDB file should parse");

        let database = parser.storage_map.get(&0).expect("Database 0 should exist");
        assert!(
            !database.contains_key("foo"),
            "Expired foo should be skipped"
        );
        assert_eq!(database.len(), 1);
        assert_eq!(
            database.get("hello").expect("hello should exist").content,
            crate::StorageType::String("world".to_string())
        );
        assert!(parser.expiries.is_empty());
    }
}
