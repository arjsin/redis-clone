use std::fmt::{self, Write};

use bytes::Bytes;
use tokio_util::{
    bytes::{Buf, BytesMut},
    codec::{Decoder, Encoder},
};

#[derive(Debug)]
pub enum ProtocolError {
    Io(std::io::Error),
    UnknownTypeByte(u8),
    InvalidInteger,
    InvalidUtf8,
    InvalidLength(i64),
    Encode(fmt::Error),
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "Protocol error: I/O error: {err}"),
            Self::UnknownTypeByte(byte) => {
                write!(f, "Protocol error: unknown type byte 0x{byte:02x}")
            }
            Self::InvalidInteger => f.write_str("Protocol error: invalid integer"),
            Self::InvalidUtf8 => f.write_str("Protocol error: invalid UTF-8"),
            Self::InvalidLength(len) => write!(f, "Protocol error: invalid length {len}"),
            Self::Encode(_) => f.write_str("Protocol error: failed to encode response"),
        }
    }
}

impl std::error::Error for ProtocolError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Encode(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for ProtocolError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<fmt::Error> for ProtocolError {
    fn from(err: fmt::Error) -> Self {
        Self::Encode(err)
    }
}

impl From<ProtocolError> for Resp {
    fn from(err: ProtocolError) -> Self {
        Resp::SimpleError(format!("ERR {err}"))
    }
}

#[derive(Debug)]
pub enum Resp {
    SimpleString(String),
    SimpleError(String),
    BulkString(Bytes),
    Integer(i64),
    Null,
    Array(Vec<Resp>),
    NullArray,
}

pub struct RespCodec;

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn from_slice(slice: &'a [u8]) -> Cursor<'a> {
        Cursor { buf: slice, pos: 0 }
    }

    fn cur(&self) -> &'a [u8] {
        &self.buf[self.pos..]
    }

    fn split_to(&mut self, at: usize) -> Option<&[u8]> {
        let buf = self.cur();
        if buf.len() < at {
            return None;
        }
        let split = &buf[0..at];
        self.pos += at;
        Some(split)
    }

    fn find_crlf(&self) -> Option<usize> {
        self.cur().windows(2).position(|w| w == b"\r\n")
    }

    fn take_line(&mut self) -> Option<&'a [u8]> {
        let len = self.find_crlf()?;
        let buf = self.cur();
        if buf.len() < len + 2 {
            return None;
        }
        let line = &buf[0..len];
        self.pos += len + 2;
        Some(line)
    }

    fn take_line_string(&mut self) -> Result<Option<String>, ProtocolError> {
        let Some(line) = self.take_line() else {
            return Ok(None);
        };

        String::from_utf8(line.to_vec())
            .map(Some)
            .map_err(|_| ProtocolError::InvalidUtf8)
    }

    fn take_line_i64(&mut self) -> Result<Option<i64>, ProtocolError> {
        let Some(line) = self.take_line() else {
            return Ok(None);
        };

        str::from_utf8(line)
            .map_err(|_| ProtocolError::InvalidUtf8)?
            .parse::<i64>()
            .map(Some)
            .map_err(|_| ProtocolError::InvalidInteger)
    }

    fn take_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        let buf = self.cur();
        if buf.len() < len + 2 {
            return None;
        }
        let bytes = &buf[0..len];
        self.pos += len + 2;
        Some(bytes)
    }
}

fn decode_cursor(cursor: &mut Cursor) -> Result<Option<Resp>, ProtocolError> {
    let Some(first_byte) = cursor.split_to(1) else {
        return Ok(None);
    };
    match first_byte[0] {
        // Simple string
        b'+' => {
            let Some(string) = cursor.take_line_string()? else {
                return Ok(None);
            };
            Ok(Some(Resp::SimpleString(string)))
        }
        // Simple error
        b'-' => {
            let Some(error) = cursor.take_line_string()? else {
                return Ok(None);
            };
            Ok(Some(Resp::SimpleError(error)))
        }
        // Integer
        b':' => {
            let Some(number) = cursor.take_line_i64()? else {
                return Ok(None);
            };
            Ok(Some(Resp::Integer(number)))
        }
        // Bulk string
        b'$' => {
            let Some(len) = cursor.take_line_i64()? else {
                return Ok(None);
            };
            match len {
                -1 => Ok(Some(Resp::Null)),
                n if n >= 0 => {
                    let len = usize::try_from(n).map_err(|_| ProtocolError::InvalidLength(n))?;
                    let Some(data) = cursor.take_bytes(len) else {
                        return Ok(None);
                    };
                    let data = Bytes::copy_from_slice(data);
                    Ok(Some(Resp::BulkString(data)))
                }
                n => Err(ProtocolError::InvalidLength(n)),
            }
        }
        // Arrays
        b'*' => {
            let Some(len) = cursor.take_line_i64()? else {
                return Ok(None);
            };
            match len {
                -1 => Ok(Some(Resp::NullArray)),
                n if n >= 0 => {
                    let mut array = vec![];
                    for _ in 0..n {
                        let Some(element) = decode_cursor(cursor)? else {
                            return Ok(None);
                        };
                        array.push(element);
                    }
                    Ok(Some(Resp::Array(array)))
                }
                n => Err(ProtocolError::InvalidLength(n)),
            }
        }
        byte => Err(ProtocolError::UnknownTypeByte(byte)),
    }
}

impl Decoder for RespCodec {
    type Item = Resp;
    type Error = ProtocolError;
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        let mut cursor = Cursor::from_slice(src);
        let resp = decode_cursor(&mut cursor);
        if let Ok(Some(_)) = resp {
            src.advance(cursor.pos);
        }
        resp
    }
}

impl Encoder<Resp> for RespCodec {
    type Error = ProtocolError;
    fn encode(&mut self, item: Resp, dst: &mut BytesMut) -> Result<(), Self::Error> {
        match item {
            Resp::SimpleString(s) => {
                write!(dst, "+{}\r\n", s)?;
            }
            Resp::SimpleError(s) => {
                write!(dst, "-{}\r\n", s)?;
            }
            Resp::BulkString(s) => {
                write!(dst, "${}\r\n", s.len())?;
                dst.extend_from_slice(&s);
                dst.write_str("\r\n")?;
            }
            Resp::Integer(n) => {
                write!(dst, ":{}\r\n", n)?;
            }
            Resp::Array(a) => {
                write!(dst, "*{}\r\n", a.len())?;
                for i in a {
                    self.encode(i, dst)?;
                }
            }
            Resp::Null => {
                write!(dst, "$-1\r\n")?;
            }
            Resp::NullArray => {
                write!(dst, "*-1\r\n")?;
            }
        }
        Ok(())
    }
}
