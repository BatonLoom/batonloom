use crate::coordination::MAX_WIRE_FRAME_BYTES;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;
use std::io::{self, Read, Write};

#[derive(Debug)]
pub enum FrameError {
    Io(io::Error),
    TooLarge { max_bytes: usize },
    InvalidUtf8,
    InvalidJson(String),
    DuplicateKey(String),
    UnexpectedTrailingData,
    TimedOut,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::TooLarge { max_bytes } => {
                write!(f, "frame exceeds maximum length of {max_bytes} bytes")
            }
            Self::InvalidUtf8 => write!(f, "frame is not valid UTF-8"),
            Self::InvalidJson(msg) => write!(f, "invalid JSON: {msg}"),
            Self::DuplicateKey(key) => write!(f, "duplicate JSON object key: {key}"),
            Self::UnexpectedTrailingData => write!(f, "unexpected trailing data after JSON value"),
            Self::TimedOut => write!(f, "frame read timed out"),
        }
    }
}

impl std::error::Error for FrameError {}

impl From<io::Error> for FrameError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

/// Incremental newline-delimited frame reader that enforces `max_bytes` BEFORE LF arrives.
pub struct FrameReader<R: Read> {
    inner: R,
    buf: Vec<u8>,
    pos: usize,
    max_bytes: usize,
    read_chunk: Vec<u8>,
}

fn read_retrying_interrupt<R: Read>(inner: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    // POSIX signals can interrupt a blocking read with EINTR. Like `read_exact`, treat it
    // as a transient condition and retry instead of surfacing a spurious fatal IPC error.
    loop {
        match inner.read(buf) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}

impl<R: Read> FrameReader<R> {
    pub fn new(inner: R) -> Self {
        Self::with_max_bytes(inner, MAX_WIRE_FRAME_BYTES)
    }

    pub fn with_max_bytes(inner: R, max_bytes: usize) -> Self {
        Self {
            inner,
            buf: Vec::new(),
            pos: 0,
            max_bytes,
            read_chunk: vec![0u8; 8192],
        }
    }

    pub fn into_inner(self) -> R {
        self.inner
    }

    /// Reads the next raw line (without trailing `\n` or `\r\n`).
    /// Returns `Ok(None)` on clean EOF with no buffered trailing bytes.
    pub fn read_frame_bytes(&mut self) -> Result<Option<Vec<u8>>, FrameError> {
        loop {
            if let Some(rel_nl) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
                if rel_nl > self.max_bytes {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TooLarge {
                        max_bytes: self.max_bytes,
                    });
                }
                let line_end = self.pos + rel_nl;
                let mut slice = &self.buf[self.pos..line_end];
                if slice.last() == Some(&b'\r') {
                    slice = &slice[..slice.len() - 1];
                }
                if slice.len() > self.max_bytes {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TooLarge {
                        max_bytes: self.max_bytes,
                    });
                }
                let frame = slice.to_vec();
                self.pos = line_end + 1;
                if self.pos == self.buf.len() {
                    self.buf.clear();
                    self.pos = 0;
                } else if self.pos >= 65536 {
                    self.buf.drain(..self.pos);
                    self.pos = 0;
                }
                return Ok(Some(frame));
            }

            let pending = self.buf.len() - self.pos;
            if pending > self.max_bytes {
                self.buf.clear();
                self.pos = 0;
                return Err(FrameError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }

            let n = read_retrying_interrupt(&mut self.inner, &mut self.read_chunk)?;
            if n == 0 {
                if pending == 0 {
                    return Ok(None);
                }
                return Err(FrameError::InvalidJson(
                    "unexpected EOF before newline delimiter".to_owned(),
                ));
            }

            // Check for an early LF inside the newly read chunk before rejecting on cap.
            if let Some(nl_in_chunk) = self.read_chunk[..n].iter().position(|&b| b == b'\n') {
                if pending + nl_in_chunk > self.max_bytes {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TooLarge {
                        max_bytes: self.max_bytes,
                    });
                }
            } else if pending + n > self.max_bytes {
                self.buf.clear();
                self.pos = 0;
                return Err(FrameError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }

            self.buf.extend_from_slice(&self.read_chunk[..n]);
        }
    }

    pub fn read_json(&mut self) -> Result<Option<Value>, FrameError> {
        match self.read_frame_bytes()? {
            None => Ok(None),
            Some(bytes) => parse_strict_json(&bytes).map(Some),
        }
    }
}

impl FrameReader<crate::ipc::transport::LocalReader> {
    /// Read a frame distinguishing a healthy idle connection (`idle_timeout`)
    /// from a stalled incomplete frame (`incomplete_timeout`).
    pub fn read_json_with_deadlines(
        &mut self,
        idle_timeout: Option<std::time::Duration>,
        incomplete_timeout: std::time::Duration,
    ) -> Result<Option<Value>, FrameError> {
        let mut incomplete_deadline: Option<std::time::Instant> = None;
        loop {
            if let Some(rel_nl) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
                if rel_nl > self.max_bytes {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TooLarge {
                        max_bytes: self.max_bytes,
                    });
                }
                let line_end = self.pos + rel_nl;
                let mut slice = &self.buf[self.pos..line_end];
                if slice.last() == Some(&b'\r') {
                    slice = &slice[..slice.len() - 1];
                }
                if slice.len() > self.max_bytes {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TooLarge {
                        max_bytes: self.max_bytes,
                    });
                }
                let frame = slice.to_vec();
                self.pos = line_end + 1;
                if self.pos == self.buf.len() {
                    self.buf.clear();
                    self.pos = 0;
                } else if self.pos >= 65536 {
                    self.buf.drain(..self.pos);
                    self.pos = 0;
                }
                return parse_strict_json(&frame).map(Some);
            }

            let pending = self.buf.len() - self.pos;
            if pending > self.max_bytes {
                self.buf.clear();
                self.pos = 0;
                return Err(FrameError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }

            let timeout = if pending == 0 {
                idle_timeout
            } else {
                let dl = *incomplete_deadline
                    .get_or_insert_with(|| std::time::Instant::now() + incomplete_timeout);
                let rem = dl.saturating_duration_since(std::time::Instant::now());
                if rem.is_zero() {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TimedOut);
                }
                Some(rem)
            };
            let _ = self.inner.set_read_timeout(timeout);

            let n = match read_retrying_interrupt(&mut self.inner, &mut self.read_chunk) {
                Ok(n) => n,
                Err(e)
                    if e.kind() == io::ErrorKind::TimedOut
                        || e.kind() == io::ErrorKind::WouldBlock =>
                {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TimedOut);
                }
                Err(e) => return Err(FrameError::Io(e)),
            };
            if n == 0 {
                if pending == 0 {
                    return Ok(None);
                }
                return Err(FrameError::InvalidJson(
                    "unexpected EOF before newline delimiter".to_owned(),
                ));
            }

            if let Some(nl_in_chunk) = self.read_chunk[..n].iter().position(|&b| b == b'\n') {
                if pending + nl_in_chunk > self.max_bytes {
                    self.buf.clear();
                    self.pos = 0;
                    return Err(FrameError::TooLarge {
                        max_bytes: self.max_bytes,
                    });
                }
            } else if pending + n > self.max_bytes {
                self.buf.clear();
                self.pos = 0;
                return Err(FrameError::TooLarge {
                    max_bytes: self.max_bytes,
                });
            }

            self.buf.extend_from_slice(&self.read_chunk[..n]);
        }
    }
}

impl<R: Read> FrameReader<R> {
    #[allow(dead_code)]
    fn _read_json_unused(&mut self) -> Result<Option<Value>, FrameError> {
        match self.read_frame_bytes()? {
            None => Ok(None),
            Some(bytes) => parse_strict_json(&bytes).map(Some),
        }
    }
}

/// Validates UTF-8, rejects duplicate JSON object keys at any nesting depth,
/// and rejects trailing non-whitespace bytes.
pub fn parse_strict_json(bytes: &[u8]) -> Result<Value, FrameError> {
    let text = std::str::from_utf8(bytes).map_err(|_| FrameError::InvalidUtf8)?;
    let mut de = serde_json::Deserializer::from_str(text);
    let value = StrictValue::deserialize(&mut de).map_err(|e| {
        let msg = e.to_string();
        if let Some(rest) = msg.strip_prefix("DUP_KEY:") {
            let key = rest.split(" at line ").next().unwrap_or(rest).to_owned();
            FrameError::DuplicateKey(key)
        } else {
            FrameError::InvalidJson(msg)
        }
    })?;
    de.end().map_err(|_| FrameError::UnexpectedTrailingData)?;
    Ok(value.0)
}

use serde::Deserialize;

struct StrictValue(Value);

impl<'de> Deserialize<'de> for StrictValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct StrictVisitor;

        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = StrictValue;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("any valid JSON value without duplicate object keys")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Bool(v)))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Number(Number::from(v))))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Number(Number::from(v))))
            }

            fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Number::from_f64(v)
                    .map(|n| StrictValue(Value::Number(n)))
                    .ok_or_else(|| de::Error::custom("non-finite JSON number"))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::String(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::String(v)))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Null))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictValue(Value::Null))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut vec = Vec::new();
                while let Some(elem) = seq.next_element::<StrictValue>()? {
                    vec.push(elem.0);
                }
                Ok(StrictValue(Value::Array(vec)))
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut out = Map::new();
                while let Some((k, v)) = map.next_entry::<String, StrictValue>()? {
                    if out.contains_key(&k) {
                        return Err(de::Error::custom(format!("DUP_KEY:{k}")));
                    }
                    out.insert(k, v.0);
                }
                Ok(StrictValue(Value::Object(out)))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}

pub fn write_frame<W: Write>(w: &mut W, value: &Value) -> io::Result<()> {
    let mut bytes = serde_json::to_vec(value)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    if bytes.len() > MAX_WIRE_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("outgoing frame exceeds {MAX_WIRE_FRAME_BYTES} bytes"),
        ));
    }
    bytes.push(b'\n');
    w.write_all(&bytes)?;
    w.flush()
}
