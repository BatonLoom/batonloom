use anyhow::{Context, Result};
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

/// Fixed buffer size for streaming file SHA-256 hashing (128 KiB).
pub const STREAM_HASH_BUFFER_BYTES: usize = 128 * 1024;

#[derive(Debug)]
pub enum StreamHashError {
    Io(std::io::Error),
    Cancelled,
}

impl std::fmt::Display for StreamHashError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "{e}"),
            Self::Cancelled => write!(f, "hashing cancelled"),
        }
    }
}

/// Fill a fixed buffer with cryptographically secure OS random bytes.
pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut buf = [0u8; N];
    fill_random_bytes(&mut buf)?;
    Ok(buf)
}

#[cfg(windows)]
fn fill_random_bytes(buf: &mut [u8]) -> Result<()> {
    use windows_sys::Win32::Security::Cryptography::{
        BCRYPT_USE_SYSTEM_PREFERRED_RNG, BCryptGenRandom,
    };

    if buf.is_empty() {
        return Ok(());
    }
    let len = u32::try_from(buf.len()).context("random buffer exceeds u32::MAX")?;
    // SAFETY: `buf` is valid for writes of `len` bytes and `BCRYPT_USE_SYSTEM_PREFERRED_RNG`
    // accepts a null algorithm handle.
    let status = unsafe {
        BCryptGenRandom(
            std::ptr::null_mut(),
            buf.as_mut_ptr(),
            len,
            BCRYPT_USE_SYSTEM_PREFERRED_RNG,
        )
    };
    if status != 0 {
        anyhow::bail!("BCryptGenRandom failed with NTSTATUS 0x{status:08x}");
    }
    Ok(())
}

#[cfg(unix)]
fn fill_random_bytes(buf: &mut [u8]) -> Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    let mut file = File::open("/dev/urandom").context("failed to open /dev/urandom")?;
    file.read_exact(buf)
        .context("failed to read OS randomness from /dev/urandom")?;
    Ok(())
}

#[cfg(not(any(windows, unix)))]
fn fill_random_bytes(_buf: &mut [u8]) -> Result<()> {
    anyhow::bail!("unsupported platform for OS CSPRNG");
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn hex_decode(input: &str) -> Option<Vec<u8>> {
    if !input.len().is_multiple_of(2) {
        return None;
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = nibble(pair[0])?;
        let lo = nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Constant-time equality comparison for fixed-format secret verifiers.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

/// Streaming pure-Rust FIPS 180-4 SHA-256 implementation with constant 64-byte block memory.
pub struct PureSha256 {
    h: [u32; 8],
    block: [u8; 64],
    block_len: usize,
    total_bytes: u64,
}

impl Default for PureSha256 {
    fn default() -> Self {
        Self::new()
    }
}

impl PureSha256 {
    pub fn new() -> Self {
        Self {
            h: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            block: [0u8; 64],
            block_len: 0,
            total_bytes: 0,
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.total_bytes = self.total_bytes.wrapping_add(data.len() as u64);
        if self.block_len > 0 {
            let need = 64 - self.block_len;
            if data.len() < need {
                self.block[self.block_len..self.block_len + data.len()].copy_from_slice(data);
                self.block_len += data.len();
                return;
            }
            self.block[self.block_len..64].copy_from_slice(&data[..need]);
            let full = self.block;
            self.compress(&full);
            self.block_len = 0;
            data = &data[need..];
        }
        while data.len() >= 64 {
            let chunk: [u8; 64] = data[..64].try_into().expect("64 bytes");
            self.compress(&chunk);
            data = &data[64..];
        }
        if !data.is_empty() {
            self.block[..data.len()].copy_from_slice(data);
            self.block_len = data.len();
        }
    }

    pub fn finalize(mut self) -> [u8; 32] {
        let bit_len = self.total_bytes.wrapping_mul(8);
        self.block[self.block_len] = 0x80;
        self.block_len += 1;
        if self.block_len > 56 {
            self.block[self.block_len..64].fill(0);
            let full = self.block;
            self.compress(&full);
            self.block_len = 0;
        }
        self.block[self.block_len..56].fill(0);
        self.block[56..64].copy_from_slice(&bit_len.to_be_bytes());
        let final_block = self.block;
        self.compress(&final_block);

        let mut out = [0u8; 32];
        for (i, word) in self.h.iter().enumerate() {
            out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn compress(&mut self, chunk: &[u8; 64]) {
        const K: [u32; 64] = [
            0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
            0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
            0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
            0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
            0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
            0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
            0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
            0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
            0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
            0xc67178f2,
        ];

        let mut w = [0u32; 64];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = self.h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        self.h[0] = self.h[0].wrapping_add(a);
        self.h[1] = self.h[1].wrapping_add(b);
        self.h[2] = self.h[2].wrapping_add(c);
        self.h[3] = self.h[3].wrapping_add(d);
        self.h[4] = self.h[4].wrapping_add(e);
        self.h[5] = self.h[5].wrapping_add(f);
        self.h[6] = self.h[6].wrapping_add(g);
        self.h[7] = self.h[7].wrapping_add(hh);
    }
}

#[cfg(windows)]
mod win_cng {
    use std::sync::OnceLock;
    use windows_sys::Win32::Security::Cryptography::{
        BCRYPT_ALG_HANDLE, BCRYPT_HASH_HANDLE, BCRYPT_OBJECT_LENGTH, BCRYPT_SHA256_ALGORITHM,
        BCryptCreateHash, BCryptDestroyHash, BCryptFinishHash, BCryptGetProperty, BCryptHashData,
        BCryptOpenAlgorithmProvider,
    };

    struct Sha256Alg {
        handle: BCRYPT_ALG_HANDLE,
        obj_len: u32,
    }

    // SAFETY: CNG algorithm provider handles are safe to share across threads for
    // `BCryptCreateHash` calls once opened without mutable flags.
    unsafe impl Send for Sha256Alg {}
    unsafe impl Sync for Sha256Alg {}

    fn sha256_alg() -> Option<&'static Sha256Alg> {
        static ALG: OnceLock<Option<Sha256Alg>> = OnceLock::new();
        ALG.get_or_init(|| {
            let mut handle: BCRYPT_ALG_HANDLE = std::ptr::null_mut();
            // SAFETY: `BCRYPT_SHA256_ALGORITHM` is a valid null-terminated wide string constant.
            let st = unsafe {
                BCryptOpenAlgorithmProvider(
                    &mut handle,
                    BCRYPT_SHA256_ALGORITHM,
                    std::ptr::null(),
                    0,
                )
            };
            if st != 0 || handle.is_null() {
                return None;
            }
            let mut obj_len: u32 = 0;
            let mut result_len: u32 = 0;
            // SAFETY: `obj_len` holds 4 writable bytes matching `u32` for `BCRYPT_OBJECT_LENGTH`.
            let st2 = unsafe {
                BCryptGetProperty(
                    handle,
                    BCRYPT_OBJECT_LENGTH,
                    (&raw mut obj_len).cast(),
                    std::mem::size_of::<u32>() as u32,
                    &mut result_len,
                    0,
                )
            };
            if st2 != 0 || obj_len == 0 {
                return None;
            }
            Some(Sha256Alg { handle, obj_len })
        })
        .as_ref()
    }

    pub struct CngSha256 {
        handle: BCRYPT_HASH_HANDLE,
        _obj_buf: Vec<u8>,
    }

    impl CngSha256 {
        pub fn try_new() -> Option<Self> {
            let alg = sha256_alg()?;
            let mut obj_buf = vec![0u8; alg.obj_len as usize];
            let mut handle: BCRYPT_HASH_HANDLE = std::ptr::null_mut();
            // SAFETY: `obj_buf` lives inside `Self` and outlives `handle`, destroyed in `Drop`.
            let st = unsafe {
                BCryptCreateHash(
                    alg.handle,
                    &mut handle,
                    obj_buf.as_mut_ptr(),
                    alg.obj_len,
                    std::ptr::null(),
                    0,
                    0,
                )
            };
            if st != 0 || handle.is_null() {
                return None;
            }
            Some(Self {
                handle,
                _obj_buf: obj_buf,
            })
        }

        pub fn update(&mut self, mut data: &[u8]) -> bool {
            while !data.is_empty() {
                let n = data.len().min(u32::MAX as usize);
                // SAFETY: `data[..n]` is valid for reads of `n` bytes.
                let st = unsafe { BCryptHashData(self.handle, data.as_ptr(), n as u32, 0) };
                if st != 0 {
                    return false;
                }
                data = &data[n..];
            }
            true
        }

        pub fn finalize(self) -> Option<[u8; 32]> {
            let mut out = [0u8; 32];
            // SAFETY: `out` is a writable 32-byte buffer matching SHA-256 digest length.
            let st = unsafe { BCryptFinishHash(self.handle, out.as_mut_ptr(), 32, 0) };
            if st != 0 { None } else { Some(out) }
        }
    }

    impl Drop for CngSha256 {
        fn drop(&mut self) {
            if !self.handle.is_null() {
                // SAFETY: `self.handle` was created by `BCryptCreateHash` and is destroyed once.
                unsafe {
                    let _ = BCryptDestroyHash(self.handle);
                }
            }
        }
    }
}

/// Platform-accelerated streaming SHA-256 hasher (Windows CNG `bcrypt.dll` on Windows,
/// constant-memory pure-Rust FIPS 180-4 elsewhere or as fallback).
pub enum Sha256 {
    #[cfg(windows)]
    Cng(win_cng::CngSha256),
    Pure(PureSha256),
}

impl Default for Sha256 {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha256 {
    pub fn new() -> Self {
        #[cfg(windows)]
        if let Some(cng) = win_cng::CngSha256::try_new() {
            return Self::Cng(cng);
        }
        Self::Pure(PureSha256::new())
    }

    pub fn update(&mut self, data: &[u8]) {
        match self {
            #[cfg(windows)]
            Self::Cng(cng) => {
                if !cng.update(data) {
                    // CNG failure is unexpected; do not silently produce a wrong digest.
                    panic!("BCryptHashData failed during SHA-256 streaming");
                }
            }
            Self::Pure(pure) => pure.update(data),
        }
    }

    pub fn finalize(self) -> [u8; 32] {
        match self {
            #[cfg(windows)]
            Self::Cng(cng) => cng
                .finalize()
                .expect("BCryptFinishHash failed during SHA-256 streaming"),
            Self::Pure(pure) => pure.finalize(),
        }
    }
}

pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize()
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex_encode(&sha256(data))
}

/// Streams a file from disk through SHA-256 using a fixed 128 KiB buffer.
/// Checks `cancel` before opening and before every chunk so stop/cancel aborts promptly.
pub fn sha256_file_hex_cancellable(
    path: &Path,
    cancel: Option<&AtomicBool>,
    on_chunk: Option<&dyn Fn(usize)>,
) -> std::result::Result<String, StreamHashError> {
    if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
        return Err(StreamHashError::Cancelled);
    }
    let mut file = File::open(path).map_err(StreamHashError::Io)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; STREAM_HASH_BUFFER_BYTES];
    loop {
        if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
            return Err(StreamHashError::Cancelled);
        }
        let n = match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(StreamHashError::Io(e)),
        };
        hasher.update(&buf[..n]);
        if let Some(cb) = on_chunk {
            cb(n);
        }
    }
    if cancel.is_some_and(|c| c.load(Ordering::SeqCst)) {
        return Err(StreamHashError::Cancelled);
    }
    Ok(hex_encode(&hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_fips_vectors_and_block_boundaries() {
        let cases: &[(&[u8], &str)] = &[
            (
                b"",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                b"abc",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
        ];
        for &(input, expected) in cases {
            let mut pure = PureSha256::new();
            pure.update(input);
            assert_eq!(hex_encode(&pure.finalize()), expected);
            assert_eq!(sha256_hex(input), expected);
        }

        // Cross-check PureSha256 vs platform Sha256 across 55/56/63/64/65/128KiB boundaries
        // with odd chunk splits.
        for len in [
            55usize,
            56,
            63,
            64,
            65,
            127,
            128,
            129,
            STREAM_HASH_BUFFER_BYTES - 1,
            STREAM_HASH_BUFFER_BYTES,
            STREAM_HASH_BUFFER_BYTES + 1,
        ] {
            let data: Vec<u8> = (0..len).map(|i| (i.wrapping_mul(37) % 251) as u8).collect();
            let mut pure = PureSha256::new();
            let mut plat = Sha256::new();
            for chunk in data.chunks(17) {
                pure.update(chunk);
                plat.update(chunk);
            }
            assert_eq!(
                hex_encode(&pure.finalize()),
                hex_encode(&plat.finalize()),
                "mismatch at len={len}"
            );
        }
    }
}
