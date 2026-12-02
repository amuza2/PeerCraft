//! BitTorrent Message Stream Encryption / Protocol Encryption (MSE / PE).
//!
//! Pure-Rust implementation of the 768-bit Diffie-Hellman key exchange,
//! SHA-1 key derivation, RC4 stream cipher (with 1024-byte keystream drop),
//! and the 5-step MSE/PE negotiation over any `AsyncRead + AsyncWrite + Unpin`
//! stream (including both TCP and BEP 29 uTP).

use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use bt_core::{sha1, EncryptionMode, InfoHash};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

/// BitTorrent BEP 3 protocol identifier prefix (`\x13BitTorrent protocol`, 20 bytes).
pub const BT_PROTOCOL_HEADER: &[u8; 20] = b"\x13BitTorrent protocol";

/// MSE crypto method bit for plaintext after handshake.
pub const CRYPTO_PLAINTEXT: u32 = 0x01;
/// MSE crypto method bit for RC4 stream encryption.
pub const CRYPTO_RC4: u32 = 0x02;

/// Diffie-Hellman public key / shared secret length in bytes (768 bits).
pub const DH_KEY_LEN: usize = 96;
/// Private exponent length in bytes (160 bits per MSE spec).
const DH_PRIV_LEN: usize = 20;
/// Maximum allowed padding length for PadA, PadB, PadC, and PadD.
pub const MAX_PAD_LEN: usize = 512;
/// Verification constant length (8 zero bytes).
const VC_LEN: usize = 8;
/// Number of initial RC4 keystream bytes discarded per MSE spec.
const RC4_DISCARD_BYTES: usize = 1024;
/// Maximum encrypted write chunk buffered at a time in [`MseStream`].
const MSE_WRITE_CHUNK_LEN: usize = 16 * 1024;

/// Standard 768-bit MSE Diffie-Hellman safe prime `P` in little-endian `u64` limbs.
const P_LIMBS: [u64; 12] = [
    0x0000_0000_0009_0563,
    0xf44c_42e9_a63a_3621,
    0xe485_b576_625e_7ec6,
    0x4fe1_356d_6d51_c245,
    0x302b_0a6d_f25f_1437,
    0xef95_19b3_cd3a_431b,
    0x514a_0879_8e34_04dd,
    0x020b_bea6_3b13_9b22,
    0x2902_4e08_8a67_cc74,
    0xc4c6_628b_80dc_1cd1,
    0xc90f_daa2_2168_c234,
    0xffff_ffff_ffff_ffff,
];

/// `-P^{-1} mod 2^64` for CIOS Montgomery reduction.
const N0_INV: u64 = 0x6d5d_6e69_9507_5bb5;

/// `R = 2^768 mod P` (Montgomery representation of `1`).
const R_MOD_P: [u64; 12] = [
    0xffff_ffff_fff6_fa9d,
    0x0bb3_bd16_59c5_c9de,
    0x1b7a_4a89_9da1_8139,
    0xb01e_ca92_92ae_3dba,
    0xcfd4_f592_0da0_ebc8,
    0x106a_e64c_32c5_bce4,
    0xaeb5_f786_71cb_fb22,
    0xfdf4_4159_c4ec_64dd,
    0xd6fd_b1f7_7598_338b,
    0x3b39_9d74_7f23_e32e,
    0x36f0_255d_de97_3dcb,
    0x0000_0000_0000_0000,
];

/// `R^2 mod P` for converting values into Montgomery form.
const R2_MOD_P: [u64; 12] = [
    0x95f0_1940_4628_1a8e,
    0xff0c_a2a3_d838_c985,
    0x6d9f_1759_93af_6d83,
    0xd4c8_5168_a99a_751f,
    0x3423_ecee_2ddc_6158,
    0xd515_b23c_d4ac_e6dd,
    0x112c_e562_82e5_1749,
    0x3361_bff3_3a35_e04b,
    0xafbc_0835_54e8_5ee3,
    0xa95d_0ecb_c567_9266,
    0x8d00_1cb9_8c6f_28c7,
    0xa613_0c9d_54da_3d53,
];

const ONE_LIMBS: [u64; 12] = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
const TWO_LIMBS: [u64; 12] = [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];

/// Negotiated post-handshake transport encryption mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MseCrypto {
    /// Plaintext after MSE handshake (`0x01`) or legacy unencrypted stream.
    Plaintext,
    /// Full RC4 stream encryption (`0x02`).
    Rc4,
}

impl MseCrypto {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Rc4 => "RC4",
        }
    }
}

/// Errors encountered during MSE / PE negotiation.
#[derive(Debug)]
pub enum MseError {
    Io(io::Error),
    Disabled,
    InvalidPublicKey,
    SyncFailed,
    UnknownInfoHash,
    InvalidVerificationConstant,
    InvalidPaddingLength(usize),
    UnsupportedCrypto(u32),
    InvalidCryptoSelection(u32),
    InitialPayloadTooLarge(usize),
    ConnectionClosed,
}

impl fmt::Display for MseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "MSE I/O error: {e}"),
            Self::Disabled => write!(f, "MSE protocol encryption is disabled"),
            Self::InvalidPublicKey => write!(f, "invalid Diffie-Hellman public key"),
            Self::SyncFailed => write!(f, "MSE stream synchronization failed"),
            Self::UnknownInfoHash => write!(f, "MSE SKEY did not match any active torrent"),
            Self::InvalidVerificationConstant => {
                write!(f, "MSE verification constant (VC) mismatch")
            }
            Self::InvalidPaddingLength(n) => {
                write!(f, "MSE padding length {n} exceeds {MAX_PAD_LEN}")
            }
            Self::UnsupportedCrypto(mask) => {
                write!(
                    f,
                    "MSE peer offered no acceptable crypto methods (0x{mask:08x})"
                )
            }
            Self::InvalidCryptoSelection(sel) => {
                write!(f, "MSE peer selected invalid crypto method (0x{sel:08x})")
            }
            Self::InitialPayloadTooLarge(n) => {
                write!(f, "MSE initial payload length {n} exceeds u16::MAX")
            }
            Self::ConnectionClosed => write!(f, "peer closed connection during MSE handshake"),
        }
    }
}

impl std::error::Error for MseError {}

impl From<io::Error> for MseError {
    fn from(value: io::Error) -> Self {
        if value.kind() == io::ErrorKind::UnexpectedEof {
            Self::ConnectionClosed
        } else {
            Self::Io(value)
        }
    }
}

/// Result of a completed MSE / PE handshake.
pub struct MseHandshakeResult<S> {
    pub stream: MseStream<S>,
    pub info_hash: InfoHash,
    pub crypto: MseCrypto,
    /// Pure MSE handshake framing bytes received (excludes `IA` and buffered post-handshake bytes).
    pub wire_rx: u64,
    /// Pure MSE handshake framing bytes transmitted (excludes `IA`).
    pub wire_tx: u64,
}

/// Pure-Rust 768-bit unsigned integer with CIOS Montgomery modular exponentiation modulo MSE `P`.
#[derive(Clone, Copy, PartialEq, Eq)]
struct BigUint768 {
    limbs: [u64; 12],
}

impl BigUint768 {
    fn from_be_bytes(bytes: &[u8; DH_KEY_LEN]) -> Self {
        let mut limbs = [0u64; 12];
        for (i, limb) in limbs.iter_mut().enumerate() {
            let offset = DH_KEY_LEN - (i + 1) * 8;
            *limb = u64::from_be_bytes([
                bytes[offset],
                bytes[offset + 1],
                bytes[offset + 2],
                bytes[offset + 3],
                bytes[offset + 4],
                bytes[offset + 5],
                bytes[offset + 6],
                bytes[offset + 7],
            ]);
        }
        Self { limbs }
    }

    fn to_be_bytes(self) -> [u8; DH_KEY_LEN] {
        let mut out = [0u8; DH_KEY_LEN];
        for (i, &limb) in self.limbs.iter().enumerate() {
            let offset = DH_KEY_LEN - (i + 1) * 8;
            out[offset..offset + 8].copy_from_slice(&limb.to_be_bytes());
        }
        out
    }

    /// Returns `true` if `self` is in the safe Diffie-Hellman range `2 <= self <= P - 2`.
    fn is_valid_dh_public_key(&self) -> bool {
        if cmp_limbs(&self.limbs, &TWO_LIMBS) == std::cmp::Ordering::Less {
            return false;
        }
        let mut p_minus_one = P_LIMBS;
        p_minus_one[0] -= 1;
        cmp_limbs(&self.limbs, &p_minus_one) == std::cmp::Ordering::Less
    }

    fn mod_pow(&self, exp_be: &[u8]) -> Self {
        let base_m = mont_mul(&self.limbs, &R2_MOD_P);
        let mut acc = R_MOD_P;
        for &byte in exp_be {
            for shift in (0..8).rev() {
                acc = mont_mul(&acc, &acc);
                if (byte >> shift) & 1 == 1 {
                    acc = mont_mul(&acc, &base_m);
                }
            }
        }
        Self {
            limbs: mont_mul(&acc, &ONE_LIMBS),
        }
    }
}

fn cmp_limbs(a: &[u64; 12], b: &[u64; 12]) -> std::cmp::Ordering {
    for i in (0..12).rev() {
        match a[i].cmp(&b[i]) {
            std::cmp::Ordering::Equal => continue,
            ord => return ord,
        }
    }
    std::cmp::Ordering::Equal
}

fn mont_mul(a: &[u64; 12], b: &[u64; 12]) -> [u64; 12] {
    let mut t = [0u64; 14];
    for &bi_u64 in b {
        let bi = u128::from(bi_u64);
        let mut carry: u128 = 0;
        for j in 0..12 {
            let prod = u128::from(t[j]) + u128::from(a[j]) * bi + carry;
            t[j] = prod as u64;
            carry = prod >> 64;
        }
        let sum1 = u128::from(t[12]) + carry;
        t[12] = sum1 as u64;
        t[13] = (sum1 >> 64) as u64;

        let m = u128::from(t[0].wrapping_mul(N0_INV));
        let first = u128::from(t[0]) + m * u128::from(P_LIMBS[0]);
        let mut carry = first >> 64;
        for j in 1..12 {
            let prod = u128::from(t[j]) + m * u128::from(P_LIMBS[j]) + carry;
            t[j - 1] = prod as u64;
            carry = prod >> 64;
        }
        let sum2 = u128::from(t[12]) + carry;
        t[11] = sum2 as u64;
        t[12] = t[13].wrapping_add((sum2 >> 64) as u64);
        t[13] = 0;
    }

    let mut out = [0u64; 12];
    out.copy_from_slice(&t[..12]);
    if t[12] != 0 || cmp_limbs(&out, &P_LIMBS) != std::cmp::Ordering::Less {
        let mut borrow: u128 = 0;
        for i in 0..12 {
            let lhs = u128::from(out[i]);
            let rhs = u128::from(P_LIMBS[i]) + borrow;
            if lhs >= rhs {
                out[i] = (lhs - rhs) as u64;
                borrow = 0;
            } else {
                out[i] = ((1u128 << 64) + lhs - rhs) as u64;
                borrow = 1;
            }
        }
    }
    out
}

/// Generates a random 160-bit DH private key and corresponding 96-byte big-endian public key `2^x mod P`.
pub fn generate_dh_keypair() -> ([u8; DH_PRIV_LEN], [u8; DH_KEY_LEN]) {
    let mut priv_key = [0u8; DH_PRIV_LEN];
    fill_random_bytes(&mut priv_key);
    // Guarantee non-trivial exponent (>= 2).
    priv_key[0] |= 0x80;
    priv_key[DH_PRIV_LEN - 1] |= 0x01;
    let pub_key = compute_dh_public_key(&priv_key);
    (priv_key, pub_key)
}

/// Computes `2^priv_key mod P` as 96 big-endian bytes.
pub fn compute_dh_public_key(priv_key: &[u8]) -> [u8; DH_KEY_LEN] {
    let g = BigUint768 { limbs: TWO_LIMBS };
    g.mod_pow(priv_key).to_be_bytes()
}

/// Computes `remote_pub^priv_key mod P` as 96 big-endian bytes, rejecting invalid public keys.
pub fn compute_dh_shared_secret(
    priv_key: &[u8],
    remote_pub: &[u8; DH_KEY_LEN],
) -> Result<[u8; DH_KEY_LEN], MseError> {
    let remote = BigUint768::from_be_bytes(remote_pub);
    if !remote.is_valid_dh_public_key() {
        return Err(MseError::InvalidPublicKey);
    }
    Ok(remote.mod_pow(priv_key).to_be_bytes())
}

/// Pure-Rust RC4 stream cipher.
#[derive(Clone)]
pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    /// Initializes RC4 with `key` (standard KSA).
    pub fn new(key: &[u8]) -> Self {
        let mut s = [0u8; 256];
        for (idx, slot) in s.iter_mut().enumerate() {
            *slot = idx as u8;
        }
        if !key.is_empty() {
            let mut j: u8 = 0;
            for i in 0..256 {
                j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
                s.swap(i, usize::from(j));
            }
        }
        Self { s, i: 0, j: 0 }
    }

    /// Initializes RC4 with `key` and discards the first `1024` bytes per MSE spec.
    pub fn new_mse(key: &[u8; 20]) -> Self {
        let mut rc4 = Self::new(key);
        rc4.discard(RC4_DISCARD_BYTES);
        rc4
    }

    /// Advances and discards `count` bytes of keystream.
    pub fn discard(&mut self, count: usize) {
        for _ in 0..count {
            let _ = self.next_byte();
        }
    }

    /// XORs `data` in place with the RC4 keystream.
    pub fn apply_keystream(&mut self, data: &mut [u8]) {
        for b in data.iter_mut() {
            *b ^= self.next_byte();
        }
    }

    #[inline]
    fn next_byte(&mut self) -> u8 {
        self.i = self.i.wrapping_add(1);
        self.j = self.j.wrapping_add(self.s[usize::from(self.i)]);
        self.s.swap(usize::from(self.i), usize::from(self.j));
        let idx = self.s[usize::from(self.i)].wrapping_add(self.s[usize::from(self.j)]);
        self.s[usize::from(idx)]
    }
}

/// Fills `dst` with cryptographically strong random bytes from `/dev/urandom`
/// (with a SHA-1 counter fallback if `/dev/urandom` is unavailable).
fn fill_random_bytes(dst: &mut [u8]) {
    if dst.is_empty() {
        return;
    }
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        use std::io::Read;
        if f.read_exact(dst).is_ok() {
            return;
        }
    }

    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let elapsed = Instant::now().elapsed().as_nanos();
    let pid = u64::from(std::process::id());
    let mut offset = 0usize;
    while offset < dst.len() {
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let mut seed = [0u8; 48];
        seed[..16].copy_from_slice(&nanos.to_le_bytes());
        seed[16..32].copy_from_slice(&elapsed.to_le_bytes());
        seed[32..40].copy_from_slice(&pid.to_le_bytes());
        seed[40..48].copy_from_slice(&seq.to_le_bytes());
        let block = sha1(&seed);
        let take = (dst.len() - offset).min(block.len());
        dst[offset..offset + take].copy_from_slice(&block[..take]);
        offset += take;
    }
}

fn random_padding(max_len: usize) -> Vec<u8> {
    let mut len_bytes = [0u8; 2];
    fill_random_bytes(&mut len_bytes);
    let len = usize::from(u16::from_be_bytes(len_bytes)) % (max_len + 1);
    let mut pad = vec![0u8; len];
    fill_random_bytes(&mut pad);
    pad
}

fn hash_label_s(label: &[u8; 4], secret: &[u8; DH_KEY_LEN]) -> [u8; 20] {
    let mut buf = [0u8; 4 + DH_KEY_LEN];
    buf[..4].copy_from_slice(label);
    buf[4..].copy_from_slice(secret);
    sha1(&buf)
}

fn hash_label_skey(label: &[u8; 4], info_hash: &InfoHash) -> [u8; 20] {
    let mut buf = [0u8; 24];
    buf[..4].copy_from_slice(label);
    buf[4..].copy_from_slice(info_hash.as_bytes());
    sha1(&buf)
}

fn derive_rc4_key(label: &[u8; 4], secret: &[u8; DH_KEY_LEN], info_hash: &InfoHash) -> [u8; 20] {
    let mut buf = [0u8; 4 + DH_KEY_LEN + 20];
    buf[..4].copy_from_slice(label);
    buf[4..4 + DH_KEY_LEN].copy_from_slice(secret);
    buf[4 + DH_KEY_LEN..].copy_from_slice(info_hash.as_bytes());
    sha1(&buf)
}

fn xor20(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut out = [0u8; 20];
    for i in 0..20 {
        out[i] = a[i] ^ b[i];
    }
    out
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Reads from `stream` into `buf` until `needle` is found within the first `max_scan` bytes,
/// returning the starting index of `needle` and the total newly read bytes from `stream`.
async fn read_until_pattern<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
    needle: &[u8],
    max_scan: usize,
) -> Result<(usize, u64), MseError> {
    let mut total_read = 0u64;
    let mut tmp = [0u8; 512];
    loop {
        let search_end = buf.len().min(max_scan);
        if let Some(pos) = find_subslice(&buf[..search_end], needle) {
            return Ok((pos, total_read));
        }
        if buf.len() >= max_scan {
            return Err(MseError::SyncFailed);
        }
        let max_read = (max_scan - buf.len()).min(tmp.len());
        let n = stream.read(&mut tmp[..max_read]).await?;
        if n == 0 {
            return Err(MseError::ConnectionClosed);
        }
        buf.extend_from_slice(&tmp[..n]);
        total_read = total_read.saturating_add(n as u64);
    }
}

/// Ensures `buf` holds at least `needed` bytes by reading from `stream`, returning newly read bytes.
async fn read_at_least<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
    needed: usize,
) -> Result<u64, MseError> {
    let mut total_read = 0u64;
    let mut tmp = [0u8; 512];
    while buf.len() < needed {
        let want = (needed - buf.len()).min(tmp.len());
        let n = stream.read(&mut tmp[..want]).await?;
        if n == 0 {
            return Err(MseError::ConnectionClosed);
        }
        buf.extend_from_slice(&tmp[..n]);
        total_read = total_read.saturating_add(n as u64);
    }
    Ok(total_read)
}

/// Performs the initiator (client) side of the MSE / PE handshake (Steps 1–4).
///
/// `crypto_provide` is a bitmask of [`CRYPTO_PLAINTEXT`] and/or [`CRYPTO_RC4`].
/// `initial_payload` (`IA`) is encrypted inside Step 3 and delivered to the remote peer.
pub async fn initiate_mse<S>(
    mut stream: S,
    info_hash: InfoHash,
    crypto_provide: u32,
    initial_payload: &[u8],
) -> Result<MseHandshakeResult<S>, MseError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    if crypto_provide & (CRYPTO_PLAINTEXT | CRYPTO_RC4) == 0 {
        return Err(MseError::UnsupportedCrypto(crypto_provide));
    }
    let ia_len = u16::try_from(initial_payload.len())
        .map_err(|_| MseError::InitialPayloadTooLarge(initial_payload.len()))?;

    let (xa, ya) = generate_dh_keypair();
    let pad_a = random_padding(MAX_PAD_LEN);
    let mut wire_tx = 0u64;
    let mut wire_rx = 0u64;

    // Step 1: A -> B: Ya || PadA
    let mut step1 = Vec::with_capacity(DH_KEY_LEN + pad_a.len());
    step1.extend_from_slice(&ya);
    step1.extend_from_slice(&pad_a);
    stream.write_all(&step1).await?;
    stream.flush().await?;
    wire_tx = wire_tx.saturating_add(step1.len() as u64);

    // Step 2: B -> A: Yb (96 bytes) || PadB (0..=512 bytes)
    let mut yb = [0u8; DH_KEY_LEN];
    stream.read_exact(&mut yb).await?;
    wire_rx = wire_rx.saturating_add(DH_KEY_LEN as u64);

    let secret = compute_dh_shared_secret(&xa, &yb)?;
    let key_a = derive_rc4_key(b"keyA", &secret, &info_hash);
    let key_b = derive_rc4_key(b"keyB", &secret, &info_hash);
    let mut enc_a = Rc4::new_mse(&key_a);
    let mut enc_b = Rc4::new_mse(&key_b);

    // Step 3: A -> B:
    // HASH("req1" + S) || (HASH("req2" + SKEY) XOR HASH("req3" + S))
    // || ENCRYPT_A(VC || crypto_provide || len(PadC) || PadC || len(IA) || IA)
    let req1 = hash_label_s(b"req1", &secret);
    let req2 = hash_label_skey(b"req2", &info_hash);
    let req3 = hash_label_s(b"req3", &secret);
    let req2_xor_req3 = xor20(&req2, &req3);
    let pad_c = random_padding(MAX_PAD_LEN);

    let mut enc_part = Vec::with_capacity(VC_LEN + 4 + 2 + pad_c.len() + 2 + initial_payload.len());
    enc_part.extend_from_slice(&[0u8; VC_LEN]);
    enc_part.extend_from_slice(&crypto_provide.to_be_bytes());
    enc_part.extend_from_slice(&(pad_c.len() as u16).to_be_bytes());
    enc_part.extend_from_slice(&pad_c);
    enc_part.extend_from_slice(&ia_len.to_be_bytes());
    enc_part.extend_from_slice(initial_payload);
    enc_a.apply_keystream(&mut enc_part);

    let mut step3 = Vec::with_capacity(40 + enc_part.len());
    step3.extend_from_slice(&req1);
    step3.extend_from_slice(&req2_xor_req3);
    step3.extend_from_slice(&enc_part);
    stream.write_all(&step3).await?;
    stream.flush().await?;
    // Exclude IA bytes from pure MSE handshake overhead so the caller's BEP 3 accounting stays exact.
    wire_tx = wire_tx.saturating_add((step3.len() - initial_payload.len()) as u64);

    // Step 4: B -> A: scan past PadB for ENCRYPT_B(VC)
    let mut expected_vc = [0u8; VC_LEN];
    enc_b.apply_keystream(&mut expected_vc);

    let mut rx_buf = Vec::with_capacity(MAX_PAD_LEN + 64);
    let (vc_pos, read_n) =
        read_until_pattern(&mut stream, &mut rx_buf, &expected_vc, MAX_PAD_LEN + VC_LEN).await?;
    wire_rx = wire_rx.saturating_add(read_n);
    rx_buf.drain(..vc_pos + VC_LEN);

    // Decrypt crypto_select (4) + len(PadD) (2)
    wire_rx = wire_rx.saturating_add(read_at_least(&mut stream, &mut rx_buf, 6).await?);
    let mut header = [0u8; 6];
    header.copy_from_slice(&rx_buf[..6]);
    rx_buf.drain(..6);
    enc_b.apply_keystream(&mut header);

    let crypto_select = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let pad_d_len = usize::from(u16::from_be_bytes([header[4], header[5]]));
    if pad_d_len > MAX_PAD_LEN {
        return Err(MseError::InvalidPaddingLength(pad_d_len));
    }

    // Consume and decrypt PadD so enc_b advances to the exact start of Step 5.
    if pad_d_len > 0 {
        wire_rx = wire_rx.saturating_add(read_at_least(&mut stream, &mut rx_buf, pad_d_len).await?);
        let mut pad_d = rx_buf.drain(..pad_d_len).collect::<Vec<u8>>();
        enc_b.apply_keystream(&mut pad_d);
    }

    let crypto = match crypto_select {
        CRYPTO_RC4 if (crypto_provide & CRYPTO_RC4) != 0 => MseCrypto::Rc4,
        CRYPTO_PLAINTEXT if (crypto_provide & CRYPTO_PLAINTEXT) != 0 => MseCrypto::Plaintext,
        other => return Err(MseError::InvalidCryptoSelection(other)),
    };

    // Any remaining bytes in rx_buf belong to Step 5 (not MSE framing).
    wire_rx = wire_rx.saturating_sub(rx_buf.len() as u64);

    let mse_stream = match crypto {
        MseCrypto::Rc4 => MseStream {
            inner: stream,
            crypto,
            read_cipher: Some(enc_b),
            write_cipher: Some(enc_a),
            decrypted_prefix: Vec::new(),
            decrypted_pos: 0,
            raw_prefix: rx_buf,
            raw_pos: 0,
            enc_buf: Vec::new(),
            enc_pos: 0,
        },
        MseCrypto::Plaintext => MseStream {
            inner: stream,
            crypto,
            read_cipher: None,
            write_cipher: None,
            decrypted_prefix: Vec::new(),
            decrypted_pos: 0,
            raw_prefix: rx_buf,
            raw_pos: 0,
            enc_buf: Vec::new(),
            enc_pos: 0,
        },
    };

    Ok(MseHandshakeResult {
        stream: mse_stream,
        info_hash,
        crypto,
        wire_rx,
        wire_tx,
    })
}

/// Performs the responder (server) side of the MSE / PE handshake (Steps 1–4),
/// given the first `20` bytes of `Ya` already read during protocol detection.
pub async fn accept_mse<S>(
    mut stream: S,
    ya_prefix: [u8; 20],
    active_info_hashes: &[InfoHash],
    mode: EncryptionMode,
) -> Result<MseHandshakeResult<S>, MseError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    if mode == EncryptionMode::Disabled {
        return Err(MseError::Disabled);
    }
    if active_info_hashes.is_empty() {
        return Err(MseError::UnknownInfoHash);
    }

    let mut wire_rx = ya_prefix.len() as u64;
    let mut wire_tx = 0u64;

    // Step 1 (remainder): read the remaining 76 bytes of Ya.
    let mut ya = [0u8; DH_KEY_LEN];
    ya[..20].copy_from_slice(&ya_prefix);
    stream.read_exact(&mut ya[20..]).await?;
    wire_rx = wire_rx.saturating_add((DH_KEY_LEN - 20) as u64);

    let (xb, yb) = generate_dh_keypair();
    let secret = compute_dh_shared_secret(&xb, &ya)?;

    // Step 2: B -> A: Yb || PadB
    let pad_b = random_padding(MAX_PAD_LEN);
    let mut step2 = Vec::with_capacity(DH_KEY_LEN + pad_b.len());
    step2.extend_from_slice(&yb);
    step2.extend_from_slice(&pad_b);
    stream.write_all(&step2).await?;
    stream.flush().await?;
    wire_tx = wire_tx.saturating_add(step2.len() as u64);

    // Step 3: A -> B: scan past PadA for HASH("req1" + S)
    let req1 = hash_label_s(b"req1", &secret);
    let mut rx_buf = Vec::with_capacity(MAX_PAD_LEN + 128);
    let (req1_pos, read_n) =
        read_until_pattern(&mut stream, &mut rx_buf, &req1, MAX_PAD_LEN + 20).await?;
    wire_rx = wire_rx.saturating_add(read_n);
    rx_buf.drain(..req1_pos + 20);

    // Read HASH("req2" + SKEY) XOR HASH("req3" + S) (20 bytes)
    wire_rx = wire_rx.saturating_add(read_at_least(&mut stream, &mut rx_buf, 20).await?);
    let mut xor_hash = [0u8; 20];
    xor_hash.copy_from_slice(&rx_buf[..20]);
    rx_buf.drain(..20);

    let req3 = hash_label_s(b"req3", &secret);
    let target_req2 = xor20(&xor_hash, &req3);
    let matched_hash = active_info_hashes
        .iter()
        .copied()
        .find(|ih| hash_label_skey(b"req2", ih) == target_req2)
        .ok_or(MseError::UnknownInfoHash)?;

    let key_a = derive_rc4_key(b"keyA", &secret, &matched_hash);
    let key_b = derive_rc4_key(b"keyB", &secret, &matched_hash);
    let mut enc_a = Rc4::new_mse(&key_a);
    let mut enc_b = Rc4::new_mse(&key_b);

    // Decrypt VC (8) + crypto_provide (4) + len(PadC) (2) = 14 bytes
    wire_rx = wire_rx.saturating_add(read_at_least(&mut stream, &mut rx_buf, 14).await?);
    let mut hdr = [0u8; 14];
    hdr.copy_from_slice(&rx_buf[..14]);
    rx_buf.drain(..14);
    enc_a.apply_keystream(&mut hdr);

    if hdr[..VC_LEN] != [0u8; VC_LEN] {
        return Err(MseError::InvalidVerificationConstant);
    }
    let crypto_provide = u32::from_be_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]);
    let pad_c_len = usize::from(u16::from_be_bytes([hdr[12], hdr[13]]));
    if pad_c_len > MAX_PAD_LEN {
        return Err(MseError::InvalidPaddingLength(pad_c_len));
    }

    // Decrypt PadC + len(IA) (2 bytes)
    wire_rx = wire_rx.saturating_add(read_at_least(&mut stream, &mut rx_buf, pad_c_len + 2).await?);
    let mut pad_c_and_ia_len = rx_buf.drain(..pad_c_len + 2).collect::<Vec<u8>>();
    enc_a.apply_keystream(&mut pad_c_and_ia_len);
    let ia_len = usize::from(u16::from_be_bytes([
        pad_c_and_ia_len[pad_c_len],
        pad_c_and_ia_len[pad_c_len + 1],
    ]));

    // Decrypt initial payload IA
    let mut decrypted_ia = Vec::new();
    if ia_len > 0 {
        wire_rx = wire_rx.saturating_add(read_at_least(&mut stream, &mut rx_buf, ia_len).await?);
        decrypted_ia = rx_buf.drain(..ia_len).collect::<Vec<u8>>();
        enc_a.apply_keystream(&mut decrypted_ia);
    }

    let (crypto_select, crypto) = match mode {
        EncryptionMode::Forced => {
            if (crypto_provide & CRYPTO_RC4) != 0 {
                (CRYPTO_RC4, MseCrypto::Rc4)
            } else {
                return Err(MseError::UnsupportedCrypto(crypto_provide));
            }
        }
        EncryptionMode::Enabled => {
            if (crypto_provide & CRYPTO_RC4) != 0 {
                (CRYPTO_RC4, MseCrypto::Rc4)
            } else if (crypto_provide & CRYPTO_PLAINTEXT) != 0 {
                (CRYPTO_PLAINTEXT, MseCrypto::Plaintext)
            } else {
                return Err(MseError::UnsupportedCrypto(crypto_provide));
            }
        }
        EncryptionMode::Disabled => return Err(MseError::Disabled),
    };

    // Step 4: B -> A: ENCRYPT_B(VC || crypto_select || len(PadD) || PadD)
    let pad_d = random_padding(MAX_PAD_LEN);
    let mut step4 = Vec::with_capacity(VC_LEN + 4 + 2 + pad_d.len());
    step4.extend_from_slice(&[0u8; VC_LEN]);
    step4.extend_from_slice(&crypto_select.to_be_bytes());
    step4.extend_from_slice(&(pad_d.len() as u16).to_be_bytes());
    step4.extend_from_slice(&pad_d);
    enc_b.apply_keystream(&mut step4);
    stream.write_all(&step4).await?;
    stream.flush().await?;
    wire_tx = wire_tx.saturating_add(step4.len() as u64);

    // Exclude IA and leftover post-handshake socket bytes from pure MSE framing overhead.
    wire_rx = wire_rx.saturating_sub((ia_len + rx_buf.len()) as u64);

    let mse_stream = match crypto {
        MseCrypto::Rc4 => MseStream {
            inner: stream,
            crypto,
            read_cipher: Some(enc_a),
            write_cipher: Some(enc_b),
            decrypted_prefix: decrypted_ia,
            decrypted_pos: 0,
            raw_prefix: rx_buf,
            raw_pos: 0,
            enc_buf: Vec::new(),
            enc_pos: 0,
        },
        MseCrypto::Plaintext => MseStream {
            inner: stream,
            crypto,
            read_cipher: None,
            write_cipher: None,
            decrypted_prefix: decrypted_ia,
            decrypted_pos: 0,
            raw_prefix: rx_buf,
            raw_pos: 0,
            enc_buf: Vec::new(),
            enc_pos: 0,
        },
    };

    Ok(MseHandshakeResult {
        stream: mse_stream,
        info_hash: matched_hash,
        crypto,
        wire_rx,
        wire_tx,
    })
}

/// Async stream wrapper supporting plaintext and RC4-encrypted MSE / PE peer sessions.
pub struct MseStream<S> {
    inner: S,
    crypto: MseCrypto,
    read_cipher: Option<Rc4>,
    write_cipher: Option<Rc4>,
    decrypted_prefix: Vec<u8>,
    decrypted_pos: usize,
    raw_prefix: Vec<u8>,
    raw_pos: usize,
    enc_buf: Vec<u8>,
    enc_pos: usize,
}

impl<S> MseStream<S> {
    /// Wraps `inner` as a legacy plaintext stream with no cipher.
    pub fn plaintext(inner: S) -> Self {
        Self {
            inner,
            crypto: MseCrypto::Plaintext,
            read_cipher: None,
            write_cipher: None,
            decrypted_prefix: Vec::new(),
            decrypted_pos: 0,
            raw_prefix: Vec::new(),
            raw_pos: 0,
            enc_buf: Vec::new(),
            enc_pos: 0,
        }
    }

    /// Wraps `inner` as a plaintext stream with already-peeked initial bytes prepended.
    pub fn plaintext_with_prefix(inner: S, prefix: &[u8]) -> Self {
        Self {
            inner,
            crypto: MseCrypto::Plaintext,
            read_cipher: None,
            write_cipher: None,
            decrypted_prefix: prefix.to_vec(),
            decrypted_pos: 0,
            raw_prefix: Vec::new(),
            raw_pos: 0,
            enc_buf: Vec::new(),
            enc_pos: 0,
        }
    }

    /// Returns `true` when post-handshake traffic is RC4-encrypted.
    pub const fn is_encrypted(&self) -> bool {
        matches!(self.crypto, MseCrypto::Rc4)
    }

    /// Returns the negotiated stream crypto mode.
    pub const fn crypto(&self) -> MseCrypto {
        self.crypto
    }

    /// Returns a shared reference to the underlying transport stream.
    pub const fn inner_ref(&self) -> &S {
        &self.inner
    }

    fn poll_drain_enc_buf(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>
    where
        S: AsyncWrite + Unpin,
    {
        while self.enc_pos < self.enc_buf.len() {
            match Pin::new(&mut self.inner).poll_write(cx, &self.enc_buf[self.enc_pos..]) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "MSE stream closed while flushing encrypted buffer",
                    )));
                }
                Poll::Ready(Ok(n)) => {
                    self.enc_pos += n;
                }
            }
        }
        self.enc_buf.clear();
        self.enc_pos = 0;
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for MseStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        if this.decrypted_pos < this.decrypted_prefix.len() {
            let avail = this.decrypted_prefix.len() - this.decrypted_pos;
            let take = avail.min(buf.remaining());
            buf.put_slice(&this.decrypted_prefix[this.decrypted_pos..this.decrypted_pos + take]);
            this.decrypted_pos += take;
            if this.decrypted_pos == this.decrypted_prefix.len() {
                this.decrypted_prefix.clear();
                this.decrypted_pos = 0;
            }
            return Poll::Ready(Ok(()));
        }

        if this.raw_pos < this.raw_prefix.len() {
            let avail = this.raw_prefix.len() - this.raw_pos;
            let take = avail.min(buf.remaining());
            let before = buf.filled().len();
            buf.put_slice(&this.raw_prefix[this.raw_pos..this.raw_pos + take]);
            this.raw_pos += take;
            if this.raw_pos == this.raw_prefix.len() {
                this.raw_prefix.clear();
                this.raw_pos = 0;
            }
            if let Some(cipher) = this.read_cipher.as_mut() {
                cipher.apply_keystream(&mut buf.filled_mut()[before..before + take]);
            }
            return Poll::Ready(Ok(()));
        }

        let before = buf.filled().len();
        let res = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &res {
            let after = buf.filled().len();
            if after > before {
                if let Some(cipher) = this.read_cipher.as_mut() {
                    cipher.apply_keystream(&mut buf.filled_mut()[before..after]);
                }
            }
        }
        res
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for MseStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.write_cipher.is_none() {
            return Pin::new(&mut this.inner).poll_write(cx, data);
        }

        if this.enc_pos < this.enc_buf.len() {
            match this.poll_drain_enc_buf(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {}
            }
        }

        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }

        let chunk_len = data.len().min(MSE_WRITE_CHUNK_LEN);
        this.enc_buf.clear();
        this.enc_buf.extend_from_slice(&data[..chunk_len]);
        this.enc_pos = 0;
        if let Some(cipher) = this.write_cipher.as_mut() {
            cipher.apply_keystream(&mut this.enc_buf);
        }

        match this.poll_drain_enc_buf(cx) {
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) | Poll::Pending => Poll::Ready(Ok(chunk_len)),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.enc_pos < this.enc_buf.len() {
            match this.poll_drain_enc_buf(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {}
            }
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.enc_pos < this.enc_buf.len() {
            match this.poll_drain_enc_buf(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {}
            }
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex_to_bytes<const N: usize>(hex: &str) -> [u8; N] {
        assert_eq!(hex.len(), N * 2);
        let mut out = [0u8; N];
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap();
        }
        out
    }

    #[test]
    fn dh_768bit_matches_exact_test_vector_and_random_agreement() {
        let xa: [u8; 20] = std::array::from_fn(|i| (i + 1) as u8);
        let xb: [u8; 20] = std::array::from_fn(|i| (i + 21) as u8);

        let expected_ya = hex_to_bytes::<96>(
            "96e112dab29e8c5272accb9b17b26887ce54a144a4e3b697c7d159b7a817e556\
             b0918db2b4c658e02a87f7e5fb14b18a553e084cbf3dad2d30f16596ccb982d4\
             06258c61b30c5c1dae2ddc60bdbd48d79896312aad63238c39e1a633821eb693",
        );
        let expected_yb = hex_to_bytes::<96>(
            "a3e981e821087e74b889c5bfc373ec5be9ed09c85282b9cdb6b07dbaabe0ee51\
             38a91e6245657219d1019ce47ed3613f037c6932a69069a3928b146b354e79cb\
             feaad601d12598943c43b5b5529915b2c604e43fd6f9ced4efbe68f9edfaeee7",
        );
        let expected_s = hex_to_bytes::<96>(
            "994aac6c359990cf4f678a1742b587eb1a5248ec7fcc0d0bcfcb12d2461bc1fe\
             25417b70869697d9ca884832f1c5f2a2fd3318c22a5a6ba170d36aac91405457\
             c1e8137b1534a776865ed353f12422ff6afc58435f8bd443f61dd051a37bcdeb",
        );

        let ya = compute_dh_public_key(&xa);
        let yb = compute_dh_public_key(&xb);
        assert_eq!(ya, expected_ya);
        assert_eq!(yb, expected_yb);

        let s_a = compute_dh_shared_secret(&xa, &yb).unwrap();
        let s_b = compute_dh_shared_secret(&xb, &ya).unwrap();
        assert_eq!(s_a, expected_s);
        assert_eq!(s_b, expected_s);

        // Random keypairs also agree.
        let (rx_a, ry_a) = generate_dh_keypair();
        let (rx_b, ry_b) = generate_dh_keypair();
        assert_eq!(
            compute_dh_shared_secret(&rx_a, &ry_b).unwrap(),
            compute_dh_shared_secret(&rx_b, &ry_a).unwrap()
        );

        // Trivial / out-of-range public keys are rejected.
        assert!(matches!(
            compute_dh_shared_secret(&xa, &[0u8; 96]),
            Err(MseError::InvalidPublicKey)
        ));
        let mut one = [0u8; 96];
        one[95] = 1;
        assert!(matches!(
            compute_dh_shared_secret(&xa, &one),
            Err(MseError::InvalidPublicKey)
        ));
        assert!(matches!(
            compute_dh_shared_secret(&xa, &[0xFF; 96]),
            Err(MseError::InvalidPublicKey)
        ));
    }

    #[test]
    fn rc4_matches_rfc6229_and_discards_1024_bytes_for_mse() {
        // RFC 6229 test vector: key = "Key", plaintext = "Plaintext" -> BBF316E8D940AF0AD3
        let mut rc4 = Rc4::new(b"Key");
        let mut data = *b"Plaintext";
        rc4.apply_keystream(&mut data);
        assert_eq!(data, [0xBB, 0xF3, 0x16, 0xE8, 0xD9, 0x40, 0xAF, 0x0A, 0xD3]);

        // Verify new_mse discards exactly 1024 bytes.
        let key = [0x42u8; 20];
        let mut raw = Rc4::new(&key);
        let mut full = vec![0u8; 1056];
        raw.apply_keystream(&mut full);

        let mut mse = Rc4::new_mse(&key);
        let mut tail = vec![0u8; 32];
        mse.apply_keystream(&mut tail);
        assert_eq!(&tail[..], &full[1024..1056]);
        assert_ne!(&tail[..], &full[..32]);
    }

    #[tokio::test]
    async fn mse_rc4_handshake_preserves_initial_payload_and_encrypts_stream() {
        let (client_io, server_io) = tokio::io::duplex(4096);
        let info_hash = InfoHash::new([0x7Au8; 20]);
        let other_hash = InfoHash::new([0x11u8; 20]);
        let ia = b"INITIAL-BEP3-HANDSHAKE-PAYLOAD-68-BYTES-TEST-VECTOR".to_vec();
        let ia_expected = ia.clone();

        let server_task = tokio::spawn(async move {
            let mut s = server_io;
            let mut prefix = [0u8; 20];
            s.read_exact(&mut prefix).await.unwrap();
            let mut res = accept_mse(s, prefix, &[other_hash, info_hash], EncryptionMode::Forced)
                .await
                .unwrap();
            assert_eq!(res.info_hash, info_hash);
            assert_eq!(res.crypto, MseCrypto::Rc4);
            assert!(res.stream.is_encrypted());

            // Must receive exact IA first, followed by subsequent RC4-encrypted payload.
            let mut got_ia = vec![0u8; ia_expected.len()];
            res.stream.read_exact(&mut got_ia).await.unwrap();
            assert_eq!(got_ia, ia_expected);

            let mut msg = vec![0u8; 4096];
            res.stream.read_exact(&mut msg).await.unwrap();
            assert_eq!(msg, vec![0xCD; 4096]);

            res.stream.write_all(b"server-rc4-reply").await.unwrap();
            res.stream.flush().await.unwrap();
        });

        let mut client_res = initiate_mse(client_io, info_hash, CRYPTO_RC4, &ia)
            .await
            .unwrap();
        assert_eq!(client_res.crypto, MseCrypto::Rc4);
        assert!(client_res.stream.is_encrypted());
        assert!(client_res.wire_tx >= DH_KEY_LEN as u64 + 40);
        assert!(client_res.wire_rx >= DH_KEY_LEN as u64 + 14);

        client_res
            .stream
            .write_all(&vec![0xCD; 4096])
            .await
            .unwrap();
        client_res.stream.flush().await.unwrap();

        let mut reply = [0u8; 16];
        client_res.stream.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"server-rc4-reply");

        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn mse_plaintext_crypto_select_and_ia_preservation() {
        let (client_io, server_io) = tokio::io::duplex(4096);
        let info_hash = InfoHash::new([0x33u8; 20]);
        let ia = b"initial-plaintext-ia".to_vec();
        let ia_expected = ia.clone();

        let server_task = tokio::spawn(async move {
            let mut s = server_io;
            let mut prefix = [0u8; 20];
            s.read_exact(&mut prefix).await.unwrap();
            let mut res = accept_mse(s, prefix, &[info_hash], EncryptionMode::Enabled)
                .await
                .unwrap();
            assert_eq!(res.crypto, MseCrypto::Plaintext);
            assert!(!res.stream.is_encrypted());

            let mut got_ia = vec![0u8; ia_expected.len()];
            res.stream.read_exact(&mut got_ia).await.unwrap();
            assert_eq!(got_ia, ia_expected);

            let mut tail = [0u8; 11];
            res.stream.read_exact(&mut tail).await.unwrap();
            assert_eq!(&tail, b"after-step4");

            res.stream.write_all(b"plain-pong").await.unwrap();
            res.stream.flush().await.unwrap();
        });

        let mut client_res = initiate_mse(client_io, info_hash, CRYPTO_PLAINTEXT, &ia)
            .await
            .unwrap();
        assert_eq!(client_res.crypto, MseCrypto::Plaintext);
        assert!(!client_res.stream.is_encrypted());

        client_res.stream.write_all(b"after-step4").await.unwrap();
        client_res.stream.flush().await.unwrap();

        let mut pong = [0u8; 10];
        client_res.stream.read_exact(&mut pong).await.unwrap();
        assert_eq!(&pong, b"plain-pong");

        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn mse_rejects_corrupted_skey_and_forced_rejects_plaintext_only_offer() {
        // Case 1: Wrong SKEY (info_hash not in responder's active list)
        let (client_io, server_io) = tokio::io::duplex(4096);
        let client_hash = InfoHash::new([0xAA; 20]);
        let server_hash = InfoHash::new([0xBB; 20]);

        let server_task = tokio::spawn(async move {
            let mut s = server_io;
            let mut prefix = [0u8; 20];
            s.read_exact(&mut prefix).await.unwrap();
            accept_mse(s, prefix, &[server_hash], EncryptionMode::Enabled).await
        });

        let client_res =
            initiate_mse(client_io, client_hash, CRYPTO_RC4 | CRYPTO_PLAINTEXT, &[]).await;
        assert!(client_res.is_err());
        let server_res = server_task.await.unwrap();
        assert!(matches!(server_res, Err(MseError::UnknownInfoHash)));

        // Case 2: Forced responder rejects client offering only CRYPTO_PLAINTEXT
        let (client_io, server_io) = tokio::io::duplex(4096);
        let shared_hash = InfoHash::new([0xCC; 20]);
        let server_task = tokio::spawn(async move {
            let mut s = server_io;
            let mut prefix = [0u8; 20];
            s.read_exact(&mut prefix).await.unwrap();
            accept_mse(s, prefix, &[shared_hash], EncryptionMode::Forced).await
        });

        let client_res = initiate_mse(client_io, shared_hash, CRYPTO_PLAINTEXT, &[]).await;
        assert!(client_res.is_err());
        let server_res = server_task.await.unwrap();
        assert!(matches!(
            server_res,
            Err(MseError::UnsupportedCrypto(CRYPTO_PLAINTEXT))
        ));
    }

    #[tokio::test]
    async fn mse_stream_handles_tiny_duplex_backpressure_without_rc4_desync() {
        // Small 64-byte duplex forces many partial writes and Poll::Pending transitions across RC4.
        let (client_io, server_io) = tokio::io::duplex(1024);
        let info_hash = InfoHash::new([0x99; 20]);
        let payload: Vec<u8> = (0usize..50_000)
            .map(|i| (i.wrapping_mul(31) & 0xFF) as u8)
            .collect();
        let expected = payload.clone();

        let server_task = tokio::spawn(async move {
            let mut s = server_io;
            let mut prefix = [0u8; 20];
            s.read_exact(&mut prefix).await.unwrap();
            let mut res = accept_mse(s, prefix, &[info_hash], EncryptionMode::Forced)
                .await
                .unwrap();
            let mut received = vec![0u8; expected.len()];
            res.stream.read_exact(&mut received).await.unwrap();
            assert_eq!(received, expected);
        });

        let mut client_res = initiate_mse(client_io, info_hash, CRYPTO_RC4, &[])
            .await
            .unwrap();
        client_res.stream.write_all(&payload).await.unwrap();
        client_res.stream.flush().await.unwrap();
        drop(client_res);

        server_task.await.unwrap();
    }
}
