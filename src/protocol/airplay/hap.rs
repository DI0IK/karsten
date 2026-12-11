use anyhow::{Context, Result, bail};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use ed25519_dalek::{Signature, Signer, SigningKey};
use hkdf::Hkdf;
use num_bigint::BigUint;
use rand::Rng;
use sha2::{Digest, Sha512};
use x25519_dalek::{EphemeralSecret, PublicKey};

pub const TLV_METHOD: u8 = 0x00;
pub const TLV_IDENTIFIER: u8 = 0x01;
pub const TLV_SALT: u8 = 0x02;
pub const TLV_PUBLIC_KEY: u8 = 0x03;
pub const TLV_PROOF: u8 = 0x04;
pub const TLV_ENCRYPTED_DATA: u8 = 0x05;
pub const TLV_STATE: u8 = 0x06;
pub const TLV_ERROR: u8 = 0x07;
pub const TLV_SIGNATURE: u8 = 0x0A;

pub fn encode_tlv8(items: &[(u8, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (tag, val) in items {
        if val.is_empty() {
            out.push(*tag);
            out.push(0);
            continue;
        }
        for chunk in val.chunks(255) {
            out.push(*tag);
            out.push(chunk.len() as u8);
            out.extend_from_slice(chunk);
        }
    }
    out
}

pub fn decode_tlv8(data: &[u8]) -> Result<Vec<(u8, Vec<u8>)>> {
    let mut res: Vec<(u8, Vec<u8>)> = Vec::new();
    let mut i = 0;
    while i < data.len() {
        if i + 2 > data.len() {
            bail!("Truncated TLV8 header");
        }
        let tag = data[i];
        let len = data[i + 1] as usize;
        i += 2;
        if i + len > data.len() {
            bail!("Truncated TLV8 value");
        }
        let val = &data[i..i + len];
        if let Some((last_tag, last_buf)) = res.last_mut() {
            if *last_tag == tag && last_buf.len() % 255 == 0 {
                last_buf.extend_from_slice(val);
            } else {
                res.push((tag, val.to_vec()));
            }
        } else {
            res.push((tag, val.to_vec()));
        }
        i += len;
    }
    Ok(res)
}

pub fn tlv_find<'a>(tlvs: &'a [(u8, Vec<u8>)], tag: u8) -> Option<&'a [u8]> {
    tlvs.iter().find(|(t, _)| *t == tag).map(|(_, v)| v.as_slice())
}

// RFC 5054 3072-bit prime N (hex) and generator g = 5 used by HAP SRP-6a
const SRP_N_HEX: &str = concat!(
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD1",
    "29024E088A67CC74020BBEA63B139B22514A08798E3404DD",
    "EF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245",
    "E485B576625E7EC6F44C42E9A637ED6B0BFF5CB6F406B7ED",
    "EE386BFB5A899FA5AE9F24117C4B1FE649286651ECE45B3D",
    "C2007CB8A163BF0598DA48361C55D39A69163FA8FD24CF5F",
    "83655D23DCA3AD961C62F356208552BB9ED529077096966D",
    "670C354E4ABC9804F1746C08CA18217C32905E462E36CE3B",
    "E39E772C180E86039B2783A2EC07A28FB5C55DF06F4C52C9",
    "DE2BCBF6955817183995497CEA956AE515D2261898FA0510",
    "15728E5A8AAAC42DAD33170D04507A33A85521ABDF1CBA64",
    "ECFB850458DBEF0A8AEA71575D060C7DB3970F85A6E1E4C7",
    "ABF5AE8CDB0933D71E8C94E04A25619DCEE3D2261AD2EE6B",
    "F12FFA06D98A0864D87602733EC86A64521F2B18177B200C",
    "BBE117577A615D6C770988C0BAD946E208E24FA074E5AB31",
    "43DB5BFCE0FD108E4B82D120A93AD2CAFFFFFFFFFFFFFFFF"
);

fn pad_384(b: &[u8]) -> [u8; 384] {
    let mut out = [0u8; 384];
    let len = b.len().min(384);
    out[384 - len..].copy_from_slice(&b[b.len() - len..]);
    out
}

pub struct HapPairSession {
    pub shared_secret: [u8; 64],
}

/// Compute SRP-6a client public key `A` and proof `M1` for HAP `/pair-setup` M3.
pub fn srp_client_step(
    username: &str,
    pin: &str,
    salt: &[u8],
    server_b: &[u8],
) -> Result<(Vec<u8>, Vec<u8>, [u8; 64])> {
    let n = BigUint::parse_bytes(SRP_N_HEX.as_bytes(), 16)
        .context("Invalid SRP N")?;
    let g = BigUint::from(5u32);

    // k = H(PAD(N) | PAD(g))
    let mut h_k = Sha512::new();
    h_k.update(pad_384(&n.to_bytes_be()));
    h_k.update(pad_384(&g.to_bytes_be()));
    let k = BigUint::from_bytes_be(&h_k.finalize());

    let mut a_bytes = [0u8; 32];
    rand::rng().fill_bytes(&mut a_bytes);
    let a = BigUint::from_bytes_be(&a_bytes);
    let big_a = g.modpow(&a, &n);
    let big_a_bytes = pad_384(&big_a.to_bytes_be()).to_vec();

    let big_b = BigUint::from_bytes_be(server_b);
    if &big_b % &n == BigUint::from(0u32) {
        bail!("Invalid SRP server public key B");
    }

    // u = H(PAD(A) | PAD(B))
    let mut h_u = Sha512::new();
    h_u.update(&big_a_bytes);
    h_u.update(pad_384(server_b));
    let u = BigUint::from_bytes_be(&h_u.finalize());

    // x = H(salt | H(username | ":" | pin))
    let mut inner = Sha512::new();
    inner.update(username.as_bytes());
    inner.update(b":");
    inner.update(pin.as_bytes());
    let inner_hash = inner.finalize();

    let mut h_x = Sha512::new();
    h_x.update(salt);
    h_x.update(inner_hash);
    let x = BigUint::from_bytes_be(&h_x.finalize());

    // S = (B - k * g^x) ^ (a + u * x) mod N
    let kgx = (&k * g.modpow(&x, &n)) % &n;
    let base = if big_b >= kgx {
        (&big_b - &kgx) % &n
    } else {
        (&n + &big_b - &kgx) % &n
    };
    let exp = &a + &u * &x;
    let s = base.modpow(&exp, &n);
    let s_pad = pad_384(&s.to_bytes_be());

    let k_session: [u8; 64] = Sha512::digest(s_pad).into();

    // M1 = H(H(N) xor H(g) | H(username) | salt | A | B | K)
    let h_n = Sha512::digest(n.to_bytes_be());
    let h_g = Sha512::digest(g.to_bytes_be());
    let mut hn_xor_hg = [0u8; 64];
    for i in 0..64 {
        hn_xor_hg[i] = h_n[i] ^ h_g[i];
    }
    let h_user = Sha512::digest(username.as_bytes());

    let mut h_m1 = Sha512::new();
    h_m1.update(hn_xor_hg);
    h_m1.update(h_user);
    h_m1.update(salt);
    h_m1.update(&big_a_bytes);
    h_m1.update(pad_384(server_b));
    h_m1.update(k_session);
    let m1 = h_m1.finalize().to_vec();

    Ok((big_a_bytes, m1, k_session))
}

/// Derive a 32-byte HKDF-SHA512 key.
pub fn hkdf_sha512_32(ikm: &[u8], salt: &[u8], info: &[u8]) -> Result<[u8; 32]> {
    let hk = Hkdf::<Sha512>::new(Some(salt), ikm);
    let mut okm = [0u8; 32];
    hk.expand(info, &mut okm)
        .map_err(|_| anyhow::anyhow!("HKDF expand failed"))?;
    Ok(okm)
}

/// Encrypt a HAP TLV payload with ChaCha20-Poly1305 using a 64-bit nonce suffix.
pub fn hap_encrypt(key: &[u8; 32], nonce_str: &[u8; 12], aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    let cipher = ChaCha20Poly1305::new(key.into());
    let nonce = Nonce::try_from(&nonce_str[..])
        .map_err(|_| anyhow::anyhow!("Invalid HAP nonce"))?;
    cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| anyhow::anyhow!("HAP ChaCha20-Poly1305 encrypt failed"))
}

pub fn hap_decrypt(key: &[u8; 32], nonce_str: &[u8; 12], aad: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>> {
    let cipher = ChaCha20Poly1305::new(key.into());
    let nonce = Nonce::try_from(&nonce_str[..])
        .map_err(|_| anyhow::anyhow!("Invalid HAP nonce"))?;
    cipher
        .decrypt(
            &nonce,
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| anyhow::anyhow!("HAP ChaCha20-Poly1305 decrypt failed"))
}

/// Build an ephemeral X25519 + Ed25519 `/pair-verify` M1 & M3 helper.
pub fn new_verify_keys() -> (EphemeralSecret, PublicKey, SigningKey) {
    let mut rng = rand::rng();
    let eph_sk = EphemeralSecret::random_from_rng(&mut rng);
    let eph_pk = PublicKey::from(&eph_sk);
    let mut sk_bytes = [0u8; 32];
    rng.fill_bytes(&mut sk_bytes);
    let id_sk = SigningKey::from_bytes(&sk_bytes);
    (eph_sk, eph_pk, id_sk)
}

pub fn sign_verify_m3(id_sk: &SigningKey, client_pk: &[u8], server_pk: &[u8]) -> Vec<u8> {
    let mut msg = Vec::with_capacity(client_pk.len() + 14 + server_pk.len());
    msg.extend_from_slice(client_pk);
    msg.extend_from_slice(b"karsten-airplay");
    msg.extend_from_slice(server_pk);
    let sig: Signature = id_sk.sign(&msg);
    sig.to_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tlv8_roundtrip() {
        let big = vec![0xABu8; 300];
        let encoded = encode_tlv8(&[(TLV_STATE, &[0x01]), (TLV_PUBLIC_KEY, &big)]);
        let decoded = decode_tlv8(&encoded).unwrap();
        assert_eq!(tlv_find(&decoded, TLV_STATE), Some(&[0x01][..]));
        assert_eq!(tlv_find(&decoded, TLV_PUBLIC_KEY), Some(big.as_slice()));
    }
}
