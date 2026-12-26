use crate::{options::CallbackArg1, AuthError};

const BASE64_URL_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

#[derive(Clone, Default)]
pub struct Auth {
    pub jwt: Option<String>,
    pub nkey: Option<String>,
    pub(crate) signature_callback: Option<CallbackArg1<String, Result<String, AuthError>>>,
    pub signature: Option<Vec<u8>>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub token: Option<String>,
}

impl Auth {
    pub fn new() -> Auth {
        Auth::default()
    }
}

/// Encodes `input` using RFC 4648 URL-safe base64 without padding (`URL_SAFE_NO_PAD`).
pub(crate) fn encode_base64_url_nopad(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3).saturating_mul(4));
    let (chunks, remainder) = input.as_chunks::<3>();
    for chunk in chunks {
        let n = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | (chunk[2] as u32);
        out.push(BASE64_URL_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
        out.push(BASE64_URL_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
        out.push(BASE64_URL_ALPHABET[((n >> 6) & 0x3F) as usize] as char);
        out.push(BASE64_URL_ALPHABET[(n & 0x3F) as usize] as char);
    }
    match remainder {
        [a] => {
            let n = (*a as u32) << 16;
            out.push(BASE64_URL_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
            out.push(BASE64_URL_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
        }
        [a, b] => {
            let n = ((*a as u32) << 16) | ((*b as u32) << 8);
            out.push(BASE64_URL_ALPHABET[((n >> 18) & 0x3F) as usize] as char);
            out.push(BASE64_URL_ALPHABET[((n >> 12) & 0x3F) as usize] as char);
            out.push(BASE64_URL_ALPHABET[((n >> 6) & 0x3F) as usize] as char);
        }
        _ => {}
    }
    out
}

#[cfg(test)]
mod tests {
    use super::encode_base64_url_nopad;

    #[test]
    fn encodes_rfc4648_vectors_and_url_safe_alphabet() {
        assert_eq!(encode_base64_url_nopad(b""), "");
        assert_eq!(encode_base64_url_nopad(b"f"), "Zg");
        assert_eq!(encode_base64_url_nopad(b"fo"), "Zm8");
        assert_eq!(encode_base64_url_nopad(b"foo"), "Zm9v");
        assert_eq!(encode_base64_url_nopad(b"foob"), "Zm9vYg");
        assert_eq!(encode_base64_url_nopad(b"fooba"), "Zm9vYmE");
        assert_eq!(encode_base64_url_nopad(b"foobar"), "Zm9vYmFy");
        assert_eq!(encode_base64_url_nopad(&[0xfb, 0xff, 0xfe]), "-__-");
    }

    #[cfg(feature = "jetstream")]
    #[test]
    fn matches_base64_crate_for_all_lengths_up_to_128() {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::engine::Engine;

        for len in 0..=128usize {
            let bytes: Vec<u8> = (0..len)
                .map(|i| (i.wrapping_mul(37) ^ 0xA5) as u8)
                .collect();
            assert_eq!(
                encode_base64_url_nopad(&bytes),
                URL_SAFE_NO_PAD.encode(&bytes)
            );
        }
    }
}
