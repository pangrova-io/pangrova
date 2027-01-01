//! SHA-256 of already selected bytes. Incremental encoders keep their
//! original framing and streaming implementation in their own domain.
use sha2::{Digest, Sha256};

pub type Sha256Digest = [u8; 32];

pub fn sha256(bytes: &[u8]) -> Sha256Digest {
    Sha256::digest(bytes).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hex::encode_lower;

    #[test]
    fn hashes_only_the_caller_supplied_bytes() {
        assert_eq!(
            encode_lower(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            encode_lower(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let bytes: Vec<_> = (0..=255).collect();
        assert_eq!(
            encode_lower(&sha256(&bytes)),
            "40aff2e9d2d8922e47afd4648e6967497158785fbd1da870e7110266bf944880"
        );
    }

    #[test]
    fn agrees_with_incremental_callers_at_padding_and_page_boundaries() {
        let data = [0x5a; 4097];
        for n in [1, 31, 32, 33, 55, 56, 63, 64, 65, 4095, 4096, 4097] {
            let mut encoder = Sha256::new();
            for part in data[..n].chunks(17) {
                encoder.update(part);
            }
            assert_eq!(sha256(&data[..n]), Sha256Digest::from(encoder.finalize()));
        }
    }
}
