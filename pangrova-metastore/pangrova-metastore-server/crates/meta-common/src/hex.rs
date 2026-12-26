//! Lowercase ASCII with two digits per byte, preserving leading zeros.
pub fn encode_lower(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_original_byte_spelling_for_every_octet() {
        assert_eq!(encode_lower(&[]), "");
        assert_eq!(encode_lower(&[0, 1, 0x0a, 0xb0, 0xff]), "00010ab0ff");
        let bytes: Vec<_> = (0..=u8::MAX).collect();
        let expected: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(encode_lower(&bytes), expected);
    }
}
