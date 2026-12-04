use std::sync::OnceLock;

fn reveal_pii() -> bool {
    static REVEAL_PII_CACHE: OnceLock<bool> = OnceLock::new();

    *REVEAL_PII_CACHE.get_or_init(|| {
        std::env::var("REVEAL_PII")
            .map(|v| {
                let val = v.to_lowercase();
                val == "true" || val == "1"
            })
            .unwrap_or(false)
    })
}

/// Masks a string (like an address) showing only start and end characters.
/// If REVEAL_PII is true, returns the original string.
pub fn mask_string(s: &str) -> String {
    if reveal_pii() {
        return s.to_string();
    }

    let char_count = s.chars().count();
    if char_count <= 12 {
        return "***".to_string();
    }

    let prefix: String = s.chars().take(6).collect();
    let suffix: String = s.chars().skip(char_count - 6).collect();
    format!("{}...{}", prefix, suffix)
}

/// Returns a redacted placeholder for amounts.
/// If REVEAL_PII is true, returns the actual amount.
pub fn mask_amount(amount: i64) -> String {
    if reveal_pii() {
        return amount.to_string();
    }

    "<REDACTED>".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_multibyte_utf8_and_emoji_strings_without_panicking() {
        let short_emoji = "🐢🌊🔥🍀"; // 16 UTF-8 bytes, 4 chars (<= 12 chars)
        assert_eq!(mask_string(short_emoji), "***");

        let long_emoji = "🐢🌊🔥🍀🎯🚀🦀🔒💎⚡🌟🧭🪐"; // 52 UTF-8 bytes, 13 chars (> 12 chars)
        assert_eq!(mask_string(long_emoji), "🐢🌊🔥🍀🎯🚀...🔒💎⚡🌟🧭🪐");
    }
}
