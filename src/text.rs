// SPDX-License-Identifier: AGPL-3.0-or-later
//! Message text handling: reply fallbacks, normalisation, captcha codes, templates.

use unicode_normalization::UnicodeNormalization;

/// Characters a code is drawn from: no 0/O, 1/I/L, so it can be read and typed.
const CODE_ALPHABET: &[u8] = b"ABCDEFGHJKMNPQRSTUVWXYZ23456789";
pub const CODE_LEN: usize = 6;

/// A fresh code from the OS CSPRNG, with rejection sampling (no modulo bias).
pub fn new_code() -> Result<String, getrandom::Error> {
    // The largest multiple of the alphabet size that fits in a byte.
    let n = CODE_ALPHABET.len();
    let limit = 256 - (256 % n);
    let mut out = String::with_capacity(CODE_LEN);
    let mut buf = [0u8; 32];
    while out.len() < CODE_LEN {
        getrandom::fill(&mut buf)?;
        for &b in &buf {
            if usize::from(b) < limit {
                out.push(char::from(CODE_ALPHABET[usize::from(b) % n]));
                if out.len() == CODE_LEN {
                    break;
                }
            }
        }
    }
    Ok(out)
}

/// Remove a reply fallback (`> ` quoted lines then a blank line) from the start of a
/// body. Without this, replying to the challenge would quote the code and pass.
pub fn strip_reply_fallback(body: &str) -> &str {
    if !body.starts_with('>') {
        return body;
    }
    let matrix_prefix = body.starts_with("> <@") || body.starts_with("> * <@");
    let mut rest = body;
    loop {
        match rest.split_once('\n') {
            Some((line, tail)) if line.starts_with('>') => rest = tail,
            Some((line, tail)) if line.trim().is_empty() => {
                let trimmed = tail.trim_matches(|c: char| c == '\r' || c == '\n');
                return if trimmed.is_empty() { "" } else { tail };
            }
            // Standard Matrix `<@user>` fallback without a blank line.
            None if matrix_prefix && rest.starts_with('>') => return "",
            _ if matrix_prefix => return rest,
            _ => return body,
        }
    }
}

fn is_invisible(c: char) -> bool {
    c.is_control()
        || matches!(c, '\u{200B}'..='\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2060}'..='\u{2064}' | '\u{FEFF}')
}

fn is_edge_punct(c: char) -> bool {
    matches!(
        c,
        '"' | '\'' | '`' | '\u{201C}' | '\u{201D}' | '\u{2018}' | '\u{2019}' | '.' | '!' | '?' | ',' | ':' | ';'
    )
}

/// Lowercase, drop invisible characters, collapse whitespace, trim quotes and end
/// punctuation. Phrase checks compare these forms.
pub fn normalize(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut space = false;
    for c in s.nfkc().filter(|c| !is_invisible(*c) || c.is_whitespace()) {
        if c.is_whitespace() {
            space = !out.is_empty();
            continue;
        }
        if space {
            out.push(' ');
            space = false;
        }
        out.extend(c.to_lowercase());
    }
    out.trim_matches(|c: char| is_edge_punct(c) || c.is_whitespace()).to_owned()
}

/// Does `body` (already reply-stripped) answer the phrase?
pub fn matches_phrase(body: &str, phrase: &str) -> bool {
    let want = normalize(phrase);
    !want.is_empty() && normalize(body) == want
}

/// Does `body` (already reply-stripped) contain the code as a word? Case-insensitive.
pub fn matches_code(body: &str, code: &str) -> bool {
    if code.is_empty() {
        return false;
    }
    let body_norm: String = body.nfkc().collect();
    let code_norm: String = code.nfkc().collect();
    body_norm
        .split(|c: char| c.is_whitespace())
        .map(|w| w.trim_matches(|c: char| !c.is_ascii_alphanumeric()))
        .any(|w| w.eq_ignore_ascii_case(&code_norm))
}

/// Fill a notice template. `{user}`, `{code}`, `{timeout}` (or `{time}`), `{phrase}`, `{count}`.
pub fn render(template: &str, user: &str, code: &str, timeout: &str, phrase: &str, count: u32) -> String {
    // One pass, so a value that contains `{code}` is not expanded again.
    let mut out = String::with_capacity(template.len() + 64);
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let after = &rest[start..];
        let Some(end) = after.find('}') else {
            out.push_str(after);
            return out;
        };
        match &after[1..end] {
            "user" => out.push_str(user),
            "code" => out.push_str(code),
            "timeout" | "time" => out.push_str(timeout),
            "phrase" => out.push_str(phrase),
            "count" => out.push_str(&count.to_string()),
            _ => out.push_str(&after[..=end]),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

/// Replace `{user}` and nothing else, in one pass: a user ID cannot expand again.
pub fn render_user(template: &str, user: &str) -> String {
    template.split("{user}").collect::<Vec<_>>().join(user)
}

/// Bound a string to `max` bytes at a char boundary.
pub fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_well_formed_and_vary() {
        let a = new_code().unwrap();
        let b = new_code().unwrap();
        assert_eq!(a.len(), CODE_LEN);
        assert!(a.bytes().all(|c| CODE_ALPHABET.contains(&c)));
        // 31^6 values; a collision here means the RNG is broken.
        assert_ne!(a, b);
    }

    #[test]
    fn reply_fallback_is_stripped() {
        let body = "> <@bot:x> @u:x: reply with ABC123\n> more\n\nhello";
        assert_eq!(strip_reply_fallback(body), "hello");
        assert_eq!(strip_reply_fallback("> only quote"), "> only quote");
        assert_eq!(strip_reply_fallback("plain"), "plain");
        assert_eq!(strip_reply_fallback("> <@bot:x> quote\nno blank"), "no blank");
        assert_eq!(strip_reply_fallback("> * <@bot:x> emote\n\nhello"), "hello");
        assert_eq!(strip_reply_fallback("> I agree"), "> I agree");
        assert_eq!(strip_reply_fallback("> line 1\n> line 2"), "> line 1\n> line 2");
        assert_eq!(strip_reply_fallback("> <@bot:example.org> msg\n\nI agree"), "I agree");
        assert_eq!(strip_reply_fallback("> Alice: ABC123\n\n"), "");
        assert_eq!(strip_reply_fallback("> Alice: ABC123\n\nhi"), "hi");
    }

    #[test]
    fn replying_to_the_challenge_does_not_pass() {
        let body = "> <@bot:x> @u:x: reply with the code ABC123\n\nok";
        assert!(!matches_code(strip_reply_fallback(body), "ABC123"));
        assert_eq!(strip_reply_fallback("> <@bot:x> code ABC\n\n"), "");
        assert_eq!(strip_reply_fallback("> <@bot:x> code ABC\n"), "");
        assert_eq!(strip_reply_fallback("> <@bot:x> code ABC"), "");
        assert!(!matches_code(strip_reply_fallback("> <@bot:x> code ABC\n\n"), "ABC"));
    }

    #[test]
    fn phrase_normalisation() {
        assert!(matches_phrase("  I Agree  to the\u{200B} rules! ", "i agree to the rules"));
        assert!(matches_phrase("\"I agree to the rules.\"", "I agree to the rules"));
        assert!(!matches_phrase("I agree", "I agree to the rules"));
        assert!(!matches_phrase("anything", "  "));
    }

    #[test]
    fn code_matching() {
        assert!(matches_code("abc123", "ABC123"));
        assert!(matches_code("my code is ABC123.", "ABC123"));
        assert!(!matches_code("ABC1234", "ABC123"));
        assert!(!matches_code("xABC123", "ABC123"));
        assert!(!matches_code("", "ABC123"));
        assert!(!matches_code("x", ""));
    }

    #[test]
    fn template_single_pass() {
        let out = render("{user}: send {code} in {timeout} {nope} {count}", "{code}", "K", "1m", "", 3);
        assert_eq!(out, "{code}: send K in 1m {nope} 3");
        assert_eq!(render("trailing {", "", "", "", "", 0), "trailing {");
    }

    #[test]
    fn render_user_fills_only_the_user() {
        assert_eq!(
            render_user("hi {user}, {code} {time} {user}", "@{user}:x"),
            "hi @{user}:x, {code} {time} @{user}:x"
        );
        assert_eq!(render_user("none", "@u:x"), "none");
    }

    #[test]
    fn truncate_at_boundary() {
        assert_eq!(truncate("héllo", 2), "h");
        assert_eq!(truncate("abc", 10), "abc");
    }

    #[test]
    fn unicode_normalization() {
        assert!(matches_phrase("caf\u{0065}\u{0301}", "caf\u{00e9}"));
        assert!(matches_phrase("Ａｌｐｈａ", "alpha"));
        assert!(matches_phrase("ﬁle", "file"));
        assert!(matches_code("Your code is ＸＹＺ９", "XYZ9"));
        assert!(matches_code("code: ２３４５６７", "234567"));
        assert!(matches_code("ＸＹＺ９", "ＸＹＺ９"));
        assert!(!matches_code("Your code is ＸＹＺ８", "XYZ9"));
    }
}
