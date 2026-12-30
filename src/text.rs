// SPDX-License-Identifier: AGPL-3.0-or-later
//! Message text handling: reply fallbacks, normalisation, captcha codes, templates.

use unicode_normalization::UnicodeNormalization;

/// Characters a code is drawn from: no 0/O, 1/I/L, so it can be read and typed.
const CODE_ALPHABET: &[u8] = b"ABCDEFGHJKMNPQRSTUVWXYZ23456789";
pub const CODE_LEN: usize = 6;

/// The emoji mode `react` can ask for: the name shown in the notice, and the emoji. Names
/// are what the emoji pickers of common clients find.
pub const EMOJI: &[(&str, &str)] = &[
    ("thumbs up", "\u{1F44D}"),
    ("red heart", "\u{2764}"),
    ("party popper", "\u{1F389}"),
    ("rocket", "\u{1F680}"),
    ("eyes", "\u{1F440}"),
    ("fire", "\u{1F525}"),
    ("clapping hands", "\u{1F44F}"),
    ("waving hand", "\u{1F44B}"),
    ("star", "\u{2B50}"),
    ("pizza", "\u{1F355}"),
    ("rainbow", "\u{1F308}"),
    ("robot", "\u{1F916}"),
];

/// `len` picks from `0..n` (`n` at most 256) from the OS CSPRNG, with rejection sampling (no modulo bias).
fn random_picks(n: usize, len: usize) -> Result<Vec<usize>, getrandom::Error> {
    // The largest multiple of `n` that fits in a byte.
    let limit = 256 - (256 % n);
    let mut out = Vec::with_capacity(len);
    let mut buf = [0u8; 32];
    while out.len() < len {
        getrandom::fill(&mut buf)?;
        out.extend(buf.iter().map(|b| usize::from(*b)).filter(|b| *b < limit).map(|b| b % n).take(len - out.len()));
    }
    Ok(out)
}

/// A fresh random code.
pub fn new_code() -> Result<String, getrandom::Error> {
    let picks = random_picks(CODE_ALPHABET.len(), CODE_LEN)?;
    Ok(picks.into_iter().map(|i| char::from(CODE_ALPHABET[i])).collect())
}

/// The name of a random emoji from `EMOJI`.
pub fn new_emoji() -> Result<String, getrandom::Error> {
    Ok(random_picks(EMOJI.len(), 1)?.into_iter().map(|i| EMOJI[i].0).collect())
}

/// An emoji without its variation selector and skin tone, which differ between clients.
fn bare_emoji(s: &str) -> String {
    s.trim().chars().filter(|c| !matches!(c, '\u{FE0F}' | '\u{1F3FB}'..='\u{1F3FF}')).collect()
}

/// The `EMOJI` name for a name (any case) or the emoji itself.
pub fn emoji_name(input: &str) -> Option<&'static str> {
    let bare = bare_emoji(input);
    EMOJI.iter().find(|(name, glyph)| name.eq_ignore_ascii_case(&bare) || *glyph == bare).map(|(name, _)| *name)
}

/// Is the reaction `key` the emoji called `name`?
pub fn matches_emoji(key: &str, name: &str) -> bool {
    EMOJI.iter().any(|(n, glyph)| *n == name && *glyph == bare_emoji(key))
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

/// Single-pass placeholder substitution that skips nested `{` so `{{user}}` expands to `{<user>}`.
fn render_placeholders<'a>(template: &str, lookup: impl Fn(&str) -> Option<std::borrow::Cow<'a, str>>) -> String {
    let mut out = String::with_capacity(template.len() + 64);
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        out.push_str(&rest[..start]);
        let after = &rest[start..];
        let Some(end) = after.find('}') else {
            out.push_str(after);
            return out;
        };
        if let Some(nested) = after[1..end].find('{') {
            out.push_str(&after[..=nested]);
            rest = &after[nested + 1..];
            continue;
        }
        match lookup(&after[1..end]) {
            Some(val) => out.push_str(&val),
            None => out.push_str(&after[..=end]),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

/// Fill a notice template. `{user}`, `{code}` (or `{emoji}`), `{timeout}` (or `{time}`), `{phrase}`, `{count}`.
pub fn render(template: &str, user: &str, code: &str, timeout: &str, phrase: &str, count: u32) -> String {
    use std::borrow::Cow;
    render_placeholders(template, |key| match key {
        "user" => Some(Cow::Borrowed(user)),
        "code" | "emoji" => Some(Cow::Borrowed(code)),
        "timeout" | "time" => Some(Cow::Borrowed(timeout)),
        "phrase" => Some(Cow::Borrowed(phrase)),
        "count" => Some(Cow::Owned(count.to_string())),
        _ => None,
    })
}

/// Replace `{user}` and nothing else, in one pass: a user ID cannot expand again.
pub fn render_user(template: &str, user: &str) -> String {
    template.split("{user}").collect::<Vec<_>>().join(user)
}

/// Replace `{user}` and `{from_room}` in one pass so substituted values cannot expand again.
pub fn render_cross_welcome(template: &str, user: &str, from_room: &str) -> String {
    use std::borrow::Cow;
    render_placeholders(template, |key| match key {
        "user" => Some(Cow::Borrowed(user)),
        "from_room" => Some(Cow::Borrowed(from_room)),
        _ => None,
    })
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
    fn emoji_match_across_clients() {
        assert!(matches_emoji("\u{2764}\u{FE0F}", "red heart") && matches_emoji("\u{2764}", "red heart"));
        assert!(matches_emoji("\u{1F44D}\u{1F3FD}", "thumbs up"));
        assert!(!matches_emoji("\u{1F44E}", "thumbs up") && !matches_emoji("thumbs up", "thumbs up"));
        assert!(!matches_emoji("", "thumbs up") && !matches_emoji("\u{1F680}", "no such name"));
        assert_eq!(emoji_name("Thumbs Up"), Some("thumbs up"));
        assert_eq!(emoji_name("\u{2764}\u{FE0F}"), Some("red heart"));
        assert_eq!((emoji_name("poop"), emoji_name("")), (None, None));
        let picked: std::collections::HashSet<String> = (0..200).map(|_| new_emoji().unwrap()).collect();
        assert!(picked.len() > 1 && picked.iter().all(|n| emoji_name(n) == Some(n)));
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
    fn render_cross_welcome_single_pass() {
        assert_eq!(
            render_cross_welcome("hi {user} from {from_room} {code}", "{from_room}", "{user}"),
            "hi {from_room} from {user} {code}"
        );
        assert_eq!(render_cross_welcome("trailing {", "@u:x", "lobby"), "trailing {");
        assert_eq!(render_cross_welcome("{{user}} {foo{from_room}}", "@u:x", "lobby"), "{@u:x} {foolobby}");
        assert_eq!(render("{{user}} {foo{code}}", "@u:x", "ABCD", "1m", "", 1), "{@u:x} {fooABCD}");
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
