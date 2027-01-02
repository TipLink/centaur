use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("JSON error: {}", json_error_diagnostic(.0))]
    Json(#[from] serde_json::Error),
}

/// Longest error text sent to a client, in characters.
const MAX_CLIENT_MESSAGE_CHARS: usize = 512;
/// How much of a longer message's end is kept: an error often names its cause
/// last (an exit status, what a command expected).
const CLIENT_MESSAGE_TAIL_CHARS: usize = 96;
const TRUNCATION_MARK: &str = " ... (truncated) ... ";

/// What a JSON error may say outside this process: its kind and position.
/// `serde_json`'s own text quotes the value it rejected (`invalid type: string
/// "<the whole value>", expected ...`), and that value is harness output or
/// user input: a prompt, a file, a secret. No character of it is copied here,
/// so nothing downstream (the wire, the stored turn error, telemetry, the
/// reply shown to the user) can carry it, however the text is cut later.
pub fn json_error_diagnostic(error: &serde_json::Error) -> String {
    use serde_json::error::Category;

    let kind = match error.classify() {
        Category::Io => "I/O failure",
        Category::Syntax => "invalid syntax",
        Category::Data => "invalid data",
        Category::Eof => "unexpected end of input",
    };
    // A value that was not parsed from text has no position.
    if error.line() == 0 {
        kind.to_string()
    } else {
        format!("{kind} at line {}, column {}", error.line(), error.column())
    }
}

/// Bounds an error message on its way to a client. An error can quote what it
/// failed on (a harness's stderr, the text of its own error result), which
/// would otherwise put that whole payload in the turn's error, and from there
/// in the execution record and in front of the user.
pub fn bounded_message(message: &str) -> String {
    if message.chars().nth(MAX_CLIENT_MESSAGE_CHARS).is_none() {
        return message.to_string();
    }
    let head_chars = MAX_CLIENT_MESSAGE_CHARS - CLIENT_MESSAGE_TAIL_CHARS - TRUNCATION_MARK.len();
    let mut boundaries = message.char_indices().map(|(index, _)| index);
    let head_end = boundaries.nth(head_chars).unwrap_or(message.len());
    let tail_start = boundaries
        .nth_back(CLIENT_MESSAGE_TAIL_CHARS - 1)
        .unwrap_or(head_end);
    format!(
        "{}{TRUNCATION_MARK}{}",
        &message[..head_end],
        &message[tail_start..]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_within_the_bound_are_unchanged() {
        for message in [
            String::new(),
            "boom".to_string(),
            "é".repeat(MAX_CLIENT_MESSAGE_CHARS),
        ] {
            assert_eq!(bounded_message(&message), message);
        }
    }

    #[test]
    fn long_messages_keep_their_start_and_end_on_character_boundaries() {
        // Multi-byte characters put every cut inside a character if cuts
        // were made on bytes.
        let message = format!("start {} end", "日本語🙂".repeat(5_000));
        let bounded = bounded_message(&message);

        assert_eq!(bounded.chars().count(), MAX_CLIENT_MESSAGE_CHARS);
        assert!(bounded.starts_with("start 日本語🙂"));
        assert!(bounded.contains(TRUNCATION_MARK));
        assert!(bounded.ends_with("日本語🙂 end"));
        assert_eq!(
            bounded_message(&"x".repeat(MAX_CLIENT_MESSAGE_CHARS + 1))
                .chars()
                .count(),
            MAX_CLIENT_MESSAGE_CHARS
        );
    }

    #[test]
    fn wire_errors_do_not_quote_rejected_values() {
        let source = serde_json::from_value::<u64>(serde_json::json!("private text")).unwrap_err();
        assert_eq!(Error::from(source).to_string(), "JSON error: invalid data");
    }
}
