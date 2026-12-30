//! Formats an approved email body. The approver reads the source, so everything
//! outside this small syntax stays literal and nothing in it can be hidden.

/// The HTML for `body`, or `None` when it has no formatting. Supports `**bold**`,
/// `[text](https://…)`, and `- ` or `1. ` lists nested by indentation. Indented text
/// under a list item stays in that item.
pub fn render(body: &str) -> Option<String> {
    let mut formatted = false;
    let mut html = String::from("<div>");
    // The indent and tag of each open list. Its last item stays open for what it contains.
    let mut lists: Vec<(usize, &str)> = Vec::new();
    let (mut text_open, mut blanks) = (false, 0);
    for line in body.lines() {
        let text = line.trim_start_matches([' ', '\t']);
        if text.trim().is_empty() {
            blanks += 1;
            continue;
        }
        let indent = line[..line.len() - text.len()]
            .chars()
            .map(|c| if c == '\t' { 4 } else { 1 })
            .sum();
        if let Some((number, item)) = list_item(text) {
            formatted = true;
            text_open = false;
            let tag = if number.is_some() { "ol" } else { "ul" };
            while lists.len() > 1 && lists.last().is_some_and(|&(open, _)| indent < open) {
                close(&mut html, &mut lists);
            }
            match lists.last_mut() {
                Some((open, same)) if indent <= *open && *same == tag => {
                    *open = indent;
                    html.push_str("</li>");
                }
                last => {
                    if last.is_some_and(|(open, _)| indent <= *open) {
                        close(&mut html, &mut lists);
                    }
                    html.push_str(&format!("<{tag}>"));
                    lists.push((indent, tag));
                }
            }
            // The number the approver read is the number the recipient sees.
            html.push_str(
                &number.map_or_else(|| "<li>".to_owned(), |n| format!("<li value=\"{n}\">")),
            );
            inline(item, &mut html, &mut formatted);
        } else {
            let in_list = !lists.is_empty();
            while lists.last().is_some_and(|&(open, _)| indent <= open) {
                close(&mut html, &mut lists);
            }
            if !lists.is_empty() {
                html.push_str(&"<br>".repeat(blanks + 1));
                inline(text, &mut html, &mut formatted);
            } else {
                // A list already leaves a gap of one line after it.
                let gap = if in_list {
                    blanks.saturating_sub(1)
                } else {
                    blanks
                };
                html.push_str(&"<br>".repeat(gap + usize::from(text_open)));
                inline(line, &mut html, &mut formatted);
                text_open = true;
            }
        }
        blanks = 0;
    }
    while !lists.is_empty() {
        close(&mut html, &mut lists);
    }
    html.push_str("</div>");
    formatted.then_some(html)
}

fn close(html: &mut String, lists: &mut Vec<(usize, &str)>) {
    if let Some((_, tag)) = lists.pop() {
        html.push_str(&format!("</li></{tag}>"));
    }
}

fn list_item(text: &str) -> Option<(Option<u16>, &str)> {
    let (marker, item) = text.split_once([' ', '\t'])?;
    let item = item.trim();
    if item.is_empty() {
        return None;
    }
    if marker == "-" {
        return Some((None, item));
    }
    let digits = marker.strip_suffix('.')?;
    let plain = (1..=3).contains(&digits.len()) && digits.bytes().all(|b| b.is_ascii_digit());
    Some((Some(digits.parse().ok().filter(|_| plain)?), item))
}

fn inline(mut text: &str, html: &mut String, formatted: &mut bool) {
    while let Some(at) = text.find(['*', '[']) {
        escape(&text[..at], html);
        text = &text[at..];
        if let Some((bold, rest)) = bold(text) {
            *formatted = true;
            html.push_str("<strong>");
            inline(bold, html, formatted);
            html.push_str("</strong>");
            text = rest;
        } else if let Some((label, url, rest)) = link(text) {
            *formatted = true;
            html.push_str("<a href=\"");
            escape(url, html);
            html.push_str("\">");
            inline(label, html, formatted);
            html.push_str("</a>");
            text = rest;
        } else {
            let literal = stars(text).max(1);
            escape(&text[..literal], html);
            text = &text[literal..];
        }
    }
    escape(text, html);
}

fn stars(text: &str) -> usize {
    text.len() - text.trim_start_matches('*').len()
}

/// Only runs of exactly two asterisks mark bold, so a masked number such as
/// `****1234` or `**-**-1234` stays as typed.
fn bold(text: &str) -> Option<(&str, &str)> {
    if stars(text) != 2 {
        return None;
    }
    let text = &text[2..];
    let mut end = 0;
    loop {
        end += text[end..].find('*')?;
        match stars(&text[end..]) {
            2 => break,
            run => end += run,
        }
    }
    let bold = &text[..end];
    (bold.trim() == bold && bold.contains(char::is_alphanumeric)).then(|| (bold, &text[end + 2..]))
}

fn link(text: &str) -> Option<(&str, &str, &str)> {
    let (label, rest) = text.strip_prefix('[')?.split_once("](")?;
    // The URL ends at the first parenthesis it did not open itself.
    let mut depth = 0;
    let end = rest.find(|c| {
        depth += match c {
            '(' => 1,
            ')' => -1,
            _ => 0,
        };
        depth < 0
    })?;
    let url = &rest[..end];
    let safe = url.strip_prefix("https://").is_some_and(|u| !u.is_empty())
        && url
            .bytes()
            .all(|b| b.is_ascii_graphic() && !b"\"<>\\`".contains(&b));
    (safe && !label.trim().is_empty() && !label.contains(['[', ']']))
        .then(|| (label, url, &rest[end + 1..]))
}

fn escape(text: &str, html: &mut String) {
    for c in text.chars() {
        match c {
            '&' => html.push_str("&amp;"),
            '<' => html.push_str("&lt;"),
            '>' => html.push_str("&gt;"),
            '"' => html.push_str("&quot;"),
            c => html.push(c),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_a_nested_request() {
        let body = "Hi Alex,\n\nPlease provide:\n\n1. **Bank statements** for <May>\n   - PDF only\n   - All pages\n\n2. The [identity check](https://example.org/v?a=1&b=2)\n\nBest regards,\nThe team";
        assert_eq!(
            render(body).unwrap(),
            "<div>Hi Alex,<br><br>Please provide:<ol><li value=\"1\"><strong>Bank statements</strong> for &lt;May&gt;\
             <ul><li>PDF only</li><li>All pages</li></ul></li>\
             <li value=\"2\">The <a href=\"https://example.org/v?a=1&amp;b=2\">identity check</a></li></ol>\
             Best regards,<br>The team</div>"
        );
    }

    #[test]
    fn keeps_what_the_approver_reads() {
        for (body, html) in [
            (
                "1. **Docs**\n\n   Please include:\n\n   1. Passport\n   2. Visa\n\n2. ID",
                "<ol><li value=\"1\"><strong>Docs</strong><br><br>Please include:<ol><li value=\"1\">Passport</li>\
                 <li value=\"2\">Visa</li></ol></li><li value=\"2\">ID</li></ol>",
            ),
            (
                "1.\tBank\n\t- PDF\n   for May\n2. ID",
                "<ol><li value=\"1\">Bank<ul><li>PDF</li></ul><br>for May</li><li value=\"2\">ID</li></ol>",
            ),
            (
                "  1. A\n2. B\n  - c",
                "<ol><li value=\"1\">A</li><li value=\"2\">B<ul><li>c</li></ul></li></ol>",
            ),
            (
                "[**Form**](https://example.org/a_(b)) (x)",
                "<a href=\"https://example.org/a_(b)\"><strong>Form</strong></a> (x)",
            ),
        ] {
            assert_eq!(render(body).unwrap(), format!("<div>{html}</div>"));
        }
    }

    #[test]
    fn anything_else_stays_literal() {
        for plain in [
            "Hello\n\nsecond <b>line</b> & more",
            "2 * 3 ** 4, a*b, ** open",
            "[x](http://example.org) [x](javascript:alert) [ ](https://example.org) [a](https://)",
            "[x](https://example.org/\"onclick=a) [x](https://example.org/a b)",
            "Visa (****1234) and card (****5678), ****-****-1234, **-**-1234",
            "[x](https://example.org/a_(b",
            "-no space, 1.5 million, 2026. A year, -- \nSignature",
        ] {
            assert_eq!(render(plain), None, "{plain}");
        }
        assert_eq!(
            render("**<img src=x>** [<i>](https://example.org) &#8203;").unwrap(),
            "<div><strong>&lt;img src=x&gt;</strong> <a href=\"https://example.org\">&lt;i&gt;</a> &amp;#8203;</div>"
        );
    }

    #[test]
    fn list_changes_stay_balanced() {
        for body in [
            "- a\n1. b\n- c",
            "  - a\n- b\n    - c\n  1. d\ntext\n- e",
            "- a\n\ntext\n\n- b",
        ] {
            let html = render(body).unwrap();
            for tag in ["ul", "ol", "li", "div"] {
                let opened = html.matches(&format!("<{tag}")).count();
                assert_eq!(opened, html.matches(&format!("</{tag}>")).count(), "{html}");
            }
        }
    }
}
