pub(crate) fn numeric_parts(weight: i32, digits: &[i16]) -> Option<(i16, &[i16])> {
    let Some(lead) = digits.iter().position(|&d| d != 0) else {
        return Some((0, &[]));
    };
    let weight = weight.checked_sub(i32::try_from(lead).ok()?)?;
    Some((i16::try_from(weight).ok()?, &digits[lead..]))
}

pub(crate) fn numeric_scale(scale: u16) -> Option<u16> {
    (scale < 1 << 14).then_some(scale)
}

pub fn parse_table(text: &str) -> anyhow::Result<toml::Table> {
    toml::from_str(text).map_err(|err| anyhow::Error::msg(format_parse_error(text, &err)))
}

fn line_col(text: &str, offset: usize) -> (usize, usize) {
    let clamped = text.floor_char_boundary(offset.min(text.len()));
    let prefix = &text[..clamped];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = prefix
        .rsplit_once('\n')
        .map_or(prefix, |(_, tail)| tail)
        .chars()
        .count()
        + 1;
    (line, col)
}

pub(crate) fn format_parse_error(text: &str, err: &toml::de::Error) -> String {
    let msg = err.message().trim().replace('\n', " ");
    let Some(span) = err.span() else {
        return format!("parse: {msg}");
    };
    let (line, col) = line_col(text, span.start);
    format!("parse (line {line}, column {col}): {msg}")
}

pub(crate) fn typed_message(mut error: toml::de::Error) -> String {
    error.set_input(None);
    let rendered = error.to_string();
    let reason = error.message();
    let message = if reason.starts_with("invalid type:") || reason.starts_with("invalid value:") {
        format!(
            "invalid value for the expected type{}",
            &rendered[reason.len()..]
        )
    } else {
        rendered
    };
    message.trim().replace('\n', " ")
}
