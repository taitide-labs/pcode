use std::fmt::Write as _;

const UTF8_BOM: char = '\u{FEFF}';
const DIFF_CONTEXT_LINES: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LineEnding {
    Lf,
    Crlf,
}

pub(crate) fn strip_bom(content: &str) -> (bool, &str) {
    match content.strip_prefix(UTF8_BOM) {
        Some(rest) => (true, rest),
        None => (false, content),
    }
}

pub(crate) fn detect_line_ending(content: &str) -> LineEnding {
    let lf_idx = content.find('\n');
    let crlf_idx = content.find("\r\n");
    match (crlf_idx, lf_idx) {
        (Some(crlf), Some(lf)) if crlf < lf => LineEnding::Crlf,
        _ => LineEnding::Lf,
    }
}

pub(crate) fn normalize_to_lf(input: &str) -> String {
    input.replace("\r\n", "\n").replace('\r', "\n")
}

pub(crate) fn normalize_to_crlf(input: &str) -> String {
    let lf = normalize_to_lf(input);
    lf.replace('\n', "\r\n")
}

pub(crate) fn restore_line_ending(input: &str, ending: LineEnding) -> String {
    match ending {
        LineEnding::Crlf => normalize_to_crlf(input),
        LineEnding::Lf => input.to_owned(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiffResult {
    pub(crate) unified: String,
    pub(crate) first_changed_line: Option<usize>,
}

pub(crate) fn generate_unified_diff(path: &str, old_text: &str, new_text: &str) -> DiffResult {
    let old_lf = normalize_to_lf(old_text);
    let new_lf = normalize_to_lf(new_text);
    let old_lines: Vec<&str> = old_lf.lines().collect();
    let new_lines: Vec<&str> = new_lf.lines().collect();

    let mut prefix = 0_usize;
    while prefix < old_lines.len()
        && prefix < new_lines.len()
        && old_lines.get(prefix) == new_lines.get(prefix)
    {
        prefix = prefix.saturating_add(1);
    }

    if prefix == old_lines.len() && prefix == new_lines.len() {
        return DiffResult {
            unified: String::new(),
            first_changed_line: None,
        };
    }

    let mut old_end = old_lines.len();
    let mut new_end = new_lines.len();
    while old_end > prefix
        && new_end > prefix
        && old_lines.get(old_end.saturating_sub(1)) == new_lines.get(new_end.saturating_sub(1))
    {
        old_end = old_end.saturating_sub(1);
        new_end = new_end.saturating_sub(1);
    }

    let hunk_start = prefix.saturating_sub(DIFF_CONTEXT_LINES);
    let old_hunk_end = old_end
        .saturating_add(DIFF_CONTEXT_LINES)
        .min(old_lines.len());
    let new_hunk_end = new_end
        .saturating_add(DIFF_CONTEXT_LINES)
        .min(new_lines.len());

    let old_count = old_hunk_end.saturating_sub(hunk_start);
    let new_count = new_hunk_end.saturating_sub(hunk_start);
    let old_start_1 = hunk_start.saturating_add(1);
    let new_start_1 = hunk_start.saturating_add(1);

    let mut out = String::new();
    let _ignored = writeln!(out, "--- a/{path}");
    let _ignored = writeln!(out, "+++ b/{path}");
    let _ignored = writeln!(
        out,
        "@@ -{old_start_1},{old_count} +{new_start_1},{new_count} @@"
    );

    for line in old_lines.get(hunk_start..prefix).unwrap_or_default() {
        let _ignored = writeln!(out, " {line}");
    }
    for line in old_lines.get(prefix..old_end).unwrap_or_default() {
        let _ignored = writeln!(out, "-{line}");
    }
    for line in new_lines.get(prefix..new_end).unwrap_or_default() {
        let _ignored = writeln!(out, "+{line}");
    }
    for line in old_lines.get(old_end..old_hunk_end).unwrap_or_default() {
        let _ignored = writeln!(out, " {line}");
    }

    DiffResult {
        unified: out,
        first_changed_line: Some(prefix.saturating_add(1)),
    }
}
