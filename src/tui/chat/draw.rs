//! Text styles, wrapping, and light Markdown for the chat. Colors come from the terminal palette.

use crate::adapters::sanitize_terminal_text;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use serde::{Deserialize, Serialize};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Look {
    #[default]
    ColorDark,
    ColorLight,
    Minimal,
    NoColor,
}

impl Look {
    pub const ALL: [Self; 4] = [
        Self::ColorDark,
        Self::ColorLight,
        Self::Minimal,
        Self::NoColor,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::ColorDark => "Color, dark terminal",
            Self::ColorLight => "Color, light terminal",
            Self::Minimal => "Minimal",
            Self::NoColor => "No color",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Paint {
    pub look: Look,
    pub ascii: bool,
    /// The terminal can show any color, not only its palette.
    pub exact: bool,
}

pub fn exact_colors() -> bool {
    cfg!(windows)
        || std::env::var("COLORTERM").is_ok_and(|v| matches!(v.as_str(), "truecolor" | "24bit"))
}

pub type Row = Line<'static>;

impl Paint {
    fn full(self) -> bool {
        matches!(self.look, Look::ColorDark | Look::ColorLight)
    }

    fn colored(self, color: Color) -> Style {
        match self.look {
            Look::NoColor => Style::default(),
            _ => Style::default().fg(color),
        }
    }

    pub fn dim(self) -> Style {
        Style::default().add_modifier(Modifier::DIM)
    }

    pub fn bold(self) -> Style {
        Style::default().add_modifier(Modifier::BOLD)
    }

    pub fn accent(self) -> Style {
        if self.full() {
            Style::default().fg(Color::Cyan)
        } else {
            Style::default()
        }
    }

    /// The mascot and the name. Everything else keeps the accent color.
    pub fn brand(self) -> Style {
        self.shade((0x00ff_6029, 202), (0x00ce_400a, 166))
            .map_or_else(Style::default, |c| Style::default().fg(c))
    }

    pub fn ok(self) -> Style {
        self.colored(Color::Green)
    }

    pub fn error(self) -> Style {
        self.colored(Color::Red)
    }

    pub fn warn(self) -> Style {
        if self.full() {
            Style::default().fg(Color::Yellow)
        } else {
            self.bold()
        }
    }

    /// Background of the operator's own messages.
    pub fn mine(self) -> Style {
        match self.look {
            Look::ColorDark => Style::default().bg(Color::Indexed(236)),
            Look::ColorLight => Style::default().bg(Color::Indexed(254)),
            _ => Style::default(),
        }
    }

    /// Exact shades where the terminal has them, else the nearest of its 256 colors.
    fn shade(self, dark: (u32, u8), light: (u32, u8)) -> Option<Color> {
        let (exact, near) = match self.look {
            Look::ColorDark => dark,
            Look::ColorLight => light,
            _ => return None,
        };
        Some(if self.exact {
            Color::from_u32(exact)
        } else {
            Color::Indexed(near)
        })
    }

    fn tint(self, dark: (u32, u8), light: (u32, u8)) -> Style {
        self.shade(dark, light)
            .map_or_else(Style::default, |c| Style::default().bg(c))
    }

    pub fn added(self) -> Style {
        self.if_full(self.tint((0x0014_351f, 22), (0x00d6_f5de, 194)), self.ok())
    }

    pub fn removed(self) -> Style {
        self.if_full(
            self.tint((0x0043_1a1d, 52), (0x00fb_dcdc, 224)),
            self.error(),
        )
    }

    /// A row that reports a failure.
    pub fn alarm(self) -> Style {
        self.removed()
    }

    /// The title of a question to the operator.
    pub fn question(self) -> Style {
        self.warn()
            .patch(self.bold())
            .patch(self.tint((0x0038_2d0f, 58), (0x00fb_f0cd, 230)))
    }

    /// Text on a tint keeps the default color, which stays readable.
    fn if_full(self, tint: Style, plain: Style) -> Style {
        if self.full() { tint } else { plain }
    }

    fn pick(self, normal: &'static str, ascii: &'static str) -> &'static str {
        if self.ascii { ascii } else { normal }
    }

    pub fn bullet(self) -> &'static str {
        self.pick("• ", "* ")
    }

    pub fn prompt(self) -> &'static str {
        self.pick("› ", "> ")
    }

    pub fn arrow(self) -> &'static str {
        self.pick("→ ", "> ")
    }

    pub fn dot(self) -> &'static str {
        self.pick(" · ", " - ")
    }

    pub fn thread(self) -> &'static str {
        self.pick("│ ", "| ")
    }

    pub fn thread_turn(self) -> &'static str {
        self.pick("╰─› ", "`-> ")
    }

    pub fn thread_end(self) -> &'static str {
        self.pick("└ ", "` ")
    }
}

type Cell = (char, Style);

/// Continues the background of the text to the right edge, so tinted rows form a block.
pub fn fill(mut rows: Vec<Row>, width: usize) -> Vec<Row> {
    // The last column stays free: a full row can wrap when the terminal gets narrower.
    let width = width.saturating_sub(1);
    for row in &mut rows {
        let Some(style) = row.spans.last().map(|s| s.style) else {
            continue;
        };
        if let Some(bg) = style.bg {
            let pad = width.saturating_sub(row.width());
            let pad = Span::styled(" ".repeat(pad), Style::default().bg(bg));
            row.spans.push(pad);
        }
    }
    rows
}

fn cells(text: &str, style: Style, out: &mut Vec<Cell>) {
    for c in text.chars() {
        match c {
            '\t' => out.extend([(' ', style); 4]),
            c if c.is_control() => {}
            c => out.push((c, style)),
        }
    }
}

fn to_row(prefix: &[Span<'static>], cells: &[Cell]) -> Row {
    let mut spans = prefix.to_vec();
    let mut i = 0;
    while i < cells.len() {
        let style = cells[i].1;
        let end = cells[i..]
            .iter()
            .position(|c| c.1 != style)
            .map_or(cells.len(), |n| i + n);
        spans.push(Span::styled(
            cells[i..end].iter().map(|c| c.0).collect::<String>(),
            style,
        ));
        i = end;
    }
    Line::from(spans)
}

/// Breaks at spaces when it can. Text without spaces breaks at the width.
fn wrap_cells(cells: &[Cell], width: usize) -> Vec<&[Cell]> {
    let width = width.max(2);
    let mut out = Vec::new();
    let mut start = 0;
    while start < cells.len() {
        let (mut used, mut end, mut space) = (0, start, None);
        while end < cells.len() {
            let w = cells[end].0.width().unwrap_or(0);
            if used + w > width {
                break;
            }
            used += w;
            if cells[end].0 == ' ' {
                space = Some(end);
            }
            end += 1;
        }
        if end == cells.len() {
            out.push(&cells[start..]);
            break;
        }
        if cells[end].0 == ' ' {
            out.push(&cells[start..end]);
            start = end + 1;
        } else if let Some(at) = space.filter(|at| *at > start) {
            out.push(&cells[start..at]);
            start = at + 1;
        } else {
            out.push(&cells[start..end]);
            start = end;
        }
    }
    if out.is_empty() {
        out.push(cells);
    }
    out
}

pub fn width_of(spans: &[Span<'static>]) -> usize {
    spans.iter().map(|s| s.content.width()).sum()
}

/// Wraps styled text. The first row starts with `first`, the others with `rest`.
pub fn wrap(
    parts: &[(&str, Style)],
    first: &[Span<'static>],
    rest: &[Span<'static>],
    width: usize,
) -> Vec<Row> {
    let mut all = Vec::new();
    for (text, style) in parts {
        cells(text, *style, &mut all);
    }
    let room = width.saturating_sub(width_of(first).max(width_of(rest)));
    wrap_cells(&all, room)
        .into_iter()
        .enumerate()
        .map(|(i, row)| to_row(if i == 0 { first } else { rest }, row))
        .collect()
}

/// Cuts a text to one row.
pub fn shorten(text: &str, width: usize) -> String {
    if text.width() <= width {
        return text.to_owned();
    }
    let mut out = String::new();
    let mut used = 1;
    for c in text.chars() {
        used += c.width().unwrap_or(0);
        if used > width {
            break;
        }
        out.push(c);
    }
    out.push('…');
    out
}

/// Bobbin, the mascot: a box with a split lid and two eyes.
const BOBBIN: [&str; 3] = ["▄▄▄ ▄▄▄▄", "█ ██ ███", "▀▀▀▀▀▀▀▀"];

/// Solid blocks in the letter color, the outline around them as a dim shadow.
fn letters(text: &str, color: Style, p: Paint, row: &mut Vec<Span<'static>>) {
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        let solid = c == '█';
        let end = rest.find(|c| (c == '█') != solid).unwrap_or(rest.len());
        let style = if solid { color } else { p.dim() };
        row.push(Span::styled(rest[..end].to_owned(), style));
        rest = &rest[end..];
    }
}

const BIG_LOGO: [(&str, &str); 6] = [
    (
        "██████╗  █████╗ ████████╗ ██████╗ ███╗   ██╗",
        "██╗      ██████╗  ██████╗ ███╗   ███╗",
    ),
    (
        "██╔══██╗██╔══██╗╚══██╔══╝██╔═══██╗████╗  ██║",
        "██║     ██╔═══██╗██╔═══██╗████╗ ████║",
    ),
    (
        "██████╔╝███████║   ██║   ██║   ██║██╔██╗ ██║",
        "██║     ██║   ██║██║   ██║██╔████╔██║",
    ),
    (
        "██╔══██╗██╔══██║   ██║   ██║   ██║██║╚██╗██║",
        "██║     ██║   ██║██║   ██║██║╚██╔╝██║",
    ),
    (
        "██████╔╝██║  ██║   ██║   ╚██████╔╝██║ ╚████║",
        "███████╗╚██████╔╝╚██████╔╝██║ ╚═╝ ██║",
    ),
    (
        "╚═════╝ ╚═╝  ╚═╝   ╚═╝    ╚═════╝ ╚═╝  ╚═══╝",
        "╚══════╝ ╚═════╝  ╚═════╝ ╚═╝     ╚═╝",
    ),
];

/// Bobbin next to three facts, under the name in block letters if they fit. A very narrow or
/// ASCII window gets only text.
pub fn logo(about: &[(String, Style); 3], p: Paint, width: usize) -> Vec<Row> {
    let name = || {
        [
            Span::styled("baton", p.bold().patch(p.brand())),
            Span::styled("loom ", p.bold()),
        ]
    };
    if p.ascii || width < 34 {
        let mut first = name().to_vec();
        first.push(Span::styled(
            shorten(&about[0].0, width.saturating_sub(10)),
            about[0].1,
        ));
        let mut rows = vec![Line::from(first)];
        rows.extend(
            about[1..]
                .iter()
                .map(|(t, s)| Line::styled(shorten(t, width), *s)),
        );
        return rows;
    }
    let big = BIG_LOGO[0].0.width() + BIG_LOGO[0].1.width();
    let large = width > big + 2;
    let mut rows: Vec<Row> = Vec::new();
    if large {
        rows.extend(BIG_LOGO.iter().map(|(baton, loom)| {
            let mut row = vec![Span::raw(" ")];
            letters(baton, p.brand(), p, &mut row);
            letters(loom, Style::default(), p, &mut row);
            Line::from(row)
        }));
        rows.push(Line::styled(format!(" {}", "░".repeat(big - 1)), p.dim()));
        rows.push(Line::default());
    }
    for (i, (face, (text, style))) in BOBBIN.iter().zip(about).enumerate() {
        let mut row = vec![
            Span::raw("  "),
            Span::styled(*face, p.brand()),
            Span::raw("   "),
        ];
        let mut room = width - 13;
        if i == 0 && !large {
            row.extend(name());
            room -= 10;
        }
        row.push(Span::styled(shorten(text, room), *style));
        rows.push(Line::from(row));
    }
    rows
}

pub fn plain(text: &str, style: Style, indent: &'static str, width: usize) -> Vec<Row> {
    let pre = [Span::raw(indent)];
    text.split('\n')
        .flat_map(|l| wrap(&[(l, style)], &pre, &pre, width))
        .collect()
}

/// A message of the operator on its own background.
pub fn mine(text: &str, to: &str, p: Paint, width: usize) -> Vec<Row> {
    let bg = p.mine();
    let width = width.saturating_sub(1).max(4);
    let first = [Span::styled(p.prompt(), bg.patch(p.accent()))];
    let rest = [Span::styled("  ", bg)];
    let mut rows = Vec::new();
    let clean = sanitize_terminal_text(text);
    for (i, l) in clean.trim_end().split('\n').enumerate() {
        let name = if i == 0 && !to.is_empty() {
            format!("@{to} ")
        } else {
            String::new()
        };
        let head = if i == 0 { &first } else { &rest };
        rows.extend(wrap(
            &[(&name, bg.patch(p.accent())), (l, bg)],
            head,
            &rest,
            width,
        ));
    }
    fill(rows, width + 1)
}

const KEYWORDS: &[&str] = &[
    "as",
    "async",
    "await",
    "break",
    "case",
    "class",
    "const",
    "continue",
    "def",
    "do",
    "else",
    "enum",
    "export",
    "extends",
    "false",
    "fn",
    "for",
    "from",
    "func",
    "function",
    "if",
    "impl",
    "import",
    "in",
    "interface",
    "let",
    "loop",
    "match",
    "mod",
    "mut",
    "new",
    "nil",
    "None",
    "null",
    "pub",
    "return",
    "self",
    "static",
    "struct",
    "switch",
    "this",
    "throw",
    "trait",
    "true",
    "True",
    "False",
    "try",
    "type",
    "use",
    "var",
    "while",
    "with",
    "yield",
];

fn code_line(line: &str, lang: &str, p: Paint) -> Vec<Cell> {
    let mut out = Vec::new();
    let base = Style::default();
    if lang == "diff" {
        cells(line, diff_style(line, p), &mut out);
        return out;
    }
    if !p.full() {
        cells(line, base, &mut out);
        return out;
    }
    let hash = matches!(
        lang,
        "py" | "python" | "sh" | "bash" | "shell" | "toml" | "yaml" | "yml" | "rb" | "ruby"
    );
    let chars: Vec<char> = line.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let from = i;
        let style = if (hash && c == '#') || (!hash && c == '/' && chars.get(i + 1) == Some(&'/')) {
            i = chars.len();
            p.dim()
        } else if c == '"' || c == '`' || (c == '\'' && chars[i + 1..].contains(&'\'')) {
            i += 1;
            while i < chars.len() && chars[i] != c {
                i += if chars[i] == '\\' { 2 } else { 1 };
            }
            i = (i + 1).min(chars.len());
            p.ok()
        } else if c.is_alphanumeric() || c == '_' {
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[from..i].iter().collect();
            if KEYWORDS.contains(&word.as_str()) {
                Style::default().fg(Color::Magenta)
            } else if c.is_ascii_digit() {
                p.warn()
            } else {
                base
            }
        } else {
            i += 1;
            base
        };
        let text: String = chars[from..i].iter().collect();
        cells(&text, style, &mut out);
    }
    out
}

fn inline_markdown(line: &str, base: Style, p: Paint) -> Vec<Cell> {
    let mut out = Vec::new();
    let mut rest = line;
    while !rest.is_empty() {
        let code = rest.find('`');
        let bold = rest.find("**");
        let (at, mark, style) = match (code, bold) {
            (Some(c), Some(b)) if b < c => (b, "**", base.add_modifier(Modifier::BOLD)),
            (Some(c), _) => (c, "`", base.patch(p.accent())),
            (None, Some(b)) => (b, "**", base.add_modifier(Modifier::BOLD)),
            (None, None) => break,
        };
        let after = &rest[at + mark.len()..];
        let Some(end) = after.find(mark).filter(|e| *e > 0) else {
            break;
        };
        cells(&rest[..at], base, &mut out);
        // Without color the marks stay, so code is still recognizable.
        if mark == "`" && !p.full() {
            cells(&rest[at..=at + 1 + end], base, &mut out);
        } else {
            cells(&after[..end], style, &mut out);
        }
        rest = &after[end + mark.len()..];
    }
    cells(rest, base, &mut out);
    out
}

/// Answer text: code blocks, inline code, bold text, and headings.
pub fn markdown(text: &str, p: Paint, gutter: &[Span<'static>], width: usize) -> Vec<Row> {
    let clean = sanitize_terminal_text(text);
    let room = width.saturating_sub(width_of(gutter));
    let mut rows = Vec::new();
    let mut code: Option<String> = None;
    for line in clean.trim().split('\n') {
        if let Some(fence) = line.trim_start().strip_prefix("```") {
            code = match code {
                Some(_) => None,
                None => Some(fence.trim().to_lowercase()),
            };
            continue;
        }
        let content = match &code {
            Some(lang) => {
                let mut c = vec![(' ', Style::default()); 2];
                c.extend(code_line(line, lang, p));
                c
            }
            None if line.starts_with('#') && line.trim_start_matches('#').starts_with(' ') => {
                inline_markdown(line, p.bold(), p)
            }
            None => inline_markdown(line, Style::default(), p),
        };
        let wrapped = wrap_cells(&content, room);
        rows.extend(wrapped.into_iter().map(|r| to_row(gutter, r)));
    }
    if text.contains("```diff") {
        return fill(rows, width);
    }
    rows
}

pub fn diff_style(line: &str, p: Paint) -> Style {
    if line.starts_with("+++") || line.starts_with("---") || line.starts_with("diff ") {
        p.bold()
    } else if line.starts_with('+') {
        p.added()
    } else if line.starts_with('-') {
        p.removed()
    } else if line.starts_with("@@") {
        p.accent()
    } else {
        Style::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const P: Paint = Paint {
        look: Look::ColorDark,
        ascii: false,
        exact: false,
    };

    fn text(rows: &[Row]) -> Vec<String> {
        rows.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn wrapping_keeps_words_and_splits_long_ones() {
        let rows = plain("one two three", P.dim(), "  ", 9);
        assert_eq!(text(&rows), ["  one two", "  three"]);
        assert_eq!(text(&plain("abcdefgh", P.dim(), "", 5)), ["abcde", "fgh"]);
        assert_eq!(
            text(&plain("日本語日本", P.dim(), "", 5)),
            ["日本", "語日", "本"]
        );
        assert_eq!(text(&plain("a\n\nb", P.dim(), "", 5)), ["a", "", "b"]);
    }

    #[test]
    fn logo_fits_every_width_and_keeps_its_fallbacks() {
        let about = [
            ("0.1.0".to_owned(), P.dim()),
            ("/a/rather/long/folder/".repeat(8), P.dim()),
            ("No agents yet. Type /new to add one.".to_owned(), P.bold()),
        ];
        let ascii = Paint { ascii: true, ..P };
        for width in 16..130 {
            for p in [P, ascii] {
                let rows = logo(&about, p, width);
                assert!(rows.iter().all(|r| r.width() <= width), "width {width}");
                assert!(text(&rows).concat().contains("0."), "width {width}");
            }
            assert!(text(&logo(&about, ascii, width))[0].is_ascii());
        }
        assert_eq!(logo(&about, P, 100).len(), 11);
        let small = logo(&about, P, 60);
        assert_eq!(text(&small)[0], "  ▄▄▄ ▄▄▄▄   batonloom 0.1.0");
        assert_eq!(small[0].spans[1].style.fg, Some(Color::Indexed(202)));
        for look in [Look::Minimal, Look::NoColor] {
            let rows = logo(&about, Paint { look, ..P }, 100);
            assert!(
                rows.iter()
                    .flat_map(|r| &r.spans)
                    .all(|s| s.style.fg.is_none())
            );
        }
    }

    #[test]
    fn markdown_marks_code_and_never_loses_text() {
        let rows = markdown(
            "Use `x` **now**\n```rust\nlet a = \"s\"; // c\n```",
            P,
            &[],
            40,
        );
        assert_eq!(text(&rows), ["Use x now", "  let a = \"s\"; // c"]);
        assert!(rows[1].spans.len() > 3, "highlighted: {:?}", rows[1]);
        let odd = "a `b **c ``` d ** '";
        let quiet = Paint {
            look: Look::NoColor,
            ..P
        };
        assert_eq!(text(&markdown(odd, quiet, &[], 80)), [odd]);
        assert!(
            markdown("`a` \x1b[31mred", quiet, &[], 80)
                .iter()
                .flat_map(|r| &r.spans)
                .all(|s| s.style == Style::default()),
            "no color means no color"
        );
    }
}
