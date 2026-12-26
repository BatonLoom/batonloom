//! Draws in the ordinary terminal screen. Finished lines are printed once and stay in the
//! terminal's own scrollback; only the short live block below them is redrawn.

use crossterm::cursor::{Hide, MoveTo, Show};
use crossterm::style::{
    Attribute, Print, ResetColor, SetAttribute, SetBackgroundColor, SetForegroundColor,
};
use crossterm::terminal::{BeginSynchronizedUpdate, Clear, ClearType, EndSynchronizedUpdate};
use crossterm::{execute, queue};
use ratatui::style::Modifier;
use ratatui::text::Line;
use std::io::{self, Write};
use unicode_width::UnicodeWidthChar;

#[derive(Debug, Default, Clone)]
pub struct Live {
    pub lines: Vec<Line<'static>>,
    /// Line index and column of the text cursor.
    pub cursor: Option<(usize, u16)>,
}

pub struct InlineScreen<W: Write> {
    out: W,
    cols: u16,
    rows: u16,
    /// Screen row where the live block starts.
    top: u16,
    /// Rows of the live block hidden above a small screen.
    cut: usize,
    shown: Live,
}

impl<W: Write> InlineScreen<W> {
    /// Moves the previous terminal content into the scrollback and starts on a clean screen.
    pub fn start(mut out: W, cols: u16, rows: u16) -> io::Result<Self> {
        // Only the used part of the screen has to move.
        let used = cursor_row().map_or(rows, |row| row + 1);
        queue!(out, MoveTo(0, rows.saturating_sub(1)))?;
        for _ in 0..used.min(rows) {
            queue!(out, Print("\r\n"))?;
        }
        queue!(out, MoveTo(0, 0))?;
        out.flush()?;
        Ok(Self {
            out,
            cols: cols.max(1),
            rows: rows.max(2),
            top: 0,
            cut: 0,
            shown: Live::default(),
        })
    }

    pub fn size(&self) -> (u16, u16) {
        (self.cols, self.rows)
    }

    /// Live line under a screen row, for mouse clicks.
    pub fn live_line_at(&self, row: u16) -> Option<usize> {
        let i = usize::from(row.checked_sub(self.top)?);
        (i < self.shown.lines.len()).then_some(i + self.cut)
    }

    /// Prints `finished` above the live block and redraws the block. Lines must fit the width.
    pub fn update(&mut self, finished: &[Line<'static>], live: Live) -> io::Result<()> {
        let mut live = live;
        let room = usize::from(self.rows - 1);
        self.cut = live.lines.len().saturating_sub(room);
        if self.cut > 0 {
            let cut = self.cut;
            live.lines.drain(..cut);
            live.cursor = live
                .cursor
                .and_then(|(l, c)| Some((l.checked_sub(cut)?, c)));
        }
        queue!(self.out, BeginSynchronizedUpdate, Hide, MoveTo(0, self.top))?;
        let total = finished.len() + live.lines.len();
        for (i, line) in finished.iter().chain(&live.lines).enumerate() {
            // Some terminals save a screen that is cleared from the top, so each row is
            // cleared on its own.
            queue!(self.out, Clear(ClearType::UntilNewLine))?;
            print_line(&mut self.out, line, self.cols)?;
            if i + 1 < total {
                queue!(self.out, Print("\r\n"))?;
            }
        }
        let height = live.lines.len() as u16;
        // The terminal scrolls by itself when the text does not fit.
        let end = usize::from(self.top) + total;
        let last = usize::from(self.top) + self.shown.lines.len();
        for row in end..last.min(usize::from(self.rows)) {
            queue!(
                self.out,
                MoveTo(0, row as u16),
                Clear(ClearType::CurrentLine)
            )?;
        }
        self.top = end.min(usize::from(self.rows)) as u16 - height.min(end as u16);
        if let Some((line, col)) = live.cursor {
            let row = self.top + line as u16;
            queue!(self.out, MoveTo(col.min(self.cols - 1), row), Show)?;
        } else {
            let last = self.top + height.saturating_sub(1);
            queue!(self.out, MoveTo(0, last))?;
        }
        queue!(self.out, EndSynchronizedUpdate)?;
        self.shown = live;
        self.out.flush()
    }

    /// The terminal rewraps old lines on its own and moves the cursor with them, so the
    /// cursor shows where the block is now.
    pub fn resize(&mut self, cols: u16, rows: u16) -> io::Result<()> {
        self.resize_at(cols, rows, cursor_row())
    }

    fn resize_at(&mut self, cols: u16, rows: u16, cursor: Option<u16>) -> io::Result<()> {
        let (cols, rows) = (cols.max(1), rows.max(2));
        if (cols, rows) == (self.cols, self.rows) {
            return Ok(());
        }
        let height = |l: &Line<'static>| rewrapped_rows(l, cols, cfg!(windows));
        let (line, col) = self
            .shown
            .cursor
            .unwrap_or((self.shown.lines.len().saturating_sub(1), 0));
        let above: usize = self.shown.lines.iter().take(line).map(height).sum();
        let above = above + usize::from(col / cols);
        let row = cursor.map_or(usize::from(self.top) + line, usize::from);
        self.top = row.saturating_sub(above).min(usize::from(rows) - 1) as u16;
        (self.cols, self.rows) = (cols, rows);
        self.shown = Live::default();
        queue!(
            self.out,
            MoveTo(0, self.top),
            Clear(ClearType::FromCursorDown)
        )?;
        self.out.flush()
    }

    /// Leaves the conversation on the screen and puts the shell prompt below it.
    pub fn finish(&mut self, last: &[Line<'static>]) -> io::Result<()> {
        self.update(last, Live::default())?;
        execute!(self.out, ResetColor, Print("\r\n"), Show)
    }
}

/// Rows that a printed line takes after the terminal rewraps it. A Windows console drops the
/// spaces at the end of a row first, also colored ones.
fn rewrapped_rows(line: &Line<'static>, cols: u16, drops_spaces: bool) -> usize {
    let mut width = line.width();
    if drops_spaces {
        for span in line.spans.iter().rev() {
            let text = span.content.trim_end_matches(' ');
            width -= span.content.len() - text.len();
            if !text.is_empty() {
                break;
            }
        }
    }
    width.max(1).div_ceil(usize::from(cols))
}

/// Row of the cursor on the visible screen.
#[cfg(not(windows))]
fn cursor_row() -> Option<u16> {
    crossterm::cursor::position().ok().map(|(_, row)| row)
}

/// Row of the cursor on the visible screen. `crossterm::cursor::position` returns the row in the
/// whole console buffer instead while that number is smaller than the window height.
#[cfg(windows)]
fn cursor_row() -> Option<u16> {
    use std::os::windows::io::AsRawHandle;

    #[repr(C)]
    #[derive(Default)]
    struct ScreenBufferInfo {
        size: [i16; 2],
        cursor: [i16; 2],
        attributes: u16,
        /// Left, top, right, bottom.
        window: [i16; 4],
        max_window: [i16; 2],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetConsoleScreenBufferInfo(
            output: std::os::windows::io::RawHandle,
            info: *mut ScreenBufferInfo,
        ) -> i32;
    }

    let mut info = ScreenBufferInfo::default();
    // SAFETY: `info` has the layout of CONSOLE_SCREEN_BUFFER_INFO and outlives the call.
    let ok = unsafe { GetConsoleScreenBufferInfo(io::stdout().as_raw_handle(), &mut info) };
    (ok != 0).then(|| window_row(info.cursor[1], info.window[1]))
}

/// A cursor above the visible part counts as the first row.
#[cfg(any(windows, test))]
fn window_row(buffer_row: i16, window_top: i16) -> u16 {
    u16::try_from(i32::from(buffer_row) - i32::from(window_top)).unwrap_or(0)
}

fn print_line(out: &mut impl Write, line: &Line<'static>, cols: u16) -> io::Result<()> {
    let mut left = usize::from(cols);
    for span in &line.spans {
        let style = line.style.patch(span.style);
        if let Some(fg) = style.fg {
            queue!(out, SetForegroundColor(fg.into()))?;
        }
        if let Some(bg) = style.bg {
            queue!(out, SetBackgroundColor(bg.into()))?;
        }
        for (flag, attr) in [
            (Modifier::BOLD, Attribute::Bold),
            (Modifier::DIM, Attribute::Dim),
            (Modifier::REVERSED, Attribute::Reverse),
            (Modifier::UNDERLINED, Attribute::Underlined),
        ] {
            if style.add_modifier.contains(flag) {
                queue!(out, SetAttribute(attr))?;
            }
        }
        // Control characters would move the cursor and break the block.
        let mut text = String::new();
        for c in span.content.chars().filter(|c| !c.is_control()) {
            let w = c.width().unwrap_or(0);
            if w > left {
                left = 0;
                break;
            }
            left -= w;
            text.push(c);
        }
        queue!(out, Print(text), SetAttribute(Attribute::Reset), ResetColor)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(n: usize) -> Vec<Line<'static>> {
        (0..n).map(|i| Line::from(format!("line {i}"))).collect()
    }

    fn live(n: usize) -> Live {
        Live {
            lines: lines(n),
            cursor: Some((0, 2)),
        }
    }

    #[test]
    fn live_block_moves_down_and_then_stays_at_the_bottom() {
        let mut s = InlineScreen::start(Vec::new(), 40, 10).unwrap();
        s.update(&lines(3), live(2)).unwrap();
        assert_eq!((s.live_line_at(2), s.live_line_at(3)), (None, Some(0)));
        s.update(&lines(20), live(3)).unwrap();
        assert_eq!((s.live_line_at(6), s.live_line_at(9)), (None, Some(2)));
        s.update(&[], live(1)).unwrap();
        assert_eq!(s.live_line_at(7), Some(0), "a smaller block stays in place");
        s.update(&[], live(50)).unwrap();
        assert_eq!(s.shown.lines.len(), 9, "the block never exceeds the screen");
    }

    #[test]
    fn resize_finds_the_block_by_the_cursor() {
        let mut s = InlineScreen::start(Vec::new(), 40, 20).unwrap();
        let long = Live {
            lines: vec![Line::from("x".repeat(30)), Line::from("prompt")],
            cursor: Some((1, 2)),
        };
        s.update(&lines(10), long).unwrap();
        // Ten columns: the first row of the block takes three rows now.
        s.resize_at(10, 20, Some(15)).unwrap();
        assert_eq!(s.top, 12);
        s.update(&lines(1), live(2)).unwrap();
        assert_eq!(s.live_line_at(13), Some(0));
    }

    #[test]
    fn padding_counts_only_where_the_terminal_keeps_it() {
        let padded = |text: &str| Line::from(vec![text.to_owned().into(), " ".repeat(100).into()]);
        let short = padded("one");
        assert_eq!(rewrapped_rows(&short, 50, true), 1);
        assert_eq!(rewrapped_rows(&short, 50, false), 3);
        assert_eq!(rewrapped_rows(&padded(&"x".repeat(60)), 50, true), 2);
        assert_eq!(rewrapped_rows(&padded(""), 50, true), 1);
        assert_eq!(rewrapped_rows(&Line::from("日本語"), 4, true), 2);
    }

    #[test]
    fn resize_keeps_the_lines_above_a_padded_block() {
        let mut s = InlineScreen::start(Vec::new(), 120, 30).unwrap();
        let row = |text: &str| Line::from(format!("{text:<119}"));
        let block = Live {
            lines: vec![row("one"), row("two"), row("three")],
            cursor: Some((2, 5)),
        };
        s.update(&lines(10), block).unwrap();
        // The rows above the cursor take one row each, or three where the padding stays.
        let above = if cfg!(windows) { 2 } else { 6 };
        s.resize_at(50, 30, Some(10 + above)).unwrap();
        assert_eq!(s.top, 10);
    }

    #[test]
    fn the_cursor_row_is_counted_from_the_top_of_the_window() {
        assert_eq!(window_row(27, 15), 12);
        assert_eq!(window_row(44, 17), 27);
        assert_eq!(window_row(12, 0), 12);
        assert_eq!(window_row(3, 5), 0);
    }

    #[test]
    fn text_cannot_send_control_codes_and_is_cut_to_the_width() {
        let mut s = InlineScreen::start(Vec::new(), 4, 5).unwrap();
        s.out.clear();
        s.update(&[Line::from("a\x1b[2J日本語")], Live::default())
            .unwrap();
        let text = String::from_utf8(s.out).unwrap();
        assert!(text.contains("a[2J"), "{text:?}");
        assert!(
            !text.contains('日') && !text.contains("\x1b[2J"),
            "{text:?}"
        );
    }
}
