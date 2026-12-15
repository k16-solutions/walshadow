use read_fonts::TableProvider;
use read_fonts::model::glyph::outline::{DrawMemory, DrawOptions, PathSink};
use read_fonts::tables::kern::SubtableKind;
use tiny_skia::{FillRule, PathBuilder, Transform};

use super::{Canvas, Rgb, paint};

impl Canvas {
    pub(super) fn text(&mut self, x: f32, y: f32, size: f32, text: &str, color: Rgb) {
        let line = self
            .font
            .metrics()
            .h_line()
            .expect("DejaVu Sans line metrics");
        let scale = size / (line.ascender - line.descender).to_f32();
        let baseline = y + line.ascender.to_f32() * scale;
        let charmap = self.font.charmap();
        let metrics = self.font.glyph_metrics();
        let outlines = self.font.outline_glyphs();
        let kern = self
            .font
            .tables()
            .kern()
            .ok()
            .and_then(|table| table.subtables().next()?.ok()?.kind().ok());
        let paint = paint(color);
        let mut caret = x;
        let mut previous = None;
        for ch in text.chars() {
            let id = charmap.map_unicode(ch).unwrap_or_default();
            if let (Some(left), Some(SubtableKind::Format0(pairs))) = (previous, &kern)
                && let Some(adjustment) = pairs.kerning(left, id)
            {
                caret += adjustment as f32 * scale;
            }
            let mut pen = GlyphPath(PathBuilder::new());
            if let Some(glyph) = outlines.get(id)
                && glyph
                    .draw(&DrawOptions::new(), DrawMemory::Scratch, &mut pen)
                    .is_ok()
                && let Some(path) = pen.0.finish()
            {
                self.pixmap.fill_path(
                    &path,
                    &paint,
                    FillRule::Winding,
                    Transform::from_row(scale, 0.0, 0.0, -scale, caret, baseline),
                    None,
                );
            }
            caret += metrics.h_advance(id) * scale;
            previous = Some(id);
        }
    }
}

struct GlyphPath(PathBuilder);

impl PathSink for GlyphPath {
    fn move_to(&mut self, x: f32, y: f32) {
        self.0.move_to(x, y);
    }

    fn line_to(&mut self, x: f32, y: f32) {
        self.0.line_to(x, y);
    }

    fn quad_to(&mut self, cx: f32, cy: f32, x: f32, y: f32) {
        self.0.quad_to(cx, cy, x, y);
    }

    fn curve_to(&mut self, cx0: f32, cy0: f32, cx1: f32, cy1: f32, x: f32, y: f32) {
        self.0.cubic_to(cx0, cy0, cx1, cy1, x, y);
    }

    fn close(&mut self) {
        self.0.close();
    }
}

#[cfg(test)]
mod tests {
    use super::super::{BG, FG, WIDTH};
    use super::*;
    use tiny_skia::{PathSegment, Point, PremultipliedColorU8};

    #[test]
    fn dejavu_advances_include_pair_kerning_and_spaces() {
        let scale = 1.0 / 64.0;
        let size = (1901.0 + 483.0) * scale;
        let a_advance = 1401.0;
        let av_kern = -131.0;
        let v_advance = 1401.0;
        let space = 651.0;
        let mut run = Canvas::new(40).unwrap();
        run.text(0.0, 0.0, size, "AV A", FG);

        let mut separate = Canvas::new(40).unwrap();
        let v = (a_advance + av_kern) * scale;
        separate.text(0.0, 0.0, size, "A", FG);
        separate.text(v, 0.0, size, "V", FG);
        separate.text(v + (v_advance + space) * scale, 0.0, size, "A", FG);
        assert_eq!(run.pixmap, separate.pixmap);
    }

    #[test]
    fn line_height_sets_baseline_and_clips_at_canvas_edges() {
        let mut canvas = Canvas::new(40).unwrap();
        canvas.text(0.0, 0.0, 37.25, "H", FG);
        let ink = PremultipliedColorU8::from_rgba(FG.0, FG.1, FG.2, 255);
        let bg = PremultipliedColorU8::from_rgba(BG.0, BG.1, BG.2, 255);
        assert_eq!(canvas.pixmap.pixel(4, 5), bg);
        assert_eq!(canvas.pixmap.pixel(4, 7), ink);
        assert_eq!(canvas.pixmap.pixel(4, 28), ink);
        assert_eq!(canvas.pixmap.pixel(4, 30), bg);
        assert_eq!(canvas.pixmap.pixel(12, 7), bg);

        let mut clipped = Canvas::new(16).unwrap();
        clipped.text(-4.0, -8.0, 37.25, "H", FG);
        clipped.text(WIDTH as f32 - 5.0, -8.0, 37.25, "H", FG);
        for y in 0..16 {
            assert_eq!(clipped.pixmap.pixel(0, y), ink);
            assert_eq!(clipped.pixmap.pixel(WIDTH - 1, y), ink);
            assert_eq!(clipped.pixmap.pixel(20, y), bg);
        }
    }

    #[test]
    fn cubic_outline_preserves_control_points() {
        let mut pen = GlyphPath(PathBuilder::new());
        pen.move_to(0.0, 0.0);
        pen.curve_to(1.0, 2.0, 3.0, 4.0, 5.0, 6.0);
        let path = pen.0.finish().unwrap();
        assert_eq!(
            path.segments().nth(1),
            Some(PathSegment::CubicTo(
                Point::from_xy(1.0, 2.0),
                Point::from_xy(3.0, 4.0),
                Point::from_xy(5.0, 6.0)
            ))
        );
    }
}
