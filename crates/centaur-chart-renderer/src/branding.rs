//! Closed, server-side branding compositor for `centaur-chart-renderer`.
//!
//! Only fixed, trusted branding profiles and static PNG assets from a configured
//! local directory (`CHART_RENDERER_BRAND_ASSETS_DIR`) are accepted. Requests
//! never supply SVG fragments, image URLs, or file paths.

use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use serde::Deserialize;
use serde_json::Value;

pub const DEFAULT_LOGO_BOTTOM_PX: f64 = 14.0;
pub const MAX_LOGO_BOTTOM_PX: f64 = 200.0;
pub const LOGO_RIGHT_PAD_PX: f64 = 29.0;
pub const LOGO_HEIGHT_PX: f64 = 15.0;

const PNG_SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";
const BASE64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Closed set of supported chart branding profiles.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum BrandingProfile {
    FinCream,
    FinForest,
}

impl BrandingProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FinCream => "fin_cream",
            Self::FinForest => "fin_forest",
        }
    }

    pub fn background_hex(self) -> &'static str {
        match self {
            Self::FinCream => "#FBFBF4",
            Self::FinForest => "#1F2617",
        }
    }

    pub fn pattern_filename(self) -> &'static str {
        match self {
            Self::FinCream => "fin-pattern-dark.png",
            Self::FinForest => "fin-pattern-light.png",
        }
    }

    pub fn wordmark_filename(self) -> &'static str {
        match self {
            Self::FinCream => "fin-green.png",
            Self::FinForest => "fin-yellow.png",
        }
    }
}

#[derive(Clone, Debug)]
pub struct EmbeddedPng {
    pub width: u32,
    pub height: u32,
    pub data_uri: String,
}

#[derive(Clone, Debug)]
pub struct ProfileAssets {
    pub background_hex: &'static str,
    pub pattern: EmbeddedPng,
    pub wordmark: EmbeddedPng,
}

/// Preloaded, validated branding assets indexed by closed [`BrandingProfile`].
#[derive(Clone, Debug)]
pub struct BrandAssetStore {
    fin_cream: Result<ProfileAssets, String>,
    fin_forest: Result<ProfileAssets, String>,
}

impl BrandAssetStore {
    pub fn unconfigured() -> Self {
        let msg = "chart branding is not configured: CHART_RENDERER_BRAND_ASSETS_DIR is not set"
            .to_owned();
        Self {
            fin_cream: Err(msg.clone()),
            fin_forest: Err(msg),
        }
    }

    pub fn load(dir: Option<&Path>) -> Self {
        let Some(dir) = dir else {
            return Self::unconfigured();
        };
        if !dir.is_dir() {
            let msg = format!(
                "chart branding assets directory does not exist or is not a directory: {}",
                dir.display()
            );
            return Self {
                fin_cream: Err(msg.clone()),
                fin_forest: Err(msg),
            };
        }
        Self {
            fin_cream: load_profile_assets(dir, BrandingProfile::FinCream),
            fin_forest: load_profile_assets(dir, BrandingProfile::FinForest),
        }
    }

    pub fn get(&self, profile: BrandingProfile) -> Result<&ProfileAssets, &str> {
        match profile {
            BrandingProfile::FinCream => self.fin_cream.as_ref().map_err(String::as_str),
            BrandingProfile::FinForest => self.fin_forest.as_ref().map_err(String::as_str),
        }
    }

    pub fn load_errors(&self) -> Vec<(BrandingProfile, &str)> {
        let mut errors = Vec::new();
        if let Err(err) = &self.fin_cream {
            errors.push((BrandingProfile::FinCream, err.as_str()));
        }
        if let Err(err) = &self.fin_forest {
            errors.push((BrandingProfile::FinForest, err.as_str()));
        }
        errors
    }
}

fn load_profile_assets(dir: &Path, profile: BrandingProfile) -> Result<ProfileAssets, String> {
    let pattern = load_png_asset(dir, profile.pattern_filename())?;
    let wordmark = load_png_asset(dir, profile.wordmark_filename())?;
    Ok(ProfileAssets {
        background_hex: profile.background_hex(),
        pattern,
        wordmark,
    })
}

fn load_png_asset(dir: &Path, filename: &'static str) -> Result<EmbeddedPng, String> {
    let path = dir.join(filename);
    let bytes = fs::read(&path)
        .map_err(|err| format!("failed to read branding asset {filename}: {err}"))?;
    let (width, height) = parse_png_dimensions(&bytes)
        .map_err(|err| format!("invalid PNG branding asset {filename}: {err}"))?;
    let encoded = encode_base64(&bytes);
    let mut data_uri = String::with_capacity("data:image/png;base64,".len() + encoded.len());
    data_uri.push_str("data:image/png;base64,");
    data_uri.push_str(&encoded);
    Ok(EmbeddedPng {
        width,
        height,
        data_uri,
    })
}

fn parse_png_dimensions(bytes: &[u8]) -> Result<(u32, u32), String> {
    if bytes.len() < 24 || &bytes[0..8] != PNG_SIGNATURE {
        return Err("missing PNG signature".to_owned());
    }
    let ihdr_len = u32::from_be_bytes(bytes[8..12].try_into().expect("4 bytes"));
    if ihdr_len != 13 || &bytes[12..16] != b"IHDR" {
        return Err("missing PNG IHDR chunk".to_owned());
    }
    let width = u32::from_be_bytes(bytes[16..20].try_into().expect("4 bytes"));
    let height = u32::from_be_bytes(bytes[20..24].try_into().expect("4 bytes"));
    if width == 0 || height == 0 {
        return Err("PNG dimensions must be positive".to_owned());
    }
    Ok((width, height))
}

fn encode_base64(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let (chunks, remainder) = input.as_chunks::<3>();
    for chunk in chunks {
        let n = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | (chunk[2] as u32);
        out.push(BASE64_TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(BASE64_TABLE[((n >> 12) & 0x3F) as usize] as char);
        out.push(BASE64_TABLE[((n >> 6) & 0x3F) as usize] as char);
        out.push(BASE64_TABLE[(n & 0x3F) as usize] as char);
    }
    match remainder {
        [a] => {
            let n = (*a as u32) << 16;
            out.push(BASE64_TABLE[((n >> 18) & 0x3F) as usize] as char);
            out.push(BASE64_TABLE[((n >> 12) & 0x3F) as usize] as char);
            out.push('=');
            out.push('=');
        }
        [a, b] => {
            let n = ((*a as u32) << 16) | ((*b as u32) << 8);
            out.push(BASE64_TABLE[((n >> 18) & 0x3F) as usize] as char);
            out.push(BASE64_TABLE[((n >> 12) & 0x3F) as usize] as char);
            out.push(BASE64_TABLE[((n >> 6) & 0x3F) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
    out
}

/// Optional bounded bottom offset (`usermeta.fin.logo_bottom`) matching `fin_chart.py`.
pub fn logo_bottom_from_spec(spec: &Value) -> f64 {
    spec.get("usermeta")
        .and_then(|u| u.get("fin"))
        .and_then(|f| f.get("logo_bottom"))
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && (0.0..=MAX_LOGO_BOTTOM_PX).contains(v))
        .unwrap_or(DEFAULT_LOGO_BOTTOM_PX)
}

#[derive(Debug, PartialEq)]
struct SvgCanvas {
    min_x: f64,
    min_y: f64,
    width: f64,
    height: f64,
    open_tag_end: usize,
    close_tag_start: usize,
}

fn find_root_svg_tag(svg: &str) -> Result<(usize, usize), String> {
    let bytes = svg.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'<' {
            i += 1;
            continue;
        }
        if svg[i..].starts_with("<!--") {
            let Some(end) = svg[i + 4..].find("-->") else {
                return Err("unterminated XML comment in rendered SVG".to_owned());
            };
            i += 4 + end + 3;
            continue;
        }
        if svg[i..].starts_with("<?") {
            let Some(end) = svg[i + 2..].find("?>") else {
                return Err("unterminated XML processing instruction in rendered SVG".to_owned());
            };
            i += 2 + end + 2;
            continue;
        }
        if svg[i..].starts_with("<!") {
            let Some(end) = svg[i + 2..].find('>') else {
                return Err("unterminated XML declaration in rendered SVG".to_owned());
            };
            i += 2 + end + 1;
            continue;
        }
        if svg[i..].starts_with("<svg")
            && matches!(
                bytes.get(i + 4),
                Some(b' ' | b'\t' | b'\r' | b'\n' | b'>' | b'/')
            )
        {
            let tag_start = i;
            let mut j = i + 4;
            let mut quote: Option<u8> = None;
            while j < bytes.len() {
                let b = bytes[j];
                if let Some(q) = quote {
                    if b == q {
                        quote = None;
                    }
                } else if b == b'"' || b == b'\'' {
                    quote = Some(b);
                } else if b == b'>' {
                    if j > tag_start && bytes[j - 1] == b'/' {
                        return Err("rendered SVG root element is self-closing".to_owned());
                    }
                    return Ok((tag_start, j + 1));
                }
                j += 1;
            }
            return Err("unterminated <svg> opening tag".to_owned());
        }
        return Err("rendered SVG does not start with an <svg> root element".to_owned());
    }
    Err("rendered SVG does not contain an <svg> root element".to_owned())
}

fn parse_svg_attributes(open_tag: &str) -> Vec<(&str, &str)> {
    let mut attrs = Vec::new();
    let bytes = open_tag.as_bytes();
    // Skip `<svg`
    let mut i = 4;
    let end = open_tag.len().saturating_sub(1); // before `>`
    while i < end {
        while i < end && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= end {
            break;
        }
        let name_start = i;
        while i < end && !bytes[i].is_ascii_whitespace() && bytes[i] != b'=' {
            i += 1;
        }
        let name = &open_tag[name_start..i];
        while i < end && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= end || bytes[i] != b'=' {
            continue;
        }
        i += 1; // skip `=`
        while i < end && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= end || (bytes[i] != b'"' && bytes[i] != b'\'') {
            continue;
        }
        let quote = bytes[i];
        i += 1;
        let val_start = i;
        while i < end && bytes[i] != quote {
            i += 1;
        }
        if i <= end {
            let val = &open_tag[val_start..i];
            attrs.push((name, val));
            if i < end {
                i += 1;
            }
        }
    }
    attrs
}

fn parse_svg_length(raw: &str) -> Option<f64> {
    let trimmed = raw.trim();
    let numeric = trimmed.strip_suffix("px").unwrap_or(trimmed).trim();
    let v: f64 = numeric.parse().ok()?;
    (v.is_finite() && v > 0.0).then_some(v)
}

fn parse_view_box(raw: &str) -> Option<(f64, f64, f64, f64)> {
    let parts: Vec<f64> = raw
        .split(|c: char| c.is_ascii_whitespace() || c == ',')
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<f64>().ok())
        .collect::<Option<Vec<_>>>()?;
    if parts.len() != 4 {
        return None;
    }
    let (min_x, min_y, w, h) = (parts[0], parts[1], parts[2], parts[3]);
    if min_x.is_finite()
        && min_y.is_finite()
        && w.is_finite()
        && h.is_finite()
        && w > 0.0
        && h > 0.0
    {
        Some((min_x, min_y, w, h))
    } else {
        None
    }
}

fn parse_svg_canvas(svg: &str) -> Result<SvgCanvas, String> {
    let (tag_start, open_tag_end) = find_root_svg_tag(svg)?;
    let close_tag_start = svg[open_tag_end..]
        .rfind("</svg>")
        .map(|rel| open_tag_end + rel)
        .ok_or_else(|| "rendered SVG is missing closing </svg> tag".to_owned())?;

    let open_tag = &svg[tag_start..open_tag_end];
    let mut width: Option<f64> = None;
    let mut height: Option<f64> = None;
    let mut view_box: Option<(f64, f64, f64, f64)> = None;

    for (name, value) in parse_svg_attributes(open_tag) {
        match name {
            "width" => width = parse_svg_length(value),
            "height" => height = parse_svg_length(value),
            "viewBox" => view_box = parse_view_box(value),
            _ => {}
        }
    }

    let (min_x, min_y, canvas_w, canvas_h) = if let Some((x, y, w, h)) = view_box {
        (x, y, w, h)
    } else if let (Some(w), Some(h)) = (width, height) {
        (0.0, 0.0, w, h)
    } else {
        return Err("rendered SVG is missing positive width/height or viewBox".to_owned());
    };

    Ok(SvgCanvas {
        min_x,
        min_y,
        width: canvas_w,
        height: canvas_h,
        open_tag_end,
        close_tag_start,
    })
}

fn fmt_coord(value: f64) -> String {
    let rounded = (value * 100.0).round() / 100.0;
    let normalized = if rounded == 0.0 { 0.0 } else { rounded };
    let s = format!("{normalized:.2}");
    s.trim_end_matches('0').trim_end_matches('.').to_owned()
}

/// Compose the trusted branding layers around a rendered Vega-Lite SVG:
/// 1. Opaque profile background `<rect>`
/// 2. Full-width, vertically center-cropped pattern `<image>`
/// 3. Original chart SVG inner content
/// 4. Bottom-right wordmark `<image>` matching `fin_chart.py` geometry
pub fn compose_branded_svg(
    svg: &str,
    assets: &ProfileAssets,
    logo_bottom: f64,
) -> Result<String, String> {
    let canvas = parse_svg_canvas(svg)?;

    let pat_scaled_h = canvas.width * (assets.pattern.height as f64 / assets.pattern.width as f64);
    let (pat_y, pat_h) = if pat_scaled_h >= canvas.height {
        (
            canvas.min_y - (pat_scaled_h - canvas.height) / 2.0,
            pat_scaled_h,
        )
    } else {
        (canvas.min_y, canvas.height)
    };

    let logo_h = LOGO_HEIGHT_PX;
    let logo_w = logo_h * (assets.wordmark.width as f64 / assets.wordmark.height as f64);
    let logo_x = canvas.min_x + canvas.width - LOGO_RIGHT_PAD_PX - logo_w;
    let logo_y = canvas.min_y + canvas.height - logo_bottom - logo_h;

    let min_x = fmt_coord(canvas.min_x);
    let min_y = fmt_coord(canvas.min_y);
    let width = fmt_coord(canvas.width);
    let height = fmt_coord(canvas.height);
    let pat_y_str = fmt_coord(pat_y);
    let pat_h_str = fmt_coord(pat_h);
    let logo_x_str = fmt_coord(logo_x);
    let logo_y_str = fmt_coord(logo_y);
    let logo_w_str = fmt_coord(logo_w);
    let logo_h_str = fmt_coord(logo_h);

    let extra_len = assets.pattern.data_uri.len() + assets.wordmark.data_uri.len() + 512;
    let mut out = String::with_capacity(svg.len() + extra_len);

    out.push_str(&svg[..canvas.open_tag_end]);
    let _ = write!(
        out,
        r#"<rect x="{min_x}" y="{min_y}" width="{width}" height="{height}" fill="{bg}"/>"#,
        bg = assets.background_hex
    );
    let _ = write!(
        out,
        r#"<image href="{pat_uri}" x="{min_x}" y="{pat_y_str}" width="{width}" height="{pat_h_str}" preserveAspectRatio="xMidYMid slice"/>"#,
        pat_uri = assets.pattern.data_uri
    );
    out.push_str(&svg[canvas.open_tag_end..canvas.close_tag_start]);
    let _ = write!(
        out,
        r#"<image href="{wm_uri}" x="{logo_x_str}" y="{logo_y_str}" width="{logo_w_str}" height="{logo_h_str}" preserveAspectRatio="xMidYMid meet"/>"#,
        wm_uri = assets.wordmark.data_uri
    );
    out.push_str(&svg[canvas.close_tag_start..]);

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_base64_rfc4648_vectors() {
        assert_eq!(encode_base64(b""), "");
        assert_eq!(encode_base64(b"f"), "Zg==");
        assert_eq!(encode_base64(b"fo"), "Zm8=");
        assert_eq!(encode_base64(b"foo"), "Zm9v");
        assert_eq!(encode_base64(b"foob"), "Zm9vYg==");
        assert_eq!(encode_base64(b"fooba"), "Zm9vYmE=");
        assert_eq!(encode_base64(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn parses_svg_canvas_from_viewbox_and_dimensions() {
        let svg = r#"<svg xmlns="http://www.w3.org/2000/svg" width="800" height="450" viewBox="0 0 800 450"><g/></svg>"#;
        let canvas = parse_svg_canvas(svg).unwrap();
        assert_eq!(canvas.min_x, 0.0);
        assert_eq!(canvas.min_y, 0.0);
        assert_eq!(canvas.width, 800.0);
        assert_eq!(canvas.height, 450.0);

        let no_vb = r#"<?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg" width="640px" height="320.5px"><g/></svg>"#;
        let canvas2 = parse_svg_canvas(no_vb).unwrap();
        assert_eq!(canvas2.width, 640.0);
        assert_eq!(canvas2.height, 320.5);
    }

    #[test]
    fn composes_layers_in_exact_order_and_geometry() {
        let assets = ProfileAssets {
            background_hex: "#FBFBF4",
            pattern: EmbeddedPng {
                width: 1179,
                height: 2556,
                data_uri: "data:image/png;base64,PAT".to_owned(),
            },
            wordmark: EmbeddedPng {
                width: 492,
                height: 108,
                data_uri: "data:image/png;base64,WM".to_owned(),
            },
        };
        let input = r#"<svg xmlns="http://www.w3.org/2000/svg" width="700" height="420" viewBox="0 0 700 420"><g class="chart-marks"/></svg>"#;
        let composed = compose_branded_svg(input, &assets, DEFAULT_LOGO_BOTTOM_PX).unwrap();

        let bg_idx = composed.find(r##"fill="#FBFBF4""##).unwrap();
        let pat_idx = composed
            .find(r#"href="data:image/png;base64,PAT""#)
            .unwrap();
        let marks_idx = composed.find(r#"<g class="chart-marks"/>"#).unwrap();
        let wm_idx = composed.find(r#"href="data:image/png;base64,WM""#).unwrap();
        assert!(bg_idx < pat_idx);
        assert!(pat_idx < marks_idx);
        assert!(marks_idx < wm_idx);

        // Pattern: 700 * 2556 / 1179 = 1517.56, y = -(1517.56 - 420) / 2 = -548.78
        assert!(composed.contains(
            r#"x="0" y="-548.78" width="700" height="1517.56" preserveAspectRatio="xMidYMid slice""#
        ));
        // Wordmark: logo_h = 15, logo_w = 15 * 492 / 108 = 68.33, x = 700 - 29 - 68.33 = 602.67, y = 420 - 14 - 15 = 391
        assert!(composed.contains(
            r#"x="602.67" y="391" width="68.33" height="15" preserveAspectRatio="xMidYMid meet""#
        ));
    }
}
