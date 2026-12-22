//! Stateless HTTP service rendering declarative Vega-Lite specifications and LaTeX math to PNG or SVG.

mod branding;
mod latex;
mod render;
mod spec;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::branding::{BrandAssetStore, BrandingProfile};
use crate::latex::{
    DEFAULT_BACKGROUND, DEFAULT_COLOR, DEFAULT_FONT_SIZE_PT, DEFAULT_PADDING_PT, prepare_latex,
};
use crate::render::{RenderError, RendererPool};
use crate::spec::OutputFormat;

const MAX_REQUEST_BODY_BYTES: usize = 3 * 1024 * 1024;
const MAX_LATEX_REQUEST_BODY_BYTES: usize = 32 * 1024;
const DEFAULT_SCALE: f32 = 2.0;

#[derive(Debug, Parser)]
#[command(name = "centaur-chart-renderer")]
struct Args {
    #[arg(long, env = "BIND_ADDR", default_value = "0.0.0.0:8080")]
    bind: SocketAddr,

    #[arg(long, env = "CHART_RENDERER_MAX_CONCURRENCY", default_value_t = 4)]
    max_concurrency: usize,

    #[arg(long, env = "CHART_RENDERER_TIMEOUT_SECONDS", default_value_t = 30)]
    timeout_seconds: u64,

    #[arg(long, env = "CHART_RENDERER_BRAND_ASSETS_DIR")]
    brand_assets_dir: Option<PathBuf>,

    #[arg(long, env = "CHART_RENDERER_FONT_DIR")]
    font_dir: Option<PathBuf>,
}

#[derive(Clone)]
struct AppState {
    pool: Arc<RendererPool>,
}

#[derive(Debug, Deserialize)]
struct RenderRequest {
    spec: Value,
    #[serde(default)]
    format: OutputFormat,
    #[serde(default = "default_scale")]
    scale: f32,
    #[serde(default)]
    branding: Option<BrandingProfile>,
}

#[derive(Debug, Deserialize)]
struct RenderLatexRequest {
    latex: String,
    #[serde(default)]
    format: OutputFormat,
    #[serde(default = "default_scale")]
    scale: f32,
    #[serde(default = "default_display")]
    display: bool,
    #[serde(default = "default_font_size")]
    font_size: f64,
    #[serde(default = "default_color")]
    color: String,
    #[serde(default = "default_background")]
    background: String,
    #[serde(default = "default_padding")]
    padding: f64,
}

fn default_scale() -> f32 {
    DEFAULT_SCALE
}

fn default_display() -> bool {
    true
}

fn default_font_size() -> f64 {
    DEFAULT_FONT_SIZE_PT
}

fn default_color() -> String {
    DEFAULT_COLOR.to_owned()
}

fn default_background() -> String {
    DEFAULT_BACKGROUND.to_owned()
}

fn default_padding() -> f64 {
    DEFAULT_PADDING_PT
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route(
            "/render",
            post(render_chart).layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES)),
        )
        .route(
            "/render/latex",
            post(render_latex).layer(DefaultBodyLimit::max(MAX_LATEX_REQUEST_BODY_BYTES)),
        )
        .with_state(state)
}

async fn healthz() -> Json<Value> {
    Json(json!({ "ok": true }))
}

async fn render_chart(
    State(state): State<AppState>,
    payload: Result<Json<RenderRequest>, JsonRejection>,
) -> Response {
    let Json(req) = match payload {
        Ok(req) => req,
        Err(rejection) => {
            let status = match rejection {
                JsonRejection::JsonDataError(_) | JsonRejection::JsonSyntaxError(_) => {
                    StatusCode::BAD_REQUEST
                }
                _ => rejection.status(),
            };
            let message = rejection.body_text();
            warn!(status = status.as_u16(), error = %message, "chart render request rejected");
            return (status, Json(json!({ "error": message }))).into_response();
        }
    };

    let started = Instant::now();
    let format = req.format;
    let scale = req.scale;
    let branding = req.branding;

    render_response(
        state.pool.render(req.spec, format, scale, branding).await,
        "chart",
        format,
        scale,
        branding,
        started,
    )
}

async fn render_latex(
    State(state): State<AppState>,
    Json(req): Json<RenderLatexRequest>,
) -> Response {
    let started = Instant::now();
    let format = req.format;
    let scale = req.scale;

    let result = match prepare_latex(
        &req.latex,
        req.display,
        req.font_size,
        &req.color,
        &req.background,
        req.padding,
    ) {
        Ok(prepared) => state.pool.render_latex(prepared, format, scale).await,
        Err(err) => Err(err.into()),
    };

    render_response(result, "latex", format, scale, None, started)
}

fn render_response(
    result: Result<Vec<u8>, RenderError>,
    kind: &'static str,
    format: OutputFormat,
    scale: f32,
    branding: Option<BrandingProfile>,
    started: Instant,
) -> Response {
    match result {
        Ok(bytes) => {
            let duration_ms = started.elapsed().as_millis() as u64;
            info!(
                kind,
                format = format.as_str(),
                scale,
                branding = branding.map(BrandingProfile::as_str),
                bytes = bytes.len(),
                duration_ms,
                status = 200,
                "rendered"
            );
            (
                StatusCode::OK,
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static(format.content_type()),
                )],
                bytes,
            )
                .into_response()
        }
        Err(err) => {
            let duration_ms = started.elapsed().as_millis() as u64;
            let (status, message) = match err {
                RenderError::InvalidSpec(msg) | RenderError::CompileFailed(msg) => {
                    (StatusCode::BAD_REQUEST, msg)
                }
                RenderError::BrandingUnavailable(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg),
                RenderError::Timeout => (
                    StatusCode::GATEWAY_TIMEOUT,
                    format!("{kind} render timed out"),
                ),
                RenderError::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg),
            };
            warn!(
                kind,
                format = format.as_str(),
                scale,
                branding = branding.map(BrandingProfile::as_str),
                duration_ms,
                status = status.as_u16(),
                error = %message,
                "render failed"
            );
            (status, Json(json!({ "error": message }))).into_response()
        }
    }
}

async fn shutdown() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,swc_ecma_codegen=off")),
        )
        .init();

    let args = Args::parse();
    let max_concurrency = args.max_concurrency.max(1);
    let timeout = Duration::from_secs(args.timeout_seconds.max(1));
    let brand_assets_dir = args
        .brand_assets_dir
        .filter(|path| !path.as_os_str().is_empty());
    let font_dir = args.font_dir.filter(|path| !path.as_os_str().is_empty());

    if let Some(ref dir) = font_dir {
        if !dir.is_dir() {
            return Err(format!(
                "CHART_RENDERER_FONT_DIR does not exist or is not a directory: {}",
                dir.display()
            )
            .into());
        }
        let dir_str = dir.to_str().ok_or_else(|| {
            format!(
                "CHART_RENDERER_FONT_DIR is not valid UTF-8: {}",
                dir.display()
            )
        })?;
        vl_convert_rs::text::register_font_directory(dir_str)?;
        info!(font_dir = %dir.display(), "registered custom font directory");
    }

    let brand_assets = BrandAssetStore::load(brand_assets_dir.as_deref());
    if let Some(ref dir) = brand_assets_dir {
        let errors = brand_assets.load_errors();
        if errors.is_empty() {
            info!(brand_assets_dir = %dir.display(), "loaded chart branding assets");
        } else {
            for (profile, err) in errors {
                warn!(
                    brand_assets_dir = %dir.display(),
                    branding = profile.as_str(),
                    error = err,
                    "chart branding profile unavailable"
                );
            }
        }
    }

    let state = AppState {
        pool: Arc::new(RendererPool::with_brand_assets(
            max_concurrency,
            timeout,
            brand_assets,
        )),
    };
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(args.bind).await?;
    info!(
        bind = %args.bind,
        max_concurrency,
        timeout_seconds = timeout.as_secs(),
        brand_assets_configured = brand_assets_dir.is_some(),
        "chart renderer listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    fn init_test_tracing() {
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(EnvFilter::new("warn,swc_ecma_codegen=off"))
                .try_init();
        });
    }

    fn test_app() -> Router {
        init_test_tracing();
        router(AppState {
            pool: Arc::new(RendererPool::new(2, Duration::from_secs(30))),
        })
    }

    fn bar_spec() -> Value {
        json!({
            "data": {"values": [{"label": "A", "value": 3}, {"label": "B", "value": 5}]},
            "mark": "bar",
            "encoding": {
                "x": {"field": "label", "type": "nominal"},
                "y": {"field": "value", "type": "quantitative"}
            }
        })
    }

    async fn post_json(
        app: Router,
        uri: &str,
        payload: Value,
    ) -> (StatusCode, Option<String>, Vec<u8>) {
        let req = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(serde_json::to_vec(&payload).unwrap()))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        let body = to_bytes(resp.into_body(), 10 * 1024 * 1024)
            .await
            .unwrap()
            .to_vec();
        (status, content_type, body)
    }

    async fn post_render(app: Router, payload: Value) -> (StatusCode, Option<String>, Vec<u8>) {
        post_json(app, "/render", payload).await
    }

    async fn post_render_latex(
        app: Router,
        payload: Value,
    ) -> (StatusCode, Option<String>, Vec<u8>) {
        post_json(app, "/render/latex", payload).await
    }

    #[tokio::test]
    async fn healthz_returns_ok() {
        let req = Request::builder()
            .uri("/healthz")
            .body(Body::empty())
            .unwrap();
        let resp = test_app().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn renders_inline_spec_to_png_with_default_size() {
        let (status, content_type, body) = post_render(
            test_app(),
            json!({ "spec": bar_spec(), "format": "png", "scale": 1.0 }),
        )
        .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type.as_deref(), Some("image/png"));
        assert!(body.starts_with(b"\x89PNG"));
        let width = u32::from_be_bytes(body[16..20].try_into().unwrap());
        let height = u32::from_be_bytes(body[20..24].try_into().unwrap());
        assert_eq!((width, height), (800, 450));
    }

    #[tokio::test]
    async fn renders_inline_spec_to_svg_with_default_style() {
        let (status, content_type, body) =
            post_render(test_app(), json!({ "spec": bar_spec(), "format": "svg" })).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            content_type.as_deref(),
            Some("image/svg+xml; charset=utf-8")
        );
        let svg = String::from_utf8(body).unwrap();
        assert!(svg[..500.min(svg.len())].contains("<svg"));
        assert!(svg.contains("#F8F9FA"));
        assert!(svg.contains("#0072B2"));
        assert!(svg.contains("Inter"));
        assert!(!svg.contains("data:image/png;base64,"));
    }

    #[tokio::test]
    async fn rejects_external_data_url() {
        let (status, _, body) = post_render(
            test_app(),
            json!({
                "spec": {
                    "data": {"url": "https://example.com/data.csv"},
                    "mark": "bar",
                    "encoding": {"x": {"field": "category", "type": "nominal"}}
                }
            }),
        )
        .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("External data URLs are not allowed"));
    }

    #[tokio::test]
    async fn rejects_invalid_vega_lite_spec() {
        let (status, _, _) = post_render(
            test_app(),
            json!({ "spec": { "mark": { "type": "not-a-mark" } } }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn renders_latex_to_png() {
        let (status, content_type, body) = post_render_latex(
            test_app(),
            json!({
                "latex": r"\int_0^\infty e^{-x^2}\,dx = \frac{\sqrt{\pi}}{2}",
                "format": "png",
                "scale": 2.0
            }),
        )
        .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type.as_deref(), Some("image/png"));
        assert!(body.starts_with(b"\x89PNG"));
        let width = u32::from_be_bytes(body[16..20].try_into().unwrap());
        let height = u32::from_be_bytes(body[20..24].try_into().unwrap());
        assert!(width > 50 && height > 30);
    }

    #[tokio::test]
    async fn renders_latex_to_svg_with_options() {
        let (status, content_type, body) = post_render_latex(
            test_app(),
            json!({
                "latex": r"$$E = mc^2$$",
                "format": "svg",
                "color": "#0072B2",
                "background": "transparent",
                "padding": 10
            }),
        )
        .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            content_type.as_deref(),
            Some("image/svg+xml; charset=utf-8")
        );
        let svg = String::from_utf8(body).unwrap();
        assert!(svg.contains("<svg "));
        assert!(svg.contains("<path"));
        assert!(svg.contains(r##"fill="#0072b2""##));
        assert!(!svg.contains("<rect "));
    }

    #[tokio::test]
    async fn rejects_invalid_latex() {
        let (status, _, body) =
            post_render_latex(test_app(), json!({ "latex": r"\frac{1}" })).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("error"));
    }

    #[tokio::test]
    async fn rejects_empty_latex() {
        let (status, _, body) = post_render_latex(test_app(), json!({ "latex": "   " })).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("must not be empty"));
    }

    #[tokio::test]
    async fn rejects_non_ascii_color_without_panicking() {
        let (status, _, _) =
            post_render_latex(test_app(), json!({ "latex": "x", "color": "#éx" })).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    fn temp_brand_assets_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "centaur-chart-renderer-test-{}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let make_png = |w: u32, h: u32, fill: &str| {
            let svg = format!(
                r#"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}"><rect width="{w}" height="{h}" fill="{fill}"/></svg>"#
            );
            vl_convert_rs::converter::svg_to_png(&svg, 1.0, None).unwrap()
        };

        std::fs::write(
            dir.join("fin-pattern-dark.png"),
            make_png(118, 256, "rgba(31,38,23,0.08)"),
        )
        .unwrap();
        std::fs::write(dir.join("fin-green.png"), make_png(492, 108, "#1F2617")).unwrap();
        std::fs::write(
            dir.join("fin-pattern-light.png"),
            make_png(118, 256, "rgba(231,231,197,0.08)"),
        )
        .unwrap();
        std::fs::write(dir.join("fin-yellow.png"), make_png(492, 108, "#E7E7C5")).unwrap();
        dir
    }

    fn branded_test_app(dir: &std::path::Path) -> Router {
        init_test_tracing();
        router(AppState {
            pool: Arc::new(RendererPool::with_brand_assets(
                2,
                Duration::from_secs(30),
                BrandAssetStore::load(Some(dir)),
            )),
        })
    }

    #[tokio::test]
    async fn renders_fin_cream_and_fin_forest_branded_svg_and_png() {
        let dir = temp_brand_assets_dir("profiles");

        for (profile, expected_bg) in [("fin_cream", "#FBFBF4"), ("fin_forest", "#1F2617")] {
            let (status, content_type, body) = post_render(
                branded_test_app(&dir),
                json!({
                    "spec": bar_spec(),
                    "format": "svg",
                    "branding": profile
                }),
            )
            .await;

            assert_eq!(status, StatusCode::OK, "profile {profile} SVG failed");
            assert_eq!(
                content_type.as_deref(),
                Some("image/svg+xml; charset=utf-8")
            );
            let svg = String::from_utf8(body).unwrap();
            let bg_needle =
                format!(r#"<rect x="0" y="0" width="800" height="450" fill="{expected_bg}"/>"#);
            let bg_idx = svg
                .find(&bg_needle)
                .unwrap_or_else(|| panic!("missing bg rect for {profile}"));
            let pat_idx = svg
                .find(r#"preserveAspectRatio="xMidYMid slice"/>"#)
                .unwrap_or_else(|| panic!("missing pattern image for {profile}"));
            let marks_idx = svg
                .find(r#"class="mark-rect"#)
                .unwrap_or_else(|| panic!("missing Vega chart marks for {profile}"));
            let wm_idx = svg
                .find(r#"x="702.67" y="421" width="68.33" height="15" preserveAspectRatio="xMidYMid meet"/>"#)
                .unwrap_or_else(|| panic!("missing wordmark image for {profile}"));
            assert!(bg_idx < pat_idx && pat_idx < marks_idx && marks_idx < wm_idx);
            assert!(
                !svg.contains("#F8F9FA"),
                "default unbranded background must not paint over {profile}"
            );

            let (png_status, png_ct, png_body) = post_render(
                branded_test_app(&dir),
                json!({
                    "spec": bar_spec(),
                    "format": "png",
                    "scale": 1.0,
                    "branding": profile
                }),
            )
            .await;
            assert_eq!(png_status, StatusCode::OK, "profile {profile} PNG failed");
            assert_eq!(png_ct.as_deref(), Some("image/png"));
            assert!(png_body.starts_with(b"\x89PNG"));
            let width = u32::from_be_bytes(png_body[16..20].try_into().unwrap());
            let height = u32::from_be_bytes(png_body[20..24].try_into().unwrap());
            assert_eq!((width, height), (800, 450));
            assert!(png_body.len() > 1_000);
        }

        // Verify resvg actually rasterizes the embedded data-URI wordmark (changing
        // the wordmark asset changes the rendered PNG bytes).
        let (before_status, _, before_png) = post_render(
            branded_test_app(&dir),
            json!({
                "spec": bar_spec(),
                "format": "png",
                "scale": 1.0,
                "branding": "fin_cream"
            }),
        )
        .await;
        assert_eq!(before_status, StatusCode::OK);
        let alt_svg = r##"<svg xmlns="http://www.w3.org/2000/svg" width="492" height="108" viewBox="0 0 492 108"><rect width="492" height="108" fill="#FF00FF"/></svg>"##;
        std::fs::write(
            dir.join("fin-green.png"),
            vl_convert_rs::converter::svg_to_png(alt_svg, 1.0, None).unwrap(),
        )
        .unwrap();
        let (after_status, _, after_png) = post_render(
            branded_test_app(&dir),
            json!({
                "spec": bar_spec(),
                "format": "png",
                "scale": 1.0,
                "branding": "fin_cream"
            }),
        )
        .await;
        assert_eq!(after_status, StatusCode::OK);
        assert_ne!(
            before_png, after_png,
            "embedded base64 wordmark must be rasterized into the PNG"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn honors_usermeta_logo_bottom_and_custom_non_transparent_background() {
        let dir = temp_brand_assets_dir("custom-opts");

        let mut spec_with_footer = bar_spec();
        spec_with_footer["usermeta"] = json!({"fin": {"logo_bottom": 16}});
        let (status, _, body) = post_render(
            branded_test_app(&dir),
            json!({
                "spec": spec_with_footer,
                "format": "svg",
                "branding": "fin_cream"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let svg = String::from_utf8(body).unwrap();
        assert!(svg.contains(r#"x="702.67" y="419" width="68.33" height="15""#));

        let mut spec_with_custom_bg = bar_spec();
        spec_with_custom_bg["background"] = json!("#123456");
        let (bg_status, _, bg_body) = post_render(
            branded_test_app(&dir),
            json!({
                "spec": spec_with_custom_bg,
                "format": "svg",
                "branding": "fin_cream"
            }),
        )
        .await;
        assert_eq!(bg_status, StatusCode::OK);
        let bg_svg = String::from_utf8(bg_body).unwrap();
        assert!(bg_svg.contains("#123456"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn renders_branded_faceted_spec_using_actual_svg_dimensions() {
        let dir = temp_brand_assets_dir("facet");
        let faceted = json!({
            "data": {
                "values": [
                    {"group": "G1", "x": "A", "y": 4},
                    {"group": "G1", "x": "B", "y": 7},
                    {"group": "G2", "x": "A", "y": 3},
                    {"group": "G2", "x": "B", "y": 9}
                ]
            },
            "mark": "bar",
            "encoding": {
                "column": {"field": "group", "type": "nominal"},
                "x": {"field": "x", "type": "nominal"},
                "y": {"field": "y", "type": "quantitative"}
            }
        });

        let (status, _, body) = post_render(
            branded_test_app(&dir),
            json!({
                "spec": faceted,
                "format": "png",
                "scale": 1.0,
                "branding": "fin_cream"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.starts_with(b"\x89PNG"));
        let width = u32::from_be_bytes(body[16..20].try_into().unwrap());
        let height = u32::from_be_bytes(body[20..24].try_into().unwrap());
        assert!(width > 0 && height > 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rejects_unknown_branding_value_with_400() {
        for bad in [
            json!("unknown_profile"),
            json!("https://example.com/logo.svg"),
            json!("/etc/passwd"),
            json!(123),
        ] {
            let (status, _, body) = post_render(
                test_app(),
                json!({
                    "spec": bar_spec(),
                    "branding": bad
                }),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "expected 400 for {bad}");
            let parsed: Value = serde_json::from_slice(&body).unwrap();
            assert!(parsed["error"].as_str().is_some());
        }
    }

    #[tokio::test]
    async fn fails_closed_when_branding_assets_dir_not_configured_or_incomplete() {
        let (status, _, body) = post_render(
            test_app(),
            json!({
                "spec": bar_spec(),
                "branding": "fin_cream"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("CHART_RENDERER_BRAND_ASSETS_DIR"));

        let missing_dir = std::env::temp_dir().join(format!(
            "centaur-chart-renderer-missing-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&missing_dir);
        let (missing_status, _, _) = post_render(
            branded_test_app(&missing_dir),
            json!({
                "spec": bar_spec(),
                "branding": "fin_forest"
            }),
        )
        .await;
        assert_eq!(missing_status, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn rejects_external_data_url_even_when_branding_requested() {
        let dir = temp_brand_assets_dir("ext-url");
        let (status, _, body) = post_render(
            branded_test_app(&dir),
            json!({
                "spec": {
                    "data": {"url": "https://example.com/data.csv"},
                    "mark": "bar",
                    "encoding": {"x": {"field": "category", "type": "nominal"}}
                },
                "branding": "fin_cream"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let text = String::from_utf8(body).unwrap();
        assert!(text.contains("External data URLs are not allowed"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
