//! Bounded Vega-Lite renderer backed by a single shared `vl-convert-rs` converter.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::Semaphore;
use vl_convert_rs::converter::{VlOpts, svg_to_png};
use vl_convert_rs::{VlConverter, VlVersion};

use crate::branding::{
    BrandAssetStore, BrandingProfile, compose_branded_svg, logo_bottom_from_spec,
};
use crate::latex::{LatexError, PreparedLatex, render_latex_svg};
use crate::spec::{OutputFormat, SpecError, prepare_spec, validate_scale};

/// One process-wide `VlConverter`, matching `vl-convert-python`.
/// `VlConverter` is cheaply `Clone` (it wraps an `mpsc::Sender` to its internal
/// V8 worker thread), and creating multiple V8 runtimes concurrently in one
/// process is not safe in `vl-convert-rs` 1.9.
static SHARED_CONVERTER: OnceLock<VlConverter> = OnceLock::new();

fn shared_converter() -> VlConverter {
    SHARED_CONVERTER.get_or_init(VlConverter::new).clone()
}

#[derive(Debug)]
pub enum RenderError {
    InvalidSpec(String),
    CompileFailed(String),
    BrandingUnavailable(String),
    Timeout,
    Internal(String),
}

impl From<SpecError> for RenderError {
    fn from(err: SpecError) -> Self {
        Self::InvalidSpec(err.0)
    }
}

impl From<LatexError> for RenderError {
    fn from(err: LatexError) -> Self {
        match err {
            LatexError::InvalidInput(msg) => Self::InvalidSpec(msg),
            LatexError::CompileFailed(msg) => Self::CompileFailed(msg),
            LatexError::Internal(msg) => Self::Internal(msg),
        }
    }
}

pub struct RendererPool {
    permits: Arc<Semaphore>,
    timeout: Duration,
    brand_assets: BrandAssetStore,
}

impl RendererPool {
    #[cfg(test)]
    pub fn new(max_concurrency: usize, timeout: Duration) -> Self {
        Self::with_brand_assets(max_concurrency, timeout, BrandAssetStore::unconfigured())
    }

    pub fn with_brand_assets(
        max_concurrency: usize,
        timeout: Duration,
        brand_assets: BrandAssetStore,
    ) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(max_concurrency.max(1))),
            timeout,
            brand_assets,
        }
    }

    pub async fn render(
        &self,
        spec: Value,
        format: OutputFormat,
        scale: f32,
        branding: Option<BrandingProfile>,
    ) -> Result<Vec<u8>, RenderError> {
        let scale = validate_scale(scale)?;
        let logo_bottom = logo_bottom_from_spec(&spec);
        let prepared = prepare_spec(spec, branding)?;
        let profile_assets = match branding {
            Some(profile) => Some(
                self.brand_assets
                    .get(profile)
                    .map_err(|msg| RenderError::BrandingUnavailable(msg.to_owned()))?
                    .clone(),
            ),
            None => None,
        };

        let permit = tokio::time::timeout(self.timeout, self.permits.clone().acquire_owned())
            .await
            .map_err(|_| RenderError::Timeout)?
            .map_err(|_| RenderError::Internal("renderer pool closed".to_owned()))?;

        let mut converter = shared_converter();
        let vl_opts = VlOpts {
            vl_version: VlVersion::v6_4,
            allowed_base_urls: Some(Vec::new()),
            ..Default::default()
        };

        let mut svg =
            tokio::time::timeout(self.timeout, converter.vegalite_to_svg(prepared, vl_opts))
                .await
                .map_err(|_| RenderError::Timeout)?
                .map_err(|err| RenderError::CompileFailed(err.to_string()))?;

        if let Some(assets) = profile_assets {
            svg = compose_branded_svg(&svg, &assets, logo_bottom).map_err(|err| {
                RenderError::Internal(format!("branding composition failed: {err}"))
            })?;
        }

        match format {
            OutputFormat::Svg => Ok(svg.into_bytes()),
            OutputFormat::Png => {
                let handle = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    svg_to_png(&svg, scale, None)
                });
                tokio::time::timeout(self.timeout, handle)
                    .await
                    .map_err(|_| RenderError::Timeout)?
                    .map_err(|err| {
                        RenderError::Internal(format!("PNG rasterizer task failed: {err}"))
                    })?
                    .map_err(|err| {
                        RenderError::Internal(format!("PNG rasterization failed: {err}"))
                    })
            }
        }
    }

    pub async fn render_latex(
        &self,
        prepared: PreparedLatex,
        format: OutputFormat,
        scale: f32,
    ) -> Result<Vec<u8>, RenderError> {
        let scale = validate_scale(scale)?;

        let permit = tokio::time::timeout(self.timeout, self.permits.clone().acquire_owned())
            .await
            .map_err(|_| RenderError::Timeout)?
            .map_err(|_| RenderError::Internal("renderer pool closed".to_owned()))?;

        let png_scale = matches!(format, OutputFormat::Png).then_some(scale);
        let handle = tokio::task::spawn_blocking(move || -> Result<Vec<u8>, RenderError> {
            let _permit = permit;
            let svg = render_latex_svg(&prepared, png_scale)?;
            match format {
                OutputFormat::Svg => Ok(svg.into_bytes()),
                OutputFormat::Png => svg_to_png(&svg, scale, None).map_err(|err| {
                    RenderError::Internal(format!("PNG rasterization failed: {err}"))
                }),
            }
        });

        tokio::time::timeout(self.timeout, handle)
            .await
            .map_err(|_| RenderError::Timeout)?
            .map_err(|err| RenderError::Internal(format!("LaTeX render task failed: {err}")))?
    }
}
