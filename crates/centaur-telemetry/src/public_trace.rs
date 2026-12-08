//! A private tracer provider for explicitly authorized execution transcripts.
//! It is never registered with the process-wide tracing subscriber.
use std::{
    collections::{HashMap, HashSet},
    env,
    time::{Duration, SystemTime},
};

use opentelemetry::{
    Context, KeyValue,
    trace::{Span as _, TraceContextExt as _, Tracer as _, TracerProvider as _},
};
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::{Resource, trace::SdkTracerProvider};
use serde_json::{Value, json};

#[derive(Clone)]
pub struct PublicTracer(SdkTracerProvider);

impl PublicTracer {
    pub fn new(provider: SdkTracerProvider) -> Self {
        Self(provider)
    }

    pub async fn from_env() -> Result<Option<Self>, &'static str> {
        let endpoint = env::var("CENTAUR_PUBLIC_TRACE_OTLP_ENDPOINT").unwrap_or_default();
        if endpoint.trim().is_empty() {
            return Ok(None);
        }
        // The SDK merges ambient OTLP headers even with explicit programmatic headers.
        if [
            "OTEL_EXPORTER_OTLP_HEADERS",
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
        ]
        .iter()
        .any(|key| env::var_os(key).is_some())
        {
            return Err("public tracing requires dedicated OTLP headers");
        }
        let url =
            reqwest::Url::parse(endpoint.trim()).map_err(|_| "invalid public trace endpoint")?;
        if url.scheme() != "https"
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("public trace endpoint must be a credential-free HTTPS URL");
        }
        let token = env::var("CENTAUR_PUBLIC_TRACE_OTLP_BEARER_TOKEN")
            .map_err(|_| "missing public trace credential")?;
        if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("invalid public trace credential");
        }
        let mut headers = HashMap::from([("Authorization".to_owned(), format!("Bearer {token}"))]);
        if let Ok(dataset) = env::var("CENTAUR_PUBLIC_TRACE_OTLP_DATASET")
            && !dataset.is_empty()
        {
            reqwest::header::HeaderValue::from_str(&dataset)
                .map_err(|_| "invalid public trace dataset")?;
            headers.insert("X-Axiom-Dataset".into(), dataset);
        }
        tokio::task::spawn_blocking(move || {
            let client = reqwest::blocking::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(|_| "public trace HTTP client initialization failed")?;
            let exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_http()
                .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
                .with_endpoint(url.to_string())
                .with_headers(headers)
                .with_http_client(client)
                .build()
                .map_err(|_| "public trace exporter initialization failed")?;
            Ok(Some(Self(
                SdkTracerProvider::builder()
                    .with_resource(
                        Resource::builder_empty()
                            .with_service_name("centaur-api-rs")
                            .build(),
                    )
                    .with_batch_exporter(exporter)
                    .build(),
            )))
        })
        .await
        .map_err(|_| "public trace initializer stopped")?
    }

    pub fn flush(&self) {
        if self.0.force_flush().is_err() {
            tracing::warn!("public trace flush failed");
        }
    }

    pub fn execution(
        &self,
        thread: &str,
        execution: &str,
        sandbox: &str,
        principal: &str,
        harness: &str,
        start: SystemTime,
    ) -> PublicExecution {
        let tracer = self.0.tracer("centaur.api_rs.public");
        let thread_key = KeyValue::new("centaur.thread_key", thread.to_owned());
        let execution_id = KeyValue::new("centaur.execution_id", execution.to_owned());
        let root = tracer
            .span_builder("centaur.api_rs.public_execution")
            .with_start_time(start)
            .with_attributes(vec![
                thread_key.clone(),
                execution_id.clone(),
                KeyValue::new("centaur.sandbox_id", sandbox.to_owned()),
                KeyValue::new("centaur.principal", principal.to_owned()),
                KeyValue::new("centaur.harness", harness.to_owned()),
                KeyValue::new("lmnr.association.properties.session_id", thread.to_owned()),
            ])
            .start_with_context(&tracer, &Context::new());
        let root = Context::new().with_span(root);
        let turn = tracer
            .span_builder("chat")
            .with_start_time(start)
            .with_attributes([
                KeyValue::new("gen_ai.operation.name", "chat"),
                thread_key.clone(),
                execution_id.clone(),
            ])
            .start_with_context(&tracer, &root);
        PublicExecution {
            tracer,
            root,
            turn: Context::new().with_span(turn),
            thread_key,
            execution_id,
            seen: HashSet::new(),
            started: HashMap::new(),
            input: Messages::default(),
            output: Messages::default(),
        }
    }
}

pub struct PublicExecution {
    tracer: opentelemetry_sdk::trace::SdkTracer,
    root: Context,
    turn: Context,
    thread_key: KeyValue,
    execution_id: KeyValue,
    seen: HashSet<String>,
    started: HashMap<String, SystemTime>,
    input: Messages,
    output: Messages,
}

fn bounded(text: &str, limit: usize) -> &str {
    &text[..text.floor_char_boundary(text.len().min(limit))]
}

/// Append complete JSON messages; the byte budget includes escaping, delimiters and brackets.
#[derive(Default)]
struct Messages(String);

impl Messages {
    fn add(&mut self, role: &str, text: &str) {
        const LIMIT: usize = 60 * 1024;
        let room = LIMIT.saturating_sub(self.0.len() + 2);
        let encode = |s: &str| json!({"role":role, "content":s}).to_string();
        let mut text = bounded(text, room);
        let mut encoded = encode(text);
        if encoded.len() > room {
            if encode("").len() >= room {
                return;
            }
            let (mut lo, mut hi) = (0, text.len());
            while lo < hi {
                let mid = lo + (hi - lo).div_ceil(2);
                if encode(bounded(text, mid)).len() <= room {
                    lo = mid;
                } else {
                    hi = mid - 1;
                }
            }
            text = bounded(text, lo);
            encoded = encode(text);
        }
        self.0.push(if self.0.is_empty() { '[' } else { ',' });
        self.0.push_str(&encoded);
    }

    fn finish(mut self) -> String {
        if self.0.is_empty() {
            self.0.push('[');
        }
        self.0.push(']');
        self.0
    }
}

impl PublicExecution {
    pub fn observe(&mut self, wire: &Value, turn_id: &str, at: SystemTime) {
        let p = &wire["params"];
        if p["turnId"].as_str() != Some(turn_id) {
            return;
        }
        let item = &p["item"];
        match wire["method"].as_str() {
            Some("item/started") => {
                if let Some(id) = item["id"].as_str() {
                    self.started.entry(id.to_owned()).or_insert(at);
                }
            }
            Some("item/completed") => self.item(item, at),
            _ => {}
        }
    }

    fn item(&mut self, item: &Value, at: SystemTime) {
        let Some(id) = item["id"].as_str().filter(|id| !id.is_empty()) else {
            return;
        };
        if !self.seen.insert(id.to_owned()) {
            return;
        }
        let start = self.started.remove(id);
        let kind = item["type"].as_str().unwrap_or("");
        match kind {
            "userMessage" => {
                if let Some(parts) = item["content"].as_array() {
                    for part in parts {
                        if part["type"] == "text"
                            && let Some(text) = part["text"].as_str()
                        {
                            self.input.add("user", text);
                        }
                    }
                }
            }
            "agentMessage" => {
                if let Some(text) = item["text"].as_str() {
                    self.output.add("assistant", text);
                }
            }
            "commandExecution" | "dynamicToolCall" | "mcpToolCall" => {
                let name = item["tool"].as_str().unwrap_or(kind);
                let status = item["status"].as_str().unwrap_or("unknown");
                let start = item["durationMs"]
                    .as_u64()
                    .and_then(|ms| at.checked_sub(Duration::from_millis(ms)))
                    .or(start)
                    .unwrap_or(at);
                let mut span = self
                    .tracer
                    .span_builder("execute_tool")
                    .with_start_time(start.min(at))
                    .with_attributes([
                        KeyValue::new("gen_ai.operation.name", "execute_tool"),
                        self.thread_key.clone(),
                        self.execution_id.clone(),
                        KeyValue::new("tool.name", bounded(name, 8192).to_owned()),
                        KeyValue::new("tool.status", bounded(status, 128).to_owned()),
                        KeyValue::new("centaur.item_id", id.to_owned()),
                    ])
                    .start_with_context(&self.tracer, &self.turn);
                if let Some(cmd) = item["command"]
                    .as_str()
                    .or_else(|| item.pointer("/arguments/command").and_then(Value::as_str))
                {
                    span.set_attribute(KeyValue::new(
                        "tool.command",
                        bounded(cmd, 8192).to_owned(),
                    ));
                }
                let mut output = String::new();
                if let Some(text) = item["aggregatedOutput"].as_str() {
                    output.push_str(bounded(text, 16384));
                } else if let Some(parts) = item["contentItems"]
                    .as_array()
                    .or_else(|| item.pointer("/result/content").and_then(Value::as_array))
                {
                    for text in parts.iter().filter_map(|v| v["text"].as_str()) {
                        if output.len() == 16384 {
                            break;
                        }
                        if !output.is_empty() {
                            output.push('\n');
                        }
                        output.push_str(bounded(text, 16384 - output.len()));
                    }
                }
                if !output.is_empty() {
                    span.set_attribute(KeyValue::new("tool.output", output));
                }
                span.end_with_timestamp(at);
            }
            _ => {}
        }
    }

    pub fn finish(mut self, params: &Value, execution_status: &str, at: SystemTime) {
        if let Some(items) = params["turn"]["items"].as_array() {
            for item in items {
                self.item(item, at);
            }
        }
        let completion = &params["centaurCompletion"];
        let turn = self.turn.span();
        if let Some(model) = completion["model"].as_str() {
            turn.set_attribute(KeyValue::new(
                "gen_ai.request.model",
                bounded(model, 1024).to_owned(),
            ));
        }
        let status = params["turn"]["status"]
            .as_str()
            .unwrap_or(execution_status);
        turn.set_attribute(KeyValue::new(
            "centaur.turn_status",
            bounded(status, 128).to_owned(),
        ));
        for name in [
            "input_tokens",
            "output_tokens",
            "cache_creation_input_tokens",
            "cache_read_input_tokens",
            "reasoning_output_tokens",
            "total_tokens",
        ] {
            if let Some(n) = completion["usage"][name].as_i64().filter(|n| *n >= 0) {
                turn.set_attribute(KeyValue::new(format!("gen_ai.usage.{name}"), n));
            }
        }
        if let Some(cost) = completion["estimatedCostUsd"]
            .as_f64()
            .filter(|n| n.is_finite() && *n >= 0.)
        {
            turn.set_attribute(KeyValue::new("gen_ai.usage.cost", cost));
            turn.set_attribute(KeyValue::new("gen_ai.usage.cost_currency", "USD"));
            turn.set_attribute(KeyValue::new("centaur.usage.cost_estimated", true));
        }
        turn.set_attribute(KeyValue::new("gen_ai.input.messages", self.input.finish()));
        turn.set_attribute(KeyValue::new(
            "gen_ai.output.messages",
            self.output.finish(),
        ));
        turn.end_with_timestamp(at);
        self.root.span().end_with_timestamp(at);
    }
}
