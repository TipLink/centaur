//! Connector discovery and compilation.
//!
//! A connector is a directory holding `connector.toml` and `index.ts`. Every
//! exported function in `index.ts` is a tool. Helpers shared by connectors
//! live in `_lib/*.ts` next to them and are imported as `../_lib/<name>`. Loading strips TypeScript to
//! JavaScript for QuickJS and emits declarations (without `tsc`) so the brief
//! can show typed signatures.
//!
//! A function whose JSDoc carries `@requires files` only works with the files
//! capability. A catalog loaded without it leaves such functions out of
//! search, the brief and `invoke`, and drops a connector left with none.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

use eyre::{Result, WrapErr, bail, eyre};
use oxc::{
    allocator::Allocator,
    ast::ast::{Declaration, Statement},
    codegen::{Codegen, CodegenOptions, CommentOptions},
    isolated_declarations::{IsolatedDeclarations, IsolatedDeclarationsOptions},
    parser::Parser,
    semantic::SemanticBuilder,
    span::SourceType,
    transformer::{TransformOptions, Transformer},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::search::{self, Document, Hit, Index};

const MANIFEST: &str = "connector.toml";
const ENTRY: &str = "index.ts";
const LIB_DIR: &str = "_lib";
/// Types only; there is no runtime module behind it.
const TYPES_MODULE: &str = "../centaur";
/// Hex characters of the catalog revision that are kept.
const REVISION_CHARS: usize = 16;
/// The JSDoc tag that marks a function as needing the files capability.
const REQUIRES_FILES_TAG: &str = "@requires files";
/// `_lib/files.ts` helpers that throw without the files capability.
const FILES_HELPERS: [&str; 3] = ["requireFiles", "downloadTo", "saveBytes"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    description: String,
    // Parsed by the control plane (proxy config); the runtime only checks
    // they are well-formed arrays.
    #[serde(default)]
    #[expect(dead_code, reason = "validated here, consumed by the control plane")]
    secrets: Vec<toml::Value>,
    #[serde(default)]
    #[expect(dead_code, reason = "validated here, consumed by the control plane")]
    optional_secrets: Vec<toml::Value>,
    /// Whether this connector enforces `ctx.asOf` point-in-time cutoffs.
    #[serde(default)]
    as_of: bool,
    /// Whether this connector is exposed only in MCP Code Mode (`serve`).
    #[serde(default)]
    mcp_only: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct Function {
    pub name: String,
    pub doc: String,
    /// `name(args: {...}): Promise<...>` as cells call it (no `ctx`).
    pub signature: String,
    /// Tagged `@requires files`: callable only with the files capability.
    #[serde(skip)]
    pub requires_files: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct Connector {
    pub name: String,
    pub description: String,
    #[serde(skip)]
    pub dir: PathBuf,
    /// QuickJS bytecode for the compiled ES module, built once per load and
    /// loaded into a fresh runtime for every call.
    #[serde(skip)]
    pub bytecode: Arc<[u8]>,
    pub functions: Vec<Function>,
    /// `.d.ts` text for the module, with the `ctx` parameter removed.
    pub declarations: String,
    /// Comment-free signatures, parameter-referenced local types, and shallow
    /// 1-hop return-type wrappers scoped to `declare module "tools.<name>"`.
    #[serde(skip)]
    pub ambient_declarations: String,
    /// Whether this connector enforces `ctx.asOf` point-in-time cutoffs.
    #[serde(skip)]
    pub as_of: bool,
    /// Whether this connector is exposed only in MCP Code Mode (`serve`).
    #[serde(skip)]
    pub mcp_only: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    pub connectors: BTreeMap<String, Connector>,
    /// Shared helper modules by name (`_lib/<name>.ts`), as bytecode.
    pub libs: Arc<BTreeMap<String, Arc<[u8]>>>,
    /// Content hash of the connector roots this catalog was loaded from.
    /// `/healthz` and `/search` report it; a hot reload compares it.
    pub revision: String,
    /// Whether this catalog keeps `@requires files` functions.
    pub files: bool,
    /// Whether this catalog keeps `mcp_only = true` connectors.
    pub include_mcp_only: bool,
    /// One BM25 document per connector function, built with the catalog.
    search: Index,
    pub deployment_policy: Policy,
}

/// Default byte budget for an ambient TypeScript catalog (~28k tokens), sized so
/// curated ~30–35 connector deployments stay in full-signature mode with headroom
/// while large unrestricted catalogs fall back to a compact index.
pub const DEFAULT_AMBIENT_MAX_BYTES: usize = 112_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AmbientCatalog {
    pub ambient: String,
    pub truncated: bool,
}

impl Catalog {
    /// Load every non-MCP-only connector under `roots`. Later roots shadow
    /// earlier ones by connector name, matching overlay order. `files` is
    /// whether the runner has the files capability; without it,
    /// `@requires files` functions are left out.
    #[cfg(test)]
    pub fn load(roots: &[PathBuf], files: bool) -> Result<Self> {
        Self::load_with_mcp(roots, files, false)
    }

    /// Load connectors under `roots`, optionally including `mcp_only = true`
    /// connectors (only enabled by MCP Code Mode `serve`).
    pub fn load_with_mcp(roots: &[PathBuf], files: bool, include_mcp_only: bool) -> Result<Self> {
        // Hash before reading anything. A file that changes during the load
        // then leaves the recorded revision behind the tree, so the next
        // reload check sees a difference and loads again; hashing afterwards
        // could label stale bytecode with the newest revision and never
        // reload it.
        let revision = revision(roots)?;
        // Phase 1: strip types and collect imports. Later roots shadow
        // earlier ones, for connectors and shared modules alike.
        let mut connectors: BTreeMap<String, (Connector, String)> = BTreeMap::new();
        let mut libs: BTreeMap<String, String> = BTreeMap::new();
        let mut imports: Vec<(String, Vec<Import>)> = Vec::new();
        for root in roots {
            // Overlay roots a principal cannot see are not mounted, and an
            // overlay without connectors has no root: expected, not a problem.
            if !root.is_dir() {
                tracing::info!(root = %root.display(), "connector root is missing; skipping");
                continue;
            }
            let lib_dir = root.join(LIB_DIR);
            if lib_dir.is_dir() {
                let mut files: Vec<PathBuf> = std::fs::read_dir(&lib_dir)?
                    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                    .filter(|path| path.extension().is_some_and(|ext| ext == "ts"))
                    .collect();
                files.sort();
                for file in files {
                    let name = file
                        .file_stem()
                        .and_then(|stem| stem.to_str())
                        .ok_or_else(|| eyre!("{} has no UTF-8 name", file.display()))?
                        .to_owned();
                    let source = std::fs::read_to_string(&file)?;
                    let compiled = compile_lib(&source, &file)
                        .wrap_err_with(|| format!("loading {}", file.display()))?;
                    imports.push((file.display().to_string(), compiled.imports));
                    libs.insert(name, compiled.js);
                }
            }
            let mut dirs: Vec<PathBuf> = std::fs::read_dir(root)
                .wrap_err_with(|| format!("reading connector root {}", root.display()))?
                .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                .filter(|path| path.join(MANIFEST).is_file())
                .collect();
            dirs.sort();
            for dir in dirs {
                let (connector, connector_imports, js) = load_connector(&dir, files)
                    .wrap_err_with(|| format!("loading connector {}", dir.display()))?;
                imports.push((dir.display().to_string(), connector_imports));
                if let Some((previous, _)) =
                    connectors.insert(connector.name.clone(), (connector, js))
                {
                    tracing::info!(
                        connector = %previous.name,
                        shadowed = %previous.dir.display(),
                        "connector shadowed by a later root"
                    );
                }
            }
        }
        // After shadowing, so an overlay that only offers file functions or
        // marks a connector `mcp_only` still hides the connector it shadows.
        connectors.retain(|name, (connector, _)| {
            if connector.mcp_only && !include_mcp_only {
                tracing::info!(connector = %name, "connector is mcp_only; leaving it out");
                return false;
            }
            let keep = !connector.functions.is_empty();
            if !keep {
                tracing::info!(connector = %name, "every function needs files; leaving the connector out");
            }
            keep
        });
        for (module, imports) in &imports {
            for import in imports {
                check_import(import, &libs).wrap_err_with(|| format!("in {module}"))?;
            }
        }
        // Phase 2: bytecode. QuickJS resolves imports even when only
        // compiling, so every module compiles with the shared modules' JS
        // available.
        let lib_bytecode = libs
            .iter()
            .map(|(name, js)| Ok((name.clone(), bytecode(&format!("lib:{name}"), js, &libs)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let connectors = connectors
            .into_values()
            .map(|(mut connector, js)| {
                connector.bytecode = bytecode(&format!("connector:{}", connector.name), &js, &libs)
                    .wrap_err_with(|| format!("compiling connector {}", connector.name))?;
                Ok((connector.name.clone(), connector))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let search = search::Index::new(
            connectors
                .values()
                .flat_map(|connector| {
                    connector.functions.iter().map(|function| Document {
                        connector: connector.name.clone(),
                        description: connector.description.clone(),
                        function: function.name.clone(),
                        signature: function.signature.clone(),
                        doc: function.doc.clone(),
                    })
                })
                .collect(),
        );
        Ok(Self {
            connectors,
            libs: Arc::new(lib_bytecode),
            revision,
            files,
            include_mcp_only,
            search,
            deployment_policy: Policy::default(),
        })
    }

    fn allows(&self, name: &str, request: Option<&Policy>) -> bool {
        self.deployment_policy.allows(name) && request.is_none_or(|policy| policy.allows(name))
    }

    /// Connectors visible under a policy; no policy means all of them.
    /// When `require_as_of` is true, only connectors declaring `as_of = true`
    /// in their manifest are included.
    pub fn visible<'a>(
        &'a self,
        policy: Option<&'a Policy>,
        require_as_of: bool,
    ) -> impl Iterator<Item = &'a Connector> + 'a {
        self.connectors.values().filter(move |connector| {
            (!require_as_of || connector.as_of) && self.allows(&connector.name, policy)
        })
    }

    /// The connector a request names exactly, when the policy makes it
    /// visible.
    pub fn find<'a>(
        &'a self,
        requested: &str,
        policy: Option<&'a Policy>,
        require_as_of: bool,
    ) -> Option<&'a Connector> {
        self.visible(policy, require_as_of)
            .find(|connector| connector.name == requested)
    }

    /// Compact, policy-filtered TypeScript catalog for ambient system-prompt
    /// injection. Prefers complete input-typed signatures with shallow 1-hop
    /// return wrappers; if they exceed `max_bytes`, falls back to a whole-line
    /// connector + function-name index capped at `max_bytes` (`truncated: true`).
    pub fn ambient(
        &self,
        policy: Option<&Policy>,
        require_as_of: bool,
        max_bytes: usize,
    ) -> AmbientCatalog {
        let mut ambient = String::new();
        let header = |connector: &Connector| {
            let description = single_line_comment_text(&connector.description);
            format!("// tools.{} — {description}", connector.name)
        };
        let ambient_visible = || {
            self.visible(policy, require_as_of)
                .filter(|connector| !connector.mcp_only)
        };
        let complete = ambient_visible().all(|connector| {
            let needed = connector.ambient_declarations.len();
            if needed > max_bytes.saturating_sub(ambient.len()) {
                return false;
            }
            ambient.push_str(&connector.ambient_declarations);
            true
        });
        if !complete {
            ambient.clear();
            for connector in ambient_visible() {
                let names = connector
                    .functions
                    .iter()
                    .map(|f| f.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let line = format!("{}: {names}\n", header(connector));
                if line.len() > max_bytes.saturating_sub(ambient.len()) {
                    break;
                }
                ambient.push_str(&line);
            }
        }
        AmbientCatalog {
            ambient,
            truncated: !complete,
        }
    }

    /// The brief an agent reads before writing a cell.
    pub fn brief(&self, policy: Option<&Policy>, require_as_of: bool) -> String {
        let mut out = String::new();
        for connector in self.visible(policy, require_as_of) {
            out.push_str(&connector_brief(connector));
            out.push('\n');
        }
        out
    }

    /// BM25 search over the catalog, keeping only connectors the policy makes
    /// visible, then truncating to `limit`.
    pub fn search(
        &self,
        query: &str,
        limit: usize,
        policy: Option<&Policy>,
        require_as_of: bool,
    ) -> Vec<Hit> {
        self.search
            .ranked(query)
            .into_iter()
            .filter_map(|(index, _)| self.search.documents().get(index))
            .filter(|document| {
                (!require_as_of
                    || self
                        .connectors
                        .get(&document.connector)
                        .is_some_and(|connector| connector.as_of))
                    && self.allows(&document.connector, policy)
            })
            .take(limit)
            .map(Document::hit)
            .collect()
    }
}

/// One connector's TypeScript declarations, with the header the brief uses.
pub fn connector_brief(connector: &Connector) -> String {
    format!(
        "// ── tools.{} ── {}\n{}\n",
        connector.name,
        connector.description,
        connector.declarations.trim_end()
    )
}

/// Content revision of the connector roots: a hash over every file a load
/// reads (manifests, TypeScript and the shared declarations), in a
/// deterministic order. Missing roots contribute nothing, so a root that is
/// not mounted does not change what a load would do.
pub fn revision(roots: &[PathBuf]) -> Result<String> {
    let mut hash = Sha256::new();
    for (ordinal, root) in roots.iter().enumerate() {
        if !root.is_dir() {
            continue;
        }
        // Overlay order decides shadowing, so it is part of the content.
        hash.update(ordinal.to_be_bytes());
        for file in root_files(root)? {
            let relative = file.strip_prefix(root).unwrap_or(&file);
            hash.update(relative.to_string_lossy().as_bytes());
            hash.update([0]);
            hash.update(
                std::fs::read(&file).wrap_err_with(|| format!("reading {}", file.display()))?,
            );
            hash.update([0]);
        }
    }
    Ok(hex::encode(hash.finalize())[..REVISION_CHARS].to_owned())
}

/// The files under one root that a load depends on, sorted by path.
fn root_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(root)
        .wrap_err_with(|| format!("reading connector root {}", root.display()))?
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .collect();
    entries.sort();
    let mut files = Vec::new();
    for entry in entries {
        if entry.is_dir() {
            // A connector directory, or the shared `_lib` modules.
            let named = entry.file_name().and_then(|name| name.to_str());
            if named != Some(LIB_DIR) && !entry.join(MANIFEST).is_file() {
                continue;
            }
            let mut nested: Vec<PathBuf> = std::fs::read_dir(&entry)
                .wrap_err_with(|| format!("reading {}", entry.display()))?
                .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                .filter(|path| path.is_file() && (path.ends_with(MANIFEST) || is_typescript(path)))
                .collect();
            nested.sort();
            files.extend(nested);
        } else if is_typescript(&entry) {
            // `centaur.d.ts` and any other root-level declarations.
            files.push(entry);
        }
    }
    Ok(files)
}

fn is_typescript(path: &Path) -> bool {
    path.extension().is_some_and(|ext| ext == "ts")
}

/// The shared module an import names, if it names one: `../_lib/<name>` from
/// a connector, `./<name>` from another shared module.
pub fn lib_name(specifier: &str) -> Option<&str> {
    let name = specifier
        .strip_prefix("../_lib/")
        .or_else(|| specifier.strip_prefix("./"))?;
    let name = name
        .strip_suffix(".ts")
        .or_else(|| name.strip_suffix(".js"))
        .unwrap_or(name);
    (!name.is_empty() && !name.contains('/')).then_some(name)
}

#[derive(Debug)]
struct Import {
    specifier: String,
    type_only: bool,
}

fn check_import(import: &Import, libs: &BTreeMap<String, String>) -> Result<()> {
    if import.specifier == TYPES_MODULE {
        if !import.type_only {
            bail!("`{TYPES_MODULE}` holds types only; use `import type`");
        }
        return Ok(());
    }
    match lib_name(&import.specifier) {
        Some(name) if libs.contains_key(name) => Ok(()),
        Some(name) => bail!(
            "imports `{}`, but there is no _lib/{name}.ts",
            import.specifier
        ),
        None => bail!(
            "imports `{}`; connectors may import only `{TYPES_MODULE}` (types) and `../_lib/<name>`",
            import.specifier
        ),
    }
}

fn imports(program: &oxc::ast::ast::Program<'_>) -> Vec<Import> {
    program
        .body
        .iter()
        .filter_map(|statement| match statement {
            Statement::ImportDeclaration(import) => Some(Import {
                specifier: import.source.value.as_str().unwrap_or_default().to_owned(),
                type_only: import.import_kind.is_type(),
            }),
            _ => None,
        })
        .collect()
}

fn load_connector(dir: &Path, files: bool) -> Result<(Connector, Vec<Import>, String)> {
    let name = dir
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| eyre!("connector directory has no UTF-8 name"))?
        .to_owned();
    if !name
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        bail!("connector name {name:?} must be lowercase letters, digits and underscores");
    }
    let manifest: Manifest = toml::from_str(
        &std::fs::read_to_string(dir.join(MANIFEST)).wrap_err("reading connector.toml")?,
    )
    .wrap_err("parsing connector.toml")?;
    let source = std::fs::read_to_string(dir.join(ENTRY)).wrap_err("reading index.ts")?;
    let compiled = compile(&source, &dir.join(ENTRY), files)?;
    if compiled.exported == 0 {
        bail!("index.ts exports no functions");
    }
    // A missing tag only leaves a function visible where it cannot work, so
    // warn instead of refusing a connector an overlay may ship.
    for function in &compiled.untagged_files {
        tracing::warn!(
            "{name}.{function} always needs the files capability; tag its JSDoc `{REQUIRES_FILES_TAG}`"
        );
    }
    // Scope each connector's local types independently, including connectors
    // whose names start with digits and cannot be namespace identifiers.
    let ambient_declarations = format!(
        "declare module \"tools.{name}\"{{\n{}}}\n",
        compiled.ambient_declarations
    );
    let connector = Connector {
        name,
        description: manifest.description.trim().to_owned(),
        dir: dir.to_owned(),
        bytecode: Arc::from([]),
        functions: compiled.functions,
        declarations: compiled.declarations,
        ambient_declarations,
        as_of: manifest.as_of,
        mcp_only: manifest.mcp_only,
    };
    Ok((connector, compiled.imports, compiled.js))
}

/// Compile a module to QuickJS bytecode, in its own runtime so each shared
/// module is declared once. The module name appears in stack traces and is
/// what imports resolve against.
fn bytecode(module_name: &str, js: &str, libs: &BTreeMap<String, String>) -> Result<Arc<[u8]>> {
    let runtime = rquickjs::Runtime::new()?;
    runtime.set_loader(SourceResolver(libs.clone()), SourceLoader(libs.clone()));
    let context = rquickjs::Context::full(&runtime)?;
    context.with(|ctx| {
        let module = rquickjs::Module::declare(ctx.clone(), module_name, js)
            .map_err(|error| eyre!("{}", describe_js_error(&ctx, error)))?;
        let bytes = module
            .write(rquickjs::module::WriteOptions::default())
            .map_err(|error| eyre!("{}", describe_js_error(&ctx, error)))?;
        Ok(Arc::from(bytes))
    })
}

/// Compile-time resolution of shared modules, from their stripped JS.
struct SourceResolver(BTreeMap<String, String>);

impl rquickjs::loader::Resolver for SourceResolver {
    fn resolve<'js>(
        &mut self,
        _ctx: &rquickjs::Ctx<'js>,
        base: &str,
        name: &str,
        _attributes: Option<rquickjs::loader::ImportAttributes<'js>>,
    ) -> rquickjs::Result<String> {
        match lib_name(name) {
            Some(lib) if self.0.contains_key(lib) => Ok(format!("lib:{lib}")),
            _ => Err(rquickjs::Error::new_resolving(base, name)),
        }
    }
}

struct SourceLoader(BTreeMap<String, String>);

impl rquickjs::loader::Loader for SourceLoader {
    fn load<'js>(
        &mut self,
        ctx: &rquickjs::Ctx<'js>,
        name: &str,
        _attributes: Option<rquickjs::loader::ImportAttributes<'js>>,
    ) -> rquickjs::Result<rquickjs::Module<'js, rquickjs::module::Declared>> {
        let js = name
            .strip_prefix("lib:")
            .and_then(|lib| self.0.get(lib))
            .ok_or_else(|| rquickjs::Error::new_loading(name))?;
        rquickjs::Module::declare(ctx.clone(), name, js.as_str())
    }
}

fn describe_js_error(ctx: &rquickjs::Ctx<'_>, error: rquickjs::Error) -> String {
    use rquickjs::CatchResultExt;
    match Err::<(), _>(error).catch(ctx) {
        Err(rquickjs::CaughtError::Exception(exception)) => exception
            .message()
            .unwrap_or_else(|| "invalid module".to_owned()),
        Err(other) => other.to_string(),
        Ok(()) => String::new(),
    }
}

struct Compiled {
    js: String,
    /// The functions this catalog offers: all exports, less `@requires
    /// files` ones when there is no files capability.
    functions: Vec<Function>,
    /// How many functions the module exports, offered or not.
    exported: usize,
    /// Exports that always call a files helper but lack the tag.
    untagged_files: Vec<String>,
    declarations: String,
    ambient_declarations: String,
    imports: Vec<Import>,
}

struct CompiledLib {
    js: String,
    imports: Vec<Import>,
}

/// A shared module: TypeScript stripped, no export rules or declarations.
fn compile_lib(source: &str, path: &Path) -> Result<CompiledLib> {
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, source, SourceType::ts()).parse();
    if !parsed.diagnostics.is_empty() {
        bail!("{}", render(parsed.diagnostics, source));
    }
    let mut program = parsed.program;
    let imports = imports(&program);
    let js = strip_types(&allocator, &mut program, source, path)?;
    Ok(CompiledLib { js, imports })
}

fn strip_types<'a>(
    allocator: &'a Allocator,
    program: &mut oxc::ast::ast::Program<'a>,
    source: &str,
    path: &Path,
) -> Result<String> {
    let semantic = SemanticBuilder::new().build(program);
    if !semantic.diagnostics.is_empty() {
        bail!("{}", render(semantic.diagnostics, source));
    }
    let scoping = semantic.semantic.into_scoping();
    let transformed = Transformer::new(allocator, path, &TransformOptions::default())
        .build_with_scoping(scoping, program);
    if !transformed.diagnostics.is_empty() {
        bail!("{}", render(transformed.diagnostics, source));
    }
    Ok(Codegen::new()
        .with_options(CodegenOptions {
            comments: CommentOptions::disabled(),
            ..CodegenOptions::default()
        })
        .build(program)
        .code)
}

fn compile(source: &str, path: &Path, files: bool) -> Result<Compiled> {
    let allocator = Allocator::default();
    let source_type = SourceType::ts();
    let parsed = Parser::new(&allocator, source, source_type).parse();
    if !parsed.diagnostics.is_empty() {
        bail!("{}", render(parsed.diagnostics, source));
    }
    let mut program = parsed.program;

    let mut functions = exported_functions(&program, source)?;
    let exported = functions.len();
    let untagged_files = untagged_files_functions(&program, &functions);
    let imports = imports(&program);
    let hidden: Vec<String> = if files {
        Vec::new()
    } else {
        functions
            .iter()
            .filter(|function| function.requires_files)
            .map(|function| function.name.clone())
            .collect()
    };
    functions.retain(|function| !hidden.contains(&function.name));

    let mut dts = IsolatedDeclarations::new(
        &allocator,
        IsolatedDeclarationsOptions {
            strip_internal: true,
        },
    )
    .build(&program);
    if !dts.diagnostics.is_empty() {
        bail!(
            "exported functions and types need explicit annotations:\n{}",
            render(dts.diagnostics, source)
        );
    }
    // Cells call `tools.<connector>.<fn>(args)`; the runtime passes `ctx`.
    dts.program
        .body
        .retain(|statement| !matches!(statement, Statement::ImportDeclaration(_)));
    dts.program.body.retain(|statement| {
        !matches!(statement, Statement::ExportDeclaration(export)
            if matches!(&export.declaration, Declaration::FunctionDeclaration(function)
                if function.id.as_ref().is_some_and(|id| hidden.iter().any(|name| id.name == name.as_str()))))
    });
    for statement in dts.program.body.iter_mut() {
        if let Statement::ExportDeclaration(export) = statement
            && let Declaration::FunctionDeclaration(function) = &mut export.declaration
        {
            function.params.items.truncate(1);
        }
    }
    let declarations = Codegen::new()
        .with_options(CodegenOptions {
            comments: CommentOptions {
                jsdoc: true,
                ..CommentOptions::disabled()
            },
            ..CodegenOptions::default()
        })
        .build(&dts.program)
        .code;

    let js = strip_types(&allocator, &mut program, source, path)?;

    Ok(Compiled {
        js,
        functions,
        exported,
        untagged_files,
        declarations,
        ambient_declarations: ambient_declarations(&allocator, &mut dts.program),
        imports,
    })
}

fn single_line_comment_text(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Resolve parameter-type references and 1-hop return-type wrappers on the
/// filtered declaration tree using Oxc's semantic symbol table so generic
/// parameters never collide with top-level declarations of the same name.
fn ambient_declarations<'a>(
    allocator: &'a Allocator,
    program: &mut oxc::ast::ast::Program<'a>,
) -> String {
    use oxc::{
        allocator::{Dummy, TakeIn},
        ast::ast::{
            BindingIdentifier, FormalParameter, IdentifierReference, PropertyDefinition,
            TSIndexSignature, TSMappedType, TSMappedTypeModifierOperator, TSPropertySignature,
            TSType, TSTypeName, TSTypeOperatorOperator, TSTypeQueryExprName,
        },
        ast_visit::{Visit, VisitMut, walk_mut},
        codegen::{Context, Gen},
        semantic::Scoping,
        syntax::symbol::SymbolId,
    };
    use std::collections::{BTreeSet, HashMap, HashSet};

    fn root_type_name_ident<'a>(name: &'a TSTypeName<'a>) -> Option<&'a IdentifierReference<'a>> {
        match name {
            TSTypeName::IdentifierReference(id) => Some(id),
            TSTypeName::QualifiedName(q) => root_type_name_ident(&q.left),
            TSTypeName::ThisExpression(_) => None,
        }
    }

    fn root_query_expr_ident<'a>(
        name: &'a TSTypeQueryExprName<'a>,
    ) -> Option<&'a IdentifierReference<'a>> {
        match name {
            TSTypeQueryExprName::IdentifierReference(id) => Some(id),
            TSTypeQueryExprName::QualifiedName(q) => root_type_name_ident(&q.left),
            TSTypeQueryExprName::ThisExpression(_) | TSTypeQueryExprName::TSImportType(_) => None,
        }
    }

    fn resolve_symbol(scope: &Scoping, id: &IdentifierReference<'_>) -> Option<SymbolId> {
        id.reference_id
            .get()
            .and_then(|reference| scope.get_reference(reference).symbol_id())
    }

    fn unwrap_promise<'a>(ty: &'a TSType<'a>, scope: &Scoping) -> &'a TSType<'a> {
        if let TSType::TSTypeReference(ref_ty) = ty
            && let TSTypeName::IdentifierReference(id) = &ref_ty.type_name
            && id.name == "Promise"
            && resolve_symbol(scope, id).is_none()
            && let Some(args) = &ref_ty.type_arguments
            && args.params.len() == 1
        {
            return &args.params[0];
        }
        ty
    }

    /// Collect local declaration symbols referenced directly at the top level
    /// of a function's unwrapped return type (1-hop wrappers only: generic type
    /// arguments and properties inside inline object literals are not expanded).
    /// When `unwrap_arrays` is true (at the direct function return site), top-level
    /// array returns like `Promise<Item[]>` also keep `Item`.
    fn collect_return_wrappers(
        ty: &TSType<'_>,
        scope: &Scoping,
        decls: &HashMap<SymbolId, Vec<usize>>,
        unwrap_arrays: bool,
        pending: &mut Vec<SymbolId>,
    ) {
        match ty {
            TSType::TSParenthesizedType(paren) => {
                collect_return_wrappers(
                    &paren.type_annotation,
                    scope,
                    decls,
                    unwrap_arrays,
                    pending,
                );
            }
            TSType::TSTypeOperatorType(op) if op.operator == TSTypeOperatorOperator::Readonly => {
                collect_return_wrappers(&op.type_annotation, scope, decls, unwrap_arrays, pending);
            }
            TSType::TSUnionType(union) => {
                for member in &union.types {
                    collect_return_wrappers(member, scope, decls, unwrap_arrays, pending);
                }
            }
            TSType::TSIntersectionType(inter) => {
                for member in &inter.types {
                    collect_return_wrappers(member, scope, decls, unwrap_arrays, pending);
                }
            }
            TSType::TSArrayType(array) if unwrap_arrays => {
                collect_return_wrappers(&array.element_type, scope, decls, true, pending);
            }
            TSType::TSTypeReference(ref_ty) => {
                let Some(id) = root_type_name_ident(&ref_ty.type_name) else {
                    return;
                };
                if let Some(symbol) = resolve_symbol(scope, id) {
                    if decls.contains_key(&symbol) {
                        pending.push(symbol);
                    }
                    return;
                }
                if unwrap_arrays
                    && matches!(id.name.as_str(), "Array" | "ReadonlyArray" | "Promise")
                    && let Some(args) = &ref_ty.type_arguments
                    && let Some(first) = args.params.first()
                {
                    collect_return_wrappers(first, scope, decls, true, pending);
                }
            }
            _ => {}
        }
    }

    struct StripReadonly<'a> {
        allocator: &'a Allocator,
    }

    impl<'a> VisitMut<'a> for StripReadonly<'a> {
        fn visit_ts_property_signature(&mut self, sig: &mut TSPropertySignature<'a>) {
            sig.readonly = false;
            walk_mut::walk_ts_property_signature(self, sig);
        }

        fn visit_ts_index_signature(&mut self, sig: &mut TSIndexSignature<'a>) {
            sig.readonly = false;
            walk_mut::walk_ts_index_signature(self, sig);
        }

        fn visit_property_definition(&mut self, prop: &mut PropertyDefinition<'a>) {
            prop.readonly = false;
            walk_mut::walk_property_definition(self, prop);
        }

        fn visit_formal_parameter(&mut self, param: &mut FormalParameter<'a>) {
            param.readonly = false;
            walk_mut::walk_formal_parameter(self, param);
        }

        fn visit_ts_mapped_type(&mut self, mapped: &mut TSMappedType<'a>) {
            if matches!(
                mapped.readonly,
                Some(TSMappedTypeModifierOperator::True | TSMappedTypeModifierOperator::Plus)
            ) {
                mapped.readonly = None;
            }
            walk_mut::walk_ts_mapped_type(self, mapped);
        }

        fn visit_ts_type(&mut self, ty: &mut TSType<'a>) {
            while let TSType::TSTypeOperatorType(op) = ty
                && op.operator == TSTypeOperatorOperator::Readonly
            {
                *ty = op.type_annotation.take_in(&self.allocator);
            }
            walk_mut::walk_ts_type(self, ty);
        }
    }

    /// Collapse references to dropped (non-kept) local declarations inside
    /// return types and 1-hop return wrapper bodies to `unknown` so nested
    /// entity payload types stay compact without dangling identifiers.
    struct CollapseUnkeptTypes<'a, 's> {
        allocator: &'a Allocator,
        scope: &'s Scoping,
        dropped: &'s HashSet<SymbolId>,
    }

    impl<'a, 's> CollapseUnkeptTypes<'a, 's> {
        fn unknown(&self) -> TSType<'a> {
            TSType::TSUnknownKeyword(Dummy::dummy(self.allocator))
        }
    }

    impl<'a, 's> VisitMut<'a> for CollapseUnkeptTypes<'a, 's> {
        fn visit_ts_type(&mut self, ty: &mut TSType<'a>) {
            match ty {
                TSType::TSTypeReference(ref_ty) => {
                    if let Some(id) = root_type_name_ident(&ref_ty.type_name)
                        && let Some(symbol) = resolve_symbol(self.scope, id)
                        && self.dropped.contains(&symbol)
                    {
                        *ty = self.unknown();
                        return;
                    }
                    walk_mut::walk_ts_type_reference(self, ref_ty);
                    if let TSTypeName::IdentifierReference(id) = &ref_ty.type_name
                        && resolve_symbol(self.scope, id).is_none()
                        && matches!(
                            id.name.as_str(),
                            "Pick" | "Omit" | "Partial" | "Required" | "Readonly"
                        )
                        && let Some(args) = &ref_ty.type_arguments
                        && matches!(args.params.first(), Some(TSType::TSUnknownKeyword(_)))
                    {
                        *ty = self.unknown();
                    }
                }
                TSType::TSIndexedAccessType(idx) => {
                    walk_mut::walk_ts_indexed_access_type(self, idx);
                    if matches!(idx.object_type, TSType::TSUnknownKeyword(_))
                        || matches!(idx.index_type, TSType::TSUnknownKeyword(_))
                    {
                        *ty = self.unknown();
                    }
                }
                TSType::TSTypeQuery(query) => {
                    if let Some(id) = root_query_expr_ident(&query.expr_name)
                        && let Some(symbol) = resolve_symbol(self.scope, id)
                        && self.dropped.contains(&symbol)
                    {
                        *ty = self.unknown();
                    }
                }
                TSType::TSTypeOperatorType(op) => {
                    walk_mut::walk_ts_type_operator(self, op);
                    if op.operator == TSTypeOperatorOperator::Keyof
                        && matches!(op.type_annotation, TSType::TSUnknownKeyword(_))
                    {
                        *ty = self.unknown();
                    }
                }
                TSType::TSParenthesizedType(paren) => {
                    walk_mut::walk_ts_parenthesized_type(self, paren);
                    if matches!(paren.type_annotation, TSType::TSUnknownKeyword(_)) {
                        *ty = self.unknown();
                    }
                }
                TSType::TSMappedType(mapped) => {
                    walk_mut::walk_ts_mapped_type(self, mapped);
                    if matches!(mapped.constraint, TSType::TSUnknownKeyword(_)) {
                        *ty = self.unknown();
                    }
                }
                _ => walk_mut::walk_ts_type(self, ty),
            }
        }
    }

    struct Inputs<'s> {
        scope: &'s Scoping,
        pending: Vec<SymbolId>,
    }

    impl<'a, 's> Visit<'a> for Inputs<'s> {
        fn visit_identifier_reference(&mut self, id: &IdentifierReference<'a>) {
            if let Some(symbol) = resolve_symbol(self.scope, id) {
                self.pending.push(symbol);
            }
        }
    }

    #[derive(Default)]
    struct BindingSymbols(Vec<SymbolId>);

    impl<'a> Visit<'a> for BindingSymbols {
        fn visit_binding_identifier(&mut self, id: &BindingIdentifier<'a>) {
            self.0.push(id.symbol_id());
        }
    }

    for statement in &mut program.body {
        if let Statement::ExportDeclaration(export) = statement
            && let Declaration::FunctionDeclaration(function) = &mut export.declaration
        {
            function.declare = false;
        }
    }
    let scope = SemanticBuilder::new()
        .build(program)
        .semantic
        .into_scoping();
    let mut inputs = Inputs {
        scope: &scope,
        pending: Vec::new(),
    };
    let mut decls = HashMap::<SymbolId, Vec<usize>>::new();
    let mut keep = BTreeSet::new();
    let mut input_keep = HashSet::new();
    let mut function_indices = Vec::new();
    for (index, statement) in program.body.iter().enumerate() {
        let declaration = match statement {
            Statement::ExportDeclaration(export) => {
                if let Declaration::FunctionDeclaration(function) = &export.declaration {
                    keep.insert(index);
                    input_keep.insert(index);
                    function_indices.push(index);
                    if let Some(type_params) = &function.type_parameters {
                        inputs.visit_ts_type_parameter_declaration(type_params);
                    }
                    inputs.visit_formal_parameters(&function.params);
                    continue;
                }
                Some(&export.declaration)
            }
            _ => statement.as_declaration(),
        };
        let symbols: Vec<SymbolId> = match declaration {
            Some(Declaration::TSTypeAliasDeclaration(alias)) => vec![alias.id.symbol_id()],
            Some(Declaration::TSInterfaceDeclaration(interface)) => vec![interface.id.symbol_id()],
            Some(Declaration::TSEnumDeclaration(enm)) => vec![enm.id.symbol_id()],
            Some(Declaration::ClassDeclaration(class)) => {
                class.id.iter().map(BindingIdentifier::symbol_id).collect()
            }
            Some(Declaration::VariableDeclaration(vars)) => {
                let mut found = BindingSymbols::default();
                for declarator in &vars.declarations {
                    found.visit_binding_pattern(&declarator.id);
                }
                found.0
            }
            _ => continue,
        };
        for symbol in symbols {
            decls.entry(symbol).or_default().push(index);
        }
    }
    let mut kept_symbols = HashSet::new();
    while let Some(symbol) = inputs.pending.pop() {
        if !kept_symbols.insert(symbol) {
            continue;
        }
        if let Some(indices) = decls.get(&symbol) {
            for &index in indices {
                if input_keep.insert(index) {
                    keep.insert(index);
                    inputs.visit_statement(&program.body[index]);
                }
            }
        }
    }

    // Preserve 1-hop return-type wrappers (e.g. `Page<T>`, `ProjectsResult`,
    // `SearchResult`), their direct `extends` bases, and pure alias targets,
    // without pulling in deep nested entity payload types referenced inside
    // their fields or generic type arguments.
    let mut pending_return = Vec::new();
    for &index in &function_indices {
        if let Statement::ExportDeclaration(export) = &program.body[index]
            && let Declaration::FunctionDeclaration(function) = &export.declaration
            && let Some(ret) = &function.return_type
        {
            let unwrapped = unwrap_promise(&ret.type_annotation, &scope);
            collect_return_wrappers(unwrapped, &scope, &decls, true, &mut pending_return);
        }
    }
    let mut return_only_keep = HashSet::new();
    while let Some(symbol) = pending_return.pop() {
        if !kept_symbols.insert(symbol) {
            continue;
        }
        if let Some(indices) = decls.get(&symbol) {
            for &index in indices {
                if !input_keep.contains(&index) && return_only_keep.insert(index) {
                    keep.insert(index);
                    let decl = match &program.body[index] {
                        Statement::ExportDeclaration(export) => Some(&export.declaration),
                        stmt => stmt.as_declaration(),
                    };
                    match decl {
                        Some(Declaration::TSInterfaceDeclaration(interface)) => {
                            for heritage in &interface.extends {
                                if let Some(id) = root_type_name_ident(&heritage.type_name)
                                    && let Some(base) = resolve_symbol(&scope, id)
                                    && decls.contains_key(&base)
                                {
                                    pending_return.push(base);
                                }
                            }
                        }
                        Some(Declaration::TSTypeAliasDeclaration(alias)) => {
                            collect_return_wrappers(
                                &alias.type_annotation,
                                &scope,
                                &decls,
                                false,
                                &mut pending_return,
                            );
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    let dropped_symbols: HashSet<SymbolId> = decls
        .keys()
        .copied()
        .filter(|symbol| !kept_symbols.contains(symbol))
        .collect();

    // Source order, one declaration per line. Oxc minifies whitespace and strips
    // comments while preserving string literals verbatim. Collapse nested
    // dropped types in return annotations / return-only wrappers to `unknown`,
    // and strip `readonly` modifiers that carry no JS runtime meaning.
    let mut collapse_unkept = CollapseUnkeptTypes {
        allocator,
        scope: &scope,
        dropped: &dropped_symbols,
    };
    let mut strip_readonly = StripReadonly { allocator };
    let mut out = String::new();
    for index in keep {
        let statement = &mut program.body[index];
        if !dropped_symbols.is_empty() {
            if return_only_keep.contains(&index) {
                collapse_unkept.visit_statement(statement);
            } else if let Statement::ExportDeclaration(export) = statement
                && let Declaration::FunctionDeclaration(function) = &mut export.declaration
                && let Some(ret) = &mut function.return_type
            {
                collapse_unkept.visit_ts_type_annotation(ret);
            }
        }
        strip_readonly.visit_statement(statement);
        let declaration = match statement {
            Statement::ExportDeclaration(export) => &mut export.declaration,
            _ => statement.to_declaration_mut(),
        };
        let mut generator = Codegen::new().with_options(CodegenOptions::minify());
        match declaration {
            Declaration::FunctionDeclaration(function) => {
                function.print(&mut generator, Context::default());
            }
            Declaration::TSTypeAliasDeclaration(alias) => {
                alias.declare = false;
                alias.print(&mut generator, Context::default());
                generator.print_str(";");
            }
            Declaration::TSInterfaceDeclaration(interface) => {
                interface.declare = false;
                interface.print(&mut generator, Context::default());
            }
            Declaration::TSEnumDeclaration(enm) => {
                enm.declare = false;
                enm.print(&mut generator, Context::default());
            }
            Declaration::ClassDeclaration(class) => {
                class.declare = false;
                class.print(&mut generator, Context::default());
            }
            Declaration::VariableDeclaration(vars) => {
                vars.declare = false;
                vars.print(&mut generator, Context::default());
                generator.print_str(";");
            }
            _ => unreachable!(),
        }
        out.push_str(&generator.into_source_text());
        out.push('\n');
    }
    out
}

fn exported_functions(program: &oxc::ast::ast::Program<'_>, source: &str) -> Result<Vec<Function>> {
    let mut functions = Vec::new();
    for statement in &program.body {
        match statement {
            Statement::ExportDeclaration(export) => {
                let Declaration::FunctionDeclaration(function) = &export.declaration else {
                    continue;
                };
                let name = function
                    .id
                    .as_ref()
                    .map(|id| id.name.to_string())
                    .ok_or_else(|| eyre!("exported function without a name"))?;
                if !function.r#async {
                    bail!("exported function {name} must be async");
                }
                if function.params.items.len() > 2 || function.params.rest.is_some() {
                    bail!("exported function {name} must take (args, ctx)");
                }
                let args = function
                    .params
                    .items
                    .first()
                    .map(|param| param.span.source_text(source).to_owned())
                    .unwrap_or_default();
                let returns = function
                    .return_type
                    .as_ref()
                    .map(|annotation| annotation.span.source_text(source))
                    .unwrap_or(": Promise<unknown>");
                let raw_doc = program
                    .comments
                    .iter()
                    .rfind(|comment| comment.is_jsdoc() && comment.attached_to == export.span.start)
                    .map(|comment| comment.content_span().source_text(source))
                    .unwrap_or_default();
                functions.push(Function {
                    signature: format!("{name}({args}){returns}"),
                    name,
                    doc: clean_jsdoc(raw_doc),
                    requires_files: requires_files(raw_doc),
                });
            }
            Statement::ExportDefaultDeclaration(_) => {
                bail!("connectors use named exports, not export default");
            }
            _ => {}
        }
    }
    Ok(functions)
}

fn jsdoc_lines(raw: &str) -> impl Iterator<Item = &str> {
    raw.trim_start_matches('*')
        .lines()
        .map(|line| line.trim().trim_start_matches('*').trim())
}

/// The description: the JSDoc without blank lines or the files tag.
fn clean_jsdoc(raw: &str) -> String {
    jsdoc_lines(raw)
        .filter(|line| !line.is_empty() && !is_requires_files(line))
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_requires_files(line: &str) -> bool {
    line.strip_prefix(REQUIRES_FILES_TAG)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
}

fn requires_files(raw_doc: &str) -> bool {
    jsdoc_lines(raw_doc).any(is_requires_files)
}

/// Exported functions whose body always calls a `_lib/files.ts` helper that
/// throws without the files capability, yet lack the tag. Only top-level
/// statements count, and not inside a branch or nested function, so a
/// function that touches files only for some arguments is not flagged. A
/// helper reached through a local function is not seen either: the tag is
/// the source of truth, this only catches the common omission.
fn untagged_files_functions(
    program: &oxc::ast::ast::Program<'_>,
    functions: &[Function],
) -> Vec<String> {
    use oxc::ast_visit::Visit;

    #[derive(Default)]
    struct FindsHelper(bool);

    impl<'a> Visit<'a> for FindsHelper {
        fn visit_call_expression(&mut self, call: &oxc::ast::ast::CallExpression<'a>) {
            if let oxc::ast::ast::Expression::Identifier(callee) = &call.callee
                && FILES_HELPERS.contains(&callee.name.as_str())
            {
                self.0 = true;
            }
            oxc::ast_visit::walk::walk_call_expression(self, call);
        }
        // Branches and nested functions run only sometimes.
        fn visit_conditional_expression(&mut self, _: &oxc::ast::ast::ConditionalExpression<'a>) {}
        fn visit_logical_expression(&mut self, _: &oxc::ast::ast::LogicalExpression<'a>) {}
        fn visit_function(
            &mut self,
            _: &oxc::ast::ast::Function<'a>,
            _: oxc::syntax::scope::ScopeFlags,
        ) {
        }
        fn visit_arrow_function_expression(
            &mut self,
            _: &oxc::ast::ast::ArrowFunctionExpression<'a>,
        ) {
        }
    }

    let mut untagged = Vec::new();
    for statement in &program.body {
        let Statement::ExportDeclaration(export) = statement else {
            continue;
        };
        let Declaration::FunctionDeclaration(function) = &export.declaration else {
            continue;
        };
        let (Some(id), Some(body)) = (&function.id, &function.body) else {
            continue;
        };
        let tagged = functions
            .iter()
            .any(|f| f.name == id.name.as_str() && f.requires_files);
        if tagged {
            continue;
        }
        let mut finds = FindsHelper::default();
        for statement in &body.statements {
            match statement {
                Statement::ExpressionStatement(_)
                | Statement::VariableDeclaration(_)
                | Statement::ReturnStatement(_) => finds.visit_statement(statement),
                _ => {}
            }
        }
        if finds.0 {
            untagged.push(id.name.to_string());
        }
    }
    untagged
}

fn render(
    diagnostics: impl IntoIterator<Item = oxc::diagnostics::OxcDiagnostic>,
    source: &str,
) -> String {
    diagnostics
        .into_iter()
        .map(|diagnostic| format!("{:?}", diagnostic.with_source_code(source.to_owned())))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Which connectors a request may see: the deployment-wide tool filter api-rs
/// sends with each request. An entry matches a connector only when it equals
/// the connector's name exactly, so `google-docs` does not match `google_docs`.
/// No policy, or neither list set, means every connector. Nothing here
/// authorizes a credential: iron-proxy only injects what a principal holds.
pub use centaur_codemode_protocol::token::ToolPolicy as Policy;

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str = r#"
import type { Ctx } from "../centaur";

export interface Thing { id: string; size?: number }

/** Find things by name.
 *  Returns at most `limit`. */
export async function find_things(args: { query: string; limit?: number }, ctx: Ctx): Promise<{ things: Thing[] }> {
  const res = await ctx.fetch("https://example.com/?q=" + encodeURIComponent(args.query));
  return { things: (await res.json()) as Thing[] };
}

function helper(x: number): number { return x + 1; }
"#;

    #[test]
    fn compiles_exports_docs_and_declarations() {
        let compiled = compile(SOURCE, Path::new("index.ts"), true).unwrap();
        assert_eq!(compiled.functions.len(), 1);
        let function = &compiled.functions[0];
        assert_eq!(function.name, "find_things");
        assert_eq!(
            function.doc,
            "Find things by name. Returns at most `limit`."
        );
        assert_eq!(
            function.signature,
            "find_things(args: { query: string; limit?: number }): Promise<{ things: Thing[] }>"
        );
        assert!(!compiled.js.contains("interface"), "{}", compiled.js);
        assert!(
            compiled
                .js
                .contains("export async function find_things(args, ctx)")
        );
        assert!(compiled.declarations.contains("export interface Thing"));
        assert!(
            !compiled.declarations.contains("ctx"),
            "{}",
            compiled.declarations
        );
        assert!(!compiled.declarations.contains("import"));
        assert!(compiled.declarations.contains("Find things by name."));
    }

    #[test]
    fn repository_connectors_compile() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors");
        let catalog = Catalog::load(&[root], true).unwrap();
        for name in ["crunchbase", "slack"] {
            let connector = &catalog.connectors[name];
            assert!(!connector.functions.is_empty(), "{name} exports tools");
            for function in &connector.functions {
                assert!(
                    !function.doc.is_empty(),
                    "{name}.{} needs a JSDoc comment",
                    function.name
                );
            }
        }
    }

    #[test]
    fn repository_file_functions_are_tagged() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors");
        let mut untagged = Vec::new();
        for entry in std::fs::read_dir(&root).unwrap() {
            let dir = entry.unwrap().path();
            let Ok(source) = std::fs::read_to_string(dir.join(ENTRY)) else {
                continue;
            };
            let compiled = compile(&source, &dir.join(ENTRY), true).unwrap();
            let name = dir.file_name().unwrap().to_string_lossy().into_owned();
            untagged.extend(
                compiled
                    .untagged_files
                    .iter()
                    .map(|f| format!("{name}.{f}")),
            );
        }
        assert!(
            untagged.is_empty(),
            "tag these `{REQUIRES_FILES_TAG}`: {untagged:?}"
        );

        let without = Catalog::load(std::slice::from_ref(&root), false).unwrap();
        let with = Catalog::load(&[root], true).unwrap();
        assert!(
            with.connectors["slack"]
                .functions
                .iter()
                .any(|f| f.name == "download_file")
        );
        assert!(
            !without.connectors["slack"]
                .functions
                .iter()
                .any(|f| f.name == "download_file")
        );
        assert!(
            without.connectors["slack"]
                .functions
                .iter()
                .any(|f| f.name == "channels")
        );
    }

    const FILES: &str = r#"
import type { Ctx } from "../centaur";
import { requireFiles } from "../_lib/files";

/**
 * Save something.
 *
 * @requires files
 */
export async function save(args: { path: string }, ctx: Ctx): Promise<{ path: string }> {
  requireFiles(ctx, "demo.save");
  return { path: args.path };
}

/** List things. */
export async function list(args: {}, ctx: Ctx): Promise<{ n: number }> { return { n: 1 }; }

/** Optionally save; only some arguments need files. */
export async function maybe(args: { path?: string }, ctx: Ctx): Promise<{}> {
  if (args.path) requireFiles(ctx, "demo.maybe");
  return {};
}

/** Forgot the tag. */
export async function untagged(args: {}, ctx: Ctx): Promise<{}> {
  const files = requireFiles(ctx, "demo.untagged");
  return {};
}
"#;

    const FILES_LIB: (&str, &str) = (
        "files",
        "export function requireFiles(ctx: any, what: string): any { return ctx.files; }",
    );

    #[test]
    fn file_functions_are_hidden_without_the_files_capability() {
        let compiled = compile(FILES, Path::new("index.ts"), true).unwrap();
        assert_eq!(compiled.untagged_files, ["untagged"]);
        let save = &compiled.functions[0];
        assert!(save.requires_files);
        assert_eq!(save.doc, "Save something.");
        assert!(compiled.declarations.contains("function save"));

        let dir = tempfile::tempdir().unwrap();
        let connector = dir.path().join("demo");
        std::fs::create_dir_all(&connector).unwrap();
        std::fs::write(connector.join(MANIFEST), "description = \"Demo\"\n").unwrap();
        std::fs::write(connector.join(ENTRY), FILES).unwrap();
        std::fs::create_dir_all(dir.path().join(LIB_DIR)).unwrap();
        std::fs::write(dir.path().join(LIB_DIR).join("files.ts"), FILES_LIB.1).unwrap();
        let roots = [dir.path().to_owned()];

        let with = Catalog::load(&roots, true).unwrap();
        assert_eq!(with.connectors["demo"].functions.len(), 4);
        assert_eq!(
            with.search("save something", 8, None, false)[0].function,
            "save"
        );

        let without = Catalog::load(&roots, false).unwrap();
        let demo = &without.connectors["demo"];
        let names: Vec<&str> = demo.functions.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["list", "maybe", "untagged"]);
        assert!(
            !demo.declarations.contains("function save"),
            "{}",
            demo.declarations
        );
        assert!(demo.declarations.contains("function list"));
        assert!(
            without
                .search("save something", 8, None, false)
                .iter()
                .all(|hit| hit.function != "save")
        );

        // A connector with only file functions disappears.
        let only = "import type { Ctx } from \"../centaur\";\n/**\n * Save.\n * @requires files\n */\n\
                    export async function save(args: {}, ctx: Ctx): Promise<{}> { return {}; }\n";
        std::fs::write(connector.join(ENTRY), only).unwrap();
        assert!(Catalog::load(&roots, false).unwrap().connectors.is_empty());
        assert_eq!(Catalog::load(&roots, true).unwrap().connectors.len(), 1);
    }

    #[test]
    fn as_of_filter_hides_connectors_without_support() {
        let dir = tempfile::tempdir().unwrap();
        let supported = dir.path().join("bounded");
        let unsupported = dir.path().join("live");
        std::fs::create_dir_all(&supported).unwrap();
        std::fs::create_dir_all(&unsupported).unwrap();
        let index = "import type { Ctx } from \"../centaur\";\n\
                     export async function ping(args: {}, ctx: Ctx): Promise<{ ok: boolean }> { return { ok: true }; }\n";
        std::fs::write(
            supported.join(MANIFEST),
            "description = \"Bounded\"\nas_of = true\n",
        )
        .unwrap();
        std::fs::write(supported.join(ENTRY), index).unwrap();
        std::fs::write(unsupported.join(MANIFEST), "description = \"Live\"\n").unwrap();
        std::fs::write(unsupported.join(ENTRY), index).unwrap();

        let catalog = Catalog::load(&[dir.path().to_owned()], false).unwrap();
        assert_eq!(catalog.visible(None, false).count(), 2);
        let bounded: Vec<&str> = catalog
            .visible(None, true)
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(bounded, ["bounded"]);
        assert!(catalog.find("bounded", None, true).is_some());
        assert!(catalog.find("live", None, true).is_none());
        let hits = catalog.search("ping", 8, None, true);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].tool, "bounded");

        let only_live = Policy::from_allowlist(vec!["live".to_owned()]);
        assert!(catalog.find("bounded", Some(&only_live), true).is_none());
        assert!(catalog.search("ping", 8, Some(&only_live), true).is_empty());
        let mut catalog = catalog;
        catalog.deployment_policy = only_live;
        assert_eq!(catalog.visible(None, true).count(), 0);
        assert!(catalog.search("ping", 8, None, true).is_empty());
    }

    fn load_one(index: &str, libs: &[(&str, &str)]) -> Result<Catalog> {
        let dir = tempfile::tempdir().unwrap();
        let connector = dir.path().join("demo");
        std::fs::create_dir_all(&connector).unwrap();
        std::fs::write(connector.join(MANIFEST), "description = \"Demo\"\n").unwrap();
        std::fs::write(connector.join(ENTRY), index).unwrap();
        std::fs::create_dir_all(dir.path().join(LIB_DIR)).unwrap();
        for (name, source) in libs {
            std::fs::write(dir.path().join(LIB_DIR).join(format!("{name}.ts")), source).unwrap();
        }
        Catalog::load(&[dir.path().to_owned()], true)
    }

    const USES_LIB: &str = r#"
import type { Ctx } from "../centaur";
import { twice } from "../_lib/math";
/** Doubles. */
export async function f(args: { n: number }, ctx: Ctx): Promise<{ n: number }> { return { n: twice(args.n) }; }
"#;

    #[test]
    fn shared_modules_compile_and_may_import_each_other() {
        let catalog = load_one(
            USES_LIB,
            &[
                ("math", "import { one } from \"./one\";\nexport const twice = (n: number): number => n * 2 * one;"),
                ("one", "export const one = 1;"),
            ],
        )
        .unwrap();
        assert_eq!(catalog.libs.len(), 2);
        assert!(!catalog.connectors["demo"].declarations.contains("_lib"));
    }

    #[test]
    fn rejects_imports_other_than_types_and_shared_modules() {
        let missing = load_one(USES_LIB, &[]).unwrap_err();
        assert!(
            format!("{missing:#}").contains("no _lib/math.ts"),
            "{missing:#}"
        );

        let node = USES_LIB.replace("../_lib/math", "node:fs");
        let error = load_one(&node, &[]).unwrap_err();
        assert!(
            format!("{error:#}").contains("may import only"),
            "{error:#}"
        );

        let value_import = USES_LIB.replace("import type { Ctx }", "import { Ctx }");
        let error = load_one(
            &value_import,
            &[("math", "export const twice = (n: number): number => n;")],
        )
        .unwrap_err();
        assert!(
            format!("{error:#}").contains("use `import type`"),
            "{error:#}"
        );
    }

    const ECHO: &str = r#"
import type { Ctx } from "../centaur";

/** Echo the args back. */
export async function echo(args: { text: string }, ctx: Ctx): Promise<{ text: string }> { return { text: args.text }; }
"#;

    fn write_connector(dir: &Path, description: &str) {
        let connector = dir.join("demo");
        std::fs::create_dir_all(&connector).unwrap();
        std::fs::write(
            connector.join(MANIFEST),
            format!("description = \"{description}\"\n"),
        )
        .unwrap();
        std::fs::write(connector.join(ENTRY), ECHO).unwrap();
    }

    #[test]
    fn a_missing_root_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("connectors");
        write_connector(&root, "Demo");
        let missing = dir.path().join("not-mounted");

        let catalog = Catalog::load(&[missing.clone(), root.clone()], true).unwrap();
        assert_eq!(catalog.connectors.len(), 1);
        assert_eq!(
            revision(std::slice::from_ref(&missing)).unwrap(),
            revision(&[]).unwrap(),
            "an unmounted root contributes no content"
        );
        assert!(
            Catalog::load(&[missing], true)
                .unwrap()
                .connectors
                .is_empty(),
            "startup emptiness is the caller's error to raise"
        );
    }

    #[test]
    fn the_revision_tracks_the_files_a_load_reads() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("connectors");
        write_connector(&root, "Demo");
        let roots = std::slice::from_ref(&root);
        let before = revision(roots).unwrap();
        assert_eq!(before.len(), REVISION_CHARS);
        assert_eq!(before, revision(roots).unwrap(), "deterministic");

        // A file a load does not read does not matter.
        std::fs::write(root.join("demo/notes.md"), "not compiled").unwrap();
        assert_eq!(before, revision(roots).unwrap());

        write_connector(&root, "Changed");
        assert_ne!(before, revision(roots).unwrap());
    }

    #[test]
    fn rejects_invalid_exports() {
        let unannotated = compile(
            "export async function f(args: { a: string }) { return 1; }",
            Path::new("index.ts"),
            true,
        )
        .err()
        .unwrap();
        assert!(
            unannotated.to_string().contains("explicit annotations"),
            "{unannotated}"
        );

        let synchronous = compile(
            "export function f(args: { a: string }): number { return 1; }",
            Path::new("index.ts"),
            true,
        )
        .err()
        .unwrap();
        assert!(
            synchronous.to_string().contains("must be async"),
            "{synchronous}"
        );
    }

    #[test]
    fn the_policy_matches_names_exactly() {
        let policy = |allowlist: Option<&[&str]>, blocklist: &[&str]| Policy {
            allowlist: allowlist.map(|names| names.iter().map(|name| (*name).to_owned()).collect()),
            blocklist: Some(blocklist.iter().map(|name| (*name).to_owned()).collect()),
        };
        assert!(Policy::default().allows("slack"));
        let filter = policy(Some(&["slack"]), &["dune"]);
        assert!(filter.allows("slack") && !filter.allows("dune") && !filter.allows("linear"));
        assert!(
            !policy(Some(&["dune"]), &["dune"]).allows("dune"),
            "blocklist wins"
        );
        assert!(!policy(Some(&["google-docs"]), &[]).allows("google_docs"));
        assert!(!policy(Some(&["Slack"]), &[]).allows("slack"));
    }

    #[test]
    fn mcp_only_connectors_are_hidden_unless_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let regular = dir.path().join("regular");
        std::fs::create_dir_all(&regular).unwrap();
        std::fs::write(
            regular.join("connector.toml"),
            "description = \"Regular\"\n",
        )
        .unwrap();
        std::fs::write(
            regular.join("index.ts"),
            "export async function ping(): Promise<string> { return \"ok\"; }\n",
        )
        .unwrap();

        let mcp = dir.path().join("mcp_tool");
        std::fs::create_dir_all(&mcp).unwrap();
        std::fs::write(
            mcp.join("connector.toml"),
            "description = \"MCP only\"\nmcp_only = true\n",
        )
        .unwrap();
        std::fs::write(
            mcp.join("index.ts"),
            "export async function spawn(): Promise<string> { return \"ok\"; }\n",
        )
        .unwrap();

        let roots = [dir.path().to_path_buf()];
        let default_catalog = Catalog::load(&roots, true).unwrap();
        assert!(default_catalog.connectors.contains_key("regular"));
        assert!(!default_catalog.connectors.contains_key("mcp_tool"));
        assert!(default_catalog.search("spawn", 5, None, false).is_empty());
        assert!(
            !default_catalog
                .ambient(None, false, DEFAULT_AMBIENT_MAX_BYTES)
                .ambient
                .contains("mcp_tool")
        );

        let mcp_catalog = Catalog::load_with_mcp(&roots, false, true).unwrap();
        assert!(mcp_catalog.connectors.contains_key("regular"));
        assert!(mcp_catalog.connectors.contains_key("mcp_tool"));
        assert!(!mcp_catalog.search("spawn", 5, None, false).is_empty());
        // Ambient Brain prompts must never expose `mcp_only = true` connectors,
        // even if rendered from a catalog loaded with `include_mcp_only = true`.
        let mcp_ambient = mcp_catalog.ambient(None, false, DEFAULT_AMBIENT_MAX_BYTES);
        assert!(mcp_ambient.ambient.contains("tools.regular"));
        assert!(!mcp_ambient.ambient.contains("mcp_tool"));
        let mcp_truncated = mcp_catalog.ambient(None, false, 1);
        assert!(mcp_truncated.truncated);
        assert!(!mcp_truncated.ambient.contains("mcp_tool"));
    }

    #[test]
    fn ambient_follows_only_input_types_including_typeof_const_and_valid_dts() {
        let source = r#"
            import type { Ctx } from "../centaur";
            const MODES = ["fast", "deep"] as const;
            /** Input leaf type. */
            export type Mode = typeof MODES[number];
            interface Base { id: string; mode?: Mode }
            type Leaf = "two  spaces" | "x";
            interface Node extends Base { child?: Node; tags: Array<Leaf> }
            export type T = { unrelated: string };
            export type Args = { root: Node };
            export interface Result { secretOutput: string }
            export type Output = Result[];
            type FileOnly = { path: string };
            /** Lookup docs */
            export async function lookup<T extends Args>(args: T, ctx: Ctx): Promise<Output> { return []; }
            export async function ping(): Promise<boolean> { return true; }
            /** @requires files */
            export async function save(args: FileOnly, ctx: Ctx): Promise<void> {}
        "#;
        let without = compile(source, Path::new("index.ts"), false).unwrap();
        let text = &without.ambient_declarations;
        for present in [
            "const MODES",
            "type Mode=typeof MODES[number];",
            "interface Base",
            "two  spaces",
            "interface Node",
            "type Args",
            "type Output=unknown[];",
            "function lookup<T extends Args>(args:T):Promise<Output>;",
            "function ping():Promise<boolean>;",
        ] {
            assert!(text.contains(present), "missing {present:?} in:\n{text}");
        }
        for absent in [
            "ctx",
            "Lookup docs",
            "Input leaf",
            "interface Result",
            "secretOutput",
            "save",
            "FileOnly",
            "unrelated",
        ] {
            assert!(!text.contains(absent), "unexpected {absent:?} in:\n{text}");
        }
        assert_eq!(text.lines().count(), 9, "{text}");

        // Valid `.d.ts` when wrapped in its module scope.
        let module = format!("declare module \"tools.demo\"{{\n{text}}}\n");
        let allocator = Allocator::default();
        let parsed = Parser::new(&allocator, &module, SourceType::d_ts()).parse();
        assert!(
            parsed.diagnostics.is_empty(),
            "invalid .d.ts:\n{module}\n{}",
            render(parsed.diagnostics, &module)
        );
        assert!(without.declarations.contains("secretOutput"));
        assert!(without.declarations.contains("Promise<Output>"));

        let with = compile(source, Path::new("index.ts"), true).unwrap();
        assert!(with.ambient_declarations.contains("function save("));
        assert!(with.ambient_declarations.contains("type FileOnly"));
        assert!(!with.ambient_declarations.contains("interface Result"));
    }

    #[test]
    fn ambient_filters_before_budgeting_and_indexes_whole_lines() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["zulu", "live", "denied", "blocked", "unlisted", "alpha"] {
            let path = dir.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            std::fs::write(
                path.join(MANIFEST),
                format!(
                    "description = \"Café\\n  service\"\nas_of = {}\n",
                    name != "live"
                ),
            )
            .unwrap();
            std::fs::write(path.join(ENTRY), ECHO).unwrap();
        }
        let mut catalog = Catalog::load(&[dir.path().to_owned()], true).unwrap();
        catalog.deployment_policy.blocklist = Some(vec!["denied".into()]);
        let policy = Policy {
            allowlist: Some(
                ["alpha", "zulu", "live", "denied", "blocked"]
                    .map(String::from)
                    .into(),
            ),
            blocklist: Some(vec!["blocked".into()]),
        };
        let render_ambient = |limit| catalog.ambient(Some(&policy), true, limit);
        let full = render_ambient(usize::MAX);
        assert!(!full.truncated);
        assert!(
            full.ambient
                .starts_with("declare module \"tools.alpha\"{\n")
        );
        assert_eq!(full.ambient.matches("function echo(").count(), 2);
        assert!(full.ambient.contains("declare module \"tools.zulu\"{\n"));
        assert!(
            !full.ambient.contains("Café service"),
            "full-signature ambient mode should omit verbose connector descriptions:\n{}",
            full.ambient
        );
        assert_eq!(render_ambient(full.ambient.len()), full);
        assert!(
            catalog
                .ambient(Some(&policy), false, usize::MAX)
                .ambient
                .contains("tools.live")
        );

        // Empty intersection yields empty non-truncated output.
        let empty = catalog.ambient(
            Some(&Policy::from_allowlist(vec!["denied".into()])),
            false,
            DEFAULT_AMBIENT_MAX_BYTES,
        );
        assert_eq!(
            empty,
            AmbientCatalog {
                ambient: String::new(),
                truncated: false,
            }
        );

        let index = render_ambient(full.ambient.len() - 1);
        assert!(index.truncated);
        assert_eq!(
            index.ambient,
            "// tools.alpha — Café service: echo\n// tools.zulu — Café service: echo\n"
        );
        for limit in 0..index.ambient.len() {
            let small = render_ambient(limit);
            assert!(small.truncated && small.ambient.len() <= limit);
            assert!(
                small.ambient.is_empty()
                    || small.ambient == "// tools.alpha — Café service: echo\n"
            );
        }
    }

    #[test]
    fn ambient_strips_readonly_modifiers_while_preserving_parameters_and_literals() {
        let source = r#"
            import type { Ctx } from "../centaur";
            const TAGS = ["readonly", "write"] as const;
            export type Tag = typeof TAGS[number];
            export interface Input {
                readonly id: string;
                readonly tags?: readonly Tag[];
                readonly pair: readonly [string, readonly number[]];
                readonly map: { readonly [key: string]: readonly string[] };
                readonly: boolean;
                mode: "readonly" | "rw";
            }
            export async function run(args: Input, ctx: Ctx): Promise<{ readonly ok: boolean }> {
                return { ok: true };
            }
        "#;
        let compiled = compile(source, Path::new("index.ts"), true).unwrap();
        let text = &compiled.ambient_declarations;
        // Parameter names, types, properties named `readonly`, and `"readonly"` literals stay intact.
        for present in [
            "const TAGS:[",
            "readonly",
            "write",
            "id:string;",
            "tags?:Tag[];",
            "pair:[string,number[]];",
            "[key:string]:string[];",
            "readonly:boolean;",
            "mode:",
            "function run(args:Input):Promise<{ok:boolean;}>;",
        ] {
            assert!(text.contains(present), "missing {present:?} in:\n{text}");
        }
        assert!(
            text.contains("mode:\"readonly\"|\"rw\";") || text.contains("mode:`readonly`|`rw`;"),
            "unexpected mode type in:\n{text}"
        );
        assert!(
            text.contains("const TAGS:[\"readonly\",\"write\"];")
                || text.contains("const TAGS:[`readonly`,`write`];"),
            "unexpected TAGS const in:\n{text}"
        );
        assert!(
            !text.contains("readonly "),
            "ambient declarations should strip readonly modifiers:\n{text}"
        );
        // Full `load`/`brief` declarations retain `readonly` modifiers.
        assert!(
            compiled.declarations.contains("readonly id: string"),
            "{}",
            compiled.declarations
        );
        // Still valid `.d.ts` when wrapped in its module scope.
        let module = format!("declare module \"tools.demo\"{{\n{text}}}\n");
        let allocator = Allocator::default();
        let parsed = Parser::new(&allocator, &module, SourceType::d_ts()).parse();
        assert!(
            parsed.diagnostics.is_empty(),
            "invalid .d.ts:\n{module}\n{}",
            render(parsed.diagnostics, &module)
        );
    }

    #[test]
    fn default_ambient_max_bytes_is_112kb() {
        assert_eq!(DEFAULT_AMBIENT_MAX_BYTES, 112_000);
    }

    #[test]
    fn repository_connectors_emit_valid_dts_and_respect_default_budget() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../connectors");
        let catalog = Catalog::load(&[root], true).unwrap();
        for connector in catalog.connectors.values() {
            let text = &connector.ambient_declarations;
            let allocator = Allocator::default();
            let parsed = Parser::new(&allocator, text, SourceType::d_ts()).parse();
            assert!(
                parsed.diagnostics.is_empty(),
                "{} failed .d.ts parse:\n{}\n{}",
                connector.name,
                text,
                render(parsed.diagnostics, text)
            );
        }

        // Full unrestricted repository catalog (~97 connectors) falls back to compact index.
        let all = catalog.ambient(None, false, DEFAULT_AMBIENT_MAX_BYTES);
        assert!(
            all.truncated,
            "unrestricted catalog should truncate to index"
        );
        assert!(all.ambient.len() <= DEFAULT_AMBIENT_MAX_BYTES);

        // Stratified 28-connector subset fits in full-signature mode and parses as one `.d.ts`.
        let mut by_fns: Vec<&Connector> = catalog.connectors.values().collect();
        by_fns.sort_by_key(|c| (c.functions.len(), &c.name));
        let sample: Vec<String> = by_fns[1..]
            .iter()
            .step_by(3)
            .take(28)
            .map(|c| c.name.clone())
            .collect();
        assert_eq!(sample.len(), 28);
        let policy = Policy::from_allowlist(sample);
        let subset = catalog.ambient(Some(&policy), false, DEFAULT_AMBIENT_MAX_BYTES);
        assert!(
            !subset.truncated,
            "28 stratified connectors should fit in DEFAULT_AMBIENT_MAX_BYTES ({} bytes)",
            subset.ambient.len()
        );
        assert!(
            !catalog.connectors.contains_key("centaur_subagents"),
            "mcp_only centaur_subagents must not load into Brain executor catalogs"
        );
        assert!(
            !all.ambient.contains("centaur_subagents"),
            "mcp_only centaur_subagents must be excluded from ambient Brain prompts"
        );
        let allocator = Allocator::default();
        let parsed = Parser::new(&allocator, &subset.ambient, SourceType::d_ts()).parse();
        assert!(
            parsed.diagnostics.is_empty(),
            "combined .d.ts failed parse:\n{}",
            render(parsed.diagnostics, &subset.ambient)
        );
    }

    #[test]
    fn ambient_preserves_one_hop_return_wrappers_and_collapses_deep_entities() {
        let source = r#"
            import type { Ctx } from "../centaur";

            const INTERNAL_STATES = ["a", "b"] as const;
            interface DeepEntity { id: string; secretDeepField: string; nested: { hidden: boolean } }
            interface Issue extends DeepEntity { identifier: string; title: string }
            interface Branch { name: string; commitSha: string }
            interface SearchMessage { ts: string; body: string }
            interface SheetRange { range?: string; values?: string[][] }
            export type T = { shadowCollision: string };

            export interface SharedInput { id: string; tag: "x" | "y" }
            export interface Page<T> { nodes: T[]; pageInfo: { hasNextPage: boolean; endCursor: string | null } }
            export interface BaseResult { ok: true; [field: string]: unknown }
            export interface SearchResult extends BaseResult {
                results: { messages: SearchMessage[] };
                next_cursor?: string;
            }
            export interface ProjectsResult {
                projects: (DeepEntity & { classification: typeof INTERNAL_STATES[number] })[];
                pageInfo: Page<DeepEntity>["pageInfo"];
                picked?: Pick<DeepEntity, "id">;
                mapped?: { [K in keyof DeepEntity]: string };
                droppedIdx?: Branch["name"];
            }
            export interface IssuesBatchResult { issues: Issue[] }
            export interface SheetsValuesResult { spreadsheetId?: string; valueRanges?: SheetRange[] }
            export interface FastResult { fast: DeepEntity }
            export interface SlowResult { slow: Issue[] }
            export type UnionResult = FastResult | SlowResult;

            export async function search_issues(args: { query: string }, ctx: Ctx): Promise<Page<Issue>> {
                return { nodes: [], pageInfo: { hasNextPage: false, endCursor: null } };
            }
            export async function live_projects(args: {}, ctx: Ctx): Promise<ProjectsResult> {
                return { projects: [], pageInfo: { hasNextPage: false, endCursor: null } };
            }
            export async function issues_batch(args: { ids: string[] }, ctx: Ctx): Promise<IssuesBatchResult> {
                return { issues: [] };
            }
            export async function get_pr(args: { number: number }, ctx: Ctx): Promise<{ pull_request: DeepEntity }> {
                return { pull_request: { id: "1", secretDeepField: "x", nested: { hidden: true } } };
            }
            export async function list_branches(args: { repo: string }, ctx: Ctx): Promise<{ branches: Branch[] }> {
                return { branches: [] };
            }
            export async function search_public(args: { query: string }, ctx: Ctx): Promise<SearchResult> {
                return { ok: true, results: { messages: [] } };
            }
            export async function sheets_read(args: { id: string }, ctx: Ctx): Promise<SheetsValuesResult> {
                return {};
            }
            export async function union_call(args: {}, ctx: Ctx): Promise<UnionResult> {
                return { slow: [] };
            }
            export async function echo_input(args: SharedInput, ctx: Ctx): Promise<SharedInput> {
                return args;
            }
            export async function identity<T extends SharedInput>(args: T, ctx: Ctx): Promise<T> {
                return args;
            }
        "#;
        let compiled = compile(source, Path::new("index.ts"), true).unwrap();
        let text = &compiled.ambient_declarations;

        // 1-hop return wrapper shapes and generic wrappers are directly visible.
        for present in [
            "interface Page<T>{nodes:T[];pageInfo:{hasNextPage:boolean;endCursor:string|null;};}",
            "interface BaseResult{ok:true;[field:string]:unknown;}",
            "interface SearchResult extends BaseResult{results:{messages:unknown[];};next_cursor?:string;}",
            "interface ProjectsResult{projects:(unknown&{classification:unknown;})[];pageInfo:Page<unknown>[",
            "picked?:unknown;",
            "mapped?:unknown;",
            "droppedIdx?:unknown;",
            "interface IssuesBatchResult{issues:unknown[];}",
            "interface SheetsValuesResult{spreadsheetId?:string;valueRanges?:unknown[];}",
            "interface FastResult{fast:unknown;}",
            "interface SlowResult{slow:unknown[];}",
            "type UnionResult=FastResult|SlowResult;",
            "function search_issues(args:{query:string;}):Promise<Page<unknown>>;",
            "function live_projects(args:{}):Promise<ProjectsResult>;",
            "function issues_batch(args:{ids:string[];}):Promise<IssuesBatchResult>;",
            "function get_pr(args:{number:number;}):Promise<{pull_request:unknown;}>;",
            "function list_branches(args:{repo:string;}):Promise<{branches:unknown[];}>;",
            "function search_public(args:{query:string;}):Promise<SearchResult>;",
            "function sheets_read(args:{id:string;}):Promise<SheetsValuesResult>;",
            "function union_call(args:{}):Promise<UnionResult>;",
            // Input types shared with return positions keep full fidelity.
            "interface SharedInput{id:string;tag:",
            "function echo_input(args:SharedInput):Promise<SharedInput>;",
            // Generic return parameter `T` does not collide with top-level `type T`.
            "function identity<T extends SharedInput>(args:T):Promise<T>;",
        ] {
            assert!(text.contains(present), "missing {present:?} in:\n{text}");
        }

        // Deep nested entity declarations and shadowed unused types stay excluded.
        for absent in [
            "INTERNAL_STATES",
            "DeepEntity",
            "secretDeepField",
            "interface Issue ",
            "interface Issue{",
            "identifier",
            "interface Branch",
            "commitSha",
            "SearchMessage",
            "SheetRange",
            "shadowCollision",
        ] {
            assert!(!text.contains(absent), "unexpected {absent:?} in:\n{text}");
        }

        // Output is valid `.d.ts` with zero diagnostics.
        let module = format!("declare module \"tools.demo\"{{\n{text}}}\n");
        let allocator = Allocator::default();
        let parsed = Parser::new(&allocator, &module, SourceType::d_ts()).parse();
        assert!(
            parsed.diagnostics.is_empty(),
            "invalid .d.ts:\n{module}\n{}",
            render(parsed.diagnostics, &module)
        );
    }
}
