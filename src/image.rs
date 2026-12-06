//! The worker image: your binary, cross-compiled for Linux and packaged in a
//! distroless image in ECR.
//!
//! As in aji, the binary that calls [`map`](crate::map) is the worker. Its
//! image lives in the `burst-workers-rust` ECR repository under the tag
//! `{env_hash}-{arch}`, where `env_hash` identifies the running binary (see
//! [`env_hash`]) and `arch` is `amd64` or `arm64`. [`setup`] builds and pushes
//! it; `map` looks it up under the same tag and returns
//! [`FerroError::Setup`] if it is missing.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use aws_config::BehaviorVersion;
use base64::Engine as _;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::config::{load_config, Config};
use crate::errors::{FerroError, Result};

/// The ECR repository that holds Rust worker images.
pub const WORKER_REPO: &str = "burst-workers-rust";

/// Returns the env hash of the binary at `path`: the hex SHA-256 of its path,
/// modification time (nanoseconds since the Unix epoch) and size, like aji's
/// `EnvHash`. It changes whenever the binary is rebuilt, without reading the
/// whole file.
///
/// # Errors
/// Returns [`FerroError::Io`] if the file cannot be read.
pub fn env_hash(path: &Path) -> Result<String> {
    let meta = std::fs::metadata(path)?;
    let mtime = meta
        .modified()?
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut h = Sha256::new();
    h.update(format!("{}:{}:{}", path.display(), mtime, meta.len()));
    Ok(hex::encode(h.finalize()))
}

/// Returns the canonical architecture name for `arch`: `"amd64"` for `""`,
/// `"amd64"` or `"x86_64"`; `"arm64"` for `"arm64"` or `"aarch64"`.
///
/// # Errors
/// Returns [`FerroError::Config`] for anything else.
pub fn normalize_arch(arch: &str) -> Result<&'static str> {
    match arch {
        "" | "amd64" | "x86_64" => Ok("amd64"),
        "arm64" | "aarch64" => Ok("arm64"),
        other => Err(FerroError::Config(format!(
            "unknown arch {other:?}: use \"x86_64\" (or \"amd64\") or \"arm64\""
        ))),
    }
}

/// Returns the ECR tag of the worker image for an env hash and a canonical
/// architecture: `{env_hash}-{arch}`, so both architectures of one binary
/// coexist in [`WORKER_REPO`].
pub fn image_tag(env_hash: &str, arch: &str) -> String {
    format!("{env_hash}-{arch}")
}

/// Returns the URI of the worker image with `tag` in the registry at
/// `ecr_base_uri` (`{account}.dkr.ecr.{region}.amazonaws.com`).
pub fn image_uri(ecr_base_uri: &str, tag: &str) -> String {
    format!("{}/{WORKER_REPO}:{tag}", ecr_base_uri.trim_end_matches('/'))
}

/// The worker binary's file name in the image build context.
const WORKER_BINARY_NAME: &str = "worker";

/// Returns the worker image's Dockerfile. `distroless/static` provides CA
/// certificates for TLS to AWS and nothing else (no shell, no libc), so the
/// binary must be statically linked. Building it for another architecture
/// than the host's needs no emulation: it only copies the binary in.
pub fn worker_dockerfile() -> String {
    format!(
        "FROM gcr.io/distroless/static:nonroot\n\
         COPY {WORKER_BINARY_NAME} /worker\n\
         ENTRYPOINT [\"/worker\", \"--ferro-worker\"]\n"
    )
}

/// Returns the Rust target triple ferro cross-compiles workers for.
pub(crate) fn target_triple(arch: &str) -> &'static str {
    match arch {
        "arm64" => "aarch64-unknown-linux-musl",
        _ => "x86_64-unknown-linux-musl",
    }
}

/// A worker image: the env hash of the binary it is for, its architecture and
/// its ECR tag.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct WorkerImage {
    pub(crate) env_hash: String,
    /// `"amd64"` or `"arm64"`.
    pub(crate) arch: &'static str,
    pub(crate) tag: String,
}

impl WorkerImage {
    /// Returns the worker image of the binary at `binary` for `arch`.
    pub(crate) fn for_binary(binary: &Path, arch: &str) -> Result<Self> {
        let env_hash = env_hash(binary)?;
        let arch = normalize_arch(arch)?;
        let tag = image_tag(&env_hash, arch);
        Ok(WorkerImage {
            env_hash,
            arch,
            tag,
        })
    }

    /// Returns the worker image of the running binary for `arch`. `setup`
    /// pushes it under this tag and `map` looks it up under it.
    pub(crate) fn current(arch: &str) -> Result<Self> {
        Self::for_binary(&current_exe()?, arch)
    }

    pub(crate) fn uri(&self, ecr_base_uri: &str) -> String {
        image_uri(ecr_base_uri, &self.tag)
    }

    pub(crate) fn platform(&self) -> String {
        format!("linux/{}", self.arch)
    }
}

fn current_exe() -> Result<PathBuf> {
    let p = std::env::current_exe()?;
    Ok(std::fs::canonicalize(&p).unwrap_or(p))
}

// ---------- ECR ----------

/// The ECR operations the worker image needs. Tests substitute a fake.
pub(crate) trait Registry: Send + Sync {
    /// Reports whether [`WORKER_REPO`] has an image tagged `tag`.
    fn has_image(&self, tag: &str) -> impl Future<Output = Result<bool>> + Send;
}

/// A [`Registry`] backed by the ECR API.
pub(crate) struct EcrRegistry {
    client: aws_sdk_ecr::Client,
    /// The account ID from `ecr_base_uri`, if it has one.
    registry_id: Option<String>,
}

impl EcrRegistry {
    pub(crate) fn new(aws_cfg: &aws_config::SdkConfig, ecr_base_uri: &str) -> Self {
        EcrRegistry {
            client: aws_sdk_ecr::Client::new(aws_cfg),
            registry_id: registry_id(ecr_base_uri),
        }
    }

    async fn create_repository(&self) -> Result<()> {
        match self
            .client
            .create_repository()
            .set_registry_id(self.registry_id.clone())
            .repository_name(WORKER_REPO)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|se| se.is_repository_already_exists_exception()) =>
            {
                Ok(())
            }
            Err(e) => Err(FerroError::Aws(format!(
                "creating ECR repository {WORKER_REPO}: {e}"
            ))),
        }
    }

    /// Returns the password for `docker login --username AWS`.
    async fn login_password(&self) -> Result<String> {
        let out = self
            .client
            .get_authorization_token()
            .send()
            .await
            .map_err(|e| FerroError::Aws(format!("getting ECR authorization token: {e}")))?;
        let token = out
            .authorization_data()
            .first()
            .and_then(|d| d.authorization_token())
            .ok_or_else(|| FerroError::Aws("ECR returned no authorization token".into()))?;
        decode_auth_token(token)
    }
}

impl Registry for EcrRegistry {
    async fn has_image(&self, tag: &str) -> Result<bool> {
        let id = aws_sdk_ecr::types::ImageIdentifier::builder()
            .image_tag(tag)
            .build();
        match self
            .client
            .describe_images()
            .set_registry_id(self.registry_id.clone())
            .repository_name(WORKER_REPO)
            .image_ids(id)
            .send()
            .await
        {
            Ok(out) => Ok(!out.image_details().is_empty()),
            Err(e)
                if e.as_service_error().is_some_and(|se| {
                    se.is_image_not_found_exception() || se.is_repository_not_found_exception()
                }) =>
            {
                Ok(false)
            }
            Err(e) => Err(FerroError::Aws(format!(
                "looking up image {WORKER_REPO}:{tag} in ECR: {e}"
            ))),
        }
    }
}

/// Returns the account ID at the start of an ECR registry host,
/// `{account}.dkr.ecr.{region}.amazonaws.com`.
fn registry_id(ecr_base_uri: &str) -> Option<String> {
    let host = ecr_base_uri.split('/').next().unwrap_or_default();
    let account = host.split('.').next().unwrap_or_default();
    (account.len() == 12 && account.bytes().all(|b| b.is_ascii_digit()))
        .then(|| account.to_string())
}

/// Decodes an ECR authorization token (base64 of `AWS:{password}`) into the
/// password.
fn decode_auth_token(token: &str) -> Result<String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(token.trim())
        .map_err(|e| FerroError::Aws(format!("decoding ECR authorization token: {e}")))?;
    let text = String::from_utf8(bytes)
        .map_err(|e| FerroError::Aws(format!("decoding ECR authorization token: {e}")))?;
    text.split_once(':')
        .map(|(_, password)| password.to_string())
        .ok_or_else(|| FerroError::Aws("ECR authorization token has no ':'".into()))
}

/// Returns [`FerroError::Setup`] if `registry` has no image for `img`, so
/// that `map` fails before writing anything instead of launching tasks that
/// cannot pull their image.
pub(crate) async fn verify_worker_image<R: Registry>(
    registry: &R,
    img: &WorkerImage,
) -> Result<()> {
    if registry.has_image(&img.tag).await? {
        return Ok(());
    }
    Err(FerroError::Setup {
        step: "verify ECR image".to_string(),
        cause: format!("no image with tag {} in {WORKER_REPO}", img.tag),
        remediation: "run ferro::setup() from this binary before calling map(), or pass \
                      MapOptions::image_uri"
            .to_string(),
    })
}

// ---------- setup ----------

/// Options for [`setup`].
#[derive(Clone, Debug, Default)]
pub struct SetupOptions {
    arch: String,
    binary_path: Option<PathBuf>,
    manifest_dir: Option<PathBuf>,
}

impl SetupOptions {
    /// Creates options for an `amd64` (x86_64) image built from the running
    /// binary's crate.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the image's architecture: `"x86_64"` (the default, also
    /// `"amd64"`) or `"arm64"` (Graviton, also `"aarch64"`). Pass the same
    /// value to [`MapOptions::arch`](crate::MapOptions::arch).
    #[must_use]
    pub fn arch(mut self, arch: impl Into<String>) -> Self {
        self.arch = arch.into();
        self
    }

    /// Uses a pre-built, statically linked Linux binary of this program for
    /// the image instead of cross-compiling, for example one built with
    /// `cross build --release --target x86_64-unknown-linux-musl`. The image
    /// is still tagged with the running binary's env hash, so build both from
    /// the same source.
    #[must_use]
    pub fn binary_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.binary_path = Some(path.into());
        self
    }

    /// Sets the directory of the `Cargo.toml` to cross-compile. By default
    /// ferro walks up from the running binary (`target/{profile}/...`) to the
    /// first directory with a `Cargo.toml`.
    #[must_use]
    pub fn manifest_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.manifest_dir = Some(dir.into());
        self
    }
}

/// Builds the worker image for the running binary and pushes it to ECR as
/// `{ecr_base_uri}/burst-workers-rust:{env_hash}-{arch}`. Returns the image
/// URI.
///
/// Call it from the same binary that calls [`map`](crate::map), before
/// `map`; it does nothing but one ECR lookup if the image is already there.
/// Otherwise it:
///
/// 1. creates the `burst-workers-rust` repository if needed;
/// 2. gets a static `linux/{arch}` build of the program: the
///    [`SetupOptions::binary_path`] binary; else the running binary, if it
///    already is one; else
///    `cargo build --release --target {x86_64|aarch64}-unknown-linux-musl`
///    (`cargo zigbuild` when `cargo-zigbuild` is installed) for the running
///    binary's `--bin` (or `--example`);
/// 3. builds a `gcr.io/distroless/static` image around it with
///    `docker build --platform linux/{arch}` (`podman` if Docker is not
///    reachable);
/// 4. logs in to ECR and pushes the image.
///
/// # Errors
/// [`FerroError::Config`] if the config cannot be read or `arch` is unknown;
/// [`FerroError::Setup`] if the binary cannot be built or found, or the
/// container build or push fails; [`FerroError::Aws`] for ECR errors.
pub async fn setup(opts: SetupOptions) -> Result<String> {
    let cfg = load_config()?;
    let exe = current_exe()?;
    let img = WorkerImage::for_binary(&exe, &opts.arch)?;
    let uri = img.uri(&cfg.ecr_base_uri);

    let aws_cfg = aws_config::defaults(BehaviorVersion::latest())
        .region(aws_config::Region::new(cfg.region.clone()))
        .load()
        .await;
    let registry = EcrRegistry::new(&aws_cfg, &cfg.ecr_base_uri);
    if registry.has_image(&img.tag).await? {
        eprintln!("✓ Worker image already in ECR: {uri}");
        return Ok(uri);
    }
    registry.create_repository().await?;

    let ctx = tempfile_dir("ferro-image")?;
    let result = build_and_push(&cfg, &registry, &img, &exe, &opts, &ctx, &uri).await;
    let _ = std::fs::remove_dir_all(&ctx);
    result?;
    eprintln!("✓ Image pushed: {uri}");
    Ok(uri)
}

async fn build_and_push(
    cfg: &Config,
    registry: &EcrRegistry,
    img: &WorkerImage,
    exe: &Path,
    opts: &SetupOptions,
    ctx: &Path,
    uri: &str,
) -> Result<()> {
    let binary = worker_binary(img.arch, exe, opts).await?;
    write_build_context(ctx, &binary)?;

    let cli = container_cli().await;
    build_image(&cli, ctx, &img.platform(), uri).await?;

    let password = registry.login_password().await?;
    let registry_host = cfg.ecr_base_uri.split('/').next().unwrap_or_default();
    run_cli(
        &cli,
        &[
            "login",
            "--username",
            "AWS",
            "--password-stdin",
            registry_host,
        ],
        Some(password.as_bytes()),
    )
    .await
    .map_err(|e| setup_error("docker login", e, "check that Docker can reach ECR"))?;
    run_cli(&cli, &["push", uri], None).await.map_err(|e| {
        setup_error(
            "docker push",
            e,
            "check the ECR repository and your IAM permissions",
        )
    })?;
    Ok(())
}

fn setup_error(step: &str, cause: String, remediation: &str) -> FerroError {
    FerroError::Setup {
        step: step.to_string(),
        cause,
        remediation: remediation.to_string(),
    }
}

/// Writes the Dockerfile and copies `binary` into the build context `ctx`.
fn write_build_context(ctx: &Path, binary: &Path) -> Result<()> {
    std::fs::create_dir_all(ctx)?;
    let dest = ctx.join(WORKER_BINARY_NAME);
    std::fs::copy(binary, &dest)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o755))?;
    }
    std::fs::write(ctx.join("Dockerfile"), worker_dockerfile())?;
    Ok(())
}

/// Builds the image in `ctx` for `platform` (`linux/{arch}`) and tags it
/// `tag`. The platform is explicit: on Apple Silicon a build without it is
/// `linux/arm64` only, which x86_64 tasks cannot pull.
pub(crate) async fn build_image(cli: &str, ctx: &Path, platform: &str, tag: &str) -> Result<()> {
    let ctx_str = ctx.to_string_lossy();
    run_cli(
        cli,
        &["build", "--platform", platform, "-t", tag, &ctx_str],
        None,
    )
    .await
    .map_err(|e| {
        setup_error(
            "docker build",
            e,
            "check that Docker (or Podman) is installed and running",
        )
    })
}

/// Returns the container CLI to use: `docker` if it is installed and its
/// daemon answers, else `podman` if installed, else `docker` (so the error
/// names it).
pub(crate) async fn container_cli() -> String {
    let docker_ok = tokio::process::Command::new("docker")
        .args(["info", "--format", "{{.ID}}"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|s| s.success());
    if docker_ok {
        return "docker".to_string();
    }
    let podman = tokio::process::Command::new("podman")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|s| s.success());
    if podman {
        "podman".to_string()
    } else {
        "docker".to_string()
    }
}

/// Runs `cli args...`, with its output going to stderr, and returns an error
/// with the exit status if it fails.
async fn run_cli(
    cli: &str,
    args: &[&str],
    stdin: Option<&[u8]>,
) -> std::result::Result<(), String> {
    let mut cmd = tokio::process::Command::new(cli);
    cmd.args(args)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("running {cli} {}: {e}", args.first().unwrap_or(&"")))?;
    if let (Some(input), Some(mut pipe)) = (stdin, child.stdin.take()) {
        pipe.write_all(input)
            .await
            .map_err(|e| format!("writing to {cli}: {e}"))?;
    }
    let status = child
        .wait()
        .await
        .map_err(|e| format!("waiting for {cli}: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!(
            "{cli} {} exited with {status}",
            args.first().unwrap_or(&"")
        ))
    }
}

fn tempfile_dir(prefix: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

// ---------- the worker binary ----------

/// Returns a static `linux/{arch}` build of the program; see [`setup`].
async fn worker_binary(arch: &str, exe: &Path, opts: &SetupOptions) -> Result<PathBuf> {
    if let Some(p) = &opts.binary_path {
        if !is_static_linux_binary(p, arch) {
            return Err(setup_error(
                "check worker binary",
                format!(
                    "{} is not a statically linked linux/{arch} executable",
                    p.display()
                ),
                &format!(
                    "build it for {} (e.g. with cross or cargo zigbuild)",
                    target_triple(arch)
                ),
            ));
        }
        return Ok(p.clone());
    }
    if is_static_linux_binary(exe, arch) {
        eprintln!("[ferro] Using the running binary, already static linux/{arch}");
        return Ok(exe.to_path_buf());
    }

    let manifest_dir = match &opts.manifest_dir {
        Some(d) => d.clone(),
        None => find_manifest_dir(exe).ok_or_else(|| {
            setup_error(
                "find crate",
                format!("no Cargo.toml above {}", exe.display()),
                "pass SetupOptions::manifest_dir or SetupOptions::binary_path",
            )
        })?,
    };
    let target = BinTarget::of(exe)?;
    let triple = target_triple(arch);
    let zigbuild = has_cargo_zigbuild().await;
    let args = cargo_build_args(&manifest_dir, &target, triple, zigbuild);
    eprintln!(
        "[ferro] Cross-compiling for linux/{arch}: cargo {}",
        args.join(" ")
    );
    let args_ref: Vec<&str> = args.iter().map(String::as_str).collect();
    run_cli(&cargo(), &args_ref, None).await.map_err(|e| {
        setup_error(
            "cross-compile worker",
            e,
            &format!(
                "install the target (rustup target add {triple}) and a linker for it \
                 (cargo install cargo-zigbuild, plus zig), or build with cross and pass \
                 SetupOptions::binary_path"
            ),
        )
    })?;

    let target_dir = cargo_target_dir(&manifest_dir).await?;
    let built = built_binary_path(&target_dir, triple, &target);
    if !is_static_linux_binary(&built, arch) {
        return Err(setup_error(
            "check worker binary",
            format!(
                "{} is missing or not a statically linked linux/{arch} executable",
                built.display()
            ),
            "pass SetupOptions::binary_path",
        ));
    }
    Ok(built)
}

fn cargo() -> String {
    std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string())
}

async fn has_cargo_zigbuild() -> bool {
    tokio::process::Command::new(cargo())
        .args(["zigbuild", "--help"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|s| s.success())
}

/// The cargo target the running binary was built from.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum BinTarget {
    Bin(String),
    Example(String),
}

impl BinTarget {
    /// `target/{profile}/examples/foo` is the example `foo`; anything else
    /// is the binary named like the file.
    pub(crate) fn of(exe: &Path) -> Result<Self> {
        let name = exe
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| FerroError::Config(format!("cannot name binary {}", exe.display())))?
            .to_string();
        let in_examples = exe
            .parent()
            .and_then(|p| p.file_name())
            .is_some_and(|n| n == "examples");
        Ok(if in_examples {
            BinTarget::Example(name)
        } else {
            BinTarget::Bin(name)
        })
    }
}

/// Returns the arguments to `cargo` that cross-compile `target`.
pub(crate) fn cargo_build_args(
    manifest_dir: &Path,
    target: &BinTarget,
    triple: &str,
    zigbuild: bool,
) -> Vec<String> {
    let mut args = vec![
        if zigbuild { "zigbuild" } else { "build" }.to_string(),
        "--release".to_string(),
        "--manifest-path".to_string(),
        manifest_dir
            .join("Cargo.toml")
            .to_string_lossy()
            .into_owned(),
        "--target".to_string(),
        triple.to_string(),
    ];
    match target {
        BinTarget::Bin(n) => args.extend(["--bin".to_string(), n.clone()]),
        BinTarget::Example(n) => args.extend(["--example".to_string(), n.clone()]),
    }
    args
}

/// Returns where cargo puts `target` built for `triple` in release mode.
pub(crate) fn built_binary_path(target_dir: &Path, triple: &str, target: &BinTarget) -> PathBuf {
    let release = target_dir.join(triple).join("release");
    match target {
        BinTarget::Bin(n) => release.join(n),
        BinTarget::Example(n) => release.join("examples").join(n),
    }
}

/// Returns the crate's target directory (honours `CARGO_TARGET_DIR` and
/// `.cargo/config.toml`), from `cargo metadata`.
async fn cargo_target_dir(manifest_dir: &Path) -> Result<PathBuf> {
    let manifest = manifest_dir.join("Cargo.toml");
    let out = tokio::process::Command::new(cargo())
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--manifest-path",
        ])
        .arg(&manifest)
        .stderr(Stdio::inherit())
        .output()
        .await?;
    if !out.status.success() {
        return Err(setup_error(
            "find target directory",
            format!("cargo metadata exited with {}", out.status),
            "pass SetupOptions::binary_path",
        ));
    }
    let meta: serde_json::Value = serde_json::from_slice(&out.stdout)?;
    meta["target_directory"]
        .as_str()
        .map(PathBuf::from)
        .ok_or_else(|| {
            setup_error(
                "find target directory",
                "cargo metadata has no target_directory".to_string(),
                "pass SetupOptions::binary_path",
            )
        })
}

/// Returns the first directory above `exe` that holds a `Cargo.toml`.
pub(crate) fn find_manifest_dir(exe: &Path) -> Option<PathBuf> {
    exe.ancestors()
        .skip(1)
        .find(|d| d.join("Cargo.toml").is_file())
        .map(Path::to_path_buf)
}

/// Reports whether `path` is a statically linked (no `PT_INTERP`) 64-bit
/// little-endian Linux ELF executable for `arch`.
pub(crate) fn is_static_linux_binary(path: &Path, arch: &str) -> bool {
    std::fs::read(path).is_ok_and(|data| elf_is_static_for(&data, arch))
}

/// See [`is_static_linux_binary`].
pub(crate) fn elf_is_static_for(data: &[u8], arch: &str) -> bool {
    const EM_X86_64: u16 = 62;
    const EM_AARCH64: u16 = 183;
    const PT_INTERP: u32 = 3;
    let u16_at = |o: usize| data.get(o..o + 2).map(|b| u16::from_le_bytes([b[0], b[1]]));
    let u32_at = |o: usize| {
        data.get(o..o + 4)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    };
    let u64_at = |o: usize| {
        data.get(o..o + 8)
            .map(|b| u64::from_le_bytes(b.try_into().unwrap_or([0; 8])))
    };

    // Magic, ELFCLASS64, little-endian; OS ABI System V (0) or GNU/Linux (3).
    if data.get(0..4) != Some(b"\x7fELF") || data.get(4) != Some(&2) || data.get(5) != Some(&1) {
        return false;
    }
    if !matches!(data.get(7), Some(0) | Some(3)) {
        return false;
    }
    let want = if arch == "arm64" {
        EM_AARCH64
    } else {
        EM_X86_64
    };
    if u16_at(18) != Some(want) {
        return false;
    }
    let (Some(phoff), Some(phentsize), Some(phnum)) = (u64_at(32), u16_at(54), u16_at(56)) else {
        return false;
    };
    for i in 0..phnum as usize {
        let Some(off) = (phoff as usize).checked_add(i * phentsize as usize) else {
            return false;
        };
        match u32_at(off) {
            Some(PT_INTERP) => return false,
            Some(_) => {}
            None => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tag_and_uri() {
        assert_eq!(image_tag("abc123", "amd64"), "abc123-amd64");
        assert_eq!(
            image_uri(
                "123456789012.dkr.ecr.us-east-1.amazonaws.com",
                "abc123-arm64"
            ),
            "123456789012.dkr.ecr.us-east-1.amazonaws.com/burst-workers-rust:abc123-arm64"
        );
        assert_eq!(
            image_uri("123456789012.dkr.ecr.us-east-1.amazonaws.com/", "t"),
            "123456789012.dkr.ecr.us-east-1.amazonaws.com/burst-workers-rust:t"
        );
    }

    #[test]
    fn arch_names() {
        for a in ["", "amd64", "x86_64"] {
            assert_eq!(normalize_arch(a).unwrap(), "amd64");
        }
        for a in ["arm64", "aarch64"] {
            assert_eq!(normalize_arch(a).unwrap(), "arm64");
        }
        assert!(matches!(
            normalize_arch("riscv64"),
            Err(FerroError::Config(_))
        ));
        assert_eq!(target_triple("amd64"), "x86_64-unknown-linux-musl");
        assert_eq!(target_triple("arm64"), "aarch64-unknown-linux-musl");
    }

    #[test]
    fn dockerfile() {
        assert_eq!(
            worker_dockerfile(),
            "FROM gcr.io/distroless/static:nonroot\n\
             COPY worker /worker\n\
             ENTRYPOINT [\"/worker\", \"--ferro-worker\"]\n"
        );
    }

    #[test]
    fn env_hash_is_stable_and_tracks_rebuilds() {
        let dir = tempfile_dir("ferro-test-hash").unwrap();
        let bin = dir.join("app");
        std::fs::write(&bin, b"v1").unwrap();
        let h1 = env_hash(&bin).unwrap();
        assert_eq!(h1.len(), 64);
        assert_eq!(env_hash(&bin).unwrap(), h1);
        std::fs::write(&bin, b"v2 is longer").unwrap();
        assert_ne!(env_hash(&bin).unwrap(), h1);

        let img = WorkerImage::for_binary(&bin, "x86_64").unwrap();
        assert_eq!(img.arch, "amd64");
        assert_eq!(img.tag, format!("{}-amd64", img.env_hash));
        assert_eq!(img.platform(), "linux/amd64");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn current_image_hashes_the_running_binary() {
        let img = WorkerImage::current("arm64").unwrap();
        assert_eq!(img.env_hash, env_hash(&current_exe().unwrap()).unwrap());
        assert!(img.tag.ends_with("-arm64"));
    }

    #[test]
    fn registry_id_from_base_uri() {
        assert_eq!(
            registry_id("123456789012.dkr.ecr.us-east-1.amazonaws.com").as_deref(),
            Some("123456789012")
        );
        assert_eq!(registry_id("localhost:5000"), None);
    }

    #[test]
    fn auth_token_decodes_to_password() {
        let token = base64::engine::general_purpose::STANDARD.encode("AWS:s3cr3t:with:colons");
        assert_eq!(decode_auth_token(&token).unwrap(), "s3cr3t:with:colons");
        assert!(decode_auth_token("not base64!").is_err());
    }

    struct FakeRegistry(Vec<String>);
    impl Registry for FakeRegistry {
        async fn has_image(&self, tag: &str) -> Result<bool> {
            Ok(self.0.iter().any(|t| t == tag))
        }
    }

    #[tokio::test]
    async fn missing_image_is_a_setup_error() {
        let img = WorkerImage {
            env_hash: "abc".into(),
            arch: "amd64",
            tag: "abc-amd64".into(),
        };
        verify_worker_image(&FakeRegistry(vec!["abc-amd64".into()]), &img)
            .await
            .unwrap();
        let err = verify_worker_image(&FakeRegistry(vec!["abc-arm64".into()]), &img)
            .await
            .unwrap_err();
        match err {
            FerroError::Setup {
                step,
                cause,
                remediation,
            } => {
                assert_eq!(step, "verify ECR image");
                assert_eq!(cause, "no image with tag abc-amd64 in burst-workers-rust");
                assert!(remediation.contains("ferro::setup()"), "{remediation}");
            }
            other => panic!("expected Setup, got {other:?}"),
        }
    }

    #[test]
    fn bin_target_and_paths() {
        let bin = BinTarget::of(Path::new("/w/target/debug/app")).unwrap();
        assert_eq!(bin, BinTarget::Bin("app".into()));
        let ex = BinTarget::of(Path::new("/w/target/debug/examples/square")).unwrap();
        assert_eq!(ex, BinTarget::Example("square".into()));

        assert_eq!(
            cargo_build_args(Path::new("/w"), &bin, "x86_64-unknown-linux-musl", false),
            [
                "build",
                "--release",
                "--manifest-path",
                "/w/Cargo.toml",
                "--target",
                "x86_64-unknown-linux-musl",
                "--bin",
                "app"
            ]
        );
        assert_eq!(
            cargo_build_args(Path::new("/w"), &ex, "aarch64-unknown-linux-musl", true)[..1],
            ["zigbuild"]
        );
        assert_eq!(
            built_binary_path(Path::new("/w/target"), "x86_64-unknown-linux-musl", &bin),
            Path::new("/w/target/x86_64-unknown-linux-musl/release/app")
        );
        assert_eq!(
            built_binary_path(Path::new("/w/target"), "aarch64-unknown-linux-musl", &ex),
            Path::new("/w/target/aarch64-unknown-linux-musl/release/examples/square")
        );
    }

    #[test]
    fn manifest_dir_is_found_above_the_binary() {
        let dir = tempfile_dir("ferro-test-manifest").unwrap();
        std::fs::write(dir.join("Cargo.toml"), "[package]\n").unwrap();
        let bin_dir = dir.join("target").join("debug");
        std::fs::create_dir_all(&bin_dir).unwrap();
        assert_eq!(
            find_manifest_dir(&bin_dir.join("app")).as_deref(),
            Some(dir.as_path())
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A minimal ELF64 little-endian header with one program header.
    fn elf(os_abi: u8, machine: u16, p_type: u32) -> Vec<u8> {
        let mut d = vec![0u8; 64 + 56];
        d[0..4].copy_from_slice(b"\x7fELF");
        d[4] = 2; // ELFCLASS64
        d[5] = 1; // little-endian
        d[6] = 1;
        d[7] = os_abi;
        d[16..18].copy_from_slice(&2u16.to_le_bytes()); // ET_EXEC
        d[18..20].copy_from_slice(&machine.to_le_bytes());
        d[32..40].copy_from_slice(&64u64.to_le_bytes()); // e_phoff
        d[54..56].copy_from_slice(&56u16.to_le_bytes()); // e_phentsize
        d[56..58].copy_from_slice(&1u16.to_le_bytes()); // e_phnum
        d[64..68].copy_from_slice(&p_type.to_le_bytes());
        d
    }

    #[test]
    fn elf_static_check() {
        const PT_LOAD: u32 = 1;
        const PT_INTERP: u32 = 3;
        assert!(elf_is_static_for(&elf(0, 62, PT_LOAD), "amd64"));
        assert!(elf_is_static_for(&elf(3, 183, PT_LOAD), "arm64"));
        // Wrong architecture.
        assert!(!elf_is_static_for(&elf(0, 62, PT_LOAD), "arm64"));
        // Dynamically linked (glibc): distroless/static has no libc.
        assert!(!elf_is_static_for(&elf(0, 62, PT_INTERP), "amd64"));
        // Not Linux/System V (e.g. FreeBSD).
        assert!(!elf_is_static_for(&elf(9, 62, PT_LOAD), "amd64"));
        // Not ELF (e.g. a Mach-O binary), or truncated.
        assert!(!elf_is_static_for(b"\xcf\xfa\xed\xfe", "amd64"));
        assert!(!elf_is_static_for(&elf(0, 62, PT_LOAD)[..60], "amd64"));
        // The test binary itself is not a static Linux amd64 build on macOS,
        // and on Linux it is dynamically linked.
        assert!(!is_static_linux_binary(&current_exe().unwrap(), "amd64"));
    }

    /// Builds the worker image from a stand-in binary for linux/amd64 and
    /// checks the platform. No push. Runs when Docker is reachable; skipped
    /// otherwise. CI's integration job runs it (`--include-ignored`).
    #[tokio::test]
    #[ignore = "needs Docker and network access to pull gcr.io/distroless/static"]
    async fn docker_builds_the_worker_image_for_the_task_platform() {
        if container_cli().await != "docker" {
            eprintln!("skipping: Docker is not reachable");
            return;
        }
        let ctx = tempfile_dir("ferro-test-image").unwrap();
        let fake_bin = ctx.join("stand-in");
        std::fs::write(&fake_bin, elf(0, 62, 1)).unwrap();
        write_build_context(&ctx.join("ctx"), &fake_bin).unwrap();
        let tag = format!("ferro-test-worker:{}", uuid::Uuid::new_v4().simple());

        build_image("docker", &ctx.join("ctx"), "linux/amd64", &tag)
            .await
            .unwrap();
        let out = std::process::Command::new("docker")
            .args([
                "image",
                "inspect",
                "--format",
                "{{.Os}}/{{.Architecture}} {{json .Config.Entrypoint}}",
                &tag,
            ])
            .output()
            .unwrap();
        let _ = std::process::Command::new("docker")
            .args(["image", "rm", "-f", &tag])
            .output();
        std::fs::remove_dir_all(&ctx).unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            r#"linux/amd64 ["/worker","--ferro-worker"]"#
        );
    }
}
