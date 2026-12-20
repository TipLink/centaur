use std::process::Command;

#[test]
fn security_backend_rejections_precede_startup() {
    for (model, base) in [
        ("luna", "https://proxy.example"),
        ("neon", "https://proxy.example"),
        ("claude-sonnet-4-6", ""),
        ("claude-sonnet-4-6", "https://API.ANTHROPIC.COM.:443/v1"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_centaur-brain"))
            .env_clear()
            .env("BRAIN_ALLOWED_BACKENDS", "claude")
            .env("BRAIN_DEFAULT_MODEL", model)
            .env("ANTHROPIC_BASE_URL", base)
            .args(["serve", "--listen", "invalid"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("BRAIN_ALLOWED_BACKENDS"),
            "{model} {base}"
        );
    }
}
