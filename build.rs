//! Build identity for the series-factory tools (`onchain-backfill` sidecar `tool_commit`).
//!
//! `SF_GIT_SHA` / `SF_GIT_DIRTY` from the environment win: the image build context has no
//! `.git` (Containerfile.rust `ARG SF_GIT_SHA`, passed by deploy-btr.sh from the pinned
//! series-factory gitlink), so `git` there reports "unknown". Without them, `git` in the tree.
//! Written to `$OUT_DIR/sf_git_{sha,dirty}` (read via `include_str!`) and as rustc-env.
fn main() {
    let git = |a: &[&str]| {
        std::process::Command::new("git")
            .args(a)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };
    let env = |k: &str| std::env::var(k).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty());
    let (sha, dirty) = match env("SF_GIT_SHA") {
        // A pinned remote sha builds a clean tree unless told otherwise.
        Some(sha) => (sha, env("SF_GIT_DIRTY").unwrap_or_else(|| "false".into())),
        None => (
            git(&["rev-parse", "--short", "HEAD"]).unwrap_or_else(|| "unknown".into()),
            git(&["status", "--porcelain"]).map_or("unknown".to_string(), |s| (!s.is_empty()).to_string()),
        ),
    };
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));
    std::fs::write(out.join("sf_git_sha"), &sha).expect("write sf_git_sha");
    std::fs::write(out.join("sf_git_dirty"), &dirty).expect("write sf_git_dirty");
    println!("cargo:rustc-env=SF_GIT_SHA={sha}");
    println!("cargo:rustc-env=SF_GIT_DIRTY={dirty}");
    println!("cargo:rerun-if-env-changed=SF_GIT_SHA");
    println!("cargo:rerun-if-env-changed=SF_GIT_DIRTY");
    for p in ["build.rs", "Cargo.toml", "src"] {
        println!("cargo:rerun-if-changed={p}");
    }
    if let Some(d) = git(&["rev-parse", "--git-dir"]) {
        for f in ["HEAD", "index"] {
            println!("cargo:rerun-if-changed={d}/{f}");
        }
    }
}
