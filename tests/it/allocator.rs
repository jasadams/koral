//! The `koral` binary allocates with jemalloc. The library's tests run in their own
//! binaries, which keep the system allocator, so this starts the real one.

use std::process::Command;

/// jemalloc prints its statistics when the process exits if asked to by `_RJEM_MALLOC_CONF`
/// (its prefixed `MALLOC_CONF`). A binary that does not allocate with it prints nothing.
#[test]
fn the_koral_binary_allocates_with_jemalloc() {
    let out = Command::new(env!("CARGO_BIN_EXE_koral"))
        .arg("--version")
        .env("_RJEM_MALLOC_CONF", "stats_print:true")
        .output()
        .expect("run koral");
    assert!(out.status.success(), "koral --version failed: {out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Begin jemalloc statistics"),
        "koral does not allocate with jemalloc; its stderr was: {stderr}"
    );
}
