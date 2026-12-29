//! Command-line settings are parsed and invalid values refused at start-up.

use std::process::Command;

fn script(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("job.sql");
    std::fs::write(
        &path,
        "CREATE TEMPORARY TABLE events (k STRING) WITH ('connector' = 'kafka', 'topic' = 'events', \
         'format' = 'json', 'properties.bootstrap.servers' = '127.0.0.1:1'); \
         CREATE TEMPORARY TABLE out (k STRING) WITH ('connector' = 'kafka', 'topic' = 'out', \
         'format' = 'json', 'properties.bootstrap.servers' = '127.0.0.1:1'); \
         INSERT INTO out SELECT k FROM events;",
    )
    .unwrap();
    path
}

#[test]
fn a_zero_read_buffer_size_is_refused_by_the_binary_flag_and_environment() {
    let dir = tempfile::tempdir().unwrap();
    let script = script(dir.path());
    let cases: &[(Vec<&str>, Option<&str>)] = &[
        (vec!["--read-buffer-size", "0"], None),
        (vec![], Some("0")),
        (vec!["--read-buffer-size", "0"], Some("1048576")),
    ];
    for (args, env) in cases {
        let state = dir.path().join("state");
        let mut command = Command::new(env!("CARGO_BIN_EXE_koral"));
        command.arg("run").arg(&script).arg("--state-dir").arg(&state);
        command.args(args);
        if let Some(value) = env {
            command.env("KORAL_READ_BUFFER_SIZE", value);
        }
        let out = command.output().expect("run koral");
        assert!(!out.status.success(), "accepted {args:?} {env:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("--read-buffer-size"), "{stderr}");
        assert!(!state.exists(), "opened a store before refusing");
    }
}
