//! The state store options reach fjall, default to fjall's own settings except for filter
//! and index partitioning, and refuse a per-keyspace setting that differs from the one an
//! existing keyspace was created with.

use super::tests::{commit, one_row};
use super::*;
use crate::state::options::StateStoreOptions;
use clap::{CommandFactory, Parser};
use fjall::config::PartitioningPolicy;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Parser)]
struct Cli {
    #[command(flatten)]
    options: StateStoreOptions,
}

fn parse(args: &[&str]) -> StateStoreOptions {
    Cli::try_parse_from(std::iter::once("koral").chain(args.iter().copied()))
        .unwrap()
        .options
}

/// Every per-keyspace setting, each different from fjall's default.
const KEYSPACE_FLAGS: &[(&str, &str)] = &[
    ("--state-data-block-size", "8192,16384"),
    ("--state-filter-policy", "fpr:0.001,bits:12,none"),
    ("--state-filter-pinning", "true,true"),
    ("--state-index-pinning", "true,false"),
    ("--state-filter-partitioning", "true,false"),
    ("--state-index-partitioning", "true,true,false"),
    ("--state-data-block-compression", "lz4,none"),
    ("--state-index-block-compression", "lz4"),
    ("--state-expect-point-read-hits", "true"),
    ("--state-data-block-hash-ratio", "0.5,0.75"),
    ("--state-data-block-restart-interval", "4,8"),
    ("--state-leveled-l0-threshold", "6"),
    ("--state-leveled-target-size", "33554432"),
    ("--state-leveled-level-ratio", "8,6"),
];

fn flags(pairs: &[(&str, &str)]) -> Vec<String> {
    pairs
        .iter()
        .flat_map(|(flag, value)| [flag.to_string(), value.to_string()])
        .collect()
}

fn parse_pairs(pairs: &[(&str, &str)]) -> StateStoreOptions {
    let args = flags(pairs);
    parse(&args.iter().map(String::as_str).collect::<Vec<_>>())
}

fn open(dir: &Path, options: &StateStoreOptions) -> Result<Engine> {
    Engine::open(dir, options)
}

/// A store with every keyspace kind created under `options`.
fn create_store(dir: &Path, options: &StateStoreOptions) {
    let engine = open(dir, options).unwrap();
    for name in [state_name("t"), keys_name("t"), ranged_name("r")] {
        engine.create(&name).unwrap();
    }
}

fn same_options(a: &KeyspaceCreateOptions, b: &KeyspaceCreateOptions) {
    assert_eq!(a.data_block_size_policy, b.data_block_size_policy);
    assert_eq!(a.filter_policy, b.filter_policy);
    assert_eq!(a.filter_block_pinning_policy, b.filter_block_pinning_policy);
    assert_eq!(a.index_block_pinning_policy, b.index_block_pinning_policy);
    assert_eq!(a.filter_block_partitioning_policy, b.filter_block_partitioning_policy);
    assert_eq!(a.index_block_partitioning_policy, b.index_block_partitioning_policy);
    assert_eq!(a.data_block_compression_policy, b.data_block_compression_policy);
    assert_eq!(a.index_block_compression_policy, b.index_block_compression_policy);
    assert_eq!(a.expect_point_read_hits, b.expect_point_read_hits);
    assert_eq!(a.data_block_hash_ratio_policy, b.data_block_hash_ratio_policy);
    assert_eq!(
        a.data_block_restart_interval_policy,
        b.data_block_restart_interval_policy
    );
    assert_eq!(
        a.index_block_restart_interval_policy,
        b.index_block_restart_interval_policy
    );
    assert_eq!(a.compaction_strategy.get_name(), b.compaction_strategy.get_name());
    assert_eq!(a.compaction_strategy.get_config(), b.compaction_strategy.get_config());
    assert_eq!(a.kv_separation_opts, b.kv_separation_opts);
}

#[test]
fn every_option_has_a_flag_and_an_environment_variable() {
    let command = Cli::command();
    let mut seen = 0;
    for arg in command.get_arguments() {
        let long = arg.get_long().unwrap();
        let env = arg.get_env().unwrap().to_str().unwrap();
        assert_eq!(env, format!("KORAL_{}", long.to_uppercase().replace('-', "_")));
        seen += 1;
    }
    // 6 database-wide settings (including the memtable rotation threshold), then the
    // per-keyspace ones.
    assert_eq!(seen, 6 + KEYSPACE_FLAGS.len());
}

/// What a keyspace gets when no option is given: fjall's defaults, with filters and indexes
/// partitioned at every level.
fn default_keyspace_options() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default()
        .filter_block_partitioning_policy(PartitioningPolicy::all(true))
        .index_block_partitioning_policy(PartitioningPolicy::all(true))
}

#[test]
fn no_options_leave_fjalls_defaults_except_partitioning() {
    let none = StateStoreOptions::default();
    none.validate().unwrap();
    same_options(&none.keyspace_options(), &default_keyspace_options());
    let dir = tempfile::tempdir().unwrap();
    let ours = none.database_builder(&dir.path().join("a")).open().unwrap();
    let fjalls = Database::builder(dir.path().join("b")).open().unwrap();
    assert_eq!(ours.cache_capacity(), fjalls.cache_capacity());
    assert_eq!(ours.cache_capacity(), 32 * 1024 * 1024);
    // A store created with no options stores those options in every keyspace that takes
    // the settings, and the start-up check accepts them.
    let store = dir.path().join("store");
    create_store(&store, &none);
    let engine = open(&store, &none).unwrap();
    for name in [state_name("t"), keys_name("t"), ranged_name("r")] {
        let ks = engine.existing(&name).unwrap().unwrap();
        assert_eq!(&*stored_options(&ks).filter_block_partitioning_policy, &[true]);
        assert_eq!(&*stored_options(&ks).index_block_partitioning_policy, &[true]);
        same_options(stored_options(&ks), &default_keyspace_options());
    }
}

/// The partitioning fjall stored for the keyspace `name`: filter, then index.
fn stored_partitioning(engine: &Engine, name: &str) -> (Vec<bool>, Vec<bool>) {
    let ks = engine.existing(name).unwrap().unwrap();
    let stored = stored_options(&ks);
    (
        stored.filter_block_partitioning_policy.to_vec(),
        stored.index_block_partitioning_policy.to_vec(),
    )
}

/// fjall's own layout, partitioned only from level 3, which stores made before
/// partitioning became the default have.
const OLD_LAYOUT: &[(&str, &str)] = &[
    ("--state-filter-partitioning", "false,false,false,true"),
    ("--state-index-partitioning", "false,false,false,true"),
];

#[test]
fn a_store_with_the_old_layout_keeps_it_and_opens_with_no_flags() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), &parse_pairs(OLD_LAYOUT)).unwrap();
    commit(&engine, &one_row("t", b"k", b"v"));
    drop(engine);

    let old = vec![false, false, false, true];
    let engine = open(dir.path(), &StateStoreOptions::default()).unwrap();
    assert_eq!(engine.get("t", b"k").unwrap(), Some(b"v".to_vec()));
    for name in [state_name("t"), keys_name("t")] {
        assert_eq!(stored_partitioning(&engine, &name), (old.clone(), old.clone()));
    }
    // A keyspace first created now takes the default, so the store is mixed, and it
    // still opens with no flags.
    engine.create(&state_name("later")).unwrap();
    drop(engine);
    let engine = open(dir.path(), &StateStoreOptions::default()).unwrap();
    assert_eq!(engine.get("t", b"k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(
        stored_partitioning(&engine, &state_name("t")),
        (old.clone(), old.clone())
    );
    assert_eq!(
        stored_partitioning(&engine, &state_name("later")),
        (vec![true], vec![true])
    );
}

/// The warning for `--state-{kind}-pinning` naming `levels`.
fn pinning_warning(kind: &str, blocks: &str, levels: &str) -> String {
    format!(
        "--state-{kind}-pinning has no effect at levels {levels} of newly created keyspaces, whose {blocks} are \
         partitioned there; to pin them, turn --state-{kind}-partitioning off for those levels"
    )
}

#[test]
fn pinning_a_partitioned_level_warns_naming_the_levels() {
    let filter = |levels| pinning_warning("filter", "filters", levels);
    let index = |levels| pinning_warning("index", "indexes", levels);
    let cases: &[(&[&str], Vec<String>)] = &[
        // The default partitioning, with filter and index checked apart; a list's last
        // value repeats to the seventh level.
        (&["--state-filter-pinning", "true"], vec![filter("0,1,2,3,4,5,6")]),
        (
            &[
                "--state-filter-pinning",
                "true,false",
                "--state-index-pinning",
                "true,true,false",
            ],
            vec![filter("0"), index("0,1")],
        ),
        // A partly partitioned list: only the overlapping levels.
        (
            &[
                "--state-index-pinning",
                "false,true",
                "--state-index-partitioning",
                "false,false,true,false,true",
            ],
            vec![index("2,4,5,6")],
        ),
        // Partitioning off where the pinning asks, for that kind only.
        (
            &[
                "--state-filter-pinning",
                "true,true,false",
                "--state-filter-partitioning",
                "false,false,true",
                "--state-index-pinning",
                "true",
                "--state-index-partitioning",
                "false",
            ],
            vec![],
        ),
        (
            &["--state-filter-pinning", "true", "--state-index-partitioning", "false"],
            vec![filter("0,1,2,3,4,5,6")],
        ),
        // Pinning given as false, or not given.
        (
            &["--state-filter-pinning", "false", "--state-index-pinning", "false"],
            vec![],
        ),
        (&[], vec![]),
        (&["--state-filter-partitioning", "true"], vec![]),
    ];
    for (args, warnings) in cases {
        assert_eq!(&parse(args).pinning_warnings(), warnings, "{args:?}");
    }
}

#[test]
fn an_old_layout_store_opens_with_the_pinning_it_stored() {
    let dir = tempfile::tempdir().unwrap();
    create_store(dir.path(), &parse_pairs(OLD_LAYOUT));
    let pinning = parse(&[
        "--state-filter-pinning",
        "true,false",
        "--state-index-pinning",
        "true,true,false",
    ]);
    // It warns for keyspaces still to be created, and does not refuse the existing ones,
    // where the pinning acts.
    assert_eq!(pinning.pinning_warnings().len(), 2);
    open(dir.path(), &pinning).unwrap();
}

#[test]
fn partitioning_can_be_turned_off_for_a_new_store_filter_and_index_apart() {
    for (flags, filter, index) in [
        (&["--state-filter-partitioning", "false"][..], false, true),
        (&["--state-index-partitioning", "false"][..], true, false),
        (
            &[
                "--state-filter-partitioning",
                "false",
                "--state-index-partitioning",
                "false",
            ][..],
            false,
            false,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        create_store(dir.path(), &parse(flags));
        let engine = open(dir.path(), &StateStoreOptions::default()).unwrap();
        for name in [state_name("t"), keys_name("t"), ranged_name("r")] {
            assert_eq!(
                stored_partitioning(&engine, &name),
                (vec![filter], vec![index]),
                "{flags:?}"
            );
        }
    }
}

#[test]
fn the_cache_size_reaches_fjall() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), &parse(&["--state-cache-size", "5242880"])).unwrap();
    assert_eq!(engine.db.inner.cache_capacity(), 5_242_880);
}

#[test]
fn the_journal_compression_reaches_fjall() {
    // A large compressible value is journaled compressed under lz4 and verbatim under none.
    let size = |compression: &str| {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &parse(&["--state-journal-compression", compression])).unwrap();
        let ks = engine.create(&state_name("t")).unwrap();
        ks.insert("k", vec![7u8; 1024 * 1024]).unwrap();
        engine.db.inner.journal_disk_space().unwrap()
    };
    let (lz4, none) = (size("lz4"), size("none"));
    assert!(lz4 < none / 10, "lz4 journal {lz4} bytes, uncompressed {none} bytes");
}

#[test]
fn the_keyspace_settings_reach_fjall_and_stay_stored() {
    let dir = tempfile::tempdir().unwrap();
    let options = parse_pairs(KEYSPACE_FLAGS);
    create_store(dir.path(), &options);
    // Reopened: fjall rebuilds each keyspace from what it stored, so these are the
    // persisted values, not the ones the process passed.
    let engine = open(dir.path(), &StateStoreOptions::default()).unwrap();
    for name in [state_name("t"), keys_name("t"), ranged_name("r")] {
        let ks = engine.existing(&name).unwrap().unwrap();
        let stored = stored_options(&ks);
        assert_eq!(&*stored.data_block_size_policy, &[8192, 16384]);
        assert_eq!(
            &*stored.filter_policy,
            &[
                fjall::config::FilterPolicyEntry::Bloom(fjall::config::BloomConstructionPolicy::FalsePositiveRate(
                    0.001
                )),
                fjall::config::FilterPolicyEntry::Bloom(fjall::config::BloomConstructionPolicy::BitsPerKey(12.0)),
                fjall::config::FilterPolicyEntry::None,
            ]
        );
        assert_eq!(&*stored.filter_block_pinning_policy, &[true, true]);
        assert_eq!(&*stored.index_block_pinning_policy, &[true, false]);
        assert_eq!(&*stored.filter_block_partitioning_policy, &[true, false]);
        assert_eq!(&*stored.index_block_partitioning_policy, &[true, true, false]);
        assert_eq!(
            &*stored.data_block_compression_policy,
            &[fjall::CompressionType::Lz4, fjall::CompressionType::None]
        );
        assert_eq!(&*stored.index_block_compression_policy, &[fjall::CompressionType::Lz4]);
        assert!(stored.expect_point_read_hits);
        assert_eq!(&*stored.data_block_hash_ratio_policy, &[0.5, 0.75]);
        assert_eq!(&*stored.data_block_restart_interval_policy, &[4, 8]);
        let expected = fjall::compaction::Leveled::default()
            .with_l0_threshold(6)
            .with_table_target_size(33_554_432)
            .with_level_ratio_policy(vec![8.0, 6.0]);
        let expected = KeyspaceCreateOptions::default().compaction_strategy(Arc::new(expected));
        assert_eq!(
            stored.compaction_strategy.get_config(),
            expected.compaction_strategy.get_config()
        );
    }
}

/// The memtable rotation threshold is a setting: a small one rotates a keyspace's
/// memtable after half as much data as the default would take.
#[test]
fn the_max_memtable_size_sets_the_rotation_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let threshold = 1_048_576u64;
    let engine = open(
        dir.path(),
        &parse(&["--state-max-memtable-size", &threshold.to_string()]),
    )
    .unwrap();
    let value = vec![7u8; (threshold / 2) as usize];
    commit(&engine, &one_row("t", b"k1", &value));
    commit(&engine, &one_row("t", b"k2", &value));
    let state = engine.existing(&state_name("t")).unwrap().unwrap();
    assert!(
        !state.rotate_memtable().unwrap(),
        "the second commit crossed the configured threshold and sealed the memtable"
    );
    // The default threshold is still 16 MiB.
    assert_eq!(StateStoreOptions::default().max_memtable_size(), 16 * 1024 * 1024);
    assert_eq!(
        parse(&["--state-max-memtable-size", "16777216"]).max_memtable_size(),
        16_777_216
    );
}

#[test]
fn a_setting_that_differs_from_a_stored_keyspace_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    create_store(dir.path(), &StateStoreOptions::default());
    // No flag, and the flag at the stored value (also written per level), open.
    open(dir.path(), &StateStoreOptions::default()).unwrap();
    open(dir.path(), &parse(&["--state-data-block-size", "4096"])).unwrap();
    open(dir.path(), &parse(&["--state-data-block-size", "4096,4096"])).unwrap();
    // The database-wide settings are not stored, so they may differ.
    open(
        dir.path(),
        &parse(&["--state-cache-size", "1048576", "--state-worker-threads", "2"]),
    )
    .unwrap();
    for (flag, value) in KEYSPACE_FLAGS {
        let error = match open(dir.path(), &parse(&[flag, value])) {
            Ok(_) => panic!("{flag} {value} was accepted"),
            Err(error) => format!("{error:#}"),
        };
        assert!(error.contains(flag), "{error}");
        assert!(
            error.contains("state/t") || error.contains("keys/t") || error.contains("ranged/r"),
            "{error}"
        );
    }
    let error = format!(
        "{:#}",
        open(dir.path(), &parse(&["--state-data-block-size", "8192"]))
            .err()
            .unwrap()
    );
    assert!(error.contains("--state-data-block-size 4096"), "{error}");
    assert!(error.contains("is 8192"), "{error}");
}

#[test]
fn a_keyspace_created_later_gets_the_flag_value() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), &parse(&["--state-data-block-size", "8192"])).unwrap();
    let ks = engine.create(&state_name("later")).unwrap();
    assert_eq!(&*stored_options(&ks).data_block_size_policy, &[8192]);
}

#[test]
fn invalid_values_are_refused_before_anything_opens() {
    let invalid: &[(&[&str], &str)] = &[
        (&["--state-cache-size", "0"], "--state-cache-size"),
        (&["--state-worker-threads", "0"], "--state-worker-threads"),
        (&["--state-max-cached-files", "9"], "--state-max-cached-files"),
        (&["--state-max-journal-size", "1048576"], "--state-max-journal-size"),
        (&["--state-data-block-size", "512"], "--state-data-block-size"),
        (&["--state-data-block-size", "4096,2097152"], "--state-data-block-size"),
        (&["--state-filter-policy", "fpr:1.5"], "--state-filter-policy"),
        (&["--state-filter-policy", "bits:0"], "--state-filter-policy"),
        (&["--state-filter-policy", "bits:0.5"], "--state-filter-policy"),
        (&["--state-filter-policy", "bits:10.5"], "--state-filter-policy"),
        (&["--state-filter-policy", "bits:1e30"], "--state-filter-policy"),
        (&["--state-filter-policy", "fpr:0.00000001"], "--state-filter-policy"),
        (&["--state-data-block-hash-ratio=-0"], "--state-data-block-hash-ratio"),
        (
            &["--state-data-block-hash-ratio", "1000"],
            "--state-data-block-hash-ratio",
        ),
        (&["--state-leveled-l0-threshold", "21"], "--state-leveled-l0-threshold"),
        (
            &["--state-leveled-target-size", "16777215"],
            "--state-leveled-target-size",
        ),
        (
            &["--state-leveled-target-size", "9223372036854775807"],
            "--state-leveled-target-size",
        ),
        (&["--state-data-block-hash-ratio=-1"], "--state-data-block-hash-ratio"),
        (
            &["--state-data-block-restart-interval", "0"],
            "--state-data-block-restart-interval",
        ),
        (&["--state-leveled-l0-threshold", "0"], "--state-leveled-l0-threshold"),
        (&["--state-leveled-target-size", "0"], "--state-leveled-target-size"),
        (
            &["--state-leveled-level-ratio", "10,1.9"],
            "--state-leveled-level-ratio",
        ),
        (&["--state-leveled-level-ratio", "26"], "--state-leveled-level-ratio"),
        (&["--state-max-memtable-size", "0"], "--state-max-memtable-size"),
    ];
    for (args, flag) in invalid {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("never");
        let error = match open(&path, &parse(args)) {
            Ok(_) => panic!("{args:?} was accepted"),
            Err(error) => format!("{error:#}"),
        };
        assert!(error.contains(flag), "{error}");
        assert!(!path.exists(), "{args:?} opened a store before it was refused");
    }
    // Malformed lists and values are refused by the parser.
    for args in [
        ["--state-filter-policy", "bloom"],
        ["--state-filter-policy", "bits:x"],
        ["--state-data-block-size", "4096,abc"],
        ["--state-data-block-compression", "zstd"],
        ["--state-filter-pinning", "yes,no"],
        ["--state-journal-compression", "gzip"],
    ] {
        assert!(Cli::try_parse_from(["koral", args[0], args[1]]).is_err(), "{args:?}");
    }
}

/// The threads of this process.
fn threads() -> usize {
    if cfg!(target_os = "linux") {
        std::fs::read_dir("/proc/self/task").unwrap().count()
    } else {
        let out = Command::new("ps")
            .args(["-M", "-p", &std::process::id().to_string()])
            .output()
            .unwrap();
        String::from_utf8(out.stdout).unwrap().lines().count() - 1
    }
}

const THREADS_CHILD: &str = "KORAL_TEST_STATE_WORKER_THREADS";
const THREADS_STORE: &str = "KORAL_TEST_STATE_WORKER_STORE";

/// The threads an opened store with `workers` worker threads adds, measured in a process
/// of its own so that no other test's threads are counted. The store is made here, so
/// that no database of the child's own is still closing while it counts.
fn threads_added(workers: usize) -> usize {
    let dir = tempfile::tempdir().unwrap();
    drop(open(dir.path(), &StateStoreOptions::default()).unwrap());
    let test = "state::engine::options_tests::the_worker_threads_reach_fjall";
    let out = Command::new(std::env::current_exe().unwrap())
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(THREADS_CHILD, workers.to_string())
        .env(THREADS_STORE, dir.path())
        .output()
        .unwrap();
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(out.status.success(), "{text}");
    let at = text.find("threads-added=").expect("the child reported no count") + "threads-added=".len();
    text[at..].split_whitespace().next().unwrap().parse().unwrap()
}

#[test]
fn the_worker_threads_reach_fjall() {
    if let Ok(workers) = std::env::var(THREADS_CHILD) {
        let store = std::env::var(THREADS_STORE).unwrap();
        let before = threads();
        let _engine = open(Path::new(&store), &parse(&["--state-worker-threads", &workers])).unwrap();
        println!("threads-added={}", threads() - before);
        return;
    }
    assert_eq!(threads_added(6) - threads_added(1), 5);
}

/// The files under `dir` this process holds open.
fn open_files_under(dir: &Path) -> usize {
    let dir = dir.canonicalize().unwrap();
    if cfg!(target_os = "linux") {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| std::fs::read_link(fd.unwrap().path()).ok())
            .filter(|target| target.starts_with(&dir) && target.to_string_lossy().contains("/tables/"))
            .count()
    } else {
        let out = Command::new("lsof")
            .args(["-n", "-P", "-Fn", "-p", &std::process::id().to_string()])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|line| line.strip_prefix('n'))
            .filter(|path| Path::new(path).starts_with(&dir) && path.contains("/tables/"))
            .count()
    }
}

#[test]
fn the_max_cached_files_reach_fjall() {
    // The keys do not overlap, so compaction only moves tables down and never merges
    // their files away, and level 0 stays one run.
    const TABLES: usize = 100;
    let open_after_reading = |files: &[&str]| {
        let dir = tempfile::tempdir().unwrap();
        let mut args = vec!["--state-leveled-l0-threshold", "20"];
        args.extend_from_slice(files);
        let engine = open(dir.path(), &parse(&args)).unwrap();
        let ks = engine.create(&state_name("t")).unwrap();
        for i in 0..TABLES {
            ks.insert(format!("key{i:03}"), "value").unwrap();
            ks.rotate_memtable_and_wait().unwrap();
        }
        for i in 0..TABLES {
            assert!(ks.get(format!("key{i:03}")).unwrap().is_some());
        }
        open_files_under(dir.path())
    };
    let default = open_after_reading(&[]);
    let ten = open_after_reading(&["--state-max-cached-files", "10"]);
    // fjall's descriptor cache splits its capacity over at most 32 shards (quick_cache,
    // sized for 1,000 items) and each keeps at least one file, so 10 bounds it to 32.
    assert!(ten <= 32, "{ten} table files open with --state-max-cached-files 10");
    assert!(default >= 64, "{default} table files open by default");
}

#[test]
fn the_max_journal_size_reaches_fjall() {
    const MIB: usize = 1024 * 1024;
    // Incompressible values, so the journal holds what is written.
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    let mut value = vec![0u8; 4 * MIB];
    for byte in &mut value {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        *byte = seed as u8;
    }
    // An idle keyspace holds one unflushed row, which pins every journal until fjall
    // rotates it to get the journals under the bound.
    let write = |options: &[&str]| {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &parse(options)).unwrap();
        let idle = engine.create(&state_name("idle")).unwrap();
        idle.insert("k", "v").unwrap();
        let busy = engine.create(&state_name("busy")).unwrap();
        for i in 0..50 {
            busy.insert(format!("k{i}"), value.clone()).unwrap();
            busy.rotate_memtable_and_wait().unwrap();
        }
        (dir, engine)
    };
    let (_dir, bounded) = write(&["--state-max-journal-size", "67108864"]);
    let (_dir2, default) = write(&[]);
    let deadline = Instant::now() + Duration::from_secs(60);
    while bounded.db.inner.journal_count() > 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        bounded.db.inner.journal_count() <= 2,
        "{}",
        bounded.db.inner.journal_count()
    );
    assert!(
        default.db.inner.journal_count() >= 3,
        "{}",
        default.db.inner.journal_count()
    );
}

/// Koral's bookkeeping keyspaces keep fjall's defaults whatever the flags say.
#[test]
fn the_keyspace_settings_leave_bookkeeping_keyspaces_alone() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(dir.path(), &parse_pairs(KEYSPACE_FLAGS)).unwrap();
    for name in [OFFSETS, LAYOUTS, META] {
        let ks = engine.create(name).unwrap();
        same_options(stored_options(&ks), &KeyspaceCreateOptions::default());
    }
}

/// The extreme accepted values still flush, compact and keep taking commits: keys that
/// overlap, over more memtable rotations than the level-0 write halt.
#[test]
fn the_extreme_accepted_values_keep_writing() {
    let extremes: &[&[&str]] = &[
        &["--state-leveled-l0-threshold", "20"],
        &[
            "--state-filter-policy",
            "bits:1",
            "--state-data-block-hash-ratio",
            "8",
            "--state-leveled-target-size",
            "1099511627776",
        ],
        &["--state-filter-policy", "bits:100,fpr:0.0000001"],
        &[
            "--state-leveled-target-size",
            "16777216",
            "--state-leveled-l0-threshold",
            "1",
            "--state-leveled-level-ratio",
            "2",
        ],
        &["--state-leveled-level-ratio", "25"],
    ];
    for args in extremes {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(dir.path(), &parse(args)).unwrap();
        let ks = engine.create(&state_name("t")).unwrap();
        for round in 0..45 {
            let mut batch = engine.db.batch();
            batch.insert(&ks, "a", format!("{round}"));
            batch.insert(&ks, "z", format!("{round}"));
            batch.commit().unwrap();
            ks.rotate_memtable_and_wait().unwrap();
        }
        assert_eq!(&*ks.get("a").unwrap().unwrap(), b"44", "{args:?}");
    }
}
