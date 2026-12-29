//! The state store's tuning settings: one type, parsed from `--state-*` flags and
//! `KORAL_STATE_*` environment variables, validated, passed to the engine's open and
//! printed in the startup log.
//!
//! A setting that is not given leaves fjall's own default untouched (no fjall setter is
//! called for it), except filter and index partitioning, which Koral turns on at every level
//! for a new keyspace, and the memtable rotation threshold, which defaults to Koral's 16 MiB
//! bound. An existing keyspace keeps what it was created with.
//!
//! **Database-wide settings** (cache size, worker threads, cached files, journal size and
//! journal compression) are applied by [`StateStoreOptions::database_builder`] on every
//! open, so they can change between runs of one state directory.
//!
//! **Per-keyspace settings** (everything else) are fixed when a keyspace is created: fjall
//! rebuilds an existing keyspace from the configuration stored with it and ignores the
//! options passed to `Database::keyspace` (fjall 3.1.13 `db.rs` lines 468-475,
//! `recovery.rs` line 76). [`StateStoreOptions::check_stored`] therefore compares every
//! setting that was given against each existing keyspace at start-up and refuses a
//! difference. A setting that was not given is never compared.

use anyhow::{Result, bail, ensure};
use clap::Args;
use fjall::compaction::Leveled;
use fjall::config::{
    BlockSizePolicy, BloomConstructionPolicy, CompressionPolicy, FilterPolicy, FilterPolicyEntry, HashRatioPolicy,
    PartitioningPolicy, PinningPolicy, RestartIntervalPolicy,
};
use fjall::{CompressionType, DatabaseBuilder, KeyspaceCreateOptions};
use std::fmt::{self, Display};
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

/// fjall fixes every tree at seven levels (`options.rs` `from_kvs`, "Levels are currently
/// hard coded to 7"); a per-level list repeats its last value for the levels after it.
const LEVELS: usize = 7;
/// Filter and index partitioning when not given: every level.
const DEFAULT_PARTITIONING: &[bool] = &[true];
const KIB: u32 = 1024;
const MIB: u64 = 1024 * 1024;
const MAX_BITS_PER_KEY: f32 = 100.0;
/// The default `--state-max-memtable-size`: 16 MiB of writes per keyspace between its
/// memtable rotations.
pub const DEFAULT_MAX_MEMTABLE_SIZE: u64 = 16 * 1024 * 1024;
/// The lowest rate lsm-tree builds (`standard_bloom/builder.rs` `with_fp_rate`).
const MIN_FALSE_POSITIVE_RATE: f32 = 0.000_000_1;
const MAX_HASH_RATIO: f32 = 8.0;
/// fjall throttles writes from this many level-0 runs and halts them at 30
/// (`keyspace/mod.rs` `local_backpressure`, `check_write_halt`). It asks for compaction
/// only after a flush, and level 0 is compacted when it outranks the other levels, so a
/// threshold near 30 can leave writes halted for good.
const MAX_L0_THRESHOLD: u8 = 20;
/// lsm-tree compacts only the level with the highest score, and merges at most 50 times the
/// target size at once (`leveled/mod.rs` `choose`, `pick_minimal_compaction`): when that
/// level has no merge that fits, nothing is compacted, level 0 included, and writes halt.
/// A table overlaps about `ratio` times its size in the next level and a flushed table is up
/// to 64 MiB (`tree/mod.rs` `flush_to_tables`), so a small target finds nothing it may
/// merge: 16 MiB is enough for a flushed table at the default ratio.
const MIN_TARGET_SIZE: u64 = 16 * MIB;
/// lsm-tree multiplies the target size by the L0 threshold and by 50 in `u64`.
const MAX_TARGET_SIZE: u64 = 1 << 40;
/// With evenly spread keys a table overlaps about `ratio` times the target size in the next
/// level, and above about 50 times no merge fits; 25 leaves room for a level over its size.
const MAX_LEVEL_RATIO: f32 = 25.0;
/// The last level is never compacted, so it takes all the remaining data; a low ratio keeps
/// the level above it small against it. This does not rule out the halt: see the README.
const MIN_LEVEL_RATIO: f32 = 2.0;

/// A compression type as written on the command line.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Compression {
    None,
    Lz4,
}

impl Compression {
    fn fjall(self) -> CompressionType {
        match self {
            Compression::None => CompressionType::None,
            Compression::Lz4 => CompressionType::Lz4,
        }
    }

    fn of(stored: CompressionType) -> Self {
        match stored {
            CompressionType::None => Compression::None,
            CompressionType::Lz4 => Compression::Lz4,
        }
    }
}

impl Display for Compression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Compression::None => "none",
            Compression::Lz4 => "lz4",
        })
    }
}

/// One level's filter, as written on the command line: `none`, `bits:N` (bits per key) or
/// `fpr:P` (false-positive rate).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FilterEntry {
    None,
    Bits(f32),
    Fpr(f32),
}

impl FilterEntry {
    fn fjall(self) -> FilterPolicyEntry {
        match self {
            FilterEntry::None => FilterPolicyEntry::None,
            FilterEntry::Bits(bits) => FilterPolicyEntry::Bloom(BloomConstructionPolicy::BitsPerKey(bits)),
            FilterEntry::Fpr(rate) => FilterPolicyEntry::Bloom(BloomConstructionPolicy::FalsePositiveRate(rate)),
        }
    }

    fn of(stored: FilterPolicyEntry) -> Self {
        match stored {
            FilterPolicyEntry::None => FilterEntry::None,
            FilterPolicyEntry::Bloom(BloomConstructionPolicy::BitsPerKey(bits)) => FilterEntry::Bits(bits),
            FilterPolicyEntry::Bloom(BloomConstructionPolicy::FalsePositiveRate(rate)) => FilterEntry::Fpr(rate),
        }
    }
}

impl FromStr for FilterEntry {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let number = |value: &str| {
            value
                .parse::<f32>()
                .map_err(|_| format!("`{text}` is not none, bits:N or fpr:P: `{value}` is not a number"))
        };
        if text == "none" {
            Ok(FilterEntry::None)
        } else if let Some(bits) = text.strip_prefix("bits:") {
            Ok(FilterEntry::Bits(number(bits)?))
        } else if let Some(rate) = text.strip_prefix("fpr:") {
            Ok(FilterEntry::Fpr(number(rate)?))
        } else {
            Err(format!("`{text}` is not none, bits:N or fpr:P"))
        }
    }
}

impl Display for FilterEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FilterEntry::None => f.write_str("none"),
            FilterEntry::Bits(bits) => write!(f, "bits:{bits}"),
            FilterEntry::Fpr(rate) => write!(f, "fpr:{rate}"),
        }
    }
}

/// The state store's settings; `None` is "not given": fjall's default, except for the two
/// partitioning settings, whose defaults [`StateStoreOptions::keyspace_options`] sets.
/// They are not clap defaults: [`StateStoreOptions::check_stored`] compares what was given,
/// so a clap default would refuse every store with another layout.
#[derive(Clone, Debug, Default, PartialEq, Args)]
pub struct StateStoreOptions {
    /// State store block cache size in bytes (fjall default 33554432 = 32 MiB). Memory use
    /// grows to this size. Raise it when the state does not fit in the cache and reads are
    /// slow. Applies on every start.
    #[arg(long = "state-cache-size", env = "KORAL_STATE_CACHE_SIZE", value_name = "BYTES")]
    pub cache_size: Option<u64>,

    /// State store background threads, which flush memtables and compact (fjall default:
    /// the number of cores, at most 4). Raise it when compaction falls behind a heavy
    /// write rate. Applies on every start.
    #[arg(long = "state-worker-threads", env = "KORAL_STATE_WORKER_THREADS", value_name = "N")]
    pub worker_threads: Option<usize>,

    /// How many state table files stay open at once, at least 10 (fjall default 150 on
    /// macOS, 900 on Linux). Raise it when the state spans more files than that and
    /// reads reopen them; the process's open-file limit must allow it. Applies on every
    /// start.
    #[arg(
        long = "state-max-cached-files",
        env = "KORAL_STATE_MAX_CACHED_FILES",
        value_name = "N"
    )]
    pub max_cached_files: Option<usize>,

    /// The most journal data the state store keeps, in bytes, at least 67108864 (fjall
    /// default 536870912 = 512 MiB). Disk use grows to this size; past it fjall flushes
    /// the memtables the oldest journal holds. Lower it to bound disk use and restart
    /// replay time, raise it to flush less often. Applies on every start.
    #[arg(
        long = "state-max-journal-size",
        env = "KORAL_STATE_MAX_JOURNAL_SIZE",
        value_name = "BYTES"
    )]
    pub max_journal_size: Option<u64>,

    /// About how many bytes a keyspace takes between memtable rotations, in bytes, at
    /// least 1 (default 16777216 = 16 MiB). Each keyspace's active memtable is rotated
    /// once the writes since its last rotation reach this bound, so it holds a bounded
    /// amount of unflushed data; sealed memtables flush asynchronously. Lower it for
    /// smaller memtables at more flushes, raise it for fewer flushes at more memory.
    /// Applies on every start.
    #[arg(
        long = "state-max-memtable-size",
        env = "KORAL_STATE_MAX_MEMTABLE_SIZE",
        value_name = "BYTES"
    )]
    pub max_memtable_size: Option<u64>,

    /// Compression of large values in the journal: none or lz4 (fjall default lz4). Applies
    /// on every start; each journal entry records its own compression, so journals written
    /// under another setting still replay.
    #[arg(
        long = "state-journal-compression",
        env = "KORAL_STATE_JOURNAL_COMPRESSION",
        value_enum
    )]
    pub journal_compression: Option<Compression>,

    /// Data block size in bytes per level, from L0 (fjall default 4096), 1024 to
    /// 1048576, a comma-separated list whose last value repeats for deeper levels. Larger
    /// blocks compress better and use less index memory but read more bytes per lookup;
    /// smaller blocks the reverse. Fixed when a keyspace is created.
    #[arg(
        long = "state-data-block-size",
        env = "KORAL_STATE_DATA_BLOCK_SIZE",
        value_name = "BYTES,..",
        value_delimiter = ','
    )]
    pub data_block_size: Option<Vec<u32>>,

    /// Bloom filter per level: none, bits:N (bits per key) or fpr:P (false-positive rate),
    /// a comma-separated list whose last value repeats (fjall default
    /// fpr:0.0001,bits:10). More bits per key means fewer wasted reads and more filter
    /// memory and disk. Fixed when a keyspace is created.
    #[arg(
        long = "state-filter-policy",
        env = "KORAL_STATE_FILTER_POLICY",
        value_name = "FILTER,..",
        value_delimiter = ','
    )]
    pub filter_policy: Option<Vec<FilterEntry>>,

    /// Keep filter blocks pinned in memory, per level: true,false,.. (fjall default
    /// true,false). Pinned blocks cost memory outside the cache and are never evicted or
    /// reloaded. Acts only on a level whose filters are not partitioned, so with the default
    /// --state-filter-partitioning it does nothing: turn partitioning off for the levels to
    /// pin. A warning is logged at start-up when it asks to pin a partitioned level. Fixed
    /// when a keyspace is created.
    #[arg(
        long = "state-filter-pinning",
        env = "KORAL_STATE_FILTER_PINNING",
        value_name = "BOOL,..",
        value_delimiter = ','
    )]
    pub filter_pinning: Option<Vec<bool>>,

    /// Keep index blocks pinned in memory, per level (fjall default true,true,false). Acts
    /// only on a level whose indexes are not partitioned, so with the default
    /// --state-index-partitioning it does nothing: turn partitioning off for the levels to
    /// pin. A warning is logged at start-up when it asks to pin a partitioned level. See
    /// --state-filter-pinning. Fixed when a keyspace is created.
    #[arg(
        long = "state-index-pinning",
        env = "KORAL_STATE_INDEX_PINNING",
        value_name = "BOOL,..",
        value_delimiter = ','
    )]
    pub index_pinning: Option<Vec<bool>>,

    /// Split filters into partitions loaded one at a time, per level (default true: every
    /// level). A partitioned filter loads one small block per lookup instead of the whole
    /// filter. With indexes partitioned too, a state of about 8.5 GB took 43% less CPU per
    /// event and ran about 60% more events per second than fjall's layout; a state of about
    /// 1 GB took about 3% more CPU. The default applies to newly created stores and
    /// keyspaces; existing ones keep their layout. fjall's layout, which older stores
    /// have, is false,false,false,true. Fixed when a keyspace is created.
    #[arg(
        long = "state-filter-partitioning",
        env = "KORAL_STATE_FILTER_PARTITIONING",
        value_name = "BOOL,..",
        value_delimiter = ','
    )]
    pub filter_partitioning: Option<Vec<bool>>,

    /// Split indexes into partitions loaded one at a time, per level (default true: every
    /// level). The default applies to newly created stores and keyspaces; existing ones keep
    /// their layout. fjall's layout, which older stores have, is false,false,false,true. See
    /// --state-filter-partitioning for what the default gains and costs. Fixed when a
    /// keyspace is created.
    #[arg(
        long = "state-index-partitioning",
        env = "KORAL_STATE_INDEX_PARTITIONING",
        value_name = "BOOL,..",
        value_delimiter = ','
    )]
    pub index_partitioning: Option<Vec<bool>>,

    /// Data block compression per level: none or lz4 (fjall default none,none,lz4). lz4
    /// shrinks the disk use of the deeper levels for some CPU. Fixed when a keyspace is
    /// created.
    #[arg(
        long = "state-data-block-compression",
        env = "KORAL_STATE_DATA_BLOCK_COMPRESSION",
        value_name = "COMP,..",
        value_delimiter = ',',
        value_enum
    )]
    pub data_block_compression: Option<Vec<Compression>>,

    /// Index block compression per level: none or lz4 (fjall default none). Fixed when a
    /// keyspace is created.
    #[arg(
        long = "state-index-block-compression",
        env = "KORAL_STATE_INDEX_BLOCK_COMPRESSION",
        value_name = "COMP,..",
        value_delimiter = ',',
        value_enum
    )]
    pub index_block_compression: Option<Vec<Compression>>,

    /// Build no filter for the last level, which cuts filter size by about 90%, when
    /// lookups nearly always find their key: true or false (fjall default false). A
    /// lookup of a missing key then reads the last level. Fixed when a keyspace is
    /// created.
    #[arg(
        long = "state-expect-point-read-hits",
        env = "KORAL_STATE_EXPECT_POINT_READ_HITS",
        value_name = "BOOL"
    )]
    pub expect_point_read_hits: Option<bool>,

    /// Hash index ratio inside data blocks per level, 0 or more (fjall default 0 = none).
    /// A hash index speeds point lookups inside a block and costs about that many bytes
    /// per entry. Fixed when a keyspace is created.
    #[arg(
        long = "state-data-block-hash-ratio",
        env = "KORAL_STATE_DATA_BLOCK_HASH_RATIO",
        value_name = "RATIO,..",
        value_delimiter = ','
    )]
    pub data_block_hash_ratio: Option<Vec<f32>>,

    /// Restart interval inside data blocks per level, at least 1 (fjall default 10,16). A
    /// higher interval saves space and slows lookups inside a block. Fixed when a
    /// keyspace is created.
    #[arg(
        long = "state-data-block-restart-interval",
        env = "KORAL_STATE_DATA_BLOCK_RESTART_INTERVAL",
        value_name = "N,..",
        value_delimiter = ','
    )]
    pub data_block_restart_interval: Option<Vec<u8>>,

    /// Leveled compaction: how many level-0 tables trigger a compaction, 1 to 20 (fjall
    /// default 4). Koral always compacts leveled. Fixed when a keyspace is created.
    #[arg(
        long = "state-leveled-l0-threshold",
        env = "KORAL_STATE_LEVELED_L0_THRESHOLD",
        value_name = "N"
    )]
    pub leveled_l0_threshold: Option<u8>,

    /// Leveled compaction: the target table size on disk in bytes, at least 16 MiB (fjall default 67108864
    /// = 64 MiB). Level sizes scale from it. Fixed when a keyspace is created.
    #[arg(
        long = "state-leveled-target-size",
        env = "KORAL_STATE_LEVELED_TARGET_SIZE",
        value_name = "BYTES"
    )]
    pub leveled_target_size: Option<u64>,

    /// Leveled compaction: the growth ratio between levels, 2 to 25, a
    /// comma-separated list whose last value repeats (fjall default 10). A lower ratio
    /// keeps more levels and compacts more. Fixed when a keyspace is created.
    #[arg(
        long = "state-leveled-level-ratio",
        env = "KORAL_STATE_LEVELED_LEVEL_RATIO",
        value_name = "RATIO,..",
        value_delimiter = ','
    )]
    pub leveled_level_ratio: Option<Vec<f32>>,
}

/// The value of a per-level list at `level`: the list repeats its last value.
fn at<T: Copy>(list: &[T], level: usize) -> T {
    list.get(level).copied().unwrap_or_else(|| list[list.len() - 1])
}

fn same<T: Copy + PartialEq>(a: &[T], b: &[T]) -> bool {
    (0..LEVELS).all(|level| at(a, level) == at(b, level))
}

fn show<T: Display>(list: &[T]) -> String {
    list.iter().map(ToString::to_string).collect::<Vec<_>>().join(",")
}

fn setting<T: Display>(value: &Option<T>) -> String {
    value
        .as_ref()
        .map_or_else(|| "default".to_string(), ToString::to_string)
}

fn setting_list<T: Display>(value: &Option<Vec<T>>) -> String {
    value.as_deref().map_or_else(|| "default".to_string(), show)
}

fn require_list<T>(flag: &str, list: &Option<Vec<T>>) -> Result<()> {
    if let Some(list) = list {
        ensure!(!list.is_empty(), "--{flag} needs at least one value");
        ensure!(list.len() <= 255, "--{flag} takes at most 255 values");
    }
    Ok(())
}

impl StateStoreOptions {
    /// Refuse a value fjall would panic on or that makes no sense, before anything is
    /// opened.
    pub fn validate(&self) -> Result<()> {
        if let Some(size) = self.cache_size {
            ensure!(size > 0, "--state-cache-size must be at least 1 byte");
        }
        if let Some(threads) = self.worker_threads {
            ensure!(
                threads >= 1,
                "--state-worker-threads must be at least 1: 0 threads never flush or compact"
            );
        }
        if let Some(files) = self.max_cached_files {
            ensure!(files >= 10, "--state-max-cached-files must be at least 10");
        }
        if let Some(bytes) = self.max_journal_size {
            ensure!(
                bytes >= 64 * MIB,
                "--state-max-journal-size must be at least 67108864 (64 MiB)"
            );
        }
        if let Some(bytes) = self.max_memtable_size {
            ensure!(bytes >= 1, "--state-max-memtable-size must be at least 1 byte, not 0");
        }
        require_list("state-data-block-size", &self.data_block_size)?;
        require_list("state-filter-policy", &self.filter_policy)?;
        require_list("state-filter-pinning", &self.filter_pinning)?;
        require_list("state-index-pinning", &self.index_pinning)?;
        require_list("state-filter-partitioning", &self.filter_partitioning)?;
        require_list("state-index-partitioning", &self.index_partitioning)?;
        require_list("state-data-block-compression", &self.data_block_compression)?;
        require_list("state-index-block-compression", &self.index_block_compression)?;
        require_list("state-data-block-hash-ratio", &self.data_block_hash_ratio)?;
        require_list("state-data-block-restart-interval", &self.data_block_restart_interval)?;
        require_list("state-leveled-level-ratio", &self.leveled_level_ratio)?;
        for size in self.data_block_size.iter().flatten() {
            ensure!(
                (KIB..=1024 * KIB).contains(size),
                "--state-data-block-size {size} is outside 1024 to 1048576 bytes"
            );
        }
        for entry in self.filter_policy.iter().flatten() {
            match *entry {
                FilterEntry::None => {}
                // lsm-tree sizes a filter with `bits as usize`: below 1 that is an empty
                // filter, which panics every flush, and a fraction is dropped.
                FilterEntry::Bits(bits) => ensure!(
                    (1.0..=MAX_BITS_PER_KEY).contains(&bits) && bits.fract() == 0.0,
                    "--state-filter-policy bits:{bits} must be a whole number from 1 to {MAX_BITS_PER_KEY}"
                ),
                // lsm-tree raises a lower rate to this one.
                FilterEntry::Fpr(rate) => ensure!(
                    (MIN_FALSE_POSITIVE_RATE..1.0).contains(&rate),
                    "--state-filter-policy fpr:{rate} must be at least {MIN_FALSE_POSITIVE_RATE} and less than 1"
                ),
            }
        }
        for ratio in self.data_block_hash_ratio.iter().flatten() {
            // lsm-tree panics on a negative sign, `-0` included, and allocates `ratio`
            // buckets per item.
            ensure!(
                ratio.is_sign_positive() && *ratio <= MAX_HASH_RATIO,
                "--state-data-block-hash-ratio {ratio} must be from 0 to {MAX_HASH_RATIO}"
            );
        }
        for interval in self.data_block_restart_interval.iter().flatten() {
            ensure!(*interval >= 1, "--state-data-block-restart-interval must be at least 1");
        }
        if let Some(threshold) = self.leveled_l0_threshold {
            ensure!(
                (1..=MAX_L0_THRESHOLD).contains(&threshold),
                "--state-leveled-l0-threshold {threshold} must be from 1 to {MAX_L0_THRESHOLD}: \
                 fjall throttles and then halts writes while level 0 waits for a higher one"
            );
        }
        if let Some(size) = self.leveled_target_size {
            ensure!(
                (MIN_TARGET_SIZE..=MAX_TARGET_SIZE).contains(&size),
                "--state-leveled-target-size {size} must be from {MIN_TARGET_SIZE} (16 MiB) to {MAX_TARGET_SIZE} (1 TiB) bytes"
            );
        }
        for ratio in self.leveled_level_ratio.iter().flatten() {
            ensure!(
                (MIN_LEVEL_RATIO..=MAX_LEVEL_RATIO).contains(ratio),
                "--state-leveled-level-ratio {ratio} must be from {MIN_LEVEL_RATIO} to {MAX_LEVEL_RATIO}"
            );
        }
        Ok(())
    }

    /// The bytes a keyspace may take between memtable rotations: the setting, or the
    /// default 16 MiB.
    pub fn max_memtable_size(&self) -> u64 {
        self.max_memtable_size.unwrap_or(DEFAULT_MAX_MEMTABLE_SIZE)
    }

    /// The database builder for `path`, with only the database-wide settings that were
    /// given applied.
    pub fn database_builder(&self, path: &Path) -> DatabaseBuilder<fjall::Database> {
        let mut builder = fjall::Database::builder(path);
        if let Some(bytes) = self.cache_size {
            builder = builder.cache_size(bytes);
        }
        if let Some(threads) = self.worker_threads {
            builder = builder.worker_threads(threads);
        }
        if let Some(files) = self.max_cached_files {
            builder = builder.max_cached_files(Some(files));
        }
        if let Some(bytes) = self.max_journal_size {
            builder = builder.max_journaling_size(bytes);
        }
        if let Some(compression) = self.journal_compression {
            builder = builder.journal_compression(compression.fjall());
        }
        builder
    }

    fn leveled_given(&self) -> bool {
        self.leveled_l0_threshold.is_some() || self.leveled_target_size.is_some() || self.leveled_level_ratio.is_some()
    }

    /// The options a new keyspace is created with: fjall's defaults, with filters and
    /// indexes partitioned at every level, and the per-keyspace settings that were given
    /// applied.
    pub fn keyspace_options(&self) -> KeyspaceCreateOptions {
        let partitioning =
            |given: &Option<Vec<bool>>| PartitioningPolicy::new(given.as_deref().unwrap_or(DEFAULT_PARTITIONING));
        let mut options = KeyspaceCreateOptions::default()
            .filter_block_partitioning_policy(partitioning(&self.filter_partitioning))
            .index_block_partitioning_policy(partitioning(&self.index_partitioning));
        if let Some(sizes) = &self.data_block_size {
            options = options.data_block_size_policy(BlockSizePolicy::new(sizes.clone()));
        }
        if let Some(entries) = &self.filter_policy {
            let entries: Vec<_> = entries.iter().map(|entry| entry.fjall()).collect();
            options = options.filter_policy(FilterPolicy::new(entries));
        }
        if let Some(pins) = &self.filter_pinning {
            options = options.filter_block_pinning_policy(PinningPolicy::new(pins.clone()));
        }
        if let Some(pins) = &self.index_pinning {
            options = options.index_block_pinning_policy(PinningPolicy::new(pins.clone()));
        }
        if let Some(kinds) = &self.data_block_compression {
            let kinds: Vec<_> = kinds.iter().map(|kind| kind.fjall()).collect();
            options = options.data_block_compression_policy(CompressionPolicy::new(kinds));
        }
        if let Some(kinds) = &self.index_block_compression {
            let kinds: Vec<_> = kinds.iter().map(|kind| kind.fjall()).collect();
            options = options.index_block_compression_policy(CompressionPolicy::new(kinds));
        }
        if let Some(hits) = self.expect_point_read_hits {
            options = options.expect_point_read_hits(hits);
        }
        if let Some(ratios) = &self.data_block_hash_ratio {
            options = options.data_block_hash_ratio_policy(HashRatioPolicy::new(ratios.clone()));
        }
        if let Some(intervals) = &self.data_block_restart_interval {
            options = options.data_block_restart_interval_policy(RestartIntervalPolicy::new(intervals.clone()));
        }
        if self.leveled_given() {
            let mut leveled = Leveled::default();
            if let Some(threshold) = self.leveled_l0_threshold {
                leveled = leveled.with_l0_threshold(threshold);
            }
            if let Some(size) = self.leveled_target_size {
                leveled = leveled.with_table_target_size(size);
            }
            if let Some(ratios) = &self.leveled_level_ratio {
                leveled = leveled.with_level_ratio_policy(ratios.clone());
            }
            options = options.compaction_strategy(Arc::new(leveled));
        }
        options
    }

    /// One warning for each pinning setting that asks to pin a level which a new keyspace
    /// partitions: lsm-tree pins only the blocks of an unpartitioned filter or index, so
    /// the request does nothing there.
    pub fn pinning_warnings(&self) -> Vec<String> {
        [
            (
                "--state-filter-pinning",
                &self.filter_pinning,
                "--state-filter-partitioning",
                &self.filter_partitioning,
                "filters",
            ),
            (
                "--state-index-pinning",
                &self.index_pinning,
                "--state-index-partitioning",
                &self.index_partitioning,
                "indexes",
            ),
        ]
        .into_iter()
        .filter_map(|(pinning_flag, pinning, partitioning_flag, partitioning, blocks)| {
            let pinning = pinning.as_deref()?;
            let partitioning = partitioning.as_deref().unwrap_or(DEFAULT_PARTITIONING);
            let levels: Vec<usize> = (0..LEVELS)
                .filter(|&level| at(pinning, level) && at(partitioning, level))
                .collect();
            (!levels.is_empty()).then(|| {
                format!(
                    "{pinning_flag} has no effect at levels {} of newly created keyspaces, whose {blocks} are \
                     partitioned there; to pin them, turn {partitioning_flag} off for those levels",
                    show(&levels)
                )
            })
        })
        .collect()
    }

    /// Refuse a per-keyspace setting that was given and differs from the one `stored`
    /// holds for the existing keyspace `keyspace`. A setting that was not given is never
    /// compared.
    pub fn check_stored(&self, keyspace: &str, stored: &KeyspaceCreateOptions) -> Result<()> {
        fn check<T: Copy + PartialEq + Display>(
            keyspace: &str,
            flag: &str,
            given: Option<&[T]>,
            stored: &[T],
        ) -> Result<()> {
            if let Some(given) = given
                && !same(given, stored)
            {
                bail!(
                    "keyspace {keyspace} was created with {flag} {}, but {flag} is {}; \
                     this setting is fixed when a keyspace is created, so use a new --state-dir \
                     or remove the flag",
                    show(stored),
                    show(given)
                );
            }
            Ok(())
        }
        check(
            keyspace,
            "--state-data-block-size",
            self.data_block_size.as_deref(),
            &stored.data_block_size_policy,
        )?;
        if let Some(given) = &self.filter_policy {
            let stored_entries: Vec<_> = stored.filter_policy.iter().map(|e| FilterEntry::of(*e)).collect();
            check(
                keyspace,
                "--state-filter-policy",
                Some(given.as_slice()),
                &stored_entries,
            )?;
        }
        check(
            keyspace,
            "--state-filter-pinning",
            self.filter_pinning.as_deref(),
            &stored.filter_block_pinning_policy,
        )?;
        check(
            keyspace,
            "--state-index-pinning",
            self.index_pinning.as_deref(),
            &stored.index_block_pinning_policy,
        )?;
        check(
            keyspace,
            "--state-filter-partitioning",
            self.filter_partitioning.as_deref(),
            &stored.filter_block_partitioning_policy,
        )?;
        check(
            keyspace,
            "--state-index-partitioning",
            self.index_partitioning.as_deref(),
            &stored.index_block_partitioning_policy,
        )?;
        if let Some(given) = &self.data_block_compression {
            let stored_kinds: Vec<_> = stored
                .data_block_compression_policy
                .iter()
                .map(|k| Compression::of(*k))
                .collect();
            check(
                keyspace,
                "--state-data-block-compression",
                Some(given.as_slice()),
                &stored_kinds,
            )?;
        }
        if let Some(given) = &self.index_block_compression {
            let stored_kinds: Vec<_> = stored
                .index_block_compression_policy
                .iter()
                .map(|k| Compression::of(*k))
                .collect();
            check(
                keyspace,
                "--state-index-block-compression",
                Some(given.as_slice()),
                &stored_kinds,
            )?;
        }
        check(
            keyspace,
            "--state-expect-point-read-hits",
            self.expect_point_read_hits.as_ref().map(std::slice::from_ref),
            std::slice::from_ref(&stored.expect_point_read_hits),
        )?;
        check(
            keyspace,
            "--state-data-block-hash-ratio",
            self.data_block_hash_ratio.as_deref(),
            &stored.data_block_hash_ratio_policy,
        )?;
        check(
            keyspace,
            "--state-data-block-restart-interval",
            self.data_block_restart_interval.as_deref(),
            &stored.data_block_restart_interval_policy,
        )?;
        if self.leveled_given() {
            let leveled = StoredLeveled::of(stored)?;
            check(
                keyspace,
                "--state-leveled-l0-threshold",
                self.leveled_l0_threshold.as_ref().map(std::slice::from_ref),
                std::slice::from_ref(&leveled.l0_threshold),
            )?;
            check(
                keyspace,
                "--state-leveled-target-size",
                self.leveled_target_size.as_ref().map(std::slice::from_ref),
                std::slice::from_ref(&leveled.target_size),
            )?;
            check(
                keyspace,
                "--state-leveled-level-ratio",
                self.leveled_level_ratio.as_deref(),
                &leveled.level_ratio,
            )?;
        }
        Ok(())
    }
}

/// The parameters of a stored leveled compaction strategy, decoded from the pairs fjall
/// stores (`options.rs` `from_kvs`, `leveled/mod.rs` `get_config`).
struct StoredLeveled {
    l0_threshold: u8,
    target_size: u64,
    level_ratio: Vec<f32>,
}

impl StoredLeveled {
    fn of(stored: &KeyspaceCreateOptions) -> Result<Self> {
        ensure!(
            stored.compaction_strategy.get_name() == "LeveledCompaction",
            "the keyspace does not use leveled compaction, which Koral always uses"
        );
        let mut l0_threshold = None;
        let mut target_size = None;
        let mut level_ratio = None;
        for (key, value) in stored.compaction_strategy.get_config() {
            match &*key {
                b"leveled_l0_threshold" => l0_threshold = value.first().copied(),
                b"leveled_target_size" => target_size = value.as_ref().try_into().ok().map(u64::from_le_bytes),
                b"leveled_level_ratio_policy" => {
                    level_ratio = Some(
                        value[1..]
                            .as_chunks::<4>()
                            .0
                            .iter()
                            .map(|bytes| f32::from_le_bytes(*bytes))
                            .collect::<Vec<_>>(),
                    );
                }
                _ => {}
            }
        }
        match (l0_threshold, target_size, level_ratio) {
            (Some(l0_threshold), Some(target_size), Some(level_ratio)) if !level_ratio.is_empty() => {
                Ok(StoredLeveled {
                    l0_threshold,
                    target_size,
                    level_ratio,
                })
            }
            _ => bail!("the stored leveled compaction settings cannot be read"),
        }
    }
}

impl Display for StateStoreOptions {
    /// One line for the startup log: every setting, `default` where it was not given.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cache-size={} worker-threads={} max-cached-files={} max-journal-size={} max-memtable-size={} journal-compression={} \
             data-block-size={} filter-policy={} filter-pinning={} index-pinning={} filter-partitioning={} \
             index-partitioning={} data-block-compression={} index-block-compression={} \
             expect-point-read-hits={} data-block-hash-ratio={} data-block-restart-interval={} \
             leveled-l0-threshold={} leveled-target-size={} leveled-level-ratio={}",
            setting(&self.cache_size),
            setting(&self.worker_threads),
            setting(&self.max_cached_files),
            setting(&self.max_journal_size),
            setting(&self.max_memtable_size),
            setting(&self.journal_compression),
            setting_list(&self.data_block_size),
            setting_list(&self.filter_policy),
            setting_list(&self.filter_pinning),
            setting_list(&self.index_pinning),
            setting_list(&self.filter_partitioning),
            setting_list(&self.index_partitioning),
            setting_list(&self.data_block_compression),
            setting_list(&self.index_block_compression),
            setting(&self.expect_point_read_hits),
            setting_list(&self.data_block_hash_ratio),
            setting_list(&self.data_block_restart_interval),
            setting(&self.leveled_l0_threshold),
            setting(&self.leveled_target_size),
            setting_list(&self.leveled_level_ratio),
        )
    }
}
