//! A checkpoint is all or nothing across tables, and durable once it returns, when the
//! process is killed at any moment. SIGKILL leaves what the process had handed to the OS;
//! it does not cover power loss, where data the OS had not yet written is lost too.
#![cfg(unix)]

use koral::state::{Offsets, StateStore};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Set on the child: the state directory it checkpoints into, forever.
const CHILD: &str = "KORAL_CHECKPOINT_KILL_CHILD";
/// The test the child runs, as this binary addresses it.
const TEST: &str = "checkpoint_kill::a_checkpoint_is_all_or_nothing_under_a_process_kill";
/// The tables the child writes, named as the engine's own state tables are.
const TABLES: [&str; 3] = ["t", "group/0.0/1", "group/0.0/1/due"];
/// Rows each table holds after a checkpoint, besides the row under `n`.
const ROWS: u64 = 8;
/// Kills. Every even round completes at least one checkpoint.
const ROUNDS: usize = 60;
/// How long the child's next line may take before the test fails.
const WAIT: Duration = Duration::from_secs(60);

/// A byte key that moves from checkpoints into checkpoints, and spreads over the key
/// order: which rows a checkpoint deletes is what the keys make different each time.
fn row_key(n: u64, i: u64) -> Vec<u8> {
    format!("r{:04}", (n * 37 + i * 101) % 1000).into_bytes()
}

/// Run in the child process: checkpoint 1, 2, 3, ... into every table until killed.
fn checkpoint_forever(dir: &Path) -> ! {
    // libtest writes its "test <name> ... " without a newline before the test's output;
    // starting with a newline keeps "opening" a line of its own for the reader.
    println!("\nopening");
    let mut store = StateStore::open(dir).expect("open the store");
    // Resume from the last checkpoint the kill left, as a restarted job would.
    let mut n = store
        .offsets()
        .expect("read the offsets")
        .get("events")
        .and_then(|partitions| partitions.get(&0))
        .copied()
        .unwrap_or(0) as u64;
    loop {
        n += 1;
        for table in TABLES {
            if n > 1 {
                for i in 0..ROWS {
                    store.put(table, row_key(n - 1, i), None);
                }
            }
            for i in 0..ROWS {
                store.put(table, row_key(n, i), Some(format!("{n}/{i}").into_bytes()));
            }
            store.put(table, b"n".to_vec(), Some(n.to_be_bytes().to_vec()));
        }
        let offsets = Offsets::from([("events".to_string(), BTreeMap::from([(0, n as i64)]))]);
        store
            .checkpoint(&offsets, &[("window/0.0/0".to_string(), n.to_be_bytes().to_vec())])
            .expect("checkpoint");
        println!("checkpoint {n}");
    }
}

/// A line of the child's stdout that the test understands.
enum Line {
    Opening,
    Checkpoint(u64),
}

fn parse_line(line: &str) -> Option<Line> {
    if line == "opening" {
        return Some(Line::Opening);
    }
    Some(Line::Checkpoint(line.strip_prefix("checkpoint ")?.parse().ok()?))
}

/// A deterministic random source: xorshift64, seeded from the clock and printed once, so
/// a failure can be replayed from its seed, and no dependency is added for two delays.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    /// A value in `0..bound`.
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

/// Which line the parent waits for before it picks the moment to kill.
#[derive(Clone, Copy)]
enum Wanted {
    Opening,
    Checkpoint,
}

/// Wait, for at most [`WAIT`], for the child's next `wanted` line, keeping the largest
/// checkpoint it has reported so far. A wait that times out or ends with the output fails
/// the test with the round, the awaited line and the child's exit status.
fn wait_for(rx: &mpsc::Receiver<Line>, child: &mut Child, round: usize, wanted: Wanted, reported: &mut u64) {
    let awaited = match wanted {
        Wanted::Opening => "opening",
        Wanted::Checkpoint => "checkpoint",
    };
    loop {
        match rx.recv_timeout(WAIT) {
            Ok(Line::Checkpoint(n)) => {
                *reported = (*reported).max(n);
                if matches!(wanted, Wanted::Checkpoint) {
                    return;
                }
            }
            Ok(Line::Opening) if matches!(wanted, Wanted::Opening) => return,
            Ok(Line::Opening) => {}
            Err(e) => {
                let _ = child.kill();
                let status = child.wait();
                panic!(
                    "round {round}: the child's output ended before its {awaited} line \
                     ({e:?}); its exit status was {status:?}"
                );
            }
        }
    }
}

/// The rows a checkpoint `n` must leave in every table, in key order.
fn expected_rows(n: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
    if n == 0 {
        return Vec::new();
    }
    let mut rows = vec![(b"n".to_vec(), n.to_be_bytes().to_vec())];
    for i in 0..ROWS {
        rows.push((row_key(n, i), format!("{n}/{i}").into_bytes()));
    }
    rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    rows
}

/// Open the store after a kill, which must succeed, and return the checkpoint `n` every
/// part of it agrees on: the offsets, the meta value and every table's rows. A torn
/// checkpoint fails here, including one where a key table disagrees with its rows.
/// `context` names the round, the kill timing and the last reported checkpoint, so every
/// failure says which kill it followed.
fn agreed(dir: &Path, context: &str) -> u64 {
    let store =
        StateStore::open(dir).unwrap_or_else(|e| panic!("{context}; the store does not reopen after the kill: {e:#}"));
    let offsets = store
        .offsets()
        .unwrap_or_else(|e| panic!("{context}; read the offsets: {e:#}"));
    let n = offsets
        .get("events")
        .and_then(|partitions| partitions.get(&0))
        .copied()
        .unwrap_or(0);
    assert!(n >= 0, "{context}; the offsets hold a negative checkpoint {n}");
    let n = n as u64;
    let meta = store
        .meta("window/0.0/0")
        .unwrap_or_else(|e| panic!("{context}; read the meta: {e:#}"))
        .map(|value| {
            let bytes: [u8; 8] = value
                .as_slice()
                .try_into()
                .unwrap_or_else(|_| panic!("{context}; the meta value is {} bytes, not a checkpoint", value.len()));
            u64::from_be_bytes(bytes)
        });
    let expected_meta = if n == 0 { None } else { Some(n) };
    assert_eq!(
        meta, expected_meta,
        "{context}; the offsets hold checkpoint {n} but the meta holds {meta:?}"
    );
    for table in TABLES {
        let rows = store
            .scan(table)
            .unwrap_or_else(|e| panic!("{context}; scan table {table} after the kill: {e:#}"));
        assert_eq!(
            rows,
            expected_rows(n),
            "{context}; table {table} does not hold checkpoint {n}'s rows in key order"
        );
    }
    drop(store);
    n
}

#[test]
fn a_checkpoint_is_all_or_nothing_under_a_process_kill() {
    if let Some(dir) = std::env::var_os(CHILD) {
        checkpoint_forever(Path::new(&dir));
    }

    let dir = tempfile::tempdir().expect("a temporary state directory");
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970")
        .as_nanos() as u64
        | 1;
    // Printed so a failure's kill timings can be replayed from the same seed.
    eprintln!("checkpoint kill test: seed {seed}");
    let mut random = XorShift(seed);
    let mut last = 0;
    for round in 0..ROUNDS {
        let even = round % 2 == 0;
        let mut child = Command::new(std::env::current_exe().expect("the test binary's path"))
            .args([TEST, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD, dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn the child");
        // The child's output is drained for the whole round on its own thread, so a full
        // pipe never stops it and the line that kills it is never missed.
        let stdout = child.stdout.take().expect("the child's stdout is piped");
        let (tx, rx) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { return };
                if let Some(line) = parse_line(&line)
                    && tx.send(line).is_err()
                {
                    return;
                }
            }
        });

        // Even rounds kill just after a checkpoint returned, so the store is fully
        // created; odd rounds kill inside open or recovery, timed from "opening".
        let mut reported = last;
        let wanted = if even { Wanted::Checkpoint } else { Wanted::Opening };
        wait_for(&rx, &mut child, round, wanted, &mut reported);
        let delay = if even { random.below(21) } else { random.below(151) };
        std::thread::sleep(Duration::from_millis(delay));

        // SIGKILL: the child gets no chance to finish, flush or clean up.
        let _ = child.kill();
        let status = child.wait().expect("wait for the child");
        assert_eq!(
            status.signal(),
            Some(9),
            "round {round}: the child was not killed by SIGKILL ({status:?})"
        );
        reader.join().expect("the reader thread");
        for line in rx.try_iter() {
            if let Line::Checkpoint(n) = line {
                reported = reported.max(n);
            }
        }

        let mode = if even { "first checkpoint" } else { "opening" };
        let context = format!("round {round} (killed {delay} ms after the {mode}); reported {reported}");
        let n = agreed(dir.path(), &context);
        assert!(
            n == reported || n == reported + 1,
            "{context}; the store holds checkpoint {n}"
        );
        assert!(
            n >= last,
            "{context}; the store went back from checkpoint {last} to {n}"
        );
        eprintln!("{context}; store holds {n}");
        last = n;
    }
    assert!(
        last >= (ROUNDS / 2) as u64,
        "after {ROUNDS} rounds the last checkpoint is only {last}, not at least {}",
        ROUNDS / 2
    );
}
