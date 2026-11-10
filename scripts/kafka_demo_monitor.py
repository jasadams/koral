#!/usr/bin/env python3
"""Measurement half of scripts/kafka-demo: generator, probes, sampling and the summary table.

Subcommands (scripts/kafka-demo runs them; see its -h):

  payload   write the CSV rows the generator sends
  preload   produce a fixed number of records as fast as possible (bounded runs)
  measure   sample the engine process while a generator feeds it, and summarise
  table     print the summary of several runs as one table

Everything that talks to Kafka runs Apache Kafka's own command-line tools inside the broker
container (`podman exec`); this file only starts them, reads their output and samples /proc and
`podman stats`. Standard library only.
"""
import argparse
import csv
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time

KAFKA_BIN = '/opt/kafka/bin'
PAYLOAD_IN_CONTAINER = '/tmp/koral-demo-payload.csv'
CLK_TCK = os.sysconf('SC_CLK_TCK')
PROBE = re.compile(rb'(?i)probe-(\d+)')
# Counts every sink record the consumer reads and reports the count with each probe and every
# thousand records, so the host reads a few lines per second instead of the whole topic.
COUNTER_AWK = (
    "awk 'BEGIN{n=0} {n++; if ($0 ~ /[Pp][Rr][Oo][Bb][Ee]-[0-9]+/) {print n, $0; fflush()} "
    'else if (n % 1000 == 0) {print n; fflush()}} END{print "END", n; fflush()}\''
)


class Fatal(Exception):
    pass


def fail(message):
    print(f'kafka-demo: {message}', file=sys.stderr)
    sys.exit(1)


def podman_exec(container, argv, interactive=False, **kwargs):
    command = ['podman', 'exec']
    if interactive:
        command.append('-i')
    return subprocess.Popen(command + [container] + argv, **kwargs)


# ---------------------------------------------------------------- payload


def payload(args):
    rows = []
    for i in range(args.rows):
        head = f'{i + 1},a1-{i},a2-{i},'
        pad = args.record_size - len(head)
        if pad < 1:
            fail(f'--record-size {args.record_size} is too small; use at least {len(head) + 1}')
        rows.append(head + 'x' * pad)
    with open(args.out, 'w', encoding='ascii') as f:
        f.write('\n'.join(rows) + '\n')


# ---------------------------------------------------------------- generator


PERF_SUMMARY = re.compile(r'(\d+) records sent, ([\d.]+) records/sec')


def perf_command(args, throughput):
    return [
        f'{KAFKA_BIN}/kafka-producer-perf-test.sh', '--topic', args.source,
        '--num-records', str(args.records), '--throughput', str(throughput),
        '--payload-file', PAYLOAD_IN_CONTAINER,
        '--producer-props', f'bootstrap.servers={args.bootstrap}', 'acks=1',
    ]


def parse_perf(text, expected):
    found = None
    for line in text.splitlines():
        m = PERF_SUMMARY.search(line)
        if m:
            found = (int(m.group(1)), float(m.group(2)))
    if found is None or found[0] != expected:
        raise Fatal('the generator did not report sending every record:\n' + text[-1500:])
    return found


def run_perf(args, throughput, timeout, children):
    proc = podman_exec(args.container, perf_command(args, throughput),
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    children.append(proc)
    try:
        out, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        raise Fatal('the generator did not finish in time')
    if proc.returncode != 0:
        raise Fatal('the generator failed:\n' + out[-1500:])
    return parse_perf(out, args.records)


def preload(args):
    children = []
    install_cleanup(children)
    try:
        sent, rate = run_perf(args, -1, 600, children)
    except Fatal as e:
        fail(str(e))
    finally:
        reap(children)
    json.dump({'records': sent, 'rate': rate}, open(args.json, 'w'))


# ---------------------------------------------------------------- sampling


def read_proc(pid):
    """(cpu seconds, rss MB, peak rss MB, threads, io read MB, io write MB, state) or None."""
    try:
        with open(f'/proc/{pid}/stat') as f:
            stat = f.read()
        fields = stat[stat.rindex(')') + 2:].split()
        state, utime, stime = fields[0], int(fields[11]), int(fields[12])
        status = {}
        with open(f'/proc/{pid}/status') as f:
            for line in f:
                key, _, value = line.partition(':')
                status[key] = value.strip()
        io = {}
        try:
            with open(f'/proc/{pid}/io') as f:
                for line in f:
                    key, _, value = line.partition(':')
                    io[key] = int(value)
        except OSError:
            pass
        kb = lambda k: int(status.get(k, '0 kB').split()[0]) / 1024
        return ((utime + stime) / CLK_TCK, kb('VmRSS'), kb('VmHWM'), int(status.get('Threads', 0)),
                io.get('read_bytes', 0) / 1e6, io.get('write_bytes', 0) / 1e6, state)
    except (OSError, ValueError, IndexError):
        return None


UNITS = {'b': 1, 'kb': 1e3, 'mb': 1e6, 'gb': 1e9, 'kib': 1024, 'mib': 1024 ** 2, 'gib': 1024 ** 3}


def to_mb(text):
    m = re.match(r'\s*([\d.]+)\s*([A-Za-z]+)', text)
    return float(m.group(1)) * UNITS.get(m.group(2).lower(), 1) / 1e6 if m else None


class BrokerStats(threading.Thread):
    """`podman stats` of the broker container, as often as podman answers."""

    def __init__(self, container):
        super().__init__(daemon=True)
        self.container, self.cpu, self.mem, self.stop = container, None, None, threading.Event()

    def run(self):
        while not self.stop.is_set():
            try:
                out = subprocess.run(
                    ['podman', 'stats', '--no-stream', '--format', '{{.CPUPerc}}|{{.MemUsage}}',
                     self.container], capture_output=True, text=True, timeout=20).stdout.strip()
                cpu, _, mem = out.partition('|')
                self.cpu = float(cpu.rstrip('%'))
                self.mem = to_mb(mem.split('/')[0])
            except (ValueError, subprocess.SubprocessError, OSError):
                pass


class Sink(threading.Thread):
    """Reads the counter lines of the read_committed consumer of the sink topic."""

    def __init__(self, proc):
        super().__init__(daemon=True)
        self.proc, self.lock = proc, threading.Lock()
        self.series = []   # (time, committed records so far)
        self.probes = {}   # probe timestamp (us) -> (time seen, records so far)
        self.final = None  # the count the consumer printed when it ended

    def run(self):
        for raw in self.proc.stdout:
            now = time.time()
            parts = raw.split(None, 1)
            if not parts:
                continue
            with self.lock:
                if parts[0] == b'END':
                    self.final = int(parts[1])
                    self.series.append((now, self.final))
                    continue
                n = int(parts[0])
                self.series.append((now, n))
                m = PROBE.search(raw)
                if m:
                    self.probes[int(m.group(1))] = (now, n)

    def count(self):
        with self.lock:
            return self.series[-1][1] if self.series else 0

    def seen(self, stamp):
        with self.lock:
            return self.probes.get(stamp)


def start_consumer(args, bounded_idle_ms=None):
    idle = f' --timeout-ms {bounded_idle_ms}' if bounded_idle_ms else ''
    inner = (f'{KAFKA_BIN}/kafka-console-consumer.sh --bootstrap-server {args.bootstrap} '
             f'--topic {args.sink} --from-beginning --consumer-property isolation.level=read_committed'
             f'{idle} | {COUNTER_AWK}')
    proc = podman_exec(args.container, ['sh', '-c', inner], stdout=subprocess.PIPE,
                       stderr=subprocess.DEVNULL)
    sink = Sink(proc)
    sink.start()
    return proc, sink


class Probes(threading.Thread):
    """A few timestamped records a second into the source topic, through the same engine."""

    def __init__(self, args, children):
        super().__init__(daemon=True)
        self.args, self.stop, self.sent = args, threading.Event(), []
        self.proc = podman_exec(
            args.container,
            [f'{KAFKA_BIN}/kafka-console-producer.sh', '--bootstrap-server', args.bootstrap,
             '--topic', args.source, '--producer-property', 'linger.ms=0',
             '--producer-property', 'acks=1'],
            interactive=True, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL)
        children.append(self.proc)

    def send(self):
        stamp = int(time.time() * 1e6)
        self.proc.stdin.write(f'0,probe-{stamp},px,py\n'.encode())
        self.proc.stdin.flush()
        self.sent.append(stamp)
        return stamp

    def run(self):
        period = 1.0 / self.args.probe_rate
        nxt = time.monotonic()
        try:
            while not self.stop.is_set():
                self.send()
                nxt += period
                self.stop.wait(max(0.0, nxt - time.monotonic()))
        except OSError:
            pass


class Sampler(threading.Thread):
    def __init__(self, pid, interval, broker, sink, csv_path):
        super().__init__(daemon=True)
        self.pid, self.interval, self.broker, self.sink = pid, interval, broker, sink
        self.rows, self.phase, self.halt, self.died = [], 'warmup', threading.Event(), False
        self.ended = None
        self.file = open(csv_path, 'w', newline='')
        self.writer = csv.writer(self.file)
        self.writer.writerow(['time', 'phase', 'engine_cpu_s', 'engine_cpu_pct', 'engine_rss_mb',
                              'engine_peak_rss_mb', 'engine_threads', 'engine_io_read_mb',
                              'engine_io_write_mb', 'sink_records', 'broker_cpu_pct',
                              'broker_mem_mb'])

    def run(self):
        try:
            self.sample()
        finally:
            self.file.close()

    def sample(self):
        last = None
        nxt = time.monotonic()
        while not self.halt.is_set():
            now = time.time()
            p = read_proc(self.pid)
            if p is None or p[6] in ('Z', 'X'):
                self.died = True
                self.ended = time.time()
                return
            cpu_pct = 0.0 if last is None else (p[0] - last[1]) / max(now - last[0], 1e-9) * 100
            last = (now, p[0])
            row = [now, self.phase, p[0], cpu_pct, p[1], p[2], p[3], p[4], p[5],
                   self.sink.count() if self.sink else '',
                   '' if self.broker is None or self.broker.cpu is None else self.broker.cpu,
                   '' if self.broker is None or self.broker.mem is None else self.broker.mem]
            self.rows.append(row)
            self.writer.writerow(row)
            self.file.flush()
            nxt += self.interval
            self.halt.wait(max(0.0, nxt - time.monotonic()))


# ---------------------------------------------------------------- lifecycle


def reap(children):
    for proc in children:
        if proc.poll() is None:
            proc.terminate()
    for proc in children:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def install_cleanup(children):
    def handler(signum, frame):
        reap(children)
        os._exit(128 + signum)
    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)


def percentile(sorted_values, p):
    return sorted_values[round((len(sorted_values) - 1) * p)]


def window(rows, phase):
    return [r for r in rows if r[1] == phase]


def engine_stats(rows, interval_rows):
    """CPU, RSS, threads, I/O and broker figures over the given sample rows."""
    first, last = interval_rows[0], interval_rows[-1]
    span = max(last[0] - first[0], 1e-9)
    broker_cpu = [r[10] for r in interval_rows if r[10] != '']
    broker_mem = [r[11] for r in interval_rows if r[11] != '']
    return {
        'cpu_avg_pct': (last[2] - first[2]) / span * 100,
        'cpu_peak_pct': max(r[3] for r in interval_rows[1:] or interval_rows),
        'rss_avg_mb': sum(r[4] for r in interval_rows) / len(interval_rows),
        'rss_max_mb': max(r[4] for r in interval_rows),
        'rss_peak_mb': max(r[5] for r in rows),
        'threads': max(r[6] for r in interval_rows),
        'io_read_mb': last[7] - first[7],
        'io_write_mb': last[8] - first[8],
        'broker_cpu_avg_pct': sum(broker_cpu) / len(broker_cpu) if broker_cpu else None,
        'broker_mem_max_mb': max(broker_mem) if broker_mem else None,
    }


def measure(args):
    children = []
    install_cleanup(children)
    broker = BrokerStats(args.container)
    broker.start()
    try:
        summary = measure_bounded(args, children, broker) if args.mode == 'bounded' \
            else measure_continuous(args, children, broker)
    except Fatal as e:
        fail(str(e))
    finally:
        broker.stop.set()
        reap(children)
    summary.update(target=args.rate, mode=args.mode, record_size=args.record_size,
                   checkpoint_ms=args.checkpoint_ms, query=args.query, delivery=args.delivery)
    with open(args.json, 'w') as f:
        json.dump(summary, f)


def measure_continuous(args, children, broker):
    consumer, sink = start_consumer(args)
    children.append(consumer)
    probes = Probes(args, children)
    probes.start()
    sampler = Sampler(args.pid, args.sample_interval, broker, sink, args.csv)
    sampler.start()
    try:
        deadline = time.time() + 120
        while not sink.probes:
            if sampler.died:
                raise Fatal('the engine exited before the first record reached the sink')
            if time.time() > deadline:
                raise Fatal('no probe reached the sink within 120 s; is the engine running?')
            time.sleep(0.2)
        sampler.phase = 'load'
        t0 = time.time()
        perf_timeout = args.duration * 3 + 120
        sent, gen_rate = run_perf(args, args.rate, perf_timeout, children)
        t1 = time.time()
        sampler.phase = 'drain'
        if sampler.died:
            raise Fatal('the engine exited during the run')
        probes.stop.set()
        probes.join(timeout=5)
        try:
            final = probes.send()
        except OSError:
            raise Fatal('the probe producer died')
        n_probes = len(probes.sent)
        drain_limit = max(60, 2 * args.duration)
        while sink.seen(final) is None and time.time() - t1 < drain_limit:
            if sampler.died:
                raise Fatal('the engine exited during the drain')
            time.sleep(0.1)
        done = sink.seen(final)
        t2 = done[0] if done else time.time()
        expected = sent + n_probes
        out = sink.count()
    finally:
        sampler.halt.set()
        sampler.join(timeout=5)
    load = window(sampler.rows, 'load')
    if len(load) < 2:
        raise Fatal('too few samples; use a longer --duration or a smaller --sample-interval')
    latencies = sorted((seen[0] - stamp / 1e6) * 1000 for stamp, seen in sink.probes.items()
                       if t0 <= stamp / 1e6 <= t1)
    gen_seconds = sent / gen_rate if gen_rate else args.duration
    drain_s = t2 - t1
    result = engine_stats(sampler.rows, load)
    result.update(
        gen_rate=gen_rate, sent=sent, probes=n_probes, in_records=expected, out_records=out,
        out_rate=(out - n_probes) / (gen_seconds + drain_s) if done is not None else None,
        drain_s=drain_s if done is not None else None, drained=done is not None,
        lat_n=len(latencies),
        lat_p50_ms=percentile(latencies, 0.5) if latencies and done else None,
        lat_p90_ms=percentile(latencies, 0.9) if latencies and done else None,
        lat_p99_ms=percentile(latencies, 0.99) if latencies and done else None,
        lat_max_ms=latencies[-1] if latencies and done else None)
    return result


def measure_bounded(args, children, broker):
    # The engine ends the run, so sample finely: the run time is known to one sample.
    sampler = Sampler(args.pid, min(args.sample_interval, 0.25), broker, None, args.csv)
    sampler.start()
    sampler.phase = 'load'
    while sampler.is_alive():
        time.sleep(0.1)
    if not sampler.rows:
        raise Fatal('the engine exited before it could be sampled')
    ended = sampler.ended
    consumer, sink = start_consumer(args, bounded_idle_ms=8000)
    children.append(consumer)
    try:
        consumer.wait(timeout=600)
    except subprocess.TimeoutExpired:
        raise Fatal('reading the sink back did not finish in 10 minutes')
    sink.join(timeout=5)
    out = sink.final if sink.final is not None else sink.count()
    wall = max(ended - sampler.rows[0][0], 1e-9)
    result = engine_stats(sampler.rows, sampler.rows)
    result.update(gen_rate=args.preload_rate, sent=args.records, probes=0,
                  in_records=args.records, out_records=out, out_rate=args.records / wall,
                  drain_s=None, drained=True, job_seconds=wall, lat_n=0, lat_p50_ms=None,
                  lat_p90_ms=None, lat_p99_ms=None, lat_max_ms=None)
    return result


# ---------------------------------------------------------------- table


def verdict(s):
    if s['out_records'] > s['in_records']:
        return 'DUPLICATES'
    if s['out_records'] != s['in_records']:
        return 'INCOMPLETE'
    if s['mode'] == 'bounded':
        return 'complete'
    if s['gen_rate'] < 0.95 * s['target']:
        return 'generator-limited'
    if s['drain_s'] > 3 + 1.5 * s['checkpoint_ms'] / 1000:
        return 'falls behind'
    return 'keeps up'


def table(args):
    summaries = []
    for path in args.json:
        with open(path) as f:
            summaries.append(json.load(f))
    num = lambda v, f: '-' if v is None else format(v, f)
    header = ['target/s', 'gen/s', 'out/s', 'cpu%avg', 'cpu%max', 'rss_MB', 'peak_MB', 'thr',
              'p50_ms', 'p99_ms', 'lat_n', 'drain_s', 'in', 'out', 'verdict']
    rows = [header]
    for s in summaries:
        rows.append([
            str(s['target']), num(s['gen_rate'], '.0f'), num(s['out_rate'], '.0f'),
            num(s['cpu_avg_pct'], '.0f'), num(s['cpu_peak_pct'], '.0f'),
            num(s['rss_avg_mb'], '.0f'), num(s['rss_peak_mb'], '.0f'), str(s['threads']),
            num(s['lat_p50_ms'], '.0f'), num(s['lat_p99_ms'], '.0f'), str(s['lat_n']), num(s['drain_s'], '.1f'),
            str(s['in_records']), str(s['out_records']), verdict(s)])
    widths = [max(len(r[i]) for r in rows) for i in range(len(header))]
    for r in rows:
        print('  '.join(c.rjust(w) for c, w in zip(r, widths)))
    if len(summaries) > 1 and summaries[0]['mode'] == 'continuous':
        groups = {}
        for s in summaries:
            groups.setdefault(verdict(s), []).append(s['target'])
        print('\n' + '; '.join(f'{k}: {", ".join(map(str, v))}' for k, v in groups.items()))
    return 1 if any(verdict(s) in ('INCOMPLETE', 'DUPLICATES') for s in summaries) else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    p = sub.add_parser('payload')
    p.add_argument('--record-size', type=int, required=True)
    p.add_argument('--rows', type=int, default=1000)
    p.add_argument('--out', required=True)
    for name in ('preload', 'measure'):
        p = sub.add_parser(name)
        p.add_argument('--container', required=True)
        p.add_argument('--bootstrap', required=True)
        p.add_argument('--source', required=True)
        p.add_argument('--sink', required=True)
        p.add_argument('--records', type=int, required=True)
        p.add_argument('--json', required=True)
        if name == 'measure':
            p.add_argument('--pid', type=int, required=True)
            p.add_argument('--rate', type=int, required=True)
            p.add_argument('--duration', type=int, required=True)
            p.add_argument('--mode', choices=['continuous', 'bounded'], required=True)
            p.add_argument('--record-size', type=int, required=True)
            p.add_argument('--checkpoint-ms', type=int, required=True)
            p.add_argument('--query', required=True)
            p.add_argument('--delivery', required=True)
            p.add_argument('--probe-rate', type=float, default=10)
            p.add_argument('--sample-interval', type=float, default=1.0)
            p.add_argument('--preload-rate', type=float, default=0)
            p.add_argument('--csv', required=True)
    p = sub.add_parser('table')
    p.add_argument('json', nargs='+')
    args = parser.parse_args()
    if args.command == 'payload':
        payload(args)
    elif args.command == 'preload':
        preload(args)
    elif args.command == 'measure':
        measure(args)
    else:
        sys.exit(table(args))


if __name__ == '__main__':
    main()
