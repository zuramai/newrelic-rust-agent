//! System and process metrics (CPU, memory) sampled once per slow harvest.
//!
//! The metric names follow the official New Relic agents so the APM charts populate:
//!
//! - `CPU/User Time`, `CPU/System Time`: CPU seconds this process consumed during the
//!   period. Linux splits user from system via `/proc/self/stat`, like the Go agent;
//!   elsewhere the split is unavailable, so the process total is reported as
//!   `CPU/User Time`, the convention of the Java and .NET agents.
//! - `CPU/User/Utilization`, `CPU/System/Utilization`: the process share of the total CPU
//!   capacity (elapsed × logical CPUs).
//! - `Memory/Physical`: resident set size of this process, in MiB.
//! - `System/CPU/Utilization`: host CPU usage fraction; on Linux the
//!   `System/CPU/{User,System,IOWait,Idle}/Utilization` components are reported too.
//! - `System/Memory/Physical/Used/Bytes`, `System/Memory/Physical/Free/Bytes`.
//!
//! CPU metrics need a period between two samples: the first sample only establishes a
//! baseline, like the Go and Java agents, which report nothing until the second harvest.

use std::time::Instant;

use crate::harvest::Harvest;
use crate::harvest::metrics::{MetricData, MetricKey};

#[cfg(not(target_os = "linux"))]
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate};

/// Samples system and process metrics once per slow harvest.
pub(crate) struct SystemSampler {
    /// CPUs this process may run on; the denominator of process CPU utilization.
    num_cpu: usize,
    /// Cumulative process CPU at the previous sample.
    process: Option<ProcessSample>,
    /// Cumulative host CPU ticks at the previous sample.
    #[cfg(target_os = "linux")]
    host: Option<HostCpuTicks>,
    /// Host and process data where `/proc` is unavailable.
    #[cfg(not(target_os = "linux"))]
    sys: sysinfo::System,
}

/// Cumulative process CPU at one sample, in seconds.
#[derive(Clone, Copy, Debug)]
struct ProcessSample {
    when: Instant,
    user: f64,
    system: f64,
}

/// Process CPU consumed between two samples.
#[derive(Clone, Copy, Debug)]
struct CpuDelta {
    user: f64,
    system: f64,
    user_utilization: f64,
    system_utilization: f64,
}

impl CpuDelta {
    /// `None` when no time passed between the samples or a counter moved backwards.
    fn of(prev: ProcessSample, cur: ProcessSample, num_cpu: usize) -> Option<Self> {
        let elapsed = cur.when.saturating_duration_since(prev.when).as_secs_f64();
        if elapsed <= 0.0 || cur.user < prev.user || cur.system < prev.system {
            return None;
        }
        #[expect(
            clippy::cast_precision_loss,
            reason = "the CPU count is far below 2^53"
        )]
        let capacity = elapsed * num_cpu as f64;
        let user = cur.user - prev.user;
        let system = cur.system - prev.system;
        Some(Self {
            user,
            system,
            user_utilization: user / capacity,
            system_utilization: system / capacity,
        })
    }
}

/// Records an unscoped value metric.
fn add_value(h: &mut Harvest, name: &'static str, value: f64) {
    h.add_metric(MetricKey::unscoped(name), MetricData::value(value), true);
}

/// Records an unscoped consumed-quantity metric: summed per harvest, never exclusive time.
fn add_consumed(h: &mut Harvest, name: &'static str, seconds: f64) {
    h.add_metric(MetricKey::unscoped(name), MetricData::time(seconds), true);
}

/// Converts a counter to `f64`.
fn counter(v: u64) -> f64 {
    #[expect(
        clippy::cast_precision_loss,
        reason = "byte and millisecond counters are far below 2^53"
    )]
    let f = v as f64;
    f
}

/// Host CPU ticks from the aggregate line of `/proc/stat`.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug)]
struct HostCpuTicks {
    /// User mode, including `nice` (guest time is already counted there by the kernel).
    user: f64,
    /// Kernel mode, including irq, softirq and steal.
    system: f64,
    idle: f64,
    iowait: f64,
    /// All columns summed, including the ones reported separately.
    total: f64,
}

/// Host CPU fractions between two samples.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, PartialEq)]
struct HostFractions {
    busy: f64,
    user: f64,
    system: f64,
    idle: f64,
    iowait: f64,
}

#[cfg(target_os = "linux")]
impl HostCpuTicks {
    /// Parses `cpu  user nice system idle iowait irq softirq steal …`. Columns after
    /// iowait are missing on old kernels; later guest columns are already included in
    /// user/nice, so they are not summed again.
    fn parse(line: &str) -> Option<Self> {
        let mut fields = line.split_whitespace();
        if fields.next()? != "cpu" {
            return None;
        }
        let mut v = [0.0_f64; 8];
        for (slot, field) in v.iter_mut().zip(fields) {
            *slot = field.parse().ok()?;
        }
        let [user, nice, system, idle, iowait, irq, softirq, steal] = v;
        Some(Self {
            user: user + nice,
            system: system + irq + softirq + steal,
            idle,
            iowait,
            total: user + nice + system + idle + iowait + irq + softirq + steal,
        })
    }

    /// `None` when the counters did not move between the two samples.
    fn fractions(prev: Self, cur: Self) -> Option<HostFractions> {
        let total = cur.total - prev.total;
        if total <= 0.0 {
            return None;
        }
        let of = |cur: f64, prev: f64| ((cur - prev) / total).clamp(0.0, 1.0);
        let user = of(cur.user, prev.user);
        let system = of(cur.system, prev.system);
        let idle = of(cur.idle, prev.idle);
        Some(HostFractions {
            user,
            system,
            idle,
            iowait: of(cur.iowait, prev.iowait),
            // The columns are exhaustive, so everything not idle is busy.
            busy: (1.0 - idle).clamp(0.0, 1.0),
        })
    }
}

/// Reads a `/proc` file; a missing or unreadable file skips its metrics for this sample.
#[cfg(target_os = "linux")]
fn read(path: &str) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

/// Cumulative process CPU, from `/proc/self/stat`.
#[cfg(target_os = "linux")]
fn process_cpu_from(stat: &str, when: Instant) -> Option<ProcessSample> {
    // `comm` can contain spaces and parentheses; the counters follow the last `)`.
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    // state ppid pgrp session tty_nr tpgid flags minflt cminflt majflt cmajflt
    for _ in 0..11 {
        fields.next()?;
    }
    // `USER_HZ` is fixed at 100 on Linux.
    Some(ProcessSample {
        when,
        user: fields.next()?.parse::<f64>().ok()? / 100.0,
        system: fields.next()?.parse::<f64>().ok()? / 100.0,
    })
}

/// Cumulative process CPU, sampled now.
#[cfg(target_os = "linux")]
fn process_cpu() -> Option<ProcessSample> {
    process_cpu_from(&read("/proc/self/stat")?, Instant::now())
}

/// Host CPU ticks, from the aggregate line of `/proc/stat`.
#[cfg(target_os = "linux")]
fn host_cpu() -> Option<HostCpuTicks> {
    HostCpuTicks::parse(read("/proc/stat")?.lines().next()?)
}

/// Host memory, as `(total, available)` in bytes.
#[cfg(target_os = "linux")]
fn host_memory() -> Option<(u64, u64)> {
    host_memory_from(&read("/proc/meminfo")?)
}

/// Parses `/proc/meminfo` content into `(total, available)` bytes.
#[cfg(target_os = "linux")]
fn host_memory_from(content: &str) -> Option<(u64, u64)> {
    let mut total = None;
    let mut available = None;
    for line in content.lines() {
        let mut fields = line.split_whitespace();
        match fields.next() {
            Some("MemTotal:") => total = kb(&mut fields),
            Some("MemAvailable:") => available = kb(&mut fields),
            _ => {}
        }
    }
    Some((total?, available?))
}

/// Resident set size, in bytes.
#[cfg(target_os = "linux")]
fn rss() -> Option<u64> {
    rss_from(&read("/proc/self/smaps_rollup")?)
}

/// Parses `smaps_rollup` content for the resident set size, in bytes.
#[cfg(target_os = "linux")]
fn rss_from(content: &str) -> Option<u64> {
    for line in content.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() == Some("Rss:") {
            return kb(&mut fields);
        }
    }
    None
}

/// A `name: N kB` value from a `/proc` file, converted to bytes.
#[cfg(target_os = "linux")]
fn kb(fields: &mut std::str::SplitWhitespace<'_>) -> Option<u64> {
    Some(fields.next()?.parse::<u64>().ok()? * 1024)
}

impl SystemSampler {
    pub(crate) fn new() -> Self {
        Self {
            // Affinity-aware, like the Go agent's `runtime.NumCPU`.
            num_cpu: std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
            process: None,
            #[cfg(target_os = "linux")]
            host: None,
            #[cfg(not(target_os = "linux"))]
            sys: {
                // Primed so the first harvest already has a host CPU diff.
                let mut sys = sysinfo::System::new();
                sys.refresh_memory();
                sys.refresh_cpu_usage();
                sys
            },
        }
    }

    /// Records one sample of system and process metrics into the harvest.
    pub(crate) fn record(&mut self, h: &mut Harvest) {
        self.record_host(h);
        self.record_process(h);
    }

    /// Records host CPU and memory metrics.
    #[cfg(target_os = "linux")]
    fn record_host(&mut self, h: &mut Harvest) {
        if let Some(cur) = host_cpu() {
            if let Some(prev) = self.host
                && let Some(f) = HostCpuTicks::fractions(prev, cur)
            {
                add_value(h, "System/CPU/Utilization", f.busy);
                add_value(h, "System/CPU/User/Utilization", f.user);
                add_value(h, "System/CPU/System/Utilization", f.system);
                add_value(h, "System/CPU/IOWait/Utilization", f.iowait);
                add_value(h, "System/CPU/Idle/Utilization", f.idle);
            }
            self.host = Some(cur);
        }
        if let Some((total, available)) = host_memory() {
            add_value(
                h,
                "System/Memory/Physical/Used/Bytes",
                counter(total.saturating_sub(available)),
            );
            add_value(h, "System/Memory/Physical/Free/Bytes", counter(available));
        }
    }

    /// Records process CPU and memory metrics.
    #[cfg(target_os = "linux")]
    fn record_process(&mut self, h: &mut Harvest) {
        if let Some(cur) = process_cpu() {
            if let Some(prev) = self.process
                && let Some(d) = CpuDelta::of(prev, cur, self.num_cpu)
            {
                add_consumed(h, "CPU/User Time", d.user);
                add_value(h, "CPU/User/Utilization", d.user_utilization);
                add_consumed(h, "CPU/System Time", d.system);
                add_value(h, "CPU/System/Utilization", d.system_utilization);
            }
            self.process = Some(cur);
        }
        if let Some(bytes) = rss() {
            add_value(h, "Memory/Physical", counter(bytes) / (1024.0 * 1024.0));
        }
    }

    /// Records host CPU and memory metrics.
    #[cfg(not(target_os = "linux"))]
    fn record_host(&mut self, h: &mut Harvest) {
        self.sys.refresh_cpu_usage();
        self.sys.refresh_memory();
        add_value(
            h,
            "System/CPU/Utilization",
            f64::from(self.sys.global_cpu_usage()) / 100.0,
        );
        add_value(
            h,
            "System/Memory/Physical/Used/Bytes",
            counter(self.sys.used_memory()),
        );
        add_value(
            h,
            "System/Memory/Physical/Free/Bytes",
            counter(self.sys.available_memory()),
        );
    }

    /// Records process CPU and memory metrics.
    #[cfg(not(target_os = "linux"))]
    fn record_process(&mut self, h: &mut Harvest) {
        let pid = match sysinfo::get_current_pid() {
            Ok(pid) => pid,
            Err(e) => {
                tracing::debug!(target: "newrelic_rust_agent", error = e, "no process metrics");
                return;
            }
        };
        self.sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing().with_cpu().with_memory(),
        );
        let Some(p) = self.sys.process(pid) else {
            return;
        };
        // No user/system split outside Linux: the process total is reported as user CPU,
        // the convention of the Java and .NET agents.
        let cur = ProcessSample {
            when: Instant::now(),
            user: counter(p.accumulated_cpu_time()) / 1000.0,
            system: 0.0,
        };
        let memory = p.memory();
        if let Some(prev) = self.process
            && let Some(d) = CpuDelta::of(prev, cur, self.num_cpu)
        {
            add_consumed(h, "CPU/User Time", d.user);
            add_value(h, "CPU/User/Utilization", d.user_utilization);
        }
        self.process = Some(cur);
        add_value(h, "Memory/Physical", counter(memory) / (1024.0 * 1024.0));
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use super::*;

    /// Spins until `d` has passed, consuming measurable user CPU.
    fn burn_cpu(d: Duration) {
        let deadline = Instant::now() + d;
        let mut x = 0_u64;
        while Instant::now() < deadline {
            x = x.wrapping_add(1);
        }
        std::hint::black_box(x);
    }

    #[test]
    fn cpu_delta_computes_utilization() {
        let t0 = Instant::now();
        let prev = ProcessSample {
            when: t0,
            user: 10.0,
            system: 2.0,
        };
        let cur = ProcessSample {
            when: t0 + Duration::from_secs(60),
            user: 11.0,
            system: 2.5,
        };
        let d = CpuDelta::of(prev, cur, 4).unwrap();
        assert_eq!(
            (d.user, d.system, d.user_utilization, d.system_utilization),
            (1.0, 0.5, 1.0 / 240.0, 0.5 / 240.0)
        );
    }

    #[test]
    fn cpu_delta_rejects_zero_elapsed_and_backwards_counters() {
        let t0 = Instant::now();
        let a = ProcessSample {
            when: t0,
            user: 1.0,
            system: 1.0,
        };
        let same_instant = ProcessSample {
            when: t0,
            user: 2.0,
            system: 1.0,
        };
        assert!(CpuDelta::of(a, same_instant, 1).is_none());
        let reset = ProcessSample {
            when: t0 + Duration::from_secs(1),
            user: 0.5,
            system: 1.0,
        };
        assert!(CpuDelta::of(a, reset, 1).is_none());
    }

    #[test]
    fn first_record_is_a_baseline_without_cpu_metrics() {
        let mut s = SystemSampler::new();
        let mut h = Harvest::new(SystemTime::now());
        s.record(&mut h);
        assert!(h.metrics.get("CPU/User Time", None).is_none());
        assert!(h.metrics.get("CPU/User/Utilization", None).is_none());
        assert!(h.metrics.get("Memory/Physical", None).is_some());
        assert!(
            h.metrics
                .get("System/Memory/Physical/Used/Bytes", None)
                .is_some()
        );
    }

    #[test]
    fn record_samples_process_and_host_metrics() {
        let mut s = SystemSampler::new();
        let mut h = Harvest::new(SystemTime::now());
        s.record(&mut h); // baseline
        burn_cpu(Duration::from_millis(50));
        s.record(&mut h);
        assert!(
            h.metrics
                .get("CPU/User Time", None)
                .is_some_and(|d| d.total > 0.0)
        );
        assert!(h.metrics.get("CPU/User/Utilization", None).is_some());
        assert!(
            h.metrics
                .get("Memory/Physical", None)
                .is_some_and(|d| d.total > 0.0)
        );
        assert!(
            h.metrics
                .get("System/Memory/Physical/Used/Bytes", None)
                .is_some_and(|d| d.total > 0.0)
        );
        assert!(h.metrics.get("System/CPU/Utilization", None).is_some());
        #[cfg(target_os = "linux")]
        assert!(h.metrics.get("System/CPU/User/Utilization", None).is_some());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parses_proc_stat_host_line() {
        let ticks = HostCpuTicks::parse("cpu  74608 2520 24433 1117073 6176 4054 0 0 0 0").unwrap();
        assert_eq!(
            (
                ticks.user,
                ticks.system,
                ticks.idle,
                ticks.iowait,
                ticks.total
            ),
            (77_128.0, 28_487.0, 1_117_073.0, 6_176.0, 1_228_864.0)
        );
        // Older kernels end the line after iowait.
        let short = HostCpuTicks::parse("cpu  100 10 20 1000 5").unwrap();
        assert_eq!(
            (
                short.user,
                short.system,
                short.idle,
                short.iowait,
                short.total
            ),
            (110.0, 20.0, 1_000.0, 5.0, 1_135.0)
        );
        assert!(HostCpuTicks::parse("cpu0 100 10 20 1000 5").is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn host_fractions_split_each_state() {
        let prev = HostCpuTicks::parse("cpu  100 0 100 800 0").unwrap();
        let cur = HostCpuTicks::parse("cpu  200 0 200 800 0").unwrap();
        let f = HostCpuTicks::fractions(prev, cur).unwrap();
        // +200 ticks, all busy: 100 user, 100 system, 0 idle.
        assert_eq!(
            f,
            HostFractions {
                busy: 1.0,
                user: 0.5,
                system: 0.5,
                idle: 0.0,
                iowait: 0.0,
            }
        );
        // A fully idle period reports 100% idle.
        let idle_cur = HostCpuTicks::parse("cpu  100 0 100 1000 0").unwrap();
        let f = HostCpuTicks::fractions(prev, idle_cur).unwrap();
        assert_eq!((f.busy, f.idle), (0.0, 1.0));
        // Counters that did not move yield nothing.
        assert!(HostCpuTicks::fractions(prev, prev).is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parses_self_stat_with_spaces_and_parens_in_comm() {
        let stat = "1 (my (w) app) R 2 3 4 5 6 7 8 9 10 11 300 400 0 0";
        let s = process_cpu_from(stat, Instant::now()).unwrap();
        assert_eq!((s.user, s.system), (3.0, 4.0));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parses_meminfo_and_smaps_rollup() {
        let (total, available) = host_memory_from(
            "MemTotal:       16384000 kB\nMemFree:         123 kB\nMemAvailable:    8000000 kB\n",
        )
        .unwrap();
        assert_eq!((total, available), (16_384_000 * 1024, 8_000_000 * 1024));
        assert_eq!(
            rss_from("1234-1245 rw-p 00000000 00:00 0\nRss:        1234 kB\nPss:        1000 kB\n"),
            Some(1_234 * 1024)
        );
    }
}
