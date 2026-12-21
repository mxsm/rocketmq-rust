// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Record a single pinned target set. Disk work is owned and awaited by
//! the existing CLI runtime. The foreground process is the only scheduler.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Args;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminSession};
use rocketmq_runtime::RuntimeConfig;

use self::round::{capture, drive, validate};
use super::wait::duration;
use super::why;
use crate::next::Address;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::query::{open_session, resolve_scope};
use crate::next::reads::{Error, Scope};
use crate::next::recording::Call;
use crate::next::recording::file::pack;
use crate::next::recording::file::{Header, Sample, Writer};
use crate::next::recording::time::Moment;
use crate::next::target::{Target, TargetOptions};
use crate::rocketmq_cli::{interrupt, with_local_runtime, with_preview_client, write_local_output};

pub(in crate::next) mod round;

#[derive(Args)]
#[command(subcommand_negates_reqs = true, args_conflicts_with_subcommands = true)]
pub(in crate::next) struct Record {
    #[command(subcommand)]
    command: Option<Command>,
    /// One or more objects sharing a single context, including cluster/NAME for health checks.
    #[arg(value_name = "ADDRESS", required = true, num_args = 1..)]
    targets: Vec<Address>,
    /// Also diagnose each message target for this consumer group.
    #[arg(long, value_name = "NAME")]
    group: Option<String>,
    /// Private directory for UTC-named recording segments.
    #[arg(short = 'o', long, value_name = "DIR", required = true)]
    directory: Option<PathBuf>,
    /// Time between round starts, in whole seconds, minutes or hours.
    #[arg(long, default_value = "10s", value_parser = positive)]
    every: Duration,
    /// Drop whole segments after the last sample expires.
    #[arg(long, default_value = "2h", value_parser = positive)]
    keep: Duration,
    /// Combined segment limit in bytes or with a KiB, MiB or GiB suffix.
    #[arg(long, default_value = "1GiB", value_parser = size)]
    max_size: u64,
    /// Maximum RPCs per round across all targets, including discovery.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_MAX_CALLS)]
    max_calls: usize,
    /// Finish after writing the first sample and the capacity estimate.
    #[arg(long)]
    once: bool,
    #[command(flatten)]
    target: TargetOptions,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Pack complete rounds into a new private file without connecting to a cluster.
    Pack(Pack),
}

#[derive(Args)]
struct Pack {
    /// Source recording directory.
    #[arg(value_name = "DIR")]
    source: PathBuf,
    /// New output file. Existing files are never replaced.
    #[arg(short = 'o', long, value_name = "FILE")]
    output: PathBuf,
    /// First round time, inclusive (local HH:MM[:SS], zoned timestamp, or -10m).
    #[arg(long, value_name = "TIME", allow_hyphen_values = true)]
    from: Option<String>,
    /// Last round time, inclusive. Same syntax as --from.
    #[arg(long, value_name = "TIME", allow_hyphen_values = true)]
    to: Option<String>,
    /// Replace identifiers with consistent aliases and verify the result.
    #[arg(long)]
    redact: bool,
}

impl Pack {
    fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        let source = self.source.clone();
        let output = self.output.clone();
        let from = self.from.as_deref().map(Moment::parse).transpose()?;
        let to = self.to.as_deref().map(Moment::parse).transpose()?;
        let redact = self.redact;
        with_local_runtime(runtime, |service| async move {
            service
                .storage_io()
                .spawn_io("admin-record-pack", move || {
                    let summary = pack::run(&source, &output, from, to, redact)?;
                    write_local_output(summary.as_bytes())
                        .map_err(|_| Error::Unavailable("Cannot write the pack summary."))?;
                    Ok(0)
                })
                .await
                .map_err(|_| STORAGE)?
        })
        .map_err(|_| STORAGE)?
    }
}

fn positive(input: &str) -> Result<Duration, &'static str> {
    duration(input)
        .ok()
        .filter(|value| !value.is_zero() && u64::try_from(value.as_millis()).is_ok())
        .ok_or("Use a positive recording duration.")
}

fn size(input: &str) -> Result<u64, &'static str> {
    let (number, scale) = [("GiB", 1 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)]
        .into_iter()
        .find_map(|(suffix, scale)| input.strip_suffix(suffix).map(|value| (value, scale)))
        .unwrap_or((input, 1));
    number
        .parse::<u64>()
        .ok()
        .filter(|_| number.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|n| n.checked_mul(scale))
        .filter(|v| *v != 0)
        .ok_or("Use a positive recording size.")
}

impl Record {
    pub(in crate::next) fn run(&mut self, runtime: RuntimeConfig) -> Result<i32, Error> {
        if let Some(Command::Pack(pack)) = &self.command {
            return pack.run(runtime);
        }
        let selector = validate(&self.targets, self.group.as_deref())?;
        for address in &self.targets {
            self.target.bind_cluster(address).map_err(Error::Target)?;
        }
        if self.max_calls == 0 {
            return Err(Error::Budget);
        }
        let target = self.target.live(Some(selector)).map_err(Error::Target)?;
        with_preview_client(runtime, |client| self.record(client, &target))
            .map_err(|_| Error::Unavailable("The recording runtime could not start or shut down cleanly."))?
    }

    async fn record(&self, client: Arc<ClientRuntime>, target: &Target) -> Result<i32, Error> {
        let mut stop = std::pin::pin!(interrupt());
        let mut session = tokio::select! {
            biased;
            _ = &mut stop => return Ok(130),
            result = Box::pin(open_session(client.clone(), target)) => result?,
        };
        let result = Box::pin(self.collect(&client, &mut session, target, &mut stop)).await;
        Box::pin(session.shutdown()).await;
        result
    }

    async fn collect(
        &self,
        client: &ClientRuntime,
        session: &mut ReadAdminSession,
        target: &Target,
        mut stop: impl Future<Output = ()> + Unpin,
    ) -> Result<i32, Error> {
        let (identity, mut scope) = tokio::select! {
            biased;
            _ = &mut stop => return Ok(130),
            result = resolve_scope(session, target, &self.target, self.max_calls, false) => result?,
        };
        let named = identity.context.is_some();
        let header = Header {
            format: "v1".to_owned(),
            cli_version: env!("CARGO_PKG_VERSION").to_owned(),
            environment: identity.context,
            cluster: identity.cluster,
            interval_ms: self.every.as_millis() as u64,
            targets: self.targets.iter().map(ToString::to_string).collect(),
            message_group: self.group.clone(),
            masters: scope.masters.clone(),
        };
        let directory = self
            .directory
            .clone()
            .ok_or(Error::Usage("Specify a recording directory."))?;
        let keep_ms = self.keep.as_millis() as u64;
        let max_size = self.max_size;
        let writer = client
            .service_context()
            .storage_io()
            .spawn_io("admin-record-open", move || {
                Writer::open(&directory, header, keep_ms, max_size)
            })
            .await
            .map_err(|_| STORAGE)??;
        let mut output = Output {
            named,
            reported: BTreeSet::new(),
            writer: Some(writer),
            estimate: Some(Estimate {
                interval_ms: self.every.as_millis(),
                keep_ms: self.keep.as_millis(),
                max_bytes: u128::from(self.max_size),
                discovery: self.max_calls - scope.remaining,
            }),
        };
        if self.once {
            let read = tokio::select! {
                biased;
                _ = &mut stop => return Ok(130),
                result = Box::pin(self.read(session, &mut scope)) => result?,
            };
            output.emit(client, read, 0).await?;
            return Ok(0);
        }
        drive(
            self.every,
            stop,
            async || {
                let sample = self.read(session, &mut scope).await?;
                // Only the first read was charged for discovery. Keep the original
                // pinned masters even if a NameServer later changes its response.
                scope.remaining = self.max_calls;
                scope.truncated = false;
                Ok(sample)
            },
            async |sample, skipped| output.emit(client, sample, skipped).await,
        )
        .await?;
        Ok(130)
    }

    async fn read(&self, session: &mut ReadAdminSession, scope: &mut Scope) -> Result<Observation, Error> {
        scope.now_millis = chrono::Utc::now().timestamp_millis();
        let calls = capture(session, scope, &self.targets, self.group.as_deref()).await?;
        Ok(Observation {
            t: scope.now_millis,
            rpc_calls: self.max_calls - scope.remaining,
            moved: calls
                .iter()
                .find_map(Call::inventory)
                .map(|inventory| why::moved(&scope.masters, &inventory)),
            calls,
        })
    }
}

const STORAGE: Error = Error::Unavailable("The recording storage worker is unavailable.");

struct Observation {
    t: i64,
    rpc_calls: usize,
    calls: Vec<Call>,
    /// Brokers whose registered master differs from the pins, if observed.
    moved: Option<BTreeSet<String>>,
}

fn moved_notice(names: &BTreeSet<String>, named: bool) -> String {
    let names = names.iter().map(String::as_str).collect::<Vec<_>>().join(", ");
    // A named context has its own pins. A restart would read the same ones.
    let next = if named {
        "Update the context and restart"
    } else {
        "Restart"
    };
    format!(
        "WARNING  The registered masters changed: {names}. Recording continues with the original addresses. {next} \
         this command to follow new addresses.\n"
    )
}

/// Project a nominal hour from the first persisted sample. Discovery only
/// happens once. Account for a fresh header on time or size rotation.
struct Estimate {
    interval_ms: u128,
    keep_ms: u128,
    max_bytes: u128,
    discovery: usize,
}

impl Estimate {
    fn text(&self, reads: usize, rpc_calls: usize, bytes: u64, header_bytes: u64) -> Result<String, Error> {
        let rounds = 3_600_000_u128.div_ceil(self.interval_ms);
        let header = u128::from(header_bytes);
        let payload = u128::from(bytes).checked_sub(header).ok_or(STORAGE)?;
        let capacity = self
            .max_bytes
            .checked_sub(header)
            .and_then(|available| available.checked_div(payload))
            .filter(|n| *n != 0)
            .ok_or(STORAGE)?;
        let per_segment = self.keep_ms.min(600_000).div_ceil(self.interval_ms).min(capacity);
        let projected = payload * rounds + header * rounds.div_ceil(per_segment);
        let recurring = rpc_calls.checked_sub(self.discovery).ok_or(STORAGE)?;
        let rpcs = recurring as u128 * rounds + self.discovery as u128;
        let reads_per_hour = reads as u128 * rounds;
        Ok(format!(
            "First sample  reads={reads}  RPCs={rpc_calls}  bytes={bytes}\n\
             Estimated  {reads_per_hour} reads/hour, {rpcs} RPCs/hour, {projected} bytes/hour at the requested interval\n"
        ))
    }
}

struct Output {
    /// The target is a named context, which defines the masters itself.
    named: bool,
    /// The last inventory change shown to the operator.
    reported: BTreeSet<String>,
    writer: Option<Writer>,
    estimate: Option<Estimate>,
}

impl Output {
    async fn emit(&mut self, client: &ClientRuntime, read: Observation, skipped: u64) -> Result<(), Error> {
        let mut writer = self.writer.take().ok_or(STORAGE)?;
        let estimate = self.estimate.take();
        let notice = match read.moved {
            Some(moved) if moved != self.reported => {
                self.reported = moved;
                (!self.reported.is_empty()).then(|| moved_notice(&self.reported, self.named))
            }
            _ => None,
        };
        let saved = client
            .service_context()
            .storage_io()
            .spawn_io("admin-record-append", move || {
                let calls = read
                    .calls
                    .into_iter()
                    .map(serde_json::to_value)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|_| STORAGE)?;
                let count = calls.len();
                let bytes = writer.append(Sample {
                    t: read.t,
                    rpc_calls: read.rpc_calls,
                    skipped,
                    calls,
                })?;
                if let Some(estimate) = estimate {
                    let text = estimate.text(count, read.rpc_calls, bytes, writer.header_bytes())?;
                    write_local_output(text.as_bytes())
                        .map_err(|_| Error::Unavailable("Cannot write the recording estimate."))?;
                }
                if let Some(notice) = notice {
                    // The evidence is already saved. A closed stderr is no reason to stop.
                    let _ = std::io::stderr().lock().write_all(notice.as_bytes());
                }
                Ok::<_, Error>(writer)
            })
            .await
            .map_err(|_| STORAGE)??;
        self.writer = Some(saved);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimate_counts_discovery_once_and_includes_each_header() {
        let mut estimate = Estimate {
            interval_ms: 10_000,
            keep_ms: 7_200_000,
            max_bytes: 1 << 30,
            discovery: 1,
        };
        let text = estimate.text(19, 20, 145_495, 176).unwrap();
        assert!(text.contains("6840 reads/hour, 6841 RPCs/hour, 52315896 bytes/hour"));
        estimate.max_bytes = 145_495;
        assert!(
            estimate
                .text(19, 20, 145_495, 176)
                .unwrap()
                .contains("52378200 bytes/hour")
        );
    }

    #[test]
    fn an_inventory_change_names_brokers_and_never_their_addresses() {
        use rocketmq_admin_core::core::broker::HealthBroker;

        let broker = |name: &str, id: u64, port: u16| HealthBroker {
            broker_name: name.into(),
            broker_addrs: [(id, format!("127.0.0.1:{port}"))].into(),
        };
        let pins = why::masters(&[broker("a", 0, 1001), broker("b", 0, 1002), broker("c", 0, 1003)]);
        let now = [
            broker("a", 0, 1001),
            broker("b", 1, 2002),
            broker("c", 0, 2003),
            broker("d", 0, 1004),
        ];
        let names = why::moved(&pins, &now);
        assert_eq!(names, ["b", "c", "d"].map(String::from).into());
        assert!(moved_notice(&names, true).contains("Update the context and restart this command"));
        let text = moved_notice(&names, false);
        assert!(text.starts_with("WARNING  The registered masters changed: b, c, d. Recording continues"));
        assert!(text.ends_with(".\n") && !text.contains("127.0.0.1") && !text.contains("  to follow"));
        // Duplicate names cannot identify a Broker.
        assert!(why::moved(&pins, &[broker("a", 0, 9), broker("a", 0, 10)]).is_empty());
    }

    #[test]
    fn size_and_time_are_positive_whole_values_and_cannot_overflow() {
        assert_eq!(size("1GiB"), Ok(1 << 30));
        assert_eq!(size("6KiB"), Ok(6144));
        assert_eq!(size("1024"), Ok(1024));
        assert_eq!(positive("2h"), Ok(Duration::from_secs(7200)));
        for invalid in ["1k", "-2", "1.1MiB", "+1", "0", "18446744073709551615GiB"] {
            assert!(size(invalid).is_err());
        }
        for invalid in ["0s", "0", "1.2s", "+1s", "18446744073709551615h"] {
            assert!(positive(invalid).is_err());
        }
    }
}
