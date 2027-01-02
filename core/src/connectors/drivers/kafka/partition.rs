//! One partition's task (ADR-0044, points 2 and 3): fetch, hand the fetch to
//! the blocking half, fence, commit. And the rules it follows, apart, so that
//! a test reads each: where a partition starts, where an offset out of range
//! restarts, when a commit is due, and that no commit follows a lost lease.
//! Where a batch it cannot read leaves the partition is the blocking half's
//! (`publish.rs`, rule 4).

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rskafka::client::error::{Error as KafkaError, ProtocolError};
use rskafka::client::partition::{OffsetAt, PartitionClient, RawFetch, UnknownTopicHandling};
use std::future::Future;

use tokio::sync::{watch, Semaphore};
use vejas_connector::lease::Held;
use vejas_connector::HopEvent;

use super::log::{self, Commit, Log, Place};
use super::publish::{BusOut, Fetch, Outcome, Skips, Tally};
use super::Unit;
use crate::metrics;

/// How long a fetch waits for records before it comes back empty: well
/// under a fifth of the lease TTL (10 s by default), so that a fetch never
/// keeps a part long after its lease is lost (rule 3).
pub(super) const MAX_WAIT_MS: i32 = 500;
/// A fetch with no answer by then is given up, and the partition opens a
/// new connection: the client has no timeout of its own on a request.
pub(super) const FETCH_BOUND: Duration = Duration::from_secs(30);
/// A partition commits at most this often, and only when it moved on
/// (decision 3): each commit is a fence, one write of the lease that every
/// member's watch receives, and one write of the offset.
pub(super) const COMMIT_EVERY: Duration = Duration::from_secs(1);
const PAUSE_FIRST: Duration = Duration::from_millis(200);
const PAUSE_MOST: Duration = Duration::from_secs(5);
/// A failure is said in the log once a minute at most, per partition.
const SAY_EVERY: Duration = Duration::from_secs(60);
/// A partition that has not been read for this long is said by the unit, in
/// `last_error`.
const NOT_READ_AFTER: Duration = Duration::from_secs(10);
/// A partition whose commits have failed for this long is said by the unit,
/// in `last_error`.
const NOT_COMMITTED_AFTER: Duration = Duration::from_secs(60);

// ───────────────────────── the rules ─────────────────────────

/// Where a partition with no commit starts (ADR-0044, point 2, and decision
/// 4): START decides only for the partitions the topic had at the unit's
/// first start, at the offsets resolved then; a partition added later
/// starts at its earliest offset, since it may hold records written before
/// the unit saw it.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Start {
    At(i64),
    Earliest,
}

/// The unit's first start, kept in VEJAS_OFFSETS: how many partitions the
/// topic had, and for START=latest the offsets resolved for them then.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct FirstStart {
    pub parts: u32,
    pub latest: std::collections::BTreeMap<u32, i64>,
}

pub(super) fn start(committed: Option<i64>, part: u32, first: &FirstStart) -> Start {
    if let Some(at) = committed {
        return Start::At(at);
    }
    match first.latest.get(&part) {
        Some(at) if part < first.parts => Start::At(*at),
        _ => Start::Earliest,
    }
}

/// Where a partition restarts when the broker no longer has its offset.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Restart {
    /// Retention passed the offset: the records in between are lost.
    Lost { at: i64, lost: u64 },
    /// The offset is past the log's end: the topic was recreated, or the log
    /// truncated. Nothing is counted lost.
    PastEnd { at: i64 },
    /// The offset is within the log now: fetch it again.
    Again,
}

pub(super) fn restart(next: i64, earliest: i64, latest: i64) -> Restart {
    if next < earliest {
        Restart::Lost { at: earliest, lost: u64::try_from(earliest - next).unwrap_or(u64::MAX) }
    } else if next > latest {
        Restart::PastEnd { at: earliest }
    } else {
        Restart::Again
    }
}

/// The commits of one partition.
#[derive(Debug, Default)]
pub(super) struct Commits {
    /// The offset last committed, None before the first.
    pub committed: Option<i64>,
    last: Option<Instant>,
}

impl Commits {
    pub fn new(committed: Option<i64>) -> Commits {
        Commits { committed, last: None }
    }

    /// Whether `next` is committed now: it moved, and the last commit, or
    /// the last try, is a second old.
    pub fn due(&self, next: i64, now: Instant) -> bool {
        self.committed != Some(next) && self.last.is_none_or(|last| now.duration_since(last) >= COMMIT_EVERY)
    }

    pub fn tried(&mut self, now: Instant, committed: Option<i64>) {
        self.last = Some(now);
        if committed.is_some() {
            self.committed = committed;
        }
    }
}

/// What a commit came to.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Fenced {
    Committed,
    /// The fence said the lease is lost: nothing was written.
    Lost,
    Failed(String),
}

/// A commit (rule 2): the fence first, `renew`, and the write only when it
/// said the lease still holds.
pub(super) fn fence_then_put(renew: impl FnOnce() -> bool, put: impl FnOnce() -> Result<(), String>) -> Fenced {
    if !renew() {
        return Fenced::Lost;
    }
    match put() {
        Ok(()) => Fenced::Committed,
        Err(e) => Fenced::Failed(e),
    }
}

// ───────────────────────── the task ─────────────────────────

/// How a partition's work goes, read by the unit's step, which tells the
/// share: `failed` after a fetch failed, `worked` after one came back.
#[derive(Default)]
pub(super) struct Health {
    share: AtomicU8,
    /// Since when the partition is not read, and the latest words why. A
    /// lock: the partition's task writes it, the unit's steps read it.
    unread: Mutex<Option<(Instant, String)>>,
    /// Where the task is: the offset after what a stream stored.
    next: Mutex<Option<i64>>,
    /// Since when its commits fail, as an instant and in seconds after the
    /// epoch, and the latest words why.
    uncommitted: Mutex<Option<(Instant, u64, String)>>,
}

impl Health {
    /// A request made at `asked` failed: `why`.
    fn failed(&self, asked: Instant, why: &str) {
        let mut unread = self.unread.lock().unwrap_or_else(PoisonError::into_inner);
        let since = unread.as_ref().map_or(asked, |(since, _)| *since);
        *unread = Some((since, why.to_string()));
    }

    fn at(&self, next: i64) {
        *self.next.lock().unwrap_or_else(PoisonError::into_inner) = Some(next);
    }

    /// The last offset [`Health::at`] was told; None before the task had one.
    pub fn position(&self) -> Option<i64> {
        *self.next.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A fetch brought what the partition has.
    fn was_read(&self) {
        *self.unread.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Why it is not read, once that has lasted `NOT_READ_AFTER` at `now`.
    fn unread(&self, now: Instant) -> Option<String> {
        let unread = self.unread.lock().unwrap_or_else(PoisonError::into_inner);
        unread.as_ref().filter(|(since, _)| now.duration_since(*since) >= NOT_READ_AFTER).map(|(_, why)| why.clone())
    }

    /// A commit failed at `now`, `stamp` seconds after the epoch: `why`.
    fn commit_failed(&self, now: Instant, stamp: u64, why: &str) {
        let mut uncommitted = self.uncommitted.lock().unwrap_or_else(PoisonError::into_inner);
        let (since, stamp) = uncommitted.as_ref().map_or((now, stamp), |(since, stamp, _)| (*since, *stamp));
        *uncommitted = Some((since, stamp, why.to_string()));
    }

    /// A commit was written.
    fn committed(&self) {
        *self.uncommitted.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Since when its commits fail and why, once that has lasted
    /// `NOT_COMMITTED_AFTER` at `now`.
    fn uncommitted(&self, now: Instant) -> Option<String> {
        let uncommitted = self.uncommitted.lock().unwrap_or_else(PoisonError::into_inner);
        let lasted = uncommitted.as_ref().filter(|(since, ..)| now.duration_since(*since) >= NOT_COMMITTED_AFTER);
        lasted.map(|(_, stamp, why)| format!("since {}: {why}", vejas_connector::clock::iso8601_utc(*stamp)))
    }

    fn set(&self, failing: bool) {
        self.share.store(if failing { 2 } else { 1 }, Ordering::Relaxed);
    }

    /// Some(true) failing, Some(false) working, None before any fetch.
    pub fn read(&self) -> Option<bool> {
        match self.share.load(Ordering::Relaxed) {
            1 => Some(false),
            2 => Some(true),
            _ => None,
        }
    }
}

/// What the unit says of the partitions it holds at `now`: the lowest of
/// those not read, with its words, and how many more. None when all are
/// read, or have not been for less than `NOT_READ_AFTER`.
pub(super) fn not_read<'a>(parts: impl Iterator<Item = (u32, &'a Health)>, now: Instant) -> Option<String> {
    the_lowest(parts, |health| health.unread(now), |part, why| format!("partition {part} is not read: {why}"))
}

/// The same of those whose commits have failed for `NOT_COMMITTED_AFTER`.
pub(super) fn not_committed<'a>(parts: impl Iterator<Item = (u32, &'a Health)>, now: Instant) -> Option<String> {
    the_lowest(parts, |health| health.uncommitted(now), |part, why| format!("the offset of partition {part} is not committed {why}"))
}

/// The line of the lowest partition that `of` has words for, and how many
/// more have some.
fn the_lowest<'a>(
    parts: impl Iterator<Item = (u32, &'a Health)>,
    of: impl Fn(&Health) -> Option<String>,
    line: impl Fn(u32, &str) -> String,
) -> Option<String> {
    let mut found: Vec<(u32, String)> = parts.filter_map(|(part, health)| Some((part, of(health)?))).collect();
    found.sort_unstable_by_key(|(part, _)| *part);
    let (part, why) = found.first()?;
    let more = match found.len() - 1 {
        0 => String::new(),
        n => format!(" (and {n} more)"),
    };
    Some(format!("{}{more}", line(*part, why)))
}

/// How a partition's task ended.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Exit {
    /// Told to stop. `next` is where it stopped, to commit if it moved and
    /// the fence holds; None when it stopped before it knew where to start.
    Stopped { next: Option<i64>, committed: Option<i64> },
    /// The fence said the lease is lost: nothing is committed.
    Lost,
    /// The broker refused the login: the unit stops, with its reason.
    Refused(String),
    /// The broker names another log than the one the run reads: the run ends,
    /// with this reason.
    Changed(String),
}

/// The broker's reason when it refused the login.
pub(super) fn refused_login(e: &KafkaError) -> Option<String> {
    match e {
        KafkaError::Connection(c) if c.is_login_refused() => Some(c.to_string()),
        _ => None,
    }
}

/// A partition's task: its lease is `held`, and `stop` tells it to stop.
pub(super) async fn run(unit: Arc<Unit>, held: Held, was: Option<i64>, mut stop: watch::Receiver<bool>, health: Arc<Health>) -> Exit {
    let mut task = Task { unit, held, health, said: None, pause: PAUSE_FIRST, asked: Instant::now() };
    let stopped = |next| Exit::Stopped { next, committed: None };
    let commit = loop {
        task.asked = Instant::now();
        let held = match task.read_commit().await {
            Ok(Commit::Unreadable(value)) => format!(
                "its commit {} in {} is {value:?}, no offset: put the next offset to read there, a whole number",
                task.unit.offset_key(task.held.part),
                vejas_connector::names::here().offsets
            ),
            Ok(commit) => break commit,
            Err(e) => format!("its commit cannot be read: {e}"),
        };
        // held and said, not failed: another instance would read the same
        task.health.failed(task.asked, &held);
        task.say(&held);
        if task.wait(&mut stop).await {
            return stopped(None);
        }
    };
    task.pause = PAUSE_FIRST;
    let mut client = match task.client(&mut stop).await {
        Ok(client) => client,
        Err(exit) => return exit,
    };
    // the log is asked of the broker before an offset of it is used
    if let Err(exit) = task.same_log(&mut stop).await {
        return exit;
    }
    let Place::From { start, committed } = log::place(&commit, &task.unit.log, held.part, &task.unit.first, was) else {
        return stopped(None); // an unreadable commit does not leave the loop above
    };
    let mut next = match start {
        Start::At(at) => at,
        // `offset` tries again until it reads the offset, or is stopped
        Start::Earliest => match task.offset(&client, OffsetAt::Earliest, &mut stop).await {
            Ok(Some(at)) => at,
            Ok(None) => return stopped(None),
            Err(exit) => return exit,
        },
    };
    let mut commits = Commits::new(committed);
    let mut skips = Skips::default();
    let mut hold = PAUSE_FIRST;
    loop {
        task.health.at(next);
        if commits.due(next, Instant::now()) {
            match task.commit(next).await {
                Fenced::Committed => {
                    task.health.committed();
                    commits.tried(Instant::now(), Some(next));
                }
                Fenced::Lost => return Exit::Lost,
                Fenced::Failed(e) => {
                    task.health.commit_failed(Instant::now(), vejas_connector::clock::epoch_secs(), &e);
                    commits.tried(Instant::now(), None);
                    task.say(&format!("the commit of offset {next} failed: {e}"));
                }
            }
        }
        if *stop.borrow() {
            return Exit::Stopped { next: Some(next), committed: commits.committed };
        }
        // rule 4: a batch it cannot read, with nothing it can read after it,
        // is fetched again with the most a response may bring
        let fetch_max = if skips.at_cap { task.unit.cap_bytes() } else { task.unit.settings.fetch_max_bytes };
        task.asked = Instant::now();
        let fetched = tokio::select! {
            biased;
            _ = stop.changed() => return Exit::Stopped { next: Some(next), committed: commits.committed },
            fetched = tokio::time::timeout(FETCH_BOUND, client.fetch_raw(next, 1..fetch_max, MAX_WAIT_MS)) => fetched,
        };
        let raw = match fetched {
            Ok(Ok(raw)) => raw,
            Ok(Err(e)) => {
                if let Some(reason) = refused_login(&e) {
                    return Exit::Refused(reason);
                }
                if matches!(e, KafkaError::ServerError { protocol_error: ProtocolError::OffsetOutOfRange, .. }) {
                    match task.out_of_range(&client, next, &mut stop).await {
                        Ok(Some(at)) => {
                            if at != next {
                                skips.moved();
                            }
                            next = at;
                        }
                        Ok(None) => return Exit::Stopped { next: Some(next), committed: commits.committed },
                        Err(exit) => return exit,
                    }
                    continue;
                }
                if matches!(e, KafkaError::ServerError { protocol_error: ProtocolError::UnknownTopicOrPartition, .. }) {
                    match task.same_log(&mut stop).await {
                        Ok(()) => {}
                        Err(Exit::Stopped { .. }) => return Exit::Stopped { next: Some(next), committed: commits.committed },
                        Err(exit) => return exit,
                    }
                }
                task.fetch_failed(&format!("a fetch at offset {next} failed: {}", hint(&e)));
                if task.wait(&mut stop).await {
                    return Exit::Stopped { next: Some(next), committed: commits.committed };
                }
                continue;
            }
            Err(_) => {
                task.fetch_failed(&format!("a fetch had no answer within {}s: the partition opens a new connection", FETCH_BOUND.as_secs()));
                client = match task.client(&mut stop).await {
                    Ok(client) => client,
                    Err(Exit::Stopped { .. }) => return Exit::Stopped { next: Some(next), committed: commits.committed },
                    Err(exit) => return exit,
                };
                continue;
            }
        };
        task.health.set(false);
        task.pause = PAUSE_FIRST;
        let high_watermark = raw.high_watermark();
        let lag = high_watermark - commits.committed.unwrap_or(next);
        metrics::kafka(&task.unit.name, |k| {
            k.lag.insert(held.part, lag.max(0));
        });
        let errors = crate::health::errors(&task.unit.name);
        if raw.is_empty() {
            task.health.was_read();
            crate::health::turn_ended(&task.unit.name, errors);
            continue;
        }
        let published = under_permit(super::decodes(), &mut stop, task.publish(raw, skips, next)).await;
        let Some((outcome, tally, kept)) = published else {
            return Exit::Stopped { next: Some(next), committed: commits.committed };
        };
        skips = kept;
        task.count(tally);
        if matches!(outcome, Outcome::Done { .. } | Outcome::Again { .. }) {
            crate::health::turn_ended(&task.unit.name, errors);
        }
        match &outcome {
            Outcome::Failed { .. } => {}
            // not read further: said by the unit once it lasts
            Outcome::Held { next: at, reason } => {
                if *at > next {
                    task.health.was_read();
                }
                task.health.failed(task.asked, reason);
            }
            _ => task.health.was_read(),
        }
        match outcome {
            // nothing moved: batches before the offset only, or one the log
            // took while the broker read. The broker answered at once: a
            // fetch again at once would come back the same, in a loop
            Outcome::Done { next: at } if at <= next => {
                let mut wait = Duration::from_millis(MAX_WAIT_MS as u64);
                if next < high_watermark {
                    let key = task.unit.offset_key(held.part);
                    task.say(&stopped_below(next, high_watermark, &key));
                    // each try brings a fetch at the cap: the pause grows,
                    // as a hold's does
                    wait = wait.max(hold);
                    hold = (hold * 2).min(PAUSE_MOST);
                }
                if pause(&mut stop, wait).await {
                    return Exit::Stopped { next: Some(next), committed: commits.committed };
                }
            }
            Outcome::Done { next: at } => {
                next = at;
                hold = PAUSE_FIRST;
            }
            Outcome::Again { next: at } => {
                next = at;
                skips.at_cap = true;
            }
            // the bus, or a batch whose offsets a log cannot have, not the
            // broker's connection: the share is not told (decision 8), since
            // another instance would read the same
            Outcome::Held { next: at, reason } => {
                next = at;
                task.say(&format!("holds at offset {at}: {reason}"));
                task.make_stream().await;
                if pause(&mut stop, hold).await {
                    return Exit::Stopped { next: Some(next), committed: commits.committed };
                }
                hold = (hold * 2).min(PAUSE_MOST);
            }
            Outcome::Failed { reason } => {
                task.fetch_failed(&format!("a fetch at offset {next} cannot be read: {reason}"));
                if task.wait(&mut stop).await {
                    return Exit::Stopped { next: Some(next), committed: commits.committed };
                }
            }
        }
    }
}

/// What a partition says while it cannot move: the broker answers from a
/// batch before `next` that it cannot read and dead-lettered, with nothing
/// after it in its segment, even at the frame cap (amendment B, rule 4). It
/// does not step past the batch by itself, so the line says how to go on.
fn stopped_below(next: i64, high_watermark: i64, key: &str) -> String {
    format!(
        "stopped at offset {next}, below its high watermark {high_watermark}: the broker answers from a batch before it, one it cannot read and dead-lettered, and sends nothing from {next} on, even at the largest fetch. The partition stays there. To go on, stop the unit, set {key} in {} to the first offset after that batch (the first offset of the partition's next segment on the broker), and start the unit again",
        vejas_connector::names::here().offsets
    )
}

/// A fetch error, and what to do of it when the response was too large.
fn hint(e: &KafkaError) -> String {
    let text = e.to_string();
    if text.contains("too large") || text.contains("Too large") {
        format!("{text}. The largest response a fetch reads is FETCH_MAX_BYTES plus VEJAS_KAFKA_DECODE_BYTES plus 1 MiB: a first batch past it could not be decoded within VEJAS_KAFKA_DECODE_BYTES either")
    } else {
        text
    }
}

/// Run `work` under a permit of `decodes`, the instance's bound on the
/// fetches that decode at once (rule 5); None when told to stop while it
/// waits for one.
async fn under_permit<T>(decodes: Arc<Semaphore>, stop: &mut watch::Receiver<bool>, work: impl Future<Output = T>) -> Option<T> {
    let permit = tokio::select! {
        biased;
        _ = stop.changed() => return None,
        permit = decodes.acquire_owned() => permit.expect("the decodes semaphore is never closed"),
    };
    let done = work.await;
    drop(permit);
    Some(done)
}

/// Wait `pause`, or until told to stop: true when told.
async fn pause(stop: &mut watch::Receiver<bool>, pause: Duration) -> bool {
    if *stop.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        _ = stop.changed() => true,
        _ = tokio::time::sleep(pause) => *stop.borrow(),
    }
}

/// Run `f` in the blocking pool: the bus and the lease module wait on a
/// runtime of their own, and are never called from async code (rule 1).
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T, String> {
    tokio::task::spawn_blocking(f).await.map_err(|e| e.to_string())
}

struct Task {
    unit: Arc<Unit>,
    held: Held,
    health: Arc<Health>,
    said: Option<Instant>,
    pause: Duration,
    /// When the request in hand, or the last one, was made.
    asked: Instant,
}

impl Task {
    fn say(&mut self, what: &str) {
        let now = Instant::now();
        if self.said.is_none_or(|said| now.duration_since(said) >= SAY_EVERY) {
            self.said = Some(now);
            eprintln!("[{}] kafka-in {}/{}: {what}", self.unit.name, self.unit.settings.topic, self.held.part);
        }
    }

    /// A fetch failed, or a request it needs (a connection to the leader, an
    /// offset): the share hears it, and gives the part up after three TTLs
    /// of nothing else, when another instance is there (rule 6).
    fn fetch_failed(&mut self, what: &str) {
        self.health.set(true);
        self.health.failed(self.asked, what);
        metrics::kafka(&self.unit.name, |k| k.fetch_errors += 1);
        self.say(what);
    }

    /// Wait the pause, which doubles up to 5 s while failures last.
    async fn wait(&mut self, stop: &mut watch::Receiver<bool>) -> bool {
        let stopped = pause(stop, self.pause).await;
        self.pause = (self.pause * 2).min(PAUSE_MOST);
        stopped
    }

    async fn read_commit(&self) -> Result<Commit, String> {
        let unit = self.unit.clone();
        let part = self.held.part;
        let written = blocking(move || unit.offsets.last_with(&unit.offset_key(part), log::HEADER)).await??;
        Ok(log::commit_of(written.as_ref().map(|(value, log)| (&value[..], log.as_deref()))))
    }

    /// Ask the broker for the log's name, never from a cache, until it
    /// answers: an error when it is another log than the run's, or when told
    /// to stop.
    async fn same_log(&mut self, stop: &mut watch::Receiver<bool>) -> Result<(), Exit> {
        loop {
            self.asked = Instant::now();
            let topic = &self.unit.settings.topic;
            let read = tokio::select! {
                biased;
                _ = stop.changed() => return Err(Exit::Stopped { next: None, committed: None }),
                read = tokio::time::timeout(FETCH_BOUND, self.unit.client.describe_topic(topic)) => read,
            };
            match read {
                Ok(Ok(Some(t))) => {
                    let now = Log::of(&t);
                    return match self.unit.log.other(&now) {
                        None => Ok(()),
                        Some(_) => Err(Exit::Changed(super::another_log(topic, &self.unit.log, &now))),
                    };
                }
                Ok(Ok(None)) => self.fetch_failed("the broker does not know the topic"),
                Ok(Err(e)) => {
                    if let Some(reason) = refused_login(&e) {
                        return Err(Exit::Refused(reason));
                    }
                    self.fetch_failed(&format!("the topic's metadata cannot be read: {e}"));
                }
                Err(_) => self.fetch_failed("the topic's metadata was not read within 30s"),
            }
            if self.wait(stop).await {
                return Err(Exit::Stopped { next: None, committed: None });
            }
        }
    }

    async fn commit(&self, next: i64) -> Fenced {
        let unit = self.unit.clone();
        let held = self.held;
        blocking(move || unit.commit(held, next)).await.unwrap_or_else(Fenced::Failed)
    }

    /// A client for the partition, tried again until it comes, or the unit
    /// stops it.
    async fn client(&mut self, stop: &mut watch::Receiver<bool>) -> Result<PartitionClient, Exit> {
        loop {
            self.asked = Instant::now();
            let unit = &self.unit;
            let made = tokio::select! {
                biased;
                _ = stop.changed() => return Err(Exit::Stopped { next: None, committed: None }),
                made = tokio::time::timeout(
                    FETCH_BOUND,
                    unit.client.partition_client(unit.settings.topic.clone(), self.held.part as i32, UnknownTopicHandling::Error),
                ) => made,
            };
            match made {
                Ok(Ok(client)) => return Ok(client),
                Ok(Err(e)) => {
                    if let Some(reason) = refused_login(&e) {
                        return Err(Exit::Refused(reason));
                    }
                    self.fetch_failed(&format!("no connection to its leader: {e}"));
                }
                Err(_) => self.fetch_failed("no connection to its leader within 30s"),
            }
            if self.wait(stop).await {
                return Err(Exit::Stopped { next: None, committed: None });
            }
        }
    }

    /// The partition's earliest or latest offset; None when told to stop.
    async fn offset(&mut self, client: &PartitionClient, at: OffsetAt, stop: &mut watch::Receiver<bool>) -> Result<Option<i64>, Exit> {
        loop {
            self.asked = Instant::now();
            let read = tokio::select! {
                biased;
                _ = stop.changed() => return Ok(None),
                read = tokio::time::timeout(FETCH_BOUND, client.get_offset(at)) => read,
            };
            match read {
                Ok(Ok(offset)) => return Ok(Some(offset)),
                Ok(Err(e)) => {
                    if let Some(reason) = refused_login(&e) {
                        return Err(Exit::Refused(reason));
                    }
                    self.fetch_failed(&format!("its {at:?} offset cannot be read: {e}"));
                }
                Err(_) => self.fetch_failed(&format!("its {at:?} offset was not read within 30s")),
            }
            if self.wait(stop).await {
                return Ok(None);
            }
        }
    }

    /// OFFSET_OUT_OF_RANGE at `next`: where the partition goes on, the
    /// records lost counted, and an event said.
    async fn out_of_range(&mut self, client: &PartitionClient, next: i64, stop: &mut watch::Receiver<bool>) -> Result<Option<i64>, Exit> {
        match self.same_log(stop).await {
            Ok(()) => {}
            Err(Exit::Stopped { .. }) => return Ok(None),
            Err(exit) => return Err(exit),
        }
        let Some(earliest) = self.offset(client, OffsetAt::Earliest, stop).await? else { return Ok(None) };
        let Some(latest) = self.offset(client, OffsetAt::Latest, stop).await? else { return Ok(None) };
        let (topic, part) = (&self.unit.settings.topic, self.held.part);
        let said = match restart(next, earliest, latest) {
            Restart::Lost { at, lost } => {
                metrics::kafka(&self.unit.name, |k| k.lost += lost);
                (at, format!("{topic}/{part}: offset {next} is gone, retention passed it. {lost} records lost at most; the partition restarts at its earliest offset, {at}"))
            }
            Restart::PastEnd { at } => (
                at,
                format!("{topic}/{part}: offset {next} is past the end of the log, {latest} (the topic was recreated, or its log truncated). The partition restarts at its earliest offset, {at}; no record is counted lost"),
            ),
            Restart::Again => return Ok(Some(next)),
        };
        eprintln!("[{}] kafka-in {}", self.unit.name, said.1);
        self.unit.host.hop(HopEvent { unit: &self.unit.name, subject: &self.unit.subject, error: Some(said.1), ..HopEvent::default() });
        Ok(Some(said.0))
    }

    /// A stream that is gone holds the partition: the one the runtime makes
    /// at its start is made again.
    async fn make_stream(&self) {
        let unit = self.unit.clone();
        let _ = blocking(move || crate::connectors::ensure_stream(&unit.bus, &unit.subj_root)).await;
    }

    async fn publish(&self, raw: RawFetch, mut skips: Skips, next: i64) -> (Outcome, Tally, Skips) {
        let unit = self.unit.clone();
        let part = self.held.part;
        blocking(move || {
            let mut out = BusOut {
                batch: unit.bus.batch_of_a_source(),
                js: unit.js.clone(),
                unit: unit.name.clone(),
                subject: unit.subject.clone(),
            };
            let fetch = Fetch {
                mapping: super::mapping::Mapping {
                    unit: &unit.name,
                    place: &unit.place,
                    topic: &unit.settings.topic,
                    partition: part as i32,
                    time_field: unit.settings.time_field.as_deref(),
                },
                subject: &unit.subject,
                host: unit.host.as_ref(),
                decode_bytes: unit.decode_bytes,
            };
            let mut tally = Tally::default();
            let outcome = fetch.run(raw, &mut out, &mut tally, &mut skips);
            (outcome, tally, skips)
        })
        .await
        .unwrap_or_else(|e| (Outcome::Held { next, reason: format!("the publish stopped: {e}") }, Tally::default(), Skips::default()))
    }

    fn count(&self, t: Tally) {
        if t == Tally::default() {
            return;
        }
        metrics::kafka(&self.unit.name, |k| {
            k.records_in += t.records;
            k.bytes_in += t.bytes;
            k.refused += t.refused;
            k.duplicates += t.duplicates;
            k.batches_refused += t.batches_refused;
            k.out_of_order += t.out_of_order;
            k.lost += t.lost;
            k.outside_log += t.outside_log;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_partition_not_read_for_10_s_is_said_until_it_is_read() {
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let parts = [Health::default(), Health::default(), Health::default()];
        let said = |now| not_read(parts.iter().enumerate().rev().map(|(n, h)| (n as u32, h)), now);
        parts[1].failed(at(0), "no leader");
        assert_eq!(said(at(9)), None);
        assert_eq!(said(at(10)), Some("partition 1 is not read: no leader".into()));
        // the latest words, since the first failure
        parts[1].failed(at(11), "no connection");
        assert_eq!(said(at(11)), Some("partition 1 is not read: no connection".into()));
        parts[0].failed(at(2), "refused");
        parts[2].failed(at(2), "refused");
        assert_eq!(said(at(12)), Some("partition 0 is not read: refused (and 2 more)".into()));
        parts[0].was_read();
        parts[2].was_read();
        assert_eq!(said(at(12)), Some("partition 1 is not read: no connection".into()));
        parts[1].was_read();
        assert_eq!(said(at(60)), None);
    }

    #[test]
    fn commits_that_fail_for_60_s_are_said_until_one_is_written() {
        // 2027-01-02T19:05:00Z
        const STAMP: u64 = 1_798_916_700;
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let parts = [Health::default(), Health::default(), Health::default()];
        let said = |now| not_committed(parts.iter().enumerate().rev().map(|(n, h)| (n as u32, h)), now);
        let one = |why: &str| Some(format!("the offset of partition 1 is not committed since 2027-01-02T19:05:00Z: {why}"));
        parts[1].commit_failed(at(0), STAMP, "no answer");
        assert_eq!(said(at(59)), None);
        assert_eq!(said(at(60)), one("no answer"));
        // the latest words, since the first failure
        parts[1].commit_failed(at(61), STAMP + 61, "not allowed");
        assert_eq!(said(at(61)), one("not allowed"));
        parts[2].commit_failed(at(3), STAMP + 3, "not allowed");
        assert_eq!(said(at(62)), one("not allowed"), "partition 2 has not failed for 60 s");
        assert_eq!(said(at(63)), one("not allowed").map(|said| said + " (and 1 more)"));
        parts[1].committed();
        assert_eq!(said(at(63)), Some("the offset of partition 2 is not committed since 2027-01-02T19:05:03Z: not allowed".into()));
        parts[2].committed();
        assert_eq!(said(at(200)), None);
        // it fails again: 60 s from there
        parts[1].commit_failed(at(200), STAMP + 200, "no answer");
        assert_eq!(said(at(259)), None);
    }

    #[test]
    fn an_offset_out_of_range_restarts_at_the_earliest() {
        // retention passed it: lost, counted
        assert_eq!(restart(100, 112, 500), Restart::Lost { at: 112, lost: 12 });
        // past the end, after a topic recreated: nothing lost
        assert_eq!(restart(900, 0, 40), Restart::PastEnd { at: 0 });
        assert_eq!(restart(41, 3, 40), Restart::PastEnd { at: 3 });
        // within the log again
        assert_eq!(restart(40, 3, 40), Restart::Again);
        assert_eq!(restart(3, 3, 40), Restart::Again);
    }

    // START decides at the first start only, for the partitions the topic
    // had then, at the offsets resolved then (decision 4).
    #[test]
    fn start_decides_for_the_first_partitions_only() {
        let latest = FirstStart { parts: 3, latest: [(0, 40), (1, 7), (2, 0)].into() };
        assert_eq!(start(Some(12), 0, &latest), Start::At(12));
        assert_eq!(start(None, 0, &latest), Start::At(40));
        assert_eq!(start(None, 2, &latest), Start::At(0));
        // a partition added later starts at its earliest
        assert_eq!(start(None, 3, &latest), Start::Earliest);
        let earliest = FirstStart { parts: 3, latest: Default::default() };
        assert_eq!(start(None, 1, &earliest), Start::Earliest);
        assert_eq!(start(Some(5), 1, &earliest), Start::At(5));
    }

    // Decision 3: at most once a second, and only when `next` moved.
    #[test]
    fn a_commit_is_due_once_a_second_when_next_moved() {
        let t0 = Instant::now();
        let mut c = Commits::new(None);
        assert!(c.due(5, t0), "the first commit at once");
        c.tried(t0, Some(5));
        assert!(!c.due(5, t0 + Duration::from_secs(9)), "nothing moved");
        assert!(!c.due(6, t0 + Duration::from_millis(999)));
        assert!(c.due(6, t0 + COMMIT_EVERY));
        // a failed try waits its second too
        c.tried(t0 + COMMIT_EVERY, None);
        assert_eq!(c.committed, Some(5));
        assert!(!c.due(6, t0 + COMMIT_EVERY + Duration::from_millis(10)));
        assert!(c.due(6, t0 + 2 * COMMIT_EVERY));
    }

    // Rule 2: no commit after a lost lease.
    #[test]
    fn no_commit_follows_a_fence_that_failed() {
        let mut put = 0;
        assert_eq!(fence_then_put(|| false, || { put += 1; Ok(()) }), Fenced::Lost);
        assert_eq!(put, 0);
        assert_eq!(fence_then_put(|| true, || { put += 1; Ok(()) }), Fenced::Committed);
        assert_eq!(put, 1);
        assert_eq!(fence_then_put(|| true, || Err("down".into())), Fenced::Failed("down".into()));
    }

    // Rule 5: the fetches that decode at once, across the partitions and
    // the units of an instance, are the permits of one semaphore.
    #[tokio::test(flavor = "current_thread")]
    async fn no_more_fetches_decode_at_once_than_the_permits() {
        use std::sync::atomic::AtomicUsize;
        let decodes = Arc::new(Semaphore::new(2));
        let (inside, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (_tell, stop) = watch::channel(false);
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let (decodes, inside, most, mut stop) = (decodes.clone(), inside.clone(), most.clone(), stop.clone());
            tasks.push(tokio::spawn(async move {
                under_permit(decodes, &mut stop, async {
                    most.fetch_max(inside.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    inside.fetch_sub(1, Ordering::SeqCst);
                })
                .await
            }));
        }
        for task in tasks {
            assert_eq!(task.await.unwrap(), Some(()));
        }
        assert_eq!(most.load(Ordering::SeqCst), 2);
        // told to stop while it waits for a permit: it stops waiting
        let all = decodes.clone().acquire_many_owned(2).await.unwrap();
        let (tell, mut stop) = watch::channel(false);
        let waiting = tokio::spawn(async move { under_permit(decodes, &mut stop, async {}).await });
        tell.send(true).unwrap();
        assert_eq!(waiting.await.unwrap(), None);
        drop(all);
    }

    // The broker refused the login: the unit stops. A failure on the way
    // there, a token that could not be fetched, may clear.
    #[test]
    fn a_refused_login_is_told_from_a_failure_that_may_clear() {
        use rskafka::{ConnectionError, SaslError};
        let refused = KafkaError::Connection(ConnectionError::SaslFailed(SaslError::Mechanism("the server's proof is wrong".into())));
        assert_eq!(refused_login(&refused).as_deref(), Some("Sasl handshake failed: SASL exchange failed: the server's proof is wrong"));
        let callback = KafkaError::Connection(ConnectionError::SaslFailed(SaslError::Callback("the token endpoint is down".into())));
        assert_eq!(refused_login(&callback), None);
    }

    // Rule 3: the fetch waits well under a fifth of the lease TTL.
    #[test]
    fn a_fetch_waits_half_a_second() {
        assert_eq!(MAX_WAIT_MS, 500);
        assert!(Duration::from_millis(MAX_WAIT_MS as u64) * 5 < Duration::from_secs(10));
    }

    // Rule 4's known limit: a batch it cannot read ends its segment and
    // claims offsets past it, so the broker answers from it for every offset
    // the claim covers (the review of #96, L3). The partition does not step
    // past it; its line says it stopped, and names the key to move.
    #[test]
    fn a_partition_stopped_below_its_high_watermark_says_how_to_go_on() {
        let said = stopped_below(3, 9, "kafka.connector=3Aseg_in.orders.0");
        assert!(said.starts_with("stopped at offset 3, below its high watermark 9: "), "{said}");
        assert!(said.contains("The partition stays there."), "{said}");
        assert!(
            said.contains("stop the unit, set kafka.connector=3Aseg_in.orders.0 in VEJAS_OFFSETS to the first offset after that batch"),
            "{said}"
        );
        assert!(said.ends_with("and start the unit again"), "{said}");
    }
}
