//! What one run of VejasScript may spend. An agent's code runs in the
//! runtime: in a time travel, a canary or a preview, and once a person
//! approves it, live. Without a bound, one run could stop the runtime and
//! every flow with it: a stack that overflows aborts the process, and so does
//! an allocation that fails. Each run has a budget, live and shadow alike,
//! and stops with an error that names the budget it went past:
//!
//! - steps: an expression evaluated or a statement run is a step, and so is
//!   each KiB the run allocates, or walks where it is without a copy, so that
//!   a run that copies or compares a lot stops as soon as one that loops
//!   ([`STEPS`]);
//! - memory: what the run holds at once, as the allocator counts it on the
//!   run's thread, with the JSON its emits are sent as ([`MEMORY`]);
//! - one value: a text, a list or a doc an expression builds, and the JSON
//!   of one emit or response ([`VALUE`]), checked before it is built, since
//!   an allocation that fails aborts;
//! - depth: how deep a value nests ([`VALUE_DEPTH`]), each level a frame of
//!   the code that copies, compares or writes it;
//! - stack: what the expressions, blocks and invoked services a run is in
//!   take of its thread's stack ([`STACK`]), each a frame.
//!
//! Two bounds are the deployment's. A live run has a time (`VEJAS_RUN_SECS`,
//! [`run_time`]), looked at before each call that waits and nowhere else: a
//! call that is out is bounded by its own timeout. And what the runs of the
//! process hold together has a bound (`VEJAS_RUNS_MAX_BYTES`, [`Pool`]): each
//! run adds what it holds, a MiB at a time, and gives it back as it ends.
//!
//! Code itself nests at most `vjs::CODE_DEPTH` levels, refused as it is read.
//! A failed run takes its usual path: a live message goes to the dead
//! letters as any failed run's does, and a shadow run shows the error.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::OnceLock;
use std::time::Duration;

/// The steps one run may take. The runs of the repository's tests, golden
/// cases and e2e flows take 2,200 at most.
pub const STEPS: u64 = 10_000_000;
/// The bytes one run may hold at once. Those runs hold 0.5 MiB at most.
pub const MEMORY: usize = 256 << 20;
/// The bytes of one value an expression builds, or of the JSON of one emit or
/// response: sixteen times the bus's largest message by default.
pub const VALUE: usize = 16 << 20;
/// How deep a value an expression builds may nest, lists and docs: as deep
/// as a JSON event may (`serde_json` reads 128 levels at most).
pub const VALUE_DEPTH: usize = 128;
/// The stack a run may take from where it starts: the expressions, blocks and
/// services it is in, each a frame. A thread that runs code has 2 MiB, and
/// takes less than 100 KiB before a run starts; what a run does past its last
/// check stays within the rest, the read of a service it invokes for the
/// first time included. A build with optimisations goes about 400 levels deep
/// in it, and one without about 45; the repository's flows go 8 deep.
pub const STACK: usize = 512 << 10;

/// The step a run's bytes are added to the process's count by: a run that
/// holds less adds nothing.
const SHARED_STEP: usize = 1 << 20;

/// What the runs of the process hold together, and the most they may.
pub struct Pool {
    held: AtomicUsize,
    max: OnceLock<usize>,
    /// The runs refused for want of room in it.
    refused: AtomicU64,
}

/// The one of the process.
static RUNS: Pool = Pool::new();

impl Pool {
    const fn new() -> Pool {
        Pool { held: AtomicUsize::new(0), max: OnceLock::new(), refused: AtomicU64::new(0) }
    }

    fn max(&self) -> usize {
        *self.max.get_or_init(|| from_env("VEJAS_RUNS_MAX_BYTES", 1 << 30))
    }

    /// `more` bytes for one run, or none of them when they go past the most.
    fn take(&self, more: usize) -> bool {
        let max = self.max();
        self.held.fetch_update(Relaxed, Relaxed, |held| held.checked_add(more).filter(|&sum| sum <= max)).is_ok()
    }

    fn give(&self, less: usize) {
        self.held.fetch_sub(less, Relaxed);
    }
}

/// What the runs hold together now, for the gauge `vejas_runs_held_bytes`.
pub fn runs_held() -> usize {
    RUNS.held.load(Relaxed)
}

/// The runs refused for what the runs hold together, for the counter
/// `vejas_runs_refused_total`.
pub fn runs_refused() -> u64 {
    RUNS.refused.load(Relaxed)
}

/// How long a message waits to come back when its run found no room, at its
/// delivery `delivered`: 1 s, then twice as long each time, up to 30 s.
pub fn crowded_pause(delivered: i64) -> Duration {
    Duration::from_secs((1u64 << (delivered - 1).clamp(0, 5)).min(30))
}

/// The time a live run has (`VEJAS_RUN_SECS`, 300 by default).
pub fn run_time() -> Duration {
    static SECS: OnceLock<usize> = OnceLock::new();
    Duration::from_secs(*SECS.get_or_init(|| from_env("VEJAS_RUN_SECS", 300)) as u64)
}

/// A setting that is a whole number above 0, or `default`.
fn from_env(name: &str, default: usize) -> usize {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok()).filter(|&n| n > 0).unwrap_or(default)
}

thread_local! {
    static CROWDED: Cell<bool> = const { Cell::new(false) };
}

/// Whether the last run on this thread was refused for what the runs hold
/// together: it may pass when there is room, so its caller tries it again.
/// A run that holds more than the whole bound is not: no room would do.
pub fn crowded() -> bool {
    CROWDED.try_with(Cell::get).unwrap_or(false)
}

/// A run, or a call that may make one, starts: nothing was refused yet.
pub fn not_crowded() {
    let _ = CROWDED.try_with(|crowded| crowded.set(false));
}

pub fn steps_error(max: u64) -> String {
    format!(
        "the run went past its budget of {max} steps: each expression and statement is a step, \
         and so is each KiB the run allocates or walks"
    )
}

pub fn memory_error() -> String {
    format!(
        "the run went past its memory budget: a run holds at most {} MiB at once, the JSON of \
         its emits included",
        MEMORY >> 20
    )
}

pub fn value_error() -> String {
    format!(
        "a value went past its size budget: a text, a list or a doc an expression builds, and the \
         JSON of an emit or a response, take at most {} MiB",
        VALUE >> 20
    )
}

pub fn value_depth_error() -> String {
    format!("a value went past its depth budget: lists and docs nest at most {VALUE_DEPTH} levels")
}

pub fn stack_error() -> String {
    format!(
        "the run went past its stack budget: the expressions, blocks and invoked services it is \
         in take at most {} KiB of stack",
        STACK >> 10
    )
}

/// The count a run adds what it holds to: the process's.
#[cfg(not(test))]
fn pool() -> &'static Pool {
    &RUNS
}

#[cfg(test)]
thread_local! {
    static OF_A_TEST: Cell<Option<&'static Pool>> = const { Cell::new(None) };
}

#[cfg(test)]
fn pool() -> &'static Pool {
    OF_A_TEST.get().unwrap_or(&RUNS)
}

/// Run `f` while others hold all but `left` bytes of a bound of 4 MiB, which
/// the runs of this thread share in the place of the process's.
#[cfg(test)]
pub fn crowded_while<T>(left: usize, f: impl FnOnce() -> T) -> T {
    let pool: &'static Pool = Box::leak(Box::new(Pool::new()));
    let _ = pool.max.set(4 << 20);
    pool.held.store((4 << 20) - left, Relaxed);
    OF_A_TEST.set(Some(pool));
    let out = f();
    OF_A_TEST.set(None);
    out
}

/// Where this thread's stack is now: the address of a local. A stack grows
/// down, so what a run took is where it started less where it is.
#[inline(never)]
fn stack_here() -> usize {
    let here = 0u8;
    std::hint::black_box(&here) as *const u8 as usize
}

/// What one thread allocated: what it holds now (what it allocated less what
/// it freed, a value it took from another thread freed here included), the
/// most it held, and all it ever allocated.
#[derive(Clone, Copy)]
struct Counts {
    held: isize,
    peak: isize,
    taken: u64,
}

thread_local! {
    static COUNTS: Cell<Counts> = const { Cell::new(Counts { held: 0, peak: 0, taken: 0 }) };
}

fn count(more: usize, less: usize) {
    // a const thread local with nothing to drop lives as long as its thread;
    // `try_with` keeps a thread being torn down from failing all the same
    let _ = COUNTS.try_with(|counts| {
        let mut n = counts.get();
        // a layout's size fits an isize
        n.held = n.held.wrapping_add(more as isize).wrapping_sub(less as isize);
        n.peak = n.peak.max(n.held);
        n.taken = n.taken.wrapping_add(more as u64);
        counts.set(n);
    });
}

fn counts() -> Counts {
    COUNTS.try_with(Cell::get).unwrap_or(Counts { held: 0, peak: 0, taken: 0 })
}

/// The system's allocator, counting on each thread what it allocates and
/// frees.
struct Counting;

// SAFETY: each call is the system allocator's, with the same arguments; the
// count allocates nothing and never unwinds
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            count(layout.size(), 0);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            count(layout.size(), 0);
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) };
        count(0, layout.size());
    }

    unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, layout, new_size) };
        if !q.is_null() {
            count(new_size, layout.size());
        }
        q
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// Run `f`, and give what it returned, what this thread holds after it above
/// what it held before, and the most it held while `f` ran, above the same.
#[cfg(test)]
pub fn held_while<T>(f: impl FnOnce() -> T) -> (T, isize, usize) {
    let before = counts().held;
    let _ = COUNTS.try_with(|counts| {
        let mut n = counts.get();
        n.peak = n.held;
        counts.set(n);
    });
    let out = f();
    let after = counts();
    (out, after.held - before, usize::try_from(after.peak - before).unwrap_or(0))
}

/// The most this thread held at once since it started, in bytes.
pub fn peak() -> usize {
    usize::try_from(counts().peak).unwrap_or(0)
}

/// One run's budget as it spends it, on the thread that runs it.
pub struct Meter {
    held_at: isize,
    taken_at: u64,
    stack_at: usize,
    steps: u64,
    /// The bytes the run walked where they are, without a copy: a text it
    /// compared, a list it searched.
    walked: u64,
    max: u64,
    /// The bytes of JSON the run's emits are sent as.
    emitted: usize,
    /// Whether the run went past its budget: a `catch` does not take that.
    over: bool,
    /// What the run added to `pool`, in whole steps of [`SHARED_STEP`].
    shared: usize,
    pool: &'static Pool,
}

impl Drop for Meter {
    fn drop(&mut self) {
        self.release();
    }
}

impl Meter {
    /// A run that may take `max` steps starts now, on this thread.
    pub fn start(max: u64) -> Meter {
        let now = counts();
        Meter {
            held_at: now.held,
            taken_at: now.taken,
            stack_at: stack_here(),
            steps: 0,
            walked: 0,
            max,
            emitted: 0,
            over: false,
            shared: 0,
            pool: pool(),
        }
    }

    /// The run ended: what it added to the process's count is given back.
    #[inline]
    pub fn release(&mut self) {
        if self.shared > 0 {
            self.pool.give(std::mem::take(&mut self.shared));
        }
    }

    /// The process's count follows the run's `held`: refused when more would
    /// take what the runs hold together past its bound.
    #[inline]
    fn share(&mut self, held: usize) -> Result<(), String> {
        let step = held & !(SHARED_STEP - 1);
        if step == self.shared {
            return Ok(());
        }
        self.reshare(step)
    }

    #[cold]
    fn reshare(&mut self, step: usize) -> Result<(), String> {
        if step < self.shared {
            self.pool.give(self.shared - step);
        } else if !self.pool.take(step - self.shared) {
            return Err(self.turned_away(step));
        }
        self.shared = step;
        Ok(())
    }

    /// Why the pool did not take a run that would hold `step` bytes. Past the
    /// whole bound, the failure is the run's own, as one past its budget: no
    /// later try changes it. Else the others hold the room.
    fn turned_away(&mut self, step: usize) -> String {
        let max = self.pool.max();
        if step > max {
            return self.refuse(format!(
                "a run holds more than VEJAS_RUNS_MAX_BYTES ({} MiB), the most the runs may hold together",
                max >> 20
            ));
        }
        self.pool.refused.fetch_add(1, Relaxed);
        let _ = CROWDED.try_with(|crowded| crowded.set(true));
        self.refuse(format!(
            "the runs hold {} MiB together, the most they may (VEJAS_RUNS_MAX_BYTES): this run \
             stops here, and may pass when there is room",
            max >> 20
        ))
    }

    /// Whether the run went past its budget. It ends: a `catch` does not
    /// take that error, and any step after it would be refused as well.
    pub fn over(&self) -> bool {
        self.over
    }

    /// The run went past its budget, for `why`.
    pub fn refuse(&mut self, why: String) -> String {
        self.over = true;
        note();
        why
    }

    /// The steps the run took: those it made, and the KiB it allocated or
    /// walked.
    pub fn spent(&self) -> u64 {
        self.spent_at(counts())
    }

    fn spent_at(&self, now: Counts) -> u64 {
        let bytes = now.taken.wrapping_sub(self.taken_at).saturating_add(self.walked);
        self.steps.saturating_add(bytes / 1024)
    }

    /// What the run holds, above what its thread held when it started, with
    /// the JSON of its emits.
    fn held_at(&self, now: Counts) -> usize {
        let held = usize::try_from(now.held.wrapping_sub(self.held_at)).unwrap_or(0);
        held.saturating_add(self.emitted)
    }

    /// One step, refused past the budget of steps or of memory.
    pub fn tick(&mut self) -> Result<(), String> {
        self.steps += 1;
        let now = counts();
        if self.spent_at(now) > self.max {
            return Err(self.refuse(steps_error(self.max)));
        }
        let held = self.held_at(now);
        if held > MEMORY {
            return Err(self.refuse(memory_error()));
        }
        self.share(held)
    }

    /// `bytes` the run walks, too few to be looked at here: the next step
    /// counts them.
    pub fn charge(&mut self, bytes: usize) {
        self.walked = self.walked.saturating_add(bytes as u64);
    }

    /// `bytes` the run walks where they are, without copying them: a step
    /// for each KiB, as an allocation takes, refused past the budget of
    /// steps. An operation that knows what it walks says so before it walks.
    pub fn walk(&mut self, bytes: usize) -> Result<(), String> {
        self.walked = self.walked.saturating_add(bytes as u64);
        if self.spent_at(counts()) > self.max {
            return Err(self.refuse(steps_error(self.max)));
        }
        Ok(())
    }

    /// One level deeper in the run: refused when the run takes more of the
    /// stack than its budget.
    pub fn deeper(&mut self) -> Result<(), String> {
        if self.stack_at.saturating_sub(stack_here()) > STACK {
            return Err(self.refuse(stack_error()));
        }
        Ok(())
    }

    /// Whether a value of `bytes` may be built: refused past the budget of
    /// one value. What the run holds is checked at its next step, so it goes
    /// past its memory by one value at most.
    pub fn room(&mut self, bytes: usize) -> Result<(), String> {
        if bytes > VALUE {
            return Err(self.refuse(value_error()));
        }
        Ok(())
    }

    /// A value an expression built: refused when it takes more than one
    /// value may, or nests deeper.
    pub fn built(&mut self, v: &serde_json::Value) -> Result<(), String> {
        let (bytes, depth) = measure(v, VALUE);
        self.within(bytes, depth)
    }

    /// A value built that takes `bytes` and nests `depth` levels, as
    /// [`measure`] counts them: refused as [`Meter::built`] refuses it.
    pub fn within(&mut self, bytes: usize, depth: usize) -> Result<(), String> {
        if depth > VALUE_DEPTH {
            return Err(self.refuse(value_depth_error()));
        }
        if bytes > VALUE {
            return Err(self.refuse(value_error()));
        }
        Ok(())
    }

    /// `v` put `levels` deep in a value: refused when that nests deeper than
    /// a value may.
    pub fn nests(&mut self, levels: usize, v: &serde_json::Value) -> Result<(), String> {
        self.nested(levels + measure(v, usize::MAX).1)
    }

    /// A value that nests `depth` levels from its variable on: refused past
    /// the depth a value may take.
    pub fn nested(&mut self, depth: usize) -> Result<(), String> {
        if depth > VALUE_DEPTH {
            return Err(self.refuse(value_depth_error()));
        }
        Ok(())
    }

    /// The bytes of `v` as JSON: refused past the budget of one value.
    pub fn json(&mut self, v: &serde_json::Value) -> Result<usize, String> {
        let (bytes, pieces) = json_count(v, VALUE).ok_or_else(|| self.refuse(value_error()))?;
        // the value is written to be counted, which walks it
        self.walk(written(bytes, pieces))?;
        Ok(bytes)
    }

    /// `v` as JSON, as a text the run builds.
    pub fn json_text(&mut self, v: &serde_json::Value) -> Result<String, String> {
        let (len, pieces) = json_count(v, VALUE).ok_or_else(|| self.refuse(value_error()))?;
        // written once to be counted, and once more to be made
        self.walk(written(len, pieces).saturating_mul(2))?;
        self.room(len)?;
        let mut out = Vec::with_capacity(len);
        serde_json::to_writer(&mut out, v).map_err(|e| e.to_string())?;
        String::from_utf8(out).map_err(|e| e.to_string())
    }

    /// An emit of `payload`: the run holds its JSON until it is sent.
    pub fn emit(&mut self, payload: &serde_json::Value) -> Result<(), String> {
        let json = self.json(payload)?;
        self.emitted = self.emitted.saturating_add(json);
        let held = self.held_at(counts());
        if held > MEMORY {
            return Err(self.refuse(memory_error()));
        }
        self.share(held)
    }
}

/// The budget the runs of one call share: a time travel or a replay runs
/// each event twice. Each run has its own budget, whole; the call starts no
/// event once its runs took [`STEPS`] between them, so that it holds a
/// request slot a bounded time. A call runs to its end when its client goes
/// away, and this bounds that too.
#[derive(Default)]
pub struct Call {
    spent: u64,
    /// The time its runs took, where its caller says it.
    ran: Duration,
}

/// The time the runs of one call have together (a time travel, a replay).
pub const CALL_TIME: Duration = Duration::from_secs(30);

impl Call {
    /// What a run of the call took.
    pub fn spend(&mut self, steps: u64) {
        self.spent = self.spent.saturating_add(steps);
    }

    /// The time runs of the call took.
    pub fn ran(&mut self, time: Duration) {
        self.ran = self.ran.saturating_add(time);
    }

    /// Why the call runs no more events, if it does not.
    pub fn over(&self) -> Option<String> {
        let why = if self.spent >= STEPS {
            format!("the runs of one call share a budget of {STEPS} steps, and those before took it")
        } else if self.ran >= CALL_TIME {
            format!("the runs of one call have {} s together, and those before took them", CALL_TIME.as_secs())
        } else {
            return None;
        };
        note();
        Some(why)
    }
}

thread_local! {
    static NOTED: Cell<bool> = const { Cell::new(false) };
}

/// A bound stopped something on this thread: a run past its budget, a call
/// past its steps, or code past its size or its depth. The agent's trace
/// says so of the call it was in (ADR-0045 point 7).
pub fn note() {
    let _ = NOTED.try_with(|noted| noted.set(true));
}

/// Whether a bound stopped something on this thread since this was last
/// asked.
pub fn noted() -> bool {
    NOTED.try_with(|noted| noted.replace(false)).unwrap_or(false)
}

/// The JSON a call shows of its runs, at most: a time travel's or a replay's
/// results. A result that would take it past is shown by its sequence and
/// whether it changed. The canaries keep as much of their results between
/// them, a stopped canary's going first when room is needed. A result is
/// kept as that text once it is masked, so the bound is what they hold.
pub const SHOWN: usize = 64 << 20;

/// Bytes, counted as `serde_json` writes them, refused past a bound: what a
/// value takes as JSON, known without writing it. It counts the pieces it
/// is written in as well: a mark, a number, a text.
struct Count {
    n: usize,
    max: usize,
    pieces: usize,
}

impl std::io::Write for Count {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.n += buf.len();
        self.pieces += 1;
        if self.n > self.max {
            return Err(std::io::Error::other("past the bound"));
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The bytes of `v` as JSON, None past `max`. It allocates nothing.
pub fn json_len(v: &serde_json::Value, max: usize) -> Option<usize> {
    json_count(v, max).map(|(bytes, _)| bytes)
}

/// The bytes of `v` as JSON and the pieces `serde_json` writes it in, None
/// past `max` bytes.
fn json_count(v: &serde_json::Value, max: usize) -> Option<(usize, usize)> {
    let mut count = Count { n: 0, max, pieces: 0 };
    serde_json::to_writer(&mut count, v).ok().map(|()| (count.n, count.pieces))
}

/// What writing a value as JSON walks, as [`Meter::walk`] counts it: each
/// byte twice, and the place of a value in a list for each piece, since a
/// number is formatted and each mark is written on its own. Measured in
/// release: 0.6 ns a byte of a text, 14 to 18 ns a piece in a list of
/// numbers, where a walk takes about 0.5 ns a byte.
fn written(bytes: usize, pieces: usize) -> usize {
    const SLOT: usize = std::mem::size_of::<serde_json::Value>();
    bytes.saturating_mul(2).saturating_add(pieces.saturating_mul(SLOT))
}

/// The first `max` bytes at most of `v` as JSON, cut where a character
/// ends, and whether it was cut: what an error shows of a value.
pub fn json_head(v: &serde_json::Value, max: usize) -> (String, bool) {
    struct Head {
        out: Vec<u8>,
        max: usize,
    }
    impl std::io::Write for Head {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let room = self.max - self.out.len();
            if buf.len() > room {
                self.out.extend_from_slice(&buf[..room]);
                return Err(std::io::Error::other("past the bound"));
            }
            self.out.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut head = Head { out: Vec::new(), max };
    let cut = serde_json::to_writer(&mut head, v).is_err();
    let whole = std::str::from_utf8(&head.out).map_or_else(|e| e.valid_up_to(), str::len);
    head.out.truncate(whole);
    (String::from_utf8(head.out).unwrap_or_default(), cut)
}

#[cfg(test)]
thread_local! {
    static WALKED: Cell<u64> = const { Cell::new(0) };
}

/// The values [`measure`] walked on this thread: what a run measured, for
/// the tests.
#[cfg(test)]
pub fn walked() -> u64 {
    WALKED.with(Cell::get)
}

/// What two lists take put end to end, as [`measure`] counts the list they
/// make, with the first one's measure `known`: the second is measured only
/// as far as the walk of the list they make would go past the first. It
/// gives what `measure` gives of that list, so that a list that grows by
/// its end is measured by what it takes on.
pub fn end_to_end(known: (usize, usize), more: &serde_json::Value, max: usize) -> (usize, usize) {
    let (bytes, depth) = known;
    if bytes > max || depth > VALUE_DEPTH {
        // the walk stops in the first list
        return known;
    }
    let (more_bytes, more_depth) = measure(more, max - bytes);
    (bytes + more_bytes, depth.max(more_depth))
}

/// What a value an expression builds takes, as the budget counts it: its
/// bytes, a text's own and an item's or a key's place, and how deep it nests.
/// It stops counting past `max` bytes or [`VALUE_DEPTH`] levels, so that it
/// goes no deeper than the bound into a value that came from elsewhere.
pub fn measure(v: &serde_json::Value, max: usize) -> (usize, usize) {
    fn walk(v: &serde_json::Value, max: usize, depth: usize, bytes: &mut usize) -> usize {
        use serde_json::Value;
        const SLOT: usize = std::mem::size_of::<Value>();
        #[cfg(test)]
        WALKED.with(|walked| walked.set(walked.get() + 1));
        if depth > VALUE_DEPTH || *bytes > max {
            return depth;
        }
        match v {
            Value::String(s) => {
                *bytes += s.len();
                depth
            }
            Value::Array(items) => {
                let mut deepest = depth + 1;
                for item in items {
                    *bytes += SLOT;
                    deepest = deepest.max(walk(item, max, depth + 1, bytes));
                    if deepest > VALUE_DEPTH || *bytes > max {
                        break;
                    }
                }
                deepest
            }
            Value::Object(map) => {
                let mut deepest = depth + 1;
                for (key, item) in map {
                    *bytes += SLOT + std::mem::size_of::<String>() + key.len();
                    deepest = deepest.max(walk(item, max, depth + 1, bytes));
                    if deepest > VALUE_DEPTH || *bytes > max {
                        break;
                    }
                }
                deepest
            }
            _ => depth,
        }
    }
    let mut bytes = 0;
    let depth = walk(v, max, 0, &mut bytes);
    (bytes, depth)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_allocator_counts_what_a_thread_holds_and_frees() {
        let (kept, held, peak) = held_while(|| {
            let big = vec![0u8; 1 << 20];
            drop(big);
            vec![1u8; 4096]
        });
        assert_eq!(kept.len(), 4096);
        assert!((4096..1 << 20).contains(&held), "held {held}");
        assert!(peak >= 1 << 20, "peak {peak}");
    }

    #[test]
    fn a_meter_refuses_past_its_steps_and_counts_a_kib_as_one() {
        let mut meter = Meter::start(10);
        for _ in 0..10 {
            meter.tick().unwrap();
        }
        assert_eq!(meter.tick().unwrap_err(), steps_error(10));
        let mut meter = Meter::start(100);
        let bytes = vec![0u8; 200 * 1024];
        assert_eq!(meter.tick().unwrap_err(), steps_error(100), "{} KiB allocated", bytes.len() / 1024);
    }

    #[test]
    fn a_meter_refuses_past_its_memory() {
        let mut meter = Meter::start(u64::MAX);
        // zeroed, so that the pages are not touched
        let held = vec![0u8; MEMORY + 1];
        assert_eq!(meter.tick().unwrap_err(), memory_error());
        assert!(meter.over(), "a refusal ends the run");
        drop(held);
        let mut meter = Meter::start(u64::MAX);
        meter.tick().unwrap();
        assert!(!meter.over());
        assert_eq!(meter.room(VALUE + 1).unwrap_err(), value_error());
        let mut meter = Meter::start(u64::MAX);
        meter.room(VALUE).unwrap();
        // a payload whose JSON is VALUE bytes: a string of VALUE - 2 and its quotes
        let payload = serde_json::Value::String("x".repeat(VALUE - 2));
        let over = serde_json::Value::String("x".repeat(VALUE - 1));
        assert_eq!(meter.emit(&over).unwrap_err(), value_error());
        let mut meter = Meter::start(u64::MAX);
        let mut emits = 0;
        let refused = loop {
            match meter.emit(&payload) {
                Ok(()) => emits += 1,
                Err(e) => break e,
            }
        };
        assert_eq!(refused, memory_error(), "the emits' JSON counts as held");
        assert!(emits >= MEMORY / VALUE - 2, "{emits} emits");
    }

    #[test]
    fn what_runs_hold_together_is_bounded_and_given_back() {
        static SMALL: Pool = Pool::new();
        SMALL.max.set(3 * SHARED_STEP).unwrap();
        let run = || {
            let mut meter = Meter::start(STEPS);
            meter.pool = &SMALL;
            meter
        };
        let held = || SMALL.held.load(Relaxed);
        not_crowded();
        let mut first = run();
        let value = vec![0u8; 2 * SHARED_STEP];
        first.tick().unwrap();
        assert_eq!(held(), 2 * SHARED_STEP);
        assert!(!crowded());
        let mut second = run();
        let other = vec![0u8; 2 * SHARED_STEP];
        let refused = second.tick().unwrap_err();
        assert!(refused.contains("VEJAS_RUNS_MAX_BYTES"), "{refused}");
        assert!(crowded() && second.over());
        assert_eq!(held(), 2 * SHARED_STEP, "a refused run adds nothing");
        assert_eq!(SMALL.refused.load(Relaxed), 1);
        drop(other);
        drop(value);
        first.tick().unwrap();
        assert_eq!(held(), 0, "what a run freed is no longer counted");
        drop(second);
        let mut third = run();
        let value = vec![0u8; SHARED_STEP];
        third.tick().unwrap();
        drop(third);
        assert_eq!((held(), value.len()), (0, SHARED_STEP), "a run that ends gives back");
    }

    #[test]
    fn a_run_past_the_whole_bound_fails_on_its_own() {
        static SMALL: Pool = Pool::new();
        SMALL.max.set(2 * SHARED_STEP).unwrap();
        not_crowded();
        let mut meter = Meter::start(STEPS);
        meter.pool = &SMALL;
        let value = vec![0u8; 3 * SHARED_STEP];
        let refused = meter.tick().unwrap_err();
        assert!(refused.starts_with("a run holds more than VEJAS_RUNS_MAX_BYTES (2 MiB)"), "{refused}");
        assert!(meter.over() && !crowded(), "{} bytes", value.len());
        assert_eq!(SMALL.refused.load(Relaxed), 0, "not refused for the others' sake");
    }

    #[test]
    fn a_message_waits_longer_each_time_for_room() {
        let secs: Vec<u64> = (1..=8).map(|delivered| crowded_pause(delivered).as_secs()).collect();
        assert_eq!(secs, [1, 2, 4, 8, 16, 30, 30, 30]);
        assert_eq!(crowded_pause(i64::MAX).as_secs(), 30);
    }

    #[test]
    fn a_call_stops_when_its_runs_took_its_steps() {
        let mut call = Call::default();
        assert!(call.over().is_none());
        call.spend(STEPS - 1);
        assert!(call.over().is_none());
        call.spend(1);
        assert!(call.over().unwrap().contains("share a budget"));
    }

    #[test]
    fn json_is_measured_without_being_written() {
        let v = json!({"a": [1, "two", null], "b": "\u{1}"});
        let text = serde_json::to_string(&v).unwrap();
        assert_eq!(json_len(&v, usize::MAX), Some(text.len()));
        assert_eq!(json_len(&v, text.len()), Some(text.len()));
        assert_eq!(json_len(&v, text.len() - 1), None);
        assert_eq!(json_head(&v, usize::MAX), (text.clone(), false));
        assert_eq!(json_head(&v, 3), (text[..3].to_string(), true));
        // cut where a character ends, not in its middle
        let (head, cut) = json_head(&json!("éé"), 2);
        assert_eq!((head.as_str(), cut), ("\"", true));
        let mut meter = Meter::start(u64::MAX);
        assert_eq!(meter.json_text(&v).unwrap(), text);
    }

    #[test]
    fn a_value_is_measured_to_its_bound_and_no_further() {
        let (bytes, depth) = measure(&json!({"a": ["xyz", [1]]}), usize::MAX);
        assert_eq!(depth, 3);
        assert!(bytes > 3, "{bytes}");
        let mut deep = json!(1);
        for _ in 0..VALUE_DEPTH + 10 {
            deep = json!([deep]);
        }
        assert_eq!(measure(&deep, usize::MAX).1, VALUE_DEPTH + 1, "it stops one level past the bound");
        let wide = json!(vec!["x".repeat(1000); 1000]);
        assert!(measure(&wide, 10_000).0 > 10_000);
        assert!(measure(&wide, 10_000).0 < 20_000, "it stops counting past the bound");
    }

    #[test]
    fn two_lists_end_to_end_measure_as_the_list_they_make() {
        let mut deep = json!(1);
        for _ in 0..VALUE_DEPTH + 2 {
            deep = json!([deep]);
        }
        let lists = [
            json!([]),
            json!([1, "two", {"a": [3]}]),
            json!(vec!["x".repeat(100); 50]),
            json!([{"k": "v".repeat(300)}, [[["n"]]]]),
            json!([deep, "after"]),
        ];
        for a in &lists {
            for b in &lists {
                let both: Vec<serde_json::Value> = a.as_array().unwrap().iter().chain(b.as_array().unwrap()).cloned().collect();
                let both = serde_json::Value::Array(both);
                for max in [0, 10, 100, 1000, 5000, 10_000, usize::MAX] {
                    assert_eq!(end_to_end(measure(a, max), b, max), measure(&both, max), "within {max}");
                }
            }
        }
    }
}
