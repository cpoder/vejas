//! Child processes: a shell command that inherits none of the runtime's own
//! credentials, in a process group of its own that a stop kills whole.

use std::collections::BTreeSet;
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::os::unix::process::CommandExt;
#[cfg(not(target_os = "linux"))]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(not(target_os = "linux"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::sys::signal::{killpg, Signal};
use nix::sys::wait::{waitid, waitpid, Id, WaitPidFlag, WaitStatus};
use nix::unistd::Pid;

/// The variables of the runtime's own that hold a credential, or may hold one
/// in a URL, beside the secrets of the environment store (`VEJAS_SECRET_*`).
pub(crate) const RUNTIME_CREDENTIALS: [&str; 12] = [
    "NATS_URL",
    "VEJAS_TOKEN",
    "VEJAS_APPROVAL_TOKEN",
    "VEJAS_AGENT_TOKEN",
    "VEJAS_READ_TOKEN",
    "VAULT_TOKEN",
    "SLACK_WEBHOOK_URL",
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "VEJAS_AMQP_URL",
    "VEJAS_MQ_PASSWORD",
    // where the listener's private key is
    "VEJAS_TLS_KEY_FILE",
];

/// Is this variable a credential of the runtime itself?
fn is_runtime_credential(name: &str) -> bool {
    // the file of the API's clients holds no key, and a command has no use for it
    RUNTIME_CREDENTIALS.contains(&name) || name.starts_with("VEJAS_SECRET_") || name == "VEJAS_API_CLIENTS_FILE"
}

/// Keep the runtime's own credentials out of a child's environment. A child gets
/// what its manifest declares in `ENV`, and an agent CLI what it needs, not the
/// approval token, the agent's credential (ADR-0045) or every secret by
/// inheritance, where an `env` in a log or an agent reading its environment
/// sends them on. This is hygiene and not a
/// sandbox: a child runs as the same user and reaches the same bus.
pub fn without_runtime_credentials(cmd: &mut std::process::Command) {
    for (name, _) in std::env::vars_os() {
        if name.to_str().is_some_and(is_runtime_credential) {
            cmd.env_remove(name);
        }
    }
}

/// The limits on open files the runtime started with, soft and hard, once it
/// raised its soft limit for its own connections (`raise_open_files` in
/// main.rs).
static STARTED_OPEN_FILES: OnceLock<(u64, u64)> = OnceLock::new();

/// Note the limits on open files the runtime started with, before it raises
/// its own: the commands it starts get the soft one back (`shell`,
/// `with_started_limits`).
pub fn started_with_open_files(soft: u64, hard: u64) {
    let _ = STARTED_OPEN_FILES.set((soft, hard));
}

/// A program the runtime starts itself, the agent CLI, gets the soft limit
/// on open files the runtime started with, not the one it raised for its own
/// connections: a program that uses select() or closes every descriptor up to
/// its limit counts on that one. The limit is set between fork and exec,
/// which makes the standard library fork the runtime, at a cost that grows
/// with its memory: fit for a program started now and then. The commands of
/// the exec drivers, started for every message, get it from their shell
/// (`shell`).
pub fn with_started_limits(cmd: &mut Command) {
    #[cfg(target_os = "linux")]
    if let Some(&(soft, hard)) = STARTED_OPEN_FILES.get() {
        // SAFETY: the closure runs in the child between fork and exec, where
        // only async-signal-safe calls may be made: setrlimit is one, and the
        // closure allocates nothing and takes no lock. Lowering a soft limit
        // to one at most the hard limit does not fail; were it to, the
        // command would still start, with the runtime's limit.
        unsafe {
            cmd.pre_exec(move || {
                let _ = nix::sys::resource::setrlimit(nix::sys::resource::Resource::RLIMIT_NOFILE, soft, hard);
                Ok(())
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = cmd;
}

/// `sh -c <cmd>` for an exec driver, in a process group of its own. The group
/// holds the shell and every process the command starts: both sides of a
/// pipeline, and the program that dash runs as its child instead of
/// becoming it. `Group` stops it whole. The shell sets the soft limit on open
/// files back to the one the runtime started with before it runs the command
/// (`with_started_soft_limit`), so the command is spawned with no closure
/// between fork and exec: the standard library uses `posix_spawn`, whose cost
/// does not grow with the runtime's memory.
pub(super) fn shell(cmd: &str) -> Command {
    let soft = STARTED_OPEN_FILES.get().map(|&(soft, _)| soft);
    let mut child = Command::new("sh");
    child.arg("-c").arg(with_started_soft_limit(cmd, soft)).process_group(0);
    without_runtime_credentials(&mut child);
    child
}

/// The script `shell` runs: `cmd`, after the shell set its soft limit on open
/// files to `soft`, the one the runtime started with, when it raised its
/// own. A shell that cannot set it runs the command all the same, with the
/// runtime's, and says nothing. The command stays on the script's first line,
/// so what the shell says of it names the same line.
fn with_started_soft_limit(cmd: &str, soft: Option<u64>) -> String {
    match soft {
        Some(soft) if soft < u64::MAX => format!("ulimit -S -n {soft} 2>/dev/null; {cmd}"),
        _ => cmd.to_string(),
    }
}

/// The groups of the commands that run, by the id of their shell, which
/// leads its group. A shell leaves the set before it is reaped, so an id in
/// the set is never another process's. None once the runtime stops.
static GROUPS: Mutex<Option<BTreeSet<u32>>> = Mutex::new(Some(BTreeSet::new()));

fn groups() -> std::sync::MutexGuard<'static, Option<BTreeSet<u32>>> {
    GROUPS.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// SIGKILL to every process of the group: what `Child::kill` sent the shell
/// alone. A group with no process left answers ESRCH, which is no error.
fn kill_group(id: u32) {
    let _ = killpg(Pid::from_raw(id as i32), Signal::SIGKILL);
}

/// Reap what a killed group left to this process: where the runtime is the
/// first one of its container, with no init, the processes the shell had
/// started become its children, and would stay dead and listed. Where an init
/// has them there is none to wait for. It takes no other group's processes.
fn reap_orphans(group: u32) {
    let group = Pid::from_raw(-(group as i32));
    let until = Instant::now() + Duration::from_millis(200);
    loop {
        match waitpid(group, Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::StillAlive) if Instant::now() < until => std::thread::sleep(Duration::from_millis(5)),
            Ok(WaitStatus::StillAlive) => break,
            Ok(_) | Err(Errno::EINTR) => {}
            Err(_) => break,
        }
    }
}

/// A command `shell` started. `stop`, or a drop, kills its whole group and
/// then reaps the shell, and the runtime's stop kills the groups still
/// there (`stop_commands`).
pub(super) struct Group {
    child: Child,
    status: Option<ExitStatus>,
}

impl Group {
    pub(super) fn spawn(command: &mut Command) -> io::Result<Group> {
        let mut group = Group { child: command.spawn()?, status: None };
        let mut held = groups();
        match held.as_mut() {
            Some(set) => {
                set.insert(group.child.id());
                Ok(group)
            }
            None => {
                drop(held);
                group.stop();
                Err(io::Error::other("the runtime is stopping: no command starts"))
            }
        }
    }

    /// The shell, for its pipes.
    pub(super) fn child(&mut self) -> &mut Child {
        &mut self.child
    }

    /// Whether the shell has ended, with its exit code (none when a signal
    /// ended it), without reaping it.
    pub(super) fn ended(&self) -> Option<Option<i32>> {
        if let Some(status) = self.status {
            return Some(status.code());
        }
        let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
        match waitid(Id::Pid(Pid::from_raw(self.child.id() as i32)), flags) {
            Ok(WaitStatus::Exited(_, code)) => Some(Some(code)),
            Ok(WaitStatus::Signaled(..)) => Some(None),
            _ => None,
        }
    }

    /// Wait until the shell ends on its own, then reap it. What else its
    /// group still runs is left to run, as before groups: the command ended.
    pub(super) fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.status {
            return Ok(status);
        }
        self.until_ended();
        self.reap()
    }

    /// Wait until the shell ends, without reaping it: its id is still its
    /// group's.
    fn until_ended(&self) {
        let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOWAIT;
        while waitid(Id::Pid(Pid::from_raw(self.child.id() as i32)), flags) == Err(Errno::EINTR) {}
    }

    /// Kill the whole group, then reap the shell.
    pub(super) fn stop(&mut self) {
        if self.status.is_none() {
            kill_group(self.child.id());
            let _ = self.reap();
            reap_orphans(self.child.id());
        }
    }

    fn reap(&mut self) -> io::Result<ExitStatus> {
        if let Some(set) = groups().as_mut() {
            set.remove(&self.child.id());
        }
        let status = self.child.wait()?;
        self.status = Some(status);
        Ok(status)
    }
}

/// The standard input of a command that must end: `data` in a file that has no
/// name, written whole before the command starts and read from its beginning.
/// However the runtime ends, the command has all of it.
pub(super) fn input(data: &[u8]) -> io::Result<Stdio> {
    in_memory(data).map(Stdio::from)
}

/// `data` in a file that has no name, read from its beginning. It goes with the
/// last process that has it open.
pub(super) fn in_memory(data: &[u8]) -> io::Result<File> {
    let mut file = unnamed()?;
    file.write_all(data)?;
    file.rewind()?;
    Ok(file)
}

/// A file in memory. A system may refuse one that could be executed
/// (`vm.memfd_noexec`): it is then asked for one that cannot.
#[cfg(target_os = "linux")]
fn unnamed() -> io::Result<File> {
    use nix::sys::memfd::{memfd_create, MFdFlags};
    let made = |flags| memfd_create(c"vejas-input", MFdFlags::MFD_CLOEXEC | flags);
    let file = match made(MFdFlags::empty()) {
        Err(Errno::EACCES) => made(MFdFlags::from_bits_retain(libc::MFD_NOEXEC_SEAL)),
        file => file,
    };
    Ok(file?.into())
}

/// A file of the temporary folder, removed as soon as it is open.
#[cfg(not(target_os = "linux"))]
fn unnamed() -> io::Result<File> {
    static MADE: AtomicU64 = AtomicU64::new(0);
    let n = MADE.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!("vejas-input-{}-{n}", std::process::id()));
    let file = File::options().read(true).write(true).create_new(true).mode(0o600).open(&path)?;
    std::fs::remove_file(&path)?;
    Ok(file)
}

/// What `Group::output` keeps of each output of its command: its callers read no
/// more, however much the command writes.
pub(super) const KEPT: usize = 64 << 10;

/// The last `kept` bytes of what `pipe` gives until its end.
pub(super) fn last_of(mut pipe: impl Read, kept: usize) -> Vec<u8> {
    let (mut last, mut read) = (Vec::new(), [0; 4096]);
    loop {
        match pipe.read(&mut read) {
            Ok(0) => break,
            Ok(n) => last.extend_from_slice(&read[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => break,
        }
        if last.len() > 2 * kept {
            last.drain(..last.len() - kept);
        }
    }
    last.drain(..last.len().saturating_sub(kept));
    last
}

/// The first `kept` bytes of what `pipe` gives, which is read to its end.
fn first_of(mut pipe: impl Read, kept: usize) -> io::Result<Vec<u8>> {
    let mut first = Vec::new();
    pipe.by_ref().take(kept as u64).read_to_end(&mut first)?;
    io::copy(&mut pipe, &mut io::sink())?;
    Ok(first)
}

impl Group {
    /// The output and the status of a command that must end: past `within`,
    /// its whole group is killed, and the flag says so. Both outputs are read
    /// to their end; of stdout the first `kept` bytes are returned, of stderr
    /// the last `KEPT`. No thread outlives the call.
    pub(super) fn output(mut self, within: Duration, kept: usize) -> io::Result<(Output, bool)> {
        let id = self.child.id();
        let stderr = self.child.stderr.take();
        let stdout = self.child.stdout.take();
        let (ended, runs) = mpsc::channel::<()>();
        let (out, err, late) = std::thread::scope(|scope| {
            // a thread that waits for the time, so that a command that ends
            // at once costs no wait. It is joined before the shell is reaped:
            // the id it kills is still this group's.
            let timer = scope.spawn(move || {
                let late = runs.recv_timeout(within) == Err(RecvTimeoutError::Timeout);
                if late {
                    kill_group(id);
                }
                late
            });
            // one to read the errors: a command may fill either of its pipes
            // before it goes on with the other
            let errors = scope.spawn(move || stderr.map_or_else(Vec::new, |pipe| last_of(pipe, KEPT)));
            let out = stdout.map_or_else(|| Ok(Vec::new()), |pipe| first_of(pipe, kept));
            let err = errors.join().unwrap_or_default();
            self.until_ended();
            drop(ended);
            (out, err, timer.join().unwrap_or(false))
        });
        let out = out?;
        let status = self.wait()?;
        Ok((Output { status, stdout: out, stderr: err }, late))
    }
}

/// A program that is run as it is, with no shell: in a group of its own, with
/// nothing to read, to its end or for `within`, past which the whole group is
/// killed. Its output as `Group::output` returns it, and whether the time ran out.
pub fn output_within(command: &mut Command, within: Duration, kept: usize) -> io::Result<(Output, bool)> {
    command.process_group(0).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    Group::spawn(command)?.output(within, kept)
}

impl Drop for Group {
    fn drop(&mut self) {
        self.stop();
    }
}

/// The runtime's stop, once its units had their time to stop their own
/// commands: kill the group of every command that still runs, one an
/// exec-source or an exec-sink waits on among them, and start no other.
/// A group is out of reach of a terminal's Ctrl-C, which reaches the
/// runtime alone.
pub fn stop_commands() {
    // the lock is held while the kills are sent: a shell leaves the set and
    // is reaped only after, so no id here can be another process's
    let mut held = groups();
    for id in held.take().unwrap_or_default() {
        kill_group(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    /// The processes of a group, a zombie among them, read from /proc.
    fn members(group: u32) -> Vec<u32> {
        let Ok(entries) = std::fs::read_dir("/proc") else { return Vec::new() };
        entries
            .filter_map(|entry| {
                let pid: u32 = entry.ok()?.file_name().to_str()?.parse().ok()?;
                let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
                // pid (comm) state ppid pgrp: comm may hold spaces and parentheses
                let pgrp: u32 = stat.rsplit_once(')')?.1.split_whitespace().nth(2)?.parse().ok()?;
                (pgrp == group).then_some(pid)
            })
            .collect()
    }

    fn within_5s(what: impl Fn() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if what() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        what()
    }

    #[test]
    fn a_stop_kills_the_whole_pipeline() {
        for how in ["stop", "drop"] {
            let mut group = Group::spawn(shell("sleep 30 | cat").stdout(Stdio::null())).unwrap();
            let id = group.child().id();
            // the shell, which dash keeps, and both sides of the pipeline
            assert!(within_5s(|| members(id).len() >= 3), "{how}: {:?}", members(id));
            match how {
                "stop" => group.stop(),
                _ => drop(group),
            }
            // the sides the kill orphaned are reaped by init
            assert!(within_5s(|| members(id).is_empty()), "{how}: left {:?}", members(id));
        }
    }

    #[test]
    fn little_is_kept_of_what_a_command_writes_however_much() {
        let mut command = shell("echo first; head -c 1000000 /dev/zero; { head -c 1000000 /dev/zero; echo last; } >&2");
        let (out, late) = output_within(&mut command, Duration::from_secs(60), KEPT).unwrap();
        assert!(out.status.success() && !late);
        assert_eq!((out.stdout.len(), out.stderr.len()), (KEPT, KEPT));
        assert!(out.stdout.starts_with(b"first\n") && out.stderr.ends_with(b"last\n"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_command_has_its_whole_input_from_its_start() {
        let body: Vec<u8> = (0..1 << 20).map(|i| (i % 251) as u8).collect();
        let twice = [&body[..], &body].concat();
        for (cmd, data, out) in [
            ("sleep 0.2; cat", &body[..], &body[..]),
            ("cat /dev/stdin; cat /dev/stdin", &body[..], &twice[..]),
            ("cat", &b""[..], &b""[..]),
        ] {
            let got = shell(cmd).stdin(input(data).unwrap()).output().unwrap();
            assert!(got.status.success() && got.stdout == out, "{cmd}: {} bytes, {}", got.stdout.len(), got.status);
        }
    }

    #[test]
    fn a_command_that_ends_keeps_its_code_and_its_output() {
        let mut command = shell("echo out; echo err >&2; exit 3");
        let (out, _) = output_within(&mut command, Duration::from_secs(60), KEPT).unwrap();
        assert_eq!((out.status.code(), &out.stdout[..], &out.stderr[..]), (Some(3), &b"out\n"[..], &b"err\n"[..]));
        let mut group = Group::spawn(&mut shell("exit 4")).unwrap();
        assert!(within_5s(|| group.ended().is_some()));
        // seen, and not reaped: the group's id is still its own
        assert_eq!(group.ended(), Some(Some(4)));
        assert_eq!(group.wait().unwrap().code(), Some(4));
    }

    /// How many times the test's own thread forked: a fork runs the handlers
    /// `pthread_atfork` registers, in the thread that forks; `posix_spawn`
    /// runs none.
    #[cfg(target_os = "linux")]
    mod forks {
        use std::cell::Cell;
        use std::sync::Once;

        thread_local! {
            static FORKS: Cell<u64> = const { Cell::new(0) };
        }

        extern "C" fn counted() {
            let _ = FORKS.try_with(|n| n.set(n.get() + 1));
        }

        pub(super) fn of_this_thread() -> u64 {
            static REGISTERED: Once = Once::new();
            REGISTERED.call_once(|| {
                // SAFETY: the handler touches a counter of the thread that
                // forks, initialised without allocation, and nothing else.
                let registered = unsafe { libc::pthread_atfork(Some(counted), None, None) };
                assert_eq!(registered, 0, "pthread_atfork");
            });
            FORKS.with(Cell::get)
        }
    }

    /// The limits on open files the tests give as the runtime's at start:
    /// the soft one half the test's own, so that a command that reads it
    /// reads what its shell set, not what it inherited.
    #[cfg(target_os = "linux")]
    fn started_limits() -> (u64, u64) {
        static STARTED: OnceLock<(u64, u64)> = OnceLock::new();
        *STARTED.get_or_init(|| {
            use nix::sys::resource::{getrlimit, Resource};
            let (soft, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
            let started = (soft.min(1 << 20) / 2).max(64).min(hard);
            started_with_open_files(started, hard);
            (started, hard)
        })
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_exec_command_is_spawned_with_no_fork_of_the_runtime() {
        let _ = started_limits();
        let before = forks::of_this_thread();
        let mut group = Group::spawn(shell("exit 0").stdin(Stdio::null())).unwrap();
        assert!(group.wait().unwrap().success());
        assert_eq!(forks::of_this_thread(), before, "the command was started by a fork of the runtime");
        // the count sees a fork: a closure between fork and exec makes one
        let mut forked = Command::new("true");
        // SAFETY: the closure calls nothing.
        unsafe {
            forked.pre_exec(|| Ok(()));
        }
        assert!(forked.status().unwrap().success());
        assert_eq!(forks::of_this_thread(), before + 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_exec_command_has_the_soft_limit_the_runtime_started_with() {
        let (soft, hard) = started_limits();
        let out = shell("grep 'Max open files' /proc/self/limits").output().unwrap();
        let line = String::from_utf8_lossy(&out.stdout);
        let limits: Vec<&str> = line.split_whitespace().skip(3).take(2).collect();
        assert_eq!(limits, [soft.to_string(), hard.to_string()], "{line}");
        // the script keeps the command on its first line
        assert_eq!(with_started_soft_limit("echo $0", Some(512)), "ulimit -S -n 512 2>/dev/null; echo $0");
        assert_eq!(with_started_soft_limit("echo $0", None), "echo $0");
    }

    /// Every variable the runtime and its connectors name is read again here:
    /// one whose name says it holds a credential is cleared, or is listed
    /// below as one that holds none.
    #[test]
    fn what_the_runtime_reads_as_a_secret_is_cleared() {
        use crate::secrets::{EnvStore, SecretStore};
        assert!(is_runtime_credential(&EnvStore.variable("a/b").unwrap()));
        const HOLDS_NONE: [&str; 9] = [
            "VEJAS_SECRETS_FILE", // a path
            "VEJAS_HTTP_ADDR",
            "VAULT_ADDR",
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            "VEJAS_AMQP_ROUTING_KEY",
            "VEJAS_AMQP_KEY_ROUTES",
            // what a message carried, which a sink sets for its command
            "VEJAS_HEADERS",
            "VEJAS_KEY",
        ];
        let secret = ["TOKEN", "SECRET", "SECRETS", "PASSWORD", "WEBHOOK", "HEADERS", "KEY", "URL", "ENDPOINT", "ADDR"];
        let core = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut dirs: Vec<_> =
            ["src", "../sdk/src", "../connectors/amqp/src", "../connectors/mq/src"].map(|d| core.join(d)).into();
        let mut seen = BTreeSet::new();
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                    continue;
                }
                let source = std::fs::read_to_string(&path).unwrap_or_default();
                // the quoted names of variables, however they are read
                for name in source.split('"') {
                    let ours = ["NATS_", "VEJAS_", "VAULT_", "SLACK_", "OTEL_"].iter().any(|p| name.starts_with(p));
                    let upper = name.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
                    if ours && upper && !name.ends_with('_') {
                        seen.insert(name.to_string());
                    }
                }
            }
        }
        for name in RUNTIME_CREDENTIALS.iter().filter(|name| !name.contains("TRACES_HEADERS")) {
            assert!(seen.contains(*name), "{name} is read nowhere");
        }
        for name in seen.iter().filter(|name| name.split('_').any(|word| secret.contains(&word))) {
            let holds_none = HOLDS_NONE.contains(&name.as_str());
            assert!(holds_none || is_runtime_credential(name), "{name}: cleared from a child, or listed as holding none?");
        }
    }

    #[test]
    fn a_child_inherits_no_runtime_credential() {
        std::env::set_var("VEJAS_APPROVAL_TOKEN", "the-approval-token");
        std::env::set_var("VEJAS_AGENT_TOKEN", "the-agent-token");
        std::env::set_var("VEJAS_SECRET_DEMO_KEY", "a-secret");
        std::env::set_var("VEJAS_UNRELATED", "kept");
        let out = shell("env").env("DECLARED", "from-the-manifest").output().unwrap();
        let env = String::from_utf8_lossy(&out.stdout);
        for held in ["the-approval-token", "the-agent-token", "a-secret"] {
            assert!(!env.contains(held), "{env}");
        }
        assert!(env.contains("VEJAS_UNRELATED=kept"), "{env}");
        assert!(env.contains("DECLARED=from-the-manifest"), "{env}");
    }
}
