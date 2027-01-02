use super::*;
use std::sync::atomic::AtomicUsize;

/// Wait until `done` holds, 10 s at most.
fn until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "{what}: not within 10 s");
        thread::sleep(Duration::from_millis(1));
    }
}

/// One reload at a time: what a reload runs counts itself in `running`,
/// which must be 0 as it starts, and numbers itself from `runs`.
fn counted(running: &AtomicUsize, runs: &AtomicUsize, hold: impl Fn()) -> Counts {
    assert_eq!(running.fetch_add(1, Ordering::SeqCst), 0, "another reload runs");
    let n = runs.fetch_add(1, Ordering::SeqCst) + 1;
    hold();
    running.fetch_sub(1, Ordering::SeqCst);
    (n, 0, 0)
}

/// The reloads asked while one runs wait for it, then run as one reload,
/// whose answer each of them gets.
#[test]
fn the_reloads_asked_while_one_runs_run_once_after_it() {
    let reloads = Reloads::new();
    let (running, runs, let_go) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicBool::new(false));
    thread::scope(|s| {
        let first = s.spawn(|| {
            reloads.reload(|| {
                counted(&running, &runs, || {
                    while !let_go.load(Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(1));
                    }
                })
            })
        });
        until("the first reload runs", || runs.load(Ordering::SeqCst) == 1);
        let asks: Vec<_> = (0..8)
            .map(|_| s.spawn(|| reloads.reload(|| counted(&running, &runs, || thread::sleep(Duration::from_millis(20))))))
            .collect();
        until("eight reloads wait", || reloads.turns().waiting == 8);
        let_go.store(true, Ordering::SeqCst);
        assert_eq!(first.join().unwrap(), (1, 0, 0));
        for ask in asks {
            assert_eq!(ask.join().unwrap(), (2, 0, 0), "the answer of the reload that started after the ask");
        }
    });
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    // asked once nothing runs: it runs at once, a reload of its own
    assert_eq!(reloads.reload(|| counted(&running, &runs, || ())), (3, 0, 0));
}

/// A reload that fails fails each caller that waited for it, with its
/// message, and the next reload runs.
#[test]
fn a_reload_that_fails_fails_its_callers_and_the_next_runs() {
    let reloads = Reloads::new();
    let (running, runs, let_go) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicBool::new(false));
    thread::scope(|s| {
        let first = s.spawn(|| {
            reloads.reload(|| {
                counted(&running, &runs, || {
                    while !let_go.load(Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(1));
                    }
                })
            })
        });
        until("the first reload runs", || runs.load(Ordering::SeqCst) == 1);
        // the reload these two wait for is the second, which fails
        let asks: Vec<_> = (0..2)
            .map(|_| {
                s.spawn(|| {
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        reloads.reload(|| {
                            runs.fetch_add(1, Ordering::SeqCst);
                            panic!("a test reload fails")
                        })
                    }))
                    .map_err(|unwound| unwound.downcast_ref::<String>().cloned().unwrap_or_default())
                })
            })
            .collect();
        until("two reloads wait", || reloads.turns().waiting == 2);
        let_go.store(true, Ordering::SeqCst);
        assert_eq!(first.join().unwrap(), (1, 0, 0));
        for ask in asks {
            let text = ask.join().unwrap().expect_err("the reload it waited for failed");
            assert!(text.contains("a test reload fails"), "{text}");
        }
    });
    assert_eq!(runs.load(Ordering::SeqCst), 2, "one reload ran for the two");
    assert_eq!(reloads.reload(|| (7, 0, 0)), (7, 0, 0), "the turn ended with the failure");
}

/// A restart of one unit runs alone: while a reload runs it waits, a
/// reload asked while it runs waits for it, and its turn ends when it
/// fails.
#[test]
fn a_restart_runs_alone() {
    let reloads = Reloads::new();
    let (running, runs, let_go) = (AtomicUsize::new(0), AtomicUsize::new(0), AtomicBool::new(false));
    thread::scope(|s| {
        let restart = s.spawn(|| {
            reloads.alone(|| {
                counted(&running, &runs, || {
                    while !let_go.load(Ordering::SeqCst) {
                        thread::sleep(Duration::from_millis(1));
                    }
                })
            })
        });
        until("the restart runs", || runs.load(Ordering::SeqCst) == 1);
        let reload = s.spawn(|| reloads.reload(|| counted(&running, &runs, || ())));
        let other = s.spawn(|| reloads.alone(|| counted(&running, &runs, || ())));
        until("a reload and a restart wait", || reloads.turns().waiting == 2);
        let_go.store(true, Ordering::SeqCst);
        assert_eq!(restart.join().unwrap(), (1, 0, 0));
        reload.join().unwrap();
        other.join().unwrap();
    });
    assert_eq!(runs.load(Ordering::SeqCst), 3);
    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| reloads.alone(|| panic!("a test restart fails"))));
    assert!(failed.is_err());
    assert_eq!(reloads.alone(|| 5), 5, "the turn ended with the failure");
}

/// The threads of this process named `name`.
fn threads_named(name: &str) -> usize {
    fs::read_dir("/proc/self/task")
        .unwrap()
        .flatten()
        .filter(|task| fs::read_to_string(task.path().join("comm")).is_ok_and(|comm| comm.trim_end() == name))
        .count()
}

fn state(status: &str) -> ProcState {
    ProcState {
        status: status.into(),
        restarts: 0,
        started_at: None,
        last_error: Default::default(),
        hold: None,
        consumer: None,
        place: None,
        reads: Vec::new(),
        configured: Vec::new(),
        waiting: None,
        rebuilding: Default::default(),
    }
}

/// The spec of a unit whose file is not there, under `root`: its
/// attempts fail before any connection, and its supervisor waits on its
/// backoff between them, `restarting`.
fn missing(root: &Path, name: &str, kind: Kind) -> Spec {
    let file = name.rsplit(':').next().unwrap();
    let dir = if matches!(kind, Kind::Flow) { "flows" } else { "connectors" };
    Spec { name: name.into(), path: root.join(dir).join(format!("{file}.vjs")), pkg: "default".into(), kind, mtime: 0, digest: 0 }
}

/// A unit's run in the hands of a supervisor, listed in the registry and
/// among the supervisors: it ends when the guard it comes with drops.
fn running(registry: &Registry, spec: Spec) -> (Arc<Handle>, Exits) {
    let handle = Arc::new(Handle {
        spec,
        state: Mutex::new(state("running")),
        stop: AtomicBool::new(false),
        removed: Default::default(),
        acts: Arc::default(),
        exited: Exited::default(),
        version: Mutex::default(),
        loaded: std::time::Instant::now(),
        text: Default::default(),
    });
    registry.lock().unwrap().insert(handle.spec.name.clone(), handle.clone());
    supervisors().entry(reads(&handle.spec)).or_default().push(handle.clone());
    (handle.clone(), Exits(handle))
}

fn status_of(handle: &Handle) -> String {
    handle.state.lock().unwrap().status.clone()
}

fn temp_root(what: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("vejas-{what}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("connectors")).unwrap();
    fs::create_dir_all(root.join("flows")).unwrap();
    root
}

/// A unit that waits for the bus says why, and is shown as it was once it
/// waits no more: running, or held.
#[test]
fn a_unit_that_waits_for_the_bus_says_why_and_then_is_as_it_was() {
    use vejas_connector::Host as _;
    let root = temp_root("waits");
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let (handle, _ends) = running(&registry, missing(&root, "connector:waits1", Kind::Connector));
    let host = UnitHost::of(&handle, "running (sink)");
    let shown = || {
        let st = handle.state.lock().unwrap();
        let view = health::view_at(&handle.spec.name, &st.status, &st.last_error, None, Instant::now());
        (st.status.clone(), view.last_error.unwrap_or_default())
    };
    let is = |status: &str, last_error: &str| assert_eq!(shown(), (status.to_string(), last_error.to_string()));
    for status in ["running (sink)", "held"] {
        set_state(&handle, |st| st.status = status.into());
        for why in ["the bus is away", "still"] {
            host.waits("connector:waits1", Some(why));
            is("waiting", why);
        }
        for _ in 0..2 {
            host.waits("connector:waits1", None);
            is(status, "");
        }
    }
}

/// Troubles are kept by key, the status as it was: the oldest is the unit's
/// last error, and each is over by itself.
#[test]
fn a_units_troubles_are_each_over_by_themselves() {
    use vejas_connector::Host as _;
    let root = temp_root("trouble");
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let (handle, _ends) = running(&registry, missing(&root, "connector:trouble1", Kind::Connector));
    let host = UnitHost::of(&handle, "running");
    let shown = || {
        let st = handle.state.lock().unwrap();
        let view = health::view_at(&handle.spec.name, &st.status, &st.last_error, None, Instant::now());
        (view.health, view.last_error)
    };
    let is = |health: &str, last_error: Option<&str>| assert_eq!(shown(), (health, last_error.map(String::from)));
    host.trouble("connector:trouble1", "offsets", Some("the offset is not stored"));
    host.trouble("connector:trouble1", "letter", Some("the letter is refused"));
    is("failing", Some("the offset is not stored"));
    host.trouble("connector:trouble1", "offsets", None);
    is("failing", Some("the letter is refused"));
    host.trouble("connector:trouble1", "letter", None);
    is("ok", None);
}

/// A start returns at once and stops the run it replaces. Its unit takes
/// nothing until that run has ended, however long it lasts, and says it
/// waits, in the topology too.
#[test]
fn a_start_returns_at_once_and_its_unit_waits_for_the_run_it_replaces() {
    let root = temp_root("replace");
    let spec = missing(&root, "connector:rsup1", Kind::Connector);
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let (first, first_ends) = running(&registry, spec.clone());

    let asked = Instant::now();
    start_proc(&registry, spec.clone(), &root);
    assert!(asked.elapsed() < Duration::from_millis(500), "the start returns at once: {:?}", asked.elapsed());
    assert!(first.stop.load(Ordering::SeqCst), "the run replaced is stopped");
    let second = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
    assert!(!Arc::ptr_eq(&first, &second), "the registry holds the new run");
    until("the new run waits", || status_of(&second) == "waiting");
    let shown = topology_json(&registry, Path::new("."));
    let entry = &shown["connectors"][0];
    assert_eq!(entry["status"], "waiting", "{shown}");
    assert_eq!(entry["waiting"]["reason"], "the run it replaces has not ended", "{shown}");
    assert!(entry["waiting"]["since"].as_u64().is_some_and(|since| since + 5 >= now_secs()), "{shown}");
    // past the log's first second, and still waiting
    thread::sleep(Duration::from_millis(1500));
    assert_eq!(status_of(&second), "waiting");
    assert_eq!(second.state.lock().unwrap().restarts, 0, "it has taken nothing");

    drop(first_ends);
    until("the new run starts once the run before has ended", || status_of(&second) == "restarting");
    assert_eq!(second.state.lock().unwrap().waiting, None);
    assert_eq!(topology_json(&registry, Path::new("."))["connectors"][0]["waiting"], Value::Null);
    second.stop.store(true, Ordering::SeqCst);
    assert!(second.exited.within(Duration::from_secs(5)));
    until("no thread runs the unit", || threads_named(&spec.name) == 0);
    let _ = fs::remove_dir_all(&root);
}

/// A unit whose file was renamed onto the durable consumer of another,
/// stopped as its file went, waits for that unit's run to end.
#[test]
fn a_unit_on_the_durable_of_a_stopped_run_waits_for_it() {
    let root = temp_root("rename");
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let (before, before_ends) = running(&registry, missing(&root, "flow:rsup4.a", Kind::Flow));
    // the file went: the reload stops its unit
    before.stop.store(true, Ordering::SeqCst);
    let renamed = missing(&root, "flow:rsup4_a", Kind::Flow);
    assert_eq!(reads(&renamed), reads(&before.spec));
    start_proc(&registry, renamed.clone(), &root);
    let after = registry.lock().unwrap().get(&renamed.name).cloned().unwrap();
    until("the renamed unit waits", || status_of(&after) == "waiting");
    thread::sleep(Duration::from_millis(300));
    assert_eq!(status_of(&after), "waiting");
    drop(before_ends);
    until("the renamed unit starts", || status_of(&after) == "restarting");
    after.stop.store(true, Ordering::SeqCst);
    assert!(after.exited.within(Duration::from_secs(5)));
    let _ = fs::remove_dir_all(&root);
}

/// A unit whose file came back after its removal waits for the run the
/// removal stopped: the reload that removed it did not wait for it.
#[test]
fn a_unit_whose_file_came_back_waits_for_the_run_its_removal_stopped() {
    let root = temp_root("readd");
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let spec = missing(&root, "flow:rsup7", Kind::Flow);
    let (removed, removed_ends) = running(&registry, spec.clone());
    // the file went: the reload stops its unit
    removed.stop.store(true, Ordering::SeqCst);
    // the file came back: the next reload starts the unit again
    start_proc(&registry, spec.clone(), &root);
    let back = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
    assert!(!Arc::ptr_eq(&removed, &back), "the registry holds the new run");
    until("the unit waits", || status_of(&back) == "waiting");
    thread::sleep(Duration::from_millis(300));
    assert_eq!(status_of(&back), "waiting");
    drop(removed_ends);
    until("the unit starts once the run removed has ended", || status_of(&back) == "restarting");
    back.stop.store(true, Ordering::SeqCst);
    assert!(back.exited.within(Duration::from_secs(5)));
    let _ = fs::remove_dir_all(&root);
}

/// A unit stopped while it waits ends once the run before it has ended:
/// the unit started after it waits for both.
#[test]
fn a_unit_stopped_while_it_waits_ends_after_the_run_before_it() {
    let root = temp_root("chain");
    let spec = missing(&root, "connector:rsup5", Kind::Connector);
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let (_first, first_ends) = running(&registry, spec.clone());
    start_proc(&registry, spec.clone(), &root);
    let second = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
    until("the second run waits", || status_of(&second) == "waiting");
    start_proc(&registry, spec.clone(), &root);
    let third = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
    assert!(second.stop.load(Ordering::SeqCst), "the second run is stopped");
    until("the third run waits", || status_of(&third) == "waiting");
    thread::sleep(Duration::from_millis(300));
    assert!(!second.exited.within(Duration::ZERO), "the second waits for the first, stopped as it is");
    assert_eq!(status_of(&third), "waiting");

    drop(first_ends);
    assert!(second.exited.within(Duration::from_secs(5)), "the second ends once the first has");
    assert_eq!(status_of(&second), "stopped", "it took nothing");
    until("the third starts", || status_of(&third) == "restarting");
    third.stop.store(true, Ordering::SeqCst);
    assert!(third.exited.within(Duration::from_secs(5)));
    until("no thread runs the unit", || threads_named(&spec.name) == 0);
    let _ = fs::remove_dir_all(&root);
}

/// Starts of a unit one after the other: each stops the run before it,
/// and one supervisor is left, the one the registry holds.
#[test]
fn starts_one_after_the_other_leave_one_supervisor() {
    let root = temp_root("starts");
    let spec = missing(&root, "connector:rsup6", Kind::Connector);
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    let held = || registry.lock().unwrap().get(&spec.name).cloned().unwrap();
    start_proc(&registry, spec.clone(), &root);
    let first = held();
    until("the first run fails and waits", || status_of(&first) == "restarting");
    start_proc(&registry, spec.clone(), &root);
    start_proc(&registry, spec.clone(), &root);
    let third = held();
    assert!(first.stop.load(Ordering::SeqCst));
    assert!(first.exited.within(Duration::from_secs(5)), "its backoff ends on the stop");
    until("the last run starts", || status_of(&third) == "restarting");
    until("one thread runs the unit", || threads_named(&spec.name) == 1);
    assert_eq!(supervisors().get(&reads(&spec)).map(Vec::len), Some(1), "one supervisor reads its durable");
    third.stop.store(true, Ordering::SeqCst);
    assert!(third.exited.within(Duration::from_secs(5)));
    until("no thread runs the unit", || threads_named(&spec.name) == 0);
    assert!(!supervisors().contains_key(&reads(&spec)));
    let _ = fs::remove_dir_all(&root);
}

/// A unit refused at load takes the place of the run before it, which
/// is stopped.
#[test]
fn a_refusal_stops_the_run_it_replaces() {
    let root = temp_root("refuse");
    let spec = missing(&root, "connector:rsup2", Kind::Connector);
    let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
    start_proc(&registry, spec.clone(), &root);
    let first = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
    until("the first run fails and waits", || status_of(&first) == "restarting");
    refuse_proc(&registry, spec.clone(), "a test refusal".into());
    assert!(first.stop.load(Ordering::SeqCst), "the run before is stopped");
    let refused = registry.lock().unwrap().get(&spec.name).cloned().unwrap();
    assert_eq!(status_of(&refused), "failed");
    assert!(first.exited.within(Duration::from_secs(5)), "the run before ends");
    until("no thread runs the unit", || threads_named(&spec.name) == 0);
    let _ = fs::remove_dir_all(&root);
}

/// The watch of the versions starts a unit again for another version than the
/// one it read, and not for what the bucket held when it read.
#[test]
fn a_unit_starts_again_only_for_a_version_it_has_not_read() {
    let handle = Handle {
        spec: Spec {
            name: "flow:rsup4".into(),
            path: PathBuf::from("flows/rsup4.vjs"),
            pkg: "default".into(),
            kind: Kind::Flow,
            mtime: 0,
            digest: 0,
        },
        state: Mutex::new(state("starting")),
        stop: AtomicBool::new(false),
        removed: Default::default(),
        acts: Arc::default(),
        exited: Exited::default(),
        version: Mutex::default(),
        loaded: std::time::Instant::now(),
        text: Default::default(),
    };
    // told before the read began: the read sees it
    assert!(!handle.told_of_version(7));
    handle.reads_version();
    assert!(handle.has_read_version(None), "no second read");
    assert!(!handle.told_of_version(0), "read already");
    // told of another one during the read: it reads again
    handle.reads_version();
    assert!(!handle.told_of_version(4));
    assert!(!handle.has_read_version(Some(3)));
    handle.reads_version();
    assert!(!handle.told_of_version(4), "told during the read: compared as it ends");
    assert!(handle.has_read_version(Some(4)));
    assert!(!handle.told_of_version(4), "read already");
    assert!(handle.told_of_version(5), "a promote or an eviction since");
    // a bucket made again counts from 1
    handle.reads_version();
    assert!(handle.has_read_version(Some(50)));
    assert!(handle.told_of_version(1));
}

/// Whoever writes a version asks for the start, and the watch of the versions
/// does after: the unit starts once.
#[test]
fn a_version_starts_its_flow_once_whoever_asks() {
    let root = temp_root("ronce");
    let handle = |read: Option<u64>| {
        let handle = Arc::new(Handle {
            spec: Spec {
                name: "flow:ronce".into(),
                path: root.join("flows/ronce.vjs"),
                pkg: "default".into(),
                kind: Kind::Flow,
                mtime: 0,
                digest: 0,
            },
            state: Mutex::new(state("running")),
            stop: AtomicBool::new(false),
            removed: Default::default(),
            acts: Arc::default(),
            exited: Exited::default(),
            version: Mutex::default(),
            loaded: std::time::Instant::now(),
            text: Default::default(),
        });
        if read.is_some() {
            handle.reads_version();
            assert!(handle.has_read_version(read));
        }
        handle
    };
    let registry: Registry = Arc::new(Mutex::new(HashMap::from([("flow:ronce".to_string(), handle(Some(1)))])));
    let (key, starts) = (versions::key_for("flows/ronce.vjs"), AtomicUsize::new(0));
    thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                start_on_version_by(&registry, &root, &key, 2, |name| {
                    starts.fetch_add(1, Ordering::SeqCst);
                    // as a start does: a handle that has read nothing yet
                    registry.lock().unwrap().insert(name.to_string(), handle(None));
                });
            });
        }
    });
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    let _ = fs::remove_dir_all(&root);
}

/// A supervisor's wait on its backoff ends on a stop of its unit.
#[test]
fn a_backoff_ends_on_a_stop() {
    let handle = Handle {
        spec: Spec {
            name: "connector:rsup3".into(),
            path: PathBuf::from("connectors/rsup3.vjs"),
            pkg: "default".into(),
            kind: Kind::Connector,
            mtime: 0,
            digest: 0,
        },
        state: Mutex::new(state("restarting")),
        stop: AtomicBool::new(false),
        removed: Default::default(),
        acts: Arc::default(),
        exited: Exited::default(),
        version: Mutex::default(),
        loaded: std::time::Instant::now(),
        text: Default::default(),
    };
    let began = Instant::now();
    thread::scope(|s| {
        s.spawn(|| {
            thread::sleep(Duration::from_millis(100));
            handle.stop.store(true, Ordering::SeqCst);
        });
        sleep_unless_stopped(&handle, Duration::from_secs(30));
    });
    assert!(began.elapsed() < Duration::from_secs(2), "{:?}", began.elapsed());
}

/// A helper thread of an attempt, a detect unit's reader, is told to
/// stop and has ended once the attempt lets it go: it pulls nothing
/// once the attempt is over.
#[test]
fn a_helper_thread_has_ended_once_its_attempt_lets_it_go() {
    let stop = Arc::new(AtomicBool::new(false));
    let pulls = Arc::new(AtomicU64::new(0));
    let (asked, counted) = (stop.clone(), pulls.clone());
    let reader = thread::spawn(move || {
        while !asked.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(5));
        }
        // its last round, which ends after the stop
        thread::sleep(Duration::from_millis(300));
        counted.fetch_add(1, Ordering::SeqCst);
    });
    drop(Joined(stop.clone(), Some(reader)));
    assert!(stop.load(Ordering::SeqCst), "told to stop");
    assert_eq!(pulls.load(Ordering::SeqCst), 1, "its last round has ended");
}

/// The units whose file is not what runs: a file changed, a new one and one
/// gone, and neither a file as loaded nor a refused one.
#[test]
fn not_reloaded_names_what_a_reload_would_take() {
    let root = std::env::temp_dir().join(format!("vejas-not-reloaded-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let write = |rel: &str, text: &str| {
        let path = root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    };
    for rel in ["flows/a.vjs", "flows/b.vjs", "flows/kept.vjs", "packages/bad/flows/c.vjs"] {
        write(rel, "source \"vx.in\"\n");
    }
    write("packages/bad/package.vjs", "enabled = (\n");
    // as after a reload, with no thread: each unit loaded, the refused one stopped
    let registry = Registry::default();
    for spec in scan_all(&root) {
        refuse_proc(&registry, spec, "as loaded".into());
    }
    for (name, handle) in registry.lock().unwrap().iter() {
        handle.stop.store(name == "flow:bad:c", Ordering::SeqCst);
    }
    assert_eq!(not_reloaded(&registry, &root), Vec::<String>::new());

    let later = std::time::SystemTime::now() + Duration::from_secs(5);
    fs::File::options().write(true).open(root.join("flows/a.vjs")).unwrap().set_modified(later).unwrap();
    fs::remove_file(root.join("flows/b.vjs")).unwrap();
    write("flows/d.vjs", "source \"vx.in\"\n");
    assert_eq!(not_reloaded(&registry, &root), ["flow:a", "flow:b", "flow:d"]);
    // a unit refused and stopped runs nothing: its file edited does not wait
    let refused = "packages/bad/flows/c.vjs";
    fs::File::options().write(true).open(root.join(refused)).unwrap().set_modified(later).unwrap();
    assert_eq!(not_reloaded(&registry, &root), ["flow:a", "flow:b", "flow:d"]);
    // the refusal solved, it is named until a reload starts it
    write("packages/bad/package.vjs", "");
    assert_eq!(not_reloaded(&registry, &root), ["flow:a", "flow:b", "flow:bad:c", "flow:d"]);
    fs::remove_dir_all(&root).unwrap();
}

/// Two files that swap their names keep their times, and each unit's file is
/// another: the text tells.
#[test]
fn a_file_of_another_text_at_the_same_time_is_changed() {
    let root = temp_root("swapped");
    let now = std::time::SystemTime::now();
    let dirs = ["flows", "connectors", "detects"];
    let file = |dir: &str, name: &str| root.join(dir).join(format!("{name}.{}", if dir == "detects" { "vpl" } else { "vjs" }));
    for dir in dirs {
        fs::create_dir_all(root.join(dir)).unwrap();
        for name in ["one", "two"] {
            fs::write(file(dir, name), format!("# {name}\n")).unwrap();
            fs::File::options().write(true).open(file(dir, name)).unwrap().set_modified(now).unwrap();
        }
    }
    let registry = Registry::default();
    for spec in scan_all(&root) {
        refuse_proc(&registry, spec, "as loaded".into());
    }
    for handle in registry.lock().unwrap().values() {
        handle.stop.store(false, Ordering::SeqCst);
    }
    assert_eq!(not_reloaded(&registry, &root), Vec::<String>::new());
    for dir in dirs {
        let aside = root.join(dir).join("aside");
        fs::rename(file(dir, "one"), &aside).unwrap();
        fs::rename(file(dir, "two"), file(dir, "one")).unwrap();
        fs::rename(&aside, file(dir, "two")).unwrap();
    }
    assert_eq!(not_reloaded(&registry, &root).len(), 6);
    fs::remove_dir_all(&root).unwrap();
}

/// While a file that changed on the disk waits for a reload, no write takes
/// it along: what each door refuses, by the units that wait.
#[test]
fn a_write_is_refused_while_another_file_waits_for_a_reload() {
    let root = std::env::temp_dir().join(format!("vejas-write-unreloaded-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let write = |rel: &str, text: &str| {
        let path = root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    };
    write("flows/a.vjs", "source \"vx.a\"\nLEVEL = 1\n");
    write("flows/b.vjs", "source \"vx.b\"\nLEVEL = 1\n");
    write("templates/shop/flows/hi.vjs", "source \"vx.hi\"\n");
    write("packages/there/flows/hi.vjs", "source \"vx.old\"\n");
    // as after a reload, with no thread
    let registry = Registry::default();
    for spec in scan_all(&root) {
        refuse_proc(&registry, spec, "as loaded".into());
    }
    for handle in registry.lock().unwrap().values() {
        handle.stop.store(false, Ordering::SeqCst);
    }
    let later = std::time::SystemTime::now() + Duration::from_secs(5);
    let touch = |rel: &str| fs::File::options().write(true).open(root.join(rel)).unwrap().set_modified(later).unwrap();
    let text = |rel: &str| fs::read_to_string(root.join(rel)).unwrap();
    let refused = |answer: Result<Value, Refused>, names: &str| {
        let Refused(code, why) = answer.expect_err("refused");
        let says = format!("no reload took yet: {names}. Nothing was written: reload first (POST /reload)");
        assert!(code == 409 && why.contains(&says), "{code} {why}");
    };
    let file = |rel: &str| root.join(rel);
    let save = |rel: &str| write_file(&registry, &root, &file(rel), "source \"vx.new\"\n", None, "test");
    let set = |rel: &str| set_literal_now(&registry, &root, rel, "LEVEL", None, &json!(2), None, "test");
    let back = |rel: &str| rollback_literal(&registry, &root, rel, "LEVEL", None, "test");
    let made = |slug: &str, force| provision(&registry, &root, "shop", slug, &serde_json::Map::new(), force, "test");

    touch("flows/a.vjs");
    let before = (text("flows/a.vjs"), text("flows/b.vjs"), text("packages/there/flows/hi.vjs"));
    for rel in ["flows/a.vjs", "flows/b.vjs"] {
        refused(set(rel), "flow:a");
        refused(back(rel), "flow:a");
    }
    refused(save("flows/b.vjs"), "flow:a");
    refused(save("flows/c.vjs"), "flow:a");
    refused(made("new", false), "flow:a");
    refused(made("there", true), "flow:a");
    assert_eq!((text("flows/a.vjs"), text("flows/b.vjs"), text("packages/there/flows/hi.vjs")), before);
    assert!(!file("flows/c.vjs").exists() && !file("packages/new").exists());

    // a unit's own file does not stand in the way of the text that replaces
    // it, nor of a provisioning that writes it
    let own = units_of(&registry, &root, &[file("flows/a.vjs"), file("packages/there/flows/hi.vjs")]);
    assert_eq!(own.len(), 2, "{own:?}");
    assert!(refuse_unreloaded(&registry, &root, Vec::new(), |name| !own.contains(name)).is_ok());
    // a write under way stands in nobody's way, and counts again once over
    let under_way = refuse_unreloaded(&registry, &root, vec![file("flows/a.vjs")], |name| !own.contains(name)).unwrap();
    assert!(refuse_unreloaded(&registry, &root, Vec::new(), |_| true).is_ok());
    drop(under_way);
    assert!(refuse_unreloaded(&registry, &root, Vec::new(), |_| true).is_err());
    fs::remove_file(file("flows/a.vjs")).unwrap();
    assert!(units_of(&registry, &root, &[file("flows/a.vjs")]).contains("flow:a"));
    fs::remove_dir_all(&root).unwrap();
}

/// A write says when its unit does not run, and why; nothing of one that runs.
#[test]
fn a_write_says_when_its_unit_does_not_run() {
    let root = std::env::temp_dir().join(format!("vejas-write-not-running-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    for dir in ["flows", "connectors", "packages/off/flows"] {
        fs::create_dir_all(root.join(dir)).unwrap();
    }
    fs::write(root.join("packages/off/package.vjs"), "ENABLED = false\n").unwrap();
    let registry = Registry::default();
    let write = |rel: &str, text: &str| {
        write_file(&registry, &root, &root.join(rel), text, None, "test").map_err(|refused| refused.1).unwrap()
    };
    let api = "LEVEL = 1\napi \"GET /one\"\nrespond 200, {n: LEVEL}\n";
    let runs = write("flows/a.vjs", api);
    assert_eq!((&runs["not_running"], &runs["starting"]), (&Value::Null, &Value::Null), "{runs}");
    let why = |answer: &Value| (answer["not_running"]["unit"].clone(), answer["not_running"]["reason"].clone());
    let taken = write("flows/b.vjs", api);
    assert_eq!(why(&taken), (json!("flow:b"), json!("its route, GET /one, is that of flow:a")), "{taken}");
    let set = set_literal_now(&registry, &root, "flows/b.vjs", "LEVEL", None, &json!(2), None, "test");
    assert_eq!(why(&set.map_err(|refused| refused.1).unwrap()).0, "flow:b");
    let off = write("packages/off/flows/c.vjs", "source \"vx.c\"\n");
    assert_eq!(off["not_running"]["unit"], "flow:off:c", "{off}");
    assert!(off["not_running"]["reason"].as_str().unwrap().contains("ENABLED"), "{off}");
    let keyless = write("connectors/crm.vjs", "driver \"http-out\"\nSUBJECT = \"vx.crm\"\nURL = secret(\"crm/unset-url\")\n");
    assert_eq!(keyless["not_running"]["unit"], "connector:crm", "{keyless}");
    assert!(keyless["not_running"]["reason"].as_str().unwrap().contains("crm/unset-url"), "{keyless}");
    // a file that gives no unit
    let fixture = write("flows/a.input.json", "{}");
    assert_eq!((&fixture["not_running"], &fixture["starting"]), (&Value::Null, &Value::Null), "{fixture}");
    for handle in registry.lock().unwrap().values() {
        handle.stop.store(true, Ordering::SeqCst);
    }
    fs::remove_dir_all(&root).unwrap();
}

/// A unit started again runs the text it was loaded with, and so do the
/// restarts that a secret asks for: only a reload takes the file as it is.
#[test]
fn a_unit_runs_what_was_loaded_until_a_reload() {
    let root = temp_root("held");
    fs::create_dir_all(root.join("flows")).unwrap();
    let path = root.join("flows/held.vjs");
    let naming = |secret: &str| format!("source \"vx.held\"\nKEY = secret(\"held/{secret}\")\n");
    fs::write(&path, naming("old")).unwrap();
    let registry = Registry::default();
    reload(&registry, &root);
    let text = || registry.lock().unwrap()["flow:held"].text().unwrap().to_string();
    fs::write(&path, naming("new")).unwrap();
    let later = std::time::SystemTime::now() + Duration::from_secs(5);
    fs::File::options().write(true).open(&path).unwrap().set_modified(later).unwrap();

    let users = |secret: &str| restart_users(&registry, &root, &[format!("held/{secret}")], true);
    assert_eq!(users("new"), Vec::<String>::new(), "named by the file alone");
    assert_eq!(users("old"), ["flow:held"], "named by the text that runs");
    let unit = || registry.lock().unwrap()["flow:held"].clone();
    let loaded = unit().loaded;
    assert!(restart_unit(&registry, &root, "flow:held"));
    assert_eq!(text(), naming("old"));
    assert_eq!(unit().loaded, loaded);
    // a start on another version is a load, of the same text
    until("its version read", || unit().told_of_version(2));
    start_on_version(&registry, &root, &versions::key_for("flows/held.vjs"), 2);
    assert!(unit().loaded > loaded && text() == naming("old"));
    assert_eq!(not_reloaded(&registry, &root), ["flow:held"]);
    reload(&registry, &root);
    assert_eq!(text(), naming("new"));
    assert_eq!(not_reloaded(&registry, &root), Vec::<String>::new());
    for handle in registry.lock().unwrap().values() {
        handle.stop.store(true, Ordering::SeqCst);
    }
    assert!(!restart_unit(&registry, &root, "flow:held"), "a stopped unit stays so");
    let _ = fs::remove_dir_all(&root);
}

/// A rule that does not load waits for a reload, its file corrected or not.
#[test]
fn a_rule_that_does_not_load_waits_for_a_reload() {
    let root = temp_root("unloadable");
    fs::create_dir_all(root.join("detects")).unwrap();
    let path = root.join("detects/unloadable.vpl");
    fs::write(&path, "stream = = =\n").unwrap();
    let registry = Registry::default();
    reload(&registry, &root);
    let unit = || registry.lock().unwrap()["detect:unloadable"].clone();
    let first = unit();
    until("refused", || status_of(&first) == "failed");
    fs::write(&path, "stream S = E\n    .emit(n: 1)\n").unwrap();
    let later = std::time::SystemTime::now() + Duration::from_secs(5);
    fs::File::options().write(true).open(&path).unwrap().set_modified(later).unwrap();
    // longer than the look of a supervisor that waits
    thread::sleep(Duration::from_millis(700));
    assert_eq!(status_of(&first), "failed");
    assert_eq!(not_reloaded(&registry, &root), ["detect:unloadable"]);
    reload(&registry, &root);
    assert_ne!(&*unit().text().unwrap(), &*first.text().unwrap());
    until("the run it replaces has ended", || first.exited.within(Duration::ZERO));
    unit().stop.store(true, Ordering::SeqCst);
    let _ = fs::remove_dir_all(&root);
}

/// A package's switch that is not the loaded one is not taken by a write of
/// one of its files, and a write of a file that is not there says so.
#[test]
fn a_write_takes_no_switch_and_misses_no_file() {
    let root = std::env::temp_dir().join(format!("vejas-write-switch-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("packages/p/flows")).unwrap();
    let hi = root.join("packages/p/flows/hi.vjs");
    let switch = root.join("packages/p/package.vjs");
    fs::write(&hi, "source \"vx.hi\"\nLEVEL = 1\n").unwrap();
    fs::write(&switch, "ENABLED = false\n").unwrap();
    let registry = Registry::default();
    reload_now(&registry, &root);
    let save = || write_file(&registry, &root, &hi, "source \"vx.new\"\n", None, "test");
    // loaded off, and on in the file: the write would start the package
    fs::write(&switch, "ENABLED = true\n").unwrap();
    assert!(own_units(&registry, &root, std::slice::from_ref(&hi)).is_empty());
    let Refused(code, why) = save().expect_err("refused");
    assert!(code == 409 && why.contains("flow:p:hi"), "{code} {why}");
    // a write under way of the switch holds the units of its folder
    assert!(units_of(&registry, &root, std::slice::from_ref(&switch)).contains("flow:p:hi"));
    assert_eq!(fs::read_to_string(&hi).unwrap(), "source \"vx.hi\"\nLEVEL = 1\n");

    let none = "packages/p/flows/none.vjs";
    for answer in [
        set_literal_now(&registry, &root, none, "LEVEL", None, &json!(2), None, "test"),
        rollback_literal(&registry, &root, none, "LEVEL", None, "test"),
    ] {
        let Refused(code, why) = answer.expect_err("refused");
        assert_eq!((code, why), (404, format!("there is no {none}")));
    }
    fs::remove_dir_all(&root).unwrap();
}
