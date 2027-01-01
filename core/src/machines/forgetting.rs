//! A machine that will not come back is forgotten: the servers stop counting
//! it, and make its copies again on the others. `cluster forget` asks for it,
//! and `cluster invite --in-place-of` once the new machine is there. A machine
//! that is started again after that comes as one more, with a vote of its own,
//! and the servers remove what it kept. Those before 2.15 can count it again
//! for the streams and the consumers that it had: it is forgotten once no one
//! counts it.

use std::path::PathBuf;
use std::thread;
use std::time::{Duration, Instant};

use super::asking::{self, Folder};
use super::status::Leaving;

/// How long the servers are given to forget a machine.
const WITHIN: Duration = Duration::from_secs(30);

/// What `cluster forget` is asked.
#[derive(Debug, PartialEq)]
pub(crate) struct Forget {
    pub(crate) name: String,
    pub(crate) dir: PathBuf,
    /// The streams and the consumers that it alone has a copy of can go with it.
    pub(crate) only_copies: bool,
}

/// Where the servers are with it.
#[derive(Debug, PartialEq)]
pub(crate) enum Step {
    /// No server names the machine any more.
    Forgotten,
    /// It is there: it is not to be forgotten.
    Up,
    /// Not yet, and why.
    Waits(String),
}

/// Look at the cluster, and ask its servers to forget the machine `name` when
/// they can ([`super::status::Seen::leaving`]). It is forgotten when a look
/// finds it nowhere, whatever they answered before.
pub(crate) fn step(folder: &Folder, name: &str, successor: Option<&str>, accepted: &dyn Fn(&str) -> bool) -> Step {
    let leaving = match asking::look(folder) {
        Ok(seen) => seen.leaving(name, successor, accepted),
        Err(_) => return Step::Waits("no server answers".into()),
    };
    match leaving {
        Leaving::Unknown => Step::Forgotten,
        Leaving::Up => Step::Up,
        Leaving::Not(why) => Step::Waits(why),
        Leaving::Can(id) => asked(asking::remove(folder, name, &id)),
        Leaving::Named(streams) => asked(asking::take_from(folder, name, &streams)),
        Leaving::Counted(counted) => asked(asking::count_again(folder, &counted)),
    }
}

/// What has been asked is not done before a look says so.
fn asked(answer: Result<(), String>) -> Step {
    Step::Waits(answer.err().unwrap_or_else(|| "the servers have not done it yet".into()))
}

impl Forget {
    pub(crate) fn run(&self) -> Result<i32, String> {
        let (name, accepted) = (&self.name, |_: &str| self.only_copies);
        let folder = asking::read(&self.dir)?;
        if folder.me.name == *name {
            return Err(format!("{name} is the machine of this folder. `docker compose down` here, then `vejas-runtime cluster forget {name}` on another one"));
        }
        let seen = asking::look(&folder).map_err(|quiet| quiet.said().trim_end().to_string())?;
        match seen.leaving(name, None, &accepted) {
            Leaving::Can(_) | Leaving::Named(_) | Leaving::Counted(_) => {}
            Leaving::Not(why) => return Err(why),
            Leaving::Up => return Err(up(name)),
            Leaving::Unknown => return Err(format!("the bus knows no machine {name}, only {}", seen.names())),
        }
        let highest = seen.highest(name);
        let (since, mut last) = (Instant::now(), String::new());
        while since.elapsed() < WITHIN {
            match step(&folder, name, None, &accepted) {
                Step::Forgotten => {
                    println!("{name} is forgotten.\n");
                    let ended = asking::status(&self.dir);
                    if highest {
                        println!("{}", again(name));
                    }
                    return ended;
                }
                Step::Up => return Err(up(name)),
                Step::Waits(why) => last = why,
            }
            thread::sleep(Duration::from_secs(1));
        }
        Err(late(name, &last))
    }
}

/// What is said when the time is over, with the last reason.
fn late(name: &str, last: &str) -> String {
    let last = last.trim_end_matches('.');
    format!("{name} is not forgotten after {} s: {last}. `vejas-runtime cluster status` says how the others are", WITHIN.as_secs())
}

fn up(name: &str) -> String {
    format!("{name} is up. If it is to go, there first: `docker compose down`")
}

/// What is said when the machine of the highest number is forgotten: the next
/// new machine is given its name.
fn again(name: &str) -> String {
    format!("If {name} is started again, it comes back as one more machine: remove its folder there before another machine gets its name.")
}

#[cfg(test)]
#[path = "../tests/machines/forgetting.rs"]
mod tests;
