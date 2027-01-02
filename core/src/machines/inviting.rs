//! `cluster invite`: a machine of the cluster makes an invitation, gives the
//! files to the one machine that comes with it, and stays until that machine is
//! in the cluster. The invitation is in this process alone: to stop it is to
//! withdraw it.

use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use vejas_connector::bus::{Bus, Subscription};

use crate::ready::VERSIONS_UNREAD;

use super::asking::{self, Door, Folder};
use super::exchange::{Happened, Inviter};
use super::files::{self, counted};
use super::folder::{image, CONTAINERS_FILE, SERVER_FILE};
use super::forgetting::{self, Step};
use super::here;
use super::invitation::Invitation;
use super::status::{again, begun, named, Runtime};

/// How long a new machine can be silent before it has every file: as long as it
/// asks again for one answer.
const SILENT: Duration = Duration::from_secs(60);
/// When a person is told what can keep a machine from coming.
const LATE: Duration = Duration::from_secs(60);
/// How long a cluster that lacks no machine has to settle before the last words
/// say how it is.
const SETTLES_WITHIN: Duration = Duration::from_secs(15);

/// What an `invite` that is stopped leaves to be done. The handler of Ctrl+C
/// reads it from a thread of its own, hence the lock.
static LEFT: Mutex<String> = Mutex::new(String::new());

/// The last words of an `invite` that is stopped.
pub(crate) fn stopped() -> String {
    format!("stopped: the invitation serves nobody now{}", LEFT.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
}

/// Say from now on that the machine `lost` is still to be forgotten, or, with
/// none, that nothing is.
fn leaves(lost: Option<&str>) {
    let left = lost.map(|lost| format!(". {lost} is not forgotten yet: `vejas-runtime cluster status` says what to do"));
    *LEFT.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = left.unwrap_or_default();
}

/// What `cluster invite` is asked.
#[derive(Debug, PartialEq)]
pub(crate) struct Invite {
    pub(crate) dir: PathBuf,
    /// The lost machine that the new one replaces.
    pub(crate) instead: Option<String>,
    /// It has the name of that one too, which is not forgotten.
    pub(crate) again: bool,
    /// What that one alone may have can be lost.
    pub(crate) only_copies: bool,
    /// How long the invitation can be used.
    pub(crate) within: Duration,
}

impl Invite {
    pub(crate) fn run(&self) -> Result<i32, String> {
        let folder = asking::read(&self.dir)?;
        let quiet = |quiet: super::status::Quiet| quiet.said().trim_end().to_string();
        let seen = asking::look(&folder).map_err(quiet)?;
        let place = seen.place(self.instead.as_deref(), self.again)?;
        if let Some(why) = self.instead.as_deref().filter(|_| self.again && !self.only_copies).and_then(|name| seen.only_there(name)) {
            return Err(why);
        }
        // what cannot be sent is said before there is an invitation
        let sent = files::read(&self.dir)?;
        let images = fs::read_to_string(self.dir.join(CONTAINERS_FILE)).unwrap_or_default();
        self.completes(&folder)?;
        let (passwords, ports) = (&folder.cluster.passwords, folder.cluster.ports);
        let invitation = Invitation::new(SocketAddr::new(folder.me.address, ports.bus), &passwords.join, here::random()?)?;
        // the new machine asks the server of this one, so it is heard there
        let own = [folder.me.address];
        let bus = asking::connect(&folder, &own, "vejas", &passwords.vejas).map_err(quiet)?;
        let heard = bus.subscribe(&invitation.subject())?;
        let sys = asking::connect(&folder, &own, "sys", &passwords.sys).map_err(quiet)?;

        let lost = self.instead.as_deref().filter(|_| !self.again).map(|name| Lost {
            name,
            waits: seen.waits_for(name),
            only: seen.hidden.clone().unwrap_or_default(),
            short: seen.short_of(name, &place.name),
        });
        let who = match self.again {
            true => comes_again(&place.name, &seen.holders(), &seen.awaited(), seen.lost_with(&place.name).as_deref()),
            false => comes(&place.name, lost.as_ref()),
        };
        print!("{}", said(&who, &invitation, image(&images), self.within));
        let size = counted(sent.files, sent.bytes);
        drop(sent);
        let read = || files::read(&self.dir);
        let inviter = Inviter::new(&invitation, &place, folder.cluster.public, &read);
        let mut serving = Serving { heard, inviter, bus, name: &place.name, within: self.within, size };
        let address = serving.guest()?;
        serving.gives(address)?;
        serving.comes(&sys, address, &folder)?;
        // with too few machines up, no wait ends it: another invitation does
        if let Some(Lost { name, only, waits, short: None }) = lost {
            serving.replaces(name, &[only, waits].concat(), &folder)?;
        }
        serving.starts(address, &folder)?;
        println!();
        if self.again {
            let seen = asking::look(&folder).map_err(quiet)?;
            let others = seen.awaited();
            others.first().into_iter().for_each(|next| println!("{}\n", awaits(&others, &again(next, seen.lost_with(next).is_some()))));
        }
        asking::status_after(&self.dir, SETTLES_WITHIN)?;
        Ok(0)
    }

    /// Complete the list of the first machine's server, which reads it at its
    /// next start. One that is complete, or that a person wrote, stays as it is.
    fn completes(&self, folder: &Folder) -> Result<(), String> {
        let path = self.dir.join(SERVER_FILE);
        let not = |e: std::io::Error| {
            format!("the list `routes` of `{SERVER_FILE}` cannot be completed, which comes before another machine: {e}")
        };
        match folder.cluster.completed(&folder.me, &fs::read_to_string(&path).map_err(not)?) {
            Some(text) => here::rewritten(&path, &text).map_err(not),
            None => Ok(()),
        }
    }
}

/// What is said when `others` are to come again after this one, the first of
/// them by the command `next`.
fn awaits(others: &[String], next: &str) -> String {
    let has = if others.len() == 1 { "has" } else { "have" };
    format!("Nothing goes on before {} {has} come too: {next}", named(others))
}

/// The machine that the new one replaces. Of the streams and the consumers:
struct Lost<'a> {
    name: &'a str,
    /// what had its only copy there,
    only: Vec<String>,
    /// and what waits for it.
    waits: Vec<String>,
    /// Why it is not forgotten yet once the new machine is there.
    short: Option<String>,
}

/// An invitation that waits on the bus for its machine.
struct Serving<'a> {
    heard: Subscription,
    inviter: Inviter<'a>,
    bus: Bus,
    /// The new machine's.
    name: &'a str,
    /// How long each thing that a person does is waited for.
    within: Duration,
    /// The files, as a person reads it.
    size: String,
}

impl Serving<'_> {
    /// Answer the next request, if one comes in `wait`, and say what is to be
    /// said of it. Gives whether it was answered, and what it was.
    fn answer(&mut self, wait: Duration) -> Result<(bool, Option<Happened>), String> {
        let request = match self.heard.next_timeout(wait) {
            Ok(request) => request,
            Err(why) if why == "timed out" => return Ok((false, None)),
            Err(why) => return Err(format!("the way to the bus is lost ({why}), and the invitation with it: make another")),
        };
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64;
        let (answer, happened) = self.inviter.heard(&request.data, now);
        let answered = answer.is_some();
        if let Some(answer) = answer {
            // it is asked for again
            if let Err(why) = request.respond(answer) {
                eprintln!("an answer could not be sent: {why}");
            }
        }
        match &happened {
            Some(Happened::Asks(address)) => println!("{address} asks to join: it is {}", self.name),
            Some(Happened::Refused(why)) => println!("a machine was refused: {why}"),
            Some(Happened::Another) => println!("{ANOTHER}"),
            Some(Happened::Written) => println!("sent: {}", self.size),
            Some(Happened::Unsent(_) | Happened::Given) | None => {}
        }
        Ok((answered, happened))
    }

    /// Wait for the machine that uses the invitation. Gives its address.
    fn guest(&mut self) -> Result<IpAddr, String> {
        let until = Instant::now() + self.within;
        loop {
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(format!("nobody used the invitation in {}: it is withdrawn. Make another once the new machine is there", lasting(self.within)));
            }
            match self.answer(left)?.1 {
                Some(Happened::Asks(address)) => return Ok(address),
                Some(Happened::Unsent(why)) => {
                    // the new machine is told before this one goes
                    self.bus.read_by_the_server()?;
                    return Err(why);
                }
                _ => {}
            }
        }
    }

    /// Give the files, for as long as they are asked for: the invitation's time
    /// was to begin in.
    fn gives(&mut self, address: IpAddr) -> Result<(), String> {
        let mut last = Instant::now();
        while last.elapsed() < SILENT {
            match self.answer(SILENT.saturating_sub(last.elapsed()))? {
                (_, Some(Happened::Given)) => return Ok(()),
                (true, _) => last = Instant::now(),
                _ => {}
            }
        }
        Err(format!(
            "{address} has stopped asking before it had all the files: nothing is written there. \
             The invitation is withdrawn: make another, and run `join` with it"
        ))
    }

    /// Wait until the server of the new machine is in the cluster.
    fn comes(&mut self, sys: &Bus, address: IpAddr, folder: &Folder) -> Result<(), String> {
        let (name, ports) = (self.name, folder.cluster.ports);
        let is_it = |server: &serde_json::Value| {
            server["data"]["server_name"] == name && server["data"]["host"].as_str().and_then(|host| host.parse().ok()) == Some(address)
        };
        self.until(
            || {
                let answers = asking::each(sys, "$SYS.REQ.SERVER.PING.VARZ", "{}", |all| all.iter().any(is_it));
                answers.iter().any(is_it).then_some(()).ok_or(String::new())
            },
            &format!("{name} is not there"),
            |_| format!("{name}: its server is not there yet. {} and {} of each machine must be open to the others", ports.bus, ports.routes),
        )?;
        println!("{name}: its server is in the cluster");
        Ok(())
    }

    /// Have the servers forget the machine that the new one replaces, once they
    /// count the new one: its copies go there. `told` is what a person was told
    /// loses by it. One that is back by then stays.
    fn replaces(&mut self, lost: &str, told: &[String], folder: &Folder) -> Result<(), String> {
        let (name, mut back) = (self.name, false);
        let accepted = |kept: &str| told.iter().any(|said| said == kept);
        leaves(Some(lost));
        self.until(
            || match forgetting::step(folder, lost, Some(name), &accepted) {
                Step::Forgotten => Ok(()),
                Step::Up => {
                    back = true;
                    Ok(())
                }
                Step::Waits(why) => Err(why),
            },
            &format!("{lost} is not forgotten"),
            |why| format!("{lost} is not forgotten yet: {why}"),
        )?;
        leaves(None);
        println!("{}", if back { stays(lost) } else { format!("{lost} is forgotten: its copies go to {name}") });
        Ok(())
    }

    /// Wait until the runtime of the new machine is ready. It reads the
    /// published versions first, which the bus cannot give while a machine is
    /// missing: one that has only this to wait for is enough then.
    fn starts(&mut self, address: IpAddr, folder: &Folder) -> Result<(), String> {
        let name = self.name;
        if folder.door == Door::ClientCertificates {
            println!("{name}: its runtime asks for a client certificate, which this command does not have: ask its /readyz yourself");
            return Ok(());
        }
        let (at, mut waits) = (SocketAddr::new(address, folder.cluster.ports.http), false);
        self.until(
            || match asking::runtime(at, folder.door) {
                Runtime::Ready => Ok(()),
                Runtime::NotReady(why) if why == VERSIONS_UNREAD && asking::look(folder).is_ok_and(|seen| seen.lacks()) => {
                    waits = true;
                    Ok(())
                }
                Runtime::NotReady(why) => Err(format!("is not ready: {why}")),
                _ => Err("does not answer".into()),
            },
            &format!("{name} is not ready"),
            |why| format!("{name}: its runtime {why}. There: `docker compose logs vejas`"),
        )?;
        println!("{name}: its runtime {}", if waits { "runs, and waits for another machine" } else { "is ready" });
        Ok(())
    }

    /// Answer the new machine until `done`, whose error says what is missing: a
    /// person is told of it `late`, once. `not` is what is said when the time is
    /// over.
    fn until(&mut self, mut done: impl FnMut() -> Result<(), String>, not: &str, late: impl Fn(&str) -> String) -> Result<(), String> {
        let (since, mut told) = (Instant::now(), false);
        loop {
            self.answer(Duration::from_secs(1))?;
            let Err(why) = done() else { return Ok(()) };
            if since.elapsed() >= self.within {
                return Err(format!("{not} after {}. `vejas-runtime cluster status` says how the cluster is, and what to do", lasting(self.within)));
            }
            if since.elapsed() >= LATE && !told {
                println!("{}", late(&why));
                told = true;
            }
        }
    }
}

/// What is said of a second run of `join` with an invitation.
const ANOTHER: &str = "another `join` came with this invitation, and got nothing: it serves the first alone. \
                       To run `join` again, make another invitation. If one of the two was not you, someone else has this one: Ctrl+C";

/// What is said of a lost machine that is up again before it is forgotten.
fn stays(lost: &str) -> String {
    format!(
        "{lost} is back, so it is not forgotten, and is one machine more. \
         To take it away: `docker compose down` there, then `vejas-runtime cluster forget {lost}` here"
    )
}

/// What the machine `name` is for the cluster, and what goes with the one that
/// it replaces.
fn comes(name: &str, lost: Option<&Lost>) -> String {
    let mut lines = String::new();
    let mut who = format!("The new machine will be {name}.");
    if let Some(Lost { name: lost, only, waits, short }) = lost {
        for kept in only {
            lines += &begun(format!(
                "{kept} had its only copy on {lost}: once {lost} is forgotten, it begins again with nothing. \
                 If the disk of {lost} can be read, start {lost} again instead.\n"
            ));
        }
        for kept in waits {
            lines += &begun(format!(
                "{kept} waits for {lost}: once {lost} is forgotten it goes on from the copies that are left, which may lack its last \
                 messages. If the disk of {lost} can be read, start {lost} again instead.\n"
            ));
        }
        who = match short {
            None => format!("The new machine will be {name}, in the place of {lost}: {lost} is forgotten once {name} is there."),
            Some(short) => format!("{who} {short}"),
        };
    }
    lines + &who
}

/// What is said of a machine that comes with the name of a lost one, for when
/// those that are `lost` are not anywhere, and what is left is on the machines
/// `left`. `with` is what no machine that is up has, and that the lost one may
/// have.
fn comes_again(name: &str, left: &[String], lost: &[String], with: Option<&str>) -> String {
    let (one, nobody) = (left.len() == 1, left.is_empty());
    let left = named(left);
    let (has, it, them) = if one { ("has", "it", "it") } else { ("have", "they", "them") };
    let mut lines = match lost {
        // a cluster that has nothing may know of none
        [] => Vec::new(),
        [lost] => vec![format!("This is for {lost} lost for good. If its disk can be read, start it again instead: everything goes on.")],
        several => {
            let they_go_on = if nobody { String::new() } else { format!(" If they run where {left} cannot reach them, they go on without {them}.") };
            vec![format!(
                "This is for {} lost for good. If the disk of one can be read, start that one again instead: everything goes on.{they_go_on}",
                named(several)
            )]
        }
    };
    if let Some(what) = with {
        lines.push(format!("No machine that is up has {what}: with {name}, all of it is lost."));
    }
    if !nobody {
        lines.push(format!(
            "What {left} {has} is what is left. What {it} did not have yet when the others stopped is lost, even if its sender was told \
             that it was stored."
        ));
    }
    lines.push(format!("The former {name} must never start again: two machines would have one name."));
    lines.push(format!("The new machine will be {name} again, and begins empty."));
    lines.join("\n")
}

/// What is printed once the invitation waits: `who` comes, the line that a
/// person copies, in its two forms, and what it is worth.
fn said(who: &str, invitation: &Invitation, image: &str, within: Duration) -> String {
    let word = invitation.word();
    format!(
        "{who} On the new machine, in the folder that will be its own:\n\n  \
           vejas-runtime cluster join {word}\n\n\
         or, without the program:\n\n  \
           docker run --rm --network host --user \"$(id -u):$(id -g)\" -v \"$PWD\":/node -w /node {image} vejas-runtime cluster join {word}\n\n\
         Whoever has this line gets the passwords of the cluster: send it by a private way.\n\
         It works once, for {}. Ctrl+C withdraws it.\n\n",
        lasting(within)
    )
}

/// "15 minutes", "1 hour".
fn lasting(time: Duration) -> String {
    let (count, unit) = match time.as_secs() / 60 {
        minutes if minutes % 60 == 0 => (minutes / 60, "hour"),
        minutes => (minutes, "minute"),
    };
    format!("{count} {unit}{}", if count == 1 { "" } else { "s" })
}

#[cfg(test)]
#[path = "../tests/machines/inviting.rs"]
mod tests;
