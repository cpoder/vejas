//! `cluster invite`: a machine of the cluster makes an invitation, gives the
//! files to the one machine that comes with it, and stays until that machine is
//! in the cluster. The invitation is in this process alone: to stop it is to
//! withdraw it.

use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::json;
use vejas_connector::bus::{Bus, Subscription};

use super::asking::{self, Folder};
use super::exchange::{Happened, Inviter, Place};
use super::files::{self, counted};
use super::folder::{image, CONTAINERS_FILE};
use super::here;
use super::invitation::Invitation;
use super::status::Runtime;

/// How long a new machine can be silent before it has every file: as long as it
/// asks again for one answer.
const SILENT: Duration = Duration::from_secs(60);
/// When a person is told what can keep a machine from coming.
const LATE: Duration = Duration::from_secs(60);

/// What `cluster invite` is asked.
#[derive(Debug, PartialEq)]
pub(crate) struct Invite {
    pub(crate) dir: PathBuf,
    /// The lost machine that the new one replaces.
    pub(crate) instead: Option<String>,
    /// How long the invitation can be used.
    pub(crate) within: Duration,
}

impl Invite {
    pub(crate) fn run(&self) -> Result<i32, String> {
        let folder = asking::read(&self.dir)?;
        let quiet = |quiet: super::status::Quiet| quiet.said().trim_end().to_string();
        let seen = asking::look(&folder).map_err(quiet)?;
        let place = seen.place(self.instead.as_deref())?;
        // what cannot be sent is said before there is an invitation
        let sent = files::read(&self.dir)?;
        let images = fs::read_to_string(self.dir.join(CONTAINERS_FILE)).unwrap_or_default();
        let (passwords, ports) = (&folder.cluster.passwords, folder.cluster.ports);
        let invitation = Invitation::new(SocketAddr::new(folder.me.address, ports.bus), &passwords.join, here::random()?)?;
        // the new machine asks the server of this one, so it is heard there
        let own = [folder.me.address];
        let bus = asking::connect(&folder, &own, "vejas", &passwords.vejas).map_err(quiet)?;
        let heard = bus.subscribe(&invitation.subject())?;
        let sys = asking::connect(&folder, &own, "sys", &passwords.sys).map_err(quiet)?;

        print!("{}", said(&place, self.instead.is_some(), seen.hidden.as_deref().unwrap_or_default(), &invitation, image(&images), self.within));
        let size = counted(sent.files, sent.bytes);
        drop(sent);
        let read = || files::read(&self.dir);
        let inviter = Inviter::new(&invitation, &place, folder.cluster.public, &read);
        let mut serving = Serving { heard, inviter, bus, name: &place.name, within: self.within, size };
        let address = serving.guest()?;
        serving.gives(address)?;
        serving.comes(&sys, address, &folder)?;
        serving.starts(address, &folder)?;
        println!();
        asking::status(&self.dir)?;
        Ok(0)
    }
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
                let answers = asking::each(sys, "$SYS.REQ.SERVER.PING.VARZ", json!({}), |all| all.iter().any(is_it));
                answers.iter().any(is_it).then_some(()).ok_or(String::new())
            },
            |_| format!("{name}: its server is not there yet. {} and {} of each machine must be open to the others", ports.bus, ports.routes),
        )?;
        println!("{name}: its server is in the cluster");
        Ok(())
    }

    /// Wait until the runtime of the new machine is ready.
    fn starts(&mut self, address: IpAddr, folder: &Folder) -> Result<(), String> {
        let name = self.name;
        if folder.tls {
            println!("{name}: its runtime answers over TLS, which this command does not speak: ask its /readyz yourself");
            return Ok(());
        }
        let at = SocketAddr::new(address, folder.cluster.ports.http);
        self.until(
            || match asking::runtime(at) {
                Runtime::Ready => Ok(()),
                Runtime::NotReady(why) => Err(format!("is not ready: {why}")),
                _ => Err("does not answer".into()),
            },
            |why| format!("{name}: its runtime {why}. There: `docker compose logs vejas`"),
        )?;
        println!("{name}: its runtime is ready");
        Ok(())
    }

    /// Answer the new machine until `done`, whose error says what is missing: a
    /// person is told of it `late`, once.
    fn until(&mut self, mut done: impl FnMut() -> Result<(), String>, late: impl Fn(&str) -> String) -> Result<(), String> {
        let (since, mut told) = (Instant::now(), false);
        loop {
            self.answer(Duration::from_secs(1))?;
            let Err(why) = done() else { return Ok(()) };
            if since.elapsed() >= self.within {
                return Err(format!("{} is not there after {}. `vejas-runtime cluster status` says when it is", self.name, lasting(self.within)));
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

/// What is printed once the invitation waits: the line that a person copies, in
/// its two forms, and what it is worth. `lost` are the streams whose only copy
/// was on the machine that is replaced.
fn said(place: &Place, instead: bool, lost: &[String], invitation: &Invitation, image: &str, within: Duration) -> String {
    let (name, word) = (&place.name, invitation.word());
    let mut lines = String::new();
    for stream in lost {
        lines += &format!(
            "{stream} had its only copy on {name}: its successor begins it empty. If the disk of {name} can be read, start {name} again instead.\n"
        );
    }
    let who = match instead {
        true => format!("The new machine takes the place of {name}, which must not be started again."),
        false => format!("The new machine will be {name}."),
    };
    lines
        + &format!(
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
