//! The invitation that a machine of a cluster gives to a new one, and the seals
//! of what the two then say to each other (`exchange.rs`). Nothing here speaks
//! to the bus.
//!
//! An invitation is a secret: whoever has it gets the passwords of the cluster,
//! once. So none of these types has `Debug`, and no error quotes one.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, CHACHA20_POLY1305};
use ring::digest::{digest, Digest, SHA256};
use ring::hkdf::{Salt, HKDF_SHA256};

/// What an invitation begins with: what it is, and the number of its form.
pub(crate) const HEAD: &str = "vj1";
/// How many bytes at its end say that it is whole.
const CHECK: usize = 4;

/// What a new machine is given to ask with. It is one word ([`Invitation::word`]).
pub(crate) struct Invitation {
    /// The bus of the machine that invites.
    pub(crate) at: SocketAddr,
    /// That of the bus's user `join`, who reaches one door.
    password: [u8; 16],
    /// The secret that the two machines share, made for this invitation.
    key: [u8; 32],
}

/// A run of `join`: random bytes that each of its requests begins with. Its
/// keys come from them, so that two runs never share one.
pub(crate) type Run = [u8; 16];

/// The keys of one run: what the new machine says is sealed with the first,
/// what it is told with the second.
pub(crate) struct Keys {
    pub(crate) ask: Key,
    pub(crate) give: Key,
}

/// One of them.
pub(crate) struct Key {
    key: LessSafeKey,
    id: String,
    /// The text that it sealed under each counter.
    sealed: HashMap<u32, Digest>,
}

impl Invitation {
    /// The invitation to the bus `at`, whose user `join` has this password.
    pub(crate) fn new(at: SocketAddr, password: &str, key: [u8; 32]) -> Result<Invitation, String> {
        let password = URL_SAFE_NO_PAD.decode(password).ok().and_then(|bytes| bytes.try_into().ok());
        let password = password.ok_or("the password of `join` in cluster.json is not one that `cluster init` makes")?;
        Ok(Invitation { at, password, key })
    }

    /// The word that a person copies.
    pub(crate) fn word(&self) -> String {
        let mut said = match self.at.ip() {
            IpAddr::V4(v4) => [&[4][..], &v4.octets()].concat(),
            IpAddr::V6(v6) => [&[6][..], &v6.octets()].concat(),
        };
        said.extend(self.at.port().to_be_bytes());
        said.extend(self.password);
        said.extend(self.key);
        let check = digest(&SHA256, &said);
        said.extend(&check.as_ref()[..CHECK]);
        format!("{HEAD}{}", URL_SAFE_NO_PAD.encode(said))
    }

    /// The invitation that `word` is, or a line on what is wrong with it.
    pub(crate) fn read(word: &str) -> Result<Invitation, String> {
        let Some(word) = word.strip_prefix(HEAD) else {
            return Err(format!(
                "this is not an invitation: `vejas-runtime cluster invite` prints one, which begins with {HEAD}"
            ));
        };
        let read = || {
            let all = URL_SAFE_NO_PAD.decode(word).ok()?;
            let (said, check) = all.split_at_checked(all.len().checked_sub(CHECK)?)?;
            if digest(&SHA256, said).as_ref()[..CHECK] != *check {
                return None;
            }
            let (kind, rest) = said.split_first()?;
            let (address, rest): (IpAddr, &[u8]) = match kind {
                4 => rest.split_first_chunk::<4>().map(|(v4, rest)| (Ipv4Addr::from(*v4).into(), rest))?,
                6 => rest.split_first_chunk::<16>().map(|(v6, rest)| (Ipv6Addr::from(*v6).into(), rest))?,
                _ => return None,
            };
            let (port, rest) = rest.split_first_chunk::<2>()?;
            let (password, rest) = rest.split_first_chunk::<16>()?;
            let at = SocketAddr::new(address, u16::from_be_bytes(*port));
            Some(Invitation { at, password: *password, key: rest.try_into().ok()? })
        };
        read().ok_or_else(|| "this invitation is not whole: copy it again, up to its last letter".into())
    }

    /// The password of the user `join`, as the server's configuration has it.
    pub(crate) fn password(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.password)
    }

    /// Where on the bus the two machines meet. It says nothing of the key.
    pub(crate) fn subject(&self) -> String {
        format!("vejas.join.{}", self.id())
    }

    fn id(&self) -> String {
        let of = digest(&SHA256, &[&b"vejas join"[..], &self.key].concat());
        of.as_ref()[..8].iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// The keys of `run`.
    pub(crate) fn keys(&self, run: &Run) -> Keys {
        let secret = Salt::new(HKDF_SHA256, run).extract(&self.key);
        let key = |way: &[u8]| {
            let way = [way];
            let bytes = secret.expand(&way, &CHACHA20_POLY1305).expect("a key is shorter than what HKDF gives");
            Key { key: LessSafeKey::new(UnboundKey::from(bytes)), id: self.id(), sealed: HashMap::new() }
        };
        Keys { ask: key(b"ask"), give: key(b"give") }
    }
}

impl Key {
    /// `text`, sealed under `counter`. The counter is the nonce of the cipher,
    /// which must never seal two texts under one: the first text of a counter is
    /// its only one, and gives the same bytes each time. None for another.
    pub(crate) fn seal(&mut self, counter: u32, text: &[u8]) -> Option<Vec<u8>> {
        let this = digest(&SHA256, text);
        if self.sealed.entry(counter).or_insert(this).as_ref() != this.as_ref() {
            return None;
        }
        let mut sealed = text.to_vec();
        self.key.seal_in_place_append_tag(nonce(counter), self.with(counter), &mut sealed).ok()?;
        Some(sealed)
    }

    /// The text that this key sealed under `counter`; None when `sealed` is
    /// anything else.
    pub(crate) fn open(&self, counter: u32, sealed: &[u8]) -> Option<Vec<u8>> {
        let mut text = sealed.to_vec();
        let length = self.key.open_in_place(nonce(counter), self.with(counter), &mut text).ok()?.len();
        text.truncate(length);
        Some(text)
    }

    /// What a seal holds beside its text: the exchange and the counter that it
    /// is for.
    fn with(&self, counter: u32) -> Aad<Vec<u8>> {
        Aad::from([self.id.as_bytes(), &counter.to_be_bytes()].concat())
    }
}

fn nonce(counter: u32) -> Nonce {
    let mut bytes = [0; 12];
    bytes[8..].copy_from_slice(&counter.to_be_bytes());
    Nonce::assume_unique_for_key(bytes)
}

#[cfg(test)]
#[path = "../tests/machines/invitation.rs"]
pub(crate) mod tests;
