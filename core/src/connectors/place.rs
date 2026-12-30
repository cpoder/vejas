//! The place of a connector, or of a rule with state (ADR-0047).
//!
//! What a source keeps outside of its file is kept under its place: its
//! offsets, its turn, its lease, the ids of what it publishes, its session at
//! an MQTT broker. So are a rule's snapshots, its lease and its ids. A place
//! has the name of the file that it was made for, and never another one. The
//! file can be renamed: the record of what ran where, one key beside the
//! offsets, gives it the place it had.

use std::collections::{BTreeMap, BTreeSet};

use vejas_connector::dlq::dlq_unit_token;

/// A text that ran under a name, and the place it had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Ran {
    pub name: String,
    /// The digest of the text ([`vejas_connector::durable::Load::text`]), empty
    /// for a text that says nothing: no other file is told by it.
    pub text: String,
    pub place: String,
    /// The first load whose files did not give this name with this text, as a
    /// count: the later the larger. None where the last load gave them.
    pub gone: Option<u64>,
}

/// How many former texts of a name are kept: an instance that still has the
/// files of the deploy before finds its places by them.
const FORMER_TEXTS: usize = 2;
/// How many are kept of all names.
const FORMER: usize = 1000;

/// Why a file goes on from the place where something ran, the weakest first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Claim {
    /// Its name was there.
    Name,
    /// Its text was there, before another one took over.
    FormerText,
    /// Its name was there until now, and its text never ran: an edited file.
    Edited,
    /// Its text was there until now.
    Text,
}

/// What a load makes of the record: a place for each file it gives, `given`
/// (its name, the digest of its text), and what it does not give marked as
/// gone.
///
/// A file has the place where its text ran last, whatever its name was then: it
/// is the text that says what a source reads. One whose text never ran is an
/// edited one, and has the last place of its name, also when another file comes
/// with a text that it had before. So a file that is renamed goes on, also over
/// another one, or while its name goes to a new one. A place has one file of a
/// load. A file with nothing to go on from gets a place of its name, with a
/// number where that one is or was another's, or reads as one that is: a lease
/// and an MQTT session have a name that is shorter than the place's.
///
/// Before the first record, each file had the place of its name.
///
/// Instances with other files, in a rolling deploy, load in any order: each
/// finds its texts where they ran.
pub(super) fn places(record: &[Ran], given: &BTreeMap<String, String>) -> Vec<Ran> {
    let mut may_be: Vec<((Claim, u64, bool), &str, &str)> = Vec::new();
    for (name, text) in given {
        let is_its_text = |ran: &Ran| !text.is_empty() && ran.text == *text;
        let is_edited = !record.iter().any(is_its_text);
        for ran in record {
            let its_name = ran.name == *name;
            let claim = match (is_its_text(ran), ran.gone) {
                (true, None) => Claim::Text,
                (true, Some(_)) => Claim::FormerText,
                (false, None) if its_name && is_edited => Claim::Edited,
                (false, _) if its_name => Claim::Name,
                _ => continue,
            };
            may_be.push(((claim, ran.gone.unwrap_or(u64::MAX), its_name), name, &ran.place));
        }
    }
    may_be.sort_unstable_by(|a, b| b.0.cmp(&a.0).then((a.1, a.2).cmp(&(b.1, b.2))));
    let mut placed: BTreeMap<&str, String> = BTreeMap::new();
    let mut taken: BTreeSet<String> = BTreeSet::new();
    for (_, name, place) in may_be {
        if !placed.contains_key(name) && !taken.contains(place) {
            taken.insert(place.to_string());
            placed.insert(name, place.to_string());
        }
    }
    let mut read_as: BTreeSet<String> = record.iter().map(|ran| dlq_unit_token(&ran.place)).collect();
    for name in given.keys().filter(|name| !placed.contains_key(name.as_str())).collect::<Vec<_>>() {
        let is_free = |place: &String| record.is_empty() || !read_as.contains(&dlq_unit_token(place));
        let numbered = (2..).map(|n| format!("{name}-{n}"));
        let place = std::iter::once(name.clone()).chain(numbered).find(is_free).expect("the numbers do not end");
        read_as.insert(dlq_unit_token(&place));
        placed.insert(name, place);
    }
    let is_given = |ran: &Ran| given.get(&ran.name) == Some(&ran.text);
    let load = 1 + record.iter().filter_map(|ran| ran.gone).max().unwrap_or(0);
    let mut gone: Vec<Ran> = record.iter().filter(|ran| !is_given(ran)).cloned().collect();
    gone.iter_mut().for_each(|ran| ran.gone = ran.gone.or(Some(load)));
    gone.sort_by(|a, b| b.gone.cmp(&a.gone));
    let mut of_name: BTreeMap<String, usize> = BTreeMap::new();
    gone.retain(|ran| {
        let kept = of_name.entry(ran.name.clone()).or_default();
        *kept += 1;
        *kept <= FORMER_TEXTS
    });
    gone.truncate(FORMER);
    let now = given.iter().map(|(name, text)| Ran { name: name.clone(), text: text.clone(), place: placed[name.as_str()].clone(), gone: None });
    now.chain(gone).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    type Files = BTreeMap<String, String>;

    fn files(of: &[(&str, &str)]) -> Files {
        of.iter().map(|(name, text)| (name.to_string(), text.to_string())).collect()
    }

    /// The place of each file of the last of `loads`, played one after the other.
    fn after(loads: &[&[(&str, &str)]]) -> Vec<(String, String)> {
        let record = loads.iter().fold(Vec::new(), |record, load| places(&record, &files(load)));
        record.into_iter().filter(|ran| ran.gone.is_none()).map(|ran| (ran.name, ran.place)).collect()
    }

    #[track_caller]
    fn holds(loads: &[&[(&str, &str)]], places: &[(&str, &str)]) {
        assert_eq!(after(loads), files(places).into_iter().collect::<Vec<_>>());
    }

    // T, U, V: texts. Each row is the files of each load, then the places.
    #[test]
    fn a_file_keeps_its_place_through_its_names() {
        holds(&[&[("a", "T")]], &[("a", "a")]);
        // edited; renamed; renamed on, and back; edited under the new name
        holds(&[&[("a", "T")], &[("a", "U")]], &[("a", "a")]);
        holds(&[&[("a", "T")], &[("b", "T")]], &[("b", "a")]);
        holds(&[&[("a", "T")], &[("b", "T")], &[("c", "T")]], &[("c", "a")]);
        holds(&[&[("a", "T")], &[("b", "T")], &[("a", "T")]], &[("a", "a")]);
        holds(&[&[("a", "T")], &[("b", "T")], &[("b", "U")], &[("c", "U")]], &[("c", "a")]);
        // taken back with another text
        holds(&[&[("a", "T")], &[("b", "T")], &[("a", "U")]], &[("a", "a")]);
        // two that change their names; one renamed over the other
        holds(&[&[("a", "T"), ("b", "U")], &[("a", "U"), ("b", "T")]], &[("a", "b"), ("b", "a")]);
        holds(&[&[("a", "T"), ("b", "U")], &[("b", "T")]], &[("b", "a")]);
        // renamed and edited at once: a new one
        holds(&[&[("a", "T")], &[("b", "U")]], &[("b", "b")]);
    }

    #[test]
    fn a_new_file_under_a_former_name_has_a_place_of_its_own() {
        // in the deploy that renames, in a later one, and as the other goes
        holds(&[&[("a", "T")], &[("b", "T"), ("a", "V")]], &[("a", "a-2"), ("b", "a")]);
        holds(&[&[("a", "T")], &[("b", "T")], &[("b", "T"), ("a", "V")]], &[("a", "a-2"), ("b", "a")]);
        holds(&[&[("a", "T")], &[("b", "T")], &[("b", "T"), ("a", "V")], &[("a", "V")]], &[("a", "a-2")]);
        // all of it taken back
        holds(&[&[("a", "T")], &[("b", "T")], &[("b", "T"), ("a", "V")], &[("a", "T")]], &[("a", "a")]);
        // a copy is a second one
        holds(&[&[("a", "T")], &[("a", "T"), ("b", "T")]], &[("a", "a"), ("b", "b")]);
    }

    #[test]
    fn the_place_of_what_went_last_is_gone_on_from() {
        // the name was another file's once
        holds(&[&[("a", "T"), ("b", "U")], &[("a", "T")], &[("b", "T")]], &[("b", "a")]);
        // and that one put back finds its own
        holds(&[&[("a", "T"), ("b", "U")], &[("a", "T")], &[("b", "T")], &[("a", "T"), ("b", "U")]], &[("a", "a"), ("b", "b")]);
        // of two of one text, the one that ran until now
        holds(&[&[("a", "T")], &[("a", "T"), ("b", "T")], &[("a", "T")], &[("c", "T")]], &[("c", "a")]);
        holds(&[&[("a", "T"), ("b", "T")], &[("b", "T")], &[], &[("c", "T")]], &[("c", "b")]);
        // renamed over another file, in two loads
        holds(&[&[("a", "T"), ("b", "U")], &[("b", "U")], &[("b", "T")]], &[("b", "a")]);
        // of two places of its name, the later one
        holds(&[&[("a", "T")], &[("b", "T"), ("a", "V")], &[("a", "W")]], &[("a", "a-2")]);
        // the text that ran goes on under a new name, and the file is what it was
        holds(&[&[("a", "T")], &[("a", "U")], &[("a", "T"), ("b", "U")]], &[("a", "a-2"), ("b", "a")]);
        // three deploys taken back at once
        let texts: &[&[(&str, &str)]] =
            &[&[("a", "T"), ("b", "U")], &[("a", "U"), ("b", "T")], &[("a", "V"), ("b", "W")], &[("a", "X"), ("b", "Y")], &[("a", "T"), ("b", "U")]];
        holds(texts, &[("a", "a"), ("b", "b")]);
        // a place that is away is nobody else's
        let numbered: &[&[(&str, &str)]] = &[&[("a", "T")], &[("b", "T"), ("a", "V")], &[("b", "T")], &[("a-2", "W")]];
        holds(numbered, &[("a-2", "a-2-2")]);
        holds(&[numbered, &[&[("a-2", "W"), ("a", "V")]]].concat(), &[("a-2", "a-2-2"), ("a", "a-2")]);
    }

    #[test]
    fn an_edited_file_keeps_its_place_beside_a_copy_of_what_it_was() {
        holds(&[&[("a", "T")], &[("a", "U")], &[("a", "V"), ("b", "T")]], &[("a", "a"), ("b", "b")]);
        // but the text that it had until now goes on, renamed
        holds(&[&[("a", "T")], &[("a", "U")], &[("a", "V"), ("b", "U")]], &[("a", "a-2"), ("b", "a")]);
        // and what went with it goes to its text
        holds(&[&[("a", "T")], &[], &[("a", "V"), ("b", "T")]], &[("a", "a-2"), ("b", "a")]);
    }

    // The empty digest: a file commented out, or an empty one.
    #[test]
    fn a_text_that_says_nothing_is_no_other_files() {
        let off: &[&[(&str, &str)]] = &[&[("a", "T"), ("b", "U")], &[("a", ""), ("b", "U")], &[("b", "")]];
        holds(off, &[("b", "b")]);
        holds(&[off, &[&[("b", "V")]]].concat(), &[("b", "b")]);
        holds(&[&[("a", "T")], &[("a", "")], &[("a", "V")]], &[("a", "a")]);
        holds(&[&[("a", "T")], &[("a", "")], &[("a", ""), ("c", "T")]], &[("a", "a"), ("c", "c")]);
    }

    #[test]
    fn two_places_never_read_alike() {
        holds(&[&[("a-b", "T")], &[("c", "T"), ("a_b", "U")]], &[("c", "a-b"), ("a_b", "a_b-2")]);
        holds(&[&[("a", "T"), ("a_2", "U")], &[("b", "T"), ("a_2", "U"), ("a", "V")]], &[("a", "a-3"), ("a_2", "a_2"), ("b", "a")]);
        holds(&[&[("shop:in", "T")], &[("in", "T"), ("shop-in", "U")]], &[("in", "shop:in"), ("shop-in", "shop-in-2")]);
        // two that ran so before the first record keep what they have
        holds(&[&[("a-b", "T"), ("a_b", "U")]], &[("a-b", "a-b"), ("a_b", "a_b")]);
        holds(&[&[("a-b", "T"), ("a_b", "U")], &[("c", "T"), ("a_b", "V")]], &[("c", "a-b"), ("a_b", "a_b")]);
    }

    /// xorshift: the same histories on every run.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    // Some read alike, or as a numbered one.
    const NAMES: [&str; 4] = ["a", "a_2", "b-1", "b_1"];

    /// The record after a first load of another file.
    fn begun() -> Vec<Ran> {
        places(&[], &files(&[("z", "Z")]))
    }

    /// The files after one more edit: a rename, one that another file takes the
    /// name of, a change of text, a new file or a copy, one that goes.
    fn edited(rng: &mut Rng, files: &Files, text: &mut dyn FnMut(&mut Rng) -> String) -> Files {
        let mut next = files.clone();
        let name = |rng: &mut Rng| NAMES[rng.below(4)].to_string();
        for _ in 0..1 + rng.below(2) {
            let (one, other) = (name(rng), name(rng));
            match rng.below(6) {
                0..=2 => {
                    if let Some(moved) = next.remove(&one) {
                        next.insert(other, moved);
                    }
                }
                3 => {
                    if let (Some(a), Some(b)) = (next.get(&one).cloned(), next.get(&other).cloned()) {
                        next.insert(one, b);
                        next.insert(other, a);
                    }
                }
                4 => {
                    next.insert(one, text(rng));
                }
                _ => {
                    next.remove(&one);
                }
            }
        }
        next
    }

    fn now(record: &[Ran]) -> BTreeMap<String, (String, String)> {
        record.iter().filter(|ran| ran.gone.is_none()).map(|ran| (ran.name.clone(), (ran.text.clone(), ran.place.clone()))).collect()
    }

    /// What must hold between two loads of one instance, whatever the loads of
    /// others in between: no two places read alike; a text goes on where it ran,
    /// in as many files as give it still; and a file whose text never ran, not
    /// one of `had`, where its name was, unless what ran there last by the
    /// `record` went on from there, its text or, put there by another instance,
    /// its name. Not when the record has the name on another place since.
    fn judge(had: &BTreeSet<String>, record: &[Ran], before: &BTreeMap<String, (String, String)>, after: &BTreeMap<String, (String, String)>) -> Result<(), String> {
        let of = |files: &BTreeMap<String, (String, String)>, text: &String| -> BTreeSet<String> {
            files.values().filter(|(ran, _)| ran == text).map(|(_, place)| place.clone()).collect()
        };
        let last = |name: &str| record.iter().filter(|ran| ran.name == name).max_by_key(|ran| ran.gone.unwrap_or(u64::MAX)).map(|ran| &ran.place);
        let places: BTreeSet<String> = after.values().map(|(_, place)| dlq_unit_token(place)).collect();
        if places.len() < after.len() {
            return Err("two files on places that read alike".into());
        }
        let went_on = |from: &String| {
            let there = || record.iter().filter(|ran| ran.place == *from);
            let latest = there().map(|ran| ran.gone.unwrap_or(u64::MAX)).max();
            let mut last = there().filter(|ran| latest == Some(ran.gone.unwrap_or(u64::MAX)));
            last.any(|ran| after.iter().any(|(name, (text, place))| place == from && (ran.name == *name || ran.text == *text && !text.is_empty())))
        };
        for (name, (text, place)) in after {
            let (ran, runs) = (of(before, text), of(after, text));
            if !text.is_empty() && ran.intersection(&runs).count() < ran.len().min(runs.len()) {
                return Err(format!("{text} ran on {ran:?} and is on {runs:?}"));
            }
            let own = before.get(name).map(|(_, own)| own).filter(|own| !had.contains(text) && !went_on(own));
            if let Some(own) = own.filter(|own| *own != place && last(name) == Some(*own)) {
                return Err(format!("{name} is on {place}, and its name was on {own}"));
            }
        }
        Ok(())
    }

    // One instance: each load against the one before.
    #[test]
    fn drawn_histories_of_one_instance_keep_each_place() {
        for seed in 1..=20_000_u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let (mut record, mut told, mut files, mut ever) = (begun(), Vec::new(), Files::new(), BTreeSet::new());
            for _ in 0..12 {
                files = edited(&mut rng, &files, &mut |rng| ["", "T", "U", "V", "W"][rng.below(5)].into());
                told.push(files.clone());
                let next = places(&record, &files);
                if let Err(why) = judge(&ever, &record, &now(&record), &now(&next)) {
                    panic!("seed {seed}: {why}\n{told:#?}");
                }
                assert_eq!(places(&next, &files), next, "seed {seed}: a load that changes nothing");
                ever.extend(files.values().filter(|text| !text.is_empty()).cloned());
                record = next;
            }
        }
    }

    // Two instances in a rolling deploy: each has the files of one of the last
    // deploys, some of which take the one before back, and they load in any
    // order. Each load against the one before of the same instance. A text is
    // never written twice here: a new file with a text that the other instance
    // still runs cannot be told from that text under another name.
    #[test]
    fn drawn_histories_of_two_instances_keep_each_place() {
        for seed in 1..=20_000_u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let mut written = 0;
            let mut text = |_: &mut Rng| {
                written += 1;
                written.to_string()
            };
            let mut deploys = vec![Files::new()];
            let (mut record, mut told) = (begun(), Vec::new());
            let (mut at, mut ever) = ([0, 0], BTreeSet::new());
            let mut had = [BTreeMap::new(), BTreeMap::new()];
            for _ in 0..16 {
                let instance = rng.below(2);
                // again with its files, or with those of the deploy after them
                if rng.below(2) == 0 && at[instance] <= at[1 - instance] + 1 {
                    at[instance] += 1;
                    if at[instance] == deploys.len() {
                        let last = deploys.len() - 1;
                        let back = last > 0 && rng.below(5) == 0;
                        deploys.push(if back { deploys[last - 1].clone() } else { edited(&mut rng, &deploys[last], &mut text) });
                    }
                }
                let files = &deploys[at[instance]];
                told.push((instance, files.clone()));
                let next = places(&record, files);
                let has = now(&next);
                if let Err(why) = judge(&ever, &record, &had[instance], &has) {
                    panic!("seed {seed}: instance {instance}: {why}\n{told:?}\n{record:#?}");
                }
                ever.extend(files.values().cloned());
                (record, had[instance]) = (next, has);
            }
        }
    }
}
