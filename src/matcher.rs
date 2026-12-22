//! Who plays with whom. Knows nothing about Redis or sockets, so every rule can
//! be tested with a list of tickets.

use crate::{
    games::Queue,
    protocol::{Attribute, Attributes},
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Seat {
    pub player: String,
    pub data: String,
}

/// One search: a single player, or a party that stays together.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Ticket {
    pub id: String,
    pub queue: String,
    pub build: String,
    pub party: Vec<Seat>,
    pub attributes: Attributes,
    /// Unix milliseconds. Survives a failed match, so nobody loses their place.
    pub created: u64,
    /// Players a connection already failed with.
    #[serde(default)]
    pub avoid: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Group {
    /// Indices into the tickets given, oldest first.
    pub tickets: Vec<usize>,
    /// Team of every ticket, in the same order.
    pub teams: Vec<u32>,
    pub attributes: Attributes,
}

fn waited(ticket: &Ticket, now: u64) -> f64 {
    now.saturating_sub(ticket.created) as f64 / 1000.0
}

/// Whether the ticket still insists on the attribute.
fn strict(queue: &Queue, name: &str, ticket: &Ticket, now: u64) -> bool {
    !queue.widen.iter().any(|w| w.drop == name && waited(ticket, now) >= f64::from(w.after))
}

struct Draft<'a> {
    queue: &'a Queue,
    all: &'a [Ticket],
    now: u64,
    members: Vec<usize>,
    size: usize,
    /// Settled values of `same`. A ticket that no longer insists settles nothing.
    settled: Vec<Option<&'a Attribute>>,
}

impl<'a> Draft<'a> {
    fn new(queue: &'a Queue, all: &'a [Ticket], now: u64) -> Self {
        Self {
            queue,
            all,
            now,
            members: Vec::new(),
            size: 0,
            settled: vec![None; queue.same.len()],
        }
    }

    fn add(&mut self, index: usize) -> bool {
        let ticket = &self.all[index];
        if self.size + ticket.party.len() > self.queue.max() {
            return false;
        }
        let mut settled = self.settled.clone();
        for (slot, name) in settled.iter_mut().zip(&self.queue.same) {
            if !strict(self.queue, name, ticket, self.now) {
                continue;
            }
            match (*slot, ticket.attributes.get(name)) {
                (None, Some(value)) => *slot = Some(value),
                (Some(a), Some(b)) if a == b => {}
                _ => return false,
            }
        }
        if !self.members.iter().all(|&m| self.gets_along(&self.all[m], ticket)) {
            return false;
        }
        self.members.push(index);
        if self.teams().is_none() {
            self.members.pop();
            return false;
        }
        self.size += ticket.party.len();
        self.settled = settled;
        true
    }

    fn gets_along(&self, a: &Ticket, b: &Ticket) -> bool {
        let met = |x: &Ticket, y: &Ticket| y.party.iter().any(|s| x.avoid.contains(&s.player));
        if met(a, b) || met(b, a) {
            return false;
        }
        self.queue.near.iter().all(|(name, near)| {
            let reach = |t: &Ticket| {
                let wide = near.within + near.grow * waited(t, self.now);
                near.at_most.map_or(wide, |most| wide.min(most.max(near.within)))
            };
            match (a.attributes.get(name), b.attributes.get(name)) {
                (Some(Attribute::Number(x)), Some(Attribute::Number(y))) => {
                    (x - y).abs() <= reach(a).min(reach(b))
                }
                _ => false,
            }
        })
    }

    /// Largest party first into the emptiest team. None if one does not fit.
    fn teams(&self) -> Option<Vec<u32>> {
        let count = self.queue.teams as usize;
        let room = self.queue.max() / count;
        let mut order: Vec<usize> = (0..self.members.len()).collect();
        order.sort_by_key(|&i| std::cmp::Reverse(self.all[self.members[i]].party.len()));
        let mut filled = vec![0; count];
        let mut teams = vec![0; self.members.len()];
        for i in order {
            let size = self.all[self.members[i]].party.len();
            let team = (0..count).min_by_key(|&t| filled[t])?;
            if filled[team] + size > room {
                return None;
            }
            filled[team] += size;
            teams[i] = team as u32;
        }
        Some(teams)
    }

    fn ready(&self) -> bool {
        if self.size == self.queue.max() {
            return true;
        }
        let oldest =
            self.members.iter().map(|&m| waited(&self.all[m], self.now)).fold(0.0, f64::max);
        if self.size < self.queue.min() || oldest < f64::from(self.queue.start_below_max_after) {
            return false;
        }
        // an early start still has to be fair
        self.queue.teams == 1 || {
            let mut filled = vec![0; self.queue.teams as usize];
            for (team, &m) in self.teams().unwrap_or_default().iter().zip(&self.members) {
                filled[*team as usize] += self.all[m].party.len();
            }
            filled.iter().all(|&f| f == filled[0])
        }
    }

    fn finish(self) -> Group {
        let teams = self.teams().expect("checked for every ticket");
        let mut attributes = self.all[self.members[0]].attributes.clone();
        for (name, value) in self.queue.same.iter().zip(&self.settled) {
            if let Some(value) = value {
                attributes.insert(name.clone(), (*value).clone());
            }
        }
        Group { tickets: self.members, teams, attributes }
    }
}

/// Where to look for partners. Most queues insist on a few attributes, and then
/// nearly everybody can be skipped without a look.
struct Index<'a> {
    /// Tickets that insist on everything in `same`, by the values they want.
    strict: HashMap<&'a str, Vec<usize>>,
    /// Tickets that would take several values.
    loose: Vec<usize>,
}

/// Forms every match that can start now. Expects the oldest ticket first and
/// favors it: whoever waited longest gets the first pick. `effort` caps how many
/// partners are considered for each.
pub fn form(queue: &Queue, tickets: &[Ticket], now: u64, effort: usize) -> Vec<Group> {
    let wants: Vec<Option<String>> = tickets.iter().map(|t| wants(queue, t, now)).collect();
    let mut index = Index { strict: HashMap::new(), loose: Vec::new() };
    for (i, wants) in wants.iter().enumerate() {
        match wants {
            Some(wants) => index.strict.entry(wants).or_default().push(i),
            None => index.loose.push(i),
        }
    }
    let mut taken = vec![false; tickets.len()];
    let mut groups = Vec::new();
    for first in 0..tickets.len() {
        if taken[first] {
            continue;
        }
        let mut draft = Draft::new(queue, tickets, now);
        if !draft.add(first) {
            continue;
        }
        let later = |list: &'_ [usize]| list.partition_point(|&i| i <= first);
        let mut consider = |next: usize| {
            if !taken[next] {
                draft.add(next);
            }
            draft.size < queue.max()
        };
        match &wants[first] {
            Some(wants) => {
                let (same, loose) = (&index.strict[wants.as_str()], &index.loose);
                merge(&same[later(same)..], &loose[later(loose)..]).take(effort).all(&mut consider);
            }
            None => {
                (first + 1..tickets.len()).take(effort).all(&mut consider);
            }
        }
        if draft.ready() {
            for &member in &draft.members {
                taken[member] = true;
            }
            groups.push(draft.finish());
        }
    }
    groups
}

/// The values a ticket insists on, none if it is not picky about one of them.
fn wants(queue: &Queue, ticket: &Ticket, now: u64) -> Option<String> {
    let mut all = String::new();
    for name in &queue.same {
        if !strict(queue, name, ticket, now) {
            return None;
        }
        all.push_str(&serde_json::to_string(&ticket.attributes.get(name)).expect("plain data"));
        all.push('\n');
    }
    Some(all)
}

/// Two sorted lists as one.
fn merge<'a>(a: &'a [usize], b: &'a [usize]) -> impl Iterator<Item = usize> + 'a {
    let (mut a, mut b) = (a.iter().peekable(), b.iter().peekable());
    std::iter::from_fn(move || match (a.peek(), b.peek()) {
        (Some(x), Some(y)) if x > y => b.next().copied(),
        (None, _) => b.next().copied(),
        _ => a.next().copied(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn form(queue: &Queue, tickets: &[Ticket], now: u64) -> Vec<Group> {
        super::form(queue, tickets, now, 1000)
    }

    const NOW: u64 = 1_000_000_000;

    fn queue(json: &str) -> Queue {
        serde_json::from_str(json).unwrap()
    }

    /// `age` in seconds. Party members are named after the ticket.
    fn ticket(id: &str, size: usize, age: u64, attributes: &str) -> Ticket {
        Ticket {
            id: id.into(),
            queue: "q".into(),
            build: String::new(),
            party: (0..size)
                .map(|i| Seat { player: format!("{id}{i}"), data: String::new() })
                .collect(),
            attributes: serde_json::from_str(attributes).unwrap(),
            created: NOW - age * 1000,
            avoid: Vec::new(),
        }
    }

    fn ids(groups: &[Group], tickets: &[Ticket]) -> Vec<String> {
        let name = |g: &Group| g.tickets.iter().map(|&t| tickets[t].id.as_str()).collect();
        groups.iter().map(name).collect()
    }

    #[test]
    fn full_matches_start_at_once_and_small_ones_after_a_while() {
        let queue = queue(r#"{"players":[2,4],"start_below_max_after":20}"#);
        let many: Vec<_> = "abcdef".chars().map(|c| ticket(&c.to_string(), 1, 5, "{}")).collect();
        assert_eq!(ids(&form(&queue, &many, NOW), &many), ["abcd"]);
        let two = [ticket("a", 1, 21, "{}"), ticket("b", 1, 1, "{}")];
        assert_eq!(ids(&form(&queue, &two, NOW), &two), ["ab"]);
        let alone = [ticket("a", 1, 200, "{}")];
        assert!(form(&queue, &alone, NOW).is_empty());
    }

    #[test]
    fn attributes_have_to_agree_until_someone_stops_caring() {
        let queue =
            queue(r#"{"players":[2,2],"same":["map","hard"],"widen":[{"after":15,"drop":"map"}]}"#);
        let young = [
            ticket("a", 1, 5, r#"{"map":1,"hard":true}"#),
            ticket("b", 1, 4, r#"{"map":2,"hard":true}"#),
        ];
        assert!(form(&queue, &young, NOW).is_empty());
        let old = [ticket("a", 1, 16, r#"{"map":1,"hard":true}"#), young[1].clone()];
        let groups = form(&queue, &old, NOW);
        assert_eq!(ids(&groups, &old), ["ab"]);
        // the one that still cares decides
        assert_eq!(groups[0].attributes["map"], Attribute::Number(2.0));
        let strict = [
            ticket("a", 1, 99, r#"{"map":1,"hard":true}"#),
            ticket("b", 1, 99, r#"{"map":1,"hard":false}"#),
        ];
        assert!(form(&queue, &strict, NOW).is_empty());
        let missing = [ticket("a", 1, 5, "{}"), ticket("b", 1, 5, "{}")];
        assert!(form(&queue, &missing, NOW).is_empty());
    }

    #[test]
    fn ratings_have_to_be_close_and_the_range_grows() {
        let queue =
            queue(r#"{"players":[2,2],"near":{"rating":{"within":50,"grow":10,"at_most":200}}}"#);
        let pair = |age, a, b| {
            [
                ticket("a", 1, age, &format!(r#"{{"rating":{a}}}"#)),
                ticket("b", 1, age, &format!(r#"{{"rating":{b}}}"#)),
            ]
        };
        assert_eq!(form(&queue, &pair(0, 1000, 1050), NOW).len(), 1);
        assert!(form(&queue, &pair(0, 1000, 1060), NOW).is_empty());
        assert_eq!(form(&queue, &pair(5, 1000, 1100), NOW).len(), 1);
        assert!(form(&queue, &pair(3000, 1000, 1300), NOW).is_empty());
    }

    #[test]
    fn parties_stay_together_and_teams_stay_even() {
        let queue = queue(r#"{"players":[2,4],"teams":2,"start_below_max_after":0}"#);
        let parties = [ticket("a", 1, 9, "{}"), ticket("b", 2, 8, "{}"), ticket("c", 1, 7, "{}")];
        let groups = form(&queue, &parties, NOW);
        assert_eq!(ids(&groups, &parties), ["abc"]);
        assert_eq!(groups[0].teams[0], groups[0].teams[2]);
        assert_ne!(groups[0].teams[0], groups[0].teams[1]);
        // three against one is no match, however long they wait
        let uneven = [ticket("a", 2, 99, "{}"), ticket("b", 1, 99, "{}")];
        assert!(form(&queue, &uneven, NOW).is_empty());
        let too_big = [ticket("a", 3, 99, "{}"), ticket("b", 1, 99, "{}")];
        assert!(form(&queue, &too_big, NOW).is_empty());
    }

    #[test]
    fn a_party_that_does_not_fit_is_skipped_not_blocking() {
        let queue = queue(r#"{"players":[4,4]}"#);
        let mix = [ticket("a", 2, 9, "{}"), ticket("b", 3, 8, "{}"), ticket("c", 2, 7, "{}")];
        assert_eq!(ids(&form(&queue, &mix, NOW), &mix), ["ac"]);
    }

    #[test]
    fn players_who_could_not_connect_are_kept_apart() {
        let queue = queue(r#"{"players":[2,2]}"#);
        let mut three = [ticket("a", 1, 9, "{}"), ticket("b", 1, 8, "{}"), ticket("c", 1, 7, "{}")];
        three[1].avoid.push("a0".into());
        assert_eq!(ids(&form(&queue, &three, NOW), &three), ["ac"]);
    }

    #[test]
    fn a_long_queue_is_matched_quickly() {
        let queue = queue(r#"{"players":[4,4],"same":["map"],"near":{"rating":{"within":100}}}"#);
        let many: Vec<_> = (0..1000)
            .map(|i| {
                ticket(
                    &format!("t{i}-"),
                    1,
                    1,
                    &format!(r#"{{"map":{},"rating":{}}}"#, i % 7, i * 37 % 2000),
                )
            })
            .collect();
        let start = std::time::Instant::now();
        let groups = form(&queue, &many, NOW);
        assert!(groups.len() > 150, "{}", groups.len());
        assert!(start.elapsed().as_millis() < 500, "{:?}", start.elapsed());
    }

    #[test]
    fn partners_are_found_across_a_very_long_queue() {
        let queue =
            queue(r#"{"players":[2,2],"same":["pair"],"widen":[{"after":900,"drop":"pair"}]}"#);
        let many: Vec<_> = (0..20_000)
            .map(|i| ticket(&format!("t{i}-"), 1, 1, &format!(r#"{{"pair":{}}}"#, i % 10_000)))
            .collect();
        let start = std::time::Instant::now();
        let groups = form(&queue, &many, NOW);
        assert_eq!(groups.len(), 10_000);
        assert_eq!(groups[7].tickets, [7, 10_007]);
        assert!(start.elapsed().as_millis() < 1500, "{:?}", start.elapsed());
    }
}
