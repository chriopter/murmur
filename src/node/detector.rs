//! Routing suspicion. The leader already exchanges a heartbeat with every member. When
//! a member stops answering it, the leader asks three other members to ping it; two
//! failures and no answer make it suspected, and the next heartbeats tell everyone.
//! Suspicion only reorders or skips optional routes. Liveness, placement, repair, grace
//! and membership never read it, so no report can remove a member or release a copy.
//! A probe that is answered counts as contact like any other answer; one that fails does
//! not evict.
use super::*;
use crate::mesh::Contacts;

const TICK: Duration = Duration::from_millis(500);
// Three missed heartbeats of 650 ms.
const SILENT: Duration = Duration::from_secs(2);
const PING: Duration = Duration::from_millis(750);
const ROUND: Duration = Duration::from_millis(1500);
// A verdict and the leader's word expire unless they are renewed. An answer ends both
// at once, so a convicted peer is probed again only now and then.
const VERDICT: Duration = Duration::from_secs(15);
const RENEW: Duration = Duration::from_secs(6);
const WORD: Duration = Duration::from_secs(3);
const WITNESSES: usize = 3;
const TARGETS: usize = 8;

/// Rides on every append frame: a version within the sender's term, and the suspects.
pub(crate) type Word = (u64, Vec<u64>);

#[derive(Default)]
pub(crate) struct Suspicion {
    ticked: Option<Instant>,
    // Silence counts from here: a process that did not run cannot have missed an answer.
    awake: Option<Instant>,
    leading: Option<Instant>,
    version: u64,
    verdicts: BTreeMap<u64, Instant>,
    probed: BTreeMap<u64, Instant>,
    heard: Option<(u64, u64, Instant, BTreeSet<u64>)>,
    // This node's own failed ping of a leader that fell silent.
    own: BTreeMap<u64, Instant>,
    // The leader last known: an election that begins does not make it any less silent.
    led: Option<u64>,
    // When each member was first in the member list here: a new one had no chance to answer yet.
    met: BTreeMap<u64, Instant>,
}
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Round {
    targets: Vec<u64>,
    witnesses: Vec<u64>,
}
fn within(at: Option<&Instant>, now: Instant, age: Duration) -> bool {
    at.is_some_and(|at| now.saturating_duration_since(*at) < age)
}

impl Contacts {
    // Only replies count: an inbound request says nothing about the path to the peer.
    fn answers(&self, id: u64, now: Instant) -> bool {
        within(self.answered.get(&id), now, SILENT)
    }
    fn silent(&self, id: u64, now: Instant) -> bool {
        let s = &self.suspicion;
        !self.answers(id, now)
            && !within(s.met.get(&id), now, SILENT)
            && !within(s.awake.as_ref(), now, SILENT)
            && !within(s.leading.as_ref(), now, SILENT)
    }
    pub(super) fn suspects(&self, now: Instant) -> Vec<u64> {
        let s = &self.suspicion;
        let verdicts = s.verdicts.iter().map(|v| (v, VERDICT));
        let mut ids: Vec<u64> = verdicts
            .chain(s.own.iter().map(|v| (v, WORD)))
            .filter(|((_, at), age)| within(Some(at), now, *age))
            .map(|((id, _), _)| *id)
            .collect();
        if let Some((.., at, heard)) = &s.heard
            && within(Some(at), now, WORD)
        {
            ids.extend(heard);
        }
        ids.retain(|id| !self.answers(*id, now));
        ids.sort_unstable();
        ids.dedup();
        ids
    }
    pub(crate) fn word(&self) -> Option<Word> {
        let s = &self.suspicion;
        s.leading?;
        Some((s.version, s.verdicts.keys().copied().collect()))
    }
    /// Called only after Raft accepted the frame that carried it.
    pub(super) fn hear(&mut self, term: u64, word: Word, now: Instant) {
        let s = &mut self.suspicion;
        // An old frame cannot overtake a newer one. A leader that restarted within its
        // term counts from zero again and is heard once the previous word expires.
        if s.heard
            .as_ref()
            .is_none_or(|(t, v, at, _)| (*t, *v) <= (term, word.0) || !within(Some(at), now, WORD))
        {
            s.heard = Some((term, word.0, now, word.1.into_iter().collect()));
        }
    }
    /// One step: who to have probed by witnesses (leader only), and whom to ping ourselves;
    /// `true` with it: a silent leader, where this node's own failure counts.
    fn plan(
        &mut self,
        me: u64,
        leader: Option<u64>,
        roster: &Roster,
        now: Instant,
    ) -> (Round, Option<(u64, bool)>) {
        let s = &mut self.suspicion;
        if !within(s.ticked.as_ref(), now, 2 * TICK) {
            s.awake = Some(now);
        }
        s.ticked = Some(now);
        s.leading = (leader == Some(me)).then(|| s.leading.unwrap_or(now));
        // Until the next leader is known, the last one is still the one to watch.
        s.led = leader.or(s.led);
        let led = s.led;
        s.met.retain(|id, _| roster.peers.contains_key(id));
        for id in roster.peers.keys() {
            s.met.entry(*id).or_insert(now);
        }
        // Replies of members that are gone tell nothing any more.
        self.answered.retain(|id, _| roster.peers.contains_key(id));
        let heard_from = |id: &u64| self.peers.get(id).is_some_and(|c| c.recent_at(now, SILENT));
        // Kept through the election, until the next leader can say it or the peer is back.
        s.own
            .retain(|id, at| within(Some(at), now, WORD) && !heard_from(id));
        // Every member's last probe is kept while it is a member: the order of turns must not forget anyone.
        s.probed.retain(|id, _| roster.peers.contains_key(id));
        let leads = s.leading.is_some();
        let kept: BTreeMap<_, _> = s
            .verdicts
            .iter()
            .filter(|(id, at)| {
                leads
                    && roster.peers.contains_key(id)
                    && within(Some(at), now, VERDICT)
                    && !within(self.answered.get(id), now, SILENT)
            })
            .map(|(id, at)| (*id, *at))
            .collect();
        if kept.len() != s.verdicts.len() {
            s.version += 1;
            s.verdicts = kept;
        }
        let mut round = Round::default();
        let due = |id: &u64| {
            let s = &self.suspicion;
            let convicted = s.verdicts.contains_key(id);
            let pause = if convicted { RENEW } else { SILENT };
            *id != me && !within(s.probed.get(id), now, pause)
        };
        let ttl = Node::live_ttl(roster.peers.len());
        // Whoever was probed longest ago comes first, so that no peer waits behind others for good.
        let last_probe = |id: &u64| self.suspicion.probed.get(id).copied();
        if leads {
            let mut targets: Vec<u64> = roster
                .peers
                .keys()
                .copied()
                .filter(|id| due(id) && self.silent(*id, now) && !roster.is_retired(*id))
                .collect();
            targets.sort_by_key(last_probe);
            targets.truncate(TARGETS);
            round.targets = targets;
            if let Some(&first) = round.targets.first() {
                round.witnesses = self.witnesses(me, first, roster, now);
            }
            if round.witnesses.len() < 2 {
                round = Round::default();
            }
        }
        // A suspect this node can still reach stays usable here; and a leader nobody
        // hears cannot announce itself. At most one such ping per tick, and none once the
        // peer is no longer live: no route uses it then, and the regular scan asks it.
        let mut wanted: Vec<(u64, bool)> = roster
            .peers
            .keys()
            .filter_map(|id| {
                let s = &self.suspicion;
                let told = s
                    .heard
                    .as_ref()
                    .is_some_and(|(.., at, ids)| within(Some(at), now, WORD) && ids.contains(id));
                let live = self.peers.get(id).is_some_and(|c| c.recent_at(now, ttl));
                let alone = (led == Some(*id) && !heard_from(id)) || s.own.contains_key(id);
                let wanted = !leads && live && due(id) && (told || alone) && self.silent(*id, now);
                wanted.then_some((*id, alone))
            })
            .collect();
        // A silent leader first: nobody else can announce it.
        wanted.sort_by_key(|(id, alone)| (!alone, last_probe(id)));
        let own = wanted.first().copied();
        for id in round.targets.iter().chain(own.as_ref().map(|o| &o.0)) {
            self.suspicion.probed.insert(*id, now);
        }
        (round, own)
    }
    // Different zones first, then a fixed order per target.
    fn witnesses(&self, me: u64, target: u64, roster: &Roster, now: Instant) -> Vec<u64> {
        let mut peers: Vec<_> = roster
            .peers
            .values()
            .filter(|p| p.id != me && !roster.is_retired(p.id) && self.answers(p.id, now))
            .collect();
        peers.sort_by_cached_key(|p| crate::auth::hash(&(p.id ^ target).to_be_bytes()));
        let mut zones = BTreeSet::new();
        peers.sort_by_cached_key(|p| !zones.insert(&p.zone));
        peers.iter().take(WITNESSES).map(|p| p.id).collect()
    }
    /// `replies` holds one entry per witness that answered in time, in target order.
    fn judge(
        &mut self,
        targets: &[u64],
        replies: &[Vec<Option<bool>>],
        began: Instant,
        now: Instant,
    ) {
        // The leader slept, or lost and regained office, while the round was out.
        let s = &self.suspicion;
        if !within(Some(&began), now, ROUND + 2 * TICK)
            || s.leading.is_none_or(|at| at > began)
            || s.awake.is_none_or(|at| at > began)
        {
            return;
        }
        for (i, id) in targets.iter().enumerate() {
            let said = |what| {
                replies
                    .iter()
                    .filter(|r| r.get(i) == Some(&Some(what)))
                    .count()
            };
            let answered = self.answered.get(id).is_some_and(|at| *at >= began);
            let s = &mut self.suspicion;
            if said(true) > 0 {
                // Somebody reaches it: that also ends an earlier verdict.
                s.version += u64::from(s.verdicts.remove(id).is_some());
            } else if said(false) >= 2 && !answered {
                s.version += u64::from(s.verdicts.insert(*id, now).is_none());
            }
        }
    }
}

impl Node {
    /// Members believed unreachable for now. A routing hint: it never changes copies,
    /// liveness or membership, and an answer ends it.
    pub fn suspected_members(&self) -> Vec<u64> {
        self.suspects()
    }
    pub(super) fn suspects(&self) -> Vec<u64> {
        let mut ids = self.0.links.seen.lock().unwrap().suspects(Instant::now());
        // Others may not reach this node; it reaches itself.
        ids.retain(|id| *id != self.id());
        ids
    }
    /// Suspected peers last; the order within each group stays.
    pub(super) fn prefer_unsuspected(&self, peers: &mut [u64]) {
        let suspects = self.suspects();
        if !suspects.is_empty() {
            peers.sort_by_key(|id| suspects.contains(id));
        }
    }
    // None: not known, because this process was late itself or does not know the peer.
    async fn answers_ping(&self, id: u64) -> Option<bool> {
        self.answers_ping_on(&self.0.links.get(id).ok()?).await
    }
    async fn answers_ping_on(&self, link: &Link) -> Option<bool> {
        let began = Instant::now();
        let reply = timeout(PING, link.call_quietly::<_, ()>("ping", &())).await;
        let ok = matches!(reply, Ok(Ok(())));
        (ok || began.elapsed() < PING + TICK / 2).then_some(ok)
    }
    pub(super) async fn witness(&self, targets: Vec<u64>) -> Result<Vec<Option<bool>>> {
        if targets.len() > TARGETS {
            return Err(err("too many probe targets"));
        }
        Ok(join_all(targets.into_iter().map(|id| self.answers_ping(id))).await)
    }
    async fn confer(&self, round: Round) {
        let began = Instant::now();
        let targets = &round.targets;
        let replies = join_all(round.witnesses.into_iter().map(|id| async move {
            let link = self.0.links.get(id).ok()?;
            timeout(ROUND, link.call_quietly("probe", targets))
                .await
                .ok()?
                .ok()
        }))
        .await;
        let replies: Vec<Vec<Option<bool>>> = replies.into_iter().flatten().collect();
        let mut seen = self.0.links.seen.lock().unwrap();
        seen.judge(targets, &replies, began, Instant::now());
    }
    pub(super) async fn detect(&self) {
        let mut timer = tokio::time::interval(TICK);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut jobs = tokio::task::JoinSet::new();
        loop {
            timer.tick().await;
            while jobs.try_join_next().is_some() {}
            let roster = self.0.links.store.roster();
            let leader = self.leader();
            let (round, own) = {
                let mut seen = self.0.links.seen.lock().unwrap();
                seen.plan(self.id(), leader, &roster, Instant::now())
            };
            if !round.targets.is_empty() {
                let node = self.clone();
                jobs.spawn(async move { node.confer(round).await });
            }
            if let Some((id, alone)) = own {
                let node = self.clone();
                jobs.spawn(async move {
                    // An answer is recorded by the link. Only a leader is judged by one node.
                    if node.answers_ping(id).await == Some(false) && alone {
                        let mut seen = node.0.links.seen.lock().unwrap();
                        seen.suspicion.own.insert(id, Instant::now());
                    }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::Relaxed;

    fn roster(node: &crate::Peer, n: u64) -> Roster {
        let mut roster = Roster::default();
        for id in 0..n {
            roster.register(crate::Peer {
                id,
                name: format!("p{id}"),
                zone: format!("z{}", id % 5),
                ..node.clone()
            });
        }
        roster
    }
    fn peer() -> crate::Peer {
        crate::Peer {
            id: 0,
            name: "p".into(),
            zone: "z".into(),
            addr: "127.0.0.1:1".parse().unwrap(),
            key: vec![],
            role: Default::default(),
            markers: Vec::new(),
        }
    }
    fn after(start: Instant, ms: u64) -> Instant {
        start + Duration::from_millis(ms)
    }

    // The real leader state in virtual time. Every request and every reply is lost
    // independently: harsher than TCP, which retransmits. No wire or scheduler here.
    type Replies = Vec<Vec<Option<bool>>>;
    struct Sim {
        leader: Contacts,
        roster: Roster,
        n: u64,
        start: Instant,
        dice: u64,
        lost: u64,
        // Outstanding rounds: when they end, what began, and what came back.
        rounds: Vec<(u64, Instant, Vec<u64>, Replies)>,
        rpcs: u64,
    }
    impl Sim {
        fn new(n: u64, lost: u64, seed: u64) -> Self {
            Self {
                leader: Contacts::default(),
                roster: roster(&peer(), n),
                n,
                start: Instant::now(),
                dice: seed,
                lost,
                rounds: Vec::new(),
                rpcs: 0,
            }
        }
        fn arrives(&mut self) -> bool {
            self.dice = self
                .dice
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.dice >> 33) % 1000 >= self.lost
        }
        fn exchange(&mut self) -> bool {
            self.arrives() & self.arrives()
        }
        /// Advance 50 ms; `dead` and `cut` (leader to target only) do not answer.
        fn step(&mut self, ms: u64, dead: &[u64], cut: &[u64]) {
            let now = after(self.start, ms);
            for id in 1..self.n {
                if ms % 650 == (id * 50) % 650
                    && self.exchange()
                    && !dead.contains(&id)
                    && !cut.contains(&id)
                {
                    self.leader.answered.insert(id, now);
                }
            }
            for (_, began, targets, replies) in self
                .rounds
                .extract_if(.., |r| r.0 <= ms)
                .collect::<Vec<_>>()
            {
                self.leader.judge(&targets, &replies, began, now);
            }
            if ms.is_multiple_of(500) {
                let (round, own) = self.leader.plan(0, Some(0), &self.roster, now);
                assert_eq!(own, None);
                if !round.targets.is_empty() {
                    let mut replies = Vec::new();
                    for w in &round.witnesses {
                        let call = self.exchange();
                        let said = round
                            .targets
                            .iter()
                            .map(|t| Some(self.exchange() && !dead.contains(t)))
                            .collect();
                        self.rpcs += 1 + round.targets.len() as u64;
                        if call && !dead.contains(w) {
                            replies.push(said);
                        }
                    }
                    self.rounds.push((ms + 1000, now, round.targets, replies));
                }
            }
        }
    }

    #[test]
    fn dead_peers_are_found_and_lossy_ones_are_not() {
        for n in [20, 40, 100] {
            for (lost, name) in [(0, "healthy"), (50, "5 %"), (80, "8 %")] {
                // Two hours without a failure.
                let mut sim = Sim::new(n, lost, 7);
                let (mut episodes, mut suspected, mut samples) = (0, 0u64, 0u64);
                let mut before: Vec<u64> = vec![];
                for ms in (0..7_200_000).step_by(50) {
                    sim.step(ms, &[], &[]);
                    let now = sim.leader.suspects(after(sim.start, ms));
                    episodes += now.iter().filter(|id| !before.contains(id)).count();
                    suspected += now.len() as u64;
                    samples += n - 1;
                    before = now;
                }
                let steady = sim.rpcs as f64 / 7200.;
                // A kill at every phase of the heartbeat, and whatever is lost.
                let mut times: Vec<u64> = (0..400)
                    .map(|k| {
                        let mut sim = Sim::new(n, lost, 1000 + k);
                        let kill = 6000 + k * 50 % 1300;
                        let mut ms = 0;
                        loop {
                            let dead: &[u64] = if ms >= kill { &[3] } else { &[] };
                            sim.step(ms, dead, &[]);
                            let seen = sim.leader.suspects(after(sim.start, ms)).contains(&3);
                            if ms > kill && seen {
                                // The word leaves with the next heartbeat.
                                return ms - kill + 650;
                            }
                            ms += 50;
                            assert!(ms < kill + 60_000);
                        }
                    })
                    .collect();
                times.sort_unstable();
                eprintln!(
                    "SIM {n} members, {name} loss each way: {episodes} false suspicions in 2 h ({:.5} % of member time), {steady:.3} probe RPC/s; dead peer announced p50 {} p99 {} max {} ms",
                    suspected as f64 * 100. / samples as f64,
                    times[200],
                    times[395],
                    times[399]
                );
                if lost == 0 {
                    assert_eq!((episodes, sim.rpcs), (0, 0));
                }
                assert!(
                    times[if lost == 0 { 399 } else { 360 }] <= 5000,
                    "{times:?}"
                );
                assert!(suspected as f64 / samples as f64 <= 0.0005);
                assert!(steady <= n as f64 * 0.2, "{steady} probe RPC/s");
            }
        }
    }

    #[test]
    fn a_path_lost_only_from_the_leader_is_no_verdict() {
        for lost in [0, 50, 80] {
            let mut sim = Sim::new(20, lost, 3);
            let mut suspected = 0;
            for ms in (0..1_800_000).step_by(50) {
                sim.step(ms, &[], &[3]);
                suspected += u32::from(!sim.leader.suspects(after(sim.start, ms)).is_empty());
            }
            // Two lost pings and no answered one out of three are possible, but rare.
            assert!(
                suspected <= 36_000 * lost as u32 / 1000,
                "{lost}: {suspected}"
            );
        }
    }

    #[test]
    fn a_leader_that_slept_eight_seconds_judges_nobody() {
        let mut sim = Sim::new(20, 0, 1);
        for ms in (0..10_000).step_by(50) {
            sim.step(ms, &[], &[]);
        }
        // A round in flight across the sleep must not count either.
        // After the target's last answer, which is at 9,900.
        let began = after(sim.start, 9_950);
        let wake = after(sim.start, 18_000);
        let no = vec![vec![Some(false)]; 3];
        // The round may be judged before the first tick after the sleep.
        sim.leader.judge(&[3], &no, began, wake);
        assert!(sim.leader.suspects(wake).is_empty());
        // Everybody but one has answered already when that tick comes.
        for id in (1..20).filter(|id| *id != 3) {
            sim.leader.answered.insert(id, wake);
        }
        let (round, _) = sim.leader.plan(0, Some(0), &sim.roster, wake);
        assert_eq!(round, Round::default());
        sim.leader.judge(&[3], &no, began, after(sim.start, 10_900));
        sim.leader.judge(&[3], &no, began, wake);
        assert!(sim.leader.suspects(wake).is_empty());
        for ms in (18_500..30_000).step_by(50) {
            sim.step(ms, &[], &[]);
            assert!(sim.leader.suspects(after(sim.start, ms)).is_empty());
        }
    }

    #[test]
    fn one_lying_late_or_unsure_witness_convicts_nobody_and_stale_rounds_expire() {
        let (yes, no, unknown) = (vec![Some(true)], vec![Some(false)], vec![None]);
        let leading = |sim: &mut Sim| {
            for ms in (0..8_000).step_by(50) {
                sim.step(ms, if ms > 4_000 { &[3] } else { &[] }, &[]);
            }
            sim.leader.suspicion.verdicts.clear();
            (after(sim.start, 7_500), after(sim.start, 8_000))
        };
        for (replies, convicted) in [
            (vec![], false),
            (vec![no.clone()], false),
            (vec![no.clone(), yes.clone(), yes.clone()], false),
            // One that still answers the target outweighs two that do not.
            (vec![no.clone(), no.clone(), yes], false),
            (vec![no.clone(), unknown.clone(), unknown], false),
            (vec![no.clone(), vec![], vec![]], false),
            (vec![no.clone(), no.clone()], true),
        ] {
            let mut sim = Sim::new(20, 0, 1);
            let (began, now) = leading(&mut sim);
            sim.leader.judge(&[3], &replies, began, now);
            assert_eq!(sim.leader.suspects(now) == [3], convicted, "{replies:?}");
        }
        let two = [no.clone(), no];
        // Refuted while the round was out: a restarted peer is not convicted by it.
        let mut sim = Sim::new(20, 0, 1);
        let (began, now) = leading(&mut sim);
        sim.leader.answered.insert(3, began);
        sim.leader.judge(&[3], &two, began, now);
        sim.leader.answered.remove(&3);
        assert!(sim.leader.suspects(now).is_empty());
        // Convicted, then an answer: gone at once, and from the next word.
        sim.leader.judge(&[3], &two, began, now);
        assert_eq!(sim.leader.suspects(now), [3]);
        // A witness that reaches it ends the verdict as well.
        let yes = [vec![Some(true)], vec![Some(false)]];
        sim.leader.judge(&[3], &yes, began, now);
        assert!(sim.leader.suspects(now).is_empty());
        sim.leader.judge(&[3], &two, began, now);
        let version = sim.leader.word().unwrap().0;
        sim.leader.answered.insert(3, now);
        assert!(sim.leader.suspects(now).is_empty());
        sim.leader
            .plan(0, Some(0), &sim.roster, after(sim.start, 8_500));
        assert_eq!(sim.leader.word().unwrap(), (version + 1, vec![]));
        // Out of office: no word, and no old verdict on return.
        sim.leader
            .judge(&[3], &two, after(sim.start, 8_400), after(sim.start, 8_500));
        sim.leader
            .plan(0, Some(1), &sim.roster, after(sim.start, 9_000));
        assert_eq!(sim.leader.word(), None);
        sim.leader
            .plan(0, Some(0), &sim.roster, after(sim.start, 9_500));
        assert!(sim.leader.word().unwrap().1.is_empty());
    }

    #[test]
    fn old_words_do_not_overtake_newer_ones_and_expire() {
        let mut c = Contacts::default();
        let start = Instant::now();
        let at = |ms| after(start, ms);
        c.hear(5, (2, vec![3]), at(0));
        c.hear(5, (1, vec![4]), at(10));
        c.hear(4, (9, vec![5]), at(20));
        assert_eq!(c.suspects(at(100)), [3]);
        c.hear(5, (3, vec![]), at(200));
        c.hear(5, (2, vec![3]), at(210));
        assert!(c.suspects(at(220)).is_empty());
        c.hear(6, (0, vec![7]), at(300));
        assert_eq!(c.suspects(at(3_299)), [7]);
        assert!(c.suspects(at(3_300)).is_empty());
        // A leader restarted within its term.
        c.hear(6, (4, vec![7]), at(4_000));
        c.hear(6, (1, vec![8]), at(7_000));
        assert_eq!(c.suspects(at(7_001)), [8]);
        // Its own answers count more than the word.
        c.answered.insert(8, at(7_100));
        assert!(c.suspects(at(7_200)).is_empty());
    }

    #[test]
    fn a_silent_leader_stays_avoided_through_the_election_and_not_after_its_return() {
        let roster = roster(&peer(), 5);
        let start = Instant::now();
        let at = |ms| after(start, ms);
        let cut_off = || {
            let mut c = Contacts::default();
            for ms in (0..3_500).step_by(500) {
                if ms < 2_000 {
                    c.peers.insert(1, crate::mesh::Contact::Seen(at(ms)));
                }
                assert_eq!(c.plan(2, Some(1), &roster, at(ms)).1, None, "{ms}");
            }
            // Heard last at 1.5 s: from 3.5 s on it is silent, and this node pings it itself.
            let (_, own) = c.plan(2, Some(1), &roster, at(3_500));
            assert_eq!(own, Some((1, true)));
            // The ping fails: what detect() then records.
            c.suspicion.own.insert(1, at(4_000));
            assert_eq!(c.suspects(at(4_100)), [1]);
            c
        };
        let mut c = cut_off();
        for (ms, leader) in [(4_500, None), (5_000, Some(3)), (6_900, Some(3))] {
            c.plan(2, leader, &roster, at(ms));
            assert_eq!(c.suspects(at(ms)), [1]);
        }
        assert!(c.suspects(at(7_000)).is_empty());
        // Its heartbeat arrives again; nobody here called it, so no answer does.
        let mut c = cut_off();
        c.peers.insert(1, crate::mesh::Contact::Seen(at(4_200)));
        c.plan(2, Some(1), &roster, at(4_500));
        assert!(c.suspects(at(4_500)).is_empty());
    }

    // Each tick as the detector runs it: `seen` are the peers heard from, `ago` ms before.
    fn tick(
        c: &mut Contacts,
        me: u64,
        leader: Option<u64>,
        roster: &Roster,
        now: Instant,
        seen: &[(u64, u64)],
    ) -> Option<(u64, bool)> {
        for &(id, ago) in seen {
            c.peers.insert(
                id,
                crate::mesh::Contact::Seen(now - Duration::from_millis(ago)),
            );
        }
        c.plan(me, leader, roster, now).1
    }

    #[test]
    fn every_suspect_a_follower_is_told_of_gets_its_ping_in_turn() {
        let roster = roster(&peer(), 8);
        let start = Instant::now() + Duration::from_secs(100);
        let mut c = Contacts::default();
        let mut pinged = BTreeSet::new();
        for k in 0..40u64 {
            let now = after(start, k * 500);
            // The leader (7) speaks; six members are suspects, still live here, not heard for a while.
            c.hear(1, (k, (1..7).collect()), now);
            let seen: Vec<(u64, u64)> = (1..7).map(|id| (id, 2_500)).chain([(7, 0)]).collect();
            if let Some((id, _)) = tick(&mut c, 0, Some(7), &roster, now, &seen)
                && k >= 8
            {
                pinged.insert(id);
            }
        }
        assert_eq!(pinged, (1..7).collect(), "some suspects are never pinged");
    }

    #[test]
    fn twenty_suspects_of_a_follower_all_get_their_turn() {
        let roster = roster(&peer(), 22);
        let start = Instant::now() + Duration::from_secs(100);
        let mut c = Contacts::default();
        let mut pinged = BTreeSet::new();
        for k in 0..120u64 {
            let now = after(start, k * 500);
            // More suspects than a follower pings in the six seconds a probe used to be remembered.
            c.hear(1, (k, (1..21).collect()), now);
            let seen: Vec<(u64, u64)> = (1..21).map(|id| (id, 2_500)).chain([(21, 0)]).collect();
            if let Some((id, _)) = tick(&mut c, 0, Some(21), &roster, now, &seen) {
                pinged.insert(id);
            }
        }
        assert_eq!(pinged, (1..21).collect(), "some suspects are never pinged");
    }

    #[test]
    fn every_silent_member_gets_its_turn_with_the_leader() {
        // 119 silent members, more than the leader probes in six seconds; none is convicted.
        let roster = roster(&peer(), 130);
        let start = Instant::now() + Duration::from_secs(100);
        let mut c = Contacts::default();
        let mut probed = BTreeSet::new();
        for k in 0..120u64 {
            let now = after(start, k * 500);
            for id in 1..11 {
                c.answered.insert(id, now);
            }
            let (round, own) = c.plan(0, Some(0), &roster, now);
            assert_eq!(own, None);
            assert!(round.targets.len() <= TARGETS);
            probed.extend(round.targets);
        }
        assert_eq!(
            probed,
            (11..130).collect(),
            "some silent members are never probed"
        );
    }

    #[test]
    fn a_silent_leader_is_pinged_although_an_election_began() {
        let roster = roster(&peer(), 5);
        let start = Instant::now() + Duration::from_secs(100);
        let mut c = Contacts::default();
        for k in 0..8u64 {
            tick(
                &mut c,
                2,
                Some(1),
                &roster,
                after(start, k * 500),
                &[(1, 0), (3, 0)],
            );
        }
        // Its last heartbeat came 2.1 s ago; another voter has started an election already.
        let now = after(start, 4_000);
        c.peers.insert(
            1,
            crate::mesh::Contact::Seen(now - Duration::from_millis(2_100)),
        );
        assert_eq!(c.plan(2, None, &roster, now).1, Some((1, true)));
    }

    #[test]
    fn suspects_are_named_once() {
        let mut c = Contacts::default();
        let now = Instant::now();
        c.suspicion.own.insert(3, now);
        c.hear(1, (1, vec![3, 4]), now);
        assert_eq!(c.suspects(now), [3, 4]);
    }

    #[test]
    fn a_member_that_just_joined_has_time_to_answer() {
        let (before, after_join) = (roster(&peer(), 5), roster(&peer(), 6));
        let start = Instant::now() + Duration::from_secs(100);
        let mut c = Contacts::default();
        let mut plan = |k: u64, roster: &Roster| {
            let now = after(start, k * 500);
            for id in 1..5 {
                c.answered.insert(id, now);
            }
            c.plan(0, Some(0), roster, now).0
        };
        for k in 0..12 {
            assert_eq!(plan(k, &before), Round::default());
        }
        // Member 5 is in the list from 6 s on; it has not answered anybody yet.
        for k in 12..16 {
            assert_eq!(plan(k, &after_join), Round::default(), "probed at {k}");
        }
        // Two seconds later it counts as silent like anybody else.
        assert_eq!(plan(16, &after_join).targets, [5]);
    }

    #[test]
    fn a_leader_silent_through_a_long_election_is_still_pinged() {
        let roster = roster(&peer(), 5);
        let start = Instant::now() + Duration::from_secs(100);
        let mut c = Contacts::default();
        for k in 0..8u64 {
            tick(
                &mut c,
                2,
                Some(1),
                &roster,
                after(start, k * 500),
                &[(1, 0), (3, 0)],
            );
        }
        // Heard last at 3.5 s. The election began before this node noticed, and lasts.
        let mut pinged = vec![];
        for k in 8..15u64 {
            let now = after(start, k * 500);
            if let Some(own) = tick(&mut c, 2, None, &roster, now, &[(3, 0)]) {
                pinged.push((k, own));
            }
        }
        assert_eq!(pinged, [(11, (1, true))]);
        // A new leader: from now on it judges the old one, which is not pinged alone any more.
        c.suspicion.own.clear();
        for k in 15..30u64 {
            let now = after(start, k * 500);
            let seen = [(1, 2_500), (3, 0)];
            assert_eq!(tick(&mut c, 2, Some(3), &roster, now, &seen), None);
        }
    }

    #[tokio::test]
    async fn a_refused_probe_leaves_liveness_to_the_regular_scan() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = Config::from_toml(include_str!("../../murmur.example.toml")).unwrap();
        cfg.node.listen = crate::test_listen();
        cfg.node.data_dir = dir.path().into();
        let node = Node::found(cfg).await.unwrap();
        // Bound and dropped: connections to it are refused.
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gone = crate::Peer {
            id: 42,
            addr: closed.local_addr().unwrap(),
            name: "gone".into(),
            ..node.0.peer.clone()
        };
        drop(closed);
        let mut link = Link::new(&gone, &node.0.links.identity).unwrap();
        link.seen = node.0.links.seen.clone();
        node.0.links.cache.lock().unwrap().insert(42, link.clone());
        let live = || node.0.links.seen.lock().unwrap().peers.contains_key(&42);
        node.0.links.seen.lock().unwrap().touch(42);
        assert_eq!(node.answers_ping_on(&link).await, Some(false));
        assert!(live(), "a probe evicted the peer");
        assert!(link.call::<_, ()>("ping", &()).await.is_err());
        assert!(!live());
        node.stop().await.unwrap();
    }

    fn cut(from: &Node, to: u64, request: u64, reply: u64) {
        let link = from.0.links.get(to).unwrap();
        link.lost[0].store(request, Relaxed);
        link.lost[1].store(reply, Relaxed);
    }
    fn isolate(nodes: &[&Node], dead: &Node, rate: u64) {
        for node in nodes.iter().filter(|n| n.id() != dead.id()) {
            cut(node, dead.id(), rate, rate);
            cut(dead, node.id(), rate, rate);
        }
    }
    async fn cluster(n: usize) -> (tempfile::TempDir, Vec<Node>) {
        let names: Vec<_> = (1..n).map(|i| format!("home-{i}")).collect();
        let names: Vec<_> = names.iter().map(String::as_str).collect();
        let (dir, leader, followers) =
            wan_cluster_configured(&names, "[tables.mail]\ntype='stray'\nparity.nodes=2").await;
        let nodes: Vec<_> = std::iter::once(leader).chain(followers).collect();
        timeout(Duration::from_secs(60), async {
            while !nodes.iter().all(|x| x.live_members().len() == n) {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("cluster did not converge");
        sleep(Duration::from_secs(3)).await;
        (dir, nodes)
    }
    async fn stop(nodes: Vec<Node>) {
        join_all(nodes.iter().map(|n| n.stop())).await;
    }

    // Only the public read is observed, so this also runs on code without a detector.
    async fn read_past_a_dead_hint(n: usize, kill_leader: bool) {
        let (_dir, nodes) = cluster(n).await;
        let dead = &nodes[if kill_leader { 0 } else { n - 1 }];
        let holder = &nodes[n - 2];
        let row = Row {
            id: "kept".into(),
            value: "body".into(),
            blob: None,
        };
        holder
            .put_stray("mail", row, &[&holder.0.peer.name, &dead.0.peer.name])
            .await
            .unwrap();
        sleep(Duration::from_secs(1)).await;
        isolate(&nodes.iter().collect::<Vec<_>>(), dead, 1000);
        sleep(Duration::from_secs(5)).await;
        let readers: Vec<_> = nodes
            .iter()
            .filter(|x| x.id() != dead.id() && x.id() != holder.id())
            .collect();
        // Still so after the election, until the regular timeout takes over. A read that waits for the dead hint
        // waits for its lookup's deadline; one that reads past it costs only the search of the other members, which
        // all readers at once (their first connections to most of them included) make take seconds on a slow
        // machine. So the bound is half that deadline, not what a read past the hint takes here.
        for _ in 0..4 {
            let reads = join_all(readers.iter().map(|x| async {
                let hint = [dead.id()];
                let read = x.get_stray_from_ids("mail", "kept", &hint);
                timeout(crate::mesh::CALL_DEADLINE / 2, read).await
            }))
            .await;
            let slow = reads.iter().filter(|r| r.is_err()).count();
            eprintln!("{slow} of {} readers waited for the dead hint", reads.len());
            assert_eq!(slow, 0);
            for read in reads {
                assert_eq!(read.unwrap().unwrap().unwrap().value, "body");
            }
            sleep(Duration::from_millis(1200)).await;
        }
        stop(nodes).await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn twenty_members_read_past_a_dead_hint_within_five_seconds() {
        read_past_a_dead_hint(20, false).await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn forty_members_read_past_a_dead_hint_within_five_seconds() {
        read_past_a_dead_hint(40, false).await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn twenty_members_read_past_a_dead_leader_within_five_seconds() {
        read_past_a_dead_hint(20, true).await;
    }

    // Until aborted: `of` gets nothing back from `dead`, holds it suspected and still live.
    // So only suspicion can keep a route from waiting for it.
    fn hold_suspected(of: &Node, dead: u64) -> tokio::task::JoinHandle<()> {
        cut(of, dead, 1000, 1000);
        let of = of.clone();
        tokio::spawn(async move {
            loop {
                {
                    let mut seen = of.0.links.seen.lock().unwrap();
                    seen.touch(dead);
                    seen.answered.remove(&dead);
                    seen.hear(u64::MAX, (u64::MAX, vec![dead]), Instant::now());
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn routes_try_a_live_suspect_last_and_a_query_says_it_left_one_out() {
        use tokio::io::AsyncReadExt;
        let (_dir, nodes) = cluster(5).await;
        let (reader, writer, holder, dead) = (&nodes[1], &nodes[2], &nodes[3], &nodes[4]);
        let names = [dead.0.peer.name.as_str(), &holder.0.peer.name];
        holder
            .put_stray("mail", test_row("row"), &names)
            .await
            .unwrap();
        holder
            .put_stray_reader("mail", test_row("file"), &[7u8; 1000][..], &names)
            .await
            .unwrap();
        sleep(Duration::from_secs(1)).await;
        let held = [
            hold_suspected(writer, dead.id()),
            hold_suspected(reader, dead.id()),
        ];
        sleep(Duration::from_millis(100)).await;
        for node in [reader, writer] {
            assert_eq!(node.suspects(), [dead.id()]);
            assert!(node.live_members().contains(&dead.id()));
        }
        // A request to the suspect never returns: each of these finishes only without it.
        let quick = Duration::from_millis(1500);
        // The named first holder is the suspect.
        timeout(quick, writer.put_stray("mail", test_row("new"), &names))
            .await
            .expect("the first copy waited for a suspect")
            .unwrap();
        for node in [Some(dead.id()), None] {
            let mut file = timeout(quick, reader.open_stray_file_from("mail", "file", node))
                .await
                .unwrap_or_else(|_| panic!("the file read for {node:?} waited for a suspect"))
                .unwrap();
            let mut body = Vec::new();
            file.read_to_end(&mut body).await.unwrap();
            assert_eq!(body, [7; 1000]);
        }
        let query = |hinted: bool| {
            let hints: Vec<&str> = if hinted { names.to_vec() } else { vec![] };
            async move {
                timeout(quick, reader.query_stray("mail", "", &[], "id", 10, &hints))
                    .await
                    .expect("the query waited for a suspect")
                    .unwrap()
            }
        };
        for hinted in [false, true] {
            let page = query(hinted).await;
            assert!(
                !page.complete,
                "a page without the suspect claims to be complete"
            );
            assert!(page.rows.iter().any(|r| r.id == "row"), "{:?}", page.rows);
        }
        for node in [reader, writer] {
            assert!(node.live_members().contains(&dead.id()));
        }
        // It answers again: it is asked again, and the page is complete.
        for job in held {
            job.abort();
            let _ = job.await;
        }
        cut(reader, dead.id(), 0, 0);
        cut(writer, dead.id(), 0, 0);
        timeout(Duration::from_secs(5), async {
            while !query(false).await.complete || !query(true).await.complete {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("still incomplete after the suspect answered");
        stop(nodes).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn suspicion_is_refuted_also_by_a_restart_and_never_by_one_direction() {
        let (_dir, mut nodes) = cluster(8).await;
        let target = nodes[7].id();
        let suspected = |nodes: &[Node]| {
            nodes
                .iter()
                .filter(|x| x.suspected_members().contains(&target))
                .count()
        };
        // Requests, then replies, between the leader and the target only.
        for (request, reply) in [(1000, 0), (0, 1000)] {
            cut(&nodes[0], target, request, reply);
            for _ in 0..60 {
                assert_eq!(suspected(&nodes), 0, "one direction convicted the target");
                sleep(Duration::from_millis(100)).await;
            }
            cut(&nodes[0], target, 0, 0);
        }
        for restart in [false, true] {
            sleep(Duration::from_secs(3)).await;
            isolate(&nodes.iter().collect::<Vec<_>>(), &nodes[7], 1000);
            let start = Instant::now();
            timeout(Duration::from_secs(6), async {
                while suspected(&nodes[..7]) < 7 {
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("not suspected everywhere");
            eprintln!("suspected on all seven after {:?}", start.elapsed());
            // Long enough that the target has given up on the leader, too.
            sleep(Duration::from_secs(1)).await;
            if restart {
                let mut cfg = nodes[7].0.cfg.clone();
                cfg.node.listen = nodes[7].0.peer.addr;
                nodes[7].stop().await.unwrap();
                for node in &nodes[..7] {
                    cut(node, target, 0, 0);
                }
                nodes[7] = Node::start(cfg).await.unwrap();
            } else {
                isolate(&nodes.iter().collect::<Vec<_>>(), &nodes[7], 0);
            }
            let back = Instant::now();
            timeout(Duration::from_secs(3), async {
                while suspected(&nodes) != 0 {
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("still suspected after it answered");
            // The target, cut off, judged the leader itself. That ends as well.
            timeout(Duration::from_secs(2), async {
                while nodes.iter().any(|x| !x.suspects().is_empty()) {
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("a returned member still avoids somebody");
            eprintln!("restart {restart}: refuted after {:?}", back.elapsed());
        }
        stop(nodes).await;
    }

    // One thread runs all five nodes: sleeping on it stops every one of them.
    #[tokio::test]
    async fn an_event_loop_asleep_for_eight_seconds_accuses_nobody() {
        let (_dir, nodes) = cluster(5).await;
        let target = nodes[4].id();
        cut(&nodes[1], target, 1000, 1000);
        assert_eq!(nodes[1].witness(vec![target]).await.unwrap(), [Some(false)]);
        let (late, ()) = tokio::join!(nodes[1].witness(vec![target]), async {
            std::thread::sleep(Duration::from_secs(8));
        });
        assert_eq!(late.unwrap(), [None], "a late witness accused the target");
        cut(&nodes[1], target, 0, 0);
        for _ in 0..70 {
            for node in &nodes {
                assert_eq!(node.suspects(), [0; 0]);
            }
            sleep(Duration::from_millis(100)).await;
        }
        stop(nodes).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn a_lying_word_changes_neither_placement_nor_membership_nor_copies() {
        let (_dir, nodes) = cluster(5).await;
        let source = &nodes[4];
        let everyone: Vec<u64> = nodes.iter().map(Node::id).collect();
        let rows: Vec<_> = (0..50).map(|i| format!("row-{i}")).collect();
        let place = |id: &String| source.placement_for_row(&format!("mail\0{id}"), &[], id);
        let before: Vec<_> = rows.iter().map(place).collect();
        let voters = || {
            let metrics = nodes[0].0.raft.metrics();
            let metrics = metrics.borrow_watched();
            metrics
                .membership_config
                .membership()
                .voter_ids()
                .collect::<Vec<_>>()
        };
        let quorum = voters();
        // Every node is told, for six seconds, that every node is dead.
        for tick in 0..60 {
            for node in &nodes {
                let mut seen = node.0.links.seen.lock().unwrap();
                seen.answered.clear();
                seen.hear(u64::MAX, (tick, everyone.clone()), Instant::now());
                assert_eq!(seen.suspects(Instant::now()).len(), 5);
            }
            if tick == 10 {
                for id in &rows {
                    let row = Row {
                        id: id.clone(),
                        value: "body".into(),
                        blob: None,
                    };
                    let names = [nodes[1].0.peer.name.as_str(), &nodes[2].0.peer.name];
                    source.put_stray("mail", row, &names).await.unwrap();
                }
                source
                    .delete_stray_on("mail", "row-0", &[nodes[1].id()])
                    .await
                    .unwrap();
            }
            for node in &nodes {
                assert_eq!(node.live_members().len(), 5);
                assert!(node.members().iter().all(|m| m.live));
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(before, rows.iter().map(place).collect::<Vec<_>>());
        assert_eq!(quorum, voters());
        for node in &nodes {
            assert_eq!(node.0.links.store.roster().peers.len(), 5);
            let view: Option<Vec<u8>> = node.with_target(|t| t.repair_view()).await.unwrap();
            if let Some(view) = view {
                let (view, grace) = decode_repair::<RepairView>(&view).unwrap();
                assert_eq!((view.live.len(), grace.len()), (5, 0));
            }
        }
        for home in &nodes[1..3] {
            let db = home.connection().unwrap();
            let count = |sql: &str| db.query_row(sql, [], |r| r.get::<_, u32>(0)).unwrap();
            timeout(Duration::from_secs(5), async {
                while count("SELECT count(*) FROM stray.mail") != 49
                    || count("SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL") != 1
                {
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("a suspected home did not get its copies");
        }
        stop(nodes).await;
    }
}
