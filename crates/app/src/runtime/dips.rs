use core::fmt::Write as _;
use model::{Phase, RequestStats, Snapshot};
use std::time::Instant;

const HISTORY: usize = 8;
const OUTCOMES: [&str; 5] = ["429", "5xx", "failed", "403", "WS disconnects"];

#[derive(Default)]
pub(crate) struct Dips {
    start: Option<Instant>,
    second: Option<u64>,
    previous: Option<Reading>,
    price: Silence,
    post: Silence,
}

#[derive(Default)]
struct Silence {
    total: u64,
    since: Option<Instant>,
}

impl Silence {
    const fn observe(&mut self, now: Instant, request: &RequestStats) {
        self.since = match (request.slots.used, self.since) {
            (0, _) => None,
            (_, Some(start)) if self.total == request.total => Some(start),
            _ => Some(now),
        };
        self.total = request.total;
    }

    fn describe(&self, line: &mut String, now: Instant, request: &RequestStats) {
        let used = request.slots.used;
        let limit = request.slots.limit;
        let _ = write!(line, " {used}/{limit}");
        if let Some(start) = self.since
            && start < now
        {
            let millis = now.saturating_duration_since(start).as_millis();
            let _ = write!(line, " quiet {millis}ms");
        }
    }
}

struct Reading {
    generation: u64,
    accepted: Option<f64>,
    failures: [u64; 5],
    errors: u64,
    refreshes: u64,
    price: Window,
    post: Window,
    online: usize,
    delays: [f64; 3],
}

struct Window {
    rate: f64,
    slots: usize,
}

impl Dips {
    pub(super) fn offset(&self, now: Instant) -> Option<u64> {
        self.start
            .map(|start| now.saturating_duration_since(start).as_secs())
    }

    pub(crate) fn begin(&mut self, now: Instant) {
        let _ = self.start.get_or_insert(now);
    }

    pub(super) fn sample(&mut self, now: Instant, view: &mut Snapshot) {
        if view.phase != Phase::Running {
            self.price.since = None;
            self.post.since = None;
            self.suspend(now, view);
            return;
        }
        self.price.observe(now, &view.http.pricing);
        self.post.observe(now, &view.http.publish);
        self.sample_running(now, view);
    }

    fn sample_running(&mut self, now: Instant, view: &mut Snapshot) {
        let resumed = self.start.is_some() && self.second.is_none();
        let start = *self.start.get_or_insert(now);
        let second = now.saturating_duration_since(start).as_secs();
        if self.second.replace(second) == Some(second) {
            return;
        }
        // On resume, counters are fresh but the rate can predate the pause.
        let current =
            has_work(view).then(|| Reading::capture(view, (!resumed).then_some(view.accepted_ps)));
        if let (Some(previous), Some(reading)) = (&self.previous, &current)
            && let Some(mut line) = previous.drop_header(second, view.accepted_ps, reading)
        {
            self.describe_slots(now, view, &mut line);
            previous.describe(&mut line, view, reading);
            record(view, line);
        }
        self.previous = current;
    }

    fn describe_slots(&self, now: Instant, view: &Snapshot, line: &mut String) {
        line.push_str(" · price");
        self.price.describe(line, now, &view.http.pricing);
        line.push_str(" · POST");
        self.post.describe(line, now, &view.http.publish);
    }

    // Backoff can interrupt a bucket before the next accepted rate exists.
    fn suspend(&mut self, now: Instant, view: &mut Snapshot) {
        self.second = None;
        let (Some(start), Some(previous)) = (self.start, self.previous.take()) else {
            return;
        };
        if !matches!(view.phase, Phase::Paused | Phase::Stopped) {
            return;
        }
        let failures = outcomes(view);
        if failures == previous.failures && view.errors == previous.errors {
            return;
        }
        let second = now.saturating_duration_since(start).as_secs();
        let mut line = format!("+{second}s interrupted");
        if let Some(rate) = previous.accepted {
            let _ = write!(line, " · accepted {rate:.0}/s");
        }
        previous.describe_errors(&mut line, failures, view.errors);
        let reads = view.refreshes.saturating_sub(previous.refreshes);
        describe_sync(&mut line, view, reads);
        record(view, line);
    }
}

// The phase stays Running while Defend watches a matching canvas.
const fn has_work(view: &Snapshot) -> bool {
    let stages = &view.queues;
    view.queued > 0
        || view.deferred > 0
        || stages.pricing.used > 0
        || stages.ready.used > 0
        || stages.computing.used > 0
        || stages.verify.used > 0
        || stages.journal.used > 0
        || stages.publish.used > 0
}

fn outcomes(view: &Snapshot) -> [u64; 5] {
    let http = &view.http;
    let mut counts = [0_u64, 0, 0, 0, view.reconnects];
    for request in [&http.pricing, &http.publish, &http.config, &http.board] {
        let status = &request.status;
        counts[0] = counts[0].saturating_add(status.limited);
        counts[1] = counts[1].saturating_add(status.server);
        counts[2] = counts[2].saturating_add(status.failed);
        counts[3] = counts[3].saturating_add(status.forbidden);
    }
    counts
}

fn online(view: &Snapshot) -> usize {
    view.nodes.iter().filter(|node| node.connected).count()
}

const fn delays(view: &Snapshot) -> [f64; 3] {
    [
        view.lan_ms[1],
        view.diagnostics.lan_queue_ms[1],
        view.diagnostics.lan_handle_ms[1],
    ]
}

impl Reading {
    fn capture(view: &Snapshot, accepted: Option<f64>) -> Self {
        Self {
            generation: view.generation,
            accepted,
            failures: outcomes(view),
            errors: view.errors,
            refreshes: view.refreshes,
            price: Window::capture(&view.http.pricing),
            post: Window::capture(&view.http.publish),
            online: online(view),
            delays: delays(view),
        }
    }

    fn drop_header(&self, second: u64, rate: f64, current: &Self) -> Option<String> {
        let base = self.accepted?;
        // Ignore normal single-receipt jitter and changes of the active manifest.
        if base < 4.0 || rate > base * 0.5 || self.generation != current.generation {
            return None;
        }
        Some(format!("+{second}s accepted {base:.0}→{rate:.0}/s"))
    }

    fn describe(&self, line: &mut String, view: &Snapshot, current: &Self) {
        self.describe_errors(line, current.failures, current.errors);
        self.describe_lan(line, current);
        describe_sync(line, view, current.refreshes.saturating_sub(self.refreshes));
        backlog(line, view);
        self.price.describe(line, "price", &current.price);
        self.post.describe(line, "POST", &current.post);
    }

    fn describe_errors(&self, line: &mut String, failures: [u64; 5], errors: u64) {
        let before = line.len();
        for ((label, count), base) in OUTCOMES.into_iter().zip(failures).zip(self.failures) {
            if count > base {
                let _ = write!(line, " · {label} +{}", count.saturating_sub(base));
            }
        }
        if line.len() == before && errors > self.errors {
            let _ = write!(line, " · errors +{}", errors.saturating_sub(self.errors));
        }
    }

    fn describe_lan(&self, line: &mut String, current: &Self) {
        let connected = current.online;
        if connected < self.online {
            let _ = write!(line, " · nodes {}→{connected}", self.online);
        }
        let labels = ["LAN", "LAN queue", "LAN handling"];
        for ((label, old), new) in labels.into_iter().zip(self.delays).zip(current.delays) {
            if new >= 10.0 && new >= old * 2.0 {
                let _ = write!(line, " · {label} p95 {old:.0}→{new:.0} ms");
            }
        }
    }
}

impl Window {
    const fn capture(request: &RequestStats) -> Self {
        Self {
            rate: request.rate,
            slots: request.slots.limit,
        }
    }

    fn describe(&self, line: &mut String, label: &str, current: &Self) {
        let Self { rate, slots } = *current;
        if (rate - self.rate).abs() >= 1.0 {
            let _ = write!(line, " · {label} {:.0}→{rate:.0}/s", self.rate);
        }
        if slots != self.slots {
            let _ = write!(line, " · {label} slots {}→{slots}", self.slots);
        }
    }
}

fn describe_sync(line: &mut String, view: &Snapshot, reads: u64) {
    if !view.synced {
        line.push_str(" · syncing");
    }
    if !view.sync_detail.is_empty() {
        let _ = write!(line, " · {}", view.sync_detail);
        match (view.http.config.slots.used, view.http.board.slots.used) {
            (1, _) => line.push_str(" config"),
            (_, 1) => line.push_str(" RGB"),
            _ => {}
        }
        if view.sync_detail.ends_with("drain") {
            let _ = write!(line, " · pending POST {}", view.http.publish.slots.used);
        }
    }
    if reads > 0 {
        let _ = write!(line, " · board refresh +{reads}");
    }
}

fn backlog(line: &mut String, view: &Snapshot) {
    let stages = &view.queues;
    let pending = stages
        .publish
        .used
        .saturating_sub(view.http.publish.slots.used);
    for (label, count) in [
        ("POST backlog", pending),
        ("journal", stages.journal.used),
        ("verify", stages.verify.used),
        ("queued", view.queued),
    ] {
        if count > 0 {
            let _ = write!(line, " · {label} {count}");
        }
    }
}

fn record(view: &mut Snapshot, line: String) {
    if view.drops.len() >= HISTORY {
        let _ = view.drops.remove(0);
    }
    view.drops.push(line);
}

#[cfg(test)]
mod tests;
