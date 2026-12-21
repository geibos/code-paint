//! A read covers only the prefix quarantined before it began. Replies that
//! arrive during RGB download or release stay behind the prefix for a new read.
use engine::Job;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

const COALESCE: Duration = Duration::from_secs(1);
const BATCH: usize = 1024;

#[derive(Clone, Copy)]
pub(super) enum Point {
    Conflict(usize),
    Uncertain(usize),
}

#[derive(Default)]
pub(super) struct Checks {
    points: VecDeque<Point>,
    covered: usize,
    first: Option<Instant>,
    unknown: usize,
    retry: Option<Instant>,
}

impl Checks {
    pub(super) fn add(&mut self, point: Point) {
        let _ = self.first.get_or_insert_with(Instant::now);
        self.points.push_back(point);
        if matches!(point, Point::Uncertain(_)) {
            self.unknown = self.unknown.saturating_add(1);
        }
    }

    #[cfg(test)]
    pub(super) fn age(&mut self) {
        self.first = Instant::now().checked_sub(COALESCE);
    }

    pub(super) fn due(&self, job: &Job) -> bool {
        if let Some(failure) = self.retry {
            return failure.elapsed() >= COALESCE;
        }
        !self.points.is_empty()
            && (self.points.len() >= BATCH
                || job.only_deferred()
                || self.first.is_some_and(|start| start.elapsed() >= COALESCE))
    }

    pub(super) fn retry(&mut self) -> bool {
        if self.retry.is_some() {
            return false;
        }
        self.covered = 0;
        self.retry = Some(Instant::now());
        true
    }

    pub(super) fn start(&mut self) {
        self.covered = self.points.len();
        self.first = None;
    }

    pub(super) const fn len(&self) -> usize {
        self.covered
    }

    pub(super) fn index(&self, offset: usize) -> Option<usize> {
        match *self.points.get(offset)? {
            Point::Conflict(index) | Point::Uncertain(index) => Some(index),
        }
    }

    pub(super) const fn unknown(&self) -> usize {
        self.unknown
    }

    // Sample exactly at admission, before any later receipts are processed.
    pub(super) const fn counts(&self) -> (usize, usize) {
        (self.covered.saturating_sub(self.unknown), self.unknown)
    }

    pub(super) fn finish(&mut self, job: &mut Job) {
        self.retry = None;
        let retired = self.covered.min(BATCH);
        for point in self.points.drain(..retired) {
            match point {
                Point::Conflict(index) => job.release_conflict(index),
                Point::Uncertain(index) => {
                    self.unknown = self.unknown.saturating_sub(1);
                    job.confirm_miss(index);
                }
            }
        }
        self.covered = self.covered.saturating_sub(retired);
    }
}
