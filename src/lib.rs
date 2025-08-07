/*!
This crate implements a simple, single-layer timing wheel designed to support efficient updates and
batch queries for scheduled jobs. Jobs are assigned to timeslots, and are unordered within their
slot. Adding, removing or rescheduling a job is `O(1)`, and extracting the jobs that are due is
`O(k)`.

```
use jobsworth::TimingWheel;

let mut q = TimingWheel::new(10);
let jobs = [0, 1, 2, 3, 4, 5, 6];
for job in jobs {
    q.schedule_at(job, job + 1);
}
let results1 = jobs.map(|job| q.deadline_of(job).unwrap());
assert_eq!(results1, [1, 2, 3, 4, 5, 6, 7]);

assert_eq!(q.extract(), vec![]);
assert_eq!(q.extract(), vec![0]);
assert_eq!(q.deadline_of(0), None);
assert_eq!(q.current_counter(), 2);
assert_eq!(q.total_jobs(), 6);

for job in jobs {
    q.schedule_at_or_before(job, 5);
}
let results2 = jobs.map(|job| q.deadline_of(job).unwrap());
assert_eq!(results2, [5, 2, 3, 4, 5, 5, 5]);

for job in jobs {
    q.schedule_at_or_after(job, 4);
}
let results2 = jobs.map(|job| q.deadline_of(job).unwrap());
assert_eq!(results2, [5, 4, 4, 4, 5, 5, 5]);
```

# Usage

The library does as little as possible, to put off doing jobs as long as possible. The
implementation prioritises simplicity, while allowing the user to build what they need on top of it.

To use the [`TimingWheel`], you need to define a mapping from your timer domain to `usize`, and
determine the number of timing buckets you want. The mapping might be a frame count, milliseconds,
days, or anything else. The number of buckets determines the granularity of timing,

Jobs can be added with three different rules for handling the case where the job is already in the
wheel. The current deadline can be overwritten and the new one used, or the lower of the two
deadlines can be used, or the higher of the two.

The deadlines are used modulo the number of buckets, so deadlines outside a window with
[`TimingWheel::bucket_count`] steps will silently alias to a value within the range in use. This means that
[`TimingWheel::schedule_at_or_before`] and [`TimingWheel::schedule_at_or_after`] will have unpredictable behaviour on aliased
deadlines, but affected jobs will still be reliably extracted at some point within the cycle.

Jobs are extracted by bucket. If you want more granularity, use more buckets and extract a variable
number of them. Or add the jobs you don't want back into the wheel. Methods are provided to query
the number of jobs in the upcoming buckets.

When a bucket is extracted, the wheel's internal counter is incremented. The counter wraps around at
the number of buckets. There is no explicit handling of the counter or deadlines exceeding
[`usize::MAX`].
*/

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;

pub struct TimingWheel<T: Eq + Hash + Copy> {
    buckets: Vec<HashSet<T>>,
    deadlines: HashMap<T, usize>,
    counter: usize,
    total_jobs: usize,
}

impl<T> TimingWheel<T>
where
    T: Eq + Hash + Copy,
{
    /// Create a new [`TimingWheel`] with the specified number of buckets.
    pub fn new(num_buckets: usize) -> Self {
        Self::new_with_counter(num_buckets, 0)
    }

    /// Create a new [`TimingWheel`] with the specified number of buckets,
    /// initialising the counter to the specified value.
    pub fn new_with_counter(num_buckets: usize, starting_counter: usize) -> Self {
        assert!(num_buckets > 0, "Number of buckets must be greater than 0");

        Self {
            buckets: (0..num_buckets).map(|_| HashSet::new()).collect(),
            deadlines: HashMap::new(),
            counter: starting_counter,
            total_jobs: 0,
        }
    }

    /// Create a new TimingWheel from the specified jobs.
    pub fn from(jobs: impl Iterator<Item = (T, usize)>, num_buckets: usize) -> Self {
        Self::from_with_counter(jobs, num_buckets, 0)
    }

    /// Create a new TimingWheel from the specified jobs, with the counter initialised.
    pub fn from_with_counter(
        jobs: impl Iterator<Item = (T, usize)>,
        num_buckets: usize,
        starting_counter: usize,
    ) -> Self {
        let mut q = Self::new_with_counter(num_buckets, starting_counter);
        for (job, deadline) in jobs {
            q.schedule_at(job, deadline);
        }
        q
    }

    /// Get the bucket index for a given deadline.
    #[inline]
    fn bucket_index(&self, deadline: usize) -> usize {
        deadline % self.buckets.len()
    }

    #[inline]
    fn schedule_with_condition<F>(&mut self, job: T, deadline: usize, should_update: F)
    where
        F: FnOnce(usize, usize) -> bool,
    {
        let bucket_idx = self.bucket_index(deadline);
        match self.deadlines.entry(job) {
            Entry::Occupied(mut entry) => {
                let current_deadline = *entry.get();
                if should_update(deadline, current_deadline) {
                    entry.insert(deadline);
                    let old_bucket_idx = self.bucket_index(current_deadline);
                    self.buckets[old_bucket_idx].remove(&job);
                    self.buckets[bucket_idx].insert(job);
                }
            }
            Entry::Vacant(entry) => {
                self.buckets[bucket_idx].insert(job);
                entry.insert(deadline);
                self.total_jobs += 1;
            }
        }
    }

    /// Schedule a job at a specific deadline.
    /// If the job is not present, add it.
    /// If it is, reschedule it to the specified deadline.
    pub fn schedule_at(&mut self, job: T, deadline: usize) {
        self.schedule_with_condition(job, deadline, |new, current| new != current);
    }

    /// Schedule a job at a specific deadline.
    /// If the job is not present, add it.
    /// If it is, reschedule it if its existing deadline is later than the specified one.
    pub fn schedule_at_or_before(&mut self, job: T, deadline: usize) {
        self.schedule_with_condition(job, deadline, |new, current| new < current);
    }

    /// Schedule a job at a specific deadline.
    /// If the job is not present, add it.
    /// If it is, reschedule it if its existing deadline is sooner than the specified one.
    pub fn schedule_at_or_after(&mut self, job: T, deadline: usize) {
        self.schedule_with_condition(job, deadline, |new, current| new > current);
    }

    /// Remove a job from the queue, returning the deadline it was scheduled for.
    pub fn remove(&mut self, job: T) -> Option<usize> {
        if let Some(deadline) = self.deadlines.remove(&job) {
            let bucket_idx = self.bucket_index(deadline);
            self.buckets[bucket_idx].remove(&job);
            self.total_jobs -= 1;
            Some(deadline)
        } else {
            None
        }
    }

    /// Extract the jobs in the current bucket.
    pub fn extract(&mut self) -> Vec<T> {
        let bucket_index = self.counter % self.buckets.len();
        let jobs = self.buckets[bucket_index]
            .drain()
            .inspect(|job| {
                let _ = self.deadlines.remove(job);
            })
            .collect::<Vec<T>>();
        self.counter += 1;
        self.total_jobs -= jobs.len();
        jobs
    }

    /// Return the number of distinct buckets.
    pub fn bucket_count(&self) -> usize {
        self.buckets.len()
    }

    /// Return the current counter value.
    pub fn current_counter(&self) -> usize {
        self.counter
    }

    /// Return the total number of jobs.
    pub fn total_jobs(&self) -> usize {
        self.total_jobs
    }

    /// Return the number of jobs in the next bucket.
    pub fn next_bucket_size(&self) -> usize {
        self.buckets[self.counter % self.buckets.len()].len()
    }

    /// Return the number of jobs in the next `n` buckets respectively.
    pub fn next_n_bucket_sizes(&self, n: usize) -> Vec<usize> {
        self.next_n_bucket_sizes_iter(n).collect()
    }

    /// Return an iterator over the sizes of the next `n` buckets.
    pub fn next_n_bucket_sizes_iter(&self, n: usize) -> impl Iterator<Item = usize> {
        (0..n.min(self.buckets.len())).map(|i| {
            let bucket_idx = (self.counter + i) % self.buckets.len();
            self.buckets[bucket_idx].len()
        })
    }

    /// Return the current deadline of the specified job.
    pub fn deadline_of(&self, job: T) -> Option<usize> {
        self.deadlines.get(&job).map(|&d| d)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_iterator_extraction() {
        let mut queue = TimingWheel::new(10);

        // Add jobs to current bucket
        queue.schedule_at(1, 0);
        queue.schedule_at(2, 0);
        queue.schedule_at(3, 1); // Different bucket

        // Extract next bucket using iterator
        let extracted: Vec<u64> = queue.extract();
        assert_eq!(extracted.len(), 2);
        assert_eq!(queue.current_counter(), 1);
        assert_eq!(queue.total_jobs(), 1);
    }
}
