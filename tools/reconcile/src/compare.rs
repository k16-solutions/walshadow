use crate::Result;
use crate::config::Args;
use crate::schema::Schema;
use rand::seq::IteratorRandom;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const BUCKETS: usize = 1024;
const SAMPLE: usize = 100;
type Hash = [u8; 32];

pub struct Rows {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    bytes_left: usize,
    row_limit: usize,
}

impl Rows {
    pub fn new(args: &Args) -> Self {
        Self {
            data: BTreeMap::new(),
            bytes_left: args.max_bytes(),
            row_limit: args.max_rows as usize,
        }
    }

    pub fn insert(&mut self, schema: &Schema, values: &[Option<&str>], source: bool) -> Result<()> {
        if self.data.len() == self.row_limit {
            return Err("row limit exceeded");
        }
        if values.iter().flatten().map(|v| v.len()).sum::<usize>() > self.bytes_left {
            return Err("byte limit exceeded");
        }
        let (key, row) = schema.encode(values, source)?;
        self.bytes_left = self
            .bytes_left
            .checked_sub(key.len() + row.len())
            .ok_or("byte limit exceeded")?;
        if self.data.insert(key, row).is_some() {
            return Err("duplicate primary key");
        }
        Ok(())
    }

    fn hashes(&self) -> Vec<Hash> {
        let mut buckets = vec![Sha256::new(); BUCKETS];
        for (key, row) in &self.data {
            let hash = &mut buckets[bucket(key)];
            hash.update((key.len() as u64).to_be_bytes());
            hash.update(key);
            hash.update((row.len() as u64).to_be_bytes());
            hash.update(row);
        }
        buckets.into_iter().map(|h| h.finalize().into()).collect()
    }
}

fn bucket(key: &[u8]) -> usize {
    let hash = Sha256::digest(key);
    u16::from_be_bytes([hash[0], hash[1]]) as usize % BUCKETS
}

#[derive(Eq, PartialEq)]
struct Difference {
    source: Option<Hash>,
    view: Option<Hash>,
}

pub struct Scan {
    differences: BTreeMap<Hash, Difference>,
    source_rows: usize,
    view_rows: usize,
    mismatched_buckets: usize,
    sampled_rows: usize,
    sample_mismatches: usize,
}

#[derive(Serialize)]
pub struct Comparison {
    passes: u8,
    source_rows: usize,
    view_rows: usize,
    buckets: usize,
    mismatched_buckets: usize,
    sampled_rows: usize,
    sample_mismatches: usize,
    pub missing_rows: usize,
    pub extra_rows: usize,
    pub changed_rows: usize,
    pub unsettled_rows: usize,
}

impl Comparison {
    pub fn confirmed(&self) -> usize {
        self.missing_rows + self.extra_rows + self.changed_rows
    }
}

impl Scan {
    pub fn compare(source: Rows, view: Rows, oracle: bool) -> Self {
        let mismatched: Vec<bool> = source
            .hashes()
            .iter()
            .zip(view.hashes())
            .map(|(a, b)| *a != b)
            .collect();
        let sample = source.data.iter().choose_multiple(&mut rand::rng(), SAMPLE);
        let sample_mismatches = sample
            .iter()
            .filter(|&&(key, row)| view.data.get(key) != Some(row))
            .count();
        let mut differences = BTreeMap::new();
        let keys = source
            .data
            .keys()
            .chain(view.data.keys().filter(|k| !source.data.contains_key(*k)));
        for key in keys {
            if !oracle && sample_mismatches == 0 && !mismatched[bucket(key)] {
                continue;
            }
            let left = source.data.get(key);
            let right = view.data.get(key);
            if left != right {
                differences.insert(
                    Sha256::digest(key).into(),
                    Difference {
                        source: left.map(|s| Sha256::digest(s).into()),
                        view: right.map(|s| Sha256::digest(s).into()),
                    },
                );
            }
        }
        Self {
            differences,
            source_rows: source.data.len(),
            view_rows: view.data.len(),
            mismatched_buckets: mismatched.into_iter().filter(|&v| v).count(),
            sampled_rows: sample.len(),
            sample_mismatches,
        }
    }

    pub fn equal(&self) -> bool {
        self.differences.is_empty()
    }

    pub fn report(self, first: Option<&Self>) -> Comparison {
        let mut result = Comparison {
            passes: if first.is_some() { 2 } else { 1 },
            source_rows: self.source_rows,
            view_rows: self.view_rows,
            buckets: BUCKETS,
            mismatched_buckets: self.mismatched_buckets,
            sampled_rows: self.sampled_rows,
            sample_mismatches: self.sample_mismatches,
            missing_rows: 0,
            extra_rows: 0,
            changed_rows: 0,
            unsettled_rows: 0,
        };
        for (key, diff) in self.differences {
            if first.is_some_and(|prior| prior.differences.get(&key) != Some(&diff)) {
                result.unsettled_rows += 1;
            } else if diff.source.is_none() {
                result.extra_rows += 1;
            } else if diff.view.is_none() {
                result.missing_rows += 1;
            } else {
                result.changed_rows += 1;
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Column;
    use tokio_postgres::types::Type;

    fn rows() -> Rows {
        Rows {
            data: BTreeMap::new(),
            bytes_left: 1024 * 1024,
            row_limit: 4096,
        }
    }

    #[test]
    fn find_swaps_without_sampling_or_collation_dependence() {
        let mut left = rows();
        let mut right = rows();
        for n in 0u32..4096 {
            left.data
                .insert(n.to_be_bytes().to_vec(), n.to_be_bytes().to_vec());
            let key = 4095 - n;
            let value = match key {
                10 => 3000,
                3000 => 10,
                _ => key,
            };
            right
                .data
                .insert(key.to_be_bytes().to_vec(), value.to_be_bytes().to_vec());
        }
        let result = Scan::compare(left, right, false).report(None);
        assert_eq!(result.sampled_rows, SAMPLE);
        assert_eq!(result.changed_rows, 2);
        assert!((1..=2).contains(&result.mismatched_buckets));
    }

    #[test]
    fn only_confirm_identical_differences_per_key() {
        let mut before = rows();
        let mut after = rows();
        let mut view = rows();
        for n in 1..=3 {
            before.data.insert(vec![n], vec![n]);
        }
        after.data.insert(vec![1], vec![1]);
        after.data.insert(vec![2], vec![20]);
        after.data.insert(vec![4], vec![40]);
        view.data.insert(vec![5], vec![50]);
        let first = Scan::compare(before, rows(), false);
        let result = Scan::compare(after, view, false).report(Some(&first));
        assert_eq!(result.missing_rows, 1);
        assert_eq!(result.unsettled_rows, 3);
        assert_eq!(result.confirmed(), 1);
    }

    #[test]
    fn count_keys_and_framing_in_the_byte_budget() {
        let schema = Schema {
            columns: vec![Column::new("n".into(), Type::TEXT.oid(), -1)],
            keys: vec![0],
        };
        let mut data = rows();
        data.bytes_left = 17;
        assert_eq!(
            data.insert(&schema, &[Some("x")], true),
            Err("byte limit exceeded")
        );
    }
}
