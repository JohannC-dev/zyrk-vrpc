//! The per-day wallet indexes (`token_history::wallet_day_index`) as a wallet
//! read uses them: an hour where the index says the wallet has no entry is
//! answered without opening the hour, exactly as the per-hour path answers
//! an hour whose `wallets.t2` does not list the wallet (an empty scan).
//!
//! Kept per connection: the tables (tail) of each day's index and the mask
//! of the last wallet looked up in it. No file stays open (a sandbox has
//! few descriptors): before the index of a day answers for one of its
//! hours, the file is checked (one `statx`: same inode, size and mtime as
//! the one loaded), reopened when it changed. The first hour of a day a read
//! gets to loads the indexes of that day and of the next days of the window
//! not seen yet: their tails in one overlapped batch, then the wallet's
//! chunks in another.
//!
//! An hour is skipped only when the day's index covers it as of the hour's
//! current revision (the `hours` row the read planned) and the wallet's
//! mask has no bit for it. Anything else (no index, another version, a
//! corrupt or truncated file, an hour not covered or of another revision,
//! a read error) leaves the hour to the per-hour path: never an error.
use std::{collections::HashMap, fs::File, os::unix::fs::MetadataExt, path::Path};
use token_history::{
    pread::{self, Batch},
    thp2::HourRow,
    wallet_day_index::{self as wallet_days, DayTables},
};

/// Days loaded together at most (the rest of a longer window on a later hour).
const AHEAD_DAYS: i64 = 32;
/// Days kept per connection at most.
const KEPT: usize = 64;

/// What identifies the file a day's tables were read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ident {
    dev: u64,
    ino: u64,
    len: u64,
    mtime: (i64, i64),
}

fn ident(f: &File) -> Option<Ident> {
    ident_of(&f.metadata().ok()?)
}

fn ident_of(m: &std::fs::Metadata) -> Option<Ident> {
    Some(Ident {
        dev: m.dev(),
        ino: m.ino(),
        len: m.len(),
        mtime: (m.mtime(), m.mtime_nsec()),
    })
}

enum State {
    /// No usable index: none, or the file `.0` could not be used.
    Unusable(Option<Ident>),
    Loaded {
        ident: Ident,
        tables: Box<DayTables>,
        /// Mask of the last wallet looked up (`None`: not yet).
        mask: Option<(u32, u32)>,
    },
}

/// A connection's day indexes.
#[derive(Default)]
pub(crate) struct Days {
    enabled: bool,
    days: HashMap<i64, State>,
}

impl Days {
    /// A new read call, of a wallet with the indexes on (`enabled`) or not.
    pub(crate) fn next_call(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// Whether `wallet` has no entry in `hour` (planned row `row`), as the
    /// day's index says; loads, when needed, the indexes of the days from
    /// `hour`'s to `last_hour`'s. `false` whenever the index cannot tell.
    pub(crate) fn absent(
        &mut self,
        dir: &Path,
        hour: i64,
        last_hour: i64,
        wallet: u32,
        row: &HourRow,
    ) -> bool {
        if !self.enabled {
            return false;
        }
        let day = hour.div_euclid(24);
        let last = last_hour.div_euclid(24).clamp(day, day + AHEAD_DAYS - 1);
        self.load(dir, day, last, wallet);
        self.known_absent(hour, wallet, row)
    }

    /// [`Days::absent`] from what is loaded only (no file touched): read-ahead.
    pub(crate) fn known_absent(&self, hour: i64, wallet: u32, row: &HourRow) -> bool {
        if !self.enabled {
            return false;
        }
        let Some(State::Loaded {
            tables,
            mask: Some((w, mask)),
            ..
        }) = self.days.get(&hour.div_euclid(24))
        else {
            return false;
        };
        let hod = hour.rem_euclid(24) as usize;
        *w == wallet && tables.covers(hod, &row.revision()) && mask & (1 << hod) == 0
    }

    /// Checks the index of day `first` and loads the indexes of days
    /// `first..=last` not seen yet, with `wallet`'s mask in each.
    fn load(&mut self, dir: &Path, first: i64, last: i64, wallet: u32) {
        let mut tails: Vec<(i64, File, Ident)> = Vec::new();
        let mut chunks: Vec<(i64, File)> = Vec::new();
        for day in first..=last {
            let path = wallet_days::path(dir, day);
            let known = self.days.get(&day);
            if day != first && known.is_some() {
                // Checked when the read gets to it.
                continue;
            }
            // The file now, compared with the one the tables came from.
            let now = std::fs::metadata(&path).ok().as_ref().and_then(ident_of);
            match (known, now) {
                (_, None) => {
                    self.days.insert(day, State::Unusable(None));
                    continue;
                }
                (Some(State::Unusable(Some(i))), Some(n)) if *i == n => continue,
                (
                    Some(State::Loaded {
                        ident: had, mask, ..
                    }),
                    Some(n),
                ) if *had == n => {
                    if mask.is_some_and(|m| m.0 == wallet) {
                        continue;
                    }
                    match File::open(&path) {
                        Ok(f) if ident(&f) == Some(n) => chunks.push((day, f)),
                        _ => {
                            self.days.insert(day, State::Unusable(None));
                        }
                    }
                    continue;
                }
                _ => {}
            }
            let file = File::open(&path).ok();
            let id = file.as_ref().and_then(ident);
            let (Some(file), Some(id)) = (file, id) else {
                self.days.insert(day, State::Unusable(None));
                continue;
            };
            tails.push((day, file, id));
        }
        if !tails.is_empty() {
            let ranges: Vec<[(u64, u64); 1]> = tails
                .iter()
                .map(|(_, _, id)| {
                    let n = id.len.min(wallet_days::TAIL);
                    [(id.len - n, n)]
                })
                .collect();
            let batches: Vec<Batch> = tails
                .iter()
                .zip(&ranges)
                .map(|((_, f, _), r)| Batch {
                    file: f,
                    ranges: r,
                    gap: 0,
                })
                .collect();
            let read = pread::read_batches(&batches).ok();
            drop(batches);
            for (i, (day, file, id)) in tails.into_iter().enumerate() {
                let tables = read.as_ref().and_then(|r| {
                    match DayTables::parse(r[i].get(0), id.len).ok()? {
                        Ok(t) => Some(t),
                        // Tables larger than the tail (not written today).
                        Err(_) => DayTables::read(&file).ok(),
                    }
                });
                if read.is_none() {
                    // A read error: tried again at the next hour.
                    self.days.insert(day, State::Unusable(None));
                    continue;
                }
                match tables.filter(|t| t.day == day) {
                    Some(tables) => {
                        self.days.insert(
                            day,
                            State::Loaded {
                                ident: id,
                                tables: Box::new(tables),
                                mask: None,
                            },
                        );
                        chunks.push((day, file));
                    }
                    None => {
                        self.days.insert(day, State::Unusable(Some(id)));
                    }
                }
            }
        }
        if !chunks.is_empty() {
            // The chunk of `wallet` in each day, or its mask when none holds it.
            // (day, file, chunk, its range)
            type Want = (i64, File, usize, [(u64, u64); 1]);
            let mut want: Vec<Want> = Vec::new();
            for (day, file) in chunks {
                let Some(State::Loaded { tables, mask, .. }) = self.days.get_mut(&day) else {
                    continue;
                };
                match tables.chunk_of(wallet) {
                    Some((k, off, len)) => want.push((day, file, k, [(off, len as u64)])),
                    None => *mask = Some((wallet, 0)),
                }
            }
            let batches: Vec<Batch> = want
                .iter()
                .map(|(_, f, _, r)| Batch {
                    file: f,
                    ranges: r,
                    gap: 0,
                })
                .collect();
            let read = pread::read_batches(&batches).ok();
            drop(batches);
            for (i, (day, _, k, _)) in want.into_iter().enumerate() {
                let Some(state) = self.days.get_mut(&day) else {
                    continue;
                };
                let State::Loaded {
                    ident,
                    tables,
                    mask,
                } = state
                else {
                    continue;
                };
                let Some(r) = read.as_ref() else {
                    // A read error: tried again at the next hour.
                    *state = State::Unusable(None);
                    continue;
                };
                match tables.mask_in(k, r[i].get(0), wallet) {
                    Ok(m) => *mask = Some((wallet, m)),
                    // A corrupt chunk: the whole day goes the per-hour way.
                    Err(_) => *state = State::Unusable(Some(*ident)),
                }
            }
        }
        if self.days.len() > KEPT {
            self.days.retain(|d, _| (first..=last).contains(d));
        }
    }
}
