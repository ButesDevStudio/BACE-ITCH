// AP1: keep the previous total lookup page budget across all eight buckets.
// A single bucket may trade a page with another only inside its read-ahead span.
// A moved stream must fit on the last page already read for the map.
const PAGE: usize = 16 * 1024;

#[derive(Clone, Copy)]
struct Path {
    pages: usize,
    spans: usize,
    last: usize,
    modes: [u8; 8],
}

impl Path {
    fn append(mut self, start: usize, len: usize, i: usize, mode: u8) -> Self {
        let first = start / PAGE;
        let last = (start + len - 1) / PAGE;
        // Successive ranges are disjoint and ordered. At most their boundary
        // page overlaps, and adjacent pages can share one read.
        self.pages += last - first + usize::from(first != self.last);
        self.spans += usize::from(first > self.last + 1);
        self.last = last;
        self.modes[i] = mode;
        self
    }
}

// Exclude the shared map page. A moved quantity always stays on that page.
fn lookup_pages(at: usize, len: usize) -> usize {
    if len == 0 { return 0; }
    (at + len).div_ceil(PAGE) - (at / PAGE).max(1)
}

pub(super) fn choose(begin: u64, sizes: [usize; 8], qty: [usize; 8]) -> [u8; 8] {
    // The first pass is the original AP1 planner. Its exact lookup budget
    // bounds the second pass even on skewed blocks. Neither pass encodes data.
    let prior = optimize(begin, sizes, qty, None);
    optimize(begin, sizes, qty, Some(prior))
}

fn optimize(begin: u64, sizes: [usize; 8], qty: [usize; 8], prior: Option<[u8; 8]>) -> [u8; 8] {
    // Translate the map page to page zero, including for aligned starts.
    let start = 1 + (begin as usize).wrapping_sub(1) % PAGE;
    let slack = PAGE - start;
    let mut eligible = 0u8;
    let mut ends = [0; 8];
    let mut end = start;
    for i in 0..8 {
        if sizes[i] > 16 * 1024 * 1024 || qty[i] > sizes[i] {
            return [0; 8];
        }
        end += sizes[i];
        ends[i] = end;
        if (1..=slack).contains(&qty[i]) {
            eligible |= 1 << i;
        }
    }
    if begin.checked_add((end - start) as u64).is_none() {
        return [0; 8];
    }

    let mut limit = [0usize; 8];
    let mut budget = 0;
    let mut prior_shift = 0;
    for i in (0..8).rev() {
        let last = ends[i] + prior_shift;
        limit[i] = if let Some(modes) = prior {
            let moved = if modes[i] == 2 { qty[i] } else { 0 };
            let kept = sizes[i] - moved;
            budget += lookup_pages(last - kept, kept);
            prior_shift += moved;
            // A cold hint may stop early. This is a placement bound, not
            // an assumption that the OS honored any prefetch request.
            last.max(start + (i + 1) * PAGE)
        } else {
            last
        }.div_ceil(PAGE);
    }

    let mut best = (usize::MAX, usize::MAX, u32::MAX, usize::MAX, [0; 8]);
    let mut subsets = Some(eligible);
    'subset: while let Some(mask) = subsets {
        subsets = mask.checked_sub(1).map(|m| m & eligible);
        let mut modes = [0; 8];
        let mut shift = 0;
        let mut cost = 0;
        // Moving later quantities shifts this bucket right by their total.
        // Its start cannot move left. Check the last page and aggregate cost.
        for i in (0..8).rev() {
            let moved = mask & (1 << i) != 0;
            let kept = if moved { sizes[i] - qty[i] } else { sizes[i] };
            let last = ends[i] + shift;
            if prior.is_some() {
                cost += lookup_pages(last - kept, kept);
            }
            if cost > budget || (kept != 0 && last.div_ceil(PAGE) > limit[i]) {
                continue 'subset;
            }
            if moved {
                modes[i] = 2;
                shift += qty[i];
                if shift > slack {
                    continue 'subset;
                }
            }
        }

        // The best prefix ending at each edge suffices. All paths with
        // that endpoint pay exactly the same incremental cost thereafter.
        let mut paths = [Path {
            pages: 1,
            spans: 1,
            last: 0,
            modes,
        }; 2];
        let mut at = start + shift;
        for i in 0..8 {
            if modes[i] == 2 {
                at += sizes[i] - qty[i];
                continue;
            }
            let next = at + sizes[i];
            if qty[i] != 0 {
                let edge = |pos, mode| {
                    let a = paths[0].append(pos, qty[i], i, mode);
                    let b = paths[1].append(pos, qty[i], i, mode);
                    if (a.pages, a.spans, a.modes) <= (b.pages, b.spans, b.modes) {
                        a
                    } else {
                        b
                    }
                };
                paths = [edge(at, 0), edge(next - qty[i], 1)];
            }
            at = next;
        }
        for p in paths {
            best = best.min((p.pages, cost, mask.count_ones(), p.spans, p.modes));
        }
    }
    best.4
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::ops::Range;

    fn pages(pos: usize, len: usize) -> Range<usize> {
        let first = pos / PAGE;
        first..if len == 0 { first } else { (pos + len).div_ceil(PAGE) }
    }

    // Rebuild every possible layout and count physical page sets directly.
    fn exhaustive(begin: usize, sizes: [usize; 8], qty: [usize; 8]) -> [u8; 8] {
        let map = (begin - 1) / PAGE;
        let mut choices = Vec::new();
        let mut strict = (usize::MAX, usize::MAX, usize::MAX, [0u8; 8]);
        'layout: for mut code in 0..3usize.pow(8) {
            let modes: [u8; 8] = std::array::from_fn(|_| {
                let m = code % 3;
                code /= 3;
                m as u8
            });
            let mut common = begin;
            let mut moved = 0;
            for i in 0..8 {
                if qty[i] == 0 && modes[i] != 0 {
                    continue 'layout;
                }
                if modes[i] == 2 {
                    common += qty[i];
                    moved += 1;
                }
            }
            if common > (map + 1) * PAGE {
                continue;
            }
            let mut reads = BTreeSet::from([map]);
            let (mut old, mut at) = (begin, common);
            let mut strict_ok = true;
            let mut cost = 0usize;
            let mut stops = [0; 8];
            for i in 0..8 {
                let kept = sizes[i] - if modes[i] == 2 { qty[i] } else { 0 };
                let prior = pages(old, sizes[i]);
                for p in pages(at, kept) {
                    if p != map {
                        cost += 1;
                        strict_ok &= prior.contains(&p);
                    }
                }
                stops[i] = if kept == 0 { 0 } else { (at + kept).div_ceil(PAGE) };
                match modes[i] {
                    0 => reads.extend(pages(at, qty[i])),
                    1 => reads.extend(pages(at + kept - qty[i], qty[i])),
                    _ => (), // already in the map page
                }
                at += kept;
                old += sizes[i];
            }
            assert_eq!(at, old);
            let spans = reads.iter().filter(|&&p| !reads.contains(&(p + 1))).count();
            if strict_ok {
                strict = strict.min((reads.len(), moved, spans, modes));
            }
            choices.push(((reads.len(), cost, moved, spans, modes), stops));
        }
        let &(ref baseline, limits) = choices.iter().find(|(key, _)| key.4 == strict.3).unwrap();
        choices.iter().filter(|(key, stops)| {
            key.1 <= baseline.1 && (0..8).all(|i| {
                stops[i] <= limits[i].max((begin + (i + 1) * PAGE).div_ceil(PAGE))
            })
        }).map(|c| c.0).min().unwrap().4
    }

    #[test]
    fn matches_every_layout_at_boundaries_and_under_skew() {
        let mut seed = 71u32;
        let mut draw = || {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            seed as usize
        };
        for offset in [0, 1, 4, PAGE / 2, PAGE - 1] {
            for case in 0..4 {
                let sizes = std::array::from_fn(|_| 12 + draw() % (3 * PAGE));
                let qty = std::array::from_fn(|i| match case {
                    0 => 1 + draw() % sizes[i].min(2048),
                    1 => draw() % sizes[i],
                    2 if i % 3 == 0 => 0,
                    2 => 4,
                    _ => sizes[i],
                });
                let at = 92 * PAGE + offset;
                let expected = exhaustive(at, sizes, qty);
                assert_eq!(choose(at as u64, sizes, qty), expected);
                assert_eq!(choose((1u64 << 50) + at as u64, sizes, qty), expected);
            }
        }
    }

    #[test]
    fn empty_full_and_invalid_lanes() {
        assert_eq!(choose(1, [4; 8], [0; 8]), [0; 8]);
        let sizes = [0, 4, PAGE, 8, 0, 2 * PAGE, 4, 128];
        let qty = [0, 0, PAGE, 4, 0, PAGE + 1, 0, 128];
        assert_eq!(choose(1, sizes, qty), exhaustive(1, sizes, qty));
        assert_eq!(choose(1, [16 << 20; 8], [16 << 20; 8]), [0; 8]);
        assert_eq!(choose(u64::MAX - 3, [100; 8], [3; 8]), [0; 8]);
        assert_eq!(choose(8, [usize::MAX; 8], [2; 8]), [0; 8]);
        assert_eq!(choose(8, [7; 8], [8; 8]), [0; 8]);
    }
}
