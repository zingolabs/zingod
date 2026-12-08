use zcash_protocol::consensus::BlockHeight;

/// One range's heights in walk order, either direction (a range read's position: v1
/// `GetBlockRange`, v2 `GetCompactBlockRange`)
///
/// - `next` `None` = spent, `last` = final height walked, inclusive
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeightWalk {
    descending: bool,
    next: Option<BlockHeight>,
    last: BlockHeight,
}

impl HeightWalk {
    /// `start` to `end`, both inclusive, no higher than `top` (`start > end` = descending)
    ///
    /// - `Err` = the range's low end, above `top` (or nothing held): no height to walk
    pub fn new(
        start: BlockHeight,
        end: BlockHeight,
        top: Option<BlockHeight>,
    ) -> Result<Self, BlockHeight> {
        let descending = start > end;
        let (low, high) = if descending { (end, start) } else { (start, end) };
        let top = top.filter(|&top| low <= top).ok_or(low)?;
        let high = high.min(top);
        let (next, last) = if descending { (high, low) } else { (low, high) };
        Ok(Self { descending, next: Some(next), last })
    }

    pub fn descending(&self) -> bool {
        self.descending
    }

    pub fn next(&self) -> Option<BlockHeight> {
        self.next
    }

    pub fn last(&self) -> BlockHeight {
        self.last
    }

    /// `next` = one past `reached` in walk order (`None` once `last` is walked)
    pub fn step_past(&mut self, reached: BlockHeight) {
        self.next = match (reached == self.last, self.descending) {
            (true, _) => None,
            (false, false) => Some(reached + 1),
            (false, true) => u32::from(reached).checked_sub(1).map(BlockHeight::from),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Ranges over a chain topped at 5, each walked two heights a step: the heights reached, or
    /// the low end refused
    #[test]
    fn a_walk_visits_its_range_in_order_clamped_to_the_top() {
        let h = BlockHeight::from_u32;
        // case, start, end, top, steps reached (Err = refused low end)
        #[rustfmt::skip]
        let cases = [
            ("ascending",           2, 5, Some(5), Ok(vec![3, 5])),
            ("ascending, odd",      2, 4, Some(5), Ok(vec![3, 4])),
            ("top clamps the end",  4, 9, Some(5), Ok(vec![5])),
            ("one height",          3, 3, Some(5), Ok(vec![3])),
            ("descending",          5, 2, Some(5), Ok(vec![4, 2])),
            ("descending, clamped", 9, 4, Some(5), Ok(vec![4])),
            ("descending to zero",  1, 0, Some(5), Ok(vec![0])),
            ("above the top",       6, 9, Some(5), Err(6)),
            ("descending, above",   9, 6, Some(5), Err(6)),
            ("nothing held",        0, 3, None,    Err(0)),
        ];
        for (case, start, end, top, expected) in cases {
            let walked = HeightWalk::new(h(start), h(end), top.map(h)).map(|mut walk| {
                let mut reached = Vec::new();
                while let Some(next) = walk.next() {
                    let last = u32::from(walk.last());
                    let step = match walk.descending() {
                        false => (u32::from(next) + 1).min(last),
                        true => u32::from(next).saturating_sub(1).max(last),
                    };
                    walk.step_past(h(step));
                    reached.push(step);
                }
                reached
            });
            assert_eq!(walked.map_err(u32::from), expected, "{case}");
        }
    }
}
