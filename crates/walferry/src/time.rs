//! Reads the dates, times and intervals Postgres prints (`datestyle=ISO`, `timezone=UTC`,
//! `intervalstyle=iso_8601`; the connection sets all three).

pub const DAY_US: i64 = 86_400_000_000;

/// A date or timestamp can also be one of Postgres's two endless values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endless<T> {
    Value(T),
    Past,
    Future,
}

struct Text<'a>(&'a [u8]);

impl Text<'_> {
    fn number(&mut self, min_digits: usize) -> Option<i64> {
        let digits = self.0.iter().take_while(|b| b.is_ascii_digit()).count();
        if digits < min_digits || digits > 18 {
            return None;
        }
        let (head, tail) = self.0.split_at_checked(digits)?;
        self.0 = tail;
        Some(head.iter().fold(0, |n, d| n * 10 + i64::from(d - b'0')))
    }

    fn skip(&mut self, wanted: u8) -> Option<()> {
        self.maybe(wanted).then_some(())
    }

    fn maybe(&mut self, wanted: u8) -> bool {
        match self.0.split_first() {
            Some((b, tail)) if *b == wanted => {
                self.0 = tail;
                true
            }
            _ => false,
        }
    }

    /// `.123` as 123000 microseconds; nothing means zero.
    fn fraction(&mut self) -> Option<i64> {
        if !self.maybe(b'.') {
            return Some(0);
        }
        let before = self.0.len();
        let n = self.number(1)?;
        let digits = u32::try_from(before - self.0.len()).ok()?;
        n.checked_mul(10_i64.pow(6_u32.checked_sub(digits)?))
    }

    fn time_us(&mut self) -> Option<i64> {
        let h = self.number(2)?;
        self.skip(b':')?;
        let m = self.number(2)?;
        self.skip(b':')?;
        let s = self.number(2)?;
        if h > 24 || m > 59 || s > 60 {
            return None;
        }
        Some((h * 3600 + m * 60 + s) * 1_000_000 + self.fraction()?)
    }

    /// `+05:30` as seconds; the seconds part is optional, as are the minutes.
    fn offset_s(&mut self) -> Option<i64> {
        let sign = if self.maybe(b'-') { -1 } else { self.skip(b'+').map(|()| 1)? };
        let mut total = self.number(2)? * 3600;
        for unit in [60, 1] {
            if self.maybe(b':') {
                total += self.number(2)? * unit;
            }
        }
        Some(sign * total)
    }

    fn year_month_day(&mut self) -> Option<(i64, i64, i64)> {
        let y = self.number(4)?;
        self.skip(b'-')?;
        let m = self.number(2)?;
        self.skip(b'-')?;
        let d = self.number(2)?;
        ((1..=12).contains(&m) && (1..=31).contains(&d)).then_some((y, m, d))
    }

    fn end(&self) -> Option<()> {
        self.0.is_empty().then_some(())
    }
}

/// Days from 1970-01-01 in the Gregorian calendar.
/// <https://howardhinnant.github.io/date_algorithms.html#days_from_civil>
fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The opposite of [`days`].
#[must_use]
pub fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn endless<T>(text: &[u8], read: impl FnOnce(&[u8], bool) -> Option<T>) -> Option<Endless<T>> {
    match text {
        b"infinity" => Some(Endless::Future),
        b"-infinity" => Some(Endless::Past),
        _ => match text.strip_suffix(b" BC") {
            Some(text) => read(text, true),
            None => read(text, false),
        }
        .map(Endless::Value),
    }
}

/// Postgres counts 1 BC, 2 BC...; the calendar math needs 0, -1...
fn year(y: i64, bc: bool) -> i64 {
    if bc { 1 - y } else { y }
}

/// Days since 1970-01-01.
#[must_use]
pub fn date(text: &[u8]) -> Option<Endless<i64>> {
    endless(text, |text, bc| {
        let mut t = Text(text);
        let (y, m, d) = t.year_month_day()?;
        t.end()?;
        Some(days(year(y, bc), m, d))
    })
}

/// Microseconds since midnight.
#[must_use]
pub fn time(text: &[u8]) -> Option<i64> {
    let mut t = Text(text);
    let us = t.time_us()?;
    t.end()?;
    Some(us)
}

/// Microseconds since midnight UTC. May wrap to the day before or after.
#[must_use]
pub fn time_tz(text: &[u8]) -> Option<i64> {
    let mut t = Text(text);
    let us = t.time_us()?;
    let offset = t.offset_s()?;
    t.end()?;
    Some((us - offset * 1_000_000).rem_euclid(DAY_US))
}

/// Microseconds since 1970-01-01 00:00, with or without an offset at the end.
#[must_use]
pub fn timestamp(text: &[u8], with_offset: bool) -> Option<Endless<i64>> {
    endless(text, |text, bc| {
        let mut t = Text(text);
        let (y, m, d) = t.year_month_day()?;
        t.skip(b' ')?;
        let us = t.time_us()?;
        let offset = if with_offset { t.offset_s()? } else { 0 };
        t.end()?;
        // Postgres allows years up to 294276, a little more than fits: such a value becomes the largest one.
        Some(days(year(y, bc), m, d).saturating_mul(DAY_US).saturating_add(us - offset * 1_000_000))
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Interval {
    pub months: i64,
    pub days: i64,
    pub us: i64,
}

/// Reads `P1Y2M3DT4H5M6.7S`. Every part may have its own sign.
#[must_use]
pub fn interval(text: &[u8]) -> Option<Interval> {
    let mut t = Text(text);
    let mut out = Interval::default();
    let mut in_time = false;
    t.skip(b'P')?;
    while !t.0.is_empty() {
        if t.maybe(b'T') {
            in_time = true;
            continue;
        }
        let sign = if t.maybe(b'-') { -1 } else { 1 };
        let n = sign * t.number(1)?;
        let fraction = sign * t.fraction()?;
        let (unit, tail) = t.0.split_first()?;
        t.0 = tail;
        match (in_time, unit) {
            (false, b'Y') => out.months = out.months.checked_add(n.checked_mul(12)?)?,
            (false, b'M') => out.months = out.months.checked_add(n)?,
            (false, b'D') => out.days = n,
            (true, b'H') => out.us = out.us.checked_add(n.checked_mul(3_600_000_000)?)?,
            (true, b'M') => out.us = out.us.checked_add(n.checked_mul(60_000_000)?)?,
            (true, b'S') => out.us = out.us.checked_add(n.checked_mul(1_000_000)?.checked_add(fraction)?)?,
            _ => return None,
        }
        if fraction != 0 && *unit != b'S' {
            return None;
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn known_dates() {
        for (text, want) in [
            ("1970-01-01", 0),
            ("1969-12-31", -1),
            ("2000-02-29", 11_016),
            ("2026-12-28", 20_815),
            ("0001-01-01", -719_162),
            ("0001-12-31 BC", -719_163),
            ("4713-01-01 BC", -2_440_550),
        ] {
            assert_eq!(date(text.as_bytes()), Some(Endless::Value(want)), "{text}");
        }
        assert_eq!(date(b"infinity"), Some(Endless::Future));
        assert_eq!(date(b"-infinity"), Some(Endless::Past));
        for bad in ["", "2026-13-01", "2026-1-01", "2026-01-01x", "now"] {
            assert_eq!(date(bad.as_bytes()), None, "{bad}");
        }
    }

    #[test]
    fn known_times() {
        assert_eq!(time(b"00:00:00"), Some(0));
        assert_eq!(time(b"24:00:00"), Some(DAY_US));
        assert_eq!(time(b"01:02:03.000004"), Some(3_723_000_004));
        assert_eq!(time(b"01:02:03.5"), Some(3_723_500_000));
        assert_eq!(time(b"01:02:03.0000001"), None);
        assert_eq!(time_tz(b"01:00:00+05:30"), Some(19 * 3_600_000_000 + 1_800_000_000));
        assert_eq!(time_tz(b"23:00:00-02"), Some(3_600_000_000));
    }

    #[test]
    fn known_timestamps() {
        assert_eq!(timestamp(b"1970-01-01 00:00:01", false), Some(Endless::Value(1_000_000)));
        assert_eq!(timestamp(b"1969-12-31 23:59:59.999999", false), Some(Endless::Value(-1)));
        assert_eq!(timestamp(b"1970-01-01 05:30:00+05:30", true), Some(Endless::Value(0)));
        // Postgres's last year does not fit in 64-bit microseconds since 1970: it must not wrap.
        assert_eq!(
            timestamp(b"294246-12-31 23:59:59.999999", false),
            Some(Endless::Value(9_223_371_244_799_999_999))
        );
        assert_eq!(timestamp(b"294276-12-31 23:59:59.999999", false), Some(Endless::Value(i64::MAX)));
        assert_eq!(timestamp(b"1970-01-01 00:00:01+00", false), None);
        assert_eq!(timestamp(b"1970-01-01 00:00:01", true), None);
    }

    #[test]
    fn known_intervals() {
        let of = |months, days, us| Some(Interval { months, days, us });
        assert_eq!(interval(b"P1Y2M3DT4H5M6.7S"), of(14, 3, 14_706_700_000));
        assert_eq!(interval(b"PT0S"), of(0, 0, 0));
        assert_eq!(interval(b"P-1Y-2M3DT-4H-5M-6.000001S"), of(-14, 3, -14_706_000_001));
        assert_eq!(interval(b"PT-0.5S"), of(0, 0, -500_000));
        assert_eq!(interval(b"P1.5Y"), None);
        assert_eq!(interval(b"1 day"), None);
    }

    proptest! {
        #[test]
        fn every_day_survives(n in -2_000_000i64..100_000_000) {
            let (y, m, d) = civil(n);
            prop_assert_eq!(days(y, m, d), n);
        }

        #[test]
        fn garbage_never_panics(text in proptest::collection::vec(any::<u8>(), 0..40)) {
            let _ = (date(&text), time(&text), time_tz(&text), timestamp(&text, true), interval(&text));
        }

        #[test]
        fn long_numbers_never_overflow(text in "[-PTYMDHS0-9:. +]{0,60}") {
            let t = text.as_bytes();
            let _ = (date(t), time(t), time_tz(t), timestamp(t, true), timestamp(t, false), interval(t));
        }
    }
}
