use std::fmt::{self, Formatter};

use jiff::{ToSpan, ZonedDateTime, civil::date, tz::TimeZone};

use crate::interval::{
    date_tz::DateTz,
    interval_base::{DateExt, IntervalTzLike},
    term_tz::TermTz,
};

#[derive(PartialEq, Debug, Clone, Hash, Eq, PartialOrd, Ord)]
pub struct MonthTz(ZonedDateTime);

pub fn month_tz(year: i16, month: i8, tz: &str) -> MonthTz {
    MonthTz::new(year, month, tz)
}

impl MonthTz {
    pub fn new(year: i16, month: i8, tz: &str) -> MonthTz {
        let start = date(year, month, 1).at(0, 0, 0, 0).in_tz(tz).unwrap();
        MonthTz(start)
    }

    pub fn containing(zoned: ZonedDateTime) -> Self {
        MonthTz(
            zoned
                .with()
                .day(1)
                .hour(0)
                .minute(0)
                .second(0)
                .nanosecond(0)
                .build()
                .unwrap(),
        )
    }

    pub fn start_date(&self) -> DateTz {
        DateTz::containing(&self.start())
    }

    pub fn end_date(&self) -> DateTz {
        DateTz::containing(&self.end().checked_sub(1.day()).unwrap())
    }

    pub fn time_zone(&self) -> &TimeZone {
        self.0.time_zone()
    }

    pub fn next(&self) -> MonthTz {
        MonthTz(self.start().saturating_add(1.month()))
    }

    pub fn year(&self) -> i16 {
        self.0.year()
    }

    pub fn month(&self) -> i8 {
        self.0.month()
    }

    pub fn day_count(&self) -> usize {
        date(self.year(), self.month(), 1).last_of_month().day() as usize
    }

    pub fn hour_count(&self) -> usize {
        let span = &self.0.until(&self.next().start()).unwrap();
        span.get_hours() as usize
    }

    pub fn days(&self) -> Vec<DateTz> {
        let mut days = Vec::new();
        let mut current = self.start_date();
        let end = self.end_date();
        while current <= end {
            days.push(current.clone());
            current = current.next();
        }
        days
    }

    pub fn to_zoned_term(&self) -> TermTz {
        TermTz::new(
            self.start().date().to_zoned_date(self.time_zone().clone()),
            self.end().date().to_zoned_date(self.time_zone().clone()),
        )
        .unwrap()
    }
}

impl IntervalTzLike for MonthTz {
    fn start(&self) -> ZonedDateTime {
        self.0.clone()
    }
    fn end(&self) -> ZonedDateTime {
        self.0.saturating_add(1.month())
    }
}

impl fmt::Display for MonthTz {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.start().strftime("%Y-%m[%:Q]").to_string())
    }
}

#[cfg(test)]
mod tests {

    use crate::interval::{month::month, month_tz::*};

    #[test]
    fn test_month_ny() {
        let m = month(2024, 3).in_tz("America/New_York");
        assert_eq!(m.year(), 2024);
        assert_eq!(m.month(), 3);
        assert_eq!(format!("{}", m), "2024-03[America/New_York]");
        let m2 = m.next();
        assert_eq!(m2.year(), 2024);
        assert_eq!(m2.month(), 4);
        assert_eq!(format!("{}", m2), "2024-04[America/New_York]");

        assert_eq!(m.day_count(), 31);
        assert_eq!(m.hour_count(), 743);
    }

    #[test]
    fn test_day_count() {
        assert_eq!(month_tz(2023, 2, "America/New_York").day_count(), 28);
        assert_eq!(month_tz(2024, 2, "America/New_York").day_count(), 29);
        assert_eq!(month_tz(2024, 11, "America/New_York").day_count(), 30);
        assert_eq!(month_tz(2026, 11, "America/New_York").hour_count(), 721);
    }
}
