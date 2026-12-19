use jiff::{
    ToSpan,
    civil::{self as jc, Date, date},
    tz::TimeZone,
};
use pest::{Parser, iterators::Pair};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt::Formatter;

use std::{error::Error, fmt, str::FromStr};

use crate::interval::{
    interval_base::{DateExt, IntervalLike},
    month_tz::MonthTz,
    term::Term,
    term_tz::TermTz,
};

use super::term::{ParseError, Rule, TermParser};

#[inline]
pub const fn month(year: i16, month: i8) -> Month {
    Month::constant(year, month)
}

/// A civil Month structure (not timezone aware)
#[derive(Clone, Copy, PartialEq, PartialOrd, Eq)]
pub struct Month {
    start_date: jc::Date,
}

impl Month {
    /// Creates a new `Month` value in a `const` context.
    ///
    /// # Panics
    ///
    /// This routine panics when the given year-month-01 does not correspond
    /// to a valid date.  Namely, all of the following must be true:
    ///
    /// * The year must be in the range `-9999..=9999`.
    /// * The month must be in the range `1..=12`.
    ///
    #[inline]
    pub const fn constant(year: i16, month: i8) -> Month {
        let start = Date::constant(year, month, 1);
        Month { start_date: start }
    }

    pub fn containing(datetime: jc::DateTime) -> Month {
        Month {
            start_date: jc::date(datetime.year(), datetime.month(), 1),
        }
    }

    pub fn year(&self) -> i16 {
        self.start_date.year()
    }

    pub fn month(&self) -> i8 {
        self.start_date.month()
    }

    pub fn start(&self) -> jc::DateTime {
        self.start_date.at(0, 0, 0, 0)
    }

    pub fn end(&self) -> jc::DateTime {
        self.start_date.saturating_add(1.month()).at(0, 0, 0, 0)
    }

    pub fn start_date(&self) -> jc::Date {
        self.start_date
    }

    pub fn end_date(&self) -> jc::Date {
        self.start_date.last_of_month()
    }

    pub fn days(&self) -> Vec<jc::Date> {
        let end = self.end_date();
        self.start_date()
            .series(1.day())
            .take_while(|e| e <= &end)
            .collect()
    }

    pub fn term(&self) -> Term {
        Term::new(self.start_date, self.end_date()).unwrap()
    }

    pub fn next(&self) -> Month {
        Month {
            start_date: self.start_date.saturating_add(1.month()),
        }
    }

    pub fn previous(&self) -> Month {
        Month {
            start_date: self.start_date.saturating_sub(1.month()),
        }
    }

    /// Inclusive of the end month.
    pub fn up_to(&self, end: Month) -> Result<Vec<Month>, Box<dyn Error>> {
        let mut res: Vec<Month> = Vec::new();
        if self > &end {
            return Err("input month is before self".into());
        }
        let mut current = *self;
        while current != end {
            res.push(current);
            current = current.next();
        }
        res.push(current);
        Ok(res)
    }

    /// Jump forward (or backwards) a number of months.
    pub fn add(&self, n: i32) -> Result<Month, Box<dyn Error>> {
        Ok(Month {
            start_date: self.start_date.checked_add(n.months())?,
        })
    }

    #[inline]
    pub fn strftime<'f, F: 'f + ?Sized + AsRef<[u8]>>(
        &self,
        format: &'f F,
    ) -> jiff::fmt::strtime::Display<'f> {
        self.start_date.strftime(format)
    }

    /// Convert an integer in `YYYYMM` format (e.g. `202603`) into a `Month`.
    pub fn from_yyyymm(n: i32) -> Result<Month, Box<dyn Error>> {
        let year = (n / 100) as i16;
        let month = (n % 100) as i8;
        Ok(Month {
            start_date: jc::Date::new(year, month, 1)?,
        })
    }

    pub fn in_tz(&self, name: &str) -> MonthTz {
        MonthTz::containing(self.start().in_tz(name).unwrap())
    }

    pub fn to_zoned_month(&self, tz: TimeZone) -> MonthTz {
        MonthTz::containing(self.start().to_zoned_datetime(tz).unwrap())
    }

    pub fn to_zoned_term(&self, tz: TimeZone) -> TermTz {
        TermTz::new(
            self.start().date().to_zoned_date(tz.clone()),
            self.end().date().to_zoned_date(tz.clone()),
        )
        .unwrap()
    }
}

impl From<Month> for Term {
    fn from(m: Month) -> Self {
        let start = m.start_date;
        let end = m.end_date();
        Term::new(start, end).unwrap()
    }
}

impl fmt::Display for Month {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.start_date.strftime("%Y-%m").to_string())
    }
}

impl fmt::Debug for Month {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.start_date.strftime("%Y-%m"))
    }
}

impl FromStr for Month {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match parse_month(s) {
            Ok(month) => Ok(month),
            Err(_) => Err(ParseError(format!("Failed parsing {} as a month", s))),
        }
    }
}

/// Convert an integer in `YYYYMM` format (e.g. `202603`) into a `Month`.
/// Example:
/// ```
/// let m = Month::from(202603);
/// assert_eq!(m, month(2026, 3));
/// ```
impl From<i32> for Month {
    fn from(n: i32) -> Self {
        Month::from_yyyymm(n).unwrap()
    }
}

impl IntervalLike for Month {
    fn start(&self) -> jc::DateTime {
        self.start_date.at(0, 0, 0, 0)
    }

    fn end(&self) -> jc::DateTime {
        self.start_date.saturating_add(1.month()).at(0, 0, 0, 0)
    }
}

impl Serialize for Month {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let s = self.start_date.strftime("%Y-%m").to_string();
        serializer.serialize_str(&s)
    }
}

// Custom deserializer using FromStr so that Actix path path can parse different formats, e.g.
// "2025-03", "Mar25", etc.
impl<'de> Deserialize<'de> for Month {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Month::from_str(&s).map_err(serde::de::Error::custom)
    }
}

/// Parse various formats for a month:
/// "Apr23", "J23", "April2023", "4/2023", "4/23", "2023-04", "202304"
fn parse_month(input: &str) -> Result<Month, ParseError> {
    let token = TermParser::parse(Rule::month, input)
        .unwrap()
        .next()
        .unwrap();
    process_month(token)
}

pub fn process_month(token: Pair<'_, Rule>) -> Result<Month, ParseError> {
    let record = token.into_inner().next().unwrap();
    match record.as_rule() {
        Rule::month_iso => process_month_iso(record), // "2023-04"
        Rule::month_txt => process_month_txt(record), // "Apr23", "APR23", "April2023"
        Rule::month_abb => process_month_abb(record), // "J23"
        Rule::month_us => process_month_us(record),   // "4/2023", "4/23"
        Rule::month_yyyymm => process_month_yyyymm(record), // "202603"
        _ => unreachable!(),
    }
}

/// Parse "202603" like strings.
pub fn process_month_yyyymm(token: Pair<'_, Rule>) -> Result<Month, ParseError> {
    let s = token.as_str();
    let year = s[..4].parse::<i16>().unwrap();
    let m = s[4..].parse::<i8>().unwrap();
    match jc::Date::new(year, m, 1) {
        Ok(dt) => Ok(Month { start_date: dt }),
        Err(e) => Err(ParseError(format!("{}", e))),
    }
}

/// Parse "2023-03" like strings.    
pub fn process_month_iso(token: Pair<'_, Rule>) -> Result<Month, ParseError> {
    let v: Vec<_> = token.as_str().split('-').collect();
    // println!("v={:?}", v);
    let year = v[0].parse::<i16>().unwrap();
    let m = v[1].parse::<i8>().unwrap();
    let dt = jc::Date::new(year, m, 1);
    match dt {
        Ok(dt) => Ok(Month { start_date: dt }),
        Err(e) => Err(ParseError(format!("{}", e))),
    }
}

/// Parse "Apr23" or "August2024" like strings.
/// - month > month_txt
///   - mon > feb: "Feb"
///   - yy: "23"
pub fn process_month_txt(token: Pair<'_, Rule>) -> Result<Month, ParseError> {
    let mut record = token.into_inner();
    let m = match record
        .next()
        .unwrap()
        .into_inner()
        .next()
        .unwrap()
        .as_rule()
    {
        Rule::jan => 1,
        Rule::feb => 2,
        Rule::mar => 3,
        Rule::apr => 4,
        Rule::may => 5,
        Rule::jun => 6,
        Rule::jul => 7,
        Rule::aug => 8,
        Rule::sep => 9,
        Rule::oct => 10,
        Rule::nov => 11,
        Rule::dec => 12,
        _ => unreachable!(),
    };
    let year = match record.next() {
        Some(y) => match y.as_rule() {
            Rule::year => y.as_str().parse::<i16>().unwrap(),
            Rule::yy => y.as_str().parse::<i16>().unwrap() + 2000, // no more 1900!
            _ => unreachable!(),
        },
        None => unreachable!(),
    };
    Ok(Month {
        start_date: date(year, m, 1),
    })
}

/// Parse "Z23" like strings.
/// - month > month_abb
///   - abb: "Z"
///   - yy: "23"
pub fn process_month_abb(token: Pair<'_, Rule>) -> Result<Month, ParseError> {
    if token.as_rule() != Rule::month_abb {
        panic!("Expecting Rule::abb, got {:?}", token.as_rule());
    }
    let m = match token.as_str().chars().next().unwrap() {
        'F' => 1,
        'G' => 2,
        'H' => 3,
        'J' => 4,
        'K' => 5,
        'M' => 6,
        'N' => 7,
        'Q' => 8,
        'U' => 9,
        'V' => 10,
        'X' => 11,
        'Z' => 12,
        _ => unreachable!(),
    };
    let mut record = token.into_inner();

    let year = match record.next() {
        Some(y) => match y.as_rule() {
            Rule::year => y.as_str().parse::<i16>().unwrap(),
            Rule::yy => y.as_str().parse::<i16>().unwrap() + 2000, // no more 1900!
            _ => unreachable!(),
        },
        None => unreachable!(),
    };
    Ok(Month {
        start_date: date(year, m, 1),
    })
}

/// Parse "4/28", "04/2028", etc.  This parser will fail on incorrect months, e.g. "15/2028".
pub fn process_month_us(token: Pair<'_, Rule>) -> Result<Month, ParseError> {
    let v: Vec<_> = token.as_str().split('/').collect();
    // println!("v={:?}", v);
    let m = v[0].parse::<i8>().unwrap();
    let mut record = token.into_inner();

    let year = match record.next() {
        Some(y) => match y.as_rule() {
            Rule::year => y.as_str().parse::<i16>().unwrap(),
            Rule::yy => y.as_str().parse::<i16>().unwrap() + 2000, // no more 1900!
            _ => unreachable!(),
        },
        None => unreachable!(),
    };
    Ok(Month {
        start_date: date(year, m, 1),
    })
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use jiff::civil::{DateTime, date};

    use super::{Month, month};

    #[test]
    fn test_basic() -> Result<(), Box<dyn Error>> {
        let m = Month::containing("2024-03-15".parse::<DateTime>()?);
        assert_eq!(m.start_date(), date(2024, 3, 1));
        assert_eq!(m.end_date(), date(2024, 3, 31));
        assert_eq!(month(2024, 3).days().len(), 31);
        Ok(())
    }

    #[test]
    fn test_parsing() -> Result<(), Box<dyn Error>> {
        assert_eq!("2024-03".parse::<Month>()?, month(2024, 3));
        assert_eq!("Mar24".parse::<Month>()?, month(2024, 3));
        assert_eq!("March24".parse::<Month>()?, month(2024, 3));
        assert_eq!("H24".parse::<Month>()?, month(2024, 3));
        assert_eq!("3/24".parse::<Month>()?, month(2024, 3));
        assert_eq!("3/2024".parse::<Month>()?, month(2024, 3));
        assert_eq!("03/2024".parse::<Month>()?, month(2024, 3));
        assert_eq!("202603".parse::<Month>()?, month(2026, 3));
        Ok(())
    }

    #[test]
    fn test_formatting() -> Result<(), Box<dyn Error>> {
        assert_eq!(month(2024, 3).strftime("%B %Y").to_string(), "March 2024");
        assert_eq!(month(2024, 3).strftime("%b%y").to_string(), "Mar24");
        Ok(())
    }

    #[test]
    fn test_up_to() -> Result<(), Box<dyn Error>> {
        let start = month(2024, 9);
        let end = month(2025, 2);

        let months = start.up_to(end)?;
        assert_eq!(months.len(), 6);
        assert_eq!(months.first(), Some(&month(2024, 9)));
        assert_eq!(months.last(), Some(&month(2025, 2)));

        let months = start.up_to(start)?;
        assert_eq!(months.len(), 1);
        assert_eq!(months.first(), Some(&month(2024, 9)));

        Ok(())
    }

    #[test]
    fn test_add() -> Result<(), Box<dyn Error>> {
        let start = month(2024, 9);
        assert_eq!(start.add(12)?, month(2025, 9));
        assert_eq!(start.add(-12)?, month(2023, 9));
        assert_eq!(start.add(0)?, month(2024, 9));

        Ok(())
    }

    #[test]
    fn test_ordering() -> Result<(), Box<dyn Error>> {
        let start = month(2024, 9);
        assert!(start > month(2023, 9));
        assert!(start >= month(2023, 9));
        assert!(start < month(2025, 9));
        assert!(start <= month(2025, 9));
        assert!(start == month(2024, 9));
        Ok(())
    }

    #[test]
    fn test_from_yyyymm() -> Result<(), Box<dyn Error>> {
        assert_eq!(Month::from_yyyymm(202603)?, month(2026, 3));
        assert_eq!(Month::from_yyyymm(200001)?, month(2000, 1));
        assert_eq!(Month::from_yyyymm(199912)?, month(1999, 12));
        // From<i32> trait
        assert_eq!(Month::from(202603i32), month(2026, 3));
        assert_eq!(Into::<Month>::into(199912i32), month(1999, 12));
        Ok(())
    }
}
