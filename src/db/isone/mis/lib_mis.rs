use std::{
    collections::HashSet,
    error::Error,
    fmt::Display,
    fs,
    hash::{Hash, Hasher},
    io::Read,
    path::Path,
};

use duckdb::Connection;
use flate2::read::GzDecoder;
use jiff::{
    civil::{Date, Time},
    Timestamp, ToSpan, ZonedDateTime,
};

use crate::interval::month::{month, Month};

pub trait MisArchive: Send + Sync {
    fn report_name(&self) -> String;

    /// Which months to archive.  Default implementation.
    fn get_months(&self) -> Vec<Month> {
        let today = ZonedDateTime::now().date();
        let current = month(today.year(), today.month());
        vec![
            current,
            current.add(-1).unwrap(),
            current.add(-4).unwrap(),
            current.add(-5).unwrap(),
            current.add(-12).unwrap(),
        ]
    }

    fn first_month(&self) -> Month;

    fn last_month(&self) -> Month {
        month(2199, 12)
    }

    fn setup(&self) -> Result<(), Box<dyn Error>>;

    /// Pass in a vector of csv files to upload into DuckDB.
    /// To prevent unnecessary work, files will be read and uploaded only if they don't already exist in the DB.  
    ///
    fn update_duckdb(&self, files: Vec<String>) -> Result<(), Box<dyn Error>>;

    /// Get all the reports already in the DB for this tab
    fn get_reports_duckdb(
        &self,
        tab: usize,
        duckdb_path: &str,
    ) -> Result<HashSet<MisReportInfo>, Box<dyn Error>> {
        let conn = Connection::open(duckdb_path)?;
        let query = format!(
            r#"
        SELECT DISTINCT account_id, report_date, version
        FROM tab{};
        "#,
            tab
        );
        let mut stmt = conn.prepare(&query).unwrap();
        let res_iter = stmt.query_map([], |row| {
            let n = 719528 + row.get::<usize, i32>(1).unwrap();
            let microseconds: i64 = row.get(2).unwrap();
            Ok(MisReportInfo {
                report_name: self.report_name(),
                account_id: row.get::<usize, usize>(0).unwrap(),
                report_date: Date::ZERO.checked_add(n.days()).unwrap(),
                version: Timestamp::from_microsecond(microseconds).unwrap(),
            })
        })?;
        let res: HashSet<MisReportInfo> = res_iter.map(|e| e.unwrap()).collect();

        Ok(res)
    }
}

#[derive(Debug, Eq, PartialEq, Clone)]
pub struct MisReportInfo {
    pub report_name: String,
    pub account_id: usize,
    /// Date the report applies to.  If the report is a monthly report, it's usually
    /// the first of the month.
    pub report_date: Date,
    /// The timestamp the report was published by the ISO as the  
    /// number of seconds since Unix Epoch.  
    pub version: Timestamp,
}

impl Hash for MisReportInfo {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.report_name.hash(state);
        self.account_id.hash(state);
        self.report_date.hash(state);
        self.version.as_second().hash(state);
    }
}

impl MisReportInfo {
    /// Return the file name as produced by the ISO.
    pub fn filename_iso(&self) -> String {
        format!(
            "{}_{:0>9}_{}_{}.CSV",
            self.report_name,
            self.account_id,
            self.report_date.strftime("%Y%m%d00"),
            self.version.strftime("%Y%m%d%H%M%S")
        )
    }
}

impl Display for MisReportInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{report_name: {}, account_id: {}, report_date: {}, version: {}}}",
            self.report_name, self.account_id, self.report_date, self.version
        )
    }
}

impl From<String> for MisReportInfo {
    /// Extract the report name, account id, report date, and version from the filename.
    ///
    /// # Arguments
    /// * filename - a fully qualified path, or a relative path.  It can be a gzipped CSV file
    ///   or a simple CSV file.  The filename is assumed to be in the format:
    ///   <report_name>_<account_id>_<report_date>_<version>.CSV
    ///   
    /// Also support filenames with a `.CSV.gz` extension.  
    /// 
    /// Files can also contain a subaccount identifier after the version part. 
    /// 
    fn from(filename: String) -> Self {
        let path = Path::new(&filename);
        let path = if path
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("gz"))
        {
            Path::new(path.file_stem().unwrap())
        } else {
            path
        };
        let filename_iso = path.file_stem().unwrap().to_str().unwrap();
        let mut parts: Vec<&str> = filename_iso.split("_").collect();
        if parts.len() >= 5
            && parts.get(parts.len() - 2).is_some_and(|part| {
                part.len() == 14 && part.bytes().all(|byte| byte.is_ascii_digit())
            })
        {
            parts.pop();
        }
        parts.reverse();

        // timestamp is from parts[0]
        let date = Date::strptime("%Y%m%d", parts[0].get(0..8).unwrap()).unwrap();
        let time = Time::strptime("%H%M%S", parts[0].get(8..).unwrap()).unwrap();
        let zdt = date
            .at(time.hour(), time.minute(), time.second(), 0)
            .in_tz("UTC")
            .unwrap();
        let timestamp = zdt.timestamp();

        let report_date = parts[1].to_string()[..8].parse::<Date>().unwrap();
        let account_id = parts[2].parse::<usize>().unwrap();
        let rn: Vec<&str> = parts[3..].iter().copied().rev().collect();
        let report_name = rn.join("_").to_ascii_uppercase();

        MisReportInfo {
            report_name,
            account_id,
            report_date,
            version: timestamp,
        }
    }
}

pub trait MisReport {}

fn is_header_row(line: &str) -> bool {
    line.starts_with(r#""H""#) || line.starts_with("'H'") || line.starts_with("H")
}

fn is_data_row(line: &str) -> bool {
    line.starts_with(r#""D""#) || line.starts_with("'D'") || line.starts_with("D")
}

/// Get the header info and the data rows corresponding to the nth tab.
///
/// # Arguments
/// * `n` - the tab number
/// * `lines` - all the report content
///
pub fn extract_tab(n: isize, lines: &Vec<String>) -> Result<MisTab, Box<dyn Error>> {
    let mut n_headers: isize = -1;
    let mut tab_counter = 0;
    let mut header: Vec<String> = Vec::new();
    let mut header_info: Vec<String> = Vec::new();
    let mut tab_lines: Vec<String> = Vec::new();

    for line in lines {
        if is_header_row(line) {
            n_headers += 1;
            tab_counter = n_headers / 2;
        }
        if tab_counter != n {
            continue;
        }
        if is_data_row(line) {
            tab_lines.push(line.clone());
        }

        if is_header_row(line) {
            if n_headers % 2 == 0 {
                let mut rdr = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader(line.as_bytes());
                for record in rdr.records() {
                    let mut vs: Vec<String> = record
                        .unwrap()
                        .iter()
                        .map(|e| e.to_string())
                        .filter(|e| !e.is_empty())
                        //.skip(1)
                        .collect();
                    header.append(&mut vs);
                }
            } else {
                let mut rdr = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .from_reader(line.as_bytes());
                for record in rdr.records() {
                    let mut vs: Vec<String> = record
                        .unwrap()
                        .iter()
                        .map(|e| e.to_string())
                        .filter(|e| !e.is_empty())
                        //.skip(1)
                        .collect();
                    header_info.append(&mut vs);
                }
            }
        }
    }

    Ok(MisTab {
        header,
        header_info,
        lines: tab_lines,
    })
}

/// Parse a tuple of (date, hour_ending) into an hour beginning.
///
/// # Arguments
/// * `date` - the report date
/// * `hour` - ISONE represents the hour ending as '01', '02', '02X', '03', ... '24'.  But not
///   always.  Sometimes the output is '1', '2', '02X', etc.  '02X' is the repeated hour
///   in the fall.
///
/// Returned zoned is an **hour beginning** in America/New_York
pub fn parse_hour_ending(date: &Date, hour: &str) -> ZonedDateTime {
    let h: i8 = if hour.len() == 1 {
        hour[0..1].parse().unwrap()
    } else {
        hour[0..2].parse().unwrap()
    };
    let mut res = date.at(h - 1, 0, 0, 0).in_tz("America/New_York").unwrap();

    if hour == "02X" {
        res = res.saturating_add(1.hour());
    } else if res.hour() != h - 1 {
        // On spring-forward days, h-1=2 (for HE "03") falls in the DST gap and
        // compatible disambiguation shifts it forward to 3 AM EDT.
        // Subtract 1 real hour to recover the hour beginning just before the gap.
        res = res.saturating_sub(1.hour());
    }

    res
}

/// Parse a tuple of (date, hhmmss) into a zoned datetime in America/New_York.
///
/// # Arguments
/// * `date` - the report date
/// * `hhmmss` - a string representing the time in HH:MM:SS format
///
/// During a fall daylight savings transition, the `hhmmss` string will have an extra X appended to it,
/// for example 01:35:00X.  
///
/// Returned zoned is in America/New_York timezone.
pub fn parse_zoned(date: &Date, hhmmss: &str) -> ZonedDateTime {
    let is_repeated = hhmmss.ends_with('X');
    let time = hhmmss.trim_end_matches('X');
    let mut iter = time.split(':');
    let h = iter.next().unwrap().parse::<i8>().unwrap();
    let m = iter.next().unwrap().parse::<i8>().unwrap();
    let s = iter.next().unwrap().parse::<i8>().unwrap();

    let mut res = date.at(h, m, s, 0).in_tz("America/New_York").unwrap();
    if is_repeated {
        res = res.saturating_add(1.hour());
    }
    res
}

/// Read the report and return the lines as strings
/// Support gzipped files as well as plain text files.  If the file is empty, return an error.
pub fn read_report(filename: &str) -> Result<Vec<String>, Box<dyn Error>> {
    let mut contents = String::new();
    if Path::new(filename)
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("gz"))
    {
        GzDecoder::new(fs::File::open(filename)?).read_to_string(&mut contents)?;
    } else {
        contents = fs::read_to_string(filename)?;
    }

    let mut lines = Vec::new();
    for line in contents.lines() {
        lines.push(line.to_string());
    }
    if lines.is_empty() {
        return Err(From::from("empty file, no content"));
    }
    Ok(lines)
}

#[derive(Debug, Clone)]
pub struct MisTab {
    /// Column names
    pub header: Vec<String>,
    /// Additional info for the column that the ISO provides, e.g. Number, String, MWh, $/MWh, %, Hour End, etc.
    pub header_info: Vec<String>,
    /// each element is an unprocessed (not split) data line
    pub lines: Vec<String>,
}

/// Parse a CSV field into `Option<f64>`, treating an empty string as `None`.
pub fn parse_opt_f64(s: &str) -> Result<Option<f64>, Box<dyn Error>> {
    if s.is_empty() {
        Ok(None)
    } else {
        Ok(Some(s.parse::<f64>()?))
    }
}

// fn get_nth_settlement<K,F>(vs: Vec<K>, n: u8, func: F) -> Result<Vec<K>, Box<dyn Error>>
//     where F: Fn(K) -> K
// {

//     Ok(vs)
// }

#[cfg(test)]
mod tests {
    use std::{error::Error, io::Write};

    use flate2::{write::GzEncoder, Compression};
    use itertools::Itertools;
    use jiff::{civil::Date, Timestamp, ZonedDateTime};

    use crate::db::isone::mis::lib_mis::*;

    #[derive(Debug)]
    struct Row {
        hour_beginning: ZonedDateTime,
        version: Timestamp,
        ptid: usize,
        value: f64,
    }

    #[test]
    fn read_tab() -> Result<(), Box<dyn Error>> {
        let path = "../elec-server/test/_assets/sd_daasdt_000000002_2024111500_20241203135151.csv";
        let info = MisReportInfo::from(path.to_string());
        assert_eq!(info.account_id, 2);
        let lines = read_report(path).unwrap();
        assert_eq!(lines.len(), 198);

        // let tab0 = report.extract_tab(0, lines);
        // println!("{:?}", tab0.as_ref().unwrap().header);
        // assert_eq!(tab0.as_ref().unwrap().lines.len(), 57);

        Ok(())
    }

    #[test]
    fn read_gzipped_report() -> Result<(), Box<dyn Error>> {
        let path =
            std::env::temp_dir().join(format!("bust_read_report_{}.csv.gz", std::process::id()));
        let mut encoder = GzEncoder::new(fs::File::create(&path)?, Compression::default());
        encoder.write_all(b"first line\nsecond line\n")?;
        encoder.finish()?;

        let lines = read_report(path.to_str().unwrap())?;
        fs::remove_file(path)?;

        assert_eq!(lines, vec!["first line", "second line"]);
        Ok(())
    }

    #[ignore]
    #[test]
    fn nth_settlement_test() -> Result<(), Box<dyn Error>> {
        let rows = [
            Row {
                hour_beginning: "2024-01-01 00:00:00-05:00[America/New_York]".parse()?,
                version: "2024-01-03 00:00:00Z".parse()?,
                ptid: 4000,
                value: 10.0,
            },
            Row {
                hour_beginning: "2024-01-01 00:00:00-05:00[America/New_York]".parse()?,
                version: "2024-03-01 00:00:00Z".parse()?,
                ptid: 4000,
                value: 11.0,
            },
            Row {
                hour_beginning: "2024-01-01 00:00:00-05:00[America/New_York]".parse()?,
                version: "2025-01-01 00:00:00Z".parse()?,
                ptid: 4000,
                value: 12.0,
            },
            Row {
                hour_beginning: "2024-01-01 00:00:00-05:00[America/New_York]".parse()?,
                version: "2024-01-03 00:00:00Z".parse()?,
                ptid: 4001,
                value: 100.0,
            },
            Row {
                hour_beginning: "2024-01-01 00:00:00-05:00[America/New_York]".parse()?,
                version: "2024-03-01 00:00:00Z".parse()?,
                ptid: 4001,
                value: 101.0,
            },
            //
            Row {
                hour_beginning: "2024-01-01 01:00:00-05:00[America/New_York]".parse()?,
                version: "2024-01-04 00:00:00Z".parse()?,
                ptid: 4000,
                value: 17.0,
            },
            Row {
                hour_beginning: "2024-01-01 01:00:00-05:00[America/New_York]".parse()?,
                version: "2024-01-04 00:00:00Z".parse()?,
                ptid: 4001,
                value: 107.0,
            },
        ];
        let n = 2;

        let mut res: Vec<Row> = Vec::new();
        let groups = rows
            .iter()
            .into_group_map_by(|e| (e.ptid, e.hour_beginning.clone()));
        for (_, mut vs) in groups {
            vs.sort_by(|a, b| a.hour_beginning.cmp(&b.hour_beginning));
            let v = vs[std::cmp::min(n, vs.len() - 1)];
            res.push(Row {
                hour_beginning: v.hour_beginning.clone(),
                version: v.version,
                ptid: v.ptid,
                value: v.value,
            });
        }
        res.sort_unstable_by_key(|e| (e.hour_beginning.clone(), e.ptid));
        for e in res {
            println!("{:?}", e);
        }

        Ok(())
    }

    #[test]
    fn parse_hour_ending_fall() -> Result<(), Box<dyn Error>> {
        let xs = [
            ("2015-11-01", "01"),
            ("2015-11-01", "02"),
            ("2015-11-01", "02X"),
            ("2015-11-01", "03"),
            ("2015-11-01", "04"),
        ];
        let he: Vec<ZonedDateTime> = xs
            .iter()
            .map(|e| -> ZonedDateTime {
                let date: Date = e.0.parse().unwrap();
                parse_hour_ending(&date, e.1)
            })
            .collect();

        assert_eq!(
            he[0],
            "2015-11-01T00:00:00-04:00[America/New_York]".parse()?
        );
        assert_eq!(
            he[1],
            "2015-11-01T01:00:00-04:00[America/New_York]".parse()?
        );
        assert_eq!(
            he[2],
            "2015-11-01T01:00:00-05:00[America/New_York]".parse()?
        );
        assert_eq!(
            he[3],
            "2015-11-01T02:00:00-05:00[America/New_York]".parse()?
        );
        assert_eq!(
            he[4],
            "2015-11-01T03:00:00-05:00[America/New_York]".parse()?
        );
        Ok(())
    }

    #[test]
    fn parse_hour_ending_spring() -> Result<(), Box<dyn Error>> {
        let xs = [
            ("2026-03-08", "01"),
            ("2026-03-08", "03"),
            ("2026-03-08", "04"),
            ("2026-03-08", "05"),
        ];
        let he: Vec<ZonedDateTime> = xs
            .iter()
            .map(|e| -> ZonedDateTime {
                let date: Date = e.0.parse().unwrap();
                parse_hour_ending(&date, e.1)
            })
            .collect();

        assert_eq!(
            he[0],
            "2026-03-08T00:00:00-05:00[America/New_York]".parse()?
        );
        assert_eq!(
            he[1],
            "2026-03-08T01:00:00-05:00[America/New_York]".parse()?
        );
        assert_eq!(
            he[2],
            "2026-03-08T03:00:00-04:00[America/New_York]".parse()?
        );
        assert_eq!(
            he[3],
            "2026-03-08T04:00:00-04:00[America/New_York]".parse()?
        );
        Ok(())
    }

    #[test]
    fn parse_zoned_handles_standard_and_repeated_times() -> Result<(), Box<dyn Error>> {
        let date: Date = "2024-01-15".parse()?;
        assert_eq!(
            parse_zoned(&date, "01:35:00"),
            "2024-01-15T01:35:00-05:00[America/New_York]".parse()?
        );

        let fall_back: Date = "2015-11-01".parse()?;
        assert_eq!(
            parse_zoned(&fall_back, "01:35:00X"),
            "2015-11-01T01:35:00-05:00[America/New_York]".parse()?
        );
        Ok(())
    }

    #[test]
    fn from_filename() -> Result<(), Box<dyn Error>> {
        let filename = "SD_RTLOAD_000000003_2017060100_20190205151707.CSV";
        let report = MisReportInfo::from(filename.to_string());
        assert_eq!(report.report_name, "SD_RTLOAD".to_string());
        assert_eq!(report.account_id, 3);
        assert_eq!(report.report_date, "2017-06-01".parse::<Date>()?);
        assert_eq!(report.version, "2019-02-05T15:17:07Z".parse::<Timestamp>()?);
        Ok(())
    }

    #[test]
    fn from_filename_subaccount() -> Result<(), Box<dyn Error>> {
        let filename = "SD_RTLOAD_000000003_2017060100_20190205151707_000001246.CSV";
        let report = MisReportInfo::from(filename.to_string());
        assert_eq!(report.report_name, "SD_RTLOAD".to_string());
        assert_eq!(report.account_id, 3);
        assert_eq!(report.report_date, "2017-06-01".parse::<Date>()?);
        assert_eq!(report.version, "2019-02-05T15:17:07Z".parse::<Timestamp>()?);
        Ok(())
    }

    #[test]
    fn from_gzipped_filename() -> Result<(), Box<dyn Error>> {
        let filename = "SD_RTLOAD_000000003_2017060100_20190205151707.CSV.gz";
        let report = MisReportInfo::from(filename.to_string());
        assert_eq!(report.report_name, "SD_RTLOAD".to_string());
        assert_eq!(report.account_id, 3);
        assert_eq!(report.report_date, "2017-06-01".parse::<Date>()?);
        assert_eq!(report.version, "2019-02-05T15:17:07Z".parse::<Timestamp>()?);
        Ok(())
    }

    #[test]
    fn to_filename() -> Result<(), Box<dyn Error>> {
        let filename = "SD_RTLOAD_000000003_2017060100_20190205151707.CSV";
        let report = MisReportInfo::from(filename.to_string());
        assert_eq!(filename, report.filename_iso());
        Ok(())
    }
}
