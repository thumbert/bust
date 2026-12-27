// Auto-generated Rust stub for DuckDB table: ncpc_credits
// Created on 2026-12-25 with Dart package reduct

use std::collections::HashMap;

use duckdb::Connection;
use serde::{Deserialize, Serialize};
use url::form_urlencoded;

use convert_case::{Case, Casing};
use rust_decimal::Decimal;
use std::str::FromStr;

use log::{error, info};
use std::error::Error;
use std::path::Path;
use std::process::Command;

use crate::interval::month::Month;

#[derive(Clone)]
pub struct IsoneMonthlyAssetNcpcArchive {
    pub base_dir: String,
    pub duckdb_path: String,
}

impl IsoneMonthlyAssetNcpcArchive {
    /// Return the json filename for the month.  Does not check if the file exists.
    pub fn filename(&self, month: &Month) -> String {
        self.base_dir.to_owned()
            + "/Raw/"
            + &month.strftime("%Y").to_string()
            + "/monthly_asset_ncpc_"
            + &month.strftime("%Y-%m").to_string()
            + ".json"
    }

    /// Upload one month to DuckDB.
    ///  
    pub fn update_duckdb(&self, month: &Month) -> Result<(), Box<dyn Error>> {
        info!("inserting monthly asset NCPC file for month {} ...", month);

        let sql = format!(
            r#"
CREATE TABLE IF NOT EXISTS ncpc_credits (
    month INTEGER NOT NULL,
    zone_ptid INTEGER NOT NULL,
    asset_id INTEGER NOT NULL,
    asset_name VARCHAR NOT NULL,
    asset_type ENUM(
        'GENERATOR',
        'DEMAND RESPONSE RESOURCE',
        'ASSET RELATED DEMAND'
    ) NOT NULL,
    market ENUM(
        'DA',
        'RT'
    ) NOT NULL,
    ncpc_credit DECIMAL(9, 2) NOT NULL,
);

CREATE TEMPORARY TABLE tmp
AS (
    WITH raw AS (
        SELECT
            strftime(BeginDate, '%Y%m')::INTEGER AS month,
            "@LocId"::INTEGER AS zone_ptid,
            AssetId::INTEGER AS asset_id,
            AssetName::VARCHAR AS asset_name,
            AssetType::ENUM(
                'GENERATOR',
                'DEMAND RESPONSE RESOURCE',
                'ASSET RELATED DEMAND'
            ) AS asset_type,
            DaNcpcCredit::DECIMAL(9, 2) AS da_ncpc_credit,
            RtNcpcCredit::DECIMAL(9, 2) AS rt_ncpc_credit
        FROM (
            SELECT unnest(
                NCPCMonthlyAssets.NCPCMonthlyAsset,
                recursive := true
            )
            FROM read_json(
                '{}/Raw/{}/monthly_asset_ncpc_{}.json.gz'
            )
        )
    )
    SELECT
        raw.month,
        raw.zone_ptid,
        raw.asset_id,
        raw.asset_name,
        raw.asset_type,
        credits.market,
        credits.ncpc_credit
    FROM raw
    CROSS JOIN LATERAL (
        VALUES
            ('DA'::ENUM('DA', 'RT'), raw.da_ncpc_credit),
            ('RT'::ENUM('DA', 'RT'), raw.rt_ncpc_credit)
    ) AS credits(market, ncpc_credit)
);

INSERT INTO ncpc_credits
SELECT *
FROM tmp
WHERE NOT EXISTS (
    SELECT 1
    FROM ncpc_credits
    WHERE ncpc_credits.month = tmp.month
      AND ncpc_credits.asset_id = tmp.asset_id
      AND ncpc_credits.market = tmp.market
);
"#,
            self.base_dir,
            month.start_date().strftime("%Y"),
            month.start_date().strftime("%Y-%m"),
        );

        let output = Command::new("duckdb")
            .arg("-c")
            .arg(&sql)
            .arg(&self.duckdb_path)
            .output()
            .expect("Failed to invoke duckdb command");

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if output.status.success() {
            info!("{}", stdout);
            info!("done");
        } else {
            error!("Failed to update duckdb for month {}: {}", month, stderr);
        }

        Ok(())
    }

    pub fn download_file(&self, month: Month) -> Result<(), Box<dyn Error>> {
        let yyyymm = month.strftime("%Y%m");
        super::lib_isoexpress::download_file(
            format!(
                "https://webservices.iso-ne.com/api/v1.1/monthlyassetncpc/month/{}",
                yyyymm
            ),
            true,
            Some("application/json".to_string()),
            Path::new(&self.filename(&month)),
            true,
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub month: i32,
    pub zone_ptid: i32,
    pub asset_id: i32,
    pub asset_name: String,
    pub asset_type: AssetType,
    pub market: Market,
    #[serde(with = "rust_decimal::serde::float")]
    pub ncpc_credit: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AssetType {
    AssetRelatedDemand,
    DemandResponseResource,
    Generator,
}

impl std::str::FromStr for AssetType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_case(Case::UpperSnake).as_str() {
            "ASSET_RELATED_DEMAND" => Ok(AssetType::AssetRelatedDemand),
            "DEMAND_RESPONSE_RESOURCE" => Ok(AssetType::DemandResponseResource),
            "GENERATOR" => Ok(AssetType::Generator),
            _ => Err(format!("Invalid value for AssetType: {}", s)),
        }
    }
}

impl std::fmt::Display for AssetType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            AssetType::AssetRelatedDemand => write!(f, "ASSET RELATED DEMAND"),
            AssetType::DemandResponseResource => write!(f, "DEMAND RESPONSE RESOURCE"),
            AssetType::Generator => write!(f, "GENERATOR"),
        }
    }
}

impl serde::Serialize for AssetType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let s = match self {
            AssetType::AssetRelatedDemand => "ASSET RELATED DEMAND",
            AssetType::DemandResponseResource => "DEMAND RESPONSE RESOURCE",
            AssetType::Generator => "GENERATOR",
        };
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for AssetType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        AssetType::from_str(&s).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Market {
    Da,
    Rt,
}

impl std::str::FromStr for Market {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_case(Case::UpperSnake).as_str() {
            "DA" => Ok(Market::Da),
            "RT" => Ok(Market::Rt),
            _ => Err(format!("Invalid value for Market: {}", s)),
        }
    }
}

impl std::fmt::Display for Market {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Market::Da => write!(f, "DA"),
            Market::Rt => write!(f, "RT"),
        }
    }
}

impl serde::Serialize for Market {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let s = match self {
            Market::Da => "DA",
            Market::Rt => "RT",
        };
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for Market {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Market::from_str(&s).map_err(serde::de::Error::custom)
    }
}

pub fn get_data(
    conn: &Connection,
    query_filter: &QueryFilter,
    limit: Option<usize>,
) -> Result<Vec<Record>, Box<dyn std::error::Error>> {
    let mut query = String::from(
        r#"
SELECT
    month,
    zone_ptid,
    asset_id,
    asset_name,
    asset_type,
    market,
    ncpc_credit
FROM ncpc_credits WHERE 1=1"#,
    );
    if let Some(month) = &query_filter.month {
        query.push_str(&format!(
            "
    AND month = {}",
            month
        ));
    }
    if let Some(month_in) = &query_filter.month_in {
        query.push_str(&format!(
            "
    AND month IN ({})",
            month_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if let Some(month_gte) = &query_filter.month_gte {
        query.push_str(&format!(
            "
    AND month >= {}",
            month_gte
        ));
    }
    if let Some(month_lte) = &query_filter.month_lte {
        query.push_str(&format!(
            "
    AND month <= {}",
            month_lte
        ));
    }
    if let Some(asset_id) = &query_filter.asset_id {
        query.push_str(&format!(
            "
    AND asset_id = {}",
            asset_id
        ));
    }
    if let Some(asset_id_in) = &query_filter.asset_id_in {
        query.push_str(&format!(
            "
    AND asset_id IN ({})",
            asset_id_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if let Some(asset_id_gte) = &query_filter.asset_id_gte {
        query.push_str(&format!(
            "
    AND asset_id >= {}",
            asset_id_gte
        ));
    }
    if let Some(asset_id_lte) = &query_filter.asset_id_lte {
        query.push_str(&format!(
            "
    AND asset_id <= {}",
            asset_id_lte
        ));
    }
    match limit {
        Some(l) => {
            query.push_str(&format!(
                "
LIMIT {};",
                l
            ));
        }
        None => {
            query.push(';');
        }
    }

    let mut stmt = conn.prepare(&query)?;
    let rows = stmt.query_map([], |row| {
        let month: i32 = row.get::<usize, i32>(0)?;
        let zone_ptid: i32 = row.get::<usize, i32>(1)?;
        let asset_id: i32 = row.get::<usize, i32>(2)?;
        let asset_name: String = row.get::<usize, String>(3)?;
        let _n4 = match row.get_ref_unwrap(4).to_owned() {
            duckdb::types::Value::Enum(v) => v,
            v => panic!("Unexpected value type {v:?} for enum asset_type"),
        };
        let asset_type = AssetType::from_str(&_n4).unwrap();
        let _n5 = match row.get_ref_unwrap(5).to_owned() {
            duckdb::types::Value::Enum(v) => v,
            v => panic!("Unexpected value type {v:?} for enum market"),
        };
        let market = Market::from_str(&_n5).unwrap();
        let ncpc_credit: Decimal = row.get::<usize, Decimal>(6)?;
        Ok(Record {
            month,
            zone_ptid,
            asset_id,
            asset_name,
            asset_type,
            market,
            ncpc_credit,
        })
    })?;
    let results: Vec<Record> = rows.collect::<Result<_, _>>()?;
    Ok(results)
}

#[derive(Debug, Default, Deserialize)]
pub struct QueryFilter {
    pub month: Option<i32>,
    pub month_in: Option<Vec<i32>>,
    pub month_gte: Option<i32>,
    pub month_lte: Option<i32>,
    pub asset_id: Option<i32>,
    pub asset_id_in: Option<Vec<i32>>,
    pub asset_id_gte: Option<i32>,
    pub asset_id_lte: Option<i32>,
}

impl QueryFilter {
    pub fn to_query_url(&self) -> String {
        let mut params = HashMap::new();
        if let Some(value) = &self.month {
            params.insert("month", value.to_string());
        }
        if let Some(value) = &self.month_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("month_in", joined);
        }
        if let Some(value) = &self.month_gte {
            params.insert("month_gte", value.to_string());
        }
        if let Some(value) = &self.month_lte {
            params.insert("month_lte", value.to_string());
        }
        if let Some(value) = &self.asset_id {
            params.insert("asset_id", value.to_string());
        }
        if let Some(value) = &self.asset_id_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("asset_id_in", joined);
        }
        if let Some(value) = &self.asset_id_gte {
            params.insert("asset_id_gte", value.to_string());
        }
        if let Some(value) = &self.asset_id_lte {
            params.insert("asset_id_lte", value.to_string());
        }
        form_urlencoded::Serializer::new(String::new())
            .extend_pairs(&params)
            .finish()
    }
}

#[derive(Default)]
pub struct QueryFilterBuilder {
    inner: QueryFilter,
}

impl QueryFilterBuilder {
    pub fn new() -> Self {
        Self {
            inner: QueryFilter::default(),
        }
    }

    pub fn build(self) -> QueryFilter {
        self.inner
    }

    pub fn month(mut self, value: i32) -> Self {
        self.inner.month = Some(value);
        self
    }

    pub fn month_in(mut self, values_in: Vec<i32>) -> Self {
        self.inner.month_in = Some(values_in);
        self
    }

    pub fn month_gte(mut self, value: i32) -> Self {
        self.inner.month_gte = Some(value);
        self
    }

    pub fn month_lte(mut self, value: i32) -> Self {
        self.inner.month_lte = Some(value);
        self
    }

    pub fn asset_id(mut self, value: i32) -> Self {
        self.inner.asset_id = Some(value);
        self
    }

    pub fn asset_id_in(mut self, values_in: Vec<i32>) -> Self {
        self.inner.asset_id_in = Some(values_in);
        self
    }

    pub fn asset_id_gte(mut self, value: i32) -> Self {
        self.inner.asset_id_gte = Some(value);
        self
    }

    pub fn asset_id_lte(mut self, value: i32) -> Self {
        self.inner.asset_id_lte = Some(value);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        db::prod_db::ProdDb,
        interval::{month::month, term::Term},
    };
    use duckdb::{AccessMode, Config, Connection};
    use std::error::Error;

    #[test]
    fn test_get_data() -> Result<(), Box<dyn Error>> {
        let config = Config::default().access_mode(AccessMode::ReadOnly)?;
        let conn =
            Connection::open_with_flags(ProdDb::isone_monthly_asset_ncpc().duckdb_path, config)
                .unwrap();
        let filter = QueryFilterBuilder::new().build();
        let xs: Vec<Record> = get_data(&conn, &filter, Some(5)).unwrap();
        conn.close().unwrap();
        assert_eq!(xs.len(), 5);
        Ok(())
    }

    #[ignore]
    #[test]
    fn update_db() -> Result<(), Box<dyn Error>> {
        let _ = env_logger::builder()
            .filter_level(log::LevelFilter::Info)
            .is_test(true)
            .try_init();
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let archive = ProdDb::isone_monthly_asset_ncpc();

        let months = month(2023, 1).up_to(month(2026, 8)).unwrap();
        for month in months {
            archive.update_duckdb(&month)?;
        }
        Ok(())
    }

    #[ignore]
    #[test]
    fn download_files() -> Result<(), Box<dyn Error>> {
        dotenvy::from_path(Path::new(".env/test.env")).unwrap();
        let archive = ProdDb::isone_monthly_asset_ncpc();
        let term: Term = "Aug26".parse().unwrap();
        for day in term.months() {
            archive.download_file(day).unwrap();
        }
        Ok(())
    }
}
