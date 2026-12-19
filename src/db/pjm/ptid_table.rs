// Auto-generated Rust stub for DuckDB table: ptid_table
// Created on 2026-12-06 with Dart package reduct

use std::collections::HashMap;

use duckdb::Connection;
use serde::{Deserialize, Serialize};
use url::form_urlencoded;

use convert_case::{Case, Casing};
use jiff::{ToSpan, civil::Date};
use std::str::FromStr;

/// The DB is updated by hand with elec_server/sql/pjm/ptid_table.sql
#[derive(Clone)]
pub struct PjmPtidTableArchive {
    pub base_dir: String,
    pub duckdb_path: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    pub ptid: i64,
    pub name: String,
    pub node_type: NodeType,
    pub node_subtype: Option<NodeSubtype>,
    pub zone: Option<String>,
    pub voltage_level: Option<String>,
    pub effective_date: Date,
    pub termination_date: Option<Date>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum NodeType {
    Aggregate,
    Bus,
}

impl std::str::FromStr for NodeType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_case(Case::UpperSnake).as_str() {
            "AGGREGATE" => Ok(NodeType::Aggregate),
            "BUS" => Ok(NodeType::Bus),
            _ => Err(format!("Invalid value for NodeType: {}", s)),
        }
    }
}

impl std::fmt::Display for NodeType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            NodeType::Aggregate => write!(f, "aggregate"),
            NodeType::Bus => write!(f, "bus"),
        }
    }
}

impl serde::Serialize for NodeType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let s = match self {
            NodeType::Aggregate => "aggregate",
            NodeType::Bus => "bus",
        };
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for NodeType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        NodeType::from_str(&s).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum NodeSubtype {
    Aggregate,
    Ehv,
    Ext,
    Gen,
    Hub,
    Interface,
    Load,
    ResidualMeteredEdc,
    Zone,
}

impl std::str::FromStr for NodeSubtype {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_case(Case::UpperSnake).as_str() {
            "AGGREGATE" => Ok(NodeSubtype::Aggregate),
            "EHV" => Ok(NodeSubtype::Ehv),
            "EXT" => Ok(NodeSubtype::Ext),
            "GEN" => Ok(NodeSubtype::Gen),
            "HUB" => Ok(NodeSubtype::Hub),
            "INTERFACE" => Ok(NodeSubtype::Interface),
            "LOAD" => Ok(NodeSubtype::Load),
            "RESIDUAL_METERED_EDC" => Ok(NodeSubtype::ResidualMeteredEdc),
            "ZONE" => Ok(NodeSubtype::Zone),
            _ => Err(format!("Invalid value for NodeSubtype: {}", s)),
        }
    }
}

impl std::fmt::Display for NodeSubtype {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            NodeSubtype::Aggregate => write!(f, "aggregate"),
            NodeSubtype::Ehv => write!(f, "ehv"),
            NodeSubtype::Ext => write!(f, "ext"),
            NodeSubtype::Gen => write!(f, "gen"),
            NodeSubtype::Hub => write!(f, "hub"),
            NodeSubtype::Interface => write!(f, "interface"),
            NodeSubtype::Load => write!(f, "load"),
            NodeSubtype::ResidualMeteredEdc => write!(f, "residual_metered_edc"),
            NodeSubtype::Zone => write!(f, "zone"),
        }
    }
}

impl serde::Serialize for NodeSubtype {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let s = match self {
            NodeSubtype::Aggregate => "aggregate",
            NodeSubtype::Ehv => "ehv",
            NodeSubtype::Ext => "ext",
            NodeSubtype::Gen => "gen",
            NodeSubtype::Hub => "hub",
            NodeSubtype::Interface => "interface",
            NodeSubtype::Load => "load",
            NodeSubtype::ResidualMeteredEdc => "residual_metered_edc",
            NodeSubtype::Zone => "zone",
        };
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for NodeSubtype {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        NodeSubtype::from_str(&s).map_err(serde::de::Error::custom)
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
    ptid,
    name,
    node_type,
    node_subtype,
    zone,
    voltage_level,
    effective_date,
    termination_date
FROM ptid_table WHERE 1=1"#,
    );
    if let Some(node_subtype) = &query_filter.node_subtype {
        query.push_str(&format!(
            "
    AND node_subtype = '{}'",
            node_subtype
        ));
    }
    if let Some(node_subtype_in) = &query_filter.node_subtype_in {
        query.push_str(&format!(
            "
    AND node_subtype IN ('{}')",
            node_subtype_in
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("','")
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
        let ptid: i64 = row.get::<usize, i64>(0)?;
        let name: String = row.get::<usize, String>(1)?;
        let _n2 = match row.get_ref_unwrap(2).to_owned() {
            duckdb::types::Value::Enum(v) => v,
            v => panic!("Unexpected value type {v:?} for enum node_type"),
        };
        let node_type = NodeType::from_str(&_n2).unwrap();
        let _n3 = match row.get_ref_unwrap(3).to_owned() {
            duckdb::types::Value::Enum(v) => Some(v),
            duckdb::types::Value::Null => None,
            v => panic!("Unexpected value type {v:?} for enum node_subtype"),
        };
        let node_subtype = _n3.map(|s| NodeSubtype::from_str(&s).unwrap());
        let zone: Option<String> = row.get::<usize, Option<String>>(4)?;
        let voltage_level: Option<String> = row.get::<usize, Option<String>>(5)?;
        let _n6 = 719528 + row.get::<usize, i32>(6)?;
        let effective_date = Date::ZERO + _n6.days();
        let termination_date = row
            .get::<usize, Option<i32>>(7)?
            .map(|n| Date::ZERO + (719528 + n).days());
        Ok(Record {
            ptid,
            name,
            node_type,
            node_subtype,
            zone,
            voltage_level,
            effective_date,
            termination_date,
        })
    })?;
    let results: Vec<Record> = rows.collect::<Result<_, _>>()?;
    Ok(results)
}

#[derive(Debug, Default, Deserialize)]
pub struct QueryFilter {
    pub node_subtype: Option<NodeSubtype>,
    pub node_subtype_in: Option<Vec<NodeSubtype>>,
}

impl QueryFilter {
    pub fn to_query_url(&self) -> String {
        let mut params = HashMap::new();
        if let Some(value) = &self.node_subtype {
            params.insert("node_subtype", value.to_string());
        }
        if let Some(value) = &self.node_subtype_in {
            let joined = value
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            params.insert("node_subtype_in", joined);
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

    pub fn node_subtype(mut self, value: NodeSubtype) -> Self {
        self.inner.node_subtype = Some(value);
        self
    }

    pub fn node_subtype_in(mut self, values_in: Vec<NodeSubtype>) -> Self {
        self.inner.node_subtype_in = Some(values_in);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::prod_db::ProdDb;
    use duckdb::{AccessMode, Config, Connection};
    use std::error::Error;

    #[test]
    fn test_get_data() -> Result<(), Box<dyn Error>> {
        let config = Config::default().access_mode(AccessMode::ReadOnly)?;
        let conn =
            Connection::open_with_flags(ProdDb::pjm_ptid_table().duckdb_path, config).unwrap();
        let filter = QueryFilterBuilder::new().build();
        let xs: Vec<Record> = get_data(&conn, &filter, Some(5)).unwrap();
        conn.close().unwrap();
        assert_eq!(xs.len(), 5);
        Ok(())
    }
}
