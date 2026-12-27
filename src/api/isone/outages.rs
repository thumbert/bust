use actix_web::{HttpResponse, Responder, get, web};
use duckdb::AccessMode;
use serde::Deserialize;
use std::time::Duration;

use jiff::ZonedDateTime;

use crate::db::isone::outages::*;
use crate::utils::lib_duckdb::open_with_retry;

#[get("/isone/transmission/outages/short_term")]
pub async fn get_data_api(
    _user: crate::api::auth::AuthenticatedUser,
    query: web::Query<ApiQuery>,
    data: web::Data<IsoneOutagesArchive>,
) -> impl Responder {
    let conn = open_with_retry(
        &data.duckdb_path,
        8,
        Duration::from_millis(25),
        AccessMode::ReadOnly,
    );
    if conn.is_err() {
        return HttpResponse::InternalServerError().body(format!(
            "Error opening DuckDB database at {}: {}",
            data.duckdb_path,
            conn.err().unwrap(),
        ));
    }
    let conn = conn.unwrap();

    let query_filter = query.to_query_filter();
    match get_data(&conn, &query_filter, query._limit) {
        Ok(records) => {
            if records.len() > 100_000 {
                HttpResponse::BadRequest()
                    .body(format!("Query returned {} records, only a max of 100,000 are allowed.  Please narrow your query.", records.len()))
            } else {
                HttpResponse::Ok().json(records)
            }
        }
        Err(e) => HttpResponse::InternalServerError().body(format!("Error querying data: {}", e)),
    }
}

#[derive(Debug, Deserialize)]
struct ApiQuery {
    pub station: Option<String>,
    pub station_like: Option<String>,
    pub station_in: Option<String>,
    pub equipment_type: Option<EquipmentType>,
    pub equipment_type_in: Option<String>,
    pub equipment_description: Option<String>,
    pub equipment_description_like: Option<String>,
    pub equipment_description_in: Option<String>,
    pub planned_start: Option<ZonedDateTime>,
    pub planned_start_gte: Option<ZonedDateTime>,
    pub planned_start_lt: Option<ZonedDateTime>,
    pub planned_end: Option<ZonedDateTime>,
    pub planned_end_gte: Option<ZonedDateTime>,
    pub planned_end_lt: Option<ZonedDateTime>,
    pub _limit: Option<usize>,
}

impl ApiQuery {
    pub fn to_query_filter(&self) -> QueryFilter {
        QueryFilter {
            station: self.station.clone(),
            station_like: self.station_like.clone(),
            station_in: self
                .station_in
                .as_ref()
                .map(|s| s.split(',').map(|v| v.trim().parse().unwrap()).collect()),
            equipment_type: self.equipment_type,
            equipment_type_in: self.equipment_type_in.as_ref().map(|s| {
                s.split(',')
                    .map(|v| v.trim().parse::<EquipmentType>().unwrap())
                    .collect()
            }),
            equipment_description: self.equipment_description.clone(),
            equipment_description_like: self.equipment_description_like.clone(),
            equipment_description_in: self
                .equipment_description_in
                .as_ref()
                .map(|s| s.split(',').map(|v| v.trim().parse().unwrap()).collect()),
            planned_start: self.planned_start.clone(),
            planned_start_gte: self.planned_start_gte.clone(),
            planned_start_lt: self.planned_start_lt.clone(),
            planned_end: self.planned_end.clone(),
            planned_end_gte: self.planned_end_gte.clone(),
            planned_end_lt: self.planned_end_lt.clone(),
        }
    }
}

#[cfg(test)]
mod api_tests {
    use super::*;
    use crate::db::prod_db::ProdDb;
    use actix_web::{App, test, web};

    #[actix_web::test]
    async fn test_get_data_api() {
        let data = web::Data::new(ProdDb::isone_outages());
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(crate::api::auth::test_config()))
                .app_data(data.clone())
                .service(get_data_api),
        )
        .await;
        let params = QueryFilterBuilder::new().build().to_query_url();
        let uri = format!("/isone/transmission/outages/short_term?{}&_limit=5", params);
        let req = test::TestRequest::get()
            .insert_header((
                "Authorization",
                format!("Bearer {}", crate::api::auth::test_token()),
            ))
            .uri(&uri)
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert!(resp.status().is_success());
        let rs: Vec<Record> = test::read_body_json(resp).await;
        assert_eq!(rs.len(), 5);
    }
}
