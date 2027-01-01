use std::{path::Path, sync::Arc};

use actix_cors::Cors;
use actix_web::middleware::{self, Logger};
use actix_web::web::Data;
use actix_web::{App, HttpResponse, HttpServer, Responder, get};
use bust::api::epa::hourly_emissions::EpaEmissionsDbProvider;
use bust::api::{admin, caiso, epa, hq, ieso, isone, nodal, nrc, nyiso, pjm};
use bust::db::prod_db::ProdDb;
use clap::Parser;
use env_logger::Env;

extern crate duckdb;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// Environment name, e.g., test, prod
    #[arg(short, long, default_value = "prod")]
    env: String,
}

#[get("/")]
async fn hello(_user: bust::api::auth::AuthenticatedUser) -> impl Responder {
    HttpResponse::Ok().body("Hello visitor!")
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    match args.env.as_str() {
        "prod" => env_logger::init_from_env(Env::default().default_filter_or("info")),
        "test" => env_logger::init_from_env(Env::default().default_filter_or("debug")),
        _ => panic!("Invalid environment"),
    }

    dotenvy::from_path(Path::new(format!(".env/{}.env", args.env).as_str())).unwrap();
    let port = match args.env.as_str() {
        "prod" => 8111,
        "test" => 8112,
        _ => panic!("Invalid environment"),
    };

    let jwt_config = bust::api::auth::JwtConfig::from_env().expect("JWT_SECRET must be configured");

    HttpServer::new(move || {
        let cors = Cors::permissive();
        App::new()
            .app_data(Data::new(jwt_config.clone()))
            .wrap(cors)
            .wrap(Logger::default())
            .wrap(middleware::Compress::default())
            .app_data(Data::new(ProdDb::hq_hydro_data()))
            .app_data(Data::new(ProdDb::hq_fuel_mix()))
            .app_data(Data::new(ProdDb::hq_total_demand()))
            .app_data(Data::new(ProdDb::buckets()))
            .app_data(Data::new(ProdDb::caiso_dalmp()))
            .app_data(Data::new(ProdDb::caiso_public_bids()))
            .app_data(Data::new(ProdDb::ieso_dalmp_nodes()))
            .app_data(Data::new(ProdDb::ieso_fuel_mix()))
            .app_data(Data::new((
                ProdDb::caiso_dalmp(),
                ProdDb::caiso_rtlmp(),
                ProdDb::buckets(),
            )))
            .app_data(Data::new((
                ProdDb::isone_dalmp(),
                ProdDb::isone_rtlmp(),
                ProdDb::buckets(),
            )))
            .app_data(Data::new((
                ProdDb::isone_dalmp(),
                ProdDb::buckets(),
                ProdDb::isone_ftr_cleared_prices(),
            )))
            .app_data(Data::new(ProdDb::isone_da_binding_constraints()))
            .app_data(Data::new(ProdDb::isone_mra_bids_offers()))
            .app_data(Data::new(ProdDb::isone_masked_ara_bids_offers()))
            .app_data(Data::new(ProdDb::isone_masked_daas_offers()))
            .app_data(Data::new(ProdDb::isone_masked_demand_bids()))
            .app_data(Data::new(ProdDb::isone_masked_da_energy_offers()))
            .app_data(Data::new(ProdDb::isone_monthly_asset_ncpc()))
            .app_data(Data::new(ProdDb::isone_outages()))
            .app_data(Data::new(ProdDb::isone_participants_archive()))
            .app_data(Data::new(ProdDb::isone_ptid_table_archive()))
            .app_data(Data::new(ProdDb::isone_ttc()))
            .app_data(Data::new(ProdDb::nrc_generator_status()))
            .app_data(Data::new(ProdDb::sd_daasdt()))
            .app_data(Data::new(ProdDb::sd_dacleared()))
            .app_data(Data::new(ProdDb::sd_rtload()))
            .app_data(Data::new(ProdDb::sr_rsvcharge2()))
            .app_data(Data::new(ProdDb::sr_rsvstl2()))
            .app_data(Data::new(ProdDb::nodal_contracts()))
            .app_data(Data::new(ProdDb::nyiso_binding_constraints_da()))
            .app_data(Data::new(ProdDb::nyiso_capacity_prices_monthly()))
            .app_data(Data::new(ProdDb::nyiso_capacity_seasons()))
            .app_data(Data::new((
                ProdDb::nyiso_dalmp(),
                ProdDb::nyiso_rtlmp(),
                ProdDb::buckets(),
            )))
            .app_data(Data::new(ProdDb::nyiso_energy_offers()))
            .app_data(Data::new(ProdDb::nyiso_ptid_table()))
            .app_data(Data::new(ProdDb::nyiso_scheduled_outages()))
            .app_data(Data::new(ProdDb::nyiso_transmission_outages_da()))
            .app_data(Data::new(ProdDb::nyiso_zonal_uplift()))
            .app_data(Data::new(ProdDb::pjm_ptid_table()))
            .app_data(Data::new(ProdDb::ui_eod_settlements_asof_date()))
            .app_data(Data::from(
                Arc::new(ProdDb {}) as Arc<dyn EpaEmissionsDbProvider>
            ))
            .app_data(Data::new(ProdDb::weather_canada_daily()))
            .service(hello)
            .service(bust::api::auth::login_page)
            .service(bust::api::auth::login)
            .service(bust::api::auth::logout)
            // Admin
            .service(admin::jobs::api_get_job_names)
            .service(admin::jobs::api_get_log)
            .service(admin::jobs::api_run_job)
            // CAISO
            .service(caiso::lmp::api_hourly_prices)
            .service(caiso::lmp::api_daily_prices)
            .service(caiso::lmp::api_monthly_prices)
            .service(caiso::lmp::api_term_prices)
            .service(caiso::node_table::api_get_all)
            .service(caiso::public_bids_da::get_data_api)
            // Calendar
            .service(bust::api::calendar::buckets::api_count_hours)
            .service(bust::api::calendar::buckets::api_get_all)
            // EPA
            .service(epa::hourly_emissions::all_facilities)
            .service(epa::hourly_emissions::all_columns)
            .service(epa::hourly_emissions::api_data)
            // HQ
            .service(hq::hq_fuel_mix::get_data_api)
            .service(hq::hq_total_demand::get_data_api)
            .service(hq::hq_water_level::api_daily_level)
            // IESO
            .service(ieso::node_table::api_get_all)
            .service(ieso::dalmp::api_hourly_prices)
            .service(ieso::dalmp::api_daily_prices)
            .service(ieso::fuel_mix::get_data_api)
            // ISONE
            .service(isone::actual_interchange::api_actual_flows)
            .service(isone::binding_constraints_da::get_data_api)
            .service(isone::capacity::monthly_capacity_results::participant_ids)
            .service(isone::capacity::monthly_capacity_results::results_interface)
            .service(isone::capacity::monthly_capacity_results::results_zone)
            .service(isone::capacity::monthly_capacity_bidsoffers::bids_offers)
            .service(isone::ftr::api_monthly_settle_prices)
            .service(isone::lmp::api_daily_prices)
            .service(isone::lmp::api_hourly_prices)
            .service(isone::lmp::api_monthly_prices)
            .service(isone::lmp::api_term_prices)
            .service(isone::masked::masked_daas_offers::api_offers)
            .service(isone::masked::masked_demand_bids::api_bids)
            .service(isone::masked::masked_demand_bids::api_bids_daily_agg)
            .service(isone::masked::masked_demand_bids::api_bids_daily_zonal)
            .service(isone::masked::masked_energy_offers::api_offers)
            .service(isone::masked::masked_energy_offers::api_stack)
            .service(isone::mis::sd_daasdt::api_daily_charges)
            .service(isone::mis::sd_daasdt::api_daily_credits)
            .service(isone::mis::sd_dacleared::get_data_api)
            .service(isone::mis::sd_daasdt::api_tab_data)
            .service(isone::mis::sr_rsvcharge2::api_daily_charges)
            .service(isone::mis::sr_rsvcharge2::api_tab_data)
            .service(isone::mis::sr_rsvstl2::api_daily_credits)
            .service(isone::mis::sr_rsvstl2::api_tab_data)
            .service(isone::monthly_asset_ncpc::get_data_api)
            .service(isone::outages::get_data_api)
            .service(isone::participant_list::get_data_api)
            .service(isone::ptid_table::get_data_api)
            .service(isone::ttc::get_data_api)
            // Nodal
            .service(nodal::contracts::get_data_api)
            // NRC
            .service(nrc::generator_status::api_get_names)
            .service(nrc::generator_status::api_status)
            // NYISO
            .service(nyiso::binding_constraints::get_data_api)
            .service(nyiso::capacity_prices_monthly::get_data_api)
            .service(nyiso::capacity_seasons::get_data_api)
            .service(nyiso::energy_offers::api_offers)
            .service(nyiso::energy_offers::api_stack)
            .service(nyiso::lmp::api_daily_prices)
            .service(nyiso::lmp::api_hourly_prices)
            .service(nyiso::lmp::api_monthly_prices)
            .service(nyiso::ptid_table::get_data_api)
            .service(nyiso::scheduled_outages::api_scheduled_outages)
            .service(nyiso::transmission_outages::api_transmission_outages_da)
            .service(nyiso::zonal_uplift::get_data_api)
            // PJM
            .service(pjm::ptid_table::get_data_api)
            // UI
            .service(bust::api::ui::eod_settlements::views_asof_date::get_data_api)
            .service(bust::api::ui::eod_settlements::views_asof_date::get_users_views)
            .service(bust::api::ui::eod_settlements::views_asof_date::post_data_api)
            // Weather
            .service(bust::api::weather::canada_daily::get_data_api)
    })
    .bind(("127.0.0.1", port))?
    // .bind(("0.0.0.0", args.port))? // use this if you want to allow all connections
    .run()
    .await
}
