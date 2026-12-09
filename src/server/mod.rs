mod chat_adapter;
pub mod http_server;
mod observability;
mod protocol;
mod responses_adapter;
mod ui;

pub use http_server::{
    GatewayState, TestServer, bind_listener, build_router, run_server, serve_listener,
    start_test_server,
};
pub use observability::{
    BudgetPercentages, BudgetUsage, ObservabilityHub, ObservabilitySnapshot, RequestMetricRecord,
    RequestObservation, UpstreamDriftAlert,
};
pub use ui::display_host;
