use reqwest::StatusCode;
use serde_json::Value;

use crate::{
    bridge::tool_mapper::ToolMapper,
    config::GatewayConfig,
    today::{
        account_pool::AccountPool,
        device_pool::DeviceLease,
        http_client::{TodayHttpClient, TodayHttpError},
        ws_client::TodayWsClient,
    },
};

fn record_auth_or_request_error(accounts: &AccountPool, account_id: &str, error: &TodayHttpError) {
    if error.status == Some(StatusCode::UNAUTHORIZED) {
        let _ = accounts.mark_auth_expired(account_id, error);
    } else {
        let _ = accounts.record_request_error(account_id, error);
    }
}

pub(super) async fn connect_ws_with_retry(
    config: &GatewayConfig,
    http: &TodayHttpClient,
    accounts: &AccountPool,
    account_id: &str,
    jwt: &mut String,
    device_id: &str,
) -> Result<TodayWsClient, TodayHttpError> {
    match TodayWsClient::connect(config, http, jwt, device_id).await {
        Ok(ws) => Ok(ws),
        Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
            *jwt = accounts.refresh_on_unauthorized(account_id, jwt).await?;
            TodayWsClient::connect(config, http, jwt, device_id)
                .await
                .inspect_err(|err2| record_auth_or_request_error(accounts, account_id, err2))
        }
        Err(error) => {
            let _ = accounts.record_request_error(account_id, &error);
            Err(error)
        }
    }
}

pub(super) async fn sync_tools_with_retry(
    accounts: &AccountPool,
    account_id: &str,
    jwt: &mut String,
    lease: &mut DeviceLease,
    mapper: &ToolMapper,
) -> Result<(), TodayHttpError> {
    match lease.sync_tools(jwt, mapper).await {
        Ok(()) => Ok(()),
        Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
            *jwt = accounts.refresh_on_unauthorized(account_id, jwt).await?;
            lease
                .sync_tools(jwt, mapper)
                .await
                .inspect_err(|err2| record_auth_or_request_error(accounts, account_id, err2))
        }
        Err(error) => {
            let _ = accounts.record_request_error(account_id, &error);
            Err(error)
        }
    }
}

pub(super) async fn list_messages_with_retry(
    http: &TodayHttpClient,
    accounts: &AccountPool,
    account_id: &str,
    jwt: &mut String,
    device_id: &str,
    conversation_id: &str,
) -> Result<Vec<Value>, TodayHttpError> {
    match http
        .list_conversation_messages(jwt, device_id, conversation_id)
        .await
    {
        Ok(history) => Ok(history),
        Err(error) if error.status == Some(StatusCode::UNAUTHORIZED) => {
            *jwt = accounts.refresh_on_unauthorized(account_id, jwt).await?;
            http.list_conversation_messages(jwt, device_id, conversation_id)
                .await
                .inspect_err(|err2| record_auth_or_request_error(accounts, account_id, err2))
        }
        Err(error) => {
            let _ = accounts.record_request_error(account_id, &error);
            Err(error)
        }
    }
}
