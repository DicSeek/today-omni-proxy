# Gateway API error codes

The gateway returns API errors in the following shape:

```json
{
  "error": {
    "type": "server_error",
    "code": "upstream_protocol_error",
    "message": "[TGW-UP-502] ..."
  }
}
```

`type` and `code` are stable machine-readable identifiers. The HTTP status and
`Retry-After` header remain authoritative for client retry behavior. The
`[TGW-...]` prefix in `message` is intended for logs, terminal output, and issue
searches. Error messages are redacted before they are returned.

## Codes

| Code | HTTP status | Meaning and next step |
| --- | ---: | --- |
| `invalid_request` | 400 | The request body, content, tool declaration, or tool result is invalid. The message includes the rejected condition; correct the request and retry. |
| `tool_catalog_rejected` | 400 | `[TGW-TOOLS-400]` The upstream rejected the synchronized tool catalog. Reduce the number of tools enabled in the client and retry. DSH tool catalogs are limited to 256 advertised entries, with core workspace tools retained first. |
| `invalid_json` | 400 | The body could not be decoded as JSON. Check the request syntax and encoding. |
| `payload_too_large` | 413 | `[TGW-REQ-413]` The API body exceeds the local 32 MiB limit. Reduce context or images before retrying. The management UI has a separate 1 MiB limit. |
| `unsupported_media_type` | 415 | `[TGW-REQ-415]` Set the request Content-Type to `application/json`. |
| `invalid_gateway_configuration` | 400 | The request cannot be used with the configured Today tools. Check the local tool configuration in `/ui`. |
| `local_tpm_limit_exceeded` | 400 | One request exceeds the configured local TPM budget. Run `/compact` in Codex, lower the conversation context, or adjust `TODAY_GW_UPSTREAM_TPM` (legacy `TODAY_UPSTREAM_TPM`) and restart the gateway. |
| `local_tpm_limit_exceeded` | 429 | The local rolling one-minute TPM budget is temporarily full. Wait for the `Retry-After` interval; the message gives the approximate wait when available. Adjust the configured budget only if that is appropriate for the upstream account. |
| `rate_limit_exceeded` | 429 | The upstream returned a rate-limit response, or an upstream cooldown is active. Follow `Retry-After` when present. The gateway does not switch accounts and resend after an upstream rate limit. |
| `previous_response_not_found` | 400 | `previous_response_id` is unknown to this gateway process. Send a valid ID or resend the full conversation history. |
| `session_busy` | 409 | The request repeats an in-flight turn, references an active response, or attempts a new turn while tools are pending. Identical ordinary requests must not execute twice. Distinct full-history requests using the same session key may be assigned an independent session; requests waiting for tool results are not forked. |
| `device_slots_busy` | 503 | All connector device slots are occupied. Follow `Retry-After` when present, wait for a session to finish, or inspect active sessions in `/ui`. |
| `account_quarantined` | 403, 451, or 503 | The upstream refused the account request, or no eligible local account is available because accounts are cooling down, quarantined, or unavailable. Inspect account state in `/ui`. A 403/451 response is not retried on another account. |
| `account_authentication_failed` | 401 | The Today account credential expired and refresh did not recover it. Reauthenticate or import credentials for an account you own in `/ui`. |
| `today_unavailable` | 503 | A Today account or session is temporarily unavailable. Check account and session state in `/ui`, then retry after it recovers. |
| `upstream_protocol_error` | 502 | The upstream connection failed or returned a response the gateway could not use. Check the latest request and failure stage in `/ui`; if it persists, export a redacted diagnostic report. |
| `gateway_storage_error` | 503 | The gateway could not access its local data store. Check data-directory permissions and free disk space, then restart the gateway. |
| `invalid_api_key` | 401 | The client did not provide the configured local gateway API key. Check the client's gateway credentials. |
| `forbidden_host` | 403 | The request Host is outside the gateway's allowed local addresses. Connect using the address configured for the gateway. |
| `not_found` | 404 | The requested `/v1` route is not available. Check the path. |

## Prefixes

| Prefix | Area |
| --- | --- |
| `TGW-REQ-*` | Request parsing and validation |
| `TGW-BUDGET-*` | Local rate and token budgets |
| `TGW-UP-*` | Upstream transport, protocol, and rate responses |
| `TGW-TOOLS-*` | Upstream tool catalog synchronization |
| `TGW-ACC-*` | Today account authentication or availability |
| `TGW-DEV-*` | Connector device slots |
| `TGW-SESSION-*` | Session state and routing |
| `TGW-AUTH-*` / `TGW-SEC-*` | Local gateway authentication and host checks |
| `TGW-GW-*` / `TGW-API-*` | Gateway storage, availability, and routes |

The account labels shown in `/ui` are not currently included in API error
messages. Error responses contain guidance without account credentials or
conversation content.
