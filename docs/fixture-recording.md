# Local sanitized frame recording

Recording environment variables are cached on first use. Restart the process after changing either variable.

Transport shape recording is a development aid for reproducing protocol structure. It is disabled by default. Enable it only in a local development session by setting both variables before starting the gateway:

```powershell
$env:TODAY_GW_RECORD_FIXTURES = '1'
$env:TODAY_GW_RECORD_FIXTURES_DIR = 'C:\temp\today-gw-frame-shapes'
today-gw serve
```

The gateway records already-parsed JSON values to `transport-shapes.jsonl` in the selected directory. It never stores raw bytes. JSON string values are omitted except allowlisted protocol `type` discriminators and HTTP method names. Only a fixed set of protocol field names is retained; unknown object keys become a count, so custom tool parameter names cannot leak. Credentials are marked as redacted; content fields and tool inputs/results are omitted wholesale. Object and array shapes are capped to keep each record below 16 KiB, each file below 2 MiB, and each file to 4096 records. Recording failures do not affect gateway requests.

For regression changes, review the generated shape manually and copy a deliberately synthetic or source-verified minimal case into `tests/fixtures/recording-shapes/`. Mark its provenance in the JSONL envelope. The checked-in `synthetic-ws-message.jsonl` is synthetic: no real upstream capture is available. Never add raw transport dumps, prompts, model responses, tool parameters, tool output, or credentials to fixtures.
