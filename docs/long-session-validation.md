# Long-session validation checklist

Run this checklist with a locally owned Today account before a `v1.1.0` release. These checks
exercise the live account and network path; mock-based tests do not replace them.

## Session run

- [ ] Run Codex CLI through the local gateway for at least two hours.
- [ ] Complete at least 30 rounds that include code edits and parallel tool calls.
- [ ] Run `/compact` at least three times and confirm the conversation continues with the expected
  history and local TPM estimate.
- [ ] During streaming output, interrupt the network twice and confirm the response resumes through
  L1 backfill without a stuck client.
- [ ] While waiting for tool results, interrupt the network twice and confirm the session rebuilds
  through L2 and the client can continue.
- [ ] Confirm upstream `429`, `403`, and `451` responses do not cause the gateway to switch accounts
  and resend the request.
- [ ] Review `/ui` request metadata and export a diagnostic JSON. Confirm it contains no prompt,
  model response, tool arguments, tool output, cookie, JWT, phone number, or API key.

## Evidence

Record the gateway version, operating system, elapsed time, completed turn count, number of
compactions, recovery outcomes, and any issue references. Do not attach raw HTTP or WebSocket
captures. Only add regression fixtures after verifying that every field containing user or account
data has been removed or irreversibly redacted.
