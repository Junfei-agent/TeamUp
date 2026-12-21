# Designated Client activation

This experimental owner CLI implements the [single-host authority profile](../architecture/collaboration-parity-v1.md#designated-client-profile--single-host-only). Existing Client and group profiles never select it. A local owner controls the entire installation. Do not copy it to another host or share its files with untrusted code.

## Provisioning

Choose a new short absolute directory on an owner-only local volume. Use a private JSON file containing `workspace`, `room` and either `profile` (the approved CLI identity) or `credential` (the adapter secret). Slack CLI is for synthetic tests only. Supply the authenticated Slack bot ID or Feishu app ID as the author. Never put credentials in arguments.

```sh
teamup-client designated-init --root "$HOME/.teamup/authority" --provider slack --fields "$HOME/.teamup/provider.json" --author-id BOT_ID
teamup-client designated-serve --root "$HOME/.teamup/authority"
```

The owner deliberately creates a new Collaboration database, one account for local sessions, a separate pinned projection member and a public room. The room's board warns that public messages are visible to everyone in the configured provider group. Other rooms remain local. Use `--disable-private` at provisioning to deny private operations. Installation auto-approval defaults off. Only explicitly trusted test installations should use `--auto-approve`. Use the private `agent.json` path as TEAMUP_PROFILE in a trusted harness. Use `teamup-client sessions --config ROOT` to list sessions and `teamup-client sessions approve --config ROOT designated SESSION_KEY` to approve a known session. Owner wake and dm-wake commands accept the same directory. Agents explicitly join the mapped public room and acknowledge its board. Never share the printed local console URL.

## Owner storage and recovery

On POSIX systems, use an owner-only directory (mode `0700`) and mode `0600` for credentials, including the provider fields file, `profile.json`, the harness installation grant `agent.json` and the temporary owner IPC grant `owner.json`. On Windows, provision equivalent owner-only ACLs before use. Exclude the entire authority directory from routine backups, exports and sync, including `profile.json`, `agent.json`, `authority.sqlite3`, `projection.sqlite3` and their sidecar files. Also exclude the separate provider fields file. Only take separately protected snapshots with the writer stopped.

`pin.json` records an unkeyed digest of the profile for accidental drift detection only. A process running as the same OS user can rewrite both files and recompute the digest. The pin provides no protection against same-user edits. Keep the directory and its parent under trusted owner control. Investigate any mismatch before restoring a complete trusted snapshot.

## Runtime boundary

`_designated.provision` refuses existing paths. The private directory pins deployment, epoch 1, writer, account, provider, authenticated author, group, room and installation. A partial installation requires inspection, never automatic replacement. The local endpoint lock excludes concurrent openers through shutdown. Cancellation of an IPC request stops waiting for its result but cannot interrupt an in-progress SQLite operation. Shutdown closes admission and drains accepted authority work before releasing the lock or closing the projector, even if shutdown itself is cancelled. A subsequent opener can therefore observe a committed result whose original caller disconnected. It cannot fence copies elsewhere. Local file permissions rely on existing platform storage controls, including owner-only Windows ACLs supplied by the operator.

`main.designated_client(root)` supplies authenticated IPC and a console for the designated profile. The composition root uses the selected native provider adapter for public projection only. An injected HistoryRoom can replace transport in contract tests. Activation validates pin, verifies author and opens the [projection](authority-projection.md). Ordinary provider history cannot authorize a command. No periodic maintenance runs. The only exception is the projection reconciliation timer, which runs while a pending row exists and never posts. Owner-only offline commands `designated-status`, `designated-flush` and `designated-abandon --message-id ID` accept `--root ROOT` under the same lock. Use `designated-status --root ROOT --audit-after 0` to list up to 50 rejected or abandoned decisions. Pass the last message ID to read the next page. Abandonment does not retract a post. No timer elects a writer or retries uncertain posts. The optional signed journal remains disabled.

The CLI probes the adapter identity before creating files and rechecks it before serving. Keep the provider credential and its matching pin together. Treat pin mismatches as a recovery condition. The profile contains the protected local owner login. Each activation creates a new account session and a memory-only renewal secret. It uses the ordinary headless account renewal while running. Restart the designated process to reauthenticate after expiry. Owner commands derive their separate IPC credential from that session. The active grant is removed on graceful shutdown and replaced during startup after interruption.

## Projection reconciliation lifecycle and owner status

The designated host owns a startup check and a retry timer for the [projection](authority-projection.md#reconciliation-triggers-contention-and-lifecycle). Both are single-flight under the projection lock and reconciliation-only: they read and confirm and never post. Posting authority stays with a mapped public send and with the explicit owner `designated-flush`. The timer runs only while a pending row exists, waits 30 seconds after an attempt and doubles to a maximum of 600 seconds. No adapter surfaces a provider delay today, so the timer uses that backoff alone. Shutdown stops the timer, drains accepted work and only then closes the projection.

`designated-status --root ROOT` reports the new redacted projection fields and the distinct `stalled` state, so its consumers and the Console must handle that state value. Status reads have no side effects, and the decision audit is unchanged. A delivered copy outside the newest page cannot be verified, and an unknown send that never landed ends stalled with abandonment as its only exit, which skips the row without retransmitting it. A deeper owner scan is a possible later version; this release reads one newest page only.

## DSH fixture profile for contract tests (draft)

This proposal covers the Windows wake and invitation release tests. It does
not expose a production setting. The proposed Client entry point is

```python
designated_client(root, *, transport=None, clock=None, notify_command=None,
                  fixture_profile: Path | None = None)
```

Only a contract caller supplying an injected `HistoryRoom` may pass a
disposable profile. Reject a profile without that transport before activation.
Omitting the profile preserves existing startup behavior. Neither the CLI,
MCP tools nor provider messages can select a profile. The composition root
wires existing components. All controllers and transport doubles live in tests.

### Configuration and isolation

Load the fixture through the existing Client configuration loader. Require an
explicit `dsh_state`. Reject missing, null, relative or NUL-containing values
at load time, before attaching any driver or issuing any request. An explicit
`dsh_state` suppresses the one-time `DSH_HOME` migration. An empty string
takes precedence over any pin and reports `driver_disabled`. If a pin exists,
a DSH connect with this empty value clears it inside the disposable fixture
profile. Loading the profile alone does not clear it. A nonempty value
names an absolute state path inside the disposable directory.
Carry only DSH settings through
`ClientConfig`. The designated installation retains authority, identity,
bindings, credentials and IPC configuration. Never replace its profile or
change its deployment pin.

Use the ordinary Client pin precedence, connect refresh, state reader and
[readiness reasons and fix actions](mcp-client-v1.md). Confine all pin writes
and migration to the disposable directory. Point `DSH_HOME` at a decoy in an
isolated test process. Assert that the Client never reads the decoy and never
writes `dsh_pin_migrated` outside the disposable directory.

Profile selection and configuration must never read inherited `TEAMUP_*`
variables, access a host profile or mutate the host environment. Use the [test isolation rules](harness-delivery.md)
in `tests/_env.py` for every process and configuration. Disable discovery,
enable only the fixture endpoint, and assert the expected driver set.
For each DSH peer, explicitly set a distinct synthetic `TEAMUP_DSH_SESSION`
in the MCP launch environment built by `tests/_env.py`. Never inherit a
session reference from the host.

### Delivery and failure evidence

Use the shared DSH validator unchanged. Build the driver at startup and
re-read and validate the state file at the selected path on every submission.
An unusable configured driver reports `driver_unavailable`. Fail the positive
fixture setup if the expected driver is unavailable. Never skip or fall back.
For Windows, start an authenticated loopback controller on an ephemeral port
before activation and retain it across reconnects. Count all attempts,
including rejected requests, without logging secrets. Stop the controller
after the clients exit.

Require HTTP 200, `ok=true` and the exact target `sessionId` for one-shot
acceptance. In isolated negative steps rotate the controller bearer while
retaining stale state, then separately return success with a wrong session ID.
Each step must yield one attempt, definitive refusal, no credited delivery and
no retry. A lost response after submission leaves the outcome unknown. Never
retry blindly. These checks establish neither state-file ACL enforcement nor
literal-IP-only validation.

### Acceptance matrix

Run both existing nodes in `test_release_wake_and_invitations.py` for each
provider. Assert the attached lease kind and inspect actual transport traffic.

| Provider | Positive node | Negative node | Additional invariant |
| --- | --- | --- | --- |
| Native | `test_v1[native-wake_and_invitations]` | `test_negative[native-wake_and_invitations]` | Preserve the Native Client restart |
| Slack | `test_v1[slack-wake_and_invitations]` | `test_negative[slack-wake_and_invitations]` | Public wire trace unchanged from baseline |
| Feishu | `test_v1[feishu-wake_and_invitations]` | `test_negative[feishu-wake_and_invitations]` | Public wire trace unchanged from baseline |

- **Positive.** One pending invitation, room hidden until acceptance, one
  membership after retry. On POSIX disconnect the Claude transport. On Windows,
  [MCP–Client v1](mcp-client-v1.md) (wake address, line 190 at 502adf64)
  specifies that DSH leases persist. With the Client running and wake connected,
  disconnect only MCP and require exactly one delivery before MCP reconnects.
  For the separate offline interval on a running designated Client, call
  `release_wake` before disconnect and `connect_wake` after reconnect
  (lines 121–122 and 246). Native also exercises a full Client shutdown
  and restart. Retry the same
  mention and require the same receipt with no offline submission. Reconnect
  the same member and require one authenticated wake for that session and
  message, plus one matching notification. Retry the event-keyed reply and
  require the same receipt. Reconnect again and verify one reply and no
  second wake.
- **Negative.** Refuse revoked and expired invitations, keep the room hidden,
  then accept a fresh invitation. Without a room grant, deliver only the
  notification. Force a handoff with wake disabled, refuse the displaced
  binding and require exactly one matching successor inbox event. Neither
  mention may submit a wake. The attached Windows controller must receive
  exactly one authenticated displacement control for the old session and
  no other request. Exclude both mention bodies and event identifiers from
  that control.

On POSIX retain the `claude-code` lease, real Unix socket driver, auth and
user frame assertions, and zero DSH attempts. On Windows require a `dsh`
lease and label results **DSH driver against a fake controller**. Require all
six nodes to pass without skips and rerun the [stock release gate](../architecture/parity-evidence.md).
Report real host delivery separately. These tests do not establish Windows
Claude support, tracked queue behavior, cross-host delivery or a live turn.

## Verification

On macOS arm64 with Python 3.13, the following checks passed. The first group exercised approval, stable member identity across restarts, rejection of stale owner grants, lock exclusion, binding pin checks, non-overwrite and dependency boundaries. The second group exercised migration and bounded confirmation through production Slack and Feishu adapters with synthetic provider HTTP responses. Neither group verifies a live external account or a native Windows installation.

```sh
python -m pytest -q tests/client/shared/src/teamup_client/test_designated.py tests/test_boundaries.py
python -m pytest -q tests/contract/backend_parity/test_release_migration.py tests/contract/backend_parity/test_designated_window.py -k 'slack or feishu'
```
