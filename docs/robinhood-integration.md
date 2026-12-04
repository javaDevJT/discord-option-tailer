# Robinhood Agentic integration

The relay uses Robinhood's Agentic MCP endpoint, `https://agent.robinhood.com/mcp/trading`, through the Python MCP SDK. It binds the account returned by authenticated discovery. No account, credential, balance, or captured brokerage response ships with the project.

## Authorization

Start Robinhood sign-in from **Setup** and complete authorization in your normal browser. The default redirect is `http://127.0.0.1:8766/callback`. On a remote deployment, your browser may show an unreachable localhost page after authorization: copy that complete returned URL into **Returned callback URL** in Setup and select **Finish Robinhood sign-in**. The relay validates the active attempt and completes its internal callback. `RELAY_ROBINHOOD_REDIRECT_URI` can override the redirect when the provider permits your deployment URL. Codex and Robinhood do not use the internal Discord browser. See the [TrueNAS guide](truenas.md) for remote setup.

OAuth uses PKCE. Registration and tokens are stored atomically with owner-only permissions in the persistent data directory. The MCP SDK handles refresh. If renewed authorization is required, the background worker reports assistance rather than opening an unattended login flow. The optional Discord output webhook reports detected credential and connection failures.

The relay records the access-token expiry when tokens are issued and restores that deadline when opening a new MCP session. Older token files without a trustworthy deadline use their refresh token before sending the saved access token. A refreshed session keeps the SDK's updated deadline for later requests. Invalid or revoked refresh credentials still require user authorization; no trade is replayed by this repair. MCP is pinned to 1.30.0 because this compatibility adapter corrects that release's private initialization behavior. Upgrades must pass the synthetic OAuth refresh/restart regressions before changing the pin.

The SDK also loses discovered authorization metadata on restart. For the fixed Robinhood resource only, metadata-free refresh uses Robinhood's published `https://api.robinhood.com/oauth2/token/` endpoint instead of the SDK's generic `/token` fallback. The SDK still builds the refresh form and client authentication; fresh discovery takes precedence. Synthetic transport checks cover the exact destination and Host header, refresh rejection, credential preservation and restarted sessions.

Account selection requires authenticated eligibility fields and an unambiguous eligible account. A display name alone does not establish eligibility. Keep the account binding and its mode-specific ledger together when migrating an existing installation.

Account inspection uses the dashboard's display reads, so yesterday's held-option quotes do not make authorization appear failed before market open. Trading snapshots and order execution retain their quote freshness checks.

Live inventory reconciliation compares the relay ledger with complete Robinhood holdings and working orders about once per minute. Two fresh reads must both show that an exact contract is absent before the relay archives a position. The audit records the prior local quantity without creating a fill or inferring how the option was disposed of. Pending orders, active stop requests, and ambiguous source ownership keep the ledger entry in place. This check works outside market hours using holdings rather than price quotes.

## Reads and order lifecycle

The normalized adapter exposes `snapshot()`, `quote(contract)`, `review(order)`, `submit(order, before_submit=None)` and `order_status(broker_uuid)`.

1. Revalidate the bound account and fetch equity, spendable funds, positions and pending orders.
2. Resolve the exact underlying, expiry, strike and call/put instrument. Check quote identity, bid/ask, broker timestamp, tick size, currency, multiplier and tradability.
3. Apply source ownership, whole-contract sizing and exposure controls, then verify the originating Discord row again.
4. In Shadow mode, save a proposal. In Live mode, persist order intent and obtain a broker-native review matching the intended account, contract, quantity and price.
5. Recheck the pause switch, source revision, newer messages, quotes, available funds and inventory immediately before submission.
6. Persist the returned broker order identity and reconcile cumulative fills. An uncertain dispatch is not automatically submitted again.

The adapter checks supported broker contracts rather than rejecting every schema-text change. Descriptions, titles, examples, comments, reordered required lists, optional request properties, additional response properties and stronger response-presence requirements can change without a release. The adapter keeps generating requests from its known fields and validates every response against the discovered schema, including newly required output fields. Removed fields, newly required request fields, relaxed response-presence requirements, changed existing types, enums, defaults and other constraints still block the affected operation. Pagination protocol descriptions remain guarded because they determine whether a next value is a URL or an opaque cursor. All account, contract, price, quantity, permission and order checks remain enforced.

The account and portfolio schemas observed on September 9, 2026 changed only their display guidance about limited-margin features. Both original and reviewed hashes are accepted; input fields, output structure, order schemas and response validation are unchanged. Incompatible contract changes still stop the affected operation. The offline regression fixtures contain schema metadata only, without account responses or credentials.

On September 23, 2026, Robinhood added optional caller-specific `user_option_level` and clarified trust-account permissions. The relay accepts that exact account schema and the portfolio schema with revised crypto buying-power guidance. Trust callers must have recognized options approval at least equal to the account level; missing, unknown, or lower caller approval blocks placement and cancellation. Individual and joint accounts without this field retain the existing account-level checks. Cancellation checks these caller rights without depending on a full trading snapshot.

On September 24, 2026, option instruments, orders, and positions changed pagination from a next-page URL to an opaque cursor, while option chains removed the unused next-page field. The relay supports both reviewed pagination protocols. Opaque cursors pass back unchanged; older URL cursors remain supported, with malformed and repeated cursors rejected. Order-submission schemas remain unchanged.

Discovery stores only observed schema metadata for known tools in owner-only `robinhood-schemas.json` beside the OAuth store, so **Setup** can expose it after restart. Incompatible schemas produce `schema_incompatible` with the affected tool names and changed fields, remain visible after successful read calls, and appear in execution diagnostics. Cache write failure does not change broker results. This cache contains no account responses or credentials.

The option-order schemas observed on October 14 add an optional `agent_initiated` order-list filter, require that metadata in returned orders, and require the professional-fee breakdown in order review. The relay omits the filter to retain all pending orders in risk calculations. The flag identifies involvement by any agent and does not establish ownership; reconciliation continues using the bound account, original order identity and contract checks. Reviews use the broker's all-in `total_fee`, which already includes professional fees.

Order-list response validation failures record a schema rule and a path when available, including failures raised by the MCP client before the broker adapter receives a result. The path contains only reviewed field names, with array indices and unknown keys replaced by placeholders. These diagnostics are included in incident alerts. A non-object order row invalidates the read because the relay cannot establish whether it represents a working order.

The December 4 catalog made `account_number` optional for option order review, placement, and cancellation. The relay accepts this required-list change while qualifying the account property and the rest of each schema. It still sends the explicitly bound account in every review, placement, and cancellation request.

Schema failures retain a safe schema digest, a `catalog`, `arguments` or `response` check, and a fixed reason code in message diagnostics and logs. Rejected catalog metadata is also archived once per tool/digest under private `robinhood-schema-rejections/` beside the OAuth store, preserving the original contract after later discovery updates the current cache. Archive files are owner-readable and contain only schema metadata; account responses, requests, tokens and exception text are excluded. An archive failure never replaces the original broker failure.

Account equity uses the portfolio total, not only the stock/ETF component. Spendable funds are constrained by reported and unleveraged buying power. Account snapshot age starts at the beginning of its fetch; option quotes use the provider's timestamp. Session gating uses the installed exchange calendar and conservatively stops at 16:00 New York time.

## Prepared-entry diagnostics

An entry's message card shows whether it used prepared watch metadata or fetched a fresh quote, plus the fallback reason. The saved diagnostic includes the matching watch message, watch/cache age, preparation attempt time and count, and a sanitized failure code and source frame when preparation failed. Background preparation failures are also logged. Missing, expired, invalid, or unavailable caches remain distinguishable; no provider response bodies, exception messages, or credentials are published.

Expiry diagnostics show the requested and selected dates, bounded lists of listed/returned dates, and counts explaining whether matching instruments for the requested day were absent or rejected. These are broker lookup observations, not a guarantee that the publisher intended the selected expiry. A later-expiry ask should not be interpreted as movement in the same-day contract.

Prepared watches retain the expiry-selection evidence across refreshes. A default that previously resolved to a later date is rechecked on each scheduled preparation refresh; the old later contract cannot be reused while that recheck is in flight. A prepared same-day contract can be reused without an additional expiry lookup on entry. Explicit future dates are preserved.

Watch-only shorthand such as `QQQ740P` and `QQQ $740P` prepares the same contract metadata. It cannot authorize an order. A tick schedule may legitimately have a zero price cutoff; its actual price increments must remain positive. Prepared entry still requires a fresh account snapshot, current watch/source checks, a bounded limit price, broker review, and the existing execution permissions. It does not guarantee sub-second submission. Older decisions without these diagnostics are left unchanged.

## Uncertain orders and restart recovery

If the bulk lookup omits an eligible contract for the requested, chain-listed date, the relay confirms that date with a focused lookup before choosing a later expiry. The card retains the original bulk counts and a separate probe result, duration, and selection source. A failed confirmation holds the entry instead of assuming the requested date is unavailable.

The first broker response has a separate submission trace that survives later reconciliation: review, snapshot, final guard, placement and validation timings; dispatch/response timestamps; broker order ID; and a bounded lifecycle-state token. Unfamiliar well-formed states retain the verified order identity and fills as nonterminal pending, blocking new orders until reconciliation. Invalid identity, price, quantity or fill accounting still fails closed. Raw provider messages and credentials are never copied into the trace.

Snapshot diagnostics separate accounts, portfolio, positions, orders and position-detail reads. Position details start as soon as positions arrive, and prepared submission overlaps a required snapshot refresh with broker review. These durations overlap and must not be summed. The existing one-second execution-scope reuse limit is unchanged.

Uncertain buys are reconciled before startup accepts fresh messages and by a separate background worker while running. A known broker UUID is looked up directly. A lost placement response can instead be resolved only when one agentic broker order matches the persisted contract, side/effect, quantity, limit, order type and submission window on the bound account. Matching does not resend the buy. Manual holdings alone do not establish source ownership; missing or ambiguous evidence keeps the order blocked.

Confirmed cumulative fills update the durable source-owned position and the message's order result together. Repeated reconciliation cannot add the same fill twice. Recovered inventory also restarts missed-exit scanning, so a later sell can use the original source and entry lifetime after restart. Prepared entries persist their cancellation deadline; a restart cancels an expired remainder and reconciles any fill that raced cancellation.

The three-second prepared-entry deadline is armed after final checks, immediately before dispatch, and saved before sending the order. Review time no longer consumes that window. Automatic timeout cancellation records its request time, deadline, reason and broker result separately from the final order status, including across restart.

## Modes and allocation

To permit 0DTE entries, enable **Allow same-day (0DTE) entries** in Setup and select **Save permission**. When the relay is running, the button reads **Pause and save** and pauses before saving. Wait for the saved confirmation, then select **Resume relay** when ready. Editing the checkbox does not change the saved permission until you save; the selected mode, credentials and other risk rules remain intact.

When an actionable new entry omits expiry, the interpreter requests the nearest listed expiration. The broker selects 0DTE when the exact standard contract is listed, otherwise the first later expiration at the same symbol, strike and call/put. An explicit text, embed or pictured date is preserved even if unavailable; it never silently rolls to another date. Exits inherit the owned position's expiry. Defaults use the original message's New York date, and earlier-day implicit entries cannot be revived with a newly listed contract. The existing same-day permission gate remains authoritative.

The broker explicitly checks that original message date even when the advertised expiration calendar or bulk response omits it. A failed or uncertain same-day lookup does not establish that 0DTE is unavailable. The later-expiry fallback requires a conclusive empty exact-day result; metadata omission alone cannot select a Friday contract instead of an available same-day option.

Current-message and directly replied-to Discord attachment pictures are passed to Codex through native image input using the existing subscription. Supported PNG/JPEG/WebP images are fetched only from approved Discord CDN attachment paths, bounded in count and size, and kept in private temporary files. Signed URLs never enter model text. Unreadable or unsupported pictures stop interpretation; filenames cannot supply an expiration. Image-only alerts without an accompanying textual action remain held.

- **Paper:** explicit local quote fixtures and simulated fills.
- **Shadow:** authenticated account/quote reads and saved proposals, without order submission.
- **Live:** real orders only when both the configured mode and live-order gate are enabled.

Each mode has a separate ledger. Fresh Docker installations begin in Shadow with no account binding and live orders disabled. Use the frontend's pause and mode controls to change an existing installation.

The default allocation reference increases from 5% of equity at 0.80 interpretation confidence to 10% at 1.00 confidence. Existing exposure, available funds and estimated costs can reduce that budget. The default same-underlying sizing reference is 10%, total option exposure reference is 20%, and local cash reserve is zero. If the percentage budget cannot cover one whole contract, an otherwise eligible entry uses exactly one when available buying power after the configured cash reserve covers its rounded limit cost and fees. The percentage targets may be exceeded by that one-contract fallback; buying power cannot.

Above the one-contract fallback, quantity is the whole-contract floor of the reference budget, including the configured per-contract fee reserve. Optional calibrated quarter-Kelly sizing can reduce the reference; a nonpositive calibrated edge still blocks entry. Interpretation confidence is not a measured probability of profitable trading. There is no fixed contract-count or daily entry-count limit.

Missed entries remain timestamped assessments only. Verified missed reduce/close instructions can close existing relay-owned contracts through the normal mode-specific broker path, with current source, position-lifetime, duplicate, inventory, quote and account checks. Fractional exits round up; exact whole quantities stay exact, and full exits use all remaining relay-owned contracts. Optional profit suggestions require a positive current estimated net profit after round-trip fee reserves; explicit exits do not. See [container operation](container.md) for recovery, retry and monitoring boundaries.

## Optional command-line inspection

The frontend performs normal setup. For local diagnostics against a deliberately configured private account:

```sh
python -m relay broker-login
python -m relay broker-discover
python -m relay broker-inspect
```

`broker-inspect --bind` writes a private Shadow configuration for an unambiguously selected eligible account. It refuses to bind an account into `config.example.json`. These commands may create sensitive local reports; keep them outside Git. The public regression suite uses synthetic responses and sends no brokerage orders.
