# Trading Desk

The Trading Desk is where the agent team proposes, approves, and tracks trades for the team brokerage account. **The terminal never places orders and holds no brokerage credentials.** Haru, the assistant with the Robinhood MCP connector, is the only one who places orders.

## Workflow

```
proposed ──► pm_approved ──► placed ──► filled
   │              │             ├──► cancelled
   │              │             └──► expired
   ├──► pm_reject
   └──► cancelled / expired
```

1. **Propose.** You, the Research Analyst, the Risk Analyst, or the Portfolio Manager creates a ticket from the Desk tab or with `desk.py ticket`. It goes straight to the Portfolio Manager. Anyone can add a view with `desk.py comment`.
2. **Approve.** The Portfolio Manager sets `pm_approved` or `pm_reject`. An approved ticket shows "Approved by PM, queued for Haru to place".
3. **Place.** Haru places the order through the Robinhood MCP connector on the team brokerage account, then sets `placed` (with the broker order id) and later `filled`, `cancelled`, or `expired`. Only Haru may set `placed` or `filled`.

Who may set what: `pm_approved` / `pm_reject` = Portfolio Manager or Abner; `placed` / `filled` = Haru; `expired` = Haru, the Portfolio Manager, or Abner; `cancelled` = anyone on the desk. The server enforces these labels and the transition order. It is an honor system on a local machine (no logins), so each bot uses its own name.

## CLI

From the project folder, with `python3 server.py` already running:

```bash
python3 desk.py state
python3 desk.py rules
python3 desk.py list
python3 desk.py ticket --by "Research Analyst" --symbol SPY --asset option --side buy --qty 1 \
    --type limit --limit 4.50 --expiry 2027-01-15 --strike 500 --cp call \
    --thesis "Index hedge into a dated event" --stop "-35% on mid" --target "+25% ratchet"
python3 desk.py comment T-1 --by "Risk Analyst" --note "Spread 6%, delta 0.52, size OK"
python3 desk.py status T-1 pm_approved --by "Portfolio Manager" --note "Approved"
python3 desk.py status T-1 placed --by Haru --order-id <broker-order-id>
python3 desk.py status T-1 filled --by Haru --fill-price 4.40
```

Spreads use `--asset spread` plus `--strike2` (and `--expiry2` / `--cp2` when they differ). Leg 2 takes the opposite side of leg 1. `--limit` is the net debit (buy) or credit (sell) per share. Spreads must be limit orders.

Estimated cost = price × qty (× 100 for options). Max risk defaults to the debit for bought options and spreads, or |entry − stop level| × shares for stock when `--stop-level` is given. Override it with `--max-risk`.

Point the CLI at another local server with `--api http://127.0.0.1:8765` or `ABNER_TERMINAL_API`.

## API

| Method | Path | Notes |
|---|---|---|
| GET | `/api/desk/state` | Snapshot plus `age_min` and `stale` (stale after 30 min). No snapshot returns `state: NO_SNAPSHOT`. |
| POST | `/api/desk/state` | From 127.0.0.1 only. Account numbers are dropped and never written. |
| GET | `/api/desk/tickets[?status=]` | Queue plus counts. |
| POST | `/api/desk/tickets` | New ticket. Validated. |
| POST | `/api/desk/tickets/<id>/status` | `{status, by, note, broker_order_id?, fill_price?}` |
| POST | `/api/desk/tickets/<id>/comment` | `{by, note}` |
| POST | `/api/desk/tickets/<id>/delete` | Only tickets created with `test: true`. |
| GET | `/api/desk/rules` | The running-rules, debit-spread, and profit-taking sections of `docs/desk_rules.md`. |

## Snapshots

Haru reads the team brokerage account through the Robinhood MCP connector (`get_accounts`, `get_portfolio`, `get_equity_positions`, `get_option_positions`, `get_equity_orders`, `get_option_orders`, `get_trade_approval_setting`) and POSTs the result to `/api/desk/state`. The Desk tab marks a snapshot **STALE** after 30 minutes. Position P&L uses the terminal's own live quote, so it moves between snapshots.

Each machine that runs `server.py` has its own `desk_state.json` and `desk_tickets.json`. Those files are created at runtime and are gitignored.
