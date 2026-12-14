#!/usr/bin/env python3
"""desk.py - command-line helper for the Abner Terminal Trading Desk.

Talks only to the local terminal API (default http://127.0.0.1:8765, override with --api or ABNER_TERMINAL_API).
It NEVER places orders. Workflow: proposed -> pm_approved | pm_reject -> placed -> filled | cancelled | expired.
Only Haru places orders on the team brokerage account, after the Portfolio Manager approves, and then marks the ticket placed/filled.

Examples
  python3 desk.py list                       # active tickets (proposed / pm_approved / placed)
  python3 desk.py list --all                 # everything
  python3 desk.py show T-1
  python3 desk.py state                      # latest team-account snapshot (cash, BP, positions, open orders)
  python3 desk.py ticket --by "Research Analyst" --symbol SPY --asset option --side buy --qty 1 \
      --type limit --limit 4.50 --expiry 2027-01-15 --strike 500 --cp call \
      --thesis "Index hedge into a dated event" --stop "-35% on mid" --target "+25% ratchet; sell day before event"
  python3 desk.py ticket --by "Portfolio Manager" --symbol QQQ --asset spread --side buy --qty 1 --type limit --limit 2.40 \
      --expiry 2027-02-19 --strike 480 --cp call --strike2 500 --thesis "Call spread into a defined-risk bounce"
  python3 desk.py comment T-1 --by "Risk Analyst" --note "Spread 6%, delta 0.52: fine"
  python3 desk.py status T-1 pm_approved --by "Portfolio Manager" --note "Approved"
  python3 desk.py status T-1 placed --by Haru --order-id <broker-order-id> --note "limit 4.50 GFD"
  python3 desk.py status T-1 filled --by Haru --fill-price 4.40
  python3 desk.py rules
"""
import argparse, json, os, sys, urllib.request, urllib.error

API = os.environ.get("ABNER_TERMINAL_API", "http://127.0.0.1:8765")
STATUSES = ("proposed", "pm_approved", "pm_reject", "placed", "filled", "cancelled", "expired")

def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API.rstrip("/") + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as r: return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try: msg = json.loads(e.read().decode()).get("error")
        except Exception: msg = e.reason
        sys.exit("ERROR %s: %s" % (e.code, msg))
    except urllib.error.URLError as e:
        sys.exit("ERROR: terminal not reachable at %s (%s). Start it with: python3 server.py" % (API, e.reason))

def money(v): return "—" if v is None else "$%s" % format(float(v), ",.2f")

def line(t):
    return "%-5s %-12s %-62s by %-17s est %-10s risk %s" % (t["id"], t["status"].upper(), t["order_text"][:62], t["created_by"], money(t.get("est_cost")), money(t.get("max_risk")))

def show(t):
    print(line(t))
    for k in ("thesis", "stop_plan", "target_plan"):
        if t.get(k): print("   %-7s %s" % (k.split("_")[0] + ":", t[k]))
    for h in t.get("history", []):
        print("   · %s  %s -> %s%s" % (h.get("at_pt") or h["at"], h["by"], h["status"], (": " + h["note"]) if h.get("note") else ""))
    for c in t.get("comments", []):
        print("   💬 %s  %s: %s" % (c.get("at_pt"), c["by"], c["note"]))
    if t["status"] == "pm_approved": print("   >>> Approved by PM, queued for Haru to place")

def main():
    global API
    ap = argparse.ArgumentParser(description="Abner Terminal trading desk CLI (never places orders)")
    ap.add_argument("--api", default=None, help="terminal base URL (default %s)" % API)
    ap.add_argument("--json", action="store_true", help="print raw JSON")
    sub = ap.add_subparsers(dest="cmd", required=True)
    l = sub.add_parser("list"); l.add_argument("--all", action="store_true"); l.add_argument("--status", choices=STATUSES)
    s = sub.add_parser("show"); s.add_argument("id")
    sub.add_parser("state"); sub.add_parser("rules")
    t = sub.add_parser("ticket", help="propose a ticket (goes to the Portfolio Manager)")
    t.add_argument("--by", required=True, help='"Abner", "Research Analyst", "Risk Analyst", "Portfolio Manager" or "Haru"')
    t.add_argument("--symbol", required=True); t.add_argument("--asset", default="stock", choices=("stock", "option", "spread"))
    t.add_argument("--side", required=True, choices=("buy", "sell")); t.add_argument("--qty", required=True, type=float)
    t.add_argument("--type", default="limit", choices=("market", "limit", "stop", "stop_limit"))
    t.add_argument("--limit", type=float); t.add_argument("--stop-price", type=float); t.add_argument("--tif", default="gfd", choices=("gfd", "gtc"))
    t.add_argument("--expiry"); t.add_argument("--strike", type=float); t.add_argument("--cp", choices=("call", "put"))
    t.add_argument("--expiry2"); t.add_argument("--strike2", type=float); t.add_argument("--cp2", choices=("call", "put"))
    t.add_argument("--effect", choices=("open", "close"), help="options: to open / to close")
    t.add_argument("--thesis", required=True); t.add_argument("--stop", default=""); t.add_argument("--target", default="")
    t.add_argument("--stop-level", type=float, help="stock stop level in $, used to auto-compute max risk")
    t.add_argument("--max-risk", type=float); t.add_argument("--ref-price", type=float); t.add_argument("--test", action="store_true")
    st = sub.add_parser("status", help="move a ticket: " + " | ".join(STATUSES))
    st.add_argument("id"); st.add_argument("status", choices=STATUSES); st.add_argument("--by", required=True); st.add_argument("--note", default="")
    st.add_argument("--order-id"); st.add_argument("--fill-price", type=float); st.add_argument("--fill-qty", type=float)
    c = sub.add_parser("comment", help="add a view/comment to a ticket (any desk member)"); c.add_argument("id"); c.add_argument("--by", required=True); c.add_argument("--note", required=True)
    d = sub.add_parser("delete", help="delete a TEST ticket"); d.add_argument("id")
    argv, i = [], 0
    raw = sys.argv[1:]
    while i < len(raw):   # let free-text values start with "-" (e.g. --stop "-35% on mid")
        if raw[i] in ("--stop", "--target", "--note", "--thesis") and i + 1 < len(raw) and raw[i + 1].startswith("-"):
            argv.append(raw[i] + "=" + raw[i + 1]); i += 2
        else: argv.append(raw[i]); i += 1
    a = ap.parse_args(argv)
    if a.api: API = a.api
    if a.cmd == "list":
        q = "?status=" + a.status if a.status else ""
        r = call("GET", "/api/desk/tickets" + q)
        if a.json: return print(json.dumps(r, indent=2))
        tk = r["tickets"] if (a.all or a.status) else [x for x in r["tickets"] if x["status"] in ("proposed", "pm_approved", "placed")]
        print("Flow: " + r["flow"]); print("Counts: " + ", ".join("%s=%d" % kv for kv in r["counts"].items() if kv[1]))
        for x in tk: print(line(x))
        if not tk: print("(no tickets in this view)")
    elif a.cmd == "show":
        r = call("GET", "/api/desk/tickets"); t = next((x for x in r["tickets"] if x["id"].upper() == a.id.upper()), None)
        if not t: sys.exit("unknown ticket " + a.id)
        print(json.dumps(t, indent=2)) if a.json else show(t)
    elif a.cmd == "state":
        s = call("GET", "/api/desk/state")
        if a.json or s.get("state") == "NO_SNAPSHOT": return print(json.dumps(s, indent=2))
        print("%s  snapshot %s (%s min old%s)" % (s.get("account") or "team brokerage account", s.get("updated_at_pt") or s.get("updated_at"), s.get("age_min"), ", STALE" if s.get("stale") else ""))
        print("Value %s · Cash %s · Buying power %s · %s · RH trade approval required: %s" % (money(s.get("portfolio_value")), money(s.get("cash")), money(s.get("buying_power")), s.get("option_level"), s.get("trade_approval_required")))
        for p in s.get("equity_positions", []): print("  %-6s qty %s avg %s last %s P&L %s" % (p.get("symbol"), p.get("qty"), money(p.get("avg_cost")), money(p.get("last")), money(p.get("unrealized_pl"))))
        for p in s.get("option_positions", []): print("  %s %s %s%s x%s avg %s mark %s" % (p.get("chain_symbol"), p.get("expiry"), p.get("strike"), (p.get("option_type") or "?")[0].upper(), p.get("qty"), money(p.get("avg_price")), money(p.get("mark"))))
        if not s.get("equity_positions") and not s.get("option_positions"): print("  (no positions)")
        print("Open orders: %d" % len(s.get("open_orders", [])))
        for o in s.get("open_orders", []): print("  " + (o.get("summary") or json.dumps(o)[:120]))
    elif a.cmd == "rules":
        r = call("GET", "/api/desk/rules")
        if not r.get("available"): return print(r.get("note"))
        for sec in r["sections"]:
            print("## " + sec["title"]); [print(x) for x in sec["lines"]]; print()
    elif a.cmd == "ticket":
        b = {"created_by": a.by, "symbol": a.symbol, "asset_type": a.asset, "side": a.side, "qty": a.qty, "order_type": a.type,
             "limit_price": a.limit, "stop_price": a.stop_price, "tif": a.tif, "thesis": a.thesis, "stop_plan": a.stop, "target_plan": a.target,
             "stop_level": a.stop_level, "max_risk": a.max_risk, "ref_price": a.ref_price, "test": a.test}
        if a.asset != "stock": b.update(expiry=a.expiry, strike=a.strike, option_type=a.cp, position_effect=a.effect)
        if a.asset == "spread": b.update(expiry2=a.expiry2 or a.expiry, strike2=a.strike2, option_type2=a.cp2 or a.cp)
        t = call("POST", "/api/desk/tickets", b)
        print(json.dumps(t, indent=2)) if a.json else (print("Created " + t["id"] + " (proposed -> waiting on the Portfolio Manager)"), show(t))
    elif a.cmd == "status":
        b = {"status": a.status, "by": a.by, "note": a.note, "broker_order_id": a.order_id, "fill_price": a.fill_price, "fill_qty": a.fill_qty}
        t = call("POST", "/api/desk/tickets/%s/status" % a.id, b)
        print(json.dumps(t, indent=2)) if a.json else show(t)
    elif a.cmd == "comment":
        t = call("POST", "/api/desk/tickets/%s/comment" % a.id, {"by": a.by, "note": a.note}); show(t)
    elif a.cmd == "delete":
        print(call("POST", "/api/desk/tickets/%s/delete" % a.id, {}))

if __name__ == "__main__": main()
