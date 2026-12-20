LIVE = os.getenv("TRADING_MODE", "paper").lower() == "live"
#!/usr/bin/env python3
"""Solana Meme Coin Trading Bot — Paper Mode"""
import sys, subprocess, os

def _ensure_deps():
    missing = []
    for mod in ("fastapi", "uvicorn"):
        try:
            __import__(mod)
        except ImportError:
            missing.append(mod)
    if missing:
        subprocess.check_call([sys.executable, "-m", "pip", "install", "--quiet",
            "fastapi==0.115.0", "uvicorn[standard]==0.30.6"])
_ensure_deps()

import asyncio, random, time, uuid, socket, webbrowser, threading
from dataclasses import dataclass, field
from datetime import datetime
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import uvicorn

AUTO_START = True
INITIAL_BALANCE_SOL = 10.0
RISK_PER_TRADE_PCT = 1.0
MAX_DAILY_LOSS_PCT = 3.0
MAX_POSITIONS = 5
MIN_SCORE = 70.0
STOP_LOSS_PCT = 15.0
TAKE_PROFIT_PCT = 40.0
TRAILING_STOP_PCT = 10.0

BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
def _rand_mint(): return "".join(random.choices(BASE58, k=44))

@dataclass
class SimToken:
    mint: str; creator: str; created_at: float; outcome: str
    price: float; liquidity_sol: float; peak_price: float = 0.0
    holders: set = field(default_factory=set)
    buy_volume: float = 0.0; sell_volume: float = 0.0
    trade_count: int = 0; age: float = 0.0

class MarketSimulator:
    def __init__(self):
        self.tokens: dict[str, SimToken] = {}
        self.last_launch = time.time()
        self.next_launch = random.uniform(1.5, 3.0)
    def tick(self) -> list[dict]:
        now = time.time(); events = []
        if now - self.last_launch > self.next_launch:
            self._launch_token(now); self.last_launch = now
            self.next_launch = random.uniform(1.5, 3.0)
        for token in list(self.tokens.values()):
            if now - token.created_at > 600:
                del self.tokens[token.mint]; continue
            token.age += 0.1; self._update_price(token)
            if random.random() < self._trade_prob(token):
                events.append(self._emit_trade(token, now))
        return events
    def _launch_token(self, now):
        outcome = random.choices(["pump", "flap", "rug"], weights=[8, 22, 70])[0]
        token = SimToken(_rand_mint(), _rand_mint(), now, outcome,
            random.uniform(1e-7, 5e-6), random.uniform(3, 25))
        self.tokens[token.mint] = token
        for _ in range(random.randint(1, 3)):
            w = _rand_mint(); size = random.uniform(0.5, 3.0)
            token.holders.add(w); token.buy_volume += size; token.trade_count += 1
    def _update_price(self, token):
        if token.outcome == "pump":
            if token.age < 60: token.price *= 1.008
            elif token.age < 240: token.price *= 1.002
            else: token.price *= 0.995
        elif token.outcome == "flap":
            token.price *= 1 + random.uniform(-0.015, 0.018)
        else:
            if token.age < 90: token.price *= 1 + random.uniform(-0.008, 0.015)
            elif token.age < 110: token.price *= 0.90
            else: token.price *= 0.97
        token.price = max(token.price, 1e-12)
        token.peak_price = max(token.peak_price, token.price)
    def _trade_prob(self, token):
        if token.outcome == "pump": return min(0.4, 0.05 + token.age / 300)
        if token.outcome == "flap": return 0.15
        return max(0.02, 0.25 - token.age / 200)
    def _emit_trade(self, token, now):
        if token.outcome == "pump": buy_prob = 0.72
        elif token.outcome == "flap": buy_prob = 0.55
        else: buy_prob = 0.4 if token.age < 90 else 0.15
        is_buy = random.random() < buy_prob
        size = random.uniform(0.05, 2.0)
        trader = random.choice(list(token.holders)) if (token.holders and random.random() < 0.4) else _rand_mint()
        token.holders.add(trader); token.trade_count += 1
        if is_buy: token.buy_volume += size; token.liquidity_sol += size * 0.3
        else: token.sell_volume += size; token.liquidity_sol = max(0.5, token.liquidity_sol - size * 0.3)
        return {"mint": token.mint, "creator": token.creator,
            "side": "buy" if is_buy else "sell", "amount_sol": size,
            "trader": trader, "price": token.price, "timestamp": now,
            "liquidity_sol": token.liquidity_sol, "holders": len(token.holders)}
    def get_prices(self): return {m: t.price for m, t in self.tokens.items()}

@dataclass
class Score:
    total: float; components: dict; veto: str | None = None

def score_token(s):
    if s["age"] < 15: return Score(0, {}, "too_new")
    if s["unique_buyers"] < 3: return Score(0, {}, "few_buyers")
    if s["liquidity_sol"] < 3.0: return Score(0, {}, "low_liquidity")
    if s["buy_volume"] < 0.4: return Score(0, {}, "low_volume")
    m = 0
    bsr = s["buy_volume"] / max(s["sell_volume"], 0.01)
    m += 15 if bsr > 5 else 12 if bsr > 3 else 8 if bsr > 2 else 4 if bsr > 1.5 else 0
    freq = s["trade_count"] / max(s["age"] / 60, 0.5)
    m += 15 if freq > 30 else 10 if freq > 15 else 5 if freq > 8 else 0
    liq = s["liquidity_sol"]
    l = 25 if liq > 20 else 20 if liq > 12 else 12 if liq > 6 else 5
    h = min(20.0, s["holders"] * 1.2)
    e = min(25.0, s["buy_volume"] * 4) if (s["age"] < 90 and s["buy_volume"] > 1.0) else 0
    return Score(min(100.0, m + l + h + e), {"m": m, "l": l, "h": h, "e": e})

@dataclass
class Position:
    id: str; mint: str; entry_price: float; entry_size_sol: float
    token_amount: float; stop_loss_price: float; take_profit_price: float
    trailing_stop_pct: float; highest_price: float; opened_at: datetime
    status: str = "open"

class PaperExecutor:
    def __init__(self, bal):
        self.balance_sol = bal; self.initial_balance = bal
        self.positions: dict[str, Position] = {}; self.closed_trades = []
    def buy(self, mint, size_sol, price):
        if size_sol <= 0 or size_sol > self.balance_sol: return None
        pos = Position(uuid.uuid4().hex[:8], mint, price, size_sol, size_sol / price,
            price * (1 - STOP_LOSS_PCT / 100), price * (1 + TAKE_PROFIT_PCT / 100),
            TRAILING_STOP_PCT / 100, price, datetime.now())
        self.balance_sol -= size_sol; self.positions[mint] = pos; return pos
    def update(self, prices):
        closed = []
        for mint in list(self.positions.keys()):
            price = prices.get(mint)
            if price is None: continue
            pos = self.positions[mint]; pos.highest_price = max(pos.highest_price, price)
            reason = None
            if price <= pos.stop_loss_price: reason = "stop_loss"
            elif price >= pos.take_profit_price: reason = "take_profit"
            elif pos.highest_price > pos.entry_price * 1.15 and price <= pos.highest_price * (1 - pos.trailing_stop_pct):
                reason = "trailing_stop"
            if reason: closed.append(self._close(mint, price, reason))
        return closed
    def emergency_close_all(self, prices):
        for mint in list(self.positions.keys()):
            self._close(mint, prices.get(mint, 1e-8), "emergency")
    def _close(self, mint, price, reason):
        pos = self.positions.pop(mint); proceeds = pos.token_amount * price
        pnl = proceeds - pos.entry_size_sol; self.balance_sol += proceeds
        trade = {"mint": mint, "entry_price": pos.entry_price, "exit_price": price,
            "size_sol": pos.entry_size_sol, "proceeds_sol": proceeds, "pnl_sol": pnl,
            "reason": reason, "opened_at": pos.opened_at.isoformat(),
            "closed_at": datetime.now().isoformat()}
        self.closed_trades.append(trade); return trade
    def get_state(self):
        return {"balance_sol": self.balance_sol, "initial_balance": self.initial_balance,
            "pnl_sol": self.balance_sol - self.initial_balance,
            "positions": [{"mint": p.mint, "entry_price": p.entry_price,
                "size_sol": p.entry_size_sol, "highest_price": p.highest_price,
                "opened_at": p.opened_at.isoformat()} for p in self.positions.values()],
            "closed_trades": len(self.closed_trades), "recent_trades": self.closed_trades[-10:]}

class Bot:
    def __init__(self):
        self.running = self.paused = self.emergency = False
        self.simulator = MarketSimulator(); self.executor = PaperExecutor(INITIAL_BALANCE_SOL)
        self.tokens = {}; self.logs = []; self.buy_count = 0; self._daily_limit_logged = False
    def log(self, msg):
        entry = {"ts": time.time(), "msg": msg}; self.logs.append(entry)
        if len(self.logs) > 300: self.logs = self.logs[-300:]
        print(f"[{time.strftime('%H:%M:%S')}] {msg}")
    def start(self):
        if not self.running:
            self.running = True; self.paused = self.emergency = False
            self._daily_limit_logged = False; self.log("Bot STARTED (paper)")
    def stop(self):
        if self.running: self.running = False; self.log("Bot STOPPED")
    def pause_toggle(self):
        if self.running: self.paused = not self.paused; self.log("PAUSED" if self.paused else "RESUMED")
    def emergency_sell(self):
        self.emergency = True; self.executor.emergency_close_all(self.simulator.get_prices())
        self.log("EMERGENCY: all positions closed"); self.running = False
    def reset_emergency(self):
        self.emergency = False; self.log("Emergency cleared")
    async def run(self):
        while True:
            if not self.running or self.paused or self.emergency:
                await asyncio.sleep(0.5); continue
            try: await self._tick()
            except Exception as e: self.log(f"Error: {e}"); await asyncio.sleep(1)
    async def _tick(self):
        for event in self.simulator.tick(): self._process_event(event)
        for trade in self.executor.update(self.simulator.get_prices()):
            self.log(f"SELL {trade['mint'][:8]} pnl={trade['pnl_sol']:+.4f} ({trade['reason']})")
        await asyncio.sleep(0.1)
    def _process_event(self, event):
        mint = event["mint"]
        if mint not in self.tokens:
            self.tokens[mint] = {"mint": mint, "creator": event["creator"],
                "created_at": event["timestamp"], "age": 0.0, "buy_volume": 0.0,
                "sell_volume": 0.0, "unique_buyers": set(), "trade_count": 0,
                "liquidity_sol": event["liquidity_sol"], "holders": event["holders"]}
        s = self.tokens[mint]
        s["age"] = event["timestamp"] - s["created_at"]
        s["liquidity_sol"] = event["liquidity_sol"]; s["holders"] = event["holders"]
        s["trade_count"] += 1
        if event["side"] == "buy": s["buy_volume"] += event["amount_sol"]; s["unique_buyers"].add(event["trader"])
        else: s["sell_volume"] += event["amount_sol"]
        if mint not in self.executor.positions: self._try_enter(s, event["price"])
    def _try_enter(self, s, price):
        if self.emergency or self.paused or not self.running: return
        if len(self.executor.positions) >= MAX_POSITIONS: return
        pnl = self.executor.balance_sol - self.executor.initial_balance
        if pnl < 0 and (-pnl / self.executor.initial_balance * 100) >= MAX_DAILY_LOSS_PCT:
            if not self._daily_limit_logged:
                self.log("Daily loss limit hit"); self._daily_limit_logged = True
            return
        score = score_token({**s, "unique_buyers": len(s["unique_buyers"])})
        if score.veto or score.total < MIN_SCORE: return
        size = min(self.executor.balance_sol * (RISK_PER_TRADE_PCT / 100), self.executor.balance_sol * 0.5)
        if size < 0.005: return
        pos = self.executor.buy(s["mint"], size, price)
        if pos: self.buy_count += 1; self.log(f"BUY {s['mint'][:8]} {size:.3f} SOL score={score.total:.0f}")
    def get_state(self):
        es = self.executor.get_state(); closed = self.executor.closed_trades
        wins = sum(1 for t in closed if t["pnl_sol"] > 0); total = len(closed)
        wr = (wins / total * 100) if total else 0.0
        pp = (es["pnl_sol"] / es["initial_balance"] * 100) if es["initial_balance"] else 0.0
        return {"running": self.running, "paused": self.paused, "emergency": self.emergency,
            "mode": "PAPER", "balance_sol": es["balance_sol"],
            "initial_balance": es["initial_balance"], "pnl_sol": es["pnl_sol"],
            "pnl_pct": pp, "num_positions": len(es["positions"]),
            "open_positions": es["positions"], "closed_trades": total,
            "win_rate": wr, "recent_trades": es["recent_trades"],
            "tracking_tokens": len(self.tokens), "buy_count": self.buy_count,
            "logs": self.logs[-50:]}

DASHBOARD_HTML = """<!DOCTYPE html>
<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Solana Meme Bot</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:-apple-system,system-ui,sans-serif;background:#0a0e1a;color:#e0e0e0;padding:16px}
.header{display:flex;justify-content:space-between;align-items:center;margin-bottom:20px}
h1{font-size:18px;display:flex;align-items:center;gap:8px}
.mode{font-size:11px;color:#8892a8;font-weight:400}
.status{padding:5px 12px;border-radius:20px;font-size:11px;font-weight:600}
.status.running{background:#14532d;color:#4ade80}
.status.stopped{background:#450a0a;color:#f87171}
.status.paused{background:#422006;color:#facc15}
.status.emergency{background:#7f1d1d;color:#fff}
.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin-bottom:16px}
@media(min-width:600px){.grid{grid-template-columns:repeat(3,1fr)}}
.card{background:#151b2b;border:1px solid #2a3550;border-radius:10px;padding:14px}
.card .label{font-size:10px;color:#8892a8;text-transform:uppercase}
.card .value{font-size:22px;font-weight:700;margin-top:4px}
.value.positive{color:#4ade80}.value.negative{color:#f87171}
.controls{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-bottom:20px}
@media(min-width:600px){.controls{grid-template-columns:repeat(5,1fr)}}
button{padding:12px;border-radius:8px;border:none;font-weight:600;font-size:13px}
.btn-start{background:#22c55e;color:white}.btn-pause{background:#eab308;color:black}
.btn-stop{background:#ef4444;color:white}.btn-emergency{background:#dc2626;color:white}
.btn-reset{background:#64748b;color:white}
.section{margin-bottom:20px}.section h2{font-size:11px;color:#8892a8;margin-bottom:8px;text-transform:uppercase}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{padding:6px 8px;text-align:left;border-bottom:1px solid #1f2940}
th{color:#8892a8;font-size:10px;text-transform:uppercase}
td.mono{font-family:monospace;font-size:11px}
.log{background:#0a0e1a;border:1px solid #1f2940;border-radius:8px;padding:10px;font-family:monospace;font-size:11px;max-height:200px;overflow-y:auto}
.log-line{padding:2px 0}.log-time{color:#6a7088;margin-right:6px}
.empty{color:#6a7088;text-align:center;padding:16px}
</style></head><body>
<div class="header"><h1>🤖 Solana Meme Bot <span class="mode" id="mode">PAPER</span></h1>
<span id="status" class="status stopped">STOPPED</span></div>
<div class="grid">
<div class="card"><div class="label">Balance (SOL)</div><div class="value" id="balance">-</div></div>
<div class="card"><div class="label">Total PnL</div><div class="value" id="pnl">-</div></div>
<div class="card"><div class="label">Win Rate</div><div class="value" id="winrate">-</div></div>
<div class="card"><div class="label">Positions</div><div class="value" id="positions">-</div></div>
<div class="card"><div class="label">Trades</div><div class="value" id="trades">-</div></div>
<div class="card"><div class="label">Tracking</div><div class="value" id="tracking">-</div></div>
</div>
<div class="controls">
<button class="btn-start" onclick="act('start')">▶ START</button>
<button class="btn-pause" onclick="act('pause')">⏸ PAUSE</button>
<button class="btn-stop" onclick="act('stop')">⏹ STOP</button>
<button class="btn-emergency" onclick="act('emergency')">🚨 SELL ALL</button>
<button class="btn-reset" onclick="act('reset')">↺ RESET</button>
</div>
<div class="section"><h2>Open Positions</h2><table>
<thead><tr><th>Mint</th><th>Size</th><th>Entry</th></tr></thead>
<tbody id="pos-body"><tr><td colspan="3" class="empty">No positions</td></tr></tbody>
</table></div>
<div class="section"><h2>Recent Trades</h2><table>
<thead><tr><th>Mint</th><th>PnL</th><th>Why</th></tr></thead>
<tbody id="trade-body"><tr><td colspan="3" class="empty">No trades yet</td></tr></tbody>
</table></div>
<div class="section"><h2>Activity Log</h2><div class="log" id="log"><div class="empty">No activity</div></div></div>
<script>
function connect(){
 const proto=location.protocol==='https:'?'wss://':'ws://';
 const ws=new WebSocket(proto+location.host+'/ws');
 ws.onmessage=e=>render(JSON.parse(e.data));
 ws.onclose=()=>setTimeout(connect,2000);
}
connect();
async function act(a){try{await fetch('/control/'+a,{method:'POST'})}catch(e){}}
function fmt(n,d=4){return(n==null)?'-':Number(n).toFixed(d)}
function render(s){
 const st=document.getElementById('status');
 let label='STOPPED',cls='stopped';
 if(s.emergency){label='EMERGENCY';cls='emergency'}
 else if(s.paused){label='PAUSED';cls='paused'}
 else if(s.running){label='RUNNING';cls='running'}
 st.textContent=label;st.className='status '+cls;
 document.getElementById('mode').textContent=s.mode;
 document.getElementById('balance').textContent=fmt(s.balance_sol);
 const pnl=document.getElementById('pnl');
 pnl.textContent=(s.pnl_sol>=0?'+':'')+fmt(s.pnl_sol);
 pnl.className='value '+(s.pnl_sol>=0?'positive':'negative');
 document.getElementById('winrate').textContent=s.win_rate.toFixed(1)+'%';
 document.getElementById('positions').textContent=s.num_positions;
 document.getElementById('trades').textContent=s.closed_trades;
 document.getElementById('tracking').textContent=s.tracking_tokens;
 const pb=document.getElementById('pos-body');
 pb.innerHTML=s.open_positions.length===0?'<tr><td colspan="3" class="empty">No positions</td></tr>':
  s.open_positions.map(p=>'<tr><td class="mono">'+p.mint.slice(0,8)+'…</td><td>'+fmt(p.size_sol)+'</td><td class="mono">'+p.entry_price.toExponential(1)+'</td></tr>').join('');
 const tb=document.getElementById('trade-body');
 tb.innerHTML=s.recent_trades.length===0?'<tr><td colspan="3" class="empty">No trades yet</td></tr>':
  [...s.recent_trades].reverse().map(t=>'<tr><td class="mono">'+t.mint.slice(0,8)+'…</td><td style="color:'+(t.pnl_sol>=0?'#4ade80':'#f87171')+'">'+(t.pnl_sol>=0?'+':'')+fmt(t.pnl_sol)+'</td><td>'+t.reason+'</td></tr>').join('');
 const le=document.getElementById('log');
 le.innerHTML=s.logs.length===0?'<div class="empty">No activity</div>':
  s.logs.map(l=>'<div class="log-line"><span class="log-time">'+new Date(l.ts*1000).toLocaleTimeString()+'</span>'+l.msg+'</div>').join('');
 le.scrollTop=le.scrollHeight;
}
</script></body></html>"""

IS_CLOUD = "PORT" in os.environ
PORT = int(os.environ["PORT"]) if IS_CLOUD else 8000

bot = Bot()

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(bot.run())
    if AUTO_START: bot.start()
    if not IS_CLOUD:
        def _open():
            time.sleep(1.5)
            try: webbrowser.open(f"http://localhost:{PORT}")
            except Exception: pass
        threading.Thread(target=_open, daemon=True).start()
    yield
    bot.stop(); task.cancel()

app = FastAPI(lifespan=lifespan)

@app.get("/")
async def root(): return HTMLResponse(DASHBOARD_HTML)

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.send_json(bot.get_state())
            await asyncio.sleep(1)
    except WebSocketDisconnect: pass

@app.post("/control/start")
async def c_start(): bot.start(); return {"ok": True}
@app.post("/control/stop")
async def c_stop(): bot.stop(); return {"ok": True}
@app.post("/control/pause")
async def c_pause(): bot.pause_toggle(); return {"ok": True}
@app.post("/control/emergency")
async def c_emergency(): bot.emergency_sell(); return {"ok": True}
@app.post("/control/reset")
async def c_reset(): bot.reset_emergency(); return {"ok": True}
@app.get("/health")
async def health(): return {"status": "ok"}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="warning")