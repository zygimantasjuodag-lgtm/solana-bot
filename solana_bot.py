#!/usr/bin/env python3
"""
Solana Meme Bot — Complete Single-File App
- Paper mode (default): simulated market, SOL + USD dashboard
- Live mode: Jupiter Swap API + DexScreener + Solana RPC + dedicated wallet
"""
import sys, os, json, time, uuid, base64, random, asyncio
import threading, webbrowser, subprocess, urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from contextlib import asynccontextmanager

# ================= AUTO-INSTALL DEPS =================
def _ensure_deps():
    pkgs = []
    for pkg, mod in (
        ("fastapi==0.115.0", "fastapi"),
        ("uvicorn[standard]==0.30.6", "uvicorn"),
        ("httpx==0.27.2", "httpx"),
        ("solders", "solders"),
    ):
        try:
            __import__(mod)
        except ImportError:
            pkgs.append(pkg)
    if pkgs:
        print(f"Installing: {pkgs}")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "--quiet", *pkgs])

_ensure_deps()

import httpx
from solders.keypair import Keypair
from solders.transaction import VersionedTransaction
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import uvicorn

# ================= CONFIG =================
TRADING_MODE = os.getenv("TRADING_MODE", "paper").lower().strip()
LIVE = TRADING_MODE == "live"
LIVE_AUTH = os.getenv("LIVE_TRADING_AUTHORIZED", "false").lower().strip() == "true"
RPC_URL = os.getenv("SOLANA_RPC_URL", "").strip()
PRIVATE_KEY = os.getenv("TRADING_WALLET_PRIVATE_KEY", "").strip()

INITIAL_BALANCE_SOL = float(os.getenv("INITIAL_BALANCE_SOL", "10.0"))
RISK_PER_TRADE_PCT = float(os.getenv("RISK_PER_TRADE_PCT", "1.0"))
MAX_DAILY_LOSS_PCT = float(os.getenv("MAX_DAILY_LOSS_PCT", "3.0"))
MAX_PORTFOLIO_EXPOSURE_PCT = float(os.getenv("MAX_PORTFOLIO_EXPOSURE_PCT", "20.0"))
MAX_POSITIONS = int(os.getenv("MAX_POSITIONS", "5"))
MIN_SCORE = float(os.getenv("MIN_SCORE", "70.0"))
STOP_LOSS_PCT = float(os.getenv("STOP_LOSS_PCT", "15.0"))
TAKE_PROFIT_PCT = float(os.getenv("TAKE_PROFIT_PCT", "40.0"))
TRAILING_STOP_PCT = float(os.getenv("TRAILING_STOP_PCT", "10.0"))

DEFAULT_SOL_USD = 150.0
JUP_BASE = os.getenv("JUPITER_API_BASE", "https://lite-api.jup.ag/swap/v1")
SOL_MINT = "So11111111111111111111111111111111111111112"
AUTO_START = os.getenv("AUTO_START", "true").lower().strip() == "true"
LIVE_SCAN_INTERVAL = float(os.getenv("LIVE_SCAN_INTERVAL", "12"))
LIVE_POLL_INTERVAL = float(os.getenv("LIVE_POLL_INTERVAL", "5"))
SLIPPAGE_BPS = int(os.getenv("SLIPPAGE_BPS", "1500"))

# ================= SHARED =================
@dataclass
class Score:
    total: float
    components: dict
    veto: str | None = None

# ================= PAPER MODE SIMULATOR =================
BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

def _rand_mint():
    return "".join(random.choices(BASE58, k=44))

@dataclass
class SimToken:
    mint: str
    creator: str
    created_at: float
    outcome: str
    price: float
    liquidity_sol: float
    peak_price: float = 0.0
    holders: set = field(default_factory=set)
    buy_volume: float = 0.0
    sell_volume: float = 0.0
    trade_count: int = 0
    age: float = 0.0

class MarketSimulator:
    def __init__(self):
        self.tokens = {}
        self.last_launch = time.time()
        self.next_launch = random.uniform(1.5, 3.0)

    def tick(self):
        now = time.time()
        events = []
        if now - self.last_launch > self.next_launch:
            self._launch_token(now)
            self.last_launch = now
            self.next_launch = random.uniform(1.5, 3.0)
        for token in list(self.tokens.values()):
            if now - token.created_at > 600:
                del self.tokens[token.mint]
                continue
            token.age += 0.1
            self._update_price(token)
            if random.random() < self._trade_prob(token):
                events.append(self._emit_trade(token, now))
        return events

    def _launch_token(self, now):
        outcome = random.choices(["pump", "flap", "rug"], weights=[8, 22, 70])[0]
        token = SimToken(
            _rand_mint(), _rand_mint(), now, outcome,
            random.uniform(1e-7, 5e-6), random.uniform(3, 25),
        )
        self.tokens[token.mint] = token
        for _ in range(random.randint(1, 3)):
            w = _rand_mint()
            size = random.uniform(0.5, 3.0)
            token.holders.add(w)
            token.buy_volume += size
            token.trade_count += 1

    def _update_price(self, token):
        if token.outcome == "pump":
            if token.age < 60:
                token.price *= 1.008
            elif token.age < 240:
                token.price *= 1.002
            else:
                token.price *= 0.995
        elif token.outcome == "flap":
            token.price *= 1 + random.uniform(-0.015, 0.018)
        else:
            if token.age < 90:
                token.price *= 1 + random.uniform(-0.008, 0.015)
            elif token.age < 110:
                token.price *= 0.90
            else:
                token.price *= 0.97
        token.price = max(token.price, 1e-12)
        token.peak_price = max(token.peak_price, token.price)

    def _trade_prob(self, token):
        if token.outcome == "pump":
            return min(0.4, 0.05 + token.age / 300)
        if token.outcome == "flap":
            return 0.15
        return max(0.02, 0.25 - token.age / 200)

    def _emit_trade(self, token, now):
        if token.outcome == "pump":
            buy_prob = 0.72
        elif token.outcome == "flap":
            buy_prob = 0.55
        else:
            buy_prob = 0.4 if token.age < 90 else 0.15
        is_buy = random.random() < buy_prob
        size = random.uniform(0.05, 2.0)
        if token.holders and random.random() < 0.4:
            trader = random.choice(list(token.holders))
        else:
            trader = _rand_mint()
        token.holders.add(trader)
        token.trade_count += 1
        if is_buy:
            token.buy_volume += size
            token.liquidity_sol += size * 0.3
        else:
            token.sell_volume += size
            token.liquidity_sol = max(0.5, token.liquidity_sol - size * 0.3)
        return {
            "mint": token.mint, "creator": token.creator,
            "side": "buy" if is_buy else "sell",
            "amount_sol": size, "trader": trader,
            "price": token.price, "timestamp": now,
            "liquidity_sol": token.liquidity_sol,
            "holders": len(token.holders),
        }

    def get_prices(self):
        return {m: t.price for m, t in self.tokens.items()}

def score_token(s):
    if s["age"] < 15:
        return Score(0, {}, "too_new")
    if s["unique_buyers"] < 3:
        return Score(0, {}, "few_buyers")
    if s["liquidity_sol"] < 3.0:
        return Score(0, {}, "low_liquidity")
    if s["buy_volume"] < 0.4:
        return Score(0, {}, "low_volume")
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
    id: str
    mint: str
    entry_price: float
    entry_size_sol: float
    token_amount: float
    stop_loss_price: float
    take_profit_price: float
    trailing_stop_pct: float
    highest_price: float
    opened_at: datetime
    status: str = "open"

class PaperExecutor:
    def __init__(self, bal):
        self.balance_sol = bal
        self.initial_balance = bal
        self.positions = {}
        self.closed_trades = []

    def buy(self, mint, size_sol, price):
        if size_sol <= 0 or size_sol > self.balance_sol:
            return None
        pos = Position(
            uuid.uuid4().hex[:8], mint, price, size_sol, size_sol / price,
            price * (1 - STOP_LOSS_PCT / 100),
            price * (1 + TAKE_PROFIT_PCT / 100),
            TRAILING_STOP_PCT / 100, price, datetime.now(),
        )
        self.balance_sol -= size_sol
        self.positions[mint] = pos
        return pos

    def update(self, prices):
        closed = []
        for mint in list(self.positions.keys()):
            price = prices.get(mint)
            if price is None:
                continue
            pos = self.positions[mint]
            pos.highest_price = max(pos.highest_price, price)
            reason = None
            if price <= pos.stop_loss_price:
                reason = "stop_loss"
            elif price >= pos.take_profit_price:
                reason = "take_profit"
            elif pos.highest_price > pos.entry_price * 1.15 and price <= pos.highest_price * (1 - pos.trailing_stop_pct):
                reason = "trailing_stop"
            if reason:
                closed.append(self._close(mint, price, reason))
        return closed

    def emergency_close_all(self, prices):
        for mint in list(self.positions.keys()):
            self._close(mint, prices.get(mint, 1e-8), "emergency")

    def _close(self, mint, price, reason):
        pos = self.positions.pop(mint)
        proceeds = pos.token_amount * price
        pnl = proceeds - pos.entry_size_sol
        self.balance_sol += proceeds
        trade = {
            "mint": mint, "symbol": "",
            "entry_price": pos.entry_price, "exit_price": price,
            "size_sol": pos.entry_size_sol, "proceeds_sol": proceeds,
            "pnl_sol": pnl, "reason": reason,
            "opened_at": pos.opened_at.isoformat(),
            "closed_at": datetime.now().isoformat(),
        }
        self.closed_trades.append(trade)
        return trade

    def get_state(self):
        return {
            "balance_sol": self.balance_sol,
            "initial_balance": self.initial_balance,
            "pnl_sol": self.balance_sol - self.initial_balance,
            "positions": [
                {
                    "mint": p.mint, "symbol": "",
                    "entry_price": p.entry_price,
                    "size_sol": p.entry_size_sol,
                    "highest_price": p.highest_price,
                    "opened_at": p.opened_at.isoformat(),
                }
                for p in self.positions.values()
            ],
            "closed_trades": len(self.closed_trades),
            "recent_trades": self.closed_trades[-10:],
        }

# ================= LIVE RPC / JUPITER / DEXSCREENER =================
class SolanaRPC:
    def __init__(self, url):
        self.url = url
        self.client = httpx.AsyncClient(timeout=30.0)
        self._id = 0

    async def call(self, method, params):
        self._id += 1
        payload = {"jsonrpc": "2.0", "id": self._id, "method": method, "params": params}
        r = await self.client.post(self.url, json=payload)
        r.raise_for_status()
        data = r.json()
        if "error" in data:
            raise RuntimeError(f"RPC {method} error: {data['error']}")
        return data.get("result")

    async def get_sol_balance(self, pubkey):
        res = await self.call("getBalance", [pubkey])
        return res["value"] / 1e9

    async def get_token_balance_raw(self, owner, mint):
        res = await self.call(
            "getTokenAccountsByOwner",
            [owner, {"mint": mint}, {"encoding": "jsonParsed"}],
        )
        total = 0
        for acc in res.get("value", []):
            try:
                amt = acc["account"]["data"]["parsed"]["info"]["tokenAmount"]["amount"]
                total += int(amt)
            except Exception:
                continue
        return total

    async def send_raw_tx(self, signed_tx_bytes):
        b64 = base64.b64encode(signed_tx_bytes).decode()
        return await self.call(
            "sendTransaction",
            [b64, {"encoding": "base64", "skipPreflight": False, "maxRetries": 3}],
        )

    async def confirm_sig(self, sig, timeout=35):
        start = time.time()
        while time.time() - start < timeout:
            try:
                res = await self.call(
                    "getSignatureStatuses",
                    [[sig], {"searchTransactionHistory": False}],
                )
                vals = res.get("value", [])
                if vals and vals[0] is not None:
                    v = vals[0]
                    if v.get("err") is not None:
                        raise RuntimeError(f"Transaction failed: {v['err']}")
                    if v.get("confirmationStatus") in ("confirmed", "finalized"):
                        return True
            except Exception as e:
                if "Transaction failed" in str(e):
                    raise
            await asyncio.sleep(1.0)
        raise TimeoutError(f"Transaction not confirmed: {sig}")

class JupiterSwap:
    def __init__(self, rpc, keypair):
        self.rpc = rpc
        self.keypair = keypair
        self.pubkey = str(keypair.pubkey())
        self.client = httpx.AsyncClient(timeout=30.0)

    async def quote(self, input_mint, output_mint, amount_raw, slippage_bps):
        params = {
            "inputMint": input_mint,
            "outputMint": output_mint,
            "amount": str(int(amount_raw)),
            "slippageBps": int(slippage_bps),
        }
        r = await self.client.get(f"{JUP_BASE}/quote", params=params)
        if r.status_code != 200:
            raise RuntimeError(f"Jupiter quote {r.status_code}: {r.text[:160]}")
        q = r.json()
        if "outAmount" not in q:
            raise RuntimeError(f"Jupiter quote invalid: {q}")
        return q

    async def swap(self, input_mint, output_mint, amount_raw, slippage_bps=1500):
        q = await self.quote(input_mint, output_mint, amount_raw, slippage_bps)
        payload = {
            "quoteResponse": q,
            "userPublicKey": self.pubkey,
            "wrapAndUnwrapSol": True,
            "dynamicComputeUnitLimit": True,
            "prioritizationFeeLamports": "auto",
        }
        r = await self.client.post(f"{JUP_BASE}/swap", json=payload)
        if r.status_code != 200:
            raise RuntimeError(f"Jupiter swap {r.status_code}: {r.text[:160]}")
        data = r.json()
        tx_b64 = data.get("swapTransaction")
        if not tx_b64:
            raise RuntimeError(f"No swapTransaction: {str(data)[:160]}")
        raw_tx = VersionedTransaction.from_bytes(base64.b64decode(tx_b64))
        signed_tx = VersionedTransaction(raw_tx.message, [self.keypair])
        sig = await self.rpc.send_raw_tx(bytes(signed_tx))
        await self.rpc.confirm_sig(sig)
        return str(sig), q

class DexScreener:
    def __init__(self):
        self.client = httpx.AsyncClient(timeout=15.0)

    async def search_pairs(self, query="pumpswap"):
        r = await self.client.get(
            "https://api.dexscreener.com/latest/dex/search",
            params={"q": query},
        )
        if r.status_code != 200:
            return []
        return r.json().get("pairs", []) or []

    async def token_price_usd(self, mint):
        r = await self.client.get(f"https://api.dexscreener.com/latest/dex/tokens/{mint}")
        if r.status_code != 200:
            return None
        pairs = [p for p in r.json().get("pairs", []) if p.get("chainId") == "solana"]
        if not pairs:
            return None
        pairs.sort(key=lambda p: (p.get("liquidity") or {}).get("usd", 0) or 0, reverse=True)
        try:
            return float(pairs[0]["priceUsd"])
        except Exception:
            return None

def score_real_pair(pair, sol_price_usd):
    created_ms = pair.get("pairCreatedAt")
    now_ms = time.time() * 1000
    age = (now_ms - created_ms) / 1000 if created_ms else 3600.0
    liq_usd = float((pair.get("liquidity") or {}).get("usd") or 0)
    vol_m5 = float((pair.get("volume") or {}).get("m5") or 0)
    txns_m5 = (pair.get("txns") or {}).get("m5") or {}
    buys = int(txns_m5.get("buys") or 0)
    sells = int(txns_m5.get("sells") or 0)
    price_change_m5 = float((pair.get("priceChange") or {}).get("m5") or 0)
    liq_sol = liq_usd / max(sol_price_usd, 1)

    if age < 10:
        return Score(0, {}, "too_new")
    if liq_sol < 1.0:
        return Score(0, {}, "low_liquidity")
    if vol_m5 < 50:
        return Score(0, {}, "low_volume")
    if buys < 3:
        return Score(0, {}, "few_buys")

    m = 0
    bsr = buys / max(sells, 1)
    if bsr > 5:
        m += 15
    elif bsr > 3:
        m += 12
    elif bsr > 2:
        m += 8
    elif bsr > 1.5:
        m += 4

    tcount = buys + sells
    if tcount > 50:
        m += 15
    elif tcount > 25:
        m += 10
    elif tcount > 10:
        m += 5

    if price_change_m5 > 20:
        m += 5
    elif price_change_m5 > 5:
        m += 3

    if liq_sol > 50:
        l = 25
    elif liq_sol > 20:
        l = 20
    elif liq_sol > 8:
        l = 14
    elif liq_sol > 3:
        l = 8
    else:
        l = 4

    h = min(20.0, buys * 0.8)
    e = min(25.0, (vol_m5 / max(sol_price_usd, 1)) * 2) if (age < 3600 and vol_m5 > 200) else 0
    total = min(100.0, m + l + h + e)
    return Score(total, {"m": m, "l": l, "h": h, "e": e})

# ================= BOT =================
class Bot:
    def __init__(self):
        self.running = False
        self.paused = False
        self.emergency = False
        self.logs = []
        self.sol_price_usd = DEFAULT_SOL_USD
        self.day_key = datetime.now(timezone.utc).date().isoformat()
        self._live_daily_limit_logged = False
        self._paper_daily_limit_logged = False
        self.wallet_address = ""

        if LIVE:
            self._init_live()
        else:
            self.simulator = MarketSimulator()
            self.executor = PaperExecutor(INITIAL_BALANCE_SOL)
            self.tokens = {}
            self.buy_count = 0
            self.session_start_balance_sol = INITIAL_BALANCE_SOL
            self.day_start_balance_sol = INITIAL_BALANCE_SOL

    def _init_live(self):
        if not LIVE_AUTH:
            raise RuntimeError("Set LIVE_TRADING_AUTHORIZED=true to allow live trading")
        if not RPC_URL:
            raise RuntimeError("Missing SOLANA_RPC_URL")
        if not PRIVATE_KEY:
            raise RuntimeError("Missing TRADING_WALLET_PRIVATE_KEY")

        pk = PRIVATE_KEY.strip()
        try:
            if pk.startswith("["):
                self.keypair = Keypair.from_bytes(bytes(json.loads(pk)))
            else:
                self.keypair = Keypair.from_base58_string(pk)
        except Exception as e:
            raise RuntimeError(f"Invalid TRADING_WALLET_PRIVATE_KEY: {e}")

        self.wallet_address = str(self.keypair.pubkey())
        self.rpc = SolanaRPC(RPC_URL)
        self.jup = JupiterSwap(self.rpc, self.keypair)
        self.dex = DexScreener()
        self.live_positions = {}
        self.live_closed = []
        self.cooldown_until = {}
        self.pending_mints = set()
        self.last_scan = 0.0
        self.last_balance_fetch = 0.0
        self.last_candidate_count = 0
        self.live_buy_count = 0
        self.live_balance_sol = 0.0
        self.session_start_balance_sol = 0.0
        self.day_start_balance_sol = 0.0

    def log(self, msg):
        entry = {"ts": time.time(), "msg": msg}
        self.logs.append(entry)
        if len(self.logs) > 300:
            self.logs = self.logs[-300:]
        print(f"[{time.strftime('%H:%M:%S')}] {msg}")

    def start(self):
        if not self.running:
            self.running = True
            self.paused = False
            self.emergency = False
            self._live_daily_limit_logged = False
            self._paper_daily_limit_logged = False
            self.log(f"Bot STARTED ({'LIVE' if LIVE else 'PAPER'})")

    def stop(self):
        if self.running:
            self.running = False
            self.log("Bot STOPPED")

    def pause_toggle(self):
        if self.running:
            self.paused = not self.paused
            self.log("PAUSED" if self.paused else "RESUMED")

    async def emergency_sell(self):
        self.emergency = True
        if LIVE:
            self.log("EMERGENCY: selling all live positions...")
            for mint in list(self.live_positions.keys()):
                await self._live_sell(mint, "emergency")
            self.log("EMERGENCY: done")
        else:
            self.executor.emergency_close_all(self.simulator.get_prices())
            self.log("EMERGENCY: all paper positions closed")
        self.running = False

    def reset_emergency(self):
        self.emergency = False
        self.log("Emergency cleared")

    def _fetch_sol_price_sync(self):
        endpoints = [
            ("https://api.coinbase.com/v2/prices/SOL-USD/spot",
             lambda d: float(d["data"]["amount"])),
            ("https://api.binance.com/api/v3/ticker/price?symbol=SOLUSDT",
             lambda d: float(d["price"])),
        ]
        for url, parse in endpoints:
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "solana-bot/1.0"})
                with urllib.request.urlopen(req, timeout=5) as r:
                    return parse(json.loads(r.read().decode()))
            except Exception:
                continue
        return None

    async def price_loop(self):
        while True:
            try:
                p = await asyncio.to_thread(self._fetch_sol_price_sync)
                if p and 10 < p < 5000:
                    self.sol_price_usd = p
            except Exception:
                pass
            await asyncio.sleep(60)

    async def _init_live_async(self):
        try:
            bal = await self.rpc.get_sol_balance(self.wallet_address)
            self.live_balance_sol = bal
            self.session_start_balance_sol = bal
            self.day_start_balance_sol = bal
            self.log(f"LIVE wallet {self.wallet_address} balance={bal:.4f} SOL")
        except Exception as e:
            self.log(f"LIVE init RPC error: {e}")

    async def run(self):
        asyncio.create_task(self.price_loop())
        if LIVE:
            await self._init_live_async()
        while True:
            if not self.running or self.paused or self.emergency:
                await asyncio.sleep(0.5)
                continue
            try:
                if LIVE:
                    await self._tick_live()
                    await asyncio.sleep(LIVE_POLL_INTERVAL)
                else:
                    await self._tick_paper()
                    await asyncio.sleep(0.1)
            except Exception as e:
                self.log(f"Error: {e}")
                await asyncio.sleep(2.0)

    # ---------- PAPER TICK ----------
    async def _tick_paper(self):
        for event in self.simulator.tick():
            self._process_event(event)
        for trade in self.executor.update(self.simulator.get_prices()):
            self.log(
                f"SELL {trade['mint'][:8]} "
                f"pnl={trade['pnl_sol']:+.4f} SOL (${trade['pnl_sol']*self.sol_price_usd:+.2f}) "
                f"({trade['reason']})"
            )

    def _process_event(self, event):
        mint = event["mint"]
        if mint not in self.tokens:
            self.tokens[mint] = {
                "mint": mint, "creator": event["creator"],
                "created_at": event["timestamp"], "age": 0.0,
                "buy_volume": 0.0, "sell_volume": 0.0,
                "unique_buyers": set(), "trade_count": 0,
                "liquidity_sol": event["liquidity_sol"],
                "holders": event["holders"],
            }
        s = self.tokens[mint]
        s["age"] = event["timestamp"] - s["created_at"]
        s["liquidity_sol"] = event["liquidity_sol"]
        s["holders"] = event["holders"]
        s["trade_count"] += 1
        if event["side"] == "buy":
            s["buy_volume"] += event["amount_sol"]
            s["unique_buyers"].add(event["trader"])
        else:
            s["sell_volume"] += event["amount_sol"]
        if mint not in self.executor.positions:
            self._try_enter(s, event["price"])

    def _try_enter(self, s, price):
        if self.emergency or self.paused or not self.running:
            return
        if len(self.executor.positions) >= MAX_POSITIONS:
            return
        pnl = self.executor.balance_sol - self.executor.initial_balance
        if pnl < 0 and (-pnl / self.executor.initial_balance * 100) >= MAX_DAILY_LOSS_PCT:
            if not self._paper_daily_limit_logged:
                self.log("Daily loss limit hit")
                self._paper_daily_limit_logged = True
            return
        score = score_token({**s, "unique_buyers": len(s["unique_buyers"])})
        if score.veto or score.total < MIN_SCORE:
            return
        size = min(self.executor.balance_sol * (RISK_PER_TRADE_PCT / 100),
                   self.executor.balance_sol * 0.5)
        if size < 0.005:
            return
        pos = self.executor.buy(s["mint"], size, price)
        if pos:
            self.buy_count += 1
            self.log(f"BUY {s['mint'][:8]} {size:.3f} SOL (${size*self.sol_price_usd:.2f}) score={score.total:.0f}")

    # ---------- LIVE TICK ----------
    async def _tick_live(self):
        now = time.time()
        if now - self.last_balance_fetch >= 5:
            try:
                self.live_balance_sol = await self.rpc.get_sol_balance(self.wallet_address)
            except Exception as e:
                self.log(f"Balance fetch error: {e}")
            self.last_balance_fetch = now

        today = datetime.now(timezone.utc).date().isoformat()
        if today != self.day_key:
            self.day_key = today
            self.day_start_balance_sol = self.live_balance_sol
            self._live_daily_limit_logged = False

        # Manage open positions
        for mint in list(self.live_positions.keys()):
            pos = self.live_positions[mint]
            if now - pos.get("last_sell_attempt", 0) < 6:
                continue
            try:
                price_usd = await self.dex.token_price_usd(mint)
                if not price_usd or price_usd <= 0:
                    continue
                price_sol = price_usd / max(self.sol_price_usd, 1)
                pos["current_price_sol"] = price_sol
                if price_sol > pos["highest_price_sol"]:
                    pos["highest_price_sol"] = price_sol
                reason = None
                if price_sol <= pos["stop_loss_sol"]:
                    reason = "stop_loss"
                elif price_sol >= pos["take_profit_sol"]:
                    reason = "take_profit"
                elif pos["highest_price_sol"] > pos["entry_price_sol"] * 1.15:
                    trailing = pos["highest_price_sol"] * (1 - TRAILING_STOP_PCT / 100)
                    if price_sol <= trailing:
                        reason = "trailing_stop"
                if reason:
                    pos["last_sell_attempt"] = now
                    await self._live_sell(mint, reason)
            except Exception as e:
                self.log(f"Position {mint[:6]} error: {e}")

        # Scan for new candidates
        if now - self.last_scan >= LIVE_SCAN_INTERVAL and len(self.live_positions) < MAX_POSITIONS:
            self.last_scan = now
            await self._live_scan()

    async def _live_scan(self):
        if self.emergency or self.paused or not self.running:
            return
        pairs = []
        try:
            pairs = await self.dex.search_pairs("pumpswap")
            if len(pairs) < 5:
                pairs.extend(await self.dex.search_pairs("pump"))
        except Exception as e:
            self.log(f"Scanner error: {e}")
            return

        seen = set()
        cands = []
        for p in pairs:
            if p.get("chainId") != "solana":
                continue
            base = p.get("baseToken") or {}
            mint = base.get("address")
            if not mint or mint in seen or mint == SOL_MINT:
                continue
            if mint in self.live_positions or mint in self.pending_mints:
                continue
            if self.cooldown_until.get(mint, 0) > time.time():
                continue
            try:
                price_usd = float(p.get("priceUsd") or 0)
            except Exception:
                price_usd = 0.0
            if price_usd <= 0:
                continue
            seen.add(mint)
            cands.append(p)

        self.last_candidate_count = len(seen)
        cands.sort(key=lambda p: float((p.get("volume") or {}).get("m5") or 0), reverse=True)

        for p in cands[:25]:
            if len(self.live_positions) >= MAX_POSITIONS:
                break
            if self.emergency or self.paused or not self.running:
                return
            if self.day_start_balance_sol > 0:
                loss_pct = (self.day_start_balance_sol - self.live_balance_sol) / self.day_start_balance_sol * 100
                if loss_pct >= MAX_DAILY_LOSS_PCT:
                    if not self._live_daily_limit_logged:
                        self.log(f"Daily loss limit hit ({loss_pct:.1f}%)")
                        self._live_daily_limit_logged = True
                    return
            score = score_real_pair(p, self.sol_price_usd)
            if score.veto or score.total < MIN_SCORE:
                continue

            mint = p["baseToken"]["address"]
            exposure = sum(pos["size_sol"] for pos in self.live_positions.values())
            max_exp = self.live_balance_sol * (MAX_PORTFOLIO_EXPOSURE_PCT / 100)
            remaining_exp = max_exp - exposure
            if remaining_exp <= 0:
                continue

            size = self.live_balance_sol * (RISK_PER_TRADE_PCT / 100)
            size = min(size, self.live_balance_sol * 0.5, remaining_exp)
            if size < 0.002:
                self.log("Balance too low (need >= 0.002 SOL per trade)")
                return

            self.pending_mints.add(mint)
            try:
                await self._live_buy(mint, p, score, size)
            finally:
                self.pending_mints.discard(mint)

    async def _live_buy(self, mint, pair, score, size_sol):
        lamports = int(size_sol * 1e9)
        price_usd = float(pair.get("priceUsd") or 0)
        entry_price_sol = price_usd / max(self.sol_price_usd, 1)
        sym = (pair.get("baseToken") or {}).get("symbol") or "?"
        try:
            sig, quote = await self.jup.swap(SOL_MINT, mint, lamports, slippage_bps=SLIPPAGE_BPS)
        except Exception as e:
            self.cooldown_until[mint] = time.time() + 120
            self.log(f"LIVE BUY FAIL {mint[:6]}: {str(e)[:140]}")
            return

        try:
            token_raw = await self.rpc.get_token_balance_raw(self.wallet_address, mint)
        except Exception:
            token_raw = int(quote.get("outAmount") or 0)
        if token_raw <= 0:
            self.log(f"LIVE BUY WARNING {mint[:6]} token balance 0 after tx {sig}")
            return

        pos = {
            "mint": mint,
            "symbol": sym,
            "entry_price_sol": entry_price_sol,
            "current_price_sol": entry_price_sol,
            "size_sol": size_sol,
            "token_raw": token_raw,
            "stop_loss_sol": entry_price_sol * (1 - STOP_LOSS_PCT / 100),
            "take_profit_sol": entry_price_sol * (1 + TAKE_PROFIT_PCT / 100),
            "highest_price_sol": entry_price_sol,
            "opened_at": datetime.now().isoformat(),
            "tx_buy": sig,
            "score": score.total,
            "last_sell_attempt": 0,
        }
        self.live_positions[mint] = pos
        self.live_buy_count += 1
        self.live_balance_sol = max(0.0, self.live_balance_sol - size_sol)
        self.log(
            f"LIVE BUY {sym} {mint[:6]} {size_sol:.4f} SOL "
            f"score={score.total:.0f} tx=https://solscan.io/tx/{sig}"
        )

    async def _live_sell(self, mint, reason):
        pos = self.live_positions.get(mint)
        if not pos:
            return
        try:
            token_raw = await self.rpc.get_token_balance_raw(self.wallet_address, mint)
        except Exception as e:
            self.log(f"LIVE SELL balance err {mint[:6]}: {e}")
            return
        if token_raw <= 0:
            self.log(f"LIVE SELL {mint[:6]} no tokens left; closing record")
            self._record_live_close(pos, 0.0, reason, None)
            self.live_positions.pop(mint, None)
            return

        sig = None
        quote = None
        try:
            sig, quote = await self.jup.swap(mint, SOL_MINT, token_raw, slippage_bps=SLIPPAGE_BPS)
        except Exception:
            try:
                sig, quote = await self.jup.swap(mint, SOL_MINT, int(token_raw * 0.99), slippage_bps=2000)
            except Exception as e2:
                pos["last_sell_attempt"] = time.time()
                self.log(f"LIVE SELL FAIL {mint[:6]}: {str(e2)[:140]}")
                return

        out_sol = int(quote.get("outAmount") or 0) / 1e9
        self.live_balance_sol += out_sol
        self._record_live_close(pos, out_sol, reason, sig)
        self.live_positions.pop(mint, None)
        self.log(
            f"LIVE SELL {pos['symbol']} {mint[:6]} "
            f"pnl={out_sol - pos['size_sol']:+.4f} SOL ({reason}) "
            f"tx=https://solscan.io/tx/{sig}"
        )

    def _record_live_close(self, pos, out_sol, reason, sig):
        pnl = out_sol - pos["size_sol"]
        trade = {
            "mint": pos["mint"],
            "symbol": pos["symbol"],
            "entry_price": pos["entry_price_sol"],
            "exit_price": None,
            "size_sol": pos["size_sol"],
            "proceeds_sol": out_sol,
            "pnl_sol": pnl,
            "reason": reason,
            "tx_buy": pos.get("tx_buy"),
            "tx_sell": sig,
            "opened_at": pos["opened_at"],
            "closed_at": datetime.now().isoformat(),
        }
        self.live_closed.append(trade)

    # ---------- DASHBOARD STATE ----------
    def get_state(self):
        sol_usd = self.sol_price_usd

        if LIVE:
            balance_sol = self.live_balance_sol
            initial_bal = (
                self.session_start_balance_sol
                if self.session_start_balance_sol > 0
                else max(balance_sol, 0.0001)
            )
            pos_list = []
            pos_value_total = 0.0
            for p in self.live_positions.values():
                cur = p.get("current_price_sol", p["entry_price_sol"])
                ratio = (cur / p["entry_price_sol"]) if p["entry_price_sol"] > 0 else 1.0
                est_val_sol = p["size_sol"] * ratio
                pos_value_total += est_val_sol
                pos_list.append({
                    "mint": p["mint"],
                    "symbol": p.get("symbol", ""),
                    "entry_price": p["entry_price_sol"],
                    "size_sol": p["size_sol"],
                    "size_usd": p["size_sol"] * sol_usd,
                    "highest_price": p["highest_price_sol"],
                    "opened_at": p["opened_at"],
                })
            equity_sol = balance_sol + pos_value_total
            pnl_sol = equity_sol - initial_bal
            pnl_pct = (pnl_sol / initial_bal * 100) if initial_bal > 0 else 0.0
            closed = self.live_closed
            total = len(closed)
            wins = sum(1 for t in closed if t["pnl_sol"] > 0)
            win_rate = (wins / total * 100) if total else 0.0
            recent = [
                {
                    **t,
                    "size_usd": t["size_sol"] * sol_usd,
                    "pnl_usd": t["pnl_sol"] * sol_usd,
                }
                for t in closed[-10:]
            ]
            return {
                "running": self.running,
                "paused": self.paused,
                "emergency": self.emergency,
                "mode": "LIVE",
                "wallet": self.wallet_address,
                "sol_price_usd": sol_usd,
                "balance_sol": balance_sol,
                "balance_usd": balance_sol * sol_usd,
                "initial_balance": initial_bal,
                "initial_balance_usd": initial_bal * sol_usd,
                "pnl_sol": pnl_sol,
                "pnl_usd": pnl_sol * sol_usd,
                "pnl_pct": pnl_pct,
                "num_positions": len(pos_list),
                "open_positions": pos_list,
                "closed_trades": total,
                "win_rate": win_rate,
                "recent_trades": recent,
                "tracking_tokens": self.last_candidate_count,
                "buy_count": self.live_buy_count,
                "logs": self.logs[-50:],
            }

        # PAPER MODE STATE
        es = self.executor.get_state()
        closed = self.executor.closed_trades
        wins = sum(1 for t in closed if t["pnl_sol"] > 0)
        total = len(closed)
        wr = (wins / total * 100) if total else 0.0
        pnl_sol = es["pnl_sol"]
        pp = (pnl_sol / es["initial_balance"] * 100) if es["initial_balance"] else 0.0
        open_positions = [
            {**p, "size_usd": p["size_sol"] * sol_usd}
            for p in es["positions"]
        ]
        recent_trades = [
            {**t, "size_usd": t["size_sol"] * sol_usd, "pnl_usd": t["pnl_sol"] * sol_usd}
            for t in es["recent_trades"]
        ]
        return {
            "running": self.running,
            "paused": self.paused,
            "emergency": self.emergency,
            "mode": "PAPER",
            "wallet": "",
            "sol_price_usd": sol_usd,
            "balance_sol": es["balance_sol"],
            "balance_usd": es["balance_sol"] * sol_usd,
            "initial_balance": es["initial_balance"],
            "initial_balance_usd": es["initial_balance"] * sol_usd,
            "pnl_sol": pnl_sol,
            "pnl_usd": pnl_sol * sol_usd,
            "pnl_pct": pp,
            "num_positions": len(open_positions),
            "open_positions": open_positions,
            "closed_trades": total,
            "win_rate": wr,
            "recent_trades": recent_trades,
            "tracking_tokens": len(self.tokens),
            "buy_count": self.buy_count,
            "logs": self.logs[-50:],
        }

# ================= DASHBOARD HTML =================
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
.card .value{font-size:20px;font-weight:700;margin-top:4px}
.card .sub{font-size:12px;color:#8892a8;margin-top:2px;font-variant-numeric:tabular-nums}
.sub.positive{color:#4ade80}.sub.negative{color:#f87171}
.value.positive{color:#4ade80}.value.negative{color:#f87171}
.controls{display:grid;grid-template-columns:repeat(2,1fr);gap:8px;margin-bottom:20px}
@media(min-width:600px){.controls{grid-template-columns:repeat(5,1fr)}}
button{padding:12px;border-radius:8px;border:none;font-weight:600;font-size:13px;cursor:pointer}
button:active{opacity:.75}
.btn-start{background:#22c55e;color:white}.btn-pause{background:#eab308;color:black}
.btn-stop{background:#ef4444;color:white}.btn-emergency{background:#dc2626;color:white}
.btn-reset{background:#64748b;color:white}
.section{margin-bottom:20px}.section h2{font-size:11px;color:#8892a8;margin-bottom:8px;text-transform:uppercase}
table{width:100%;border-collapse:collapse;font-size:12px}
th,td{padding:6px 8px;text-align:left;border-bottom:1px solid #1f2940}
th{color:#8892a8;font-size:10px;text-transform:uppercase}
td.mono{font-family:monospace;font-size:11px}
.usd-small{font-size:10px;color:#8892a8}
.log{background:#0a0e1a;border:1px solid #1f2940;border-radius:8px;padding:10px;font-family:monospace;font-size:11px;max-height:220px;overflow-y:auto}
.log-line{padding:2px 0;word-break:break-all}.log-time{color:#6a7088;margin-right:6px}
.empty{color:#6a7088;text-align:center;padding:16px}
.wallet{font-size:11px;color:#8892a8;margin-bottom:12px;font-family:monospace;word-break:break-all}
</style></head><body>
<div class="header"><h1>🤖 Solana Meme Bot <span class="mode" id="mode">PAPER</span></h1>
<span id="status" class="status stopped">STOPPED</span></div>
<div class="wallet" id="wallet"></div>
<div class="grid">
<div class="card"><div class="label">Balance</div><div class="value" id="balance">-</div><div class="sub" id="balance-usd">-</div></div>
<div class="card"><div class="label">Total PnL</div><div class="value" id="pnl">-</div><div class="sub" id="pnl-usd">-</div></div>
<div class="card"><div class="label">Win Rate</div><div class="value" id="winrate">-</div><div class="sub" id="sol-price">SOL $150.00</div></div>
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
<thead><tr><th>Token</th><th>Size</th><th>Entry</th></tr></thead>
<tbody id="pos-body"><tr><td colspan="3" class="empty">No positions</td></tr></tbody>
</table></div>
<div class="section"><h2>Recent Trades</h2><table>
<thead><tr><th>Token</th><th>PnL</th><th>Why</th></tr></thead>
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
function fmtUsd(n){
 if(n==null)return '-';
 const sign=n>=0?'+':'';
 return sign+'$'+Math.abs(n).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
}
function render(s){
 const st=document.getElementById('status');
 let label='STOPPED',cls='stopped';
 if(s.emergency){label='EMERGENCY';cls='emergency'}
 else if(s.paused){label='PAUSED';cls='paused'}
 else if(s.running){label='RUNNING';cls='running'}
 st.textContent=label;st.className='status '+cls;
 document.getElementById('mode').textContent=s.mode;
 document.getElementById('wallet').textContent=s.wallet?('Wallet: '+s.wallet):'';

 document.getElementById('balance').textContent=fmt(s.balance_sol)+' SOL';
 document.getElementById('balance-usd').textContent='≈ $'+s.balance_usd.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});

 const pnl=document.getElementById('pnl');
 const pnlUsd=document.getElementById('pnl-usd');
 pnl.textContent=(s.pnl_sol>=0?'+':'')+fmt(s.pnl_sol)+' SOL';
 pnl.className='value '+(s.pnl_sol>=0?'positive':'negative');
 pnlUsd.textContent=fmtUsd(s.pnl_usd)+' ('+(s.pnl_pct>=0?'+':'')+s.pnl_pct.toFixed(1)+'%)';
 pnlUsd.className='sub '+(s.pnl_sol>=0?'positive':'negative');

 document.getElementById('winrate').textContent=s.win_rate.toFixed(1)+'%';
 document.getElementById('sol-price').textContent='SOL $'+s.sol_price_usd.toFixed(2);
 document.getElementById('positions').textContent=s.num_positions;
 document.getElementById('trades').textContent=s.closed_trades;
 document.getElementById('tracking').textContent=s.tracking_tokens;

 const pb=document.getElementById('pos-body');
 pb.innerHTML=s.open_positions.length===0?'<tr><td colspan="3" class="empty">No positions</td></tr>':
  s.open_positions.map(p=>{
   const name=(p.symbol?p.symbol+' ':'')+p.mint.slice(0,8)+'…';
   return '<tr><td class="mono">'+name+'</td><td>'+fmt(p.size_sol)+' SOL<div class="usd-small">$'+p.size_usd.toFixed(2)+'</div></td><td class="mono">'+p.entry_price.toExponential(1)+'</td></tr>';
  }).join('');

 const tb=document.getElementById('trade-body');
 tb.innerHTML=s.recent_trades.length===0?'<tr><td colspan="3" class="empty">No trades yet</td></tr>':
  [...s.recent_trades].reverse().map(t=>{
   const name=(t.symbol?t.symbol+' ':'')+t.mint.slice(0,8)+'…';
   return '<tr><td class="mono">'+name+'</td><td style="color:'+(t.pnl_sol>=0?'#4ade80':'#f87171')+'">'+(t.pnl_sol>=0?'+':'')+fmt(t.pnl_sol)+' SOL<div class="usd-small">'+fmtUsd(t.pnl_usd)+'</div></td><td>'+t.reason+'</td></tr>';
  }).join('');

 const le=document.getElementById('log');
 le.innerHTML=s.logs.length===0?'<div class="empty">No activity</div>':
  s.logs.map(l=>'<div class="log-line"><span class="log-time">'+new Date(l.ts*1000).toLocaleTimeString()+'</span>'+l.msg+'</div>').join('');
 le.scrollTop=le.scrollHeight;
}
</script></body></html>"""

# ================= FASTAPI APP =================
IS_CLOUD = "PORT" in os.environ
PORT = int(os.environ["PORT"]) if IS_CLOUD else 8000

bot = Bot()

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(bot.run())
    if AUTO_START:
        bot.start()
    if not IS_CLOUD:
        def _open():
            time.sleep(1.5)
            try:
                webbrowser.open(f"http://localhost:{PORT}")
            except Exception:
                pass
        threading.Thread(target=_open, daemon=True).start()
    yield
    bot.stop()
    task.cancel()

app = FastAPI(lifespan=lifespan)

@app.get("/")
async def root():
    return HTMLResponse(DASHBOARD_HTML)

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.send_json(bot.get_state())
            await asyncio.sleep(1)
    except WebSocketDisconnect:
        pass

@app.post("/control/start")
async def c_start():
    bot.start()
    return {"ok": True}

@app.post("/control/stop")
async def c_stop():
    bot.stop()
    return {"ok": True}

@app.post("/control/pause")
async def c_pause():
    bot.pause_toggle()
    return {"ok": True}

@app.post("/control/emergency")
async def c_emergency():
    await bot.emergency_sell()
    return {"ok": True}

@app.post("/control/reset")
async def c_reset():
    bot.reset_emergency()
    return {"ok": True}

@app.get("/health")
async def health():
    return {"status": "ok", "mode": TRADING_MODE, "live": LIVE}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="warning")