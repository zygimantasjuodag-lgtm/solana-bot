import os
from solders.keypair import Keypair
# NOTE: verify these imports against the actual simplejupswap README
from simplejupswap import SOL_MINT, swap, get_sol_balance, get_token_price


class LiveExecutor:
    def __init__(self):
        if os.getenv("LIVE_TRADING_AUTHORIZED", "false").lower() != "true":
            raise RuntimeError("LIVE_TRADING_AUTHORIZED not set to true")
        pk = os.getenv("TRADING_WALLET_PRIVATE_KEY")
        self.rpc = os.getenv("SOLANA_RPC_URL")
        if not pk or not self.rpc:
            raise RuntimeError("Missing TRADING_WALLET_PRIVATE_KEY or SOLANA_RPC_URL")

        # If Phantom gave you a JSON byte array instead of base58:
        #   import json
        #   self.keypair = Keypair.from_bytes(bytes(json.loads(pk)))
        self.keypair = Keypair.from_base58_string(pk)
        self.pubkey = str(self.keypair.pubkey())

    def get_balance_sol(self) -> float:
        return get_sol_balance(self.pubkey)

    def get_price(self, mint: str) -> float:
        """Returns SOL per 1 token (used for stop-loss / take-profit checks)."""
        return get_token_price(mint)

    def buy(self, mint: str, size_sol: float, slippage_bps: int = 1500) -> str:
        """Buy `mint` with `size_sol` SOL. Returns tx signature."""
        lamports = int(size_sol * 1e9)
        return swap(
            SOL_MINT, mint, lamports, self.keypair, self.rpc,
            slippage_bps=slippage_bps, confirm_transaction=True, priority="high",
        )

    def sell(self, mint: str, token_amount_raw: int, slippage_bps: int = 1500) -> str:
        """Sell `token_amount_raw` (smallest units) of `mint`. Returns tx signature."""
        return swap(
            mint, SOL_MINT, token_amount_raw, self.keypair, self.rpc,
            slippage_bps=slippage_bps, confirm_transaction=True, priority="high",
        )