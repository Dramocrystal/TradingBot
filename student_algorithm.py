"""
Student Trading Algorithm Template
===================================
Connect to the exchange simulator, receive market data, and submit orders.

    python student_algorithm.py --host ip:host --scenario normal_market --name your_name --password your_password --secure

YOUR TASK:
    Modify the `decide_order()` method to implement your trading strategy.
"""

import json
import websocket
import threading
import argparse
import time
import requests
import ssl
import urllib3
from typing import Dict, Optional
from datetime import datetime

# Suppress SSL warnings for self-signed certificates
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)


class TradingBot:
    """
    A trading bot that connects to the exchange simulator.
    
    Students should modify the `decide_order()` method to implement their strategy.
    """
    
    def __init__(self, student_id: str, host: str, scenario: str, password: str = None, secure: bool = False):
        self.student_id = student_id
        self.host = host
        self.scenario = scenario
        self.password = password
        self.secure = secure
        self.price_history = []  # For crash detection
        self.max_history = 100   # Keep last 100 prices
        
        # =============================================
        # ADVANCED STATE TRACKING FOR MULTI-STRATEGY
        # =============================================
        
        # Extended price/spread history
        self.spread_history = []
        self.volatility_history = []
        self.return_history = []  # Price returns for RSI/momentum
        
        # Regime detection
        self.regime = "NORMAL"
        self.regime_confidence = 0.0
        self.last_regime_change = 0
        
        # Crash/recovery tracking
        self.crash_recovery_mode = False
        self.crash_bottom_price = None
        self.crash_start_step = 0
        self.pre_crash_price = None
        
        # Position management
        self.trailing_stop_price = None
        self.position_peak_pnl = 0.0
        self.consecutive_losses = 0
        self.last_pnl = 0.0
        
        # Order tracking
        self.open_orders = 0
        self.last_trade_step = 0
        self.orders_filled = 0
        self.last_fill_step = 0
        
        # Protocol configuration
        self.http_proto = "https" if secure else "http"
        self.ws_proto = "wss" if secure else "ws"
        
        # Session info (set after registration)
        self.token = None
        self.run_id = None
        
        # Trading state - track your position
        self.inventory = 0      # Current position (positive = long, negative = short)
        self.cash_flow = 0.0    # Cumulative cash from trades (negative when buying)
        self.pnl = 0.0          # Mark-to-market PnL (cash_flow + inventory * mid_price)
        self.current_step = 0   # Current simulation step
        self.orders_sent = 0    # Number of orders sent
        
        # Risk limits
        self.max_inventory = 5000
        self.max_notional = 500_000
        
        # Market data
        self.last_bid = 0.0
        self.last_ask = 0.0
        self.last_mid = 0.0
        
        # WebSocket connections
        self.market_ws = None
        self.order_ws = None
        self.running = True
        
        # Latency measurement
        self.last_done_time = None          # When we sent DONE
        self.step_latencies = []            # Time between DONE and next market data
        self.order_send_times = {}          # order_id -> time sent
        self.fill_latencies = []            # Time between order and fill
    
    # =========================================================================
    # REGISTRATION - Get a token to start trading
    # =========================================================================
    
    def register(self) -> bool:
        """Register with the server and get an auth token."""
        print(f"[{self.student_id}] Registering for scenario '{self.scenario}'...")
        try:
            url = f"{self.http_proto}://{self.host}/api/replays/{self.scenario}/start"
            headers = {"Authorization": f"Bearer {self.student_id}"}
            if self.password:
                headers["X-Team-Password"] = self.password
            resp = requests.get(
                url,
                headers=headers,
                timeout=10,
                verify=not self.secure  # Disable SSL verification for self-signed certs
            )
            
            if resp.status_code != 200:
                print(f"[{self.student_id}] Registration FAILED: {resp.text}")
                return False
            
            data = resp.json()
            self.token = data.get("token")
            self.run_id = data.get("run_id")
            
            if not self.token or not self.run_id:
                print(f"[{self.student_id}] Missing token or run_id")
                return False
            
            print(f"[{self.student_id}] Registered! Run ID: {self.run_id}")
            return True
            
        except Exception as e:
            print(f"[{self.student_id}] Registration error: {e}")
            return False
    
    # =========================================================================
    # CONNECTION - Connect to WebSocket streams
    # =========================================================================
    
    def connect(self) -> bool:
        """Connect to market data and order entry WebSockets."""
        try:
            # SSL options for self-signed certificates
            sslopt = {"cert_reqs": ssl.CERT_NONE} if self.secure else None
            
            # Market Data WebSocket
            market_url = f"{self.ws_proto}://{self.host}/api/ws/market?run_id={self.run_id}"
            self.market_ws = websocket.WebSocketApp(
                market_url,
                on_message=self._on_market_data,
                on_error=self._on_error,
                on_close=self._on_close,
                on_open=lambda ws: print(f"[{self.student_id}] Market data connected")
            )
            
            # Order Entry WebSocket
            order_url = f"{self.ws_proto}://{self.host}/api/ws/orders?token={self.token}&run_id={self.run_id}"
            self.order_ws = websocket.WebSocketApp(
                order_url,
                on_message=self._on_order_response,
                on_error=self._on_error,
                on_close=self._on_close,
                on_open=lambda ws: print(f"[{self.student_id}] Order entry connected")
            )
            
            # Start WebSocket threads
            threading.Thread(
                target=lambda: self.market_ws.run_forever(sslopt=sslopt),
                daemon=True
            ).start()
            
            threading.Thread(
                target=lambda: self.order_ws.run_forever(sslopt=sslopt),
                daemon=True
            ).start()
            
            # Wait for connections
            time.sleep(1)
            return True
            
        except Exception as e:
            print(f"[{self.student_id}] Connection error: {e}")
            return False
    
    # =========================================================================
    # MARKET DATA HANDLER - Called when new market data arrives
    # =========================================================================
    
    def _on_market_data(self, ws, message: str):
        """Handle incoming market data snapshot."""
        try:
            recv_time = time.time()
            data = json.loads(message)
            
            # Skip connection confirmation messages
            if data.get("type") == "CONNECTED":
                return
            
            # Measure step latency (time since we sent DONE)
            if self.last_done_time is not None:
                step_latency = (recv_time - self.last_done_time) * 1000  # ms
                self.step_latencies.append(step_latency)
            
            # Extract market data
            self.current_step = data.get("step", 0)
            self.last_bid = data.get("bid", 0.0)
            self.last_ask = data.get("ask", 0.0)
            
            # Log progress every 500 steps with latency stats
            if self.current_step % 500 == 0 and self.step_latencies:
                avg_lat = sum(self.step_latencies[-100:]) / min(len(self.step_latencies), 100)
                print(f"[{self.student_id}] Step {self.current_step} | Orders: {self.orders_sent} | Inv: {self.inventory} | Avg Latency: {avg_lat:.1f}ms")
            
            # Calculate mid price
            if self.last_bid > 0 and self.last_ask > 0:
                self.last_mid = (self.last_bid + self.last_ask) / 2
            elif self.last_bid > 0:
                self.last_mid = self.last_bid
            elif self.last_ask > 0:
                self.last_mid = self.last_ask
            else:
                self.last_mid = 0
            
            # Track price history for crash detection
            if self.last_mid > 0:
                self.price_history.append(self.last_mid)
                if len(self.price_history) > self.max_history:
                    self.price_history.pop(0)

            order = self.decide_order(self.last_bid, self.last_ask, self.last_mid)
            
            if order and self.order_ws and self.order_ws.sock:
                self._send_order(order)
            
            # Signal DONE to advance to next step
            self._send_done()
            
        except Exception as e:
            print(f"[{self.student_id}] Market data error: {e}")
    
    # =========================================================================
    # YOUR STRATEGY - MODIFY THIS METHOD!
    # =========================================================================
    
    def decide_order(self, bid: float, ask: float, mid: float) -> Optional[Dict]:
        """
        ╔══════════════════════════════════════════════════════════════════════════╗
        ║              MULTI-STRATEGY ADAPTIVE TRADING ALGORITHM                    ║
        ╠══════════════════════════════════════════════════════════════════════════╣
        ║  Scenarios: normal_market, stressed_market, flash_crash,                  ║
        ║             hft_dominated, mini_flash_crash                               ║
        ║                                                                           ║
        ║  Regimes: CRASH, MINI_CRASH, BOOM, RECOVERY, STRESSED, HFT,              ║
        ║           TRENDING_UP, TRENDING_DOWN, FLAT, NORMAL                        ║
        ║                                                                           ║
        ║  Features:                                                                ║
        ║  • Multi-timeframe momentum (velocity, acceleration, MA crossovers)      ║
        ║  • Volatility-adjusted position sizing                                    ║
        ║  • RSI-based overbought/oversold detection                               ║
        ║  • Bollinger Band mean reversion signals                                  ║
        ║  • Inventory-aware pricing with skew                                      ║
        ║  • Emergency circuit breakers for crash protection                        ║
        ║  • Strict inventory limit enforcement                                     ║
        ╚══════════════════════════════════════════════════════════════════════════╝
        """
        
        # =============================================
        # CONSTANTS - STRICT LIMITS
        # =============================================
        MAX_INVENTORY = 5000
        MIN_ORDER_QTY = 100
        MAX_ORDER_QTY = 500
        ORDER_LOT_SIZE = 100
        MAX_OPEN_ORDERS = 50
        
        # =============================================
        # HELPER FUNCTIONS
        # =============================================
        
        def round_to_lot(qty):
            """Round quantity to valid lot size within limits"""
            rounded = (qty // ORDER_LOT_SIZE) * ORDER_LOT_SIZE
            return max(MIN_ORDER_QTY, min(MAX_ORDER_QTY, int(rounded)))
        
        def max_buy_qty():
            """Maximum shares we can buy without exceeding MAX_INVENTORY"""
            room = MAX_INVENTORY - self.inventory
            if room < MIN_ORDER_QTY:
                return 0
            return round_to_lot(min(room, MAX_ORDER_QTY))
        
        def max_sell_qty():
            """Maximum shares we can sell without exceeding -MAX_INVENTORY"""
            room = MAX_INVENTORY + self.inventory
            if room < MIN_ORDER_QTY:
                return 0
            return round_to_lot(min(room, MAX_ORDER_QTY))
        
        def safe_buy(desired_qty, price, reason=""):
            """Execute a safe buy order respecting limits"""
            qty = max_buy_qty()
            if qty < MIN_ORDER_QTY:
                return None
            qty = min(round_to_lot(desired_qty), qty)
            if qty < MIN_ORDER_QTY:
                return None
            self.last_trade_step = self.current_step
            self.open_orders += 1
            if reason:
                print(f"[{reason}] BUY {qty} @ {price:.2f} (inv={self.inventory})")
            return {"side": "BUY", "price": round(price, 2), "qty": qty}
        
        def safe_sell(desired_qty, price, reason=""):
            """Execute a safe sell order respecting limits"""
            qty = max_sell_qty()
            if qty < MIN_ORDER_QTY:
                return None
            qty = min(round_to_lot(desired_qty), qty)
            if qty < MIN_ORDER_QTY:
                return None
            self.last_trade_step = self.current_step
            self.open_orders += 1
            if reason:
                print(f"[{reason}] SELL {qty} @ {price:.2f} (inv={self.inventory})")
            return {"side": "SELL", "price": round(price, 2), "qty": qty}
        
        # =============================================
        # VALIDATION & DATA COLLECTION
        # =============================================
        
        if mid <= 0 or bid <= 0 or ask <= 0:
            return None
        
        spread = ask - bid
        spread_pct = (spread / mid) * 100
        spread_bps = spread / mid * 10000
        
        # Update price history
        self.price_history.append(mid)
        if len(self.price_history) > self.max_history:
            self.price_history.pop(0)
        
        # Update spread history
        self.spread_history.append(spread_pct)
        if len(self.spread_history) > 50:
            self.spread_history.pop(0)
        
        # Calculate returns for momentum
        if len(self.price_history) >= 2:
            ret = (self.price_history[-1] - self.price_history[-2]) / self.price_history[-2] * 100
            self.return_history.append(ret)
            if len(self.return_history) > 50:
                self.return_history.pop(0)
        
        # Track PnL changes for loss detection
        if self.pnl < self.last_pnl - 10:  # Lost more than $10
            self.consecutive_losses += 1
        elif self.pnl > self.last_pnl:
            self.consecutive_losses = max(0, self.consecutive_losses - 1)
        self.last_pnl = self.pnl
        
        # Need minimum history to make decisions
        if len(self.price_history) < 15:
            return None
        
        # =============================================
        # CALCULATE STATISTICAL INDICATORS
        # =============================================
        
        # --- Moving Averages (multi-timeframe) ---
        ma_5 = sum(self.price_history[-5:]) / 5
        ma_10 = sum(self.price_history[-10:]) / 10
        ma_20 = sum(self.price_history[-20:]) / 20 if len(self.price_history) >= 20 else ma_10
        ma_50 = sum(self.price_history[-50:]) / 50 if len(self.price_history) >= 50 else ma_20
        
        # --- Velocity (rate of change) ---
        vel_3 = (sum(self.price_history[-3:]) / 3) - (sum(self.price_history[-6:-3]) / 3) if len(self.price_history) >= 6 else 0
        vel_5 = (sum(self.price_history[-5:]) / 5) - (sum(self.price_history[-10:-5]) / 5) if len(self.price_history) >= 10 else 0
        vel_10 = (ma_10 - ma_20) if len(self.price_history) >= 20 else 0
        
        # --- Acceleration (rate of velocity change) ---
        if len(self.price_history) >= 12:
            v1 = (sum(self.price_history[-6:-3]) / 3) - (sum(self.price_history[-9:-6]) / 3)
            v2 = vel_3
            acceleration = v2 - v1
        else:
            acceleration = 0
        
        # --- Volatility (standard deviation of returns) ---
        if len(self.return_history) >= 10:
            mean_ret = sum(self.return_history[-20:]) / min(20, len(self.return_history))
            variance = sum((r - mean_ret) ** 2 for r in self.return_history[-20:]) / min(20, len(self.return_history))
            volatility = variance ** 0.5
        else:
            volatility = 0
        
        self.volatility_history.append(volatility)
        if len(self.volatility_history) > 30:
            self.volatility_history.pop(0)
        
        avg_volatility = sum(self.volatility_history) / len(self.volatility_history) if self.volatility_history else 0.01
        avg_spread = sum(self.spread_history) / len(self.spread_history) if self.spread_history else spread_pct
        
        # --- RSI (Relative Strength Index) ---
        rsi = 50  # neutral default
        if len(self.return_history) >= 14:
            gains = [r for r in self.return_history[-14:] if r > 0]
            losses = [-r for r in self.return_history[-14:] if r < 0]
            avg_gain = sum(gains) / 14 if gains else 0
            avg_loss = sum(losses) / 14 if losses else 0.0001  # prevent div by 0
            rs = avg_gain / avg_loss if avg_loss > 0 else 100
            rsi = 100 - (100 / (1 + rs))
        
        # --- Bollinger Bands ---
        if len(self.price_history) >= 20:
            bb_mean = ma_20
            bb_std = (sum((p - bb_mean) ** 2 for p in self.price_history[-20:]) / 20) ** 0.5
            bb_upper = bb_mean + 2 * bb_std
            bb_lower = bb_mean - 2 * bb_std
            bb_position = (mid - bb_lower) / (bb_upper - bb_lower) if bb_upper != bb_lower else 0.5
        else:
            bb_upper = bb_lower = bb_mean = mid
            bb_position = 0.5
            bb_std = 0
        
        # --- Price Change Detection ---
        if len(self.price_history) >= 10:
            price_change_5 = ((mid - self.price_history[-5]) / self.price_history[-5]) * 100
            price_change_10 = ((mid - self.price_history[-10]) / self.price_history[-10]) * 100
        else:
            price_change_5 = 0
            price_change_10 = 0
        
        if len(self.price_history) >= 20:
            price_change_20 = ((mid - self.price_history[-20]) / self.price_history[-20]) * 100
        else:
            price_change_20 = price_change_10
        
        # =============================================
        # REGIME DETECTION ENGINE
        # =============================================
        
        old_regime = self.regime
        
        # Calculate velocity spike (sudden acceleration)
        vel_spike_down = vel_3 < -0.05 and acceleration < -0.02
        vel_spike_up = vel_3 > 0.05 and acceleration > 0.02
        
        # --- CRASH Detection (price dropping fast) ---
        # MUCH more sensitive thresholds for flash crashes
        is_crashing = (
            price_change_5 < -0.5 or           # Was -1.5
            price_change_10 < -0.8 or          # Was -2.5
            (vel_3 < -0.1 and acceleration < -0.03) or  # Velocity spike down
            (vel_3 < -0.15 and vel_5 < -0.08)  # Sustained velocity
        )
        
        # --- MINI CRASH Detection ---
        is_mini_crash = (
            price_change_5 < -0.25 or          # Was -0.7
            price_change_10 < -0.4 or          # Was -1.2
            (vel_3 < -0.05 and acceleration < -0.01) or
            (vel_3 < -0.08 and vel_5 < -0.04)
        ) and not is_crashing
        
        # --- BOOM Detection (price rising fast) ---
        is_booming = (
            price_change_5 > 0.5 or            # Was 1.5
            price_change_10 > 0.8 or           # Was 2.5
            (vel_3 > 0.1 and acceleration > 0.03) or
            (vel_3 > 0.15 and vel_5 > 0.08)
        )
        
        # --- RECOVERY Detection (after crash) ---
        is_recovering = False
        if self.crash_recovery_mode and self.crash_bottom_price:
            recovery_pct = ((mid - self.crash_bottom_price) / self.crash_bottom_price) * 100
            is_recovering = 0.1 < recovery_pct < 1.5 and vel_3 > 0.02  # Tighter window
        
        # --- STRESSED Market (wide spreads, high volatility) ---
        is_stressed = (
            spread_bps > 50 or 
            volatility > avg_volatility * 2.5 or
            (spread_pct > avg_spread * 2 and volatility > avg_volatility * 1.5)
        )
        
        # --- HFT Dominated (tight spreads, choppy) ---
        is_hft = (
            spread_bps < 8 and 
            abs(vel_3) < 0.02 and 
            volatility < avg_volatility * 0.7
        )
        
        # --- TRENDING (consistent direction) - more sensitive ---
        is_trending_up = (
            (ma_5 > ma_10 and ma_10 > ma_20 and vel_5 > 0.02) or  # Classic MA alignment
            (vel_3 > 0.03 and vel_5 > 0.02 and mid > ma_10) or    # Velocity-based
            (price_change_10 > 0.2 and vel_3 > 0.01)              # Steady climb
        )
        is_trending_down = (
            (ma_5 < ma_10 and ma_10 < ma_20 and vel_5 < -0.02) or
            (vel_3 < -0.03 and vel_5 < -0.02 and mid < ma_10) or
            (price_change_10 < -0.2 and vel_3 < -0.01)
        )
        
        # --- FLAT Market (no movement, tight range) ---
        is_flat = (
            abs(price_change_10) < 0.1 and 
            abs(vel_5) < 0.015 and 
            abs(vel_3) < 0.02 and
            volatility < avg_volatility * 0.6
        )
        
        # Assign regime with priority
        if is_crashing:
            self.regime = "CRASH"
            if not self.crash_recovery_mode:
                self.crash_recovery_mode = True
                self.crash_start_step = self.current_step
                self.pre_crash_price = self.price_history[-10] if len(self.price_history) >= 10 else mid
            self.crash_bottom_price = min(self.crash_bottom_price or mid, mid)
        elif is_booming:
            self.regime = "BOOM"
        elif is_mini_crash:
            self.regime = "MINI_CRASH"
            if not self.crash_recovery_mode:
                self.crash_recovery_mode = True
                self.crash_bottom_price = mid
        elif is_recovering:
            self.regime = "RECOVERY"
        elif is_stressed:
            self.regime = "STRESSED"
        elif is_hft:
            self.regime = "HFT"
        elif is_trending_up:
            self.regime = "TRENDING_UP"
        elif is_trending_down:
            self.regime = "TRENDING_DOWN"
        elif is_flat:
            self.regime = "FLAT"
        else:
            self.regime = "NORMAL"
        
        # Clear crash recovery if market stabilizes
        if self.regime in ["NORMAL", "TRENDING_UP", "FLAT", "HFT"]:
            if self.crash_recovery_mode and self.current_step - self.crash_start_step > 100:
                self.crash_recovery_mode = False
                self.crash_bottom_price = None
        
        if old_regime != self.regime:
            self.last_regime_change = self.current_step
            print(f"[REGIME] Step {self.current_step}: {old_regime} → {self.regime} | vol={volatility:.4f} spread={spread_bps:.1f}bps")
        
        # REGIME STABILITY FILTER: Don't trade immediately after regime change
        # This prevents whipsawing when regime is unstable
        steps_since_regime_change = self.current_step - self.last_regime_change
        regime_stable = steps_since_regime_change >= 5  # Wait 5 steps after regime change
        
        # Debug logging every 100 steps
        if self.current_step % 100 == 0:
            print(f"[STEP {self.current_step}] {self.regime} | mid={mid:.2f} vel={vel_3:.3f} rsi={rsi:.1f} bb={bb_position:.2f} inv={self.inventory} pnl={self.pnl:.2f}")
        
        # =============================================
        # REGIME-SPECIFIC PARAMETERS
        # =============================================
        
        # Defaults
        base_qty = MIN_ORDER_QTY
        max_position_pct = 0.5
        min_trade_interval = 5
        use_aggressive_pricing = False
        inventory_decay_rate = 0.0
        
        if self.regime == "CRASH":
            # CRASH: Emergency liquidation, minimal new positions
            base_qty = MAX_ORDER_QTY
            max_position_pct = 0.05  # Max 250 shares
            min_trade_interval = 1
            use_aggressive_pricing = True
            inventory_decay_rate = 0.8  # Dump 80% of position
            
        elif self.regime == "MINI_CRASH":
            base_qty = round_to_lot(300)
            max_position_pct = 0.15
            min_trade_interval = 2
            use_aggressive_pricing = True
            inventory_decay_rate = 0.5
            
        elif self.regime == "BOOM":
            # BOOM: Cover shorts immediately
            base_qty = MAX_ORDER_QTY
            max_position_pct = 0.05
            min_trade_interval = 1
            use_aggressive_pricing = True
            inventory_decay_rate = 0.8
            
        elif self.regime == "RECOVERY":
            # RECOVERY: Opportunistic mean reversion buys
            base_qty = round_to_lot(300)
            max_position_pct = 0.4
            min_trade_interval = 3
            use_aggressive_pricing = True
            
        elif self.regime == "STRESSED":
            # STRESSED: DO NOT TRADE - spreads are too wide, just hold
            # Only act if we're dangerously over limit
            base_qty = MIN_ORDER_QTY
            max_position_pct = 0.6  # Allow holding larger positions
            min_trade_interval = 50  # Very long wait
            use_aggressive_pricing = False
            inventory_decay_rate = 0.0  # Don't decay - spreads too expensive
            
        elif self.regime == "HFT":
            # HFT: Passive only, don't fight the machines
            base_qty = MIN_ORDER_QTY
            max_position_pct = 0.3
            min_trade_interval = 8
            use_aggressive_pricing = False
            
        elif self.regime == "TRENDING_UP":
            # TRENDING UP: Build and HOLD long position, minimal selling
            base_qty = round_to_lot(300)
            max_position_pct = 0.7  # Allow larger long positions
            min_trade_interval = 8  # Slower, let trends develop
            use_aggressive_pricing = True
            inventory_decay_rate = 0.0  # Don't decay longs in uptrend!
            
        elif self.regime == "TRENDING_DOWN":
            # TRENDING DOWN: Build and HOLD short position, minimal buying
            base_qty = round_to_lot(300)
            max_position_pct = 0.7  # Allow larger short positions
            min_trade_interval = 8  # Slower, let trends develop
            use_aggressive_pricing = True
            inventory_decay_rate = 0.0  # Don't decay shorts in downtrend!
            
        elif self.regime == "FLAT":
            base_qty = MIN_ORDER_QTY
            max_position_pct = 0.2
            min_trade_interval = 20
            use_aggressive_pricing = False
            inventory_decay_rate = 0.1
            
        else:  # NORMAL
            base_qty = round_to_lot(200)
            max_position_pct = 0.5
            min_trade_interval = 10  # Increased to reduce overtrading
            use_aggressive_pricing = False
        
        max_position = int(MAX_INVENTORY * max_position_pct)
        
        # =============================================
        # STRATEGY 1: CRASH PROTECTION (HIGHEST PRIORITY)
        # =============================================
        
        if self.regime == "CRASH":
            # EMERGENCY: Dump long positions
            if self.inventory > 0:
                dump_qty = round_to_lot(int(self.inventory * inventory_decay_rate))
                if dump_qty >= MIN_ORDER_QTY:
                    return safe_sell(dump_qty, bid - 0.05, "CRASH EXIT")
            
            # If short, hold - crash helps us
            # Don't add new longs during crash
            return None
        
        if self.regime == "BOOM":
            # EMERGENCY: Cover short positions
            if self.inventory < 0:
                cover_qty = round_to_lot(int(-self.inventory * inventory_decay_rate))
                if cover_qty >= MIN_ORDER_QTY:
                    return safe_buy(cover_qty, ask + 0.05, "BOOM COVER")
            
            # If long, hold - boom helps us
            # Don't add new shorts during boom
            return None
        
        if self.regime == "MINI_CRASH":
            # Reduce long exposure
            if self.inventory > MIN_ORDER_QTY:
                reduce_qty = round_to_lot(int(self.inventory * 0.4))
                if reduce_qty >= MIN_ORDER_QTY:
                    return safe_sell(reduce_qty, bid, "MINI_CRASH REDUCE")
            return None
        
        # =============================================
        # STRATEGY 2: HARD INVENTORY LIMITS
        # =============================================
        
        if self.inventory >= MAX_INVENTORY - MIN_ORDER_QTY:
            # At max long - must sell
            return safe_sell(MAX_ORDER_QTY, bid, "MAX LONG LIMIT")
        
        if self.inventory <= -MAX_INVENTORY + MIN_ORDER_QTY:
            # At max short - must buy
            return safe_buy(MAX_ORDER_QTY, ask, "MAX SHORT LIMIT")
        
        # Soft limits based on regime
        if self.inventory > max_position:
            if self.current_step - self.last_trade_step >= min_trade_interval:
                reduce_qty = round_to_lot(int((self.inventory - max_position) * 0.3) + MIN_ORDER_QTY)
                price = bid if use_aggressive_pricing else ask - 0.01
                return safe_sell(reduce_qty, price, "SOFT LIMIT SELL")
        
        if self.inventory < -max_position:
            if self.current_step - self.last_trade_step >= min_trade_interval:
                reduce_qty = round_to_lot(int((-self.inventory - max_position) * 0.3) + MIN_ORDER_QTY)
                price = ask if use_aggressive_pricing else bid + 0.01
                return safe_buy(reduce_qty, price, "SOFT LIMIT BUY")
        
        # =============================================
        # RATE LIMITING
        # =============================================
        
        if self.current_step - self.last_trade_step < min_trade_interval:
            return None
        
        if self.open_orders >= MAX_OPEN_ORDERS:
            return None
        
        # =============================================
        # STRATEGY 3: INVENTORY DECAY (REDUCE TOWARD FLAT)
        # =============================================
        
        if inventory_decay_rate > 0 and abs(self.inventory) >= MIN_ORDER_QTY:
            if self.inventory > 0:
                decay_qty = round_to_lot(int(self.inventory * inventory_decay_rate * 0.3))
                if decay_qty >= MIN_ORDER_QTY:
                    price = bid if use_aggressive_pricing else ask - 0.01
                    return safe_sell(decay_qty, price, "DECAY")
            else:
                decay_qty = round_to_lot(int(-self.inventory * inventory_decay_rate * 0.3))
                if decay_qty >= MIN_ORDER_QTY:
                    price = ask if use_aggressive_pricing else bid + 0.01
                    return safe_buy(decay_qty, price, "DECAY")
        
        # =============================================
        # STRATEGY 4: FLAT MARKET (DO NOTHING MOSTLY)
        # =============================================
        
        if self.regime == "FLAT":
            # In flat market, just slowly reduce position passively
            if abs(self.inventory) >= MIN_ORDER_QTY and self.current_step - self.last_trade_step > 30:
                if self.inventory > 0:
                    return safe_sell(MIN_ORDER_QTY, ask - 0.01)  # Passive sell
                else:
                    return safe_buy(MIN_ORDER_QTY, bid + 0.01)  # Passive buy
            return None
        
        # =============================================
        # STRATEGY 5: RECOVERY BUYING (MEAN REVERSION)
        # =============================================
        
        if self.regime == "RECOVERY" and self.crash_bottom_price:
            recovery_pct = ((mid - self.crash_bottom_price) / self.crash_bottom_price) * 100
            
            # Buy early in recovery (0.3% to 2% above bottom)
            if 0.3 < recovery_pct < 2.0:
                # Scale size: bigger buys earlier in recovery
                scale = max(0.5, 2.0 - recovery_pct)
                buy_qty = round_to_lot(int(base_qty * scale))
                if self.inventory < max_position:
                    return safe_buy(buy_qty, ask, f"RECOVERY BUY ({recovery_pct:.1f}%)")
        
        # =============================================
        # STRATEGY 6: STRESSED MARKET - DO NOT TRADE
        # =============================================
        
        if self.regime == "STRESSED":
            # In stressed markets, spreads are wide - every trade loses money
            # Just hold current position and wait for conditions to improve
            # Only trade if we're at hard limits
            return None
        
        # =============================================
        # STRATEGY 7: HFT DOMINATED MARKET
        # =============================================
        
        if self.regime == "HFT":
            # Be extremely passive - only join best bid/ask, never cross
            # Small sizes, follow momentum only slightly
            if vel_3 > 0.01 and self.inventory < max_position:
                return safe_buy(MIN_ORDER_QTY, bid + 0.01)  # Join bid
            elif vel_3 < -0.01 and self.inventory > -max_position:
                return safe_sell(MIN_ORDER_QTY, ask - 0.01)  # Join ask
            return None
        
        # =============================================
        # STRATEGY 8: TRENDING MARKET (MOMENTUM)
        # =============================================
        
        if self.regime == "TRENDING_UP":
            # Wait for regime to stabilize before trading
            if not regime_stable:
                return None
            
            # KEY INSIGHT: In uptrend, we want to be LONG and STAY LONG
            # But use PASSIVE pricing to avoid crossing spreads
            
            # If we're short, cover using passive order (don't cross spread)
            if self.inventory < -MIN_ORDER_QTY:
                return safe_buy(base_qty, bid + 0.01, "TREND UP - COVER SHORT")
            
            # If we're flat or small long, build position with passive order
            if self.inventory < max_position * 0.5:
                # Use passive pricing - join bid
                return safe_buy(base_qty, bid + 0.01, "TREND UP - BUILD")
            
            # If we're already long, just HOLD - don't add unless strong dip
            if mid < ma_10 and self.inventory < max_position:
                return safe_buy(MIN_ORDER_QTY, bid + 0.01, "TREND UP - DIP")
            
            # Otherwise HOLD - don't sell in uptrend!
            return None
        
        if self.regime == "TRENDING_DOWN":
            # Wait for regime to stabilize before trading
            if not regime_stable:
                return None
                
            # KEY INSIGHT: In downtrend, we want to be SHORT and STAY SHORT
            # But use PASSIVE pricing to avoid crossing spreads
            
            # If we're long, reduce using passive order (don't cross spread)
            if self.inventory > MIN_ORDER_QTY:
                return safe_sell(base_qty, ask - 0.01, "TREND DOWN - REDUCE LONG")
            
            # If we're flat or small short, build position with passive order
            if self.inventory > -max_position * 0.5:
                # Use passive pricing - join ask
                return safe_sell(base_qty, ask - 0.01, "TREND DOWN - BUILD")
            
            # If we're already short, just HOLD - don't add unless strong rally
            if mid > ma_10 and self.inventory > -max_position:
                return safe_sell(MIN_ORDER_QTY, ask - 0.01, "TREND DOWN - RALLY")
            
            # Otherwise HOLD - don't buy in downtrend!
            return None
        
        # =============================================
        # STRATEGY 9: NORMAL MARKET (MOMENTUM + MEAN REVERSION)
        # =============================================
        
        if self.regime == "NORMAL":
            # Wait for regime to stabilize
            if not regime_stable:
                return None
                
            # Calculate composite score
            score = 0
            
            # Momentum signals (weighted more heavily)
            if vel_3 > 0.08:
                score += 3
            elif vel_3 < -0.08:
                score -= 3
            elif vel_3 > 0.04:
                score += 2
            elif vel_3 < -0.04:
                score -= 2
            elif vel_3 > 0.02:
                score += 1
            elif vel_3 < -0.02:
                score -= 1
            
            # Acceleration
            if acceleration > 0.03:
                score += 2
            elif acceleration < -0.03:
                score -= 2
            elif acceleration > 0.01:
                score += 1
            elif acceleration < -0.01:
                score -= 1
            
            # MA alignment (strong signal)
            if ma_5 > ma_10 > ma_20:
                score += 3
            elif ma_5 < ma_10 < ma_20:
                score -= 3
            elif ma_5 > ma_10:
                score += 1
            elif ma_5 < ma_10:
                score -= 1
            
            # RSI extremes (mean reversion - only at extremes)
            if rsi < 25:
                score += 3  # Very oversold - bullish
            elif rsi > 75:
                score -= 3  # Very overbought - bearish
            elif rsi < 35:
                score += 1
            elif rsi > 65:
                score -= 1
            
            # Bollinger Band position
            if bb_position < 0.15:
                score += 2  # Near lower band - bullish
            elif bb_position > 0.85:
                score -= 2  # Near upper band - bearish
            
            # Inventory bias (prefer reducing large positions)
            inv_ratio = self.inventory / MAX_INVENTORY
            if inv_ratio > 0.4:
                score -= 2  # Strongly discourage more buying
            elif inv_ratio < -0.4:
                score += 2  # Strongly discourage more selling
            
            # REQUIRE STRONGER SIGNALS (score >= 5 instead of 3)
            # Use PASSIVE pricing (don't cross spread) unless very strong
            if score >= 5 and self.inventory < max_position:
                qty = base_qty
                # Only cross spread on very strong signals (score >= 7)
                if score >= 7:
                    price = ask  # Aggressive
                else:
                    price = bid + 0.01  # Passive - join bid
                return safe_buy(qty, price, f"NORMAL BUY (score={score})")
            
            elif score <= -5 and self.inventory > -max_position:
                qty = base_qty
                if score <= -7:
                    price = bid  # Aggressive
                else:
                    price = ask - 0.01  # Passive - join ask
                return safe_sell(qty, price, f"NORMAL SELL (score={score})")
        
        # =============================================
        # DEFAULT: PASSIVE POSITION REDUCTION (very conservative)
        # =============================================
        
        # Only reduce if we've been idle for a long time AND have significant position
        if self.current_step - self.last_trade_step > 50:
            # Only reduce if position is substantial (>20% of max)
            if self.inventory >= MAX_INVENTORY * 0.2:
                return safe_sell(MIN_ORDER_QTY, ask - 0.01)  # Passive
            elif self.inventory <= -MAX_INVENTORY * 0.2:
                return safe_buy(MIN_ORDER_QTY, bid + 0.01)  # Passive
        
        return None
    
    # =========================================================================
    # ORDER HANDLING
    # =========================================================================
    
    def _send_order(self, order: Dict):
        """Send an order to the exchange."""
        order_id = f"ORD_{self.student_id}_{self.current_step}_{self.orders_sent}"
        
        msg = {
            "order_id": order_id,
            "side": order["side"],
            "price": order["price"],
            "qty": order["qty"]
        }
        
        try:
            self.order_send_times[order_id] = time.time()
            self.order_ws.send(json.dumps(msg))
            self.orders_sent += 1
        except Exception as e:
            print(f"[{self.student_id}] Send order error: {e}")
    
    def _send_done(self):
        """Signal DONE to advance to the next simulation step."""
        try:
            self.order_ws.send(json.dumps({"action": "DONE"}))
            self.last_done_time = time.time()
        except:
            pass
    
    def _on_order_response(self, ws, message: str):
        """Handle order responses and fills."""
        try:
            recv_time = time.time()
            data = json.loads(message)
            msg_type = data.get("type")
            
            if msg_type == "AUTHENTICATED":
                print(f"[{self.student_id}] Authenticated - ready to trade!")
            
            elif msg_type == "FILL":
                qty = data.get("qty", 0)
                price = data.get("price", 0)
                side = data.get("side", "")
                order_id = data.get("order_id", "")
                
                if order_id in self.order_send_times:
                    fill_latency = (recv_time - self.order_send_times[order_id]) * 1000
                    self.fill_latencies.append(fill_latency)
                    del self.order_send_times[order_id]
                
                if side == "BUY":
                    self.inventory += qty
                    self.cash_flow -= qty * price
                else:
                    self.inventory -= qty
                    self.cash_flow += qty * price
                
                self.pnl = self.cash_flow + self.inventory * self.last_mid
                
                print(f"[{self.student_id}] FILL: {side} {qty} @ {price:.2f} | Inventory: {self.inventory} | PnL: {self.pnl:.2f}")
            
            elif msg_type == "ERROR":
                print(f"[{self.student_id}] ERROR: {data.get('message')}")
                
        except Exception as e:
            print(f"[{self.student_id}] Order response error: {e}")
    
    # =========================================================================
    # ERROR HANDLING
    # =========================================================================
    
    def _on_error(self, ws, error):
        if self.running:
            print(f"[{self.student_id}] WebSocket error: {error}")
    
    def _on_close(self, ws, close_status_code, close_msg):
        self.running = False
        print(f"[{self.student_id}] Connection closed (status: {close_status_code})")
    
    # =========================================================================
    # MAIN RUN LOOP
    # =========================================================================
    
    def run(self):
        """Main entry point - register, connect, and run."""
        if not self.register():
            return
        if not self.connect():
            return
        
        print(f"[{self.student_id}] Running... Press Ctrl+C to stop")
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            print(f"\n[{self.student_id}] Stopped by user")
        finally:
            self.running = False
            if self.market_ws:
                self.market_ws.close()
            if self.order_ws:
                self.order_ws.close()
            
            print(f"\n[{self.student_id}] Final Results:")
            print(f"  Orders Sent: {self.orders_sent}")
            print(f"  Inventory: {self.inventory}")
            print(f"  PnL: {self.pnl:.2f}")
            
            if self.step_latencies:
                print(f"\n  Step Latency (ms): Min: {min(self.step_latencies):.1f} Max: {max(self.step_latencies):.1f} Avg: {sum(self.step_latencies)/len(self.step_latencies):.1f}")
            if self.fill_latencies:
                print(f"\n  Fill Latency (ms): Min: {min(self.fill_latencies):.1f} Max: {max(self.fill_latencies):.1f} Avg: {sum(self.fill_latencies)/len(self.fill_latencies):.1f}")


# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Student Trading Algorithm",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  Local server:
    python student_algorithm.py --name team_alpha --password secret123 --scenario normal_market
    
  Deployed server (HTTPS):
    python student_algorithm.py --name team_alpha --password secret123 --scenario normal_market --host 3.98.52.120:8433 --secure
        """
    )
    
    parser.add_argument("--name", required=True, help="Your team name")
    parser.add_argument("--password", required=True, help="Your team password")
    parser.add_argument("--scenario", default="normal_market", help="Scenario to run")
    parser.add_argument("--host", default="localhost:8080", help="Server host:port")
    parser.add_argument("--secure", action="store_true", help="Use HTTPS/WSS (for deployed servers)")
    args = parser.parse_args()
    
    bot = TradingBot(
        student_id=args.name,
        host=args.host,
        scenario=args.scenario,
        password=args.password,
        secure=args.secure
    )
    
    bot.run()