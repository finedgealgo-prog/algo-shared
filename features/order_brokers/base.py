"""
base.py
───────
Formal contract for every adapter in order_brokers/ — the same "Kite-shaped"
surface features/dhan_broker.py's DhanAdapter and features/flattrade_broker.py's
FlatTradeAdapter already established by convention (see their docstrings: "a
KiteConnect-compatible interface so live_order_manager.py can use either Kite
or FlatTrade without any extra branching"), written down here as an ABC so the
*next* broker is built against one documented interface instead of reading
Dhan's file and guessing which parts matter.

Exact call sites this signature has to match (do not change a method's
signature here without checking these — they call every adapter positionally/
by-keyword exactly as declared below):
  - features/order_execution.py's place_broker_order() — the one shared
    "place an order, regardless of broker" function every live entry/exit,
    SL/TP, manual square-off and the order-pad endpoint funnels through.
  - algo.order/api.py's /broker/place, /broker/cancel, /broker/modify,
    /broker/orders routes.
  - features/live_order_manager.py's get_broker_for_trade() callers
    (poll_pending_order_fills, sync_positions_with_broker, etc).

Dhan/FlatTrade/KiteConnect are NOT retrofitted to subclass this — they predate
it, already work, and gain nothing from a cosmetic subclassing pass that
carries real regression risk for zero behaviour change. This ABC exists for
what comes after it.

Return shapes (identical across every adapter, regardless of broker):

  order dict (as returned by orders())
    order_id          str
    status             Kite-style: "OPEN" | "COMPLETE" | "CANCELLED" |
                        "REJECTED" | "TRIGGER PENDING"
    average_price      float — 0 until at least partially filled
    price               float — the limit price the order was placed/resting at
    trigger_price       float — 0 for plain LIMIT/MARKET orders
    quantity            int — total order quantity
    filled_quantity     int
    tradingsymbol       str
    exchange            str — "" for brokers with no exchange concept (e.g. Delta)
    transaction_type    "BUY" | "SELL"
    product             broker-native product/margin type (e.g. "MIS"/"NRML")
    last_price          float — average_price if filled, else last known price
    status_message      str — broker's own rejection/cancellation reason, "" otherwise
    order_type          display label: "Limit" | "Market" | "SL" | "SL-M"
    order_time          str — broker's own order-placed timestamp

  position dict (as returned by positions())
    tradingsymbol       str
    exchange            str
    quantity            int — signed: positive = long, negative = short
    average_price       float
    last_price          float
    product             str

  quote dict (as returned by quote())
    keyed by "EXCHANGE:SYMBOL" (or the broker's own native symbol string for a
    broker with no exchange concept), each value:
      {
        "last_price": float,
        "upper_circuit": float,
        "lower_circuit": float,
        "depth": {"buy": [{"price": float, "quantity": int}, ...], "sell": [...]},
      }
"""

from __future__ import annotations

from abc import ABC, abstractmethod


class BrokerAdapter(ABC):
    """Every broker adapter under order_brokers/ implements this. A caller
    holding any BrokerAdapter instance can place/modify/cancel orders, read
    the order book, read positions, and fetch quotes without knowing which
    broker it actually is — the one place that DOES know is the module-level
    `get_<broker>_instance()` / `_is_<broker>_doc()` pair each adapter file
    exports for its own credential-store lookup."""

    # ── orders ───────────────────────────────────────────────────────────────

    @abstractmethod
    def place_order(
        self,
        tradingsymbol: str,
        exchange: str,
        transaction_type: str,      # "BUY" | "SELL"
        quantity: int,
        order_type: str,            # "LIMIT" | "MARKET" | "SL" | "SL-M"
        product: str,                # broker-native product/margin type
        variety: str = "regular",
        price: float = 0.0,
        trigger_price: float = 0.0,
        validity: str = "DAY",
        **broker_kwargs,
    ) -> str:
        """Places an order. Returns the broker's own order id as a string.
        Raises on any rejection/transport failure — callers (see
        order_execution.place_broker_order) catch broadly and never assume
        a returned value means anything other than "the broker accepted this
        for processing", not "it filled"."""
        raise NotImplementedError

    @abstractmethod
    def modify_order(
        self,
        variety: str = "regular",
        order_id: str = "",
        order_type: str = "LIMIT",
        quantity: int | None = None,
        price: float = 0.0,
        trigger_price: float = 0.0,
        validity: str = "DAY",
        exchange: str = "",
        tradingsymbol: str = "",
    ) -> str:
        """Modifies a resting order in place. Returns the (possibly
        broker-reissued) order id as a string."""
        raise NotImplementedError

    @abstractmethod
    def cancel_order(self, variety: str = "regular", order_id: str = "") -> str:
        """Cancels a resting order. Returns the order id as a string."""
        raise NotImplementedError

    @abstractmethod
    def orders(self) -> list[dict]:
        """Returns the account's order book — see module docstring for the
        per-order dict shape. Never raises on a broker-side lookup failure;
        returns [] instead so a transient order-book fetch failure can't
        crash whatever's polling it."""
        raise NotImplementedError

    # ── positions / quotes ───────────────────────────────────────────────────

    @abstractmethod
    def positions(self) -> list[dict]:
        """Returns net open positions — see module docstring for the
        per-position dict shape."""
        raise NotImplementedError

    @abstractmethod
    def quote(self, symbols: list[str]) -> dict:
        """Returns live last-price + depth for each requested symbol — see
        module docstring for the per-symbol dict shape. Every requested
        symbol gets an entry even on a lookup miss (empty depth), never a
        KeyError for callers that index straight into the result."""
        raise NotImplementedError
