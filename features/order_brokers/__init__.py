"""
order_brokers
─────────────
  base.py            — BrokerAdapter contract every broker implements
  brokers/            — one file per broker, nothing else (brokers/delta_exchange.py, ...)

Every broker file in brokers/ implements the same BrokerAdapter surface (see
base.py) — order placement, order book, positions, quotes, and (where the
broker has its own separate asset class, like Delta's crypto derivatives)
market data too.

Existing NSE equity/F&O adapters (features/dhan_broker.py,
features/flattrade_broker.py, features/kite_broker.py) predate this package
and already work in production — they are intentionally left where they are,
not moved here. Every *new* broker integration should live in
brokers/<broker_name>.py instead, following brokers/delta_exchange.py's shape.
"""
