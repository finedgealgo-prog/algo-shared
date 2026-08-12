"""
brokers/
────────
One file per broker, nothing else — the actual BrokerAdapter implementations
(see ../base.py for the shared contract they all implement). Keeping this
folder broker-files-only (no base classes, no shared helpers) means adding
broker #3 is always the same move: drop a new module in here, no other
directory to touch.
"""
