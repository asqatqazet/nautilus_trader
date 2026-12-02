"""Offline route check and read-only quote monitor."""

import argparse
import os
from importlib.metadata import version

from nautilus_trader.common.actor import Actor
from nautilus_trader.model.identifiers import ClientId, InstrumentId, Symbol, Venue

from .node import build_node


class QuoteMonitor(Actor):
    def __init__(self, instrument_ids: list[InstrumentId]):
        super().__init__()
        self.instrument_ids = instrument_ids

    def on_start(self):
        for instrument_id in self.instrument_ids:
            self.subscribe_quote_ticks(instrument_id)

    def on_quote_tick(self, tick):
        print(f"{tick.instrument_id}  bid {tick.bid_price} × {tick.bid_size}"
              f"  ask {tick.ask_price} × {tick.ask_size}", flush=True)

    def on_stop(self):
        for instrument_id in self.instrument_ids:
            self.unsubscribe_quote_ticks(instrument_id)


def watch(node, monitor):
    node.trader.add_actor(monitor)
    config = node._config
    startup_window = (config.timeout_connection + config.timeout_reconciliation
                      + config.timeout_portfolio + 1)
    failed = False

    def check_startup():
        nonlocal failed
        # A v1 kernel can leave its event queues running after recording a
        # connection or reconciliation timeout. Exit the read-only CLI in that case.
        if not monitor.is_running:
            failed = True
            node.stop()

    timer = node.get_event_loop().call_later(startup_window, check_startup)
    try:
        node.run(raise_exception=True)
    finally:
        timer.cancel()
    if failed:
        raise SystemExit("Broker monitor could not start. See the connection and reconciliation log.")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "watch"))
    parser.add_argument("broker", choices=("schwab", "longbridge"))
    parser.add_argument("--mode", choices=("paper", "real", "local-paper"), default="paper")
    parser.add_argument("--symbol", action="append", dest="symbols",
                        help="Broker symbol, e.g. AAPL (Schwab) or AAPL.US (Longbridge). Repeatable.")
    args = parser.parse_args(argv)
    if args.action == "watch":
        if args.broker == "schwab":
            required = ["SCHWAB_APP_KEY", "SCHWAB_APP_SECRET", "SCHWAB_TOKEN_PATH"]
            if args.mode == "real":
                required.append("SCHWAB_ACCOUNT_HASH")
        else:
            token_mode = "PAPER" if args.mode == "paper" else "REAL"
            required = ["LONGBRIDGE_APP_KEY", "LONGBRIDGE_APP_SECRET",
                        f"LONGBRIDGE_{token_mode}_ACCESS_TOKEN"]
        missing = [key for key in required if not os.getenv(key)]
        if missing:
            parser.error(f"Set these environment variables: {', '.join(missing)}")
    symbols = args.symbols or ["AAPL" if args.broker == "schwab" else "AAPL.US"]
    venue = Venue(args.broker.upper())
    node = build_node(args.broker, args.mode, symbols,
                      log_level="WARNING" if args.action == "check" else "INFO")
    try:
        if args.action == "check":
            data = node.kernel.data_engine.routing_map[venue]
            execution = node.kernel.exec_engine._clients[ClientId(venue.value)]
            print(f"NautilusTrader {version('nautilus_trader')} | {venue} | {args.mode} | "
                  f"data={type(data).__name__} | execution={type(execution).__name__} | offline")
            return
        monitor = QuoteMonitor([
            InstrumentId(Symbol(s.strip().upper()), venue) for s in dict.fromkeys(symbols)
        ])
        watch(node, monitor)
    finally:
        node.kernel.cancel_all_tasks()
        node.dispose()


if __name__ == "__main__":
    main()
