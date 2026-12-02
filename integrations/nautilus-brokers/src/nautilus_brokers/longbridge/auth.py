"""Select an API-key credential for one Longbridge account channel."""

import base64
import json
import os
from hashlib import sha256

from longbridge.openapi import Config


PAPER_CHANNEL = "lb_papertrading"


def require_env(name):
    value = os.getenv(name)
    if not value:
        raise ValueError(f"Set {name} for Longbridge")
    return value


def token_account(token):
    # The broker authenticates the unchanged credential. Reading its claims here
    # prevents selecting an incompatible credential before opening any context.
    try:
        _, payload, _ = token.split(".")
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        subject = claims.get("sub", {})
        if isinstance(subject, str):
            try:
                subject = json.loads(subject)
            except ValueError:
                subject = {}
        if not isinstance(subject, dict):
            subject = {}
        channels = {v.strip() for v in (claims.get("ac"), claims.get("account_channel"), subject.get("account_channel"))
                    if isinstance(v, str) and v.strip()}
        if len(channels) == 1:
            account = claims.get("aid") or subject.get("aaid") or subject.get("account_id")
            return channels.pop(), account
    except (ValueError, TypeError, AttributeError):
        pass
    raise ValueError("Cannot identify the Longbridge access token account channel")


def selected_account(mode):
    if mode not in {"paper", "real"}:
        raise ValueError("Longbridge mode must be paper or real")
    token = require_env(f"LONGBRIDGE_{mode.upper()}_ACCESS_TOKEN")
    key = require_env("LONGBRIDGE_APP_KEY")
    secret = require_env("LONGBRIDGE_APP_SECRET")
    paper = mode == "paper"
    channel, account = token_account(token)
    # Match the routing algorithm in longbridge-geo's DcRegion::from_credentials.
    is_us = any(value.removeprefix("Bearer ").startswith("us_") for value in (key, secret, token))
    if (channel == PAPER_CHANNEL) != paper or (is_us and paper):
        raise ValueError(f"Longbridge token account channel or region does not match {mode} mode")
    cfg = Config.from_apikey(key, secret, token, enable_papertrading=paper, enable_print_quote_packages=False)
    # If the broker omitted an account identifier, bind local state to the exact
    # credential (renewal creates a fresh namespace) instead of merging accounts.
    identity = f"{key}|{channel}|{account or token}"
    account_key = sha256(identity.encode()).hexdigest()[:20]
    return cfg, channel, account_key, is_us


def build_sdk_config(mode):
    return selected_account(mode)[0]
