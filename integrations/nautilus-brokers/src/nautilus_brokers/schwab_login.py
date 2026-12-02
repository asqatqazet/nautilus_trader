"""Authorize Schwab in a local browser and optionally list linked account hashes."""

import argparse
import os
from pathlib import Path

from schwab.auth import easy_client


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--callback-url", required=True, help="Exact callback URI registered with Schwab")
    parser.add_argument("--accounts", action="store_true", help="Display linked account hashes locally")
    args = parser.parse_args(argv)
    required = ("SCHWAB_APP_KEY", "SCHWAB_APP_SECRET", "SCHWAB_TOKEN_PATH")
    missing = [key for key in required if not os.getenv(key)]
    if missing:
        parser.error(f"Set these environment variables: {', '.join(missing)}")
    path = Path(os.environ["SCHWAB_TOKEN_PATH"]).expanduser()
    old_mask = os.umask(0o077)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            path.chmod(0o600)
        client = easy_client(
            api_key=os.environ["SCHWAB_APP_KEY"],
            app_secret=os.environ["SCHWAB_APP_SECRET"],
            callback_url=args.callback_url,
            token_path=str(path),
        )
        print(f"OAuth token file: {path}")
        if args.accounts:
            response = client.get_account_numbers()
            response.raise_for_status()
            for account in response.json():
                print(f"…{account['accountNumber'][-4:]}  {account['hashValue']}")
    finally:
        os.umask(old_mask)
