"""Static CI guard: the v2 package must stay paper-only.

Rejects live trading/order-submission/signing/wallet/credential code and
authenticated order endpoints while allowing the SQLite paper ledger schema
(``orders``/``fills``/``positions`` table names and columns) and public
market-data endpoints.
"""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest

ROOT = Path(__file__).resolve().parents[1]
PACKAGE_DIR = ROOT / "src" / "crossedge_v2"
CONFIG_DIR = ROOT / "config" / "v2"

BANNED_IMPORT_ROOTS = {
    "web3", "eth_account", "eth_keys", "eth_abi", "eth_utils", "solders",
    "solana", "anchorpy", "ccxt", "binance", "coinbase", "py_clob_client",
    "clob", "polymarket", "ape", "brownie", "ethers", "bitcoin",
    "ecdsa", "coincurve", "cryptography", "nacl", "hmac", "jwt",
    "oauthlib", "keyring", "requests_oauthlib", "safe_python_sdk",
}

BANNED_CALL_NAMES = {
    "place_order", "create_order", "create_and_post_order", "post_order",
    "submit_order", "send_order", "cancel_order", "cancel_orders",
    "cancel_all_orders", "cancel_all", "sign_order", "sign_transaction",
    "sign_message", "sign_typed_data", "sign_order_struct",
    "personal_sign", "eth_sign", "send_transaction",
    "send_raw_transaction", "send_transaction_sync", "transfer",
    "withdraw", "create_api_key", "create_api_keys",
    "create_or_derive_api_creds", "derive_api_key", "derive_api_secret",
    "set_api_creds", "fetch_balance", "fetch_positions",
    "get_balance", "get_positions", "get_wallet_address",
}

# Mutating HTTP verbs have no place in a public market-data recorder.
BANNED_HTTP_VERBS = {"post", "put", "patch", "delete"}

BANNED_IDENTIFIERS = {
    "private_key", "privatekey", "api_key", "apikey", "api_secret",
    "apisecret", "secret_key", "secretkey", "access_key", "access_token",
    "auth_token", "session_token", "passphrase", "mnemonic", "seed_phrase",
    "wallet_key", "wallet_private_key", "signing_key", "oauth_token",
    "credentials",
}

BANNED_URL_HOSTS = {
    "api.binance.com", "api.coinbase.com", "api.kraken.com",
    "clob.polymarket.com", "api.polymarket.com", "ws-api.binance.com",
}

BANNED_URL_PATH_PARTS = {
    "order", "orders", "trade", "trades", "withdraw", "withdrawal",
    "transfer", "wallet", "auth", "login", "apikey", "api-key",
}

BANNED_TEXT_MARKERS = (
    "x-mbx-apikey", "cb-access-key", "cb-access-sign",
    "cb-access-passphrase", "poly_api_key", "poly_signature",
    "authorization", "bearer ",
)

BANNED_CONFIG_KEYS = {
    "private_key", "api_key", "api_secret", "secret_key", "passphrase",
    "mnemonic", "seed_phrase", "wallet", "wallet_key", "credentials",
    "signature", "access_token", "auth_token", "session_token",
}

_SAFE_PUBLIC_URL_RE = re.compile(r"^(?:https?|wss?)://", re.I)


def _docstring_constant_ids(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef,
                             ast.FunctionDef, ast.AsyncFunctionDef)):
            body = getattr(node, "body", [])
            if body and isinstance(body[0], ast.Expr) \
                    and isinstance(body[0].value, ast.Constant) \
                    and isinstance(body[0].value.value, str):
                ids.add(id(body[0].value))
    return ids


def _assert_safe_string(text: str, where: str) -> None:
    lowered = text.lower()
    for marker in BANNED_TEXT_MARKERS:
        if marker in lowered:
            raise AssertionError(
                f"{where}: prohibited credential/auth header marker {marker!r}")
    if not _SAFE_PUBLIC_URL_RE.match(text.strip()):
        return
    try:
        parts = urlsplit(text.strip())
    except ValueError:
        return
    host = (parts.hostname or "").lower()
    if parts.username or parts.password:
        raise AssertionError(f"{where}: URL contains embedded credentials")
    if host in BANNED_URL_HOSTS:
        raise AssertionError(f"{where}: prohibited authenticated endpoint host {host!r}")
    segments = {seg.lower() for seg in parts.path.split("/") if seg}
    bad = segments & BANNED_URL_PATH_PARTS
    if bad:
        raise AssertionError(
            f"{where}: prohibited order/trading/auth endpoint path {sorted(bad)}")
    if any(marker.replace(" ", "") in text.lower().replace(" ", "")
           for marker in BANNED_TEXT_MARKERS):
        raise AssertionError(f"{where}: prohibited credential material in URL")


def _scan_tree(tree: ast.AST, rel: str) -> list[str]:
    problems: list[str] = []
    docstrings = _docstring_constant_ids(tree)
    for node in ast.walk(tree):
        line = getattr(node, "lineno", 1)
        where = f"{rel}:{line}"
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".", 1)[0]
                if root in BANNED_IMPORT_ROOTS:
                    problems.append(f"{where}: prohibited import {alias.name!r}")
        elif isinstance(node, ast.ImportFrom):
            module = (node.module or "").split(".", 1)[0]
            if module in BANNED_IMPORT_ROOTS:
                problems.append(f"{where}: prohibited import from {node.module!r}")
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if node.name.lower() in BANNED_CALL_NAMES:
                problems.append(f"{where}: prohibited definition {node.name!r}")
        elif isinstance(node, ast.arg):
            if node.arg.lower() in BANNED_IDENTIFIERS:
                problems.append(f"{where}: prohibited parameter {node.arg!r}")
        elif isinstance(node, ast.keyword):
            if node.arg is not None and node.arg.lower() in BANNED_IDENTIFIERS:
                problems.append(f"{where}: prohibited keyword {node.arg!r}")
        elif isinstance(node, ast.Name):
            if node.id.lower() in BANNED_IDENTIFIERS:
                problems.append(f"{where}: prohibited identifier {node.id!r}")
        elif isinstance(node, ast.Attribute):
            if node.attr.lower() in BANNED_IDENTIFIERS:
                problems.append(f"{where}: prohibited attribute {node.attr!r}")
        elif isinstance(node, ast.Call):
            func = node.func
            name = func.id if isinstance(func, ast.Name) else (
                func.attr if isinstance(func, ast.Attribute) else None)
            if name is not None and name.lower() in BANNED_CALL_NAMES:
                problems.append(f"{where}: prohibited call {name!r}")
            if name is not None and name.lower() in BANNED_HTTP_VERBS:
                problems.append(
                    f"{where}: mutating HTTP call .{name}() is not allowed "
                    "for a read-only public-data recorder")
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) in docstrings:
                continue
            try:
                _assert_safe_string(node.value, where)
            except AssertionError as exc:
                problems.append(str(exc))
    return problems


def _scan_python(path: Path) -> list[str]:
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(path))
    return _scan_tree(tree, path.relative_to(ROOT).as_posix())


def _scan_config_tree(value: Any, where: str, problems: list[str]) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            key_l = str(key).lower()
            child_where = f"{where}.{key}"
            if key_l in BANNED_CONFIG_KEYS or any(
                token in key_l for token in
                ("private_key", "api_key", "api_secret", "secret_key",
                 "passphrase", "mnemonic", "seed_phrase", "wallet_key")
            ):
                problems.append(f"{child_where}: prohibited credential/config key")
            if key_l == "chainlink_live_enabled" and child is not False:
                problems.append(
                    f"{child_where}: live Chainlink must be explicitly false")
            _scan_config_tree(child, child_where, problems)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            _scan_config_tree(child, f"{where}[{index}]", problems)
    elif isinstance(value, str):
        try:
            _assert_safe_string(value, where)
        except AssertionError as exc:
            problems.append(str(exc))


def test_no_live_trading_signing_wallet_or_order_endpoint_code():
    assert PACKAGE_DIR.is_dir(), "crossedge_v2 package directory is missing"
    assert CONFIG_DIR.is_dir(), "config/v2 directory is missing"
    assert (CONFIG_DIR / "recorder.json").exists()

    problems: list[str] = []
    python_files = sorted(PACKAGE_DIR.rglob("*.py"))
    assert python_files, "no Python files found in crossedge_v2"
    for path in python_files:
        problems.extend(_scan_python(path))

    config_files = sorted(CONFIG_DIR.rglob("*.json"))
    assert config_files, "no JSON files found under config/v2"
    for path in config_files:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            problems.append(f"{path}: invalid JSON: {exc}")
            continue
        rel = path.relative_to(ROOT).as_posix()
        _scan_config_tree(payload, rel, problems)

    assert problems == [], "Prohibited live-trading code/config found:\n" + "\n".join(
        problems)


def test_static_guard_rejects_representative_prohibited_snippets():
    # The guard is not vacuous: representative live-trading snippets fail.
    bad_snippets = [
        "import web3\n",
        "from eth_account import Account\n",
        "def sign_order(order):\n    return order\n",
        "def place_order(client, payload):\n    return client.post('/order', json=payload)\n",
        "URL = 'https://api.binance.com/api/v3/order'\n",
        "URL = 'https://clob.polymarket.com/order'\n",
        "HEADERS = {'X-MBX-APIKEY': 'x'}\n",
        "private_key = 'abc'\n",
    ]
    for index, snippet in enumerate(bad_snippets):
        tree = ast.parse(snippet)
        problems = _scan_tree(tree, f"<snippet-{index}>")
        assert problems, f"static guard failed to reject snippet {index}: {snippet!r}"
