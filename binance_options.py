import asyncio
import hmac
import hashlib
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN, getcontext
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlencode

import aiohttp
import websockets

BINANCE_API_KEY = ""
BINANCE_API_SECRET = ""


getcontext().prec = 50

LOG = logging.getLogger("binance_options_bot")

EAPI_BASE = "https://eapi.binance.com"
WS_PUBLIC_BASE = "wss://fstream.binance.com/public"
WS_PRIVATE_BASE = "wss://fstream.binance.com/private"

DEFAULT_QTY = Decimal("0.05")
RUN_SECONDS = 10 * 60


# ------------------------- Symbol parsing / normalization -------------------------


def parse_option_symbol(s: str) -> Tuple[str, str, int, str]:
    """
    Returns: (underlying, yymmdd, strike_int, side_letter)
    side_letter: 'C' or 'P'
    Accepts:
      - BTC-260220-67000-P
      - btc-260220-67000-p
    """
    raw = s.strip()
    s2 = raw.replace("_", "-").replace("/", "-").strip()

    m = re.match(r"^\s*([A-Za-z]+)\s*-\s*(\d{6})\s*-\s*(\d+(?:\.\d+)?)\s*-\s*([cCpP])\s*$", s2)
    if m:
        und = m.group(1).upper()
        yymmdd = m.group(2)
        strike = int(Decimal(m.group(3)).to_integral_value(rounding=ROUND_DOWN))
        side = m.group(4).upper()
        return und, yymmdd, strike, side
    
    print("ошибка парсинга")
    return None


def rest_symbol(und: str, yymmdd: str, strike: int, side: str) -> str:
    # EAPI examples use BTC-200730-9000-C, i.e. uppercase with dashes. :contentReference[oaicite:5]{index=5}
    return f"{und.upper()}-{yymmdd}-{strike}-{side.upper()}"


def ws_symbol(rest_sym: str) -> str:
    # Options WS streams require lowercase symbol names. :contentReference[oaicite:6]{index=6}
    return rest_sym.lower()


# ------------------------- Exchange filters (tick/step) -------------------------

@dataclass(frozen=True)
class SymbolFilters:
    symbol: str
    tick_size: Decimal
    step_size: Decimal
    min_price: Optional[Decimal] = None
    max_price: Optional[Decimal] = None
    min_qty: Optional[Decimal] = None
    max_qty: Optional[Decimal] = None


def _dec(x: Any) -> Decimal:
    return Decimal(str(x))


def quantize_down(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        return value
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def clamp(value: Decimal, lo: Optional[Decimal], hi: Optional[Decimal]) -> Decimal:
    if lo is not None and value < lo:
        return lo
    if hi is not None and value > hi:
        return hi
    return value


# ------------------------- EAPI REST client -------------------------

class EapiClient:
    def __init__(self, api_key: str, api_secret: str):
        self.api_key = api_key
        self.api_secret = api_secret.encode("utf-8")
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=10),
            headers={"X-MBX-APIKEY": api_key},
        )

    async def close(self):
        await self.session.close()

    def _sign(self, query: str) -> str:
        return hmac.new(self.api_secret, query.encode("utf-8"), hashlib.sha256).hexdigest()

    async def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        signed: bool = False,
    ) -> Any:
        params = dict(params or {})
        if signed:
            params.setdefault("timestamp", int(time.time() * 1000))
            params.setdefault("recvWindow", 5000)
            query = urlencode(params, doseq=True)
            params["signature"] = self._sign(query)
        url = f"{EAPI_BASE}{path}"

        if not "exchangeInfo" in path:
            # Print exactly what we send (high transparency for trading scripts)
            LOG.info("REST %s %s params=%s signed=%s", method, url, params, signed)

        async with self.session.request(method, url, params=params) as r:
            text = await r.text()
            # Print raw response always
            print(f"\n[REST RECV] {method} {path} status={r.status}\n{text}\n")
            r.raise_for_status()
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                return text

    # Public
    async def exchange_info(self) -> Any:
        # GET /eapi/v1/exchangeInfo :contentReference[oaicite:7]{index=7}
        return await self._request("GET", "/eapi/v1/exchangeInfo", signed=False)

    # User data stream
    async def start_listen_key(self) -> str:
        # POST /eapi/v1/listenKey :contentReference[oaicite:8]{index=8}
        data = await self._request("POST", "/eapi/v1/listenKey", signed=False)
        return data["listenKey"]

    async def keepalive_listen_key(self) -> Any:
        # PUT /eapi/v1/listenKey :contentReference[oaicite:9]{index=9}
        return await self._request("PUT", "/eapi/v1/listenKey", signed=False)

    async def close_listen_key(self) -> Any:
        # DELETE /eapi/v1/listenKey :contentReference[oaicite:10]{index=10}
        return await self._request("DELETE", "/eapi/v1/listenKey", signed=False)

    # Trading
    async def new_order(
        self,
        symbol: str,
        side: str,
        quantity: Decimal,
        price: Decimal,
        time_in_force: str = "GTC",
        new_order_resp_type: str = "RESULT",
        client_order_id: Optional[str] = None,
    ) -> Any:
        # POST /eapi/v1/order :contentReference[oaicite:11]{index=11}
        params: Dict[str, Any] = {
            "symbol": symbol,
            "side": side,
            "type": "LIMIT",
            "timeInForce": time_in_force,
            "quantity": str(quantity),
            "price": str(price),
            "newOrderRespType": new_order_resp_type,
        }
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        return await self._request("POST", "/eapi/v1/order", params=params, signed=True)

    async def cancel_order(
        self,
        symbol: str,
        order_id: Optional[int] = None,
        orig_client_order_id: Optional[str] = None,
    ) -> Any:
        # DELETE /eapi/v1/order (options cancel; see Options trade docs list) :contentReference[oaicite:12]{index=12}
        params: Dict[str, Any] = {"symbol": symbol}
        if order_id is not None:
            params["orderId"] = int(order_id)
        if orig_client_order_id is not None:
            params["origClientOrderId"] = orig_client_order_id
        return await self._request("DELETE", "/eapi/v1/order", params=params, signed=True)


async def load_symbol_filters(eapi: EapiClient, symbols: List[str]) -> Dict[str, SymbolFilters]:
    info = await eapi.exchange_info()
    wanted = set(symbols)
    out: Dict[str, SymbolFilters] = {}

    for s in info.get("optionSymbols", []) or info.get("symbols", []) or []:
        sym = s.get("symbol")
        if sym not in wanted:
            continue

        tick = None
        step = None
        minp = maxp = minq = maxq = None

        for f in s.get("filters", []):
            ftype = f.get("filterType")
            if ftype in ("PRICE_FILTER", "PRICE"):
                tick = _dec(f.get("tickSize"))
                minp = _dec(f.get("minPrice")) if f.get("minPrice") is not None else None
                maxp = _dec(f.get("maxPrice")) if f.get("maxPrice") is not None else None
            if ftype in ("LOT_SIZE", "LOT"):
                step = _dec(f.get("stepSize"))
                minq = _dec(f.get("minQty")) if f.get("minQty") is not None else None
                maxq = _dec(f.get("maxQty")) if f.get("maxQty") is not None else None

        if tick is None or step is None:
            raise RuntimeError(f"Missing tick/step for {sym}. Filters: {s.get('filters')}")

        out[sym] = SymbolFilters(
            symbol=sym,
            tick_size=tick,
            step_size=step,
            min_price=minp,
            max_price=maxp,
            min_qty=minq,
            max_qty=maxq,
        )

    missing = wanted - set(out.keys())
    if missing:
        raise RuntimeError(f"exchangeInfo: missing symbols {sorted(missing)}")
    return out


# ------------------------- WebSocket consumers -------------------------

@dataclass
class TopOfBook:
    bid: Optional[Decimal] = None
    ask: Optional[Decimal] = None


async def public_ws_consumer(
    ws_symbols: List[str],
    top: Dict[str, TopOfBook],
    stop: asyncio.Event,
):
    # Combined streams: /stream?streams=... :contentReference[oaicite:13]{index=13}
    streams = []
    for sym in ws_symbols:
        streams.append(f"{sym}@depth@100ms")
        streams.append(f"{sym}@bookTicker")  # best bid/ask :contentReference[oaicite:14]{index=14}

    url = f"{WS_PUBLIC_BASE}/stream?streams=" + "/".join(streams)
    LOG.info("PUBLIC WS connect %s", url)

    async with websockets.connect(url, ping_interval=60, ping_timeout=30, max_queue=4096) as ws:
        while not stop.is_set():
            msg = await ws.recv()
            print(f"\n[WS PUBLIC RECV]\n{msg}\n")
            # сюда приходят
            # {"stream":"btc-260220-67000-p@depth@100ms","data":{"e":"depthUpdate","E":1771480923935,"T":1771480923856,"s":"BTC-260220-67000-P","U":6649194767,"u":6649194772,"pu":6649194760,"b":[],"a":[["750.000","7.10"],["755.000","3.75"]]}}
            # {"stream":"btc-260220-67000-p@bookTicker","data":{"e":"bookTicker","u":6649194793,"s":"BTC-260220-67000-P","b":"730.000","B":"1.46","a":"745.000","A":"2.62","T":1771480923972,"E":1771480923972}}

            data = json.loads(msg)

            # Combined stream wrapper: {"stream":"...","data":{...}}
            payload = data.get("data", {})
            event_type = payload.get("e")
            sym = payload.get("s")
            if sym:
                sym = sym.lower()  # match ws_symbol

            if event_type == "bookTicker" and sym in top:
                # payload contains: b,B,a,A :contentReference[oaicite:15]{index=15}
                b = payload.get("b")
                a = payload.get("a")
                try:
                    top[sym].bid = _dec(b) if b is not None else None
                    top[sym].ask = _dec(a) if a is not None else None
                except Exception:
                    # keep printing raw; ignore parse errors
                    pass


async def private_ws_consumer(listen_key: str, stop: asyncio.Event):
    # Options user data stream base mentions connection method; we use fstream private ws. :contentReference[oaicite:16]{index=16}
    url = f"{WS_PRIVATE_BASE}/ws/{listen_key}"
    LOG.info("PRIVATE WS connect %s", url)

    async with websockets.connect(url, ping_interval=60, ping_timeout=30, max_queue=4096) as ws:
        while not stop.is_set():
            msg = await ws.recv()
            print(f"\n[WS PRIVATE RECV]\n{msg}\n")
            # сюда приходит:
            # {"e":"GREEK_UPDATE","E":1771480924059,"T":1771480924059,"G":[{"u":"BTCUSDT","d":"-0.02578727","g":"0.00001147","t":"-16.00634424","v":"0.72602041"}]}
            # {"e":"ACCOUNT_UPDATE","E":1771480924059,"T":1771480827873,"eq":"105.75856262","aeq":"105.75856262","b":"68.90736262","m":"36.85120000","u":"-0.64880000","i":"0.00000000","M":"0.00000000"}
            # {"e":"ORDER_TRADE_UPDATE","E":1771480930085,"T":1771480930076,"o":{"s":"BTC-260220-67000-P","c":"","S":"BUY","o":"LIMIT","f":"GTC","q":"0.05","p":"745","ap":"0","x":"NEW","X":"NEW","i":4357099,"l":"0","z":"0.05","L":"0","N":"USDT","n":"0","T":1771480930076,"t":0,"b":"0.05","a":"0","m":false,"R":false,"ot":"LIMIT","rp":"0","er":"0"}}
            # {"e":"BALANCE_POSITION_UPDATE","E":1771480930085,"T":1771480930079,"m":"ORDER","B":[{"a":"USDT","b":"30.85449597","bc":"0"}],"P":[{"s":"BTC-260220-67000-P","c":"0.10","p":"74.75000000","a":"747.50000000"}]}



async def listenkey_keepalive_loop(eapi: EapiClient, stop: asyncio.Event):
    # listenKey valid 60 minutes; keepalive extends it. :contentReference[oaicite:17]{index=17}
    # Keepalive every 30 minutes (conсервативно)
    while not stop.is_set():
        await asyncio.sleep(30 * 60)
        if stop.is_set():
            break
        try:
            await eapi.keepalive_listen_key()
        except Exception as e:
            LOG.warning("listenKey keepalive error: %r", e)


# ------------------------- Trading logic -------------------------

def make_client_order_id(prefix: str, sym: str) -> str:
    # short + unique, safe for retries/dedup
    return f"{prefix}-{sym}-{int(time.time()*1000)}"


def prepare_price(filters: SymbolFilters, raw_price: Decimal) -> Decimal:
    p = clamp(raw_price, filters.min_price, filters.max_price)
    p = quantize_down(p, filters.tick_size)
    # Ensure not below minPrice after quantize_down (could happen if minPrice not aligned)
    if filters.min_price is not None and p < filters.min_price:
        p = filters.min_price
        p = quantize_down(p, filters.tick_size)
    return p


def prepare_qty(filters: SymbolFilters, raw_qty: Decimal) -> Decimal:
    q = clamp(raw_qty, filters.min_qty, filters.max_qty)
    q = quantize_down(q, filters.step_size)
    if filters.min_qty is not None and q < filters.min_qty:
        q = filters.min_qty
        q = quantize_down(q, filters.step_size)
    return q


async def wait_for_books(
    ws_syms: List[str],
    top: Dict[str, TopOfBook],
    timeout_s: float = 20.0,
):
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        ready = True
        for s in ws_syms:
            tob = top[s]
            if tob.bid is None or tob.ask is None:
                ready = False
                break
        if ready:
            return
        await asyncio.sleep(0.05)
    raise TimeoutError("Timeout waiting for bid/ask for all symbols")


async def place_then_cancel_then_replace(
    eapi: EapiClient,
    rest_syms: List[str],
    ws_syms: List[str],
    filters_map: Dict[str, SymbolFilters],
    top: Dict[str, TopOfBook],
):
    # 1) дождаться bid/ask
    await wait_for_books(ws_syms, top)

    # 2) place BUY @ bid/2
    placed: List[Tuple[str, int]] = []
    for rest_sym, ws_sym in zip(rest_syms, ws_syms):
        f = filters_map[rest_sym]
        bid = top[ws_sym].bid
        if bid is None:
            continue
        raw_price = bid / Decimal("2")
        px = prepare_price(f, raw_price)
        qty = prepare_qty(f, DEFAULT_QTY)

        cid = make_client_order_id("b2", rest_sym)
        resp = await eapi.new_order(
            symbol=rest_sym,
            side="BUY",
            quantity=qty,
            price=px,
            client_order_id=cid,
        )
        # orderId обычно в ответе при RESULT
        oid = int(resp.get("orderId")) if isinstance(resp, dict) and resp.get("orderId") is not None else None
        if oid is not None:
            placed.append((rest_sym, oid))

    # небольшая пауза, чтобы успели прийти user events
    await asyncio.sleep(2.0)

    # 3) cancel
    for sym, oid in placed:
        try:
            await eapi.cancel_order(symbol=sym, order_id=oid)
        except Exception as e:
            LOG.warning("cancel failed %s %s: %r", sym, oid, e)

    await asyncio.sleep(2.0)

    # 4) place BUY @ ask
    for rest_sym, ws_sym in zip(rest_syms, ws_syms):
        f = filters_map[rest_sym]
        ask = top[ws_sym].ask
        if ask is None:
            continue
        px = prepare_price(f, ask)
        qty = prepare_qty(f, DEFAULT_QTY)

        cid = make_client_order_id("ask", rest_sym)
        await eapi.new_order(
            symbol=rest_sym,
            side="BUY",
            quantity=qty,
            price=px,
            client_order_id=cid,
        )


# ------------------------- Main -------------------------

async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    api_key = BINANCE_API_KEY
    api_secret = BINANCE_API_SECRET

    # Пример входных строк (замени на свои)
    INPUT_OPTIONS = [
        # "BTC 20 февраля 2026 put 67000",
        "BTC-260221-67000-P",
    ]

    # parse + normalize
    parsed = [parse_option_symbol(x) for x in INPUT_OPTIONS]
    rest_syms = [rest_symbol(*p) for p in parsed]
    ws_syms = [ws_symbol(s) for s in rest_syms]

    print("\n[SYMBOLS]")
    for i, raw in enumerate(INPUT_OPTIONS):
        print(f"  raw={raw!r}  rest={rest_syms[i]}  ws={ws_syms[i]}")
    print()

    eapi = EapiClient(api_key, api_secret)

    # load filters (tickSize/stepSize)
    filters_map = await load_symbol_filters(eapi, rest_syms)
    print("\n[FILTERS]")
    for s in rest_syms:
        f = filters_map[s]
        print(f"  {s}: tick={f.tick_size} step={f.step_size} minP={f.min_price} minQ={f.min_qty}")
    print()

    # user data stream
    listen_key = await eapi.start_listen_key()
    print(f"\n[LISTEN_KEY] {listen_key}\n")

    stop = asyncio.Event()

    # top-of-book state
    top: Dict[str, TopOfBook] = {s: TopOfBook() for s in ws_syms}

    # tasks
    tasks = [
        asyncio.create_task(public_ws_consumer(ws_syms, top, stop)),
        asyncio.create_task(private_ws_consumer(listen_key, stop)),
        asyncio.create_task(listenkey_keepalive_loop(eapi, stop)),
    ]

    # trading flow task
    # async def trade_flow():
    #     try:
    #         await place_then_cancel_then_replace(eapi, rest_syms, ws_syms, filters_map, top)
    #     except Exception as e:
    #         LOG.exception("trade flow error: %r", e)

    # tasks.append(asyncio.create_task(trade_flow()))

    # run for 10 minutes
    try:
        await asyncio.sleep(RUN_SECONDS)
    finally:
        stop.set()
        # best-effort close listenKey
        try:
            await eapi.close_listen_key()
        except Exception as e:
            LOG.warning("close listenKey error: %r", e)

        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await eapi.close()


if __name__ == "__main__":
    asyncio.run(main())
