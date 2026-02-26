import os
import asyncio
import time
import ccxt.pro as ccxtpro


def p(tag, obj):
    print(f"\n===== {tag} =====")
    # "как есть полностью"
    print(obj)


class BybitOptionsBot:
    def __init__(self):

        api_key = ""
        api_secret = ""

        self.exchange = ccxtpro.bybit({
            "apiKey": api_key,
            "secret": api_secret,
            "enableRateLimit": True,
            "options": {
                "defaultType": "option",
                # важное для UTA/Unified, помогает избегать accountType ошибок
                # "accountType": "UNIFIED",
                # "unifiedAccount": True,
            },
        })

    async def close(self):
        await self.exchange.close()

    async def load(self):
        # чтобы работали price_to_precision / amount_to_precision и корректные лимиты
        markets = await self.exchange.load_markets()
        p("LOAD_MARKETS", {"markets": len(markets)})
        return markets

    def _price_down(self, symbol: str, price: float) -> float:
        # ccxt округляет до допустимого tick/precision (обычно round)
        # для "очень низкой" цены ок, для строгого floor можно усложнить,
        # но bybit обычно принимает по precision.
        return float(self.exchange.price_to_precision(symbol, price))

    def _amount_norm(self, symbol: str, amount: float) -> float:
        return float(self.exchange.amount_to_precision(symbol, amount))

    async def fetch_ob_price(self, symbol: str, limit: int = 25) -> dict:
        """
        Для скорости можно заменить на watch_order_book(symbol) (WS),
        но здесь — универсально через REST.
        """
        r = await self.exchange.publicGetV5MarketOrderbook({
            "category": "option",
            "symbol": symbol,
            "limit": limit
        })

        p("FETCH_ORDER_BOOK", r)

        ob = r["result"]

        bids = ob["b"]   # список [price, size]
        asks = ob["a"]

        best_bid = float(bids[0][0]) if bids else None
        best_ask = float(asks[0][0]) if asks else None
        return {"bid": best_bid, "ask": best_ask, "ob": ob}
    

    async def create_limit_buy(self, symbol: str, amount: float, price: float) -> dict:
        amount = self._amount_norm(symbol, amount)
        price = self._price_down(symbol, price)
        resp = await self.exchange.create_order(symbol, "limit", "buy", amount, price)
        p("CREATE_ORDER BUY LIMIT", resp)
        return resp

    async def create_limit_sell(self, symbol: str, amount: float, price: float) -> dict:
        amount = self._amount_norm(symbol, amount)
        price = self._price_down(symbol, price)
        resp = await self.exchange.create_order(symbol, "limit", "sell", amount, price)
        p("CREATE_ORDER SELL LIMIT", resp)
        return resp

    async def cancel_order(self, order_id: str, symbol: str) -> dict:
        resp = await self.exchange.cancel_order(order_id, symbol)
        p("CANCEL_ORDER", resp)
        return resp

    async def fetch_positions_open(self) -> list:
        # Bybit UTA иногда требует accountType=UNIFIED для деривативных данных
        try:
            pos = await self.exchange.fetch_positions(params={"accountType": "UNIFIED"})
        except Exception as e:
            print(e)
            pos = await self.exchange.fetch_positions()
        p("FETCH_POSITIONS", pos)

        open_pos = []
        for x in pos:
            # ccxt нормализует: contracts/contractSize/side и т.п.
            contracts = x.get("contracts")
            if contracts is None:
                # иногда quantity/size
                contracts = x.get("size") or x.get("contractSize") or 0
            try:
                if float(contracts) != 0.0:
                    open_pos.append(x)
            except Exception:
                pass
        return open_pos

    @staticmethod
    def _pos_contracts_for_symbol(positions: list, symbol: str) -> float:
        for x in positions:
            if x.get("symbol") == symbol:
                c = x.get("contracts")
                if c is None:
                    c = x.get("size") or 0
                try:
                    return float(c)
                except Exception:
                    return 0.0
        return 0.0

    async def option_cycle(
        self,
        symbol: str,
        buy_amount: float,
        low_price_factor: float = 0.5,
        wait_after_buy_s: float = 0.5,
    ):
        """
        1) получить цены, печать
        2) BUY по очень низкой цене (чтобы не исполнился)
        3) cancel
        4) получить актуальные цены
        5) BUY по текущему ASK (чтобы сразу исполнился)
        6) получить позиции (все открытые)
        7) взять размер позиции по symbol и выставить SELL (по BID, чтобы быстро исполнился)

        После каждого запроса печатаем ответ биржи целиком.
        """

        # 1) цены
        ob1 = await self.fetch_ob_price(symbol)
        bid1, ask1 = ob1["bid"], ob1["ask"]
        if ask1 is None:
            raise RuntimeError("No ask in order book")

        # 2) BUY very low
        low_price = ask1 * float(low_price_factor)
        low_order = await self.create_limit_buy(symbol, buy_amount, low_price)
        low_id = low_order.get("id") or low_order.get("orderId")
        if not low_id:
            raise RuntimeError(f"Cannot find order id in response: {low_order}")

        # 3) cancel low order
        await self.cancel_order(low_id, symbol)

        # 4) актуальные цены
        ob2 = await self.fetch_ob_price(symbol)
        bid2, ask2 = ob2["bid"], ob2["ask"]
        if ask2 is None:
            raise RuntimeError("No ask in order book after cancel")

        # 5) BUY at ask (скорее всего исполнится сразу)
        buy_order = await self.create_limit_buy(symbol, buy_amount, ask2)
        buy_id = buy_order.get("id") or buy_order.get("orderId")
        if not buy_id:
            raise RuntimeError(f"Cannot find order id in response: {buy_order}")

        # (необязательно, но полезно) чуть подождать, чтобы позиция обновилась
        await asyncio.sleep(wait_after_buy_s)

        # 6) позиции (все открытые)
        open_pos = await self.fetch_positions_open()

        # 7) размер позиции по symbol → SELL
        contracts = self._pos_contracts_for_symbol(open_pos, symbol)
        p("POSITION_SIZE_FOR_SYMBOL", {"symbol": symbol, "contracts": contracts})

        if contracts <= 0:
            p("SKIP_SELL_NO_POSITION", {"symbol": symbol, "contracts": contracts})
            return

        # Берём свежий BID и продаём по BID (чтобы быстро исполнилось)
        ob3 = await self.fetch_ob_price(symbol)
        bid3 = ob3["bid"]
        if bid3 is None:
            raise RuntimeError("No bid in order book for sell")

        await self.create_limit_sell(symbol, contracts, bid3)

    async def load_btc_option_rules(self) -> dict[str, dict]:
        """
        Один запрос к Bybit V5: instruments-info по baseCoin=BTC
        Возвращает rules_map: symbol -> rules
        """
        r = await self.exchange.publicGetV5MarketInstrumentsInfo({
            "category": "option",
            "baseCoin": "BTC",
            "limit": 1000,
        })
        print(r)

        lst = (((r or {}).get("result") or {}).get("list") or [])
        rules_map = {}

        for ins in lst:
            sym = ins.get("symbol")
            pf = ins.get("priceFilter") or {}
            lf = ins.get("lotSizeFilter") or {}

            if not sym:
                continue

            tick = pf.get("tickSize")
            min_price = pf.get("minPrice")
            qty_step = lf.get("qtyStep")
            min_qty = lf.get("minOrderQty") or lf.get("minQty")

            # пропускаем, если что-то критичное отсутствует
            if not tick or not qty_step or not min_qty or min_price is None:
                continue

            rules_map[sym] = {
                "tickSize": tick, #D(tick),
                "minPrice": min_price, #D(min_price),
                "qtyStep": qty_step, #D(qty_step),
                "minOrderQty": min_qty, #D(min_qty),
                "raw": ins,
            }
        print(rules_map)
        return rules_map


async def main():
    symbol = 'BTC-20FEB26-65000-P-USDT'  # example
    buy_amount = 0.1              # кол-во контрактов/единиц (как требует Bybit для этого инструмента)

    bot = BybitOptionsBot()
    try:
        await bot.load()
        # await bot.load_btc_option_rules()
        await bot.option_cycle(symbol, buy_amount=buy_amount)
    finally:
        await bot.close()
        
asyncio.run(main())