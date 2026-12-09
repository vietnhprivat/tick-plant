from tickplant_orchestration.coinbase_rest import missing_trades, to_row


def rest_trade(trade_id: int) -> dict:
    return {
        "trade_id": trade_id,
        "side": "buy",
        "size": "0.00021663",
        "price": "47501.37000000",
        "time": "2026-12-08T23:12:41.314753Z",
    }


def fake_pages(page_size: int, requested: list[int]):
    def fetch_page(cursor: int) -> list[dict]:
        requested.append(cursor)
        page = []
        for trade_id in range(cursor - 1, cursor - 1 - page_size, -1):
            page.append(rest_trade(trade_id))
        return page

    return fetch_page


def test_to_row_maps_rest_trade_to_clickhouse_columns() -> None:
    assert to_row("BTC-USD", rest_trade(1177103804)) == (
        "coinbase",
        "BTC-USD",
        "1177103804",
        "47501.37000000",
        "0.00021663",
        "sell",
        1796771561314753000,
        1796771561314753000,
        "rest",
    )


def test_missing_trades_pages_back_until_previous_trade_id() -> None:
    requested: list[int] = []

    trades = missing_trades(fake_pages(4, requested), 100, 111)

    trade_ids = []
    for trade in trades:
        trade_ids.append(trade["trade_id"])
    assert sorted(trade_ids) == list(range(101, 111))
    assert requested == [111, 107, 103]


def test_missing_trades_stops_on_empty_page() -> None:
    requested: list[int] = []

    def fetch_page(cursor: int) -> list[dict]:
        requested.append(cursor)
        return []

    assert missing_trades(fetch_page, 100, 111) == []
    assert requested == [111]
