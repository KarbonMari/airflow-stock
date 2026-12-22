"""Загрузка остатков и расчёт их стоимости по магазинам."""
import logging
import os
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import dag, task

ROOT = Path(__file__).resolve().parents[1]
log = logging.getLogger(__name__)


def connect():
    import psycopg2
    return psycopg2.connect(os.environ["SHOP_DSN"])


@dag(schedule=None, start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_runs=1, tags=["retail"])
def shop_stock():
    @task
    def load_csv():
        with closing(connect()) as db, db, db.cursor() as cur:
            cur.execute("CREATE TEMP TABLE incoming (LIKE bd_shops.product INCLUDING ALL)")
            with (ROOT / "data/products.csv").open(encoding="utf-8-sig") as file:
                cur.copy_expert("COPY incoming FROM STDIN WITH (FORMAT CSV, HEADER TRUE)", file)
            cur.execute("""
                SELECT count(*), count(*) FILTER (
                    WHERE s.id IS NULL OR i.count IS NULL OR i.count < 0
                    OR i.price_sale_out IS NULL OR i.price_sale_out < 0)
                FROM incoming i LEFT JOIN bd_shops.shops s ON i.shop_id = s.id
            """)
            n, errors = cur.fetchone()
            if n < 10 or errors:
                raise ValueError(f"Строк в CSV — {n}, ошибок — {errors}")
            cur.execute("""
                INSERT INTO bd_shops.product SELECT * FROM incoming
                ON CONFLICT (id) DO UPDATE SET
                    product_name = EXCLUDED.product_name, shop_id = EXCLUDED.shop_id,
                    revizion_date = EXCLUDED.revizion_date, count = EXCLUDED.count,
                    price_sale_out = EXCLUDED.price_sale_out, base_size = EXCLUDED.base_size
            """)
        log.info("CSV products.csv обработан. Строк в файле — %s. Таблица bd_shops.product обновлена.", n)
        return n

    @task
    def refresh_mart(n):
        with closing(connect()) as db, db, db.cursor() as cur:
            cur.execute((ROOT / "sql/stock.sql").read_text(encoding="utf-8"))
            cur.execute("SELECT bd_shops.refresh_stock()")
            shops = cur.fetchone()[0]
            cur.execute("SELECT sum(positions), sum(stock_value) FROM bd_shops.stock_mart")
            positions, value = cur.fetchone()
            cur.execute("SELECT count(*) FROM bd_shops.product")
            if not shops or positions != cur.fetchone()[0]:
                raise ValueError("Число позиций в витрине и источнике не совпадает")
        log.info("Функция bd_shops.refresh_stock() выполнена. Магазинов — %s, стоимость остатков — %s", shops, value)
        return dict(rows=n, shops=shops, positions=int(positions), value=str(value))

    @task
    def log_success(result):
        log.info("DAG shop_stock успешно выполнен. Строк CSV — %s, магазинов — %s, позиций — %s.",
                 result["rows"], result["shops"], result["positions"])
        log.info("Стоимость остатков по розничным ценам — %s руб.", result["value"])

    log_success(refresh_mart(load_csv()))


stock_dag = shop_stock()
