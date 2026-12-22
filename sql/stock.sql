CREATE TABLE IF NOT EXISTS bd_shops.stock_mart (
    shop_id bigint PRIMARY KEY,
    market_name text,
    city text,
    positions bigint NOT NULL,
    stock_value numeric(18,2) NOT NULL
);

CREATE OR REPLACE FUNCTION bd_shops.refresh_stock()
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    rows_written bigint;
BEGIN
    DELETE FROM bd_shops.stock_mart;
    INSERT INTO bd_shops.stock_mart (shop_id, market_name, city, positions, stock_value)
    SELECT s.id, s.market_name, s.city, COUNT(p.id),
           ROUND(COALESCE(SUM(p.count * p.price_sale_out::numeric), 0), 2)
    FROM bd_shops.shops s
    LEFT JOIN bd_shops.product p ON p.shop_id = s.id
    GROUP BY s.id, s.market_name, s.city;
    GET DIAGNOSTICS rows_written = ROW_COUNT;
    RETURN rows_written;
END;
$$;
