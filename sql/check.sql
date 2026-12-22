SELECT * FROM bd_shops.stock_mart ORDER BY stock_value DESC;
SELECT COUNT(*) AS shops, SUM(positions) AS positions, SUM(stock_value) AS stock_value
FROM bd_shops.stock_mart;
SELECT COUNT(*) AS csv_rows, SUM(count * price_sale_out::numeric) AS added_value
FROM bd_shops.product WHERE id BETWEEN 10000 AND 10011;
