SELECT item, COUNT(*) AS orders, SUM(qty) AS units
FROM lake.default.orders
GROUP BY item
ORDER BY units DESC, item;
