-- SQL analytics endpoint de lh_silver : répartition des commandes par statut
-- Résultat : 96 478 commandes "delivered" sur 99 441
SELECT
    order_status,
    COUNT(*) AS nb_orders
FROM dbo.orders
GROUP BY order_status
ORDER BY nb_orders DESC;
