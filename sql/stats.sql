\echo '--- Boutique ---'
SELECT
    (SELECT count(*) FROM customers)   AS clients,
    (SELECT count(*) FROM products)    AS produits,
    (SELECT count(*) FROM orders)      AS commandes,
    (SELECT count(*) FROM order_items) AS lignes;

\echo '--- Repartition des statuts ---'
SELECT status, count(*) AS commandes, round(sum(total_amount), 2) AS montant
FROM orders GROUP BY status ORDER BY commandes DESC;

\echo '--- Outbox : ce que le pipeline aura a traiter ---'
SELECT source_table,
       count(*) FILTER (WHERE op = 'c') AS creations,
       count(*) FILTER (WHERE op = 'u') AS modifications,
       count(*) FILTER (WHERE op = 'd') AS suppressions,
       count(*)                         AS total
FROM outbox GROUP BY source_table ORDER BY total DESC;

\echo '--- Chiffre d affaires par jour (commandes non annulees) ---'
SELECT date_trunc('day', ordered_at)::date AS jour,
       count(*)                            AS commandes,
       round(sum(total_amount), 2)         AS ca,
       round(avg(total_amount), 2)         AS panier_moyen
FROM orders WHERE status <> 'cancelled'
GROUP BY 1 ORDER BY 1 DESC LIMIT 10;
