{{
  config(
    cluster_by = ['order_id'] if target.type == 'bigquery' else none
  )
}}

-- Clustering par commande : les lignes d'une meme commande se lisent
-- presque toujours ensemble.

select
    i.order_item_id,
    i.order_id,
    i.product_id,
    p.label        as product_label,
    p.category     as product_category,
    i.quantity,
    i.unit_price,
    i.line_amount,
    o.order_date,
    o.city_at_order_time,
    o.status

from {{ ref('silver_order_items') }} i
join {{ ref('fct_orders') }} o using (order_id)
left join {{ ref('dim_product') }} p using (product_id)
