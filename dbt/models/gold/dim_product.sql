select
    product_id,
    label,
    category,
    current_price
from {{ ref('silver_products') }}
