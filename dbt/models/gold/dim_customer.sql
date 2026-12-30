-- Dimension client historisee, telle que les analystes la consomment.
select
    customer_version_key,
    customer_id,
    version,
    full_name,
    email,
    city,
    address,
    valid_from,
    valid_to,
    is_current
from {{ ref('silver_customer_history') }}
