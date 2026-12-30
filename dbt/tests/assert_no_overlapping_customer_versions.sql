-- Test singulier : deux versions d'un meme client ne doivent jamais se
-- chevaucher dans le temps.
--
-- C'est l'erreur classique de l'historisation : une borne mal calculee et
-- une commande se rattache a deux versions a la fois, ce qui double son
-- montant dans tous les agregats. Le test echoue si une ligne sort.

select
    current_version.customer_id,
    current_version.version       as version_a,
    next_version.version          as version_b,
    current_version.valid_from    as debut_a,
    current_version.valid_to      as fin_a,
    next_version.valid_from       as debut_b

from {{ ref('silver_customer_history') }} as current_version
join {{ ref('silver_customer_history') }} as next_version
  on current_version.customer_id = next_version.customer_id
 and current_version.version < next_version.version
 and current_version.valid_to > next_version.valid_from
