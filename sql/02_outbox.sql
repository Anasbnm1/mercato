-- Mercato - capture des changements (CDC par motif outbox)
--
-- Chaque INSERT / UPDATE / DELETE sur une table metier ecrit une ligne ici.
-- C'est le coeur du projet : le flux aval ne lit jamais les tables metier,
-- il ne lit que cette table, dans l'ordre de ses identifiants.
--
-- Pourquoi des triggers plutot que Debezium : voir docs/decisions.md.
-- Le cout assume est une ecriture supplementaire par transaction.

CREATE TABLE outbox (
    event_id     BIGSERIAL PRIMARY KEY,
    source_table TEXT        NOT NULL,
    op           CHAR(1)     NOT NULL CHECK (op IN ('c','u','d')),  -- create / update / delete
    pk           TEXT        NOT NULL,
    before       JSONB,
    after        JSONB,
    changed_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    -- Identifiant de la transaction qui a produit ce changement.
    --
    -- Le CDC capte des ECRITURES, pas des transactions. Une commande, ses
    -- lignes et son montant total sont trois ecritures d'une seule
    -- transaction : s'arreter entre les deux donne un etat incoherent.
    --
    -- Une marge de temps (voir stg_events) reduit le risque sans jamais
    -- l'annuler. Le cas s'est produit : une coupure a 22:18:00.922 est
    -- tombee au milieu d'une transaction qui a dure 33 millisecondes.
    -- Avec cet identifiant, on coupe sur une frontiere de transaction et
    -- plus sur une horloge. Voir docs/incidents.md.
    tx_id        BIGINT NOT NULL DEFAULT txid_current()
);

-- Index de lecture du publisher : il avance par event_id croissant.
CREATE INDEX outbox_event_id_idx ON outbox(event_id);
CREATE INDEX outbox_table_idx    ON outbox(source_table, event_id);

-- La fonction est generique : elle deduit la cle primaire du premier
-- argument passe au trigger. Une seule fonction pour les cinq tables.
CREATE OR REPLACE FUNCTION capture_change() RETURNS TRIGGER AS $$
DECLARE
    pk_column TEXT := TG_ARGV[0];
    pk_value  TEXT;
    row_data  JSONB;
BEGIN
    IF TG_OP = 'DELETE' THEN
        row_data := to_jsonb(OLD);
        pk_value := row_data ->> pk_column;
        INSERT INTO outbox (source_table, op, pk, before, after)
        VALUES (TG_TABLE_NAME, 'd', pk_value, row_data, NULL);
        RETURN OLD;
    ELSIF TG_OP = 'UPDATE' THEN
        row_data := to_jsonb(NEW);
        pk_value := row_data ->> pk_column;
        INSERT INTO outbox (source_table, op, pk, before, after)
        VALUES (TG_TABLE_NAME, 'u', pk_value, to_jsonb(OLD), row_data);
        RETURN NEW;
    ELSE
        row_data := to_jsonb(NEW);
        pk_value := row_data ->> pk_column;
        INSERT INTO outbox (source_table, op, pk, before, after)
        VALUES (TG_TABLE_NAME, 'c', pk_value, NULL, row_data);
        RETURN NEW;
    END IF;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER customers_cdc   AFTER INSERT OR UPDATE OR DELETE ON customers
    FOR EACH ROW EXECUTE FUNCTION capture_change('customer_id');
CREATE TRIGGER products_cdc    AFTER INSERT OR UPDATE OR DELETE ON products
    FOR EACH ROW EXECUTE FUNCTION capture_change('product_id');
CREATE TRIGGER orders_cdc      AFTER INSERT OR UPDATE OR DELETE ON orders
    FOR EACH ROW EXECUTE FUNCTION capture_change('order_id');
CREATE TRIGGER order_items_cdc AFTER INSERT OR UPDATE OR DELETE ON order_items
    FOR EACH ROW EXECUTE FUNCTION capture_change('order_item_id');
CREATE TRIGGER inventory_cdc   AFTER INSERT OR UPDATE OR DELETE ON inventory
    FOR EACH ROW EXECUTE FUNCTION capture_change('product_id');

-- Position de lecture du publisher (semaine 2). Posee des maintenant pour
-- que la reprise apres coupure soit pensee des le depart, pas rajoutee apres.
CREATE TABLE outbox_offset (
    consumer     TEXT PRIMARY KEY,
    last_event_id BIGINT      NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO outbox_offset (consumer, last_event_id) VALUES ('kafka-publisher', 0);
