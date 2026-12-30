"""Mercato - generateur de trafic de la boutique.

Fait vivre la base comme une vraie boutique : des commandes naissent, changent
d'etat, sont annulees ; des clients demenagent ; les stocks baissent.

Ce ne sont PAS que des insertions, et c'est voulu. Les UPDATE et les DELETE
sont ce qui donne son interet au reste du projet : sans eux, pas de probleme
d'idempotence, pas d'historisation, pas de CDC - juste une copie de tables.
"""

from __future__ import annotations

import os
import random
import signal
import time
from datetime import datetime

import psycopg2
import psycopg2.extras

# --------------------------------------------------------------------------
# Donnees de reference
# --------------------------------------------------------------------------

CITIES = [
    "Agadir",
    "Casablanca",
    "Rabat",
    "Marrakech",
    "Tanger",
    "Fes",
    "Meknes",
    "Oujda",
    "Kenitra",
    "Tetouan",
    "Laayoune",
    "Essaouira",
]

FIRST_NAMES = [
    "Anas",
    "Salma",
    "Youssef",
    "Imane",
    "Mehdi",
    "Nada",
    "Omar",
    "Sara",
    "Reda",
    "Hajar",
    "Karim",
    "Leila",
    "Hamza",
    "Nour",
    "Adam",
    "Rim",
]

LAST_NAMES = [
    "Benmoumen",
    "El Amrani",
    "Tazi",
    "Bennani",
    "Alaoui",
    "Cherkaoui",
    "Idrissi",
    "Benjelloun",
    "Ouazzani",
    "Sbai",
    "Naciri",
    "Lahlou",
]

CATALOG = [
    (
        "Electromenager",
        ["Robot patissier", "Bouilloire", "Aspirateur", "Micro-ondes", "Friteuse a air"],
    ),
    (
        "Informatique",
        [
            "Clavier mecanique",
            "Souris sans fil",
            'Ecran 27"',
            "Disque SSD 1 To",
            "Station d'accueil",
        ],
    ),
    (
        "Maison",
        ["Lampe de bureau", "Tapis berbere", "Coussin lin", "Cadre photo", "Etagere murale"],
    ),
    (
        "Sport",
        ["Tapis de yoga", "Halteres 5 kg", "Corde a sauter", "Gourde isotherme", "Sac de sport"],
    ),
    (
        "Beaute",
        ["Huile d'argan", "Savon noir", "Creme hydratante", "Parfum ambre", "Brosse en bois"],
    ),
]

STREETS = [
    "Rue Hassan II",
    "Avenue Mohammed V",
    "Boulevard Al Massira",
    "Rue des Orangers",
    "Avenue des FAR",
    "Rue Ibn Sina",
]

# Rythme de la journee : la boutique ne vend pas a 4h du matin.
# Index = heure, valeur = poids relatif d'activite.
HOURLY_WEIGHT = [
    1,
    1,
    1,
    1,
    1,
    2,
    4,
    7,
    10,
    13,
    15,
    16,
    14,
    12,
    13,
    15,
    17,
    19,
    20,
    18,
    14,
    9,
    5,
    2,
]

RUNNING = True


def stop(signum, frame):  # noqa: ARG001
    global RUNNING
    RUNNING = False
    print("arret demande, fermeture propre...", flush=True)


# --------------------------------------------------------------------------
# Connexion
# --------------------------------------------------------------------------


def connect() -> psycopg2.extensions.connection:
    """Se connecte a Postgres, en reessayant : au premier demarrage le
    conteneur de base n'est pas forcement pret."""
    last_error = None
    for attempt in range(30):
        try:
            conn = psycopg2.connect(
                host=os.environ.get("PGHOST", "localhost"),
                port=os.environ.get("PGPORT", "5432"),
                user=os.environ.get("PGUSER", "mercato"),
                password=os.environ.get("PGPASSWORD", "mercato"),
                dbname=os.environ.get("PGDATABASE", "shop"),
            )
            # Pas d'autocommit : une action metier est UNE transaction.
            #
            # Creer une commande, c'est inserer la commande, ses lignes,
            # decrementer les stocks et poser le montant total. En
            # autocommit, ces ecritures sont une dizaine de transactions
            # separees, et le CDC en aval peut legitimement s'arreter au
            # milieu - une commande a 0 MAD avec des lignes a 60 000.
            #
            # Aucune vraie boutique ne fonctionne ainsi : on ne valide pas
            # une commande a moitie. Le generateur doit se comporter comme
            # l'application qu'il simule, sans quoi il simule un probleme
            # qui n'existe pas et masque ceux qui existent.
            conn.autocommit = False
            return conn
        except psycopg2.OperationalError as exc:
            last_error = exc
            print(f"base pas prete ({attempt + 1}/30), nouvelle tentative...", flush=True)
            time.sleep(2)
    raise RuntimeError(f"connexion impossible : {last_error}")


# --------------------------------------------------------------------------
# Amorcage
# --------------------------------------------------------------------------


def seed(cur) -> None:
    """Pose le catalogue et une premiere base de clients, une seule fois."""
    cur.execute("SELECT count(*) FROM products")
    if cur.fetchone()[0] > 0:
        print("catalogue deja en place, amorcage saute", flush=True)
        return

    products = []
    for category, labels in CATALOG:
        for label in labels:
            products.append((label, category, round(random.uniform(49, 2400), 2)))

    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO products (label, category, unit_price) VALUES %s " "RETURNING product_id",
        products,
    )
    product_ids = [row[0] for row in cur.fetchall()]

    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO inventory (product_id, quantity) VALUES %s",
        [(pid, random.randint(20, 400)) for pid in product_ids],
    )

    psycopg2.extras.execute_values(
        cur,
        "INSERT INTO customers (full_name, email, city, address) VALUES %s",
        [new_customer_row(i) for i in range(200)],
    )

    print(f"amorcage : {len(products)} produits, 200 clients", flush=True)


def new_customer_row(seq: int) -> tuple[str, str, str, str]:
    first = random.choice(FIRST_NAMES)
    last = random.choice(LAST_NAMES)
    suffix = random.randint(1000, 9999)
    return (
        f"{first} {last}",
        f"{first.lower()}.{last.lower().replace(' ', '')}{suffix}.{seq}@example.ma",
        random.choice(CITIES),
        f"{random.randint(1, 180)} {random.choice(STREETS)}",
    )


# --------------------------------------------------------------------------
# Les evenements de la boutique
# --------------------------------------------------------------------------


def create_order(cur) -> str | None:
    cur.execute("SELECT customer_id FROM customers ORDER BY random() LIMIT 1")
    row = cur.fetchone()
    if row is None:
        return None
    customer_id = row[0]

    cur.execute(
        "SELECT p.product_id, p.unit_price, i.quantity "
        "FROM products p JOIN inventory i USING (product_id) "
        "WHERE i.quantity > 0 ORDER BY random() LIMIT %s",
        (random.randint(1, 4),),
    )
    lines = cur.fetchall()
    if not lines:
        return None

    cur.execute(
        "INSERT INTO orders (customer_id, status, total_amount) "
        "VALUES (%s, 'pending', 0) RETURNING order_id",
        (customer_id,),
    )
    order_id = cur.fetchone()[0]

    total = 0.0
    for product_id, unit_price, stock in lines:
        quantity = min(random.randint(1, 3), stock)
        total += float(unit_price) * quantity
        cur.execute(
            "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
            "VALUES (%s, %s, %s, %s)",
            (order_id, product_id, quantity, unit_price),
        )
        # Le stock baisse : un UPDATE de plus dans l'outbox.
        cur.execute(
            "UPDATE inventory SET quantity = quantity - %s WHERE product_id = %s",
            (quantity, product_id),
        )

    cur.execute(
        "UPDATE orders SET total_amount = %s WHERE order_id = %s",
        (round(total, 2), order_id),
    )
    return f"commande {order_id} creee ({round(total, 2)} MAD)"


NEXT_STATUS = {"pending": "paid", "paid": "shipped", "shipped": "delivered"}


def advance_order(cur) -> str | None:
    """Fait progresser une commande dans son cycle de vie.

    C'est la source principale d'UPDATE : la meme commande apparaitra
    plusieurs fois dans l'outbox, avec des etats differents.
    """
    cur.execute(
        "SELECT order_id, status FROM orders "
        "WHERE status IN ('pending','paid','shipped') "
        "ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if row is None:
        return None
    order_id, status = row
    cur.execute(
        "UPDATE orders SET status = %s WHERE order_id = %s",
        (NEXT_STATUS[status], order_id),
    )
    return f"commande {order_id} : {status} -> {NEXT_STATUS[status]}"


def cancel_order(cur) -> str | None:
    cur.execute(
        "SELECT order_id FROM orders WHERE status IN ('pending','paid') "
        "ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if row is None:
        return None
    order_id = row[0]
    cur.execute("UPDATE orders SET status = 'cancelled' WHERE order_id = %s", (order_id,))
    # Le stock est rendu.
    cur.execute(
        "UPDATE inventory i SET quantity = i.quantity + oi.quantity "
        "FROM order_items oi "
        "WHERE oi.order_id = %s AND oi.product_id = i.product_id",
        (order_id,),
    )
    return f"commande {order_id} annulee"


def move_customer(cur) -> str | None:
    """Un client demenage.

    C'est l'evenement le plus important du generateur, meme s'il est rare :
    c'est lui qui creera le probleme d'historisation en semaine 5. Une
    commande passee depuis Agadir doit rester une commande d'Agadir, meme
    si le client habite Casablanca six mois plus tard.
    """
    cur.execute("SELECT customer_id, city FROM customers ORDER BY random() LIMIT 1")
    row = cur.fetchone()
    if row is None:
        return None
    customer_id, old_city = row
    new_city = random.choice([c for c in CITIES if c != old_city])
    cur.execute(
        "UPDATE customers SET city = %s, address = %s WHERE customer_id = %s",
        (new_city, f"{random.randint(1, 180)} {random.choice(STREETS)}", customer_id),
    )
    return f"client {customer_id} demenage : {old_city} -> {new_city}"


def register_customer(cur) -> str:
    cur.execute(
        "INSERT INTO customers (full_name, email, city, address) "
        "VALUES (%s, %s, %s, %s) RETURNING customer_id",
        new_customer_row(random.randint(10**6, 10**7)),
    )
    return f"client {cur.fetchone()[0]} inscrit"


def restock(cur) -> str | None:
    cur.execute("SELECT product_id FROM inventory WHERE quantity < 40 " "ORDER BY random() LIMIT 1")
    row = cur.fetchone()
    if row is None:
        return None
    product_id = row[0]
    cur.execute(
        "UPDATE inventory SET quantity = quantity + %s WHERE product_id = %s",
        (random.randint(50, 250), product_id),
    )
    return f"produit {product_id} reapprovisionne"


def retire_product(cur) -> str | None:
    """Retrait d'un produit du catalogue : le seul DELETE du generateur.

    Rare, mais indispensable : un pipeline qui n'a jamais vu de suppression
    se casse le jour ou il en recoit une.
    """
    cur.execute(
        "SELECT p.product_id FROM products p "
        "LEFT JOIN order_items oi USING (product_id) "
        "WHERE oi.order_item_id IS NULL ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if row is None:
        return None
    product_id = row[0]
    cur.execute("DELETE FROM inventory WHERE product_id = %s", (product_id,))
    cur.execute("DELETE FROM products WHERE product_id = %s", (product_id,))
    return f"produit {product_id} retire du catalogue"


def reprice_product(cur) -> str | None:
    """Changement de prix au catalogue.

    Donne des UPDATE sur products, donc une dimension produit qui bouge :
    le prix d'une commande passee doit rester celui du jour de la commande,
    pas le prix actuel. C'est pour ca que order_items porte son propre
    unit_price - un detail de modelisation qui se paie cher s'il manque.
    """
    cur.execute("SELECT product_id, unit_price FROM products ORDER BY random() LIMIT 1")
    row = cur.fetchone()
    if row is None:
        return None
    product_id, price = row
    variation = random.uniform(0.85, 1.2)
    cur.execute(
        "UPDATE products SET unit_price = %s WHERE product_id = %s",
        (round(float(price) * variation, 2), product_id),
    )
    return f"produit {product_id} repris en prix ({variation:.0%})"


def remove_order_item(cur) -> str | None:
    """Un client retire une ligne de sa commande avant de payer.

    C'est la source reguliere de DELETE du generateur. Un pipeline qui n'a
    jamais vu de suppression se casse le jour ou il en recoit une : il faut
    donc en produire, et pas seulement en theorie.
    """
    cur.execute(
        "SELECT oi.order_item_id, oi.order_id, oi.product_id, oi.quantity "
        "FROM order_items oi JOIN orders o USING (order_id) "
        "WHERE o.status = 'pending' "
        "  AND (SELECT count(*) FROM order_items x WHERE x.order_id = o.order_id) > 1 "
        "ORDER BY random() LIMIT 1"
    )
    row = cur.fetchone()
    if row is None:
        return None
    item_id, order_id, product_id, quantity = row

    cur.execute("DELETE FROM order_items WHERE order_item_id = %s", (item_id,))
    cur.execute(
        "UPDATE inventory SET quantity = quantity + %s WHERE product_id = %s",
        (quantity, product_id),
    )
    cur.execute(
        "UPDATE orders SET total_amount = COALESCE(("
        "  SELECT round(sum(quantity * unit_price), 2) FROM order_items "
        "  WHERE order_id = %s), 0) WHERE order_id = %s",
        (order_id, order_id),
    )
    return f"ligne {item_id} retiree de la commande {order_id}"


# Poids des evenements. A ajuster librement : c'est le bouton qui decide
# du profil des donnees que le reste de la chaine devra traiter.
ACTIONS = [
    (create_order, 38),
    (advance_order, 28),
    (cancel_order, 6),
    (remove_order_item, 7),
    (register_customer, 7),
    (reprice_product, 5),
    (move_customer, 4),
    (restock, 4),
    (retire_product, 1),
]


# --------------------------------------------------------------------------
# Boucle principale
# --------------------------------------------------------------------------


def main() -> None:
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    speed = float(os.environ.get("SPEED", "60"))
    conn = connect()
    cur = conn.cursor()
    seed(cur)

    population = [action for action, _ in ACTIONS]
    weights = [weight for _, weight in ACTIONS]

    print(f"generateur demarre (acceleration x{speed:g})", flush=True)
    events = 0
    started = time.time()

    while RUNNING:
        action = random.choices(population, weights=weights, k=1)[0]
        try:
            message = action(cur)
            # La transaction se ferme ici, pas avant : tout ce que
            # l'action a ecrit devient visible d'un seul coup, et porte un
            # seul identifiant de transaction.
            conn.commit()
        except psycopg2.Error as exc:
            conn.rollback()
            print(f"erreur ignoree sur {action.__name__} : {exc}", flush=True)
            continue

        if message:
            events += 1
            if events % 25 == 0:
                rate = events / max(time.time() - started, 1)
                print(
                    f"[{datetime.now():%H:%M:%S}] {events} evenements "
                    f"({rate:.1f}/s) - {message}",
                    flush=True,
                )

        # Pause calee sur l'heure courante : creux la nuit, pic en soiree.
        weight = HOURLY_WEIGHT[datetime.now().hour]
        base_delay = 6.0 / weight  # entre 0.3 s et 6 s en temps reel
        time.sleep(max(base_delay / speed, 0.01))

    cur.close()
    conn.close()
    print(f"arret propre apres {events} evenements", flush=True)


if __name__ == "__main__":
    main()
