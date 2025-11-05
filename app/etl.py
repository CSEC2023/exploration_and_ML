import os
import time
from pathlib import Path
from typing import Iterable, List, Dict, Any

import psycopg2
from psycopg2.extras import RealDictCursor
from neo4j import GraphDatabase


# ---------- Config via variables d'env ----------
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_DB   = os.getenv("POSTGRES_DB", "shop")
PG_USER = os.getenv("POSTGRES_USER", "postgres")
PG_PWD  = os.getenv("POSTGRES_PASSWORD", "postgres")

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://neo4j:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "password")


# ---------- Helpers DB ----------
def pg_connect():
    return psycopg2.connect(
        host=PG_HOST, dbname=PG_DB, user=PG_USER, password=PG_PWD
    )

def run_cypher(driver, query: str, params: Dict[str, Any] = None):
    with driver.session() as s:
        return s.run(query, **(params or {})).consume()

def run_cypher_file(driver, path: Path):
    text = path.read_text(encoding="utf-8")
    # on tolère plusieurs statements séparés par ';'
    statements = [q.strip() for q in text.split(";") if q.strip()]
    with driver.session() as s:
        for q in statements:
            s.run(q)

def chunk(iterable: Iterable[Dict[str, Any]], size: int) -> Iterable[List[Dict[str, Any]]]:
    batch = []
    for row in iterable:
        batch.append(row)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch

def wait_for_postgres(timeout=120):
    start = time.time()
    while True:
        try:
            with pg_connect() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1;")
                    cur.fetchone()
            print("[ETL] Postgres is ready.")
            return
        except Exception as e:
            if time.time() - start > timeout:
                raise RuntimeError(f"Postgres not ready: {e}")
            time.sleep(2)

def wait_for_neo4j(timeout=120):
    start = time.time()
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
    while True:
        try:
            with driver.session() as s:
                s.run("RETURN 1").consume()
            print("[ETL] Neo4j is ready.")
            driver.close()
            return
        except Exception as e:
            if time.time() - start > timeout:
                driver.close()
                raise RuntimeError(f"Neo4j not ready: {e}")
            time.sleep(2)


# ---------- Extract ----------
def fetch_all(cur, sql: str) -> List[Dict[str, Any]]:
    cur.execute(sql)
    return [dict(row) for row in cur.fetchall()]

def extract_all():
    with pg_connect() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            categories = fetch_all(cur, "SELECT id, name FROM categories;")
            products   = fetch_all(cur, "SELECT id, name, category_id FROM products;")
            customers  = fetch_all(cur, "SELECT id, name, join_date FROM customers;")
            orders = fetch_all(cur, "SELECT id, customer_id, ts AS order_date FROM orders;")
            order_items= fetch_all(cur, "SELECT order_id, product_id, quantity FROM order_items;")
            events = fetch_all(cur, "SELECT customer_id, product_id, event_type, ts AS event_time FROM events;")
    return categories, products, customers, orders, order_items, events


# ---------- Load (UNWIND en batches) ----------
def load_categories(driver, rows, batch=1000):
    cypher = """
    UNWIND $rows AS row
    MERGE (c:Category {id: row.id})
    SET c.name = row.name
    """
    with driver.session() as s:
        for b in chunk(rows, batch):
            s.run(cypher, rows=b)

def load_products(driver, rows, batch=1000):
    cypher = """
    UNWIND $rows AS row
    MERGE (p:Product {id: row.id})
    SET p.name = row.name
    WITH row, p
    MATCH (c:Category {id: row.category_id})
    MERGE (p)-[:IN_CATEGORY]->(c)
    """
    with driver.session() as s:
        for b in chunk(rows, batch):
            s.run(cypher, rows=b)

def load_customers(driver, rows, batch=1000):
    cypher = """
    UNWIND $rows AS row
    MERGE (c:Customer {id: row.id})
    SET c.name = row.name,
        c.join_date = row.join_date
    """
    with driver.session() as s:
        for b in chunk(rows, batch):
            s.run(cypher, rows=b)

def load_orders(driver, rows, batch=1000):
    cypher = """
    UNWIND $rows AS row
    MERGE (o:Order {id: row.id})
    SET o.order_date = row.order_date
    WITH row, o
    MATCH (c:Customer {id: row.customer_id})
    MERGE (c)-[:PLACED]->(o)
    """
    with driver.session() as s:
        for b in chunk(rows, batch):
            s.run(cypher, rows=b)

def load_order_items(driver, rows, batch=1000):
    cypher = """
    UNWIND $rows AS row
    MATCH (o:Order {id: row.order_id})
    MATCH (p:Product {id: row.product_id})
    MERGE (o)-[r:CONTAINS]->(p)
    SET r.quantity = row.quantity
    """
    with driver.session() as s:
        for b in chunk(rows, batch):
            s.run(cypher, rows=b)

def load_events(driver, rows, batch=1000):
    """
    rows contient des dicts: {
      'customer_id': str, 'product_id': str,
      'event_type': 'view'|'click'|'add_to_cart',
      'event_time': datetime
    }
    """
    cypher = """
    UNWIND $rows AS row
    MATCH (c:Customer {id: row.customer_id})
    MATCH (p:Product  {id: row.product_id})
    WITH c, p, row, toLower(row.event_type) AS et

    // view -> :VIEWED
    FOREACH (_ IN CASE WHEN et = 'view' THEN [1] ELSE [] END |
      MERGE (c)-[r:VIEWED]->(p)
      SET r.at = row.event_time
    )

    // click -> :CLICKED
    FOREACH (_ IN CASE WHEN et = 'click' THEN [1] ELSE [] END |
      MERGE (c)-[r:CLICKED]->(p)
      SET r.at = row.event_time
    )

    // add_to_cart -> :ADDED_TO_CART
    FOREACH (_ IN CASE WHEN et = 'add_to_cart' THEN [1] ELSE [] END |
      MERGE (c)-[r:ADDED_TO_CART]->(p)
      SET r.at = row.event_time
    )
    """
    with driver.session() as s:
        for b in chunk(rows, batch):
            s.run(cypher, rows=b)


# ---------- ETL principal ----------
def etl():
    """
    1) attend Postgres et Neo4j
    2) applique le schéma Neo4j via queries.cypher
    3) extrait les tables Postgres
    4) charge tout dans Neo4j (nodes + relations)
    """
    wait_for_postgres()
    wait_for_neo4j()

    queries_path = Path(__file__).with_name("queries.cypher")
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

    print("[ETL] Applying Neo4j schema...")
    run_cypher_file(driver, queries_path)

    print("[ETL] Extracting from Postgres...")
    categories, products, customers, orders, order_items, events = extract_all()

    print("[ETL] Loading into Neo4j...")
    load_categories(driver, categories)
    load_customers(driver, customers)
    load_products(driver, products)
    load_orders(driver, orders)
    load_order_items(driver, order_items)
    load_events(driver, events)

    driver.close()
    print("ETL done.")


if __name__ == "__main__":
    etl()
