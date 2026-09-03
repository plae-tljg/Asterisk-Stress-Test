import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor  # optional, to access columns by name

# Database connection parameters – adjust to your environment
DB_NAME = "postgres"
DB_USER = "postgres"
DB_PASSWORD = "password"
DB_HOST = "localhost"
DB_PORT = "5432"


def insert_and_get_id_currval():
    """Insert a row and retrieve id using currval (no RETURNING)."""
    conn = None
    try:
        conn = psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT
        )
        cur = conn.cursor()

        insert_query = """
            INSERT INTO logging_states 
            (session_id, state_id, state_name, node_type, call_depth, start_time, order_index)
            VALUES (%s, %s, %s, %s, %s, %s, %s);
        """
        from datetime import datetime
        data = (
            1,
            "state_456",
            "Another State",
            "other_node",
            1,
            datetime.now(),
            99
        )

        cur.execute(insert_query, data)
        # After the insert, ask for the current value of the sequence
        cur.execute("SELECT currval('logging_states_id_seq');")
        inserted_id = cur.fetchone()[0]
        conn.commit()

        print(f"Inserted row with ID (using currval): {inserted_id}")
        return inserted_id

    except Exception as e:
        print(f"Error: {e}")
        if conn:
            conn.rollback()
        return None
    finally:
        if conn:
            cur.close()
            conn.close()
            
if __name__ == "__main__":
    insert_and_get_id_currval()
