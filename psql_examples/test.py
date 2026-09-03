import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor  # optional, to access columns by name

# Database connection parameters – adjust to your environment
DB_NAME = "postgres"
DB_USER = "postgres"
DB_PASSWORD = "password"
DB_HOST = "localhost"
DB_PORT = "5432"

def insert_and_get_id_returning():
    """Insert a row and retrieve the generated id using RETURNING."""
    conn = None
    try:
        # Connect with a dictionary cursor so we can use result['id']
        conn = psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT,
            cursor_factory=RealDictCursor
        )
        cur = conn.cursor()

        insert_query = """
            INSERT INTO logging_states 
            (session_id, state_id, state_name, node_type, call_depth, start_time, order_index)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            RETURNING id;
        """
        data = (
            1,                     # session_id
            "state_123",            # state_id
            "Example State",        # state_name
            "some_node",            # node_type
            0,                      # call_depth
            psycopg2.sql.SQL("NOW()"),  # start_time (or use Python datetime)
            42                      # order_index
        )
        # Use NOW() via SQL composition or pass a datetime object
        # Simpler: pass a Python datetime
        from datetime import datetime
        data = (
            1,
            "state_123",
            "Example State",
            "some_node",
            0,
            datetime.now(),
            42
        )

        cur.execute(insert_query, data)
        result = cur.fetchone()          # fetches the RETURNING row
        conn.commit()

        if result:
            inserted_id = result['id']
            print(f"Inserted row with ID (using RETURNING): {inserted_id}")
            return inserted_id
        else:
            print("No ID returned.")
            return None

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
    insert_and_get_id_returning()
