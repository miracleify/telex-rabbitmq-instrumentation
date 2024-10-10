import os
import psycopg2
from dotenv import load_dotenv

load_dotenv()

hostname =  os.getenv('DB_HOSTNAME')
database = os.getenv('DB_DATABASE')
username = os.getenv('DB_USERNAME')
password = os.getenv('DB_PASSWORD')
port = os.getenv('DB_PORT')

def fetch_rows(query, params=None):
    try:
        connection = psycopg2.connect(
            host=hostname,
            database=database,
            user=username,
            password=password,
            port=port
        )
        
        cursor = connection.cursor()
        cursor.execute(query, params)
        rows = cursor.fetchall()

        colnames = [desc[0] for desc in cursor.description]
        
        return [dict(zip(colnames, row)) for row in rows]
        

    except Exception as error:
        print(f"Error: {error}")
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

if __name__ == "__main__":
    data = fetch_rows("SELECT * FROM users LIMIT 3")
    print(data)
