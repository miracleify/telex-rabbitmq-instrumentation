import psycopg2

hostname = 'localhost'
database = 'telex_staging'
username = 'telex_staging'
password = 'natalya7'
port = 5430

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
        
        return [list(row) for row in rows]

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
