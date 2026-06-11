import os
import psycopg2
import decimal

def run_kpis():
    conn = psycopg2.connect(
        host="127.0.0.1",
        port=5433,
        database="supply_chain_db",
        user="postgres"
    )
    cur = conn.cursor()
    
    sql_file = os.path.join(os.path.dirname(__file__), "sql_kpis.sql")
    if not os.path.exists(sql_file):
        print(f"Error: SQL queries file not found at {sql_file}")
        return
        
    with open(sql_file, "r", encoding="utf-8") as f:
        content = f.read()
        
    # Split queries by semicolon, filtering out empty ones
    raw_queries = content.split(";")
    
    for q in raw_queries:
        q = q.strip()
        if not q:
            continue
            
        # Find query header/description in the comments
        lines = q.split("\n")
        desc = ""
        for line in lines:
            line_strip = line.strip()
            if line_strip.startswith("-- KPI:") or line_strip.startswith("-- Query"):
                desc = line_strip.replace("--", "").strip()
                break
                
        # Validate that the block contains executable SQL commands
        upper_q = q.upper()
        if not ("SELECT" in upper_q or "EXPLAIN" in upper_q or "WITH" in upper_q):
            continue
            
        print("\n" + "="*70)
        print(f"Executing: {desc if desc else 'Analytical KPI Query'}")
        print("="*70)
        
        try:
            cur.execute(q)
            if cur.description:
                cols = [col[0] for col in cur.description]
                rows = cur.fetchall()
                print(f"Columns: {', '.join(cols)}")
                print(f"Total rows: {len(rows)}")
                print("-" * 40)
                # Pretty print top rows
                for row in rows[:5]:
                    # Format float/decimal values for clean printing
                    formatted_row = tuple(
                        f"{float(val):,.2f}" if isinstance(val, (float, decimal.Decimal)) else val
                        for val in row
                    )
                    print(formatted_row)
            else:
                print("Execution completed successfully.")
        except Exception as e:
            print(f"Database Query Error: {e}")
            conn.rollback()
            
    cur.close()
    conn.close()

if __name__ == "__main__":
    run_kpis()
