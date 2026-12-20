import os
from contextlib import contextmanager, redirect_stdout
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import pyodbc

# Change the server or set ORDER_SERVER in PowerShell.
SERVER = os.getenv('ORDER_SERVER', r'localhost\SQLEXPRESS')
DRIVER = os.getenv('ORDER_DRIVER', 'ODBC Driver 17 for SQL Server')
CONNECTION = (f'DRIVER={{{DRIVER}}};SERVER={SERVER};'
              'DATABASE=OrderServiceDemo;Trusted_Connection=yes;'
              'TrustServerCertificate=yes;')

@contextmanager
def connection():
    conn = pyodbc.connect(CONNECTION, autocommit=False)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# Task 1: CRUD for order records. Stock is reserved only by place_order.
class OrderDAO:
    def create(self, customer, product_id, quantity):
        with connection() as conn:
            return conn.cursor().execute(
                'INSERT dbo.Orders(customer,product_id,quantity) '
                'OUTPUT INSERTED.order_id VALUES (?,?,?)',
                customer, product_id, quantity).fetchone()[0]

    def get_by_id(self, order_id):
        with connection() as conn:
            return conn.cursor().execute(
                'SELECT * FROM dbo.Orders WHERE order_id=?', order_id).fetchone()

    def update_status(self, order_id, status):
        with connection() as conn:
            return conn.cursor().execute(
                'UPDATE dbo.Orders SET status=? WHERE order_id=?', status, order_id).rowcount

    def delete(self, order_id):
        with connection() as conn:
            return conn.cursor().execute(
                'DELETE FROM dbo.Orders WHERE order_id=?', order_id).rowcount

    def list(self):
        with connection() as conn:
            return conn.cursor().execute('SELECT * FROM dbo.Orders ORDER BY order_id').fetchall()

    # Task 2: stored procedure owns the stock reservation transaction.
    def place_order(self, customer, product_id, quantity):
        with connection() as conn:
            conn.cursor().execute('{CALL dbo.usp_PlaceOrder (?,?,?)}', customer, product_id, quantity)


def snapshot():
    with connection() as conn:
        cur = conn.cursor()
        stock = cur.execute('SELECT stock FROM dbo.Products WHERE product_id=?', 1).fetchone()[0]
        count = cur.execute('SELECT COUNT(*) FROM dbo.Orders').fetchone()[0]
        return stock, count


def main():
    print('ORDER SERVICE - SQL SERVER EXECUTION')
    dao = OrderDAO()
    print('TASK 1 - CRUD')
    oid = dao.create('Demo CRUD', 1, 1)
    print('Created:', oid, 'Read:', dao.get_by_id(oid))
    print('Updated:', dao.update_status(oid, 'CANCELLED'))
    print('List:', dao.list())
    print('Deleted:', dao.delete(oid))
    print('\nTASK 2 - Rollback')
    before = snapshot()
    try:
        dao.place_order('Rejected order', 1, before[0]+1)
    except pyodbc.Error as error:
        if '50002' not in str(error) and 'Insufficient stock' not in str(error):
            raise
        print('Expected rejection:', error)
    else:
        raise AssertionError('Insufficient stock was not rejected')
    after = snapshot()
    print('Before:', before, 'After:', after)
    assert before == after
    print('Rollback verified: stock and order count unchanged')
    dao.place_order('Demo customer', 1, 1)

    # Task 3: fixed, read-only example on the demo database only.
    print('\nTASK 3 - SQL injection demonstration')
    value = "' OR 1=1 --"
    with connection() as conn:
        cur = conn.cursor()
        unsafe = f"SELECT order_id FROM dbo.Orders WHERE customer='{value}'"
        print('Unsafe query:', unsafe)
        unsafe_count = len(cur.execute(unsafe).fetchall())
        safe_count = len(cur.execute('SELECT order_id FROM dbo.Orders WHERE customer=?', value).fetchall())
        print('Unsafe rows:', unsafe_count, 'Parameterized rows:', safe_count)
        assert unsafe_count > 0 and safe_count == 0

    print('\nTASK 4 - View and fetch methods')
    with connection() as conn:
        cur = conn.cursor()
        query = 'SELECT * FROM dbo.vw_order_summary ORDER BY order_id'
        print('fetchone:', cur.execute(query).fetchone())
        print('fetchmany:', cur.execute(query).fetchmany(2))
        print('fetchall:', cur.execute(query).fetchall())
    print('fetchone holds one row; fetchmany holds a batch; fetchall holds all rows in Python memory. Driver buffering may vary.')

    print('\nTASK 5 - 20 concurrent orders')
    before = snapshot()
    if before[0] < 20:
        raise RuntimeError('Demo needs at least 20 units of stock; replenish demo stock before rerunning.')
    def worker(number):
        # Each call opens and closes its own connection in the worker thread.
        dao.place_order(f'Concurrent {number}', 1, 1)
        return number
    with ThreadPoolExecutor(max_workers=5) as pool:
        completed = list(pool.map(worker, range(1, 21)))
    after = snapshot()
    print('Successful orders:', len(completed))
    print('Before:', before, 'After:', after)
    assert after == (before[0]-20, before[1]+20)
    print('Verified: no lost stock updates. Separate connections isolate cursors and transaction state; sharing can mix commits and rollbacks.')


class Tee:
    def __init__(self, *streams):
        self.streams = streams
    def write(self, text):
        for stream in self.streams:
            stream.write(text)
    def flush(self):
        for stream in self.streams:
            stream.flush()


if __name__ == '__main__':
    import sys
    import traceback
    with Path(__file__).with_name('evidence.txt').open('w', encoding='utf-8') as log:
        with redirect_stdout(Tee(sys.stdout, log)):
            try:
                main()
            except Exception:
                traceback.print_exc(file=sys.stdout)
                raise SystemExit(1)
