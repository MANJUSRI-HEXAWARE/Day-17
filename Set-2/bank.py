import csv
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor
from contextlib import closing
from pathlib import Path
from queue import Queue

BASE = Path(__file__).resolve().parent
SERVER = os.getenv('BANK_SERVER', r'localhost\SQLEXPRESS')
DRIVER = os.getenv('BANK_DRIVER', 'ODBC Driver 17 for SQL Server')

# Task 1: deliberately synchronize reads to reproduce a lost update.
def race_demo():
    balance = 1000
    barrier = threading.Barrier(10)
    lock = threading.Lock()

    def unsafe():
        nonlocal balance
        old = balance
        barrier.wait()
        balance = old + 100

    def safe():
        nonlocal balance
        with lock:
            balance += 100

    with ThreadPoolExecutor(10) as pool:
        list(pool.map(lambda _: unsafe(), range(10)))
    print('Without lock:', balance)
    balance = 1000
    with ThreadPoolExecutor(10) as pool:
        list(pool.map(lambda _: safe(), range(10)))
    print('With lock:', balance, '| Expected: 2000')
    assert balance == 2000

# Task 2: top-level functions work with Windows process spawning.
def io_work(n):
    time.sleep(0.1)
    return n


def cpu_work(n):
    return sum(i * i for i in range(n))


def timing_demo():
    rows = []
    for name, work, inputs in [('I/O', io_work, range(8)),
                               ('CPU', cpu_work, [1500000] * 8)]:
        start = time.perf_counter()
        expected = list(map(work, inputs))
        rows.append((name, 'Sequential', time.perf_counter() - start))
        for executor in (ThreadPoolExecutor, ProcessPoolExecutor):
            start = time.perf_counter()
            with executor(max_workers=4) as pool:
                result = list(pool.map(work, inputs))
            assert result == expected
            rows.append((name, executor.__name__, time.perf_counter() - start))
    with (BASE / 'timing.csv').open('w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['Workload', 'Method', 'Seconds'])
        for name, method, seconds in rows:
            writer.writerow([name, method, f'{seconds:.6f}'])
            print(name, method, f'{seconds:.6f}s')
    print('I/O threads overlap waiting. In standard CPython, the GIL limits parallel Python CPU work in threads. Processes have separate interpreters; startup overhead can outweigh gains.')


def connect(database='BankConcurrencyDemo', autocommit=False):
    import pyodbc
    return pyodbc.connect(f'DRIVER={{{DRIVER}}};SERVER={SERVER};DATABASE={database};Trusted_Connection=yes;TrustServerCertificate=yes;', autocommit=autocommit)


def setup():
    with closing(connect('master', True)) as conn:
        conn.execute("IF DB_ID('BankConcurrencyDemo') IS NULL CREATE DATABASE BankConcurrencyDemo")
    with closing(connect(autocommit=True)) as conn:
        conn.execute('''IF OBJECT_ID('dbo.Accounts', 'U') IS NULL
            CREATE TABLE dbo.Accounts (id INT PRIMARY KEY, balance DECIMAL(18,2) NOT NULL CHECK(balance >= 0))''')
        conn.execute('''CREATE OR ALTER PROCEDURE dbo.usp_Transfer
            @source INT, @target INT, @amount DECIMAL(18,2), @status INT OUTPUT
            AS
            BEGIN
                SET NOCOUNT ON;
                SET XACT_ABORT ON;
                SET @status = 0;
                BEGIN TRY
                    BEGIN TRANSACTION;
                    IF @amount <= 0 OR @source = @target THROW 50001, 'Invalid transfer', 1;
                    UPDATE dbo.Accounts SET balance = balance - @amount
                    WHERE id = @source AND balance >= @amount;
                    IF @@ROWCOUNT <> 1 THROW 50002, 'Insufficient funds or missing source', 1;
                    UPDATE dbo.Accounts SET balance = balance + @amount WHERE id = @target;
                    IF @@ROWCOUNT <> 1 THROW 50003, 'Target not found', 1;
                    COMMIT TRANSACTION;
                    SET @status = 1;
                END TRY
                BEGIN CATCH
                    IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
                    SET @status = ERROR_NUMBER();
                END CATCH
            END''')
    # Reset only the dedicated demonstration accounts for repeatable runs.
    with closing(connect()) as conn:
        conn.execute('DELETE FROM dbo.Accounts WHERE id IN (1, 2)')
        conn.execute('INSERT INTO dbo.Accounts VALUES (1, 1000), (2, 500)')
        conn.commit()


class TransferService:
    # Task 3: manual transaction; pyodbc begins it implicitly.
    def transfer(self, source, target, amount):
        with closing(connect()) as conn:
            try:
                if amount <= 0 or source == target:
                    raise ValueError('Invalid transfer')
                cur = conn.cursor()
                cur.execute('UPDATE dbo.Accounts SET balance = balance - ? WHERE id = ? AND balance >= ?', amount, source, amount)
                if cur.rowcount != 1:
                    raise ValueError('Insufficient funds or missing source')
                cur.execute('UPDATE dbo.Accounts SET balance = balance + ? WHERE id = ?', amount, target)
                if cur.rowcount != 1:
                    raise ValueError('Target not found')
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    # Task 4: SQL batch exposes the procedure OUTPUT parameter as a row.
    def procedure(self, source, target, amount):
        with closing(connect(autocommit=True)) as conn:
            cur = conn.cursor()
            cur.execute('''DECLARE @status INT;
                EXEC dbo.usp_Transfer ?, ?, ?, @status OUTPUT;
                SELECT @status AS status;''', source, target, amount)
            status = cur.fetchone()[0]
            if status != 1:
                raise ValueError(f'Stored procedure rejected transfer: {status}')
            return status

    def balances(self):
        with closing(connect()) as conn:
            return {row[0]: row[1] for row in conn.execute('SELECT id, balance FROM dbo.Accounts WHERE id IN (1,2)')}


def database_demo():
    setup()
    service = TransferService()
    service.transfer(1, 2, 100)
    print('Committed transfer:', service.balances())
    for method, target, amount in [(service.transfer, 99, 50), (service.transfer, 2, 9999), (service.procedure, 99, 50)]:
        before = service.balances()
        try:
            method(1, target, amount)
        except ValueError as error:
            print('Rejected:', error)
        else:
            raise AssertionError('Transfer should fail')
        after = service.balances()
        print('Before:', before, 'After:', after)
        assert before == after
        print('Rollback verified')
    print('Procedure OUTPUT status:', service.procedure(1, 2, 50))

    # Task 5: producers enqueue requests; one worker owns DB operations.
    requests = Queue()
    results = []
    def producer():
        for _ in range(5):
            requests.put((1, 2, 10))
    def worker():
        while True:
            item = requests.get()
            try:
                if item is None:
                    return
                service.transfer(*item)
                results.append(True)
            except Exception as error:
                results.append(False)
                print('Worker error:', error)
            finally:
                requests.task_done()
    before = service.balances()
    thread = threading.Thread(target=worker)
    thread.start()
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda _: producer(), range(4)))
    requests.put(None)
    requests.join()
    thread.join()
    after = service.balances()
    print('Queue transfers successful:', sum(results), '/ 20')
    print('Final balances:', after)
    assert len(results) == 20 and all(results)
    assert after[1] == before[1] - 200 and after[2] == before[2] + 200
    assert sum(before.values()) == sum(after.values())


if __name__ == '__main__':
    import sys
    from contextlib import redirect_stdout
    class Tee:
        def __init__(self, console, file):
            self.console, self.file = console, file
        def write(self, text):
            self.console.write(text)
            self.file.write(text)
        def flush(self):
            self.console.flush()
            self.file.flush()
    with (BASE / 'evidence.txt').open('w') as file:
        with redirect_stdout(Tee(sys.stdout, file)):
            race_demo()
            timing_demo()
            if '--local' in sys.argv:
                print('SQL Server rollback and queue execution: not run.')
            else:
                database_demo()
