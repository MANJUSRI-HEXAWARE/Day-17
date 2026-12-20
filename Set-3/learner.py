import os
import time
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from pathlib import Path

import pyodbc
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, ExecutionTimeout, PyMongoError


class DatabaseError(Exception):
    pass


def retry(action, errors):
    for attempt in range(3):
        try:
            return action()
        except errors:
            if attempt == 2:
                raise DatabaseError('Database connection or timeout: three attempts failed') from None
            time.sleep(0.5 * (attempt + 1))


def sql_connection():
    driver = os.getenv('LEARNER_DRIVER', 'ODBC Driver 17 for SQL Server')
    server = os.getenv('LEARNER_SERVER', r'localhost\SQLEXPRESS')
    database = os.getenv('LEARNER_DATABASE', 'LearnerActivityDemo')
    return pyodbc.connect(f'DRIVER={{{driver}}};SERVER={server};DATABASE={database};Trusted_Connection=yes;TrustServerCertificate=yes;', timeout=5)


def sql_read(action):
    def run():
        try:
            return action()
        except pyodbc.Error as exc:
            state = str(exc.args[0]) if exc.args else ''
            if state.startswith('08') or state in ('HYT00', 'HYT01'):
                raise ConnectionError('SQL connection or timeout') from None
            raise DatabaseError('SQL operation failed') from None
    return retry(run, (ConnectionError,))


def setup_sql():
    with closing(sql_connection()) as conn:
        cursor = conn.cursor()
        cursor.execute('''IF OBJECT_ID('dbo.Learners', 'U') IS NULL
            CREATE TABLE dbo.Learners (learner_id INT PRIMARY KEY, name NVARCHAR(80) NOT NULL);
            IF OBJECT_ID('dbo.Enrolments', 'U') IS NULL
            CREATE TABLE dbo.Enrolments (learner_id INT PRIMARY KEY REFERENCES dbo.Learners(learner_id),
            course NVARCHAR(80), progress INT CHECK(progress BETWEEN 0 AND 100));''')
        cursor.execute('''CREATE OR ALTER VIEW dbo.vw_learner_progress AS
            SELECT l.learner_id, l.name, e.course, e.progress
            FROM dbo.Learners l JOIN dbo.Enrolments e ON l.learner_id=e.learner_id''')
        for i in range(1, 51):
            cursor.execute('IF NOT EXISTS (SELECT 1 FROM dbo.Learners WHERE learner_id=?) INSERT INTO dbo.Learners VALUES (?,?)', i, i, f'Learner {i}')
            cursor.execute('IF NOT EXISTS (SELECT 1 FROM dbo.Enrolments WHERE learner_id=?) INSERT INTO dbo.Enrolments VALUES (?,?,?)', i, i, 'Python', 50 + i)
        conn.commit()


class FeedbackRepository:
    def __init__(self, client):
        self.collection = client['learner_activity_demo']['feedback']

    def insert(self, document):
        return self.collection.insert_one(document).inserted_id

    def find(self, learner_id):
        return retry(lambda: list(self.collection.find(
            {'learner_id': learner_id}, {'_id': 0, 'learner_id': 1, 'rating': 1, 'comment': 1})),
            (ConnectionFailure, ExecutionTimeout))

    def update(self, feedback_id, comment):
        return self.collection.update_one({'_id': feedback_id}, {'$set': {'comment': comment}}).modified_count

    def delete(self, feedback_id):
        return self.collection.delete_one({'_id': feedback_id}).deleted_count


class LearnerDAO:
    def get_progress(self, learner_id):
        def read():
            with closing(sql_connection()) as conn:
                conn.timeout = 5
                cursor = conn.cursor()
                cursor.execute('SELECT learner_id, name, course, progress FROM dbo.vw_learner_progress WHERE learner_id=?', learner_id)
                row = cursor.fetchone()
                return dict(zip(['learner_id', 'name', 'course', 'progress'], row)) if row else None
        return sql_read(read)


class LearnerService:
    def __init__(self, dao, repository):
        self.dao = dao
        self.repository = repository

    def get_details(self, learner_id):
        progress = self.dao.get_progress(learner_id)
        if progress is None:
            return None
        return {**progress, 'feedback': self.repository.find(learner_id)}


def main():
    with MongoClient(os.getenv('MONGO_URI', 'mongodb://localhost:27017'),
                     serverSelectionTimeoutMS=3000, connectTimeoutMS=3000,
                     socketTimeoutMS=5000, retryWrites=True) as client:
        retry(lambda: client.admin.command('ping'), (ConnectionFailure, ExecutionTimeout))
        sql_read(setup_sql)
        repo = FeedbackRepository(client)
        # Stable IDs make repeated runs safe. Only demo records are seeded.
        for i in range(1, 51):
            repo.collection.update_one({'_id': f'demo-{i}'}, {'$setOnInsert': {
                'learner_id': i, 'rating': 4, 'comment': 'Helpful course'}}, upsert=True)
        print('TASK 1 - Feedback CRUD')
        key = repo.insert({'learner_id': 1, 'rating': 5, 'comment': 'Good session'})
        print('Inserted:', key)
        try:
            print('Found:', repo.find(1))
            print('Updated:', repo.update(key, 'Very useful session'))
            print('After update:', repo.find(1))
        finally:
            print('Deleted:', repo.delete(key))
        print('\nTASK 2 - Combined learner details')
        print(LearnerService(LearnerDAO(), repo).get_details(1))
        print('\nTASK 3 - Activity indexes')
        logs = client['learner_activity_demo']['activity_logs']
        logs.create_index('event_id', unique=True)
        logs.create_index('created_at', expireAfterSeconds=86400)
        logs.update_one({'event_id': 'demo-login-1'}, {'$setOnInsert': {
            'learner_id': 1, 'action': 'login', 'created_at': datetime.now(timezone.utc)}}, upsert=True)
        print('Unique event ID prevents duplicates; TTL removes expired logs after 24 hours (asynchronously).')
        print('Indexes:', list(logs.index_information()))
        print('\nTASK 4 - Load feedback for 50 learners')
        ids = range(1, 51)
        start = time.perf_counter()
        sequential = [repo.find(i) for i in ids]
        seq_time = time.perf_counter() - start
        start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=10) as pool:
            concurrent = list(pool.map(repo.find, ids))
        con_time = time.perf_counter() - start
        assert sequential == concurrent
        print(f'Sequential: {seq_time:.6f} s; concurrent: {con_time:.6f} s')
        print(f'Speedup: {seq_time / con_time:.2f}x; matching results: {len(concurrent)} learners')
        print('\nTASK 5 - Retry demonstration')
        def unavailable():
            raise ConnectionFailure('Simulated connection failure')
        try:
            retry(unavailable, (ConnectionFailure,))
        except DatabaseError as exc:
            print(exc)
        print('Completed successfully.')


class Tee:
    def __init__(self, console, file):
        self.console, self.file = console, file

    def write(self, text):
        self.console.write(text)
        self.file.write(text)
        return len(text)

    def flush(self):
        self.console.flush()
        self.file.flush()


if __name__ == '__main__':
    import sys
    with open(Path(__file__).with_name('output.txt'), 'w', encoding='utf-8') as file:
        with redirect_stdout(Tee(sys.stdout, file)):
            try:
                main()
            except (DatabaseError, PyMongoError, pyodbc.Error):
                print('Database operation failed. Check server availability, permissions and configuration.')
                sys.exit(1)
