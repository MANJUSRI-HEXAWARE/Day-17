# Design note

SQL Server owns learner identity, enrolment and progress. Primary and foreign keys keep enrolments linked to learners. The progress view joins both tables. MongoDB owns feedback and activity events, which can evolve independently. The service joins the two results using learner_id; it does not assume a cross-database transaction or foreign key.

The unique event_id index prevents duplicate activity events. The TTL index uses a BSON UTC date and expires activity after 24 hours; MongoDB deletes expired documents asynchronously.

A shared MongoClient is thread-safe and maintains a connection pool. Ten workers fetch feedback for 50 learners. The program measures both approaches using perf_counter and checks that results match. Concurrency may be slower on a local server because of overhead.

Connection and timeout failures on reads are retried three times with increasing delays. Writes are not blindly retried by application code because their outcome may be uncertain; MongoDB driver retryable writes are enabled where supported. Error messages omit connection strings and passwords. SQL connections and the MongoClient are closed using context managers.

## Run
Install `pyodbc` and `pymongo`. In SSMS create a dedicated database using `CREATE DATABASE LearnerActivityDemo;` once. Start MongoDB. Set LEARNER_SERVER and LEARNER_DRIVER environment variables if defaults differ; optionally set MONGO_URI and LEARNER_DATABASE. Run `python learner.py`. The script creates tables, view, demo data and indexes. Use dedicated demo databases only. SQL Server 2016 SP1 or newer is required for CREATE OR ALTER VIEW. The output file is overwritten with actual console results on execution.
