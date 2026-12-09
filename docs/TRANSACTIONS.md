# Transactions

With autocommit on, every statement takes effect by itself. Turn it off to commit or roll back
several statements together.

```python
from bigquery_adbc import dbapi

uri = "bigquery:///my-project?DatasetId=my_dataset"
with dbapi.connect(uri, autocommit=False) as connection, connection.cursor() as cursor:
    cursor.execute("UPDATE accounts SET balance = balance - 10 WHERE id = 1")
    cursor.execute("UPDATE accounts SET balance = balance + 10 WHERE id = 2")
    connection.commit()
```

Closing the connection without a commit rolls back. The Python DB-API starts with autocommit off, as
its standard requires, so pass `autocommit=True` for independent queries. The C and Rust APIs start
with it on, and `adbc.connection.autocommit` changes it.

## What BigQuery allows

BigQuery transactions cover `SELECT` and DML. Inside one, BigQuery refuses to create, alter or drop
permanent tables. [Bulk ingest](INGEST.md) and dbt's [mutating
operations](DBT.md#statement-operations) do not go through SQL and return `INVALID_STATE` unless
autocommit is on.

Isolation is always snapshot isolation. `adbc.connection.transaction.isolation_level` accepts the
default and snapshot levels, and others return `NOT_IMPLEMENTED`.

## How it works

The driver runs a transaction in a BigQuery session. It sends `BEGIN TRANSACTION` together with the
first statement that needs it, and reuses the session for the transactions that follow.

A session belongs to one location. It is `bigquery.location` if set, otherwise the location of the
default dataset, otherwise `US`. Set `bigquery.location` if your data is elsewhere.

`COMMIT` or `ROLLBACK` written in SQL, also inside a script, ends the transaction too. The next
statement begins another.

## When something fails

After a statement fails, commit or roll back before you run more SQL:

```python
try:
    cursor.execute("INSERT INTO accounts (id) VALUES ('not a number')")
except dbapi.Error:
    connection.rollback()
```

A failed script may have ended the transaction before it failed, and BigQuery's answer to a failed
statement usually does not say whether it was a script. The driver therefore treats the state as
unknown, even after a syntax error, and further SQL returns `INVALID_STATE`. A commit at this point
keeps the work of the statements that succeeded. Turning autocommit on commits too. Only when the
driver can confirm that a single statement failed, or that BigQuery never created its job, can you
continue without this step.

If the transaction had in fact ended, the commit or rollback returns `INVALID_STATE` and the driver
closes the session. Work that a script committed cannot be rolled back.

If BigQuery refuses a commit, the transaction stays open. If a commit gets no definite answer, it
returns `IO` or `TIMEOUT` and its outcome is unknown. Check the data before you repeat the work.

## Cancelling and closing

- Cancelling while the first transaction begins stops the wait at once. Without an answer, the wait
  ends after a minute. If the job does start a session later, the driver ends it.
- A commit, a rollback and a later `BEGIN` cannot be cancelled. They wait up to a minute for
  BigQuery, plus up to ten seconds to clean up.
- Closing the connection rolls back and ends the session. Inside a Tokio runtime this happens in the
  background. A statement that outlives its connection returns `INVALID_STATE`.
