# Transactions

Turn autocommit off to commit or roll back several statements together.

```python
from bigquery_adbc import dbapi

with dbapi.connect(project="my-project", dataset="my_dataset", autocommit=False) as connection:
    with connection.cursor() as cursor:
        cursor.execute("UPDATE accounts SET balance = balance - 10 WHERE id = 1")
        cursor.execute("UPDATE accounts SET balance = balance + 10 WHERE id = 2")
    connection.commit()
```

Closing the connection without a commit rolls back. The Python DB-API starts with autocommit off, as
its standard requires, so pass `autocommit=True` for independent queries. The C API starts with it
on, and `adbc.connection.autocommit` changes it.

## What BigQuery allows

BigQuery transactions cover `SELECT` and DML. Inside one, BigQuery refuses to create, alter or drop
permanent tables, and runs one statement at a time. [Bulk ingest](INGEST.md) and dbt's
[mutating operations](DBT.md#statement-operations) do not go through SQL and return `INVALID_STATE`
unless autocommit is on.

Isolation is always snapshot isolation. Setting another level returns `NOT_IMPLEMENTED`.

## How it works

The driver runs a transaction in a BigQuery session. It runs `BEGIN TRANSACTION` as a job of its own
just before the first statement that needs it, and reuses the session for the transactions that
follow.

A session belongs to one location. It is `bigquery.location` if set, otherwise the location of the
default dataset, otherwise `US`. Set `bigquery.location` if your data is elsewhere.

`COMMIT` or `ROLLBACK` written in SQL, also inside a script, ends the transaction too. The next
statement begins another.

## When something fails

A failed statement leaves the transaction open. Correct it and continue, or roll back:

```python
try:
    cursor.execute("INSERT INTO accounts (id) VALUES ('not a number')")
except dbapi.Error:
    connection.rollback()
```

A failed script keeps the changes it made before the error, as part of the transaction. After a
write conflict BigQuery says that the transaction is aborted, but only that statement is undone.

Sometimes the driver cannot know that the transaction is still open. Further SQL then returns
`INVALID_STATE` until you commit or roll back. Turning autocommit on commits too. This happens when:

- The failed SQL contains the word `COMMIT`, `ROLLBACK`, `CALL` or `EXECUTE`, also in a comment or a
  string. It may have ended the transaction before it failed.
- The statement was cancelled, or its answer was lost, so it may still be running.

If the transaction had in fact ended, the commit or rollback returns `INVALID_STATE` and the driver
closes the session. The next statement begins a new transaction.

BigQuery can also end the session during a transaction, which rolls its work back. Statements then
fail until you commit or roll back, which returns `INVALID_STATE` too. Run the whole transaction
again afterwards. In both cases, work that a script had already committed is kept.

If BigQuery refuses a commit, the transaction stays open. If a commit gets no definite answer, it
returns `IO` or `TIMEOUT` and its outcome is unknown. Check the data before you repeat the work.

## Cancelling and closing

- Cancelling while the first transaction begins stops the wait at once. Without an answer, the wait
  ends after a minute. If the job does start a session later, the driver ends it.
- A commit, a rollback and a later `BEGIN` cannot be cancelled. They wait up to a minute for
  BigQuery, plus up to ten seconds to clean up.
- After you cancel a statement, a commit, a rollback or a close waits until BigQuery has stopped it,
  which took 10 to 20 seconds when we tried it. BigQuery does not end a transaction in which a
  statement still runs, and it would commit a statement by itself that arrived after the end. If the
  statement does not stop within a minute, the commit fails and can be repeated. After a rollback or
  a close, the [tables can stay locked](LIMITATIONS.md#known-problems).
- Closing the connection rolls back and ends the session. A statement that outlives its connection
  returns `INVALID_STATE`.
