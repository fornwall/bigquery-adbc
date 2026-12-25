"""Python model that dbt uploads and submits through the driver.

dbt uploads the compiled model to `gs://{gcs_bucket}/{schema}/{alias}.py` and then submits it to a
Dataproc cluster. The profile names a cluster that does not exist, so the submission fails there.
The runner checks both.
"""


def model(dbt, session):
    dbt.config(
        materialized="table",
        submission_method="cluster",
        tags=["python_model"],
    )
    # The uploaded source must name this relation, although the job never runs.
    orders = dbt.ref("fct_orders")
    return orders.groupBy("customer_id").sum("order_total")
