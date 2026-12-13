import os

from airflow.sdk import asset
from raw_zen_quotes import raw_zen_quotes

@asset(schedule=[raw_zen_quotes])
def selected_quotes(context: dict) -> dict:
    """
    Transforms the extracted raw_zen_quotes.
    """

    import numpy as np

    # This DAG run is triggered by the raw_zen_quotes asset, so it has no logical date and its
    # run_id does not exist in the raw_zen_quotes DAG. xcom_pull with include_prior_dates=True
    # finds nothing in that case and returns None. Read the XCom of the run that produced the
    # asset event instead.
    events = context["triggering_asset_events"].get(raw_zen_quotes, [])
    if not events:
        raise RuntimeError(
            "selected_quotes has no triggering raw_zen_quotes asset event. "
            "Run the raw_zen_quotes DAG; it triggers this one."
        )

    quotes = context["ti"].xcom_pull(
        dag_id="raw_zen_quotes",
        task_ids="raw_zen_quotes",
        key="return_value",
        run_id=events[-1].source_run_id,
    )

    quotes_character_counts = [int(quote["c"]) for quote in quotes]
    median = np.median(quotes_character_counts)

    median_quote = min(
        quotes,
        key=lambda quote: abs(int(quote["c"]) - median),
    )
    quotes.pop(quotes.index(median_quote))
    short_quote = [quote for quote in quotes if int(quote["c"]) < median][0]
    long_quote = [quote for quote in quotes if int(quote["c"]) > median][0]

    return {
        "median_q": median_quote,
        "short_q": short_quote,
        "long_q": long_quote,
    }