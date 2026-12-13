import os

from airflow.sdk import asset
from selected_quotes import selected_quotes

OBJECT_STORAGE_SYSTEM = os.getenv("OBJECT_STORAGE_SYSTEM", default="s3")
OBJECT_STORAGE_CONN_ID = os.getenv("OBJECT_STORAGE_CONN_ID", default="s3_conn")
OBJECT_STORAGE_PATH_NEWSLETTER = os.getenv(
    "OBJECT_STORAGE_PATH_NEWSLETTER",
    default="my-newsletter-bucket/newsletter",
)


@asset(
    schedule=[selected_quotes],
)
def formatted_newsletter(context: dict) -> None:
    """
    Formats the newsletter.
    """
    from airflow.sdk import ObjectStoragePath

    object_storage_path = ObjectStoragePath(
        f"{OBJECT_STORAGE_SYSTEM}://{OBJECT_STORAGE_PATH_NEWSLETTER}",
        conn_id=OBJECT_STORAGE_CONN_ID,
    )

    date = context["dag_run"].run_after.strftime("%Y-%m-%d")

    # Bu run selected_quotes asset'i tarafından tetiklenir; XCom'u asset event'ini
    # üreten run'dan oku.
    events = context["triggering_asset_events"].get(selected_quotes, [])
    if not events:
        raise RuntimeError(
            "formatted_newsletter has no triggering selected_quotes asset event. "
            "Run the raw_zen_quotes DAG; it triggers the chain."
        )

    quotes = context["ti"].xcom_pull(
        dag_id="selected_quotes",
        task_ids="selected_quotes",
        key="return_value",
        run_id=events[-1].source_run_id,
    )

    newsletter_template_path = object_storage_path / "newsletter_template.txt"

    # Create directory if it doesn't exist
    object_storage_path.mkdir(parents=True, exist_ok=True)
    
    # Create template file if it doesn't exist
    if not newsletter_template_path.exists():
        default_template = """Daily Newsletter - {date}

Quote of the Day #1:
"{quote_text_1}"
- {quote_author_1}

Quote of the Day #2:
"{quote_text_2}"
- {quote_author_2}

Quote of the Day #3:
"{quote_text_3}"
- {quote_author_3}

Have a great day!
"""
        newsletter_template_path.write_text(default_template)

    newsletter_template = newsletter_template_path.read_text()

    newsletter = newsletter_template.format(
        quote_text_1=quotes["short_q"]["q"],
        quote_author_1=quotes["short_q"]["a"],
        quote_text_2=quotes["median_q"]["q"],
        quote_author_2=quotes["median_q"]["a"],
        quote_text_3=quotes["long_q"]["q"],
        quote_author_3=quotes["long_q"]["a"],
        date=date,
    )

    date_newsletter_path = object_storage_path / f"{date}_newsletter.txt"

    date_newsletter_path.write_text(newsletter)