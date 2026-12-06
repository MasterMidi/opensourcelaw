from dagster import (
    AssetSelection,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)

from learning import (
    parsed_titles_are_not_empty,
)
from src.assets.djv.html_raw import djv_html
from src.assets.djv.law_links import djv_law_links
from src.assets.djv.parsed import djv_parsed
from src.assets.retsinformation.documents_raw import retsinfo_documents
from src.assets.retsinformation.documents_parsed import retsinfo_parsed_documents
from src.assets.retsinformation.documents_sqlite import retsinfo_documents_sqlite
from src.assets.retsinformation.sitemap_index import retsinfo_sitemap_index
from src.assets.retsinformation.sitemap_pages import retsinfo_sitemap_pages
from src.resources import (
    DotnetScriptResource,
    LearningStorageResource,
    RetsinformationHttpResource,
    S3ObjectStoreResource,
)

learning_file_pipeline_job = define_asset_job(
    name="learning_file_pipeline", selection="*parsed_titles_from_files"
)

# DJV has no download API: the HTML export is saved by hand per edition, so the
# job is launched manually (no schedule).
djv_pipeline_job = define_asset_job(
    name="djv_pipeline",
    selection=AssetSelection.groups("djv"),
)

learning_file_pipeline_schedule = ScheduleDefinition(
    job=learning_file_pipeline_job, cron_schedule="30 * * * *"
)

defs = Definitions(
    assets=[
        retsinfo_sitemap_index,
        retsinfo_sitemap_pages,
        retsinfo_documents,
        retsinfo_parsed_documents,
        retsinfo_documents_sqlite,
        djv_html,
        djv_parsed,
        djv_law_links,
    ],
    asset_checks=[parsed_titles_are_not_empty],
    jobs=[learning_file_pipeline_job, djv_pipeline_job],
    schedules=[learning_file_pipeline_schedule],
    resources={
        "dotnet_script": DotnetScriptResource(),
        "learning_storage": LearningStorageResource(),
        "raw_object_store": S3ObjectStoreResource(),
        "retsinformation_http": RetsinformationHttpResource(),
    },
)
