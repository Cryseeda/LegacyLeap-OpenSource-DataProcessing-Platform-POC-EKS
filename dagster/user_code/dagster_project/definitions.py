import dagster as dg
from submit_multiple_spark_yamls import all_spark_applications, spark_parallel_job
from submit_spark_yaml import spark_yaml_submission, single_spark_job
from submit_sequence_spark_yamls import spark_yaml_sequence_1, spark_yaml_sequence_2, spark_yaml_sequence_3, spark_job_sequence
from submit_multiple_spark_parallel_assets import spark_yaml_parallel_1, spark_yaml_parallel_2, spark_yaml_parallel_3, spark_job_parallel_assets
from spark_logs_manager import spark_logs_manager


defs = dg.Definitions(
    assets=[spark_yaml_submission, spark_yaml_sequence_1, spark_yaml_sequence_2, 
    spark_yaml_sequence_3, all_spark_applications, spark_yaml_parallel_1, 
    spark_yaml_parallel_2, spark_yaml_parallel_3],
    resources={
        "spark_logs_manager": spark_logs_manager,
    },
    jobs=[single_spark_job, spark_job_sequence, spark_parallel_job, spark_job_parallel_assets]
)
