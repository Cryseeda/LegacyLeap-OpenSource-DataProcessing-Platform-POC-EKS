#!/usr/bin/env python3

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import sys
import time
from random import random
from operator import add

from pyspark.sql import SparkSession
import logging


if __name__ == "__main__":
    """
        Usage: long_running_pi [partitions] [sleep_seconds]

        Runs a standard Pi estimation and then waits (default 600 seconds)
        to keep the application alive for metrics/monitoring validation.
    """
    logging.basicConfig(
        stream=sys.stdout,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    logger = logging.getLogger("long_running_pi")

    logger.info("Starting long_running_pi application")
    spark = SparkSession \
        .builder \
        .appName("PythonPi-LongRunning") \
        .getOrCreate()
    logger.info("SparkSession created")

    partitions = int(sys.argv[1]) if len(sys.argv) > 1 else 2
    sleep_seconds = int(sys.argv[2]) if len(sys.argv) > 2 else 600
    logger.info("Parameters: partitions=%s, sleep_seconds=%s", partitions, sleep_seconds)

    n = 100000 * partitions
    logger.info("Total iterations (n) set to %s", n)

    def f(_: int) -> float:
        x = random() * 2 - 1
        y = random() * 2 - 1
        return 1 if x ** 2 + y ** 2 <= 1 else 0

    try:
        logger.info("Starting Pi estimation computation")
        count = spark.sparkContext.parallelize(range(1, n + 1), partitions).map(f).reduce(add)
        pi_estimate = 4.0 * count / n
        logger.info("Pi is roughly %f", pi_estimate)

        # Keep the application alive for at least 10 minutes (or provided duration)
        # so that Prometheus/Grafana can scrape driver/executor metrics.
        logger.info("Long-running hold: sleeping for %s seconds...", sleep_seconds)
        time.sleep(sleep_seconds)
        logger.info("Woke up; stopping Spark application.")
    except Exception:
        logger.exception("Unhandled exception during long_running_pi execution")
        raise
    finally:
        spark.stop()
        logger.info("SparkSession stopped. Exiting application.")
