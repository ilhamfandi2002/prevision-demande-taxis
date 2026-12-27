"""Télécharge les connecteurs Spark depuis Maven Central, dans le dossier jars de pyspark."""
from pathlib import Path

import pyspark
import requests

MAVEN = "https://repo1.maven.org/maven2/"
SPARK = pyspark.__version__
JARS = [
    "io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar",
    "io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar",
    f"org/apache/spark/spark-sql-kafka-0-10_2.12/{SPARK}/spark-sql-kafka-0-10_2.12-{SPARK}.jar",
    f"org/apache/spark/spark-token-provider-kafka-0-10_2.12/{SPARK}/spark-token-provider-kafka-0-10_2.12-{SPARK}.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
]
dossier = Path(pyspark.__file__).parent / "jars"
for jar in JARS:
    reponse = requests.get(MAVEN + jar, timeout=120)
    reponse.raise_for_status()
    (dossier / jar.rsplit("/", 1)[1]).write_bytes(reponse.content)
    print("ok", jar)
