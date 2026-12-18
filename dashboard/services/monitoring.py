import json
import os
from urllib.request import urlopen
from xml.etree import ElementTree

import streamlit as st


def json_at(url):
    with urlopen(url, timeout=1.5) as response:
        return json.load(response)


@st.cache_data(ttl=30, show_spinner=False)
def cluster_status():
    stats = {
        s: "Non disponible"
        for s in (
            "Kafka",
            "NameNode",
            "DataNodes actifs",
            "Réplication HDFS",
            "Spark Master",
            "Workers actifs",
        )
    }
    hdfs = os.getenv("TRENDCAST_NAMENODE_HTTP", "http://localhost:9870")
    spark = os.getenv("TRENDCAST_SPARK_HTTP", "http://localhost:8080")
    try:
        bean = json_at(hdfs + "/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo")[
            "beans"
        ][0]
        stats["DataNodes actifs"] = len(json.loads(bean["LiveNodes"]))
        stats["NameNode"] = "Répond au JMX"
        with urlopen(hdfs + "/conf?name=dfs.replication", timeout=1.5) as response:
            stats["Réplication HDFS"] = (
                ElementTree.parse(response).findtext(".//property/value")
                or "Non disponible"
            )
    except (OSError, ValueError, KeyError, IndexError, ElementTree.ParseError):
        pass
    try:
        master = json_at(spark + "/json/")
        stats["Workers actifs"] = sum(w["state"] == "ALIVE" for w in master["workers"])
        stats["Spark Master"] = master["status"]
    except (OSError, ValueError, KeyError):
        pass
    # Broker metadata is stronger evidence than an open TCP port.
    try:
        from kafka import KafkaConsumer
        from kafka.errors import KafkaError

        try:
            consumer = KafkaConsumer(
                bootstrap_servers=os.getenv("TRENDCAST_KAFKA", "localhost:9092"),
                group_id=None,
                enable_auto_commit=False,
                api_version_auto_timeout_ms=1000,
                request_timeout_ms=2500,
                session_timeout_ms=1600,
                heartbeat_interval_ms=500,
                connections_max_idle_ms=4000,
            )
            try:
                stats["Kafka"] = (
                    "Métadonnées reçues"
                    if consumer.bootstrap_connected()
                    else "Non disponible"
                )
            finally:
                consumer.close()
        except (KafkaError, OSError, ValueError):
            pass
    except ImportError:
        pass
    return stats
