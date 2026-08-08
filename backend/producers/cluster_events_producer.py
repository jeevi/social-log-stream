import json
import time
from kafka import KafkaProducer

class ClusterEventsProducer:
    def __init__(self   ):
        self.producer = KafkaProducer(
            'bootstrap.servers': 'localhost:9092,localhost:9093,localhost:9094',
            'acks': 'all',
            'retries': 10,
        )

    def create_topic_if_not_exists(self, topic_name):
        admin = KafkaAdminClient(bootstrap_servers='localhost:9092,localhost:9093,localhost:9094')
        if topic_name not in admin.list_topics():
            admin.create_topics([NewTopic(name=topic_name, num_partitions=9, replication_factor=3)])

    def get_cluster_health(self):
        metadata = self.producer.list_topics()
        return {
            'brokers': len(metadata.brokers),
            'topics': len(metadata.topics),
            'status': 'healthy' if len(metadata.brokers) >= 2 else 'degraded'
    }