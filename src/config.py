import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    namespace: str
    kafka_bootstrap: str
    topic: str
    partitions: int
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    bucket: str
    checkpoint_root: str
    evidence_dir: str
    watermark_seconds: int
    window_seconds: int
    spark_master: str
    shuffle_partitions: int
    source_commit: str

    @property
    def warehouse(self):
        return f"s3a://{self.bucket}/{self.namespace}/warehouse"

    def path(self, layer, table=None):
        base = f"{self.warehouse}/{layer}"
        return f"{base}/{table}" if table else base

    def checkpoint(self, name):
        return f"{self.checkpoint_root}/{self.namespace}/{name}"

    def export(self, name):
        return f"{self.evidence_dir}/exports/{self.namespace}/{name}"

    @classmethod
    def from_env(cls, namespace="acceptance"):
        return cls(
            namespace=namespace,
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
            topic=os.getenv("KAFKA_TOPIC", "streamlake-events"),
            partitions=int(os.getenv("KAFKA_PARTITIONS", "3")),
            s3_endpoint=os.getenv("S3_ENDPOINT", "http://localstack:4566"),
            s3_access_key=os.getenv("S3_ACCESS_KEY", "test"),
            s3_secret_key=os.getenv("S3_SECRET_KEY", "test"),
            s3_region=os.getenv("S3_REGION", "us-east-1"),
            bucket=os.getenv("S3_BUCKET", "streamlake"),
            checkpoint_root=os.getenv("CHECKPOINT_ROOT", "/data/checkpoints"),
            evidence_dir=os.getenv("EVIDENCE_DIR", "/data/evidence"),
            watermark_seconds=int(os.getenv("WATERMARK_SECONDS", "300")),
            window_seconds=int(os.getenv("WINDOW_SECONDS", "300")),
            spark_master=os.getenv("SPARK_MASTER", "local[2]"),
            shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4")),
            source_commit=os.getenv("SOURCE_COMMIT", "unknown"),
        )
