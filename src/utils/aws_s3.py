import io
import logging
import os

import boto3
import polars as pl
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


class S3Manager:
    
    """Gerencia uploads e leituras de arquivos Parquet no Data Lake (Amazon S3)."""

    def __init__(self) -> None:
        self.bucket = os.getenv("AWS_S3_BUCKET")
        self.region = os.getenv("AWS_REGION")
        self.prefix_base = os.getenv("S3_PREFIX_BASE")

        if not self.bucket:
            raise ValueError("Variavel AWS_S3_BUCKET nao encontrada no .env")
            
        self.client = boto3.client(
            "s3",
            region_name=self.region,
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        )     

    def _build_key(self, layer: str, table: str, dt_ref: str) -> str:

        """Padroniza o caminho particionado no padrao Medallion."""
        
        return f"{self.prefix_base}/{layer}/{table}/dt_ref={dt_ref}/data.parquet"       

    
    def upload_parquet(self, df: pl.DataFrame, layer: str, table: str, dt_ref: str) -> str:
        
        """Envia um DataFrame Polars em formato Parquet para o S3."""
        
        s3_key = self._build_key(layer, table, dt_ref)

        buffer = io.BytesIO()
        
        df.write_parquet(buffer)
        
        buffer.seek(0)

        self.client.put_object(
            Bucket=self.bucket,
            Key=s3_key,
            Body=buffer.getvalue(),
        )
        
        uri = f"s3://{self.bucket}/{s3_key}"
        
        logger.info("Upload concluido: %s (%d linhas)", uri, df.height)
        
        return uri    

    def read_parquet(self, layer: str, table: str, dt_ref: str) -> pl.DataFrame:
        
        """Le arquivo Parquet particionado do S3 direto para um DataFrame Polars."""
        
        s3_key = self._build_key(layer, table, dt_ref)
        
        response = self.client.get_object(Bucket=self.bucket, Key=s3_key)
        
        buffer = io.BytesIO(response["Body"].read())

        df = pl.read_parquet(buffer)
        
        logger.info("Leitura conclusao: s3://%s/%s (%d linhas)", self.bucket, s3_key, df.height)
        
        return df        