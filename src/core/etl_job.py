import logging
import os
from abc import ABC, abstractmethod

import polars as pl
from dotenv import load_dotenv

from src.utils.azure_adls import AzureADLSManager

load_dotenv()

logger = logging.getLogger(__name__)


class ETLJob(ABC):

    """Classe base para todos os jobs ETL (Ingestao Silver e Gold)."""

    def __init__(self, dt_ref: str) -> None:
        self.dt_ref = dt_ref
        provider = os.getenv("CLOUD_PROVIDER", "azure").strip().lower()
        if provider == "azure":
            self.storage = AzureADLSManager()
        elif provider == "aws":
            from src.utils.aws_s3 import S3Manager

            self.storage = S3Manager()
        else:
            raise ValueError(f"CLOUD_PROVIDER inválido: {provider}")
        self.s3 = self.storage

    @abstractmethod
    def extract(self) -> pl.DataFrame | dict[str, pl.DataFrame]:
        """Extrai os dados da origem (API, Faker ou Lake)."""

    @abstractmethod
    def transform(
        self, data: pl.DataFrame | dict[str, pl.DataFrame]
    ) -> pl.DataFrame | dict[str, pl.DataFrame]:
        """Aplica tipagem, limpeza e regras de negocio."""

    @abstractmethod
    def load(self, data: pl.DataFrame | dict[str, pl.DataFrame]) -> list[str] | str:
        """Grava o resultado no Lake (Parquet particionado)."""

    def run(self) -> None:
        """Orquestra o fluxo padrao ETL."""
        logger.info("Iniciando %s | dt_ref=%s", self.__class__.__name__, self.dt_ref)
        raw_data = self.extract()
        transformed_data = self.transform(raw_data)
        result = self.load(transformed_data)
        logger.info("Finalizado %s | Saida: %s", self.__class__.__name__, result)