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
        self.storage = AzureADLSManager()

    @abstractmethod
    def extract(self) -> pl.LazyFrame | dict[str, pl.LazyFrame]:
       """Extrai os dados da origem (API, Faker ou Lake)."""

    @abstractmethod
    def transform( self, data: pl.LazyFrame | dict[str, pl.LazyFrame],
    ) -> pl.LazyFrame | dict[str, pl.LazyFrame]:
        """Aplica tipagem, limpeza e regras de negocio."""

    @abstractmethod
    def load(self, data: pl.LazyFrame | dict[str, pl.LazyFrame]) -> list[str] | str:
       """Grava o resultado no Lake (Parquet particionado)."""

    def run(self) -> None:
        
        """Orquestra o fluxo padrao ETL."""
        
        logger.info("Iniciando %s | dt_ref=%s", self.__class__.__name__, self.dt_ref)
        
        raw_data = self.extract()
        
        transformed_data = self.transform(raw_data)
        
        result = self.load(transformed_data)
        
        logger.info("Finalizado %s | Saida: %s", self.__class__.__name__, result)