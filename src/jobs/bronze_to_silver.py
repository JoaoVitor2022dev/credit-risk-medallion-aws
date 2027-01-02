import argparse
import logging
from datetime import datetime

import polars as pl

from src.core.etl_job import ETLJob

logger = logging.getLogger(__name__)


class BronzeToSilverJob(ETLJob):

    """Consolida e padroniza clientes, contratos e series do BCB da Bronze para a Silver."""

    def extract(self) -> dict[str, pl.LazyFrame]:

        return {
            "clientes": self.storage.read_parquet_lazy(
                f"bronze/clientes_cdc/dt_ref={self.dt_ref}/data.parquet"
            ),
            "contratos": self.storage.read_parquet_lazy(
                f"bronze/contratos_cdc/dt_ref={self.dt_ref}/data.parquet"
            ),
            "bcb_sgs": self.storage.read_parquet_lazy(
                f"bronze/bcb_sgs/dt_ref={self.dt_ref}/data.parquet"
            ),
        }

    def transform(self, data: dict[str, pl.LazyFrame]) -> dict[str, pl.LazyFrame]:
     
        clientes = (
            data["clientes"]
            .unique(subset=["cliente_id"], keep="last")
            .with_columns(
                pl.col("estado").str.strip_chars().str.to_uppercase(),
                pl.col("renda_mensal").cast(pl.Float64, strict=False),
                pl.col("score_credito").cast(pl.Int64, strict=False),
            )
        )

        contratos = (
            data["contratos"]
            .unique(subset=["contrato_id"], keep="last")
            .with_columns(
                pl.col("data_contratacao").cast(pl.Date, strict=False),
                pl.col("valor_contrato").cast(pl.Float64, strict=False),
                pl.col("taxa_juros_mensal").cast(pl.Float64, strict=False),
                pl.col("dias_atraso").cast(pl.Int64, strict=False),
            )
        )

        bcb_sgs = (
            data["bcb_sgs"]
            .unique(subset=["data_referencia", "codigo_serie"], keep="last")
            .with_columns(
                pl.col("data_referencia").cast(pl.Date, strict=False),
                pl.col("valor").cast(pl.Float64, strict=False),
            )
        )

        return {
            "clientes": clientes,
            "contratos": contratos,
            "bcb_sgs": bcb_sgs,
        }

    def load(self, data: dict[str, pl.LazyFrame]) -> list[str]:
        outputs: list[str] = []

        for table_name, lf in data.items():
            path = f"{table_name}/dt_ref={self.dt_ref}/data.parquet"
            df = lf.collect()
            outputs.append(self.storage.upload_parquet(df, path, container="silver"))

        return outputs 


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    parser = argparse.ArgumentParser(description="Bronze -> Silver")
    parser.add_argument(
        "--dt-ref",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Data de referencia no formato YYYY-MM-DD",
    )
    args = parser.parse_args()

    BronzeToSilverJob(dt_ref=args.dt_ref).run()