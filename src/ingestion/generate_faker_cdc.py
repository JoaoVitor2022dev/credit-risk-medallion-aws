import argparse
import logging
import random
from datetime import datetime, timedelta

import polars as pl
from faker import Faker

from src.core.etl_job import ETLJob

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


class FakerCdcIngestionJob(ETLJob):
    
    """Gera dados sinteticos de clientes e contratos (CDC) -> Lake Bronze."""

    def __init__(
        self,
        dt_ref: str,
        num_clientes: int = 500,
        num_contratos: int = 1200,
        seed: int = 42,
    ) -> None:
        super().__init__(dt_ref=dt_ref)
        self.num_clientes = num_clientes
        self.num_contratos = num_contratos
        self.seed = seed
        self.fake = Faker("pt_BR")
        Faker.seed(seed)
        random.seed(seed)

    def _gerar_clientes(self) -> list[dict]:
        
        """Simula a base cadastral e financeira dos clientes (LGPD-safe)."""
        
        clientes = []

        for i in range(1, self.num_clientes + 1):
            clientes.append(
                {
                    "cliente_id": f"CLI_{i:05d}",
                    "nome": self.fake.name(),
                    "cidade": self.fake.city(),
                    "estado": self.fake.state_abbr(),
                    "renda_mensal": round(random.uniform(1800.0, 25000.0), 2),
                    "score_credito": random.randint(300, 950),
                }
            )

        return clientes

    def _gerar_contratos(self, clientes_ids: list[str]) -> list[dict]:
        
        """Simula contratos de credito com safras e faixas de atraso realistas."""
        
        data_ref_dt = datetime.strptime(self.dt_ref, "%Y-%m-%d").date()
        
        contratos = []

        for i in range(1, self.num_contratos + 1):
        
            # Safras distribuicao nos ultimos 12 meses (Vintage Analysis)
        
            dias_atras_contratacao = random.randint(15, 365)
            data_contratacao = data_ref_dt - timedelta(days=dias_atras_contratacao)

            # Simulacao realista de inadimplencia: ~70% em dia, ~30% em algum atraso
        
            faixa = random.random()

            if faixa < 0.70:
                dias_atraso = 0
            elif faixa < 0.80:
                dias_atraso = random.randint(1, 30)
            elif faixa < 0.87:
                dias_atraso = random.randint(31, 60)
            elif faixa < 0.92:
                dias_atraso = random.randint(61, 90)
            else:
                dias_atraso = random.randint(91, 240)

            contratos.append(
                {
                    "contrato_id": f"CTR_{i:06d}",
                    "cliente_id": random.choice(clientes_ids),
                    "data_contratacao": data_contratacao.isoformat(),
                    "valor_contrato": round(random.uniform(1000.0, 80000.0), 2),
                    "taxa_juros_mensal": round(random.uniform(1.5, 6.9), 2),
                    "dias_atraso": dias_atraso,
                }
            )

        return contratos

    def extract(self) -> dict[str, pl.LazyFrame]:
        
        """Gera em memoria os LazyFrames brutos de clientes e contratos."""
        
        logger.info(
            "Gerando dados sinteticos | clientes=%d | contratos=%d",
            self.num_clientes,
            self.num_contratos,
        )

        clientes = self._gerar_clientes()
        
        clientes_ids = [c["cliente_id"] for c in clientes]
        
        contratos = self._gerar_contratos(clientes_ids)

        lf_clientes = (
        
            pl.DataFrame(clientes).lazy()
        
            if clientes
            else pl.LazyFrame(
                schema={
                    "cliente_id": pl.Utf8,
                    "nome": pl.Utf8,
                    "cidade": pl.Utf8,
                    "estado": pl.Utf8,
                    "renda_mensal": pl.Float64,
                    "score_credito": pl.Int64,
                }
            )
        )

        lf_contratos = (
            pl.DataFrame(contratos).lazy()
            if contratos
            else pl.LazyFrame(
                schema={
                    "contrato_id": pl.Utf8,
                    "cliente_id": pl.Utf8,
                    "data_contratacao": pl.Utf8,
                    "valor_contrato": pl.Float64,
                    "taxa_juros_mensal": pl.Float64,
                    "dias_atraso": pl.Int64,
                }
            )
        )

        return {
            "clientes_cdc": lf_clientes,
            "contratos_cdc": lf_contratos,
        }

    def transform(self, data: dict[str, pl.LazyFrame]) -> dict[str, pl.LazyFrame]:
       
        """Aplica tipagem forte e adiciona particao dt_ref via LazyFrame."""
       
        lf_clientes = data["clientes_cdc"].with_columns(
            [
                pl.col("renda_mensal").cast(pl.Float64, strict=False),
                pl.col("score_credito").cast(pl.Int64, strict=False),
                pl.lit(self.dt_ref).alias("dt_ref"),
            ]
        )

        lf_contratos = data["contratos_cdc"].with_columns(
            [
                pl.col("data_contratacao").str.strptime(
                    pl.Date, "%Y-%m-%d", strict=False
                ),
                pl.col("valor_contrato").cast(pl.Float64, strict=False),
                pl.col("taxa_juros_mensal").cast(pl.Float64, strict=False),
                pl.col("dias_atraso").cast(pl.Int64, strict=False),
                pl.lit(self.dt_ref).alias("dt_ref"),
            ]
        )

        return {
            "clientes_cdc": lf_clientes,
            "contratos_cdc": lf_contratos,
        }

    def load(self, data: dict[str, pl.LazyFrame]) -> list[str]:
        
        """Materializa os LazyFrames e envia clientes_cdc e contratos_cdc em Parquet."""
        
        paths = []

        for table_name, lf in data.items():
            path = f"{table_name}/dt_ref={self.dt_ref}/data.parquet"
            df = lf.collect()
            uploaded_path = self.storage.upload_parquet(df, path)
            paths.append(uploaded_path)

        return paths


if __name__ == "__main__":
  
    parser = argparse.ArgumentParser(description="Geracao sintetica CDC -> Lake Bronze")
  
    parser.add_argument(
        "--dt-ref",
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Data de referencia no formato YYYY-MM-DD",
    )
   
    args = parser.parse_args()

    job = FakerCdcIngestionJob(dt_ref=args.dt_ref)
   
    job.run()