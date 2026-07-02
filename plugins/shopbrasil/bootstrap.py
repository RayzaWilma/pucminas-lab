# plugins/shopbrasil/bootstrap.py

from airflow.models.pool import Pool
from airflow.settings import Session

from shopbrasil.config import (
    ECOMMERCE_POOL,
    ECOMMERCE_POOL_SLOTS,
    ECOMMERCE_POOL_DESCRIPTION,
)


def create_pools() -> None:
    session = Session()

    pool = session.query(Pool).filter(
        Pool.pool == ECOMMERCE_POOL
    ).first()

    if not pool:
        session.add(
            Pool(
                pool=ECOMMERCE_POOL,
                slots=ECOMMERCE_POOL_SLOTS,
                description=ECOMMERCE_POOL_DESCRIPTION,
            )
        )
        session.commit()
        print(f"Pool '{ECOMMERCE_POOL}' criado.")
    else:
        print(f"Pool '{ECOMMERCE_POOL}' já existe.")

    session.close()


def bootstrap() -> None:
    create_pools()


if __name__ == "__main__":
    bootstrap()