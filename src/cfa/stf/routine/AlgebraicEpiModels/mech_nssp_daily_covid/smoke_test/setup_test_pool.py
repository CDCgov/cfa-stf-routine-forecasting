"""Provision the Azure Batch pool for the CA mechanistic NSSP smoke test."""

import argparse

import cfa.cloudops

from cfa.stf.routine.create_pool import POOL_CONFIGS

DEFAULT_POOL = "stf-mech-nssp-smoke-ca"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool-name", default=DEFAULT_POOL)
    args = parser.parse_args()

    # The same machines as the pool that runs the model in production.
    vm_size, _ = POOL_CONFIGS["stf-routine-4cpu"]
    client = cfa.cloudops.CloudClient(keyvault="cfa-predict")
    client.create_pool(
        pool_name=args.pool_name,
        vm_size=vm_size,
        # The containers the Dagster Batch executor binds into every task.
        mounts=[
            "stf-routine-forecasting-prod-output",
            "stf-routine-forecasting-test-output",
            "stf-routine-forecasting-prod-filter-states",
            "stf-routine-forecasting-test-filter-states",
        ],
        max_autoscale_nodes=1,
        replace_existing_pool=False,
    )
    print(f"Azure Batch smoke-test pool: {args.pool_name}")


if __name__ == "__main__":
    main()
