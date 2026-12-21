"""Provision an Azure Batch pool used by routine forecasting."""

import argparse

import cfa.cloudops

# Pool ID to (VM size, maximum number of dedicated autoscale nodes).
POOL_CONFIGS = {
    "stf-routine-2cpu": ("Standard_D2ads_v5", 400),
    "stf-routine-4cpu": ("Standard_D4ads_v5", 400),
    "stf-routine-64cpu": ("Standard_F64s_v2", 100),
}


def main() -> None:
    """Provision the Dagster pool selected on the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pool_name", choices=POOL_CONFIGS)
    parser.add_argument(
        "--replace-existing-pool",
        action="store_true",
        help="Apply the configuration to an existing pool. Drain its tasks first.",
    )
    args = parser.parse_args()

    vm_size, max_autoscale_nodes = POOL_CONFIGS[args.pool_name]
    client = cfa.cloudops.CloudClient(keyvault="cfa-predict")
    client.create_pool(
        pool_name=args.pool_name,
        vm_size=vm_size,
        mounts=[
            "nssp-archival-vintages",
            "nssp-etl",
            "nwss-vintages",
            "prod-param-estimates",
            "stf-routine-forecasting-config",
            "stf-routine-forecasting-prod-output",
            "stf-routine-forecasting-test-output",
            "stf-routine-forecasting-prod-filter-states",
            "stf-routine-forecasting-test-filter-states",
        ],
        max_autoscale_nodes=max_autoscale_nodes,
        replace_existing_pool=args.replace_existing_pool,
    )


if __name__ == "__main__":
    main()
