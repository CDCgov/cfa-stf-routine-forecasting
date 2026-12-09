"""Create the Azure Batch pool used by routine forecasting."""

import cfa.cloudops


def main(
    *,
    pool_name: str = "stf-routine-forecasting-pool",
    max_autoscale_nodes: int = 400,
    replace_existing_pool: bool = True,
) -> None:
    """Create an Azure Batch pool with the routine forecasting mounts."""
    client = cfa.cloudops.CloudClient(keyvault="cfa-predict")
    client.create_pool(
        pool_name=pool_name,
        vm_size="small",
        mounts=[
            "stf-routine-forecasting-prod-output",
            "stf-routine-forecasting-test-output",
            "stf-routine-forecasting-prod-filter-states",
            "stf-routine-forecasting-test-filter-states",
        ],
        max_autoscale_nodes=max_autoscale_nodes,
        low_priority_nodes=0,
        cache_blobfuse=True,
        replace_existing_pool=replace_existing_pool,
    )


if __name__ == "__main__":
    main()
