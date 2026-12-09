"""Provision the Azure Batch pool for the CA mechanistic NSSP smoke test."""

import argparse

from cfa.stf.routine.create_pool import main as create_pool

DEFAULT_POOL = "stf-mech-nssp-smoke-ca"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool-name", default=DEFAULT_POOL)
    args = parser.parse_args()
    create_pool(
        pool_name=args.pool_name,
        max_autoscale_nodes=1,
        replace_existing_pool=False,
    )
    print(f"Azure Batch smoke-test pool: {args.pool_name}")


if __name__ == "__main__":
    main()
