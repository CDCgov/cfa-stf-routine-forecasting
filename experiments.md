## Experiments for cfa-dagster jk-trycatch-batch

1. Run full pipeline run and see if anything happens. Unlikely, but want to get a baseline to see errors.
    - Run b9eac9e5 qxk3 dev server, 12/28/26 2:31 EST
    - Full run
        - No errors related to this bug.
2. Smoke tests?
    - Create temporary code in executor that artificially injects a parameter that will trip the command line length error. Gio's suggestion.
        - Pushed cfa-dagster branch, rebuilt stf with new code.
        - Run 650b5e86 just covid AR
            - This didn't do anything new, investigating the cli additions