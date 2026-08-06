# Contributing

Contributions should keep both workflows path-agnostic and avoid embedding real client, fund, or institutional data.

1. Create a branch from `main`.
2. Add focused tests for reusable transformations.
3. Run `python -m unittest discover -s tests -v`.
4. Confirm `python pipelines.py --help` still loads.
5. Open a pull request with the input schema and output impact documented.

Never commit credentials, production paths, client identifiers, or source workbooks.
