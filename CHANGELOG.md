# Changelog

## Unreleased

- `dazsqlcheck init` and `init_contract()` copy the schemas of Delta tables into an ODCS
  contract, or bring one up to date. They read the Delta logs and no rows.
- `load_contract()` and `Contract` read a contract, add keys and relationships, and save it.
  The rest of the file stays as it was, comments included.
- Package structure and the `dazsqlcheck --version` command.
