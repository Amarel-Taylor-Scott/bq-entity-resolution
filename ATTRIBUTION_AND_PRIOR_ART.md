# Attribution and Prior Art

`bq-entity-resolution` is an MIT-licensed Python package maintained by Taylor Scott Amarel (`@Amarel-Taylor-Scott`).

## Foundational Methods and Ecosystem Prior Art

- **Fellegi, I. P. and Sunter, A. B. (1969)**: *"A Theory for Record Linkage"* (JASA) and Expectation-Maximization parameter estimation (Winkler, 1988) underpinning the probabilistic matching tiers.
- **Comparison Ecosystem**: Benchmarked conceptually in the README against established open-source record-linkage tools including `Splink` (MoJ Analytical Services), `dedupe`, and `recordlinkage`, differing by compiling all execution into zero-movement BigQuery SQL.
- **Core Runtime Dependencies**: Built on Pydantic v2 for configuration validation, `sqlglot` for SQL expression handling, Google Cloud BigQuery, and optional DuckDB / BigQuery Emulator backends for credential-free local verification.

## Ecosystem Links

- Local Multi-Silo Org Brain generator (`v0.8.0`): [org-brain-generator](https://github.com/Amarel-Taylor-Scott/org-brain-generator)
- Free Teleion Labs Multi-Silo Org Brain and 0-100 Org Grader: [teleionlabs.com](https://teleionlabs.com/) | [app.teleionlabs.com/grader](https://app.teleionlabs.com/grader)

## License

MIT License. See [LICENSE](LICENSE).
