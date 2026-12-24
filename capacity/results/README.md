`opscap experiment` writes one JSON file per run here. Two values have no API, so type them into `manual`:

- `capacity_unit_seconds`: Capacity Metrics app, the sum for the workspace during the run.
- `billed_after_pause`: Cost Management, the capacity's cost on that day. It appears after some hours.

Then run `opscap report`.
