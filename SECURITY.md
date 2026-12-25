# Security

Report a vulnerability through **Security > Report a vulnerability** on GitHub. If that button is missing, open an issue
that asks for a private contact, without any details of the problem.

All data in this repository is generated. Names and addresses such as `customer1@example.com` are not real.

- No secret belongs in Git. CI scans the whole history with gitleaks.
- GitHub reaches Azure through a federated login, so it stores no client secret.
- Actions are pinned to a commit and the Kusto image to a digest. Dependabot proposes the updates.
- Who can see which data: [docs/architecture.md](docs/architecture.md#security).
