# Promotion from dev to prod

```mermaid
flowchart LR
  B["feature branch"] -->|"pull request<br/>CI and a review"| M["main"]
  M -->|"release + tests"| D["ops-dev"]
  D -->|"release + tests"| T["ops-test"]
  T -->|"approval, then<br/>release + tests"| P["ops-prod"]
```

`.github/workflows/promote.yml` runs this after every merge. Each stage must pass its tests before the next one starts, and prod receives what was tested, not what is in dev by then.

The repository variable `FABRIC_DEPLOY_MODE` selects how:

| Value | Each stage runs | Needs |
|---|---|---|
| `release` (default) | `opsdeploy release --stage <stage>`, then `opsdeploy check --stage <stage>`: the tested commit, published with `fabric-cicd` | Values per stage in `deploy/parameter.yml` |
| `pipeline` | The steps in the table below, with Fabric's Git integration and deployment pipeline | A SHA-1 repository and rules in the portal |

**This repository is SHA-256, so only `release` works here.** The rest of this page describes `pipeline` unless it says otherwise.

| Step | Command | Fails when |
|---|---|---|
| Update dev | `opsdeploy sync --commit <sha>` | Someone has uncommitted changes in `ops-dev`, or Git has moved on |
| Deploy | `opsdeploy promote --to test` | The deployment, a data test or a model test fails |
| Approve | Required reviewer on the GitHub environment `prod` | Nobody approves |
| Deploy | `opsdeploy promote --to prod` | As above |

A deployment copies definitions, not data. That is why `promote` runs `nb_silver` and `nb_gold` in the target: they change the tables. `sync` and `promote` also activate the stage's value set on `vl_ops` (`VariableLibrary`) before running checks.

## Git hash format constraint (SHA-1 vs SHA-256)

**Microsoft Fabric Git Integration officially supports only SHA-1 repositories.** If your GitHub repository uses SHA-256 object format (`git rev-parse --show-object-format` prints `sha256`), connecting `ops-dev` and running `opsdeploy sync` will fail.

Choose one option before connecting Fabric:

| Option | Trade-off |
|---|---|
| **A. Use a SHA-1 repository (recommended for Git Integration)** | Unblocks `ops-dev` Git sync, `opsdeploy sync`, and deployment pipelines as documented. Cheapest while commit history is small. |
| **B. Keep SHA-256 and use `opsdeploy release --stage <dev\|test\|prod>`** | Uses `fabric-cicd` over local checkout files and Fabric REST API, bypassing Fabric Git Integration. Gives commit-SHA traceability in prod; loses portal Git sync/visual diff in `ops-dev`. |

## Variable Library (`vl_ops`) and rules per stage

[`fabric/vl_ops.VariableLibrary/`](../fabric/vl_ops.VariableLibrary) stores reviewed, non-secret per-stage configuration (`dev`, `test`, `prod` value sets). **Active value set selection is workspace state, not Git state**, so `opsdeploy sync`/`promote` (and `fabric-cicd`) explicitly call `PATCH workspaces/{id}/VariableLibraries/{id}` with `{"properties": {"activeValueSetName": "<stage>"}}`.

> **Platform constraint:** Semantic Models (including **Direct Lake**) cannot natively bind to Variable Libraries at runtime. Only Notebooks, Data Pipelines, Dataflow Gen2, Copy Jobs, and UDFs consume them natively. `sm_operations` therefore still needs deployment rules (pipeline mode) or `deploy/parameter.yml` (`fabric-cicd` mode).

The API cannot create deployment rules. Create them once in the portal, after the first deployment, in `test` and in `prod`. You must own the item.

| Item | Rule | Value |
|---|---|---|
| `sm_operations` | Parameter `WorkspaceId` | Id of this stage's workspace |
| `sm_operations` | Parameter `LakehouseId` | Id of this stage's `lh_core` |
| `sm_operations` | Parameter `EventhouseUri` | Query URI of this stage's `eh_ops` |
| `nb_silver`, `nb_gold`, `nb_checks`, `nb_model_checks` | Default lakehouse | This stage's `lh_core` |

**The model rules matter most.** A Direct Lake model is not rebound automatically: without them the report in prod reads dev's lakehouse and looks fine. Rules work from the next deployment on, so deploy a second time after creating them. They disappear when a workspace is unassigned from its stage.

The Eventstream, the dashboard, the Activator and the OneLake shortcut refer to the Eventhouse by logical id. Check these four links after the first deployment to each stage. All stages read the same landing container, so the ADLS shortcuts need no rule.

## Setting up GitHub

1. Create **separate** app registrations (or distinct environment-scoped credentials) so `dev` cannot administer `prod`:
   - `dev` environment app: federated credential for `environment:dev`, Admin on `ops-dev` only.
   - `test` environment app: federated credential for `environment:test`, Admin on `ops-test` and `ops-pipeline` (plus Member/Viewer on `ops-dev` as required to deploy `dev -> test`).
   - `prod` environment app: federated credential for `environment:prod`, Admin on `ops-prod` and `ops-pipeline` (plus access to deploy `test -> prod`).
   *(A single app registration with Admin on all three workspaces bypasses the `prod` required-reviewer gate if `dev` is compromised.)*
2. In the Fabric admin portal, allow service principals to use Fabric APIs.
3. Give the `dev` app Git access: GitHub needs a **configured connection**, set once with the *Update My Git Credentials* API.
4. Set environment variables `AZURE_CLIENT_ID` and `AZURE_TENANT_ID` per GitHub environment (`dev`, `test`, `prod`), and repository variable `FABRIC_ENABLED=true`. For the spike test, also set `EVENTSTREAM_BOOTSTRAP` and `EVENTSTREAM_TOPIC` in the environment `dev`.
5. Add a required reviewer to the environment `prod`, and protect `main`.

A deployment or Git update by a service principal works only if **every** item in it supports service principals. If one does not, run the same `opsdeploy` command yourself after `az login`.

## Who may do what

| Role | dev | test | prod |
|---|---|---|---|
| Developers | Contributor | Viewer | Viewer |
| Release owner | Admin | Admin | Admin |
| Business users | none | Viewer | Viewer, through the app |

## fabric-cicd

`opsdeploy release --stage <dev|test|prod>` publishes a checkout straight to a workspace with [`fabric-cicd`](https://microsoft.github.io/fabric-cicd/) and [`deploy/parameter.yml`](../deploy/parameter.yml). On a fresh workspace where `eh_ops` does not yet exist, `opsdeploy release` automatically runs a two-pass bootstrap (items first without shortcuts, then shortcuts) to avoid `fabric-cicd` 1.6.0 publishing Lakehouse shortcuts before `KQLDatabase` exists.

| | Deployment pipeline | fabric-cicd (default here) |
|---|---|---|
| Source of truth for prod | The test workspace | A Git commit |
| What reaches prod | What test contains, including a manual edit made there | What the commit contains |
| SHA-256 GitHub repos | Blocked by Fabric Git Integration | Supported (deploys from checkout) |
| Values per stage | `vl_ops` + rules in the portal | `vl_ops` + `deploy/parameter.yml` in Git |
| Rollback | Deploy an older state forward again | Check out the previous commit and run `opsdeploy release`; the workflow accepts only the newest commit of `main` |
| Items deleted in Git | Stay in the next stage | Stay; `release` lists them |
| Comparing stages | Built in, visual | `git diff` between commits |
| Skills | Portal | Python, CI |
| Approval | GitHub environment, or whoever may deploy | GitHub environment |

**Choose the pipeline** when the team works mostly in the portal and wants to see differences before deploying. **Choose fabric-cicd** when using a SHA-256 repository or when an auditor asks "which commit is in prod?", because only then does Git answer it.

Use one per workspace. If both deploy to `ops-prod`, neither can say what is there.
