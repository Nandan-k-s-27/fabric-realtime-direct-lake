# Promotion from dev to prod

```mermaid
flowchart LR
  B["feature branch"] -->|"pull request<br/>CI and a review"| M["main"]
  M -->|"Git update"| D["ops-dev"]
  D -->|"deployment pipeline"| T["ops-test"]
  T -->|"approval, then<br/>deployment pipeline"| P["ops-prod"]
```

`.github/workflows/promote.yml` runs this after every merge. Each stage must pass its tests before the next one starts, and prod receives what was tested, not what is in dev by then.

| Step | Command | Fails when |
|---|---|---|
| Update dev | `opsdeploy sync --commit <sha>` | Someone has uncommitted changes in `ops-dev`, or Git has moved on |
| Deploy | `opsdeploy promote --to test` | The deployment, a data test or a model test fails |
| Approve | Required reviewer on the GitHub environment `prod` | Nobody approves |
| Deploy | `opsdeploy promote --to prod` | As above |

A deployment copies definitions, not data. That is why `promote` runs `nb_silver` and `nb_gold` in the target: they change the tables.

## Rules per stage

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

1. Create an app registration with a federated credential for each GitHub environment: `dev`, `test`, `prod`.
2. In the Fabric admin portal, allow service principals to use Fabric APIs. Make the app Admin of the three workspaces and of the pipeline.
3. Give it Git access: GitHub needs a **configured connection**, set once with the *Update My Git Credentials* API.
4. Repository variables: `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `FABRIC_ENABLED=true`. For the spike test, also set `EVENTSTREAM_BOOTSTRAP` and `EVENTSTREAM_TOPIC` in the environment `dev`.
5. Add a required reviewer to the environment `prod`, and protect `main`.

A deployment or Git update by a service principal works only if **every** item in it supports service principals. If one does not, run the same `opsdeploy` command yourself after `az login`.

## Who may do what

| Role | dev | test | prod |
|---|---|---|---|
| Developers | Contributor | Viewer | Viewer |
| Release owner | Admin | Admin | Admin |
| Business users | none | Viewer | Viewer, through the app |

## The alternative: fabric-cicd

`opsdeploy release --stage test` publishes a checkout straight to a workspace with [`fabric-cicd`](https://microsoft.github.io/fabric-cicd/) and [`deploy/parameter.yml`](../deploy/parameter.yml).

| | Deployment pipeline (used here) | fabric-cicd |
|---|---|---|
| Source of truth for prod | The test workspace | A Git tag |
| What reaches prod | What test contains, including a manual edit made there | What the tag contains |
| Values per stage | Rules in the portal, outside Git | A file in Git, reviewed like code |
| Rollback | Deploy an older state forward again | Publish the previous tag |
| Comparing stages | Built in, visual | `git diff` between tags |
| Skills | Portal | Python, CI |
| Approval | GitHub environment, or whoever may deploy | GitHub environment |

**Choose the pipeline** when the team works mostly in the portal and wants to see differences before deploying. **Choose fabric-cicd** when an auditor asks "which commit is in prod?", because only then does Git answer it.

Use one per workspace. If both deploy to `ops-prod`, neither can say what is there.
