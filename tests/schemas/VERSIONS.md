# Vendored PBIP & PBIR JSON Schemas

All schemas in this directory are downloaded directly from the official
[microsoft/json-schemas](https://github.com/microsoft/json-schemas) repository
and pinned to exact versions for deterministic offline validation.

| File | Schema `$id` | Version | Retrieved |
| --- | --- | --- | --- |
| `pbip/pbipProperties/1.0.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/pbip/pbipProperties/1.0.0/schema.json` | `1.0.0` | 2026-12-04 |
| `semanticModel/definitionProperties/1.0.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/semanticModel/definitionProperties/1.0.0/schema.json` | `1.0.0` | 2026-12-04 |
| `report/definitionProperties/2.0.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/2.0.0/schema.json` | `2.0.0` | 2026-12-04 |
| `report/definition/report/3.3.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/report/3.3.0/schema.json` | `3.3.0` | 2026-12-04 |
| `report/definition/versionMetadata/1.0.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/versionMetadata/1.0.0/schema.json` | `1.0.0` | 2026-12-04 |
| `report/definition/pagesMetadata/1.1.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/pagesMetadata/1.1.0/schema.json` | `1.1.0` | 2026-12-04 |
| `report/definition/page/2.1.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/page/2.1.0/schema.json` | `2.1.0` | 2026-12-04 |
| `report/definition/visualContainer/2.13.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualContainer/2.13.0/schema.json` | `2.13.0` | 2026-12-04 |
| `report/definition/visualConfiguration/2.8.0/schema-embedded.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/visualConfiguration/2.8.0/schema-embedded.json` | `2.8.0` | 2026-12-04 |
| `report/definition/filterConfiguration/1.3.0/schema-embedded.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/filterConfiguration/1.3.0/schema-embedded.json` | `1.3.0` | 2026-12-04 |
| `report/definition/formattingObjectDefinitions/1.5.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/formattingObjectDefinitions/1.5.0/schema.json` | `1.5.0` | 2026-12-04 |
| `report/definition/semanticQuery/1.4.0/schema.json` | `https://developer.microsoft.com/json-schemas/fabric/item/report/definition/semanticQuery/1.4.0/schema.json` | `1.4.0` | 2026-12-04 |

## Not yet vendored

The following official schemas are referenced by Fabric Variable Library items but are not vendored in this offline environment, so `fabric/vl_ops.VariableLibrary/{settings,variables}.json` and `valueSets/*.json` intentionally omit `$schema` until they are downloaded directly from `microsoft/json-schemas` (`.platform` continues to validate against the vendored `gitIntegration/platformProperties/2.0.0/schema.json`):

- `https://developer.microsoft.com/json-schemas/fabric/item/variableLibrary/definition/settings/1.0.0/schema.json`
- `https://developer.microsoft.com/json-schemas/fabric/item/variableLibrary/definition/variables/1.0.0/schema.json`
- `https://developer.microsoft.com/json-schemas/fabric/item/variableLibrary/definition/valueSet/1.0.0/schema.json`
