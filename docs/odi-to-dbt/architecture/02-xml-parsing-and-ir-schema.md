# 02 - ODI 12c XML Parsing, Canonical IR, and Complexity Scoring

This document defines encoding-safe ingestion of ODI 12c `<SunopsisExport>` XML files, relational flat-graph reconstruction, the package guard, Step 0 dead-code pruning via `SNP_SESSION` logs, the canonical IR schema, `SnpMapExprRef` lineage, and the complexity scoring rubric.

## ODI 12c `<SunopsisExport>` XML Anatomy

Unlike Informatica PowerCenter's deeply nested `<POWERMART>` hierarchy, ODI 12c SmartExport XML serializes repository tables as **flat `<Object class="com.sunopsis.dwg.dbobj.*">` siblings** directly under `<SunopsisExport>`, wired together by surrogate numeric primary/foreign keys and `GlobalId` UUIDs:

```text
SunopsisExport
 ├── Admin (RepositoryVersion="05.02.02.07", IsLegacyIdCompatible)
 ├── Encryption (containsCipherText)
 ├── Object[SnpProject] (IProject, ProjectCode, ProjectName)
 ├── Object[SnpFolder] (IFolder, IProject, FolderName)
 ├── Object[SnpModel / SnpSubModel / SnpTable / SnpCol / SnpKey / SnpKeyCol / SnpJoin / SnpJoinCol]
 ├── Object[SnpVar] (IVar, VarName, VarDatatype, VarType, DefV / Refresh SQL)
 ├── Object[SnpTrt / SnpLineTrt / SnpTxtHeader] (Knowledge Modules: KI=IKM, KL=LKM, KC=CKM, KJ=JKM, U=Procedure)
 ├── Object[SnpPackage] (IPackage, PackName, IFolder, GlobalId)
 │    └── linked via IPackage -> Object[SnpStep] (IStep, StepName, StepType: M|V|T|O|F, IMapping, IDeploySpec, OkNextStep, KoNextStep)
 ├── Object[SnpMapping] (IMapping, Name, IsReusable: N|Y, IFolder, GlobalId)
 │    ├── linked via IOwnerMapping -> Object[SnpMapComp] (IMapComp, TypeName, Name, IMapRef)
 │    │    └── linked via IOwnerMapComp -> Object[SnpMapCp] (IMapCp, Direction: I|O, Name, CpOrder)
 │    │         └── linked via IOwnerMapCp -> Object[SnpMapAttr] (IMapAttr, Name, AttrType, Length, Scale, GrpFunc, IMapRef)
 │    │              └── linked via IOwnerMapAttr -> Object[SnpMapExpr] (IMapExpr, Txt, ParsedTxt, ExecOnHint)
 │    │                   └── linked via IOwnerMapExpr -> Object[SnpMapExprRef] (RefKey, IRefMapAttr, RefText)
 │    ├── linked via IOwnerMapping -> Object[SnpMapConn] (IStartMapCp, IEndMapCp, Name)
 │    ├── linked via IOwnerMapping -> Object[SnpMapProp] (IMapComp/IMapping, Name, PropType, Value)
 │    ├── linked via IOwnerMapping -> Object[SnpMapRef] (IMapRef, AdapterIntfType, QualifiedName, IRefId, RefGuid)
 │    └── linked via IOwnerMapping -> Object[SnpDeploymentSpec] -> Object[SnpPhyNode] -> Object[SnpPhyExpr]
 └── Object[SnpFKXRef] (RefKey, RefObjGlobalId, RefObjFQName, RefObjFQType)
```

### Real-World ODI 12c XML Quirks Handled at Ingest

1. **Non-IANA Java Charset Prolog (`encoding="ISO8859_1"`):**
   ODI 12c exports frequently emit `<?xml version="1.0" encoding="ISO8859_1"?>` (Java charset identifier rather than IANA `ISO-8859-1`), which causes strict `lxml` parsers to raise `XMLSyntaxError`.
   The loader must inspect raw header bytes, normalize `ISO8859_1` (and similar Java aliases such as `UTF8`, `Cp1252`, `MS1252`) to canonical IANA names before XML parsing, and log `ODI-ING-001` (`INFO`).
2. **Hardened XML Parsing (Zero XXE / Network Access):**
   Always parse with `lxml.etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=True)` so malicious or external DTD declarations can never trigger network egress or local file reads.
3. **Plain Export vs SmartExport Detection (`ODI-ING-006`):**
   An ODI Plain Export (such as `odi_plain_export_mapping.xml`, containing `<Object class="com.sunopsis.dwg.dbobj.SnpMapping">` and `<DwgExportSummary>` with zero `SnpMapComp` records) omits the component, attribute, and datastore metadata needed to synthesize SQL.
   The ingestor must detect `SnpMapping` objects with `0` associated `SnpMapComp` rows and fail loud with `ODI-ING-006` (`ERROR`), instructing the user to re-export using ODI SmartExport.
4. **External Cross-Repository References (`SnpFKXRef`):**
   Built-in technologies (`SNP_TECHNO` -> `Oracle`, `File`, `Hive`), global KMs (`SNP_TRT`), and shared models may appear only in `SnpFKXRef` rows when not embedded in the export; the loader builds a `(RefObjFQType, RefKey)` lookup table so technology and KM names always resolve cleanly.

## Ingestion, Package Guard, and Step 0 Dead-Code Pruning

### Package Guard (`ODI-ING-005`, `ODI-ING-016`)

Every ingested XML file is evaluated against this contract before IR normalization:

| Export Shape Detected | `SnpPackage` Count | Mapping Steps (`StepType='M'`) | Non-Reusable `SnpMapping` Count | Ingestion Outcome |
| :--- | :--- | :--- | :--- | :--- |
| Standalone Mapping (`odi_single_mapping_join.xml`) | `0` | `0` | `1` | **ACCEPT** -> `MappingIR` |
| Standalone Reusable Mapping (`odi_reusable_mapping.xml`) | `0` | `0` | `0` (`1` reusable `IsReusable='Y'`) | **ACCEPT (Library)** -> `ReusableMappingIR` |
| Single-Mapping Package (`odi_pkg_single_mapping.xml`) | `1` | `1` | `1` (+ any referenced reusable mappings) | **ACCEPT** -> `PackageIR` + `MappingIR` |
| Package Export with Extra Mappings (`odi_pkg_multi_mapping.xml`) | `1` | `1` | `>= 2` | **ACCEPT** -> `PackageIR` + `MappingIR`; a mapping that no package runs is standalone (`ODI-ASM-011`). |
| Multi-Mapping Package (`odi_adwc_sample.xml`) | `1` | `>= 2` | `>= 2` | **ACCEPT, SPLIT (`ODI-ING-020`)** -> one `PackageIR` with `multi_mapping: true` + one `MappingIR` per mapping. |
| Multi-Package Export (`odi_etl_offload_bdc.xml`) | `>= 2` | any | any | Each package is checked on its own; a rejected package leaves out the mappings it runs. |
| Zero-Mapping Package (only variables/procedures) | `1` | `0` | `0` | **REJECT (`ODI-ING-005`)** |

A package is rejected when its content or its order is not certain:

- `ODI-ING-005`: it has no mapping step, a step names a mapping that is not in the export, a mapping is run by several packages, or a mapping runs in several steps with different deployment specs.
- `ODI-ING-016`: it has a step that is not a mapping or a variable step (procedure, ODI tool, scenario), its flow has a loop or points to an unknown step, or it has several mapping steps and not exactly one entry step.

The mappings of a rejected package are not converted on their own, because their order would be lost; the diagnostic names them.
When every package of a file is rejected, the file is rejected.
`ingest` exits 2 in both cases.

Exports may overlap: identical copies of a mapping or package are kept once, and copies that differ stop `ingest` with `ODI-ING-015`.

### Step 0 Dead-Code Pruning (`SNP_SESSION` / `SNP_SESS_STEP` Logs)

Before scoring or converting, `odi2dbt ingest --exec-logs` accepts CSV, TSV, or Parquet exports of ODI work-repository execution tables (`SNP_SESSION` / `SNP_SESS_STEP` / `SNP_SCEN_REPORT`):

- Recognized columns (case-insensitive): `sess_name` / `scen_name` / `mapping_name` / `step_name`, `sess_beg` / `start_time` / `step_beg`, `sess_status` / `status` (where `'D'` = Done, `'W'` = Warning, `'1'`/`'SUCCEEDED'` count as successful; `'E'` = Error, `'M'` = Warning-error, `'R'`/`'Q'` are non-success).
- Mappings with `>= 1` successful execution in the last `lookback_days` (default `365`) are tagged `activity_status = "ACTIVE"`.
- Mappings with `0` successful executions in the lookback window are tagged `activity_status = "DORMANT"`, emit `ODI-ING-004` (`INFO`), and route to `SKIP_DORMANT`.
- When no execution log is supplied, mappings default to `activity_status = "UNKNOWN"` and remain eligible for conversion.

## Pre-Conversion Graph Normalization

After flat-table indexing and package validation, the normalizer resolves ODI-specific indirection into a self-contained graph:

1. **Datastore & Column Binding:** Resolve every `SnpMapComp` (`DATASTORE`, `FILE`) and `SnpMapAttr` via `IMapRef` -> `SnpMapRef` -> `SnpTable` / `SnpCol` / `SnpKey` / `SnpKeyCol`, attaching physical schema/model, technology (`Oracle`, `File`, `Hive`, `Teradata`, `PostgreSQL`), datatypes, primary/unique/foreign keys, and mandatory (`NOT NULL`) flags.
2. **Dataset Unfolding (`DATASET` components):** ODI 12c upgrades of ODI 11g interfaces wrap multiple source datastores, joins, and filters inside a `DATASET` component; the normalizer extracts internal `SnpJoin` / `SnpMapProp` (`JOIN_CONDITION`, `FILTER_CONDITION`) edges into explicit relational nodes.
3. **Reusable Mapping Resolution (`REUSABLEMAPPING`):** Bind `INPUTSIGNATURE` / `OUTPUTSIGNATURE` ports of referenced `IsReusable='Y'` mappings into either inlined CTE subgraphs or dedicated ephemeral intermediate models (`int_<mapping>__<reusable>`).
4. **Physical Deployment Spec & KM Attachment:** Resolve the default `SnpDeploymentSpec` (or the `IDeploySpec` specified on the package's `SnpStep`), attach `LKM`, `IKM`, `CKM`, and `JKM` names, `IntgType` (e.g., `SLOWLY_CHANGING_DIMENSION`), and non-default KM options (`TRUNCATE`, `FLOW_CONTROL`, `STATIC_CONTROL`, `JOURNALIZED_DATA_ONLY`, `UPDATE_KEY`) onto the target/source nodes.
5. **Variable Binding (`#PROJECT.VAR` / `#GLOBAL.VAR`):** Load optional `--vars` (`.yml`/`.properties`/`.par`) bindings and `SnpVar` defaults; emit `ODI-ING-002` (`WARNING`) for any unbound ODI variable referenced in expressions or filters.
6. **Non-Mapping Package Steps:** Capture variable steps in `PackageIR.aux_steps`; they become Airflow tasks that fail until a person implements them (`ODI-ANA-004`).

## Canonical Intermediate Representation (IR) Schema

Every ingested mapping and package is serialized to `.odi2dbt/ir/` as deterministic Pydantic v2 JSON:

```python
class AttributeIR(BaseModel):
    attr_id: str
    name: str
    datatype: str
    length: int | None = None
    scale: int | None = None
    direction: Literal["INPUT", "OUTPUT", "EXPRESSION", "TARGET"]
    nullable: bool = True
    is_pk: bool = False
    is_uk: bool = False
    scd_behavior: str | None = None  # ScdColType as exported: SK | NK | IR | CR | ST | ET (see analyze/scd2.py)
    expression: str | None = None
    parsed_expression: str | None = None
    expr_refs: dict[str, str] = Field(default_factory=dict)  # RefKey ("R0") -> upstream "comp.attr"
    exec_location: Literal["SOURCE", "STAGING", "TARGET", "AUTO"] = "AUTO"


class KnowledgeModuleIR(BaseModel):
    km_type: Literal["LKM", "IKM", "CKM", "JKM", "PROCEDURE"]
    name: str
    technology: str | None = None
    integration_type: str | None = None  # e.g. "SLOWLY_CHANGING_DIMENSION"
    options: dict[str, str] = Field(default_factory=dict)
    has_non_sql_steps: bool = False  # True if SnpLineTrt uses Jython/Groovy/OS/BeanShell


class ComponentIR(BaseModel):
    comp_id: str
    name: str
    comp_type: str  # DATASTORE | FILE | DATASET | EXPRESSION | FILTER | JOIN | AGGREGATE | LOOKUP | SORT | DISTINCT | SET | SPLIT | PIVOT | UNPIVOT | SUBQUERY_FILTER | TABLE_FUNCTION | DIMENSION | CUBE | REUSABLEMAPPING
    role: Literal["SOURCE", "TRANSFORM", "TARGET", "SIGNATURE"]
    model_name: str | None = None
    table_name: str | None = None
    technology: str | None = None
    attributes: list[AttributeIR] = Field(default_factory=list)
    properties: dict[str, str] = Field(default_factory=dict)  # JOIN_CONDITION, JOIN_TYPE, FILTER_CONDITION, SET_OPERATION_TYPE, etc.
    knowledge_modules: list[KnowledgeModuleIR] = Field(default_factory=list)
    constraints: list[dict[str, Any]] = Field(default_factory=list)  # PK/UK/FK/Check from SnpKey & SnpCond


class ConnectionIR(BaseModel):
    from_comp: str
    from_cp: str
    to_comp: str
    to_cp: str


class MappingIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    source_sha256: str
    project_name: str | None = None
    folder_name: str | None = None
    mapping_name: str
    global_id: str | None = None
    is_reusable: bool = False
    deployment_spec: str | None = None
    source_technologies: list[str] = Field(default_factory=list)
    target_technologies: list[str] = Field(default_factory=list)
    components: list[ComponentIR] = Field(default_factory=list)
    connections: list[ConnectionIR] = Field(default_factory=list)
    variables: list[dict[str, str]] = Field(default_factory=list)
    resolved_vars: dict[str, str] = Field(default_factory=dict)
    target_load_order: list[str] = Field(default_factory=list)
    activity_status: Literal["ACTIVE", "DORMANT", "UNKNOWN"] = "UNKNOWN"
    last_executed_at: str | None = None
    execution_count_12m: int | None = None


class PackageStepIR(BaseModel):
    step_id: str
    name: str
    step_type: Literal["MAPPING", "VARIABLE", "PROCEDURE", "ODI_TOOL", "MODEL_CHECK", "OTHER"]
    mapping_name: str | None = None
    mapping_folder_name: str | None = None
    deployment_spec: str | None = None
    ok_next_step: str | None = None
    ko_next_step: str | None = None
    properties: dict[str, str] = Field(default_factory=dict)


class PackageIR(BaseModel):
    ir_version: str = "1.0"
    source_file: str
    source_sha256: str
    folder_name: str | None = None
    package_name: str
    global_id: str | None = None
    mapping_name: str  # "" when multi_mapping is true
    mapping_folder_name: str | None = None
    multi_mapping: bool = False  # several mapping steps; each step names its mapping
    steps: list[PackageStepIR] = Field(default_factory=list)
    aux_steps: list[PackageStepIR] = Field(default_factory=list)
```

## Column-Level Lineage and Topological Ordering

ODI 12c provides **first-class expression reference metadata** via `SnpMapExpr.ParsedTxt` (e.g., `NVL(@{R0}, @{R1})`) paired with `SnpMapExprRef` (`RefKey='R0'` -> `IRefMapAttr`), giving exact column-to-column lineage without fragile regex guessing:

1. Construct the component DAG from `SnpMapConn` (`IStartMapCp` -> `IEndMapCp`) and compute topological layers via Kahn's algorithm.
2. Within each component, resolve `SnpMapExprRef` bindings (`IRefMapAttr` -> upstream `ComponentIR.name + "." + AttributeIR.name`), falling back to `sqlglot` identifier resolution when `IsParsed='0'`.
3. Detect shared fan-out points (`SPLIT` or a component feeding `>= 2` downstream targets) so Stage 2 proposes an ephemeral `intermediate` model instead of duplicating upstream SQL.

## Complexity Scoring Rubric and Routing Matrix

Every active `MappingIR` starts at `LOW` and escalates strictly according to structural triggers:

### Escalate to `MEDIUM` if any condition holds
- `5` to `12` components, OR `2` to `4` source datastores, OR `1` to `3` `LOOKUP` components.
- Contains `SPLIT` (multi-target fan-out), `AGGREGATE`, `SET` (`UNION`/`MINUS`/`INTERSECT`), `SUBQUERY_FILTER`, or `DATASET` unfolding.
- Uses `IKM` incremental merge/update (`UPDATE_KEY` / `SnpKey`) or `CKM` flow/static control tests.
- Contains `1` to `2` `REUSABLEMAPPING` references or non-default `#VAR` bindings.

### Escalate to `HIGH` if any condition holds
- `13` to `25` components, OR `>= 4` `LOOKUP` components, OR nested `>= 3` `REUSABLEMAPPING` levels.
- Uses `IKM` Slowly Changing Dimension (`SLOWLY_CHANGING_DIMENSION` -> `dbt snapshot`), `PIVOT` / `UNPIVOT`, `TABLE_FUNCTION`, or OLAP `DIMENSION` / `CUBE` components.
- Contains ODI Substitution API calls (`<%=odiRef.get...()%>`), Oracle proprietary `CONNECT BY` / `MODEL` / `KEEP (DENSE_RANK ...)` expressions, or non-trivial custom SQL `SnpTrt` procedures in a package.
- Contains `LOOKUP` with non-deterministic multi-match settings (`ODI-GEN-004`).

### Escalate to `VERY HIGH` (or `OFFLOAD_ETL`) if any condition holds
- `> 25` components OR `>= 3` distinct `HIGH` triggers.
- **Immediate `OFFLOAD_ETL` triggers:**
  - `FILE` datastore source/target (flat-file ingestion/export) without an existing warehouse landing table -> decouple file load via `dlt` / `Apache Hop` / Spark (`ODI-ANA-003`), while still converting downstream SQL transforms if present.
  - Cross-platform transport `LKM` (`SQOOP`, `Hive-HBase-File`, Spark offload, heterogeneous DB link transport) -> decouple extraction ("E") from transformation ("T").
  - `JKM` journalizing (`JOURNALIZED_DATA_ONLY=true`) without an existing CDC staging table -> decouple CDC capture.
  - Custom KM or package procedure containing Jython, Groovy, Java BeanShell, or OS shell commands (`has_non_sql_steps=True`, `ODI-GEN-001`).

### Routing Decision Matrix

| Activity Status | Complexity / Trigger | Route | Downstream Action |
| :--- | :--- | :--- | :--- |
| `DORMANT` | `0` successful `SNP_SESSION` runs in 12 months | `SKIP_DORMANT` | Archive and skip; emit `ODI-ING-004`. |
| `ACTIVE` / `UNKNOWN` | `LOW` or `MEDIUM` (pure SQL / standard `IKM`/`CKM`) | `DETERMINISTIC` | Lower directly via `sqlglot` + Jinja2 templates (`dbt-core v1` + Cosmos DAG). |
| `ACTIVE` / `UNKNOWN` | `HIGH` or `VERY HIGH` (SQL-expressible) | `HYBRID_LLM` | Deterministic scaffold + hybrid LLM refinement and bounded auto-fix. |
| `ACTIVE` / `UNKNOWN` | `FILE` / `LKM` Sqoop / `JKM` CDC / Jython-Groovy | `OFFLOAD_ETL` | Emit `dlt` / `Apache Hop` / Spark offload manifest (`ODI-ANA-003`) + optional downstream dbt model for SQL steps. |
| `ACTIVE` / `UNKNOWN` | Package that the guard rejects / Plain Export | `REJECTED` | Fail loud at Stage 1 (`ODI-ING-005` / `ODI-ING-006`). |
