# POC 3: attribute-based access control (ABAC) with governed tags

**Claim:** access is decided by tags and group membership, not by per-table or per-column rules. Tag a new column
`classification=PII` and it is masked for everyone except `Admin` and `Data_Compliance`, with no new policy.

## Design

| Need (brief 4G) | Implementation |
|---|---|
| Tag taxonomy | 4 governed tags: `classification`, `data_region`, `owner_team`, `data_sensitivity` (fixed values) |
| Column masking | 1 policy, `mask_pii`, on the catalog. The function takes any type: text becomes `***`, dates become NULL |
| Row filtering | `region_filter_<region>` on gold. Compares the user's row in `audit.user_region_mapping` with the table's `data_region` tag and the row's `sales_region` |
| Structural rule | 3 layers, see below |
| Exemptions | `Admin` and `Data_Compliance` see everything. The pipeline owner is exempt, or a refresh would save masked data permanently |

All rules live in `config/governance.yml`. Job `mm_governance_<env>` applies them, logs to `audit.audit_logs` and can be rerun safely.

## Structural rule: what is and is not enforced
We found no native Unity Catalog setting that rejects `CREATE TABLE` because tags are missing, so the rule has 3 layers:
1. **CI:** a test fails the pull request if a gold table in `pipelines/gold.py` has no `owner_team` and `data_sensitivity`.
2. **Creation:** `gold_table()` in the pipeline and `create_gold_table()` in notebooks raise an error before the table exists.
3. **Unity Catalog:** a table created around those two with plain SQL returns 0 rows to everyone except `Admin` and the
   pipeline owner, until it is tagged (policy `block_untagged_gold`).

## Decisions and assumptions
- All 24 stores are in North America, so every table is tagged `data_region=NA` and managers are separated by
  `sales_region` inside it. EU and APAC policies already exist for future tables.
- `sales_region` was added to the fact tables, so the filter reads one column and needs no join.
- Managers have no access to `agg_product_performance`, because it holds company-wide totals.
- Customers are not filtered by region (no sales region belongs to a customer). Their PII is masked.
- In dev the exempt pipeline owner is a person. In prod it is the CI service principal.

## Evidence (add screenshots)
1. Governed Tags page with the 4 tags and their values
2. `mm_governance_dev` run: verify table all PASS, and the policy list
3. `sql/tests/abac_validation.sql` as analyst1, compliance1, rm_central and rm_mexico (cells 1 to 4)
4. Analyst refused on `silver.customers` (cell 6)
5. Structural rule: the FAILED row in `audit_logs`, then 0 rows for the analyst, then 3 rows after tagging
6. Lineage graph of `gold.fact_sales`
7. Key Vault scope list and a redacted secret
