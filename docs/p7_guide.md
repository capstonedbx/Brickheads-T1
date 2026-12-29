# P7: Lakeflow Designer flow and 4 dashboards

**Status:** the dashboard queries were tested on a local copy of the source data (the Kafka, audit and event-log data was made up). Nothing here has run on Databricks yet.

**Login:** `abhisheksingh@...` for every step, unless a step names another login.
**No deploy is needed.** You import and click in the browser, so you don't need Sneha's laptop, and P7 doesn't have to wait for the P6 merge.

Files used (all inside `p7-dashboards.zip`):

| Folder | What it is |
|---|---|
| `IMPORT_THESE/` | The 4 dashboards, ready to import into dev |
| `Brickheads-T1/designer/` | Targets CSV, Genie Code prompt, reference SQL |
| `Brickheads-T1/sql/` | Access check and tagging SQL |
| the rest of `Brickheads-T1/` | Files to commit in part F |

---

## Part A. Warehouse and access check (10 minutes)

*Why: dashboards need a SQL warehouse to run their queries. Your 4-core limit rules out a classic one, so use the serverless one.*

1. In Databricks, click **SQL Warehouses** in the left menu.
2. Find **Serverless Starter Warehouse**, click its three dots, then **Edit**.
3. Set **Cluster size** to **2X-Small**, **Auto stop** to **5 minutes**, and **Scaling** max to **1**. Click **Save**. This keeps the cost low.
4. Click **SQL Editor** in the left menu. At the top right, pick **Serverless Starter Warehouse**.
5. Paste everything from `sql/tests/p7_access_check.sql` and click **Run**. The warehouse starts by itself.
6. **You should see** 6 rows, all with a count above 0.

If the warehouse doesn't start, or a table gives a permission error, stop and send a screenshot.

**Screenshot:** `P7_01_warehouse_and_access.png`

## Part B. Import the 4 dashboards (15 minutes)

1. Click **Dashboards** in the left menu.
2. Click the small **down arrow** beside **Create dashboard**, then **Import dashboard from file**.
3. Click **Choose file**, open the `IMPORT_THESE` folder and pick `executive_overview.lvdash.json`. Click **Import dashboard**.
4. If it asks for a warehouse, pick **Serverless Starter Warehouse**. Wait for the charts to load.
5. Compare with this table, with no filter chosen (every filter on **All**):

| Executive Overview | Expected |
|---|---|
| Total Revenue | $1.76M |
| Profit Margin | 59.7% |
| YoY Growth | 112.2% |
| YoY Growth, Same Stores | 8.4% |

*What to say: "Revenue more than doubled, but mostly because the 11 Mexico and Canada stores have sales only in 1998. The 13 US stores with sales in both years grew 8.4%."*

6. Click **Dashboards** in the left menu again, and repeat steps 2 to 4 for `regional_sales`, then `realtime_ops`, then `platform_health`. Each file becomes its own dashboard. They are not linked to each other, but they read the same gold tables, so their totals match.
7. **Regional Sales** as you: 7 regions, 24 stores, 269,720 sales rows, revenue $1,764,546.44.
8. **Real-Time Ops** shows the last Kafka run, so it will not be "now" until part E.
9. **Platform Health** may show a grey **UNKNOWN** status. That is the known P5 logging bug, not a new problem. The FAILED step from your P6 untagged-table demo should appear in the errors list.

**Already imported an older copy?** Don't import it again, because that makes a second dashboard. Open the old one, click the **three dots** (top right) > **File actions** > **Replace**, choose the new file and click **Overwrite**.

### The filters

*Why: a global filter changes every page of one dashboard. A page filter changes only its own page. Neither one crosses into another dashboard.*

| Dashboard | Global filters | Page filters |
|---|---|---|
| Executive Overview | Country, Sales region | Year, Brand (Products page) |
| Regional Sales | Country, Sales region | Year, Store |
| Real-Time Ops | Country, Store | Alert type |
| Platform Health | Run date | Table, Job |

To try it on **Executive Overview**:

1. Click the **filter icon** near the top left. The global filter panel opens.
2. Set **Country** to **USA**. Revenue becomes **$1.18M**, and both growth tiles show **8.4%**, because all 13 US stores sold in both years.
3. Open the **Products** page. It is filtered to USA too, which shows that the filter is global.
4. Set **Year** to **1998** on the Products page. The Overview page does not change, which shows that this one is a page filter.
5. Set both filters back to **All** before the other screenshots.

With only Canada or Mexico chosen, both growth tiles are empty. That is correct: those stores have no 1997 sales to compare with. There is no Year filter on the Overview page, because growth needs both years.

On **Platform Health**, two tiles say *Not filtered*: they always show the latest run and the all-time total.

**Extra screenshot:** `P7_02b_executive_global_filter_usa.png`

**Screenshots:** `P7_02_executive.png`, `P7_03_regional_admin.png`, `P7_04_platform_health.png`

## Part C. Publish, and prove the row filter with 2 managers (15 minutes)

*Why: the publish option decides whose permissions the queries use. The default uses YOURS, so every manager would see all regions and the P6 row filter would seem broken.*

Do steps 1 to 3 for all 4 dashboards:

1. Open the dashboard and click **Publish** (top right).
2. Choose **Individual data permissions**. Do **not** leave it on *Share data permissions*.
3. Click **Publish**.

Then, for **Regional Sales** only:

4. In the **Sharing** window, add `rm_central@...` and `rm_mexico@...` with **Can View** or **Can Run**. Click **Add**, then **Copy link**.
5. Open a private browser window, go to the link and log in as `rm_central`.
6. Check it against the table with every filter on **All**, take a screenshot, close the private window, and repeat as `rm_mexico`.

| Login | Regions visible | Stores | Sales rows | Revenue | Profit |
|---|---|---|---|---|---|
| rm_central | Central West | 1 | 2,766 | $9,324.94 | $5,569.91 |
| rm_mexico | Mexico Central, Mexico South, Mexico West | 9 | 72,806 | $478,915.66 | $285,687.32 |

If a manager sees 24 stores, the dashboard was published with the wrong option. Publish again with step 2.

**Screenshots:** `P7_05_regional_rm_central.png`, `P7_06_regional_rm_mexico.png`

## Part D. Lakeflow Designer flow (45 minutes)

*Why: the brief wants an analyst to join gold data with an external CSV by drag and drop, with one step written by Genie Code. The targets are simulated, because the project has no external CSV. Say so if asked.*

```
fact_sales -> Filter -> Join (dim_store) -> Aggregate -> Join (targets CSV) -> Genie Code step -> Output
```

**D1. Upload the CSV**

1. In **SQL Editor**, run: `CREATE VOLUME IF NOT EXISTS maven_market_uc_dev.bronze.external_files;`
2. Click **Catalog** > `maven_market_uc_dev` > `bronze` > **Volumes** > `external_files`.
3. Click **Upload to this volume**, choose `designer/store_sales_targets_1998.csv`, and upload.

**D2. Create the canvas**

1. Click **New** (top left) > **Visual data prep**. If it's missing, click your profile icon > **Previews** and turn on Lakeflow Designer.
2. Rename it to `mm_store_targets_flow`.
3. At the top right, beside **Schedule**, pick **Serverless** as the compute. If it isn't offered, pick `mm-brickheads-cluster`.

**D3. Add the operators.** Double-click an operator to edit it, and click **Apply** when done. Connect them by dragging from the right edge of one to the left edge of the next.

| # | Operator | Settings |
|---|---|---|
| 1 | **Source** | `maven_market_uc_dev.gold.fact_sales` |
| 2 | **Filter** | `sales_source` **Is equal to** `historical`. Use the **Included** output |
| 3 | **Source** | `maven_market_uc_dev.gold.dim_store` |
| 4 | **Join** | Inputs 2 and 3. Condition `store_id` = `store_id`. Type **Inner join** |
| 5 | **Aggregate** | Group by `store_id`, `store_name`, `store_country`, `sales_region`, `transaction_date`. Aggregation: **SUM** of `revenue`, output name `daily_revenue` |
| 6 | **Source** | The CSV in the `external_files` volume. If you can't pick it there, drag the CSV from your laptop onto the canvas |
| 7 | **Join** | Inputs 5 and 6. Condition `store_id` = `store_id`. Type **Inner join**. Rename the operator to `join_targets` |

Columns named `right_...` are duplicates from the second table. Ignore them, or untick them under **Output columns**.

**D4. The Genie Code step**

1. Copy the text from `designer/genie_prompt.txt` into the prompt box above the canvas. **Take a screenshot before pressing Enter.**
2. Press **Enter** and wait. A new operator appears after `join_targets`.
3. Click it. **You should see** 24 rows, one per store. Compare it with `designer/yoy_vs_target.sql`.
4. If the numbers are wrong, click **Edit with Genie Code** and say what to fix, or paste the reference SQL into the step.

**D5. Output and run**

1. Add an **Output** operator after the Genie step. Type **Table**, name `store_sales_vs_target`, location `maven_market_uc_dev` / `gold`, write mode **Overwrite**.
2. Click **Run all**. Previews use only a sample, so check the numbers after this full run.
3. In **SQL Editor**, run everything in `sql/governance/tag_designer_output.sql`. *Why: your P6 rule hides any untagged gold table from everyone except Admin.* You should see `classification`, `data_sensitivity` and `owner_team`.
4. Check the result:

```sql
SELECT count(*) AS stores,
       round(sum(revenue_1998), 2) AS revenue_1998,
       count_if(target_status = 'Above target') AS above_target
FROM maven_market_uc_dev.gold.store_sales_vs_target;
```

**You should see** 24 stores, 1199308.31 and 11 above target.

If you run the flow again, run the tagging SQL again too, in case the overwrite removed the tags.

**Screenshots:** `P7_07_designer_canvas.png` (whole canvas), `P7_08_genie_prompt.png`, `P7_09_genie_step.png`, `P7_10_designer_run.png`, `P7_11_output_table.png`

## Part E. Live Kafka proof (20 minutes, do it last)

*Why: Real-Time Ops needs fresh orders in the screenshot.*

1. Stop `mm-brickheads-cluster` (**Compute** > the cluster > **Terminate**), because the pipeline needs all 4 cores.
2. Run the Kafka producer for about 5 minutes, from the laptop that has its `.env` file.
3. Click **Jobs & Pipelines** > `[dev snehasingh] mm_medallion_job_dev` > **Run now**. It runs as Sneha, so the tables stay safe. **Never** choose full refresh.
4. When it succeeds, run `[dev snehasingh] mm_governance_dev` the same way. This checks that the P6 tags and masks survived.
5. Open **Real-Time Ops** and click **Refresh**. The latest order time should match your producer run.
6. Refresh **Platform Health** too. The new run should appear, with dropped records if the producer sent any zero-quantity orders.

**Screenshots:** `P7_12_realtime_ops.png`, `P7_13_platform_health_after_run.png`

Then stop the warehouse (**SQL Warehouses** > **Stop**) and check that the cluster is off.

## Part F. Commit to Git (after Sneha merges the P6 PR)

1. In PowerShell, inside `Brickheads-T1`, run these one at a time:

```powershell
git switch dev
git pull origin dev
git switch -c feature/c-dashboards
```

2. Extract the zip, then copy everything **inside** its `Brickheads-T1` folder into your own `Brickheads-T1` folder. Choose **Replace** if asked.
3. Test, commit and push:

```powershell
pytest -q
git add .gitignore dashboards designer docs sql tests tools
git status
git commit -m "P7: dashboards and Designer flow"
git push -u origin feature/c-dashboards
```

**You should see** 52 tests passed. Then open a PR into `dev`.

Dashboards you change in the browser won't update the files in Git. Before the commit, export any changed one and send it over so the repo copy can be updated.
