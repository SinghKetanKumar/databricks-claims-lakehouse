# Azure Databricks | Insurance claims reserve lakehouse

**Can a replayed claim reopen a closed case?** This PySpark example reconstructs the latest uncontested snapshot for each claim and calculates open reserves for two insurance products. Ten synthetic records include a closure, an exact retry, an out-of-order revision and conflicting valuations.

## Expected output

| Product | Open claims | Reserve in paise | INR |
|---|---:|---:|---:|
| FIRE | 1 | 450000 | ₹4,500 |
| MOTOR | 1 | 170000 | ₹1,700 |

The ₹6,200 total covers accepted claims only. Four distinct rejected snapshots are visible separately. Never use this partial result for financial sign-off while exceptions remain unresolved.

## Trace the decisions

- **Bronze** preserves incoming rows. Repeating the sample doubles this layer from 10 to 20 records.
- **Quarantine** retains both versions of C5 revision 1. C4 has a negative reserve and C6 has an unknown status. Exact replays collapse before conflict detection.
- **Silver** retains three claim snapshots. C1 remains closed despite duplicates. C2 revision 3 wins over a late revision 1. Any invalid revision blocks its entire claim until remediation.
- **Gold** sums only open reserves using decimal arithmetic. Replaying the sample does not change the summary.

## Run locally

Use Python 3.11 and a compatible JDK such as 17. From the project root run

```sh
python -m pip install pyspark==3.5.6
python test_claims.py
```

The nine tests run Spark transformations on a local CPU. They include a second batch, null inputs, conflicting values and a broken closure. They do not provision Azure or write Delta tables.

## Try on Databricks

Import the repository as a Git folder. Open [ClaimsNotebook.py](ClaimsNotebook.py) as a Python source notebook alongside [claims.py](claims.py). Attach compatible compute with Unity Catalog access. Use a new, empty sandbox schema with a name beginning with claims_demo and set both widgets before running all cells. Compute and storage can incur charges.

The notebook appends to fde_claims_bronze and **overwrites** fde_claims_quarantine, fde_claims_silver and fde_claims_gold in the selected schema. Use a single writer. Repeat the run and compare these queries after selecting the sandbox catalog and schema.

```sql
SELECT COUNT(*) FROM fde_claims_bronze;
SELECT reason, COUNT(*) FROM fde_claims_quarantine GROUP BY reason;
SELECT * FROM fde_claims_gold ORDER BY product;
```

## Design trade-offs

Full reconstruction is intentional for a small teaching dataset. It catches conflicts across batches but scans all history. For larger deployments, recompute only affected claim IDs, remove stale blocked rows and deduplicate before Delta MERGE. Add a governed exception resolution log because appending another revision alone cannot clear a historical conflict. The writes are individually atomic, with no cross-table transaction. Publish a validated batch marker for downstream readers.

[Delta merge guidance](https://learn.microsoft.com/azure/databricks/delta/merge) · [Engineering portfolio](https://github.com/SinghKetanKumar)
