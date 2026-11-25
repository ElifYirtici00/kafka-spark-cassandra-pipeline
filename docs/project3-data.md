# Project 3 employee data

## Source

The assignment requires employee and department data in MySQL and employee photos in HDFS. All four instructor files were inspected at commit `33f56e3c4caf4d5a496d70e54028719a3ef4e535`. The importer downloads the three data files from that commit and checks their SHA-256 digests on every run. [Source commit](https://github.com/ozmen54/SWE307-2026/commit/33f56e3c4caf4d5a496d70e54028719a3ef4e535)

| File | Observed contents |
| --- | --- |
| [Assignment PDF](https://raw.githubusercontent.com/ozmen54/SWE307-2026/33f56e3c4caf4d5a496d70e54028719a3ef4e535/pro3-26.pdf) | Two pages with the specification and printed example data. |
| [emp.csv](https://raw.githubusercontent.com/ozmen54/SWE307-2026/33f56e3c4caf4d5a496d70e54028719a3ef4e535/emp.csv) | Header `empno,ename,job,mgr,hiredate,sal,comm,deptno,img`, followed by 14 records. |
| [dept.csv](https://raw.githubusercontent.com/ozmen54/SWE307-2026/33f56e3c4caf4d5a496d70e54028719a3ef4e535/dept.csv) | Header `deptno,dname,loc`, followed by 4 records. |
| [images.zip](https://raw.githubusercontent.com/ozmen54/SWE307-2026/33f56e3c4caf4d5a496d70e54028719a3ef4e535/images.zip) | One `images/` directory with 14 lowercase `.jpg` files. Each filename matches one CSV `img` value exactly, including its case. |

Both CSVs are ASCII with comma delimiters and LF line endings. Hire dates use English month abbreviations and one- or two-digit days. The PDF prints `\000` for KING’s manager. The pinned CSV leaves this field empty, which imports as SQL `NULL`. Empty commissions also become `NULL`, and TURNER’s `0` becomes `0.00`.

## Setup

Run these commands from the repository root as your regular WSL user. The bootstrap command prompts for sudo in the terminal when needed and uses the Ubuntu MySQL root account over its local socket. The load and verification commands use the dedicated application account over TCP.

```bash
bash scripts/native-services.sh start hdfs
bash scripts/project3-data.sh bootstrap
bash scripts/project3-data.sh load
bash scripts/project3-data.sh verify
```

Bootstrap creates the schema and the loopback-only MySQL account `expense_project3_app@127.0.0.1` with `SELECT`, `INSERT`, and `UPDATE` on `expenseproject3`. It generates a password on first use in `~/.local/state/expense-pipeline/project3/mysql.env` with mode `0600`. See the [credential placeholder](../.env.example). Bootstrap preserves the existing account password and reuses the credential file on retries. Scripts follow the [native infrastructure guide](native-infrastructure.md) for Hadoop and state path overrides. The source cache and temporary copies also live under the project’s state directory.

The [schema](../config/project3-schema.sql) uses source IDs as primary keys. Employees reference a department and optionally another employee as manager. Salaries and commissions are `DECIMAL(12,2)`. Employee records store absolute HDFS paths as text. The [profile query](../config/project3-employee-profiles.sql) returns manager names with a left join so KING appears with a null manager.

`load` checks the archive before extracting matched files to a temporary directory. It reports any missing, ambiguous, or unmatched photos and stops on a mismatch. It uploads only missing files to `/project3/employees`, checks SHA-256 against bytes read back through HDFS, and stops if an existing file differs. It then upserts departments and employees in one transaction, applies manager links after all employees exist, and verifies the resulting rows. The foreign keys stay enabled. `verify` checks grants, all imported values, both foreign keys, the profile query, and the exact HDFS inventory and file hashes. `inspect` checks the source files, and `photos` runs the HDFS part independently.

## Verification

25 November 2026. The initial HDFS run uploaded 14 photos. Two subsequent live imports and a separate verification run found exactly the same 14 readable paths under `/project3/employees` and matched each SHA-256 hash to the source. Both live imports reused all 14 files and uploaded zero. The source contained no missing, ambiguous, or unmatched photos.

Each run authenticated over TCP to the existing MySQL 8.0.46 service with the dedicated account and verified exactly 14 employees and 4 departments against every source value. Both foreign keys were present, and the profile query matched all 14 employees and their manager and department relationships. KING appeared with a `NULL` manager and TURNER's commission was `0.00`. The second import produced no duplicate rows or files.
