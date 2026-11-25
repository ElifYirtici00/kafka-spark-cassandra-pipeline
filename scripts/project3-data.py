import argparse
import csv
import fcntl
import hashlib
import json
import os
import re
import secrets
import stat
import subprocess
import sys
from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from zipfile import BadZipFile, ZipFile

REPO = Path(__file__).resolve().parent.parent
DATABASE = "expenseproject3"
USER = "expense_project3_app"
HOST = "127.0.0.1"
PORT = 3306
ACCOUNT = f"'{USER}'@'{HOST}'"
PASSWORD_KEY = "PROJECT3_MYSQL_PASSWORD"
SOURCE_COMMIT = "33f56e3c4caf4d5a496d70e54028719a3ef4e535"
SOURCE_URL = f"https://raw.githubusercontent.com/ozmen54/SWE307-2026/{SOURCE_COMMIT}"
SOURCE_SHA256 = {
    "dept.csv": "82a02cb9b456819bf00413a6a1091a8bf23a194c64f89b38ef2962b489188702",
    "emp.csv": "8802dd7ce0d0f3768431376127e254faa479da517401601a32de6d24a50b6de5",
    "images.zip": "91cb26b33fb70391726c82dc18f79c14628060022616c12d530e56608ce7cd90",
}
DEPT_FIELDS = ("deptno", "dname", "loc")
EMP_FIELDS = ("empno", "ename", "job", "mgr", "hiredate", "sal", "comm", "deptno", "photo_path")
PHOTO_DIR = "/project3/employees"
PHOTO_NAME = re.compile(r"[a-z]+\.jpg")
GRANTS = {
    f"GRANT USAGE ON *.* TO `{USER}`@`{HOST}`",
    f"GRANT SELECT, INSERT, UPDATE ON `{DATABASE}`.* TO `{USER}`@`{HOST}`",
}


def password_from(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError(f"Expected a private credential file at {path}. Run the MySQL bootstrap.")
    match = re.fullmatch(rf"{PASSWORD_KEY}=([a-f0-9]{{64}})\n?", path.read_text(encoding="ascii"))
    if match is None:
        raise ValueError(f"Expected the generated MySQL password in {path}.")
    return match[1]


def mysql(password, sql):
    with NamedTemporaryFile(mode="w", prefix="project3-mysql-") as options:
        options.write(f"[client]\npassword={password}\n")
        options.flush()
        result = subprocess.run(
            ["mysql", f"--defaults-file={options.name}", "--protocol=TCP", f"--host={HOST}",
             f"--port={PORT}", f"--user={USER}", f"--database={DATABASE}", "--default-character-set=utf8mb4",
             "--batch", "--raw", "--skip-column-names", "--connect-timeout=5"],
            input=sql, encoding="utf-8", stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60,
            env={**os.environ, "MYSQL_TEST_LOGIN_FILE": "/dev/null"},
        )
    if result.returncode:
        raise ValueError(result.stderr.replace(password, "[redacted]").strip())
    return result.stdout


def verify_account(password):
    identity, *grants = mysql(password, "SELECT CURRENT_USER(), DATABASE(); SHOW GRANTS;").splitlines()
    if identity != f"{USER}@{HOST}\t{DATABASE}" or set(grants) != GRANTS:
        raise ValueError("The connected MySQL account or its project-only grants differ from the expected values.")
    print(f"PASS: MySQL TCP authentication as {USER}@{HOST} with project-only SELECT, INSERT, UPDATE")


def bootstrap(credential_file):
    if not credential_file.exists() and not credential_file.is_symlink():
        descriptor = os.open(credential_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="ascii") as config:
            config.write(f"{PASSWORD_KEY}={secrets.token_hex(32)}\n")
    password = password_from(credential_file)
    schema = (REPO / "config/project3-schema.sql").read_text(encoding="utf-8")
    sql = "\n".join((
        schema.rstrip(),
        f"CREATE USER IF NOT EXISTS {ACCOUNT} IDENTIFIED BY '{password}';",
        f"GRANT SELECT, INSERT, UPDATE ON `{DATABASE}`.* TO {ACCOUNT};",
        "",
    ))
    result = subprocess.run(
        ["sudo", "--", "mysql", "--no-defaults", "--user=root", "--protocol=SOCKET", "--batch"],
        input=sql, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if result.returncode:
        print(result.stderr.replace(password, "[redacted]").strip(), file=sys.stderr)
        raise ValueError("MySQL administrator bootstrap failed. The private credential file is available for retry.")
    verify_account(password)
    print(f"Project schema ready. Credential file: {credential_file}")


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def download_sources(cache):
    cache.mkdir(exist_ok=True)
    for name, digest in SOURCE_SHA256.items():
        target = cache / name
        if target.exists():
            if sha256(target) != digest:
                raise ValueError(f"SHA-256 mismatch for {target}. Move the file aside and retry.")
            continue
        with TemporaryDirectory(dir=cache) as download:
            pending = Path(download) / name
            subprocess.run(
                ["curl", "--fail", "--silent", "--show-error", "--location", "--retry", "2",
                 "--max-time", "30", "--output", str(pending), f"{SOURCE_URL}/{name}"],
                check=True,
            )
            if sha256(pending) != digest:
                raise ValueError(f"SHA-256 mismatch for downloaded {name}")
            pending.replace(target)
    print(f"PASS: instructor dataset SHA-256 at commit {SOURCE_COMMIT}")


def csv_rows(path, fields):
    with path.open(encoding="ascii", newline="") as source:
        contents = csv.reader(source, strict=True)
        if tuple(next(contents, ())) != fields:
            raise ValueError(f"Unexpected header in {path.name}")
        for row in contents:
            if len(row) != len(fields):
                raise ValueError(f"Unexpected column count in {path.name} at line {contents.line_num}")
            yield row


def read_people(cache):
    departments = [(int(number), name, location)
                   for number, name, location in csv_rows(cache / "dept.csv", DEPT_FIELDS)]
    employees = [
        (int(number), name, job, int(manager) if manager else None,
         datetime.strptime(hired, "%d-%b-%Y").date().isoformat(), Decimal(salary),
         Decimal(commission) if commission else None, int(department), image)
        for number, name, job, manager, hired, salary, commission, department, image
        in csv_rows(cache / "emp.csv", (*EMP_FIELDS[:-1], "img"))
    ]
    department_ids = {row[0] for row in departments}
    employee_ids = {row[0] for row in employees}
    if len(department_ids) != len(departments) or len(employee_ids) != len(employees):
        raise ValueError("The source CSVs contain duplicate employee or department IDs")
    for number, _, _, manager, _, _, _, department, _ in employees:
        if department not in department_ids or (manager is not None and manager not in employee_ids):
            raise ValueError(f"Employee {number} has an unresolved department or manager reference")
    return sorted(departments), sorted(employees)


def extract_photos(archive_path, employees, destination):
    expected = Counter(row[-1] for row in employees)
    with ZipFile(archive_path) as archive:
        photos = {}
        archive_names = Counter()
        for member in archive.infolist():
            if member.filename == "images/" and member.is_dir():
                continue
            prefix, _, name = member.filename.partition("/")
            kind = stat.S_IFMT(member.external_attr >> 16)
            if prefix != "images" or not PHOTO_NAME.fullmatch(name) or kind not in (0, stat.S_IFREG):
                raise ValueError(f"Unexpected archive member: {member.filename!r}")
            archive_names[name] += 1
            photos[name] = member
        missing = expected.keys() - archive_names.keys()
        unmatched = archive_names.keys() - expected.keys()
        ambiguous = {name for counts in (expected, archive_names) for name, count in counts.items() if count > 1}
        for label, names in (("Missing", missing), ("Ambiguous", ambiguous), ("Unmatched", unmatched)):
            print(f"{label} photos: {', '.join(map(repr, sorted(names))) or 'none'}")
        if missing or ambiguous or unmatched:
            raise ValueError("Photo mapping failed")
        for name in sorted(expected):
            data = archive.read(photos[name])
            if not data.startswith(b"\xff\xd8\xff"):
                raise ValueError(f"{name} does not have a JPEG header")
            (destination / name).write_bytes(data)
    return sorted(expected)


def hdfs(args, *command):
    return subprocess.run(
        [str(args.hadoop_home / "bin/hdfs"), *command],
        env={**os.environ, "JAVA_HOME": str(args.hadoop_java),
             "HADOOP_CONF_DIR": str(args.hadoop_home / "etc/hadoop")},
        stdout=subprocess.PIPE, check=True, text=True, timeout=90,
    ).stdout


def hdfs_inventory(args):
    return set(hdfs(args, "dfs", "-ls", "-C", PHOTO_DIR).splitlines())


def check_photo_bytes(args, photo_dir, paths):
    if paths:
        with TemporaryDirectory(dir=args.state) as download:
            hdfs(args, "dfs", "-get", *sorted(paths), download)
            for path in sorted(paths):
                name = Path(path).name
                if sha256(Path(download) / name) != sha256(photo_dir / name):
                    raise ValueError(f"HDFS photo checksum differs from the source at {path}")


def check_photos(args, photo_dir, paths, upload):
    namespace = hdfs(args, "getconf", "-confKey", "fs.defaultFS").strip()
    if namespace != "hdfs://localhost:9000":
        raise ValueError(f"Unexpected HDFS namespace: {namespace}")
    if upload:
        hdfs(args, "dfs", "-mkdir", "-p", PHOTO_DIR)
    existing = hdfs_inventory(args)
    if unexpected := existing - paths:
        raise ValueError(f"Unexpected paths in {PHOTO_DIR}: {', '.join(sorted(unexpected))}")
    missing = paths - existing
    if upload:
        check_photo_bytes(args, photo_dir, existing)
        if missing:
            files = [str(photo_dir / Path(path).name) for path in sorted(missing)]
            hdfs(args, "dfs", "-put", *files, PHOTO_DIR)
            existing = hdfs_inventory(args)
    if existing != paths:
        raise ValueError(f"Missing HDFS photos at {PHOTO_DIR}: {', '.join(sorted(paths - existing))}")
    check_photo_bytes(args, photo_dir, missing if upload else paths)
    if upload:
        print(f"HDFS photos uploaded: {len(missing)}. Existing files reused: {len(paths) - len(missing)}.")
    print(f"PASS: {len(paths)} HDFS photos readable with matching SHA-256 hashes")


def sql_value(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return f"CONVERT(X'{value.encode('utf-8').hex()}' USING utf8mb4)"
    return format(value, "f") if isinstance(value, Decimal) else str(value)


def upsert(table, fields, rows, updated_fields):
    values = ",\n".join("(" + ", ".join(map(sql_value, row)) + ")" for row in rows)
    updates = ", ".join(f"{field} = incoming.{field}" for field in updated_fields)
    return f"INSERT INTO {table} ({', '.join(fields)}) VALUES\n{values}\nAS incoming ON DUPLICATE KEY UPDATE {updates};"


def import_people(password, departments, employees):
    # Keep FKs enabled. Insert all employees before updating manager links.
    employee_rows = [(*row[:3], None, *row[4:]) for row in employees]
    statements = [
        "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE';",
        "START TRANSACTION;",
        upsert("departments", DEPT_FIELDS, departments, DEPT_FIELDS[1:]),
        upsert("employees", EMP_FIELDS, employee_rows, ("ename", "job", *EMP_FIELDS[4:])),
        *(f"UPDATE employees SET mgr = {sql_value(row[3])} WHERE empno = {row[0]};" for row in employees),
        "COMMIT;",
    ]
    mysql(password, "\n".join(statements))


def verify_people(password, departments, employees):
    for table, fields, rows in (("departments", DEPT_FIELDS, departments), ("employees", EMP_FIELDS, employees)):
        result = mysql(password, f"SELECT JSON_ARRAY({', '.join(fields)}) FROM {table} ORDER BY {fields[0]};")
        actual = [tuple(json.loads(line, parse_float=Decimal)) for line in result.splitlines()]
        if actual != rows:
            raise ValueError(f"MySQL {table} counts or values differ from the source")
        print(f"PASS: {len(actual)} {table} match the source values")

    references = mysql(password, """
        SELECT COLUMN_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME
        FROM information_schema.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'employees' AND REFERENCED_TABLE_SCHEMA = DATABASE();
    """).splitlines()
    if set(references) != {"deptno\tdepartments\tdeptno", "mgr\temployees\tempno"}:
        raise ValueError("Expected employee department and manager foreign keys")

    sql = (REPO / "config/project3-employee-profiles.sql").read_text(encoding="utf-8")
    profiles = mysql(password, sql).splitlines()
    people_names = {row[0]: row[1] for row in employees}
    department_names = {row[0]: row[1] for row in departments}
    expected = ["\t".join((name, people_names[manager] if manager is not None else "NULL",
                          f"{salary:.2f}", f"{commission:.2f}" if commission is not None else "NULL",
                          department_names[department], photo))
                for _, name, _, manager, _, salary, commission, department, photo in employees]
    if profiles != expected:
        raise ValueError("The employee profile query differs from the source relationships or values")
    print("PASS: profile query matches all employee and manager names, salaries, commissions, departments and paths")
    print("employee_name\tmanager_name\tsalary\tcommission\tdepartment_name\tphoto_path")
    print("\n".join(profiles))


def main():
    parser = argparse.ArgumentParser(description="Provision and verify Project 3 employee data.")
    parser.add_argument("state", type=Path)
    parser.add_argument("hadoop_home", type=Path)
    parser.add_argument("hadoop_java", type=Path)
    parser.add_argument("action", choices=["bootstrap", "inspect", "photos", "load", "verify"])
    args = parser.parse_args()
    args.state.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (args.state / "data.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        credentials = args.state / "mysql.env"
        if args.action == "bootstrap":
            bootstrap(credentials)
            return
        if args.action in ("load", "verify"):
            password = password_from(credentials)
            verify_account(password)
        cache = args.state / "sources"
        download_sources(cache)
        departments, employees = read_people(cache)
        with TemporaryDirectory(dir=args.state) as extracted:
            directory = Path(extracted)
            filenames = extract_photos(cache / "images.zip", employees, directory)
            print(f"Source records: {len(employees)} employees, {len(departments)} departments, {len(filenames)} matched photos")
            if args.action == "inspect":
                return
            employees = [(*row[:-1], f"{PHOTO_DIR}/{row[-1]}") for row in employees]
            check_photos(args, directory, {row[-1] for row in employees}, upload=args.action != "verify")
        if args.action == "load":
            import_people(password, departments, employees)
        if args.action in ("load", "verify"):
            verify_people(password, departments, employees)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError, csv.Error, InvalidOperation, BadZipFile) as error:
        sys.exit(f"Project 3 setup failed: {error}")
