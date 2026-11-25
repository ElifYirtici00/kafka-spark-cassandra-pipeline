"""MySQL client settings shared by the data setup and expense producer."""

import os
import re
import subprocess
from tempfile import NamedTemporaryFile

DATABASE = "expenseproject3"
USER = "expense_project3_app"
HOST = "127.0.0.1"
PORT = 3306
PASSWORD_KEY = "PROJECT3_MYSQL_PASSWORD"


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
