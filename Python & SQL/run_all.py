#!/usr/bin/env python3
"""
run_all.py - يشغّل كل مراحل مشروع MTA بالترتيب.

حطّه في نفس الفولدر اللي فيه:
    route.py, mta_pipeline_fixed.py, mta_dw_etl.py,
    MTA_DW_Schema.sql, MTA_DW_Validation.sql

المراحل:
    static   -> route.py       : تحميل GTFS Static في dbo (من غير ما يشغّل السيرفر)
    collect  -> mta_pipeline_fixed.py collect : تجميع Snapshots (GTFS-Realtime) في ./data
    etl      -> mta_dw_etl.py --all : بناء الـ Warehouse (dw.*) + تصدير CSV للـ BI
    validate -> MTA_DW_Validation.sql : تشغيل الاستعلامات وطباعة النتائج

أمثلة:
    python run_all.py                                  # Windows Auth على localhost
    python run_all.py --server "localhost\\SQLEXPRESS"
    python run_all.py --user sa --password "P@ss"      # SQL login
    python run_all.py --runs 30 --interval 60          # 30 snapshot كل دقيقة
    python run_all.py --skip static collect            # بس ETL + validation
    python run_all.py --only validate
"""
import argparse
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import quote_plus

HERE = Path(__file__).resolve().parent
STEPS = ["static", "collect", "etl", "validate"]
REQUIRED = [
    "route.py", "mta_pipeline_fixed.py", "mta_dw_etl.py",
    "MTA_DW_Schema.sql", "MTA_DW_Validation.sql",
]


def banner(msg):
    print("\n" + "=" * 70 + f"\n{msg}\n" + "=" * 70, flush=True)


def build_env(a):
    """نفس إعدادات الاتصال لكل السكربتات (route.py بيستخدم MSSQL_*، والباقي MTA_SQL_URL)."""
    env = os.environ.copy()
    env.update({
        "MSSQL_SERVER": a.server,
        "MSSQL_DATABASE": a.database,
        "MSSQL_DRIVER": a.driver,
        "MSSQL_TRUST_CERT": "yes",
    })
    drv = quote_plus(a.driver)
    if a.user:
        env["MSSQL_USER"] = a.user
        env["MSSQL_PASSWORD"] = a.password or ""
        auth = f"{quote_plus(a.user)}:{quote_plus(a.password or '')}"
        tail = f"?driver={drv}&TrustServerCertificate=yes"
    else:
        env.pop("MSSQL_USER", None)
        auth = ""
        tail = f"?driver={drv}&trusted_connection=yes&TrustServerCertificate=yes"
    env["MTA_SQL_URL"] = f"mssql+pyodbc://{auth}@{a.server}/{a.database}{tail}"
    return env


def run(cmd, env, label):
    print(f"$ {' '.join(map(str, cmd))}", flush=True)
    t0 = time.time()
    r = subprocess.run(cmd, env=env, cwd=HERE)
    if r.returncode != 0:
        sys.exit(f"\n[FAILED] {label} (exit code {r.returncode}). وقفت هنا.")
    print(f"[OK] {label} ({time.time() - t0:.0f}s)")


# ---------------------------------------------------------------- steps
def step_static(a, env):
    banner("1/4  GTFS Static -> SQL Server (route.py)")
    code = "import route; route.initialize_data(force=%s)" % bool(a.force_static)
    run([sys.executable, "-c", code], env, "static GTFS load")


def step_collect(a, env):
    banner(f"2/4  Collect realtime snapshots ({a.runs} x every {a.interval}s)")
    cmd = [sys.executable, "mta_pipeline_fixed.py", "collect",
           "--runs", str(a.runs), "--interval", str(a.interval),
           "--out-dir", a.data_dir]
    if a.load_operational:
        cmd.append("--load")
    run(cmd, env, "collect")


def step_etl(a, env):
    banner("3/4  Build Data Warehouse (mta_dw_etl.py --all)")
    src = (HERE / "mta_dw_etl.py").read_text(encoding="utf-8")
    # mta_dw_etl.py بيدوّر على الـ schema في ../sql/ ؛ هنا الملفات في نفس الفولدر.
    old = 'Path(__file__).resolve().parents[1] / "sql" / "MTA_DW_Schema.sql"'
    new = 'Path(__file__).resolve().parent / "MTA_DW_Schema.sql"'
    patched = HERE / "_mta_dw_etl_run.py"
    patched.write_text(src.replace(old, new), encoding="utf-8")
    try:
        run([sys.executable, patched.name, "--all",
             "--data-dir", a.data_dir, "--export-dir", a.export_dir],
            env, "ETL")
    finally:
        patched.unlink(missing_ok=True)


def step_validate(a, env):
    banner("4/4  Validation queries")
    import pandas as pd
    from sqlalchemy import create_engine

    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", 30)
    pd.set_option("display.max_colwidth", 60)

    engine = create_engine(env["MTA_SQL_URL"], isolation_level="AUTOCOMMIT")
    content = (HERE / "MTA_DW_Validation.sql").read_text(encoding="utf-8-sig")
    batches = [b.strip() for b in re.split(r"(?im)^\s*GO\s*(?:--.*)?$", content) if b.strip()]
    n = 0
    with engine.connect() as conn:
        for b in batches:
            res = conn.exec_driver_sql(b)
            if res.returns_rows:
                n += 1
                print(f"\n--- result set {n} ---")
                df = pd.DataFrame(res.fetchall(), columns=list(res.keys()))
                print(df.to_string(index=False) if len(df) else "(no rows)")
    engine.dispose()
    print("\n[OK] validation done. راجع الأرقام: لو الـ row counts أصفار يبقى في مرحلة قبلها ما اشتغلتش.")


FUNCS = {"static": step_static, "collect": step_collect, "etl": step_etl, "validate": step_validate}


def main():
    p = argparse.ArgumentParser(description="Run the whole MTA pipeline in order")
    p.add_argument("--server", default=os.getenv("MSSQL_SERVER", "localhost"))
    p.add_argument("--database", default=os.getenv("MSSQL_DATABASE", "mta"))
    p.add_argument("--user", default=os.getenv("MSSQL_USER", ""), help="فاضي = Windows Authentication")
    p.add_argument("--password", default=os.getenv("MSSQL_PASSWORD", ""))
    p.add_argument("--driver", default=os.getenv("MSSQL_DRIVER", "ODBC Driver 18 for SQL Server"))
    p.add_argument("--runs", type=int, default=10, help="عدد الـ snapshots")
    p.add_argument("--interval", type=int, default=60, help="ثواني بين كل snapshot")
    p.add_argument("--data-dir", default="data")
    p.add_argument("--export-dir", default="bi_exports")
    p.add_argument("--force-static", action="store_true", help="أعد تحميل GTFS Static حتى لو موجود")
    p.add_argument("--load-operational", action="store_true",
                   help="كمان حمّل الـ realtime في جداول dbo (مش لازم للـ DW)")
    p.add_argument("--only", nargs="+", choices=STEPS)
    p.add_argument("--skip", nargs="+", choices=STEPS, default=[])
    a = p.parse_args()

    missing = [f for f in REQUIRED if not (HERE / f).exists()]
    if missing:
        sys.exit(f"ملفات ناقصة جنب run_all.py: {', '.join(missing)}")

    env = build_env(a)
    todo = [s for s in (a.only or STEPS) if s not in a.skip]
    print("Steps:", " -> ".join(todo))
    print(f"SQL Server: {a.server} / DB: {a.database} / auth: {'SQL login' if a.user else 'Windows'}")

    t0 = time.time()
    for s in todo:
        FUNCS[s](a, env)
    banner(f"كل شيء تمام ({time.time() - t0:.0f}s). ملفات الـ BI في: {Path(a.export_dir).resolve()}")


if __name__ == "__main__":
    main()
