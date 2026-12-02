import marimo

__generated_with = "0.26.0"
app = marimo.App(width="full")


@app.cell
def _():
    import marimo as mo
    import pandas as pd
    import re
    from tbd_lakehouse.lab import engines

    engines.DEMO_ROLES["MARKETING_USER"] = "MARKETING"

    mo.md("""
    # Task 2 — Custom masking role

    **Team 12 | MARKETING**

    Marketing can segment customers without direct access
    to their original personal information.

    This notebook compares Snowflake and Spark through
    Horizon using identical rows and Python masking functions.
    """)
    return engines, mo, pd, re


@app.cell
def _(mo, pd, re):
    def mask(value, kind, role="MARKETING"):
        if kind == "ADDRESS":
            return "***"
        if kind == "CARD":
            return "****" if role == "MARKETING" else value
        if pd.isna(value):
            return None
        s = str(value)
        if kind == "NAME":
            if role == "SUPPORT":
                return s[:1] + "***"
            return "".join(
                c if i % 2 == 0 else "*"
                for i, c in enumerate(s)
            )
        if kind == "EMAIL":
            parts = s.split("@")
            return "***@" + (parts[1] if len(parts) > 1 else "")
        if kind == "PHONE":
            if role == "SUPPORT":
                return "***" + re.sub(r"[^0-9]", "", s)[-4:]
            return "*" * len(s)
        if kind == "DOB":
            year = pd.Timestamp(value).year
            if role == "MARKETING":
                year = year // 10 * 10
            return f"{year:04d}-01-01"
        if kind == "IP":
            parts = s.split(".")
            if role == "SUPPORT":
                return ".".join(parts[:2]) + ".x.x"
            return parts[0] + ".x.x.x"
        raise ValueError(kind)

    mo.md("""
    ## 1. Masking design

    | PII type | MARKETING rule |
    |---|---|
    | NAME | Replace every second character |
    | EMAIL | Preserve domain only |
    | PHONE | Replace every character with an asterisk |
    | ADDRESS | Replace with three asterisks |
    | DOB | Generalize to the beginning of the decade |
    | IP | Preserve the first octet only |
    | CARD | Replace with four asterisks |

    Our original idea is decade-based birth date
    generalization for age segmentation.

    Partial masking reduces exposure but does not
    guarantee complete anonymity.
    """)
    return (mask,)


@app.cell
def _(engines, mo):
    specs = {
        "CUSTOMERS_CURRENT": (
            "customer_id",
            {
                "first_name": "NAME",
                "last_name": "NAME",
                "email": "EMAIL",
                "phone": "PHONE",
                "street": "ADDRESS",
                "postal_code": "ADDRESS",
                "date_of_birth": "DOB",
            },
            "country",
        ),
        "ORDERS_LATEST": (
            "order_id",
            {
                "card_last4": "CARD",
                "ip_address": "IP",
                "shipping_street": "ADDRESS",
                "shipping_postal_code": "ADDRESS",
            },
            "shipping_country",
        ),
    }

    def read_rows(table, user, engine):
        key, fields, country = specs[table]
        cols = ", ".join([key, *fields, country])
        sql = (
            f"SELECT {cols} FROM {{db}}.SILVER.{table} "
            f"ORDER BY {key} LIMIT 20"
        )
        if engine == "Snowflake":
            df = engines.snowflake_df_as(
                sql.format(db="LAKEHOUSE"), user
            )
        else:
            df = engines.spark_df(sql, user)
        df.columns = df.columns.str.lower()
        return df.set_index(key).sort_index()

    mo.md("## 2. Read identical rows in both engines")
    return read_rows, specs


@app.cell
def _(mo, read_rows, specs):
    samples = {}
    views = []
    for _table in specs:
        for _engine in ["Snowflake", "Spark"]:
            _raw = read_rows(_table, "PII_ADMIN_USER", _engine)
            _masked = read_rows(_table, "MARKETING_USER", _engine)
            samples[(_table, _engine)] = (_raw, _masked)
            views.extend([
                mo.md(f"### {_table} — {_engine}"),
                mo.md("**PII_ADMIN: _raw values**"),
                _raw.reset_index(),
                mo.md("**MARKETING: _masked values**"),
                _masked.reset_index(),
            ])
    mo.vstack(views)
    return (samples,)


@app.cell
def _(mask, mo, pd, samples, specs):
    def normalize(value, kind):
        if pd.isna(value):
            return None
        if kind == "DOB":
            return pd.Timestamp(value).strftime("%Y-%m-%d")
        return str(value)

    results = []
    for (table, engine), (raw, masked) in samples.items():
        same_rows = (
            len(raw) > 0
            and raw.index.is_unique
            and masked.index.is_unique
            and raw.index.equals(masked.index)
        )
        for column, kind in specs[table][1].items():
            expected = [
                normalize(mask(v, kind), kind)
                for v in raw[column]
            ]
            actual = [
                normalize(v, kind)
                for v in masked[column]
            ]
            passed = same_rows and expected == actual
            results.append({
                "Engine": engine,
                "Table": table,
                "Column": column,
                "PII_TYPE": kind,
                "Rows": len(raw),
                "Result": "PASS" if passed else "FAIL",
            })

    checks = pd.DataFrame(results)
    mo.vstack([
        mo.md("## 3. Automatic masking validation"),
        checks,
        mo.md(
            f"**Passed: {(checks['Result'] == 'PASS').sum()}"
            f" / {len(checks)} checks**"
        ),
    ])
    return (normalize,)


@app.cell
def _(engines, mo, pd):
    row_results = []
    for role_user in [
        "PII_ADMIN_USER", "MARKETING_USER", "SUPPORT_USER"
    ]:
        for backend in ["Snowflake", "Spark"]:
            query = (
                "SELECT country, COUNT(*) AS row_count "
                "FROM {db}.SILVER.CUSTOMERS_CURRENT "
                "GROUP BY country ORDER BY country"
            )
            if backend == "Snowflake":
                counts = engines.snowflake_df_as(
                    query.format(db="LAKEHOUSE"), role_user
                )
            else:
                counts = engines.spark_df(query, role_user)
            counts.columns = counts.columns.str.lower()
            counts["user"] = role_user
            counts["engine"] = backend
            row_results.append(counts)

    access = pd.concat(row_results, ignore_index=True)
    mo.vstack([
        mo.md("""
        ## 4. Row access policy

        MARKETING is included in `all_rows_roles`.
        It can see customers from all countries, but
        personal information remains masked.

        SUPPORT remains restricted to PL and NL.
        """),
        access,
    ])


@app.cell
def _(mask, mo, normalize, pd, read_rows, specs):
    support_results = []
    for table_name in specs:
        for backend_name in ["Snowflake", "Spark"]:
            support = read_rows(
                table_name, "SUPPORT_USER", backend_name
            )

            from tbd_lakehouse.lab import engines as eng

            key, fields, country = specs[table_name]
            cols = ", ".join([key, *fields, country])
            ids = ", ".join(
                "'" + str(v).replace("'", "''") + "'"
                for v in support.index
            )

            if not ids:
                support_results.append({
                    "Engine": backend_name,
                    "Table": table_name,
                    "Column": "Rows",
                    "Result": "FAIL",
                })
                continue

            sql = (
                f"SELECT {cols} FROM {{db}}.SILVER.{table_name} "
                f"WHERE {key} IN ({ids}) ORDER BY {key}"
            )

            if backend_name == "Snowflake":
                source = eng.snowflake_df_as(
                    sql.format(db="LAKEHOUSE"), "PII_ADMIN_USER"
                )
            else:
                source = eng.spark_df(sql, "PII_ADMIN_USER")

            source.columns = source.columns.str.lower()
            source = source.set_index(key).sort_index()

            for col, pii in fields.items():
                expected_support = [
                    normalize(mask(v, pii, "SUPPORT"), pii)
                    for v in source[col]
                ]
                observed_support = [
                    normalize(v, pii) for v in support[col]
                ]
                ok = (
                    source.index.equals(support.index)
                    and expected_support == observed_support
                )
                support_results.append({
                    "Engine": backend_name,
                    "Table": table_name,
                    "Column": col,
                    "Result": "PASS" if ok else "FAIL",
                })

    mo.vstack([
        mo.md("## 5. SUPPORT regression checks"),
        pd.DataFrame(support_results),
    ])


@app.cell
def _(engines, mo):
    duck_results = []
    for protected_table in [
        "CUSTOMERS_CURRENT", "ORDERS_LATEST"
    ]:
        try:
            engines.duckdb_df(
                f"SELECT * FROM {{db}}.SILVER.{protected_table} LIMIT 1",
                "MARKETING_USER",
            )
            duck_results.append(
                mo.md(f"**{protected_table}: FAIL — read succeeded**")
            )
        except Exception as exc:
            duck_results.append(mo.md(
                f"**{protected_table}: read refused**\n\n"
                f"Error: `{str(exc)[:400]}`"
            ))

    mo.vstack([
        mo.md("""
        ## 6. DuckDB and Horizon

        DuckDB does not support the server-side scan planning
        required for these protected tables. The actual error
        must confirm that access is refused for this reason.

        Direct access to raw GCS files must also be restricted
        through bucket IAM.
        """),
        *duck_results,
    ])


if __name__ == "__main__":
    app.run()
