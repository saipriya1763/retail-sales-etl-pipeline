import os, json, sqlite3, subprocess, sys

def test_end_to_end_pipeline_and_recovery():
    result = subprocess.run(
        [sys.executable, "src/etl_pipeline.py", "--batch-date", "2026_12_15", "--simulate-failure", "--max-retries", "2"],
        capture_output=True, text=True
    )
    assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
    dq_path = "logs/dq_report_2026_12_15.json"
    assert os.path.exists(dq_path)
    with open(dq_path, "r", encoding="utf-8") as f:
        dq = json.load(f)
    assert dq["tables"]["sales"]["raw_count"] == 8
    assert dq["tables"]["sales"]["valid_count"] == 4
    assert dq["tables"]["sales"]["quarantined_count"] == 4

    conn = sqlite3.connect("data/gold/snowflake_local_sim.db")
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM FACT_SALES")
    assert cur.fetchone()[0] == 4
    conn.close()
