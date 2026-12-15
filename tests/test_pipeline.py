import json, sqlite3, subprocess, sys

def test_end_to_end_pipeline_and_multi_batch_recovery():
    r1 = subprocess.run([sys.executable, 'src/etl_pipeline.py', '--batch-date', '2026_12_15', '--simulate-failure', '--max-retries', '2'], capture_output=True, text=True)
    assert r1.returncode == 0, f'Batch 1 failed: {r1.stderr}'
    r2 = subprocess.run([sys.executable, 'src/etl_pipeline.py', '--batch-date', '2026_12_16', '--max-retries', '2'], capture_output=True, text=True)
    assert r2.returncode == 0, f'Batch 2 failed: {r2.stderr}'
    with open('logs/dq_report_2026_12_15.json', 'r', encoding='utf-8') as f:
        dq1 = json.load(f)
    assert dq1['tables']['sales']['valid_count'] == 4
    assert dq1['tables']['sales']['quarantined_count'] == 4
    with open('logs/dq_report_2026_12_16.json', 'r', encoding='utf-8') as f:
        dq2 = json.load(f)
    assert dq2['tables']['sales']['valid_count'] == 2
    assert dq2['tables']['sales']['quarantined_count'] == 1
    conn = sqlite3.connect('data/gold/snowflake_local_sim.db')
    cur = conn.cursor()
    cur.execute('SELECT COUNT(*) FROM FACT_SALES')
    assert cur.fetchone()[0] == 6
    conn.close()

