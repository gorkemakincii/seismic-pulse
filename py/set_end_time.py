"""Live koşunun experiment_runs satırına end_time yazar (spec §7: başlangıç ve bitiş zamanı).

Live job satırı gönderim anında yazar (job sürekli bir akış; bitişi bilmez). scripts/stop-live.sh job'u savepoint ile
durdurduktan sonra bu araçla aynı Parquet dosyasını end_time dolu olarak yeniden yazar (diğer kolonlar ve şema aynen).

    python py/set_end_time.py RUN_ID ISO_UTC          # ör. 2026-12-05T09:44:21Z
"""
import datetime as dt
import os
import subprocess
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

NN = "seismic-namenode-1"
ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}


def main(run, iso):
    hdfs = f"/seismic/bounded/experiment_runs/{run}.parquet"
    end = dt.datetime.fromisoformat(iso.replace("Z", "+00:00"))
    with tempfile.TemporaryDirectory() as d:
        local = os.path.join(d, f"{run}.parquet")
        data = subprocess.run(["docker", "exec", NN, "hdfs", "dfs", "-cat", hdfs], capture_output=True, check=True,
                              env=ENV).stdout
        open(local, "wb").write(data)
        t = pq.read_table(local)
        if t.num_rows != 1 or t.column("run_id")[0].as_py() != run:
            sys.exit(f"beklenmeyen içerik: {hdfs}")
        start = t.column("start_time")[0].as_py()
        if end <= start:
            sys.exit(f"end_time {end} ≤ start_time {start}")
        i = t.schema.get_field_index("end_time")
        t = t.set_column(i, t.schema.field(i), pa.array([end], type=t.schema.field(i).type))
        pq.write_table(t, local)
        subprocess.run(["docker", "cp", local, f"{NN}:/tmp/{run}.parquet"], check=True, capture_output=True, env=ENV)
        subprocess.run(["docker", "exec", NN, "hdfs", "dfs", "-put", "-f", f"/tmp/{run}.parquet", hdfs], check=True,
                       capture_output=True, env=ENV)
        subprocess.run(["docker", "exec", NN, "rm", "-f", f"/tmp/{run}.parquet"], capture_output=True, env=ENV)
    print(f"experiment_runs {run}: end_time = {end.isoformat()} (start {start.isoformat()})")


if __name__ == "__main__":
    main(*sys.argv[1:3])
