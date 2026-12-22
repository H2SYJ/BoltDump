"""Windows smoke test. Requires a built exe and the ClickHouse Docker image."""

import hashlib
import http.client
import json
import os
import pathlib
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.parse


def local_http(url, data=None, headers=None):
    endpoint = urllib.parse.urlsplit(url)
    if endpoint.scheme != "http" or endpoint.hostname != "127.0.0.1":
        raise ValueError("test endpoints must be loopback HTTP")
    conn = http.client.HTTPConnection(endpoint.hostname, endpoint.port, timeout=60)
    try:
        path = endpoint.path or "/"
        if endpoint.query:
            path += "?" + endpoint.query
        conn.request("POST" if data is not None else "GET", path, data, headers or {})
        response = conn.getresponse()
        body = response.read()
        if response.status >= 400:
            raise AssertionError(body.decode())
        return body
    finally:
        conn.close()


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


password = secrets.token_hex(16)
container = docker(
    "run",
    "-d",
    "--rm",
    "-p",
    "127.0.0.1::8123", "-p", "127.0.0.1::9000",
    "-e",
    "CLICKHOUSE_PASSWORD=" + password,
    "-e", "TZ=Asia/Shanghai",
    "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",  # disposable row-policy fixture
    "clickhouse/clickhouse-server:22.8-alpine" if "--legacy" in sys.argv[2:] else "clickhouse/clickhouse-server:25.3-alpine",
)
try:
    url = "http://" + docker("port", container, "8123/tcp")

    endpoint = "clickhouse://" + docker("port",container,"9000/tcp") if "--native" in sys.argv[2:] else url

    def sql(query, **params):
        return (
            local_http(
                url
                + "/?"
                + urllib.parse.urlencode(
                    {"query": query, **{"param_" + k: v for k, v in params.items()}}
                ),
                data=b"",
                headers={"X-ClickHouse-User": "default", "X-ClickHouse-Key": password},
            )
            .decode()
            .strip()
        )

    for _ in range(60):
        try:
            sql("SELECT 1")
            break
        except OSError:
            time.sleep(0.5)
    sql(
        "CREATE TABLE default.events (id UInt64, day DateTime) ENGINE=MergeTree ORDER BY id"
    )
    sql(
        "INSERT INTO default.events VALUES (1,'2024-01-01 10:00:00'),(2,'2024-01-02 10:00:00')"
    )
    sql("CREATE TABLE default.other AS default.events")
    sql("INSERT INTO default.other SELECT * FROM default.events")
    sql("CREATE DATABASE non_atomic ENGINE=Memory")
    sql("CREATE DATABASE target ENGINE=Atomic")
    sql("CREATE DATABASE filtered")
    with tempfile.TemporaryDirectory() as tmp:
        proc = subprocess.Popen(
            [os.path.abspath(sys.argv[1]), "--no-browser"],
            stderr=subprocess.PIPE,
            text=True,
            env={**os.environ, "APPDATA": tmp},
        )
        try:
            address = re.search(r"http://\S+", proc.stderr.readline()).group()

            def api(route, body=None):
                return json.loads(
                    local_http(
                        address + "/api/" + route,
                        data=None if body is None else json.dumps(body).encode(),
                        headers={"Origin": address, "Content-Type": "application/json"},
                    )
                )

            assert b"dashboard.js" in local_http(address)
            api(
                "config",
                {
                    "clickhouse": {
                        "url": endpoint,
                        "username": "default",
                        "password": password,
                    },
                    "destination": tmp,
                },
            )
            assert (
                password not in (pathlib.Path(tmp) / "BoltDump/config.json").read_text(encoding="utf-8")
            )
            initial = api("config")
            assert (initial["exportFormat"], initial["compression"]) == ("native", "zstd")

            def set_export(fmt, compression):
                return api("config", {"exportOnly": True, "exportFormat": fmt, "compression": compression,
                                      "nativeConfirmed": fmt == "native" and compression == "none"})

            # The older regression cases below inspect JSONL text and partial files directly.
            set_export("jsonl", "none")
            if "--formats" in sys.argv[2:]:
                for fmt in ("jsonl", "native"):
                    for compression in ("none", "zstd"):
                        ext = "." + fmt + (".zst" if compression == "zstd" else "")
                        for split in (False, True):
                            set_export(fmt, compression)
                            target = f"restore_{fmt}_{compression}_{int(split)}"
                            sql(f"CREATE DATABASE {target} ENGINE=Atomic")
                            request = {"database": "default", "tables": ["events"], "nativeConfirmed": True,
                                       "exportFormat": "bad-override", "compression": "bad-override"}
                            if split:
                                request["dateRange"] = {"column": "day", "from": "2023-12-31T00:00:00Z",
                                                        "to": "2024-01-04T00:00:00Z"}
                            m = api("backups", request)
                            assert m["status"] == "completed", m.get("error")
                            assert (m["exportFormat"], m["compression"], m["fileExtension"]) == (fmt, compression, ext)
                            root = pathlib.Path(tmp) / "backups" / m["id"]
                            table = m["tables"][0]
                            assert table["rows"] == 2 and not list(root.rglob("*.part"))
                            for unit in table["dateFiles"] if split else [table]:
                                path = root / unit["file" if split else "dataFile"]
                                data = path.read_bytes()
                                assert path.name.endswith(ext) and unit["bytes"] == len(data)
                                assert unit["sha256"] == hashlib.sha256(data).hexdigest()
                            if fmt == "jsonl":
                                set_export("native", "zstd")
                            else:
                                set_export("jsonl", "none")
                            result = api("restores", {"backupPath": str(root), "targetDatabase": target})
                            assert result["status"] == "completed", result.get("error")
                            query = "SELECT id, toUnixTimestamp(day) FROM {}.events ORDER BY id"
                            assert sql(query.format(target)) == sql(query.format("default"))
                            print("PASS", ext, "days" if split else "whole")
                sys.exit(0)
            req = {"database": "default", "tables": ["events", "other"]}
            for target, expected in [("target", "1,2"), ("filtered", "2")]:
                if target == "filtered":
                    # The restart fixture below edits a legacy single-file checkpoint.
                    req["split"] = {"enabled": False}
                    req["dateRange"] = {
                        "column": "day",
                        "from": "2024-01-02T00:00:00Z",
                        "to": "2024-01-03T00:00:00Z",
                    }
                start = time.perf_counter()
                m = api("backups", req)
                duration = time.perf_counter() - start
                size = sum(t["bytes"] for t in m["tables"])
                print(
                    "backup",
                    target,
                    size,
                    "bytes",
                    round(duration, 3),
                    "s",
                    round(size / duration),
                    "B/s",
                )
                restore = {
                    "backupPath": str(pathlib.Path(tmp) / "backups" / m["id"]),
                    "targetDatabase": target,
                }
                if target == "target":
                    for db, message in [
                        ("missing_db", "does not exist"),
                        ("non_atomic", "has engine Memory"),
                    ]:
                        try:
                            api("restores", {**restore, "targetDatabase": db})
                        except AssertionError as e:
                            assert message in str(e), str(e)
                        else:
                            raise AssertionError(f"accepted unsupported target {db}")
                        assert (
                            sql(
                                "SELECT count() FROM system.tables WHERE database={db:String}",
                                db=db,
                            )
                            == "0"
                        )
                    assert (
                        sql(
                            "SELECT count() FROM system.databases WHERE name='missing_db'"
                        )
                        == "0"
                    )
                start = time.perf_counter()
                r = api("restores", restore)
                duration = time.perf_counter() - start
                assert r["status"] == "completed"
                n = len(expected.split(","))
                assert all(row["targetRows"] == row["backupRows"] == str(n) for row in r["tables"])
                saved = next(task for task in api("history")["restores"] if task["id"] == r["id"])
                assert saved["tables"] == r["tables"]
                print(
                    "restore",
                    target,
                    size,
                    "bytes",
                    round(duration, 3),
                    "s",
                    round(size / duration),
                    "B/s",
                )
                for table in req["tables"]:
                    assert (
                        sql(
                            "SELECT arrayStringConcat(arraySort(groupArray(id)),',') FROM {db:Identifier}.{t:Identifier}",
                            db=target,
                            t=table,
                        )
                        == expected
                    )
                sql("DROP TABLE " + target + ".other")
                sql("INSERT INTO {db:Identifier}.events VALUES (99,'2024-02-01 00:00:00')", db=target)
                stopped = api("restores", restore)
                assert stopped["status"] == "preflight"
                conflict = next(row for row in stopped["tables"] if row["name"] == "events")
                assert (conflict["backupRows"], conflict["targetRows"]) == (str(n), str(n + 1))
                assert sql("EXISTS TABLE " + target + ".other") == "0"
                restore["policy"] = "skip"
                r = api("restores", restore)
                assert r["skipped"] == ["events"] and r["restored"] == ["other"]
                assert sql(
                    "SELECT count() FROM {db:Identifier}.events", db=target
                ) == str(n + 1)
            # Simulate restart at the rename/checkpoint boundary. UUID, not the
            # presence of a same-name table, must identify our prior commit.
            taskfile = pathlib.Path(tmp) / "restores" / r["id"] / "task.json"
            task = json.loads(taskfile.read_text(encoding="utf-8"))
            task["status"] = "running"
            task["tables"][1]["status"] = "in_progress"
            task["restored"] = []
            taskfile.write_text(json.dumps(task))
            resumed = api(
                "resume",
                {"kind": "restore", "id": r["id"], "path": restore["backupPath"]},
            )
            assert (
                resumed["restored"] == ["other"]
                and sql("SELECT count() FROM filtered.other") == "1"
            )
            # One committed file and one partial file; committed table must not be read from source again.
            manifest_file = pathlib.Path(restore["backupPath"]) / "manifest.json"
            m["status"] = "running"
            m["tables"][1]["status"] = "in_progress"
            manifest_file.write_text(json.dumps(m))
            # Same endpoint, different visible rows. Neither another saved profile
            # nor editing the original profile's account may change this checkpoint.
            sql("CREATE USER limited IDENTIFIED BY 'test-only'")
            sql("GRANT SELECT ON default.* TO limited")
            sql("CREATE ROW POLICY limited_other ON default.other FOR SELECT USING id=1 TO limited")
            sql("CREATE ROW POLICY original_other ON default.other FOR SELECT USING 1 TO default")
            assert sql("SELECT count() FROM default.other") == "2"
            assert local_http(url + "/?query=SELECT%20id%20FROM%20default.other", b"", {
                "X-ClickHouse-User": "limited", "X-ClickHouse-Key": "test-only"}).strip() == b"1"
            original = api("config")
            orig_id = original["active"]
            limited = {"url": endpoint, "username": "limited", "password": "test-only"}
            api("profile", {"action":"save", "name":"limited", "connection":limited})
            checkpoint = manifest_file.parent
            (checkpoint / "tables" / "other.jsonl").unlink()
            (checkpoint / "tables" / "other.jsonl.part").write_bytes(b"unfinished row")
            def snapshot():
                return {p.relative_to(checkpoint): p.read_bytes() for p in checkpoint.rglob('*') if p.is_file()}
            def must_refuse(reason):
                before = snapshot()
                try:
                    api("resume", {"kind":"backup", "id":m["id"]})
                except AssertionError as e:
                    assert reason in str(e), str(e)
                else:
                    raise AssertionError("unsafe backup continuation accepted")
                assert snapshot() == before
            must_refuse("不是备份的原连接")
            name = next(p["name"] for p in original["profiles"] if p["id"] == orig_id)
            api("profile", {"action":"save", "id":orig_id, "name":name, "connection":limited})
            must_refuse("不是备份的原连接")
            api("profile", {"action":"save", "id":orig_id, "name":name, "connection":{**original["clickhouse"], "password":password}})
            manifest_file.write_text(json.dumps({k:v for k,v in m.items() if k != "origin"}))
            must_refuse("清单缺少原连接身份")
            manifest_file.write_text(json.dumps(m))
            sql("DROP TABLE default.events")
            try:
                api("restores", restore)
            except AssertionError as e:
                assert "incomplete" in str(e)
            else:
                raise AssertionError("incomplete backup accepted")
            assert (
                api("resume", {"kind": "backup", "id": m["id"]})["status"]
                == "completed"
            )
            assert [json.loads(line)["id"] for line in (checkpoint / "tables" / "other.jsonl").read_text().splitlines()] in (["2"], [2])
            print("PASS resume: different profile/account and legacy manifest rejected unchanged; original visible row restored")
            assert len(api("history")["backups"]) == 2

            # APP-19: stored zone-less DateTime64 values use the server's
            # wall clock, but backup ranges and day files use session days.
            sql("CREATE DATABASE zoneless_restore")
            sql("CREATE TABLE default.zoneless (id UInt8, day DateTime64(3)) ENGINE=MergeTree ORDER BY id")
            sql(
                "INSERT INTO default.zoneless SELECT toUInt8(n + 1), "
                "toDateTime64(ts, 3, 'UTC') FROM (SELECT arrayJoin(arrayZip("
                "range(9), ['2018-11-03 02:59:59.999','2018-11-03 03:00:00',"
                "'2018-11-04 02:59:59.999','2018-11-04 03:00:00',"
                "'2018-11-04 04:00:00','2018-11-05 01:59:59.999',"
                "'2018-11-05 02:00:00','2018-11-06 01:59:59.999',"
                "'2018-11-06 02:00:00'])) AS row, row.1 AS n, row.2 AS ts)"
            )
            assert sql(
                "SELECT timeZone(), timezoneOf(day) FROM default.zoneless LIMIT 1 "
                "SETTINGS session_timezone='America/Sao_Paulo'"
            ) == "America/Sao_Paulo\tAsia/Shanghai"
            api("config", {"clickhouse": {
                "url": endpoint, "username": "default", "password": password,
                "params": [{"key": "session_timezone", "value": "America/Sao_Paulo"}],
            }, "destination": tmp})
            request = {
                "database": "default", "tables": ["zoneless"],
                "dateRange": {"column": "day", "from": "2018-11-03T00:00:00Z", "to": "2018-11-06T00:00:00Z"},
                "split": {"enabled": True, "sliceHours": 24, "concurrency": 1},
            }
            zoneless = api("backups", request)
            assert zoneless["status"] == "completed", zoneless
            root = pathlib.Path(tmp) / "backups" / zoneless["id"]
            got = {}
            for file in zoneless["tables"][0]["dateFiles"]:
                ids = [int(json.loads(line)["id"]) for line in (root / file["file"]).read_text().splitlines()]
                assert len(ids) == file["rows"]
                got.setdefault(file["date"], []).extend(ids)
            assert {day: sorted(ids) for day, ids in got.items()} == {
                "2018-11-03": [2, 3], "2018-11-04": [4, 5, 6], "2018-11-05": [7, 8],
            }, got
            dates = {"from": "2018-11-04T00:00:00Z", "to": "2018-11-05T00:00:00Z"}
            restored = api("restores", {"backupPath": str(root), "targetDatabase": "zoneless_restore", "dates": dates})
            assert restored["status"] == "completed", restored
            assert restored["tables"][0]["restoredDates"] == ["2018-11-04"], restored
            got_rows = sql("SELECT id, toUnixTimestamp64Milli(day) FROM zoneless_restore.zoneless ORDER BY id")
            expected_rows = sql("SELECT id, toUnixTimestamp64Milli(day) FROM default.zoneless WHERE id IN (4,5,6) ORDER BY id")
            assert got_rows == expected_rows, (got_rows, expected_rows)
            whole = api("backups", {**request, "split": {"enabled": False}})
            assert whole["status"] == "completed", whole
            whole_path = pathlib.Path(tmp) / "backups" / whole["id"] / whole["tables"][0]["dataFile"]
            assert sorted(int(json.loads(line)["id"]) for line in whole_path.read_text().splitlines()) == list(range(2, 9))
            print("PASS session vs server timezone: 7 rows by day, selected-day restore, and unsplit export")
            sql("DROP TABLE default.zoneless")

            # Use only the disposable loopback ClickHouse, never a production address.
            sql("CREATE DATABASE profiles_test")
            sql("CREATE TABLE profiles_test.unique_table (id UInt8) ENGINE=Memory")
            for db, names in [("profiles_test", ["unique_table"]), ("default", ["other"])]:
                dsn = f"clickhouse://default:{password}@{docker('port', container, '9000/tcp')}/{db}"
                cfg = api("profile", {"action":"save", "name":db, "remember":db=="profiles_test", "connection":{"url":dsn}})
                assert cfg["clickhouse"]["url"].startswith("clickhouse://")
                assert api("tables", cfg["clickhouse"]) == names
            assert password not in (pathlib.Path(tmp) / "BoltDump/config.json").read_text(encoding="utf-8")
            logs = list((pathlib.Path(tmp) / "BoltDump/logs").glob("boltdump-*.log"))
            assert logs
            assert all(password not in log.read_text(encoding="utf-8") for log in logs)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
finally:
    docker("rm", "-f", container)
