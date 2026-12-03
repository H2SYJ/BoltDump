"""Isolated native TLS-only endpoint. No installation of roots into Windows."""

import http.client
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def output(*args):
    return subprocess.check_output(args, text=True).strip()


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                    '-days', '1', '-subj', '/CN=localhost', '-addext', 'subjectAltName=IP:127.0.0.1',
                    '-keyout', str(root/'server.key'), '-out', str(root/'server.crt')],
                   stderr=subprocess.DEVNULL, check=True)
    (root/'tls.xml').write_text('''<clickhouse><tcp_port_secure>9440</tcp_port_secure>
    <openSSL><server replace="replace"><certificateFile>/fixture/server.crt</certificateFile>
    <privateKeyFile>/fixture/server.key</privateKeyFile><verificationMode>none</verificationMode>
    </server></openSSL></clickhouse>''')
    password = secrets.token_hex(16)
    cid = output('docker', 'run', '--rm', '-d', '-p', '127.0.0.1::9440',
                 '-v', f'{root}:/fixture:ro', '-v', f'{root / "tls.xml"}:/etc/clickhouse-server/config.d/tls.xml:ro',
                 '-e', 'CLICKHOUSE_PASSWORD='+password, 'clickhouse/clickhouse-server:25.3-alpine')
    try:
        endpoint = output('docker', 'port', cid, '9440/tcp')
        with subprocess.Popen([str(Path(sys.argv[1]).resolve()), '--no-browser'],
                              env={**os.environ, 'APPDATA':tmp}, stderr=subprocess.PIPE, text=True) as app:
            try:
                port = int(re.search(r'http://127\.0\.0\.1:(\d+)', app.stderr.readline()).group(1))
                address = f'http://127.0.0.1:{port}'
                def tables(verify):
                    body = {'url':'clickhouse://'+endpoint,'database':'system','username':'default',
                            'password':password,'tls':True,'verify':verify,'profileId':''}
                    conn = http.client.HTTPConnection('127.0.0.1',port,timeout=20)
                    try:
                        conn.request('POST','/api/tables',json.dumps(body),{'Origin':address,'Content-Type':'application/json'})
                        res = conn.getresponse()
                        return res.status, json.load(res)
                    finally:
                        conn.close()
                for _ in range(40):
                    status, body = tables(False)
                    if status == 200 and 'tables' in body:
                        break
                    time.sleep(.5)
                else:
                    raise AssertionError('TLS-only endpoint not ready: '+str(body))
                status, body = tables(True)
                assert status == 400 and '无法验证服务器身份，连接已停止' in body['error']
                print('PASS: native TLS-only query; strict validation rejects untrusted certificate without fallback')
            finally:
                app.kill()
    finally:
        output('docker','rm','-f',cid)
