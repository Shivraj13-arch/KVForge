import concurrent.futures
import pathlib
import socket
import subprocess
import sys
import tempfile
import time
import unittest

BIN = sys.argv.pop(1)

class Server:
    def __init__(self, *args):
        self.p = subprocess.Popen([BIN, '--port', '0', *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        ready = self.p.stdout.readline()
        if not ready.startswith('READY '):
            raise RuntimeError(self.p.communicate(timeout=3))
        self.port = int(ready.split()[1].split(':')[-1])
    def client(self):
        return Client(self.port)
    def close(self, crash=False):
        if self.p.poll() is None:
            self.p.kill() if crash else self.p.terminate()
        self.p.communicate(timeout=5)
        if not crash and self.p.returncode != 0:
            raise RuntimeError(f'server exit {self.p.returncode}')

class Client:
    def __init__(self, port):
        self.s = socket.create_connection(('127.0.0.1', port), timeout=5)
        self.f = self.s.makefile('rb')
    def cmd(self, line):
        self.s.sendall((line+'\n').encode())
        return self.f.readline().decode().rstrip('\r\n')
    def __enter__(self): return self
    def __exit__(self, *_): self.f.close(); self.s.close()

class Integration(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.wal = pathlib.Path(self.tmp.name)/'test.wal'
        self.server = None
    def start(self, *args):
        self.server = Server('--wal', str(self.wal), *args)
        return self.server
    def stop(self, crash=False):
        if self.server:
            self.server.close(crash); self.server=None
    def tearDown(self): self.stop(); self.tmp.cleanup()
    def test_protocol_and_validation(self):
        with self.start().client() as c:
            self.assertEqual(c.cmd('PING'), '+PONG')
            self.assertEqual(c.cmd('SET x 42'), '+OK')
            self.assertEqual(c.cmd('GET x'), '+VALUE 42')
            self.assertEqual(c.cmd('PTTL x'), ':-1')
            self.assertEqual(c.cmd('DEL x'), ':1')
            self.assertEqual(c.cmd('GET x'), '$NULL')
            self.assertTrue(c.cmd('SET x 1 PX -2').startswith('-ERR'))
            self.assertTrue(c.cmd('INVALID').startswith('-ERR'))
            self.assertEqual(c.cmd('QUIT'), '+BYE')
    def test_tcp_fragmentation_and_pipeline(self):
        with self.start().client() as c:
            c.s.sendall(b'SE'); c.s.sendall(b'T a 1\r\nGET a\nPING\n')
            self.assertEqual([c.f.readline() for _ in range(3)], [b'+OK\n', b'+VALUE 1\n', b'+PONG\n'])
    def test_lru_and_expiry(self):
        with self.start('--max-keys','2').client() as c:
            c.cmd('SET a 1'); c.cmd('SET b 2'); c.cmd('GET a'); c.cmd('SET c 3')
            self.assertEqual(c.cmd('GET b'), '$NULL')
            c.cmd('SET c 4 PX 40'); time.sleep(.12)
            self.assertEqual(c.cmd('GET c'), '$NULL')
            self.assertIn('evictions=1', c.cmd('STATS'))
    def test_crash_recovery_and_torn_tail(self):
        with self.start('--max-keys','2').client() as c:
            c.cmd('SET a 1'); c.cmd('SET b 2'); c.cmd('GET a'); c.cmd('SET c 3')
            c.cmd('DEL a'); c.cmd('SET short v PX 50')
        self.stop(crash=True)
        with self.wal.open('ab') as f: f.write(b'123 partial')
        time.sleep(.1)
        with self.start('--max-keys','2').client() as c:
            for k in ('a','b','short'): self.assertEqual(c.cmd('GET '+k), '$NULL')
            self.assertEqual(c.cmd('GET c'), '+VALUE 3')
            self.assertEqual(c.cmd('SET next 5'), '+OK')
        self.stop()
        with self.start('--max-keys','2').client() as c: self.assertEqual(c.cmd('GET next'), '+VALUE 5')
    def test_concurrent_clients(self):
        srv = self.start('--threads','8','--volatile')
        def worker(i):
            with srv.client() as c:
                for j in range(100):
                    k=f'{i}:{j}'; self.assertEqual(c.cmd(f'SET {k} {j}'), '+OK'); self.assertEqual(c.cmd(f'GET {k}'), f'+VALUE {j}')
        with concurrent.futures.ThreadPoolExecutor(8) as ex: list(ex.map(worker,range(8)))
        with srv.client() as c: self.assertIn('keys=800',c.cmd('STATS'))
    def test_sharded_concurrent_and_ttl(self):
        srv = self.start('--threads','8','--volatile','--shards','16')
        def worker(i):
            with srv.client() as c:
                for j in range(100):
                    k=f'shard:{i}:{j}'
                    self.assertEqual(c.cmd(f'SET {k} {j}'), '+OK')
                    self.assertEqual(c.cmd(f'GET {k}'), f'+VALUE {j}')
        with concurrent.futures.ThreadPoolExecutor(8) as ex:
            list(ex.map(worker,range(8)))
        with srv.client() as c:
            self.assertIn('keys=800', c.cmd('STATS'))
            self.assertEqual(c.cmd('SET expiring x PX 40'), '+OK')
            time.sleep(.12)
            self.assertEqual(c.cmd('GET expiring'), '$NULL')
            self.assertEqual(c.cmd('DEL shard:0:0'), ':1')
            self.assertEqual(c.cmd('GET shard:0:0'), '$NULL')

    def test_sharded_capacity_and_wal_guard(self):
        with self.start('--volatile','--shards','4','--max-keys','8').client() as c:
            for i in range(100): self.assertEqual(c.cmd(f'SET k{i} v'), '+OK')
            stats=dict(x.split('=') for x in c.cmd('STATS').split()[1:])
            self.assertLessEqual(int(stats['keys']),8)
            self.assertGreater(int(stats['evictions']),0)
        self.stop()
        p=subprocess.run([BIN,'--port','0','--wal',str(self.wal),'--shards','4'],capture_output=True,text=True,timeout=5)
        self.assertNotEqual(p.returncode,0)
        self.assertIn('require --volatile',p.stderr)
        self.assertFalse(self.wal.exists())

    def test_compaction_recovery(self):
        with self.start('--max-keys','4').client() as c:
            for i in range(120): self.assertEqual(c.cmd(f'SET a {i}'), '+OK')
            c.cmd('SET gone x'); c.cmd('DEL gone')
            c.cmd('SET b v'); c.cmd('SET ttl v PX 10000'); c.cmd('GET a')
            before=self.wal.stat().st_size
            result=c.cmd('COMPACT'); self.assertTrue(result.startswith('+COMPACT '),result)
            self.assertLess(self.wal.stat().st_size,before/10)
            self.assertEqual(c.cmd('GET a'), '+VALUE 119')
            c.cmd('SET next v')
        self.stop(crash=True)
        with self.start('--max-keys','4').client() as c:
            for k,v in [('a','119'),('b','v'),('ttl','v'),('next','v')]:
                self.assertEqual(c.cmd('GET '+k), '+VALUE '+v)
            self.assertEqual(c.cmd('GET gone'), '$NULL')
            self.assertGreater(int(c.cmd('PTTL ttl')[1:]),0)
            self.assertLessEqual(int(c.cmd('PTTL ttl')[1:]),10000)
            self.assertEqual(c.cmd('DEL b'), ':1')
        self.stop(crash=True)
        with self.start('--max-keys','4').client() as c: self.assertEqual(c.cmd('GET b'), '$NULL')

    def test_compaction_volatile_guard(self):
        with self.start('--volatile','--shards','16').client() as c:
            self.assertTrue(c.cmd('COMPACT').startswith('-ERR'))
            self.assertEqual(c.cmd('SET a v'), '+OK')
        self.assertFalse(self.wal.exists())

    def test_corrupt_complete_record_refused(self):
        self.wal.write_bytes(b'123 S 61 62 0 -\n')
        p=subprocess.run([BIN,'--port','0','--wal',str(self.wal)],capture_output=True,text=True,timeout=5)
        self.assertNotEqual(p.returncode,0);self.assertIn('checksum mismatch',p.stderr)

if __name__ == '__main__': unittest.main(verbosity=2)
