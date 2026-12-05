#!/usr/bin/env python3
"""Test client for nfsd.  Usage: python3 test_nfsd.py   (starts its own nfsd)"""
import os, socket, subprocess, sys, tempfile, threading, time

PORT = 15877
failures = 0

class Conn:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT))
        self.s.settimeout(5)
        self.buf = b""
    def send(self, data):
        self.s.sendall(data if isinstance(data, bytes) else data.encode())
    def _need(self, n):
        while len(self.buf) < n:
            d = self.s.recv(65536)
            if not d: raise EOFError
            self.buf += d
    def _field(self):
        while b"|" not in self.buf:
            d = self.s.recv(65536)
            if not d: raise EOFError
            self.buf += d
        f, self.buf = self.buf.split(b"|", 1)
        return f
    def recv(self):
        code = self._field().decode()
        if code == "OK": return ("OK",)
        if code == "ER": return ("ER", self._field().decode())
        if code == "TX":
            n = int(self._field()); self._need(n + 1)
            body, self.buf = self.buf[:n], self.buf[n:]
            assert self.buf[:1] == b"|", "TX missing trailing bar"
            self.buf = self.buf[1:]
            return ("TX", body)
        raise AssertionError("bad reply " + code)
    def rt(self, msg):
        self.send(msg); return self.recv()
    def closed(self):
        try: return self.s.recv(1) == b""
        except socket.timeout: return False

def check(name, got, want):
    global failures
    ok = got == want
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f"  got={got!r} want={want!r}"))
    if not ok: failures += 1

def main():
    d = tempfile.mkdtemp()
    open(os.path.join(d, "existing"), "w").write("0123456789")
    p = subprocess.Popen(["./nfsd", str(PORT), d])
    time.sleep(0.5)
    try:
        a, b = Conn(), Conn()
        # basic write / read
        check("open W", a.rt("OP|W|1|foo|"), ("OK",))
        check("write", a.rt("WR|1|6|hello!|"), ("OK",))
        check("write w/ bar inside data", a.rt("WR|1|3|a|b|"), ("OK",))
        check("read on write fd", a.rt("RE|1|5|"), ("ER", "12"))
        check("close", a.rt("CL|1|"), ("OK",))
        check("close again", a.rt("CL|1|"), ("ER", "12"))
        check("file contents", open(os.path.join(d, "foo"), "rb").read(), b"hello!a|b")
        check("open R", a.rt("OP|R|002|foo|"), ("OK",))
        check("read 4", a.rt("RE|2|4|"), ("TX", b"hell"))
        check("read rest (more than avail)", a.rt("RE|2|100|"), ("TX", b"o!a|b"))
        check("read at EOF", a.send("RE|2|5|") or a.recv(), ("TX", b""))
        check("write on read fd", a.rt("WR|2|1|x|"), ("ER", "12"))
        check("read unknown fd", a.rt("RE|9|1|"), ("ER", "12"))
        check("dup fd", a.rt("OP|R|2|existing|"), ("ER", "01"))
        check("open missing", a.rt("OP|R|3|nope|"), ("ER", "11"))
        # sharing rules
        check("b read-open while a reads", b.rt("OP|R|1|foo|"), ("OK",))
        check("b write-open while readers", b.rt("OP|W|2|foo|"), ("ER", "13"))
        # listing
        lst = a.rt("LI|")[1].decode().splitlines()
        check("list", sorted(lst), sorted(["r foo", "- existing"]))
        a.rt("CL|2|"); b.rt("CL|1|")
        check("a writes", a.rt("OP|W|1|foo|"), ("OK",))
        check("b read-open while writer", b.rt("OP|R|1|foo|"), ("ER", "14"))
        check("b write-open while writer", b.rt("OP|W|1|foo|"), ("ER", "14"))
        check("list shows w", "w foo" in a.rt("LI|")[1].decode().splitlines(), True)
        check("truncate on open W: size 0", os.path.getsize(os.path.join(d, "foo")), 0)
        # release on disconnect
        a.s.close(); time.sleep(0.3)
        check("writer released after disconnect", b.rt("OP|R|1|foo|"), ("OK",))
        b.rt("CL|1|")
        # pipelining + fragmentation
        c = Conn()
        c.send("OP|W|1|pipe|WR|1|3|abc|WR|1|3|def|CL|1|OP|R|1|pipe|RE|1|10|")
        got = [c.recv() for _ in range(6)]
        check("pipelined", got, [("OK",)]*4 + [("OK",), ("TX", b"abcdef")][1:] if False else
              [("OK",), ("OK",), ("OK",), ("OK",), ("OK",), ("TX", b"abcdef")])
        c.rt("CL|1|")
        msg = b"OP|W|7|frag|WR|7|5|he|lo|CL|7|OP|R|7|frag|RE|7|9|"
        for i in range(len(msg)):
            c.send(msg[i:i+1]); time.sleep(0.002)
        got = [c.recv() for _ in range(5)]
        check("byte-at-a-time", got[-1], ("TX", b"he|lo"))
        c.rt("CL|7|")
        # large payload (bigger than internal buffer)
        big = os.urandom(300000).replace(b"\x00", b"x")
        c.rt("OP|W|1|big|")
        c.send(b"WR|1|%d|" % len(big) + big + b"|")
        check("big write", c.recv(), ("OK",))
        c.rt("CL|1|"); c.rt("OP|R|1|big|")
        c.send("RE|1|%d|" % len(big))
        check("big read", c.recv(), ("TX", big))
        c.rt("CL|1|")
        # bad WR terminator
        c.rt("OP|W|1|bad|")
        check("WR missing bar", c.rt("WR|1|3|abcd|"), ("ER", "01"))
        check("still usable after bad WR", c.rt("WR|1|2|ok|"), ("OK",))
        c.rt("CL|1|")
        # many files per connection
        for i in range(20): assert c.rt(f"OP|R|{i}|existing|") == ("OK",)
        check("many open files", c.rt("RE|19|3|"), ("TX", b"012"))
        # garbage closes the connection
        g = Conn(); g.send("ZZ|")
        check("garbage -> ER 01", g.recv(), ("ER", "01"))
        check("garbage -> closed", g.closed(), True)
        # concurrency: only one of N writers wins
        results = []
        def w():
            x = Conn(); results.append(x.rt("OP|W|1|race|")); time.sleep(0.5)
        ts = [threading.Thread(target=w) for _ in range(20)]
        [t.start() for t in ts]; [t.join() for t in ts]
        check("exactly one writer wins", sum(r == ("OK",) for r in results), 1)
        # slow client must not block others
        slow = Conn(); slow.send("WR|1|1")
        check("others unaffected by slow client", Conn().rt("LI|")[0], "TX")
    finally:
        p.terminate()
    print("\n%d failure(s)" % failures)
    sys.exit(1 if failures else 0)

main()
