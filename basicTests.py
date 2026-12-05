#!/usr/bin/env python3
"""One basic test per message type and per error code.  Run from P4/ after make:
       python3 test_basic.py
Starts its own nfsd on port 15878 with a temporary directory."""
import os, socket, subprocess, sys, tempfile, time

PORT = 15878
fails = 0

class Conn:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT)); self.s.settimeout(5); self.buf = b""
    def _field(self):
        while b"|" not in self.buf:
            d = self.s.recv(4096)
            if not d: raise EOFError
            self.buf += d
        f, self.buf = self.buf.split(b"|", 1); return f
    def _bytes(self, n):
        while len(self.buf) < n:
            d = self.s.recv(4096)
            if not d: raise EOFError
            self.buf += d
        b, self.buf = self.buf[:n], self.buf[n:]; return b
    def rt(self, msg):
        """send one message, return raw reply text (framing-aware)"""
        self.s.sendall(msg.encode())
        code = self._field().decode()
        if code == "OK": return "OK|"
        if code == "ER": return "ER|" + self._field().decode() + "|"
        if code == "TX":
            n = int(self._field()); body = self._bytes(n); self._bytes(1)
            return "TX|%d|%s|" % (n, body.decode())
        return "??" + code

def t(name, got, want):
    global fails
    ok = got == want
    print(("PASS  " if ok else "FAIL  ") + name + ("" if ok else "\n      got  %r\n      want %r" % (got, want)))
    fails += not ok

d = tempfile.mkdtemp()
os.mkdir(os.path.join(d, "adir"))
open(os.path.join(d, "old"), "w").write("0123456789")
srv = subprocess.Popen(["./nfsd", str(PORT), d]); time.sleep(0.5)
try:
    a, b = Conn(), Conn()

    print("--- message types ---")
    t("OP W   -> OK (creates file)",        a.rt("OP|W|1|new|"),        "OK|") #Opens and creates a file called new
    t("WR     -> OK",                       a.rt("WR|1|5|hello|"),      "OK|") #Writes hello to new
    t("CL     -> OK",                       a.rt("CL|1|"),              "OK|") #Closes open file at file descriptor 1
    t("OP R   -> OK",                       a.rt("OP|R|1|new|"),        "OK|") #Opens new again, this time to read
    t("RE     -> TX with data",             a.rt("RE|1|3|"),            "TX|3|hel|") #Reads the first 3 characters of the file connected to fd 1
    t("RE past end of data -> remainder",   a.rt("RE|1|99|"),           "TX|2|lo|") #Reads the rest of the fle
    t("RE at EOF -> TX|0||",                a.rt("RE|1|5|"),            "TX|0||") #Makes sure we don't read past eof
    t("LI     -> TX listing",               a.rt("LI|") in ("TX|12|r new\n- old\n|", "TX|12|- old\nr new\n|"), True) #Lists 
    a.rt("CL|1|") #Closes open file
    t("OP W truncates existing file",       a.rt("OP|W|1|old|"),        "OK|") #Opens and creates new file called old
    t("  ...file now empty",                os.path.getsize(os.path.join(d, "old")), 0)
    a.rt("CL|1|") #Closes ts again
    t("leading zeros in fd/length",         a.rt("OP|W|007|z|"), "OK|") #Opens and creates file called z
    t("  ...WR with zero-padded length",    a.rt("WR|0007|0002|hi|"),   "OK|") #Writes hi to z
    a.rt("CL|7|")

    print("--- error codes ---")
    t("ER 00 unknown error: never sent by nfsd (only on malloc failure)", True, True)
    t("ER 01 bad mode letter",              a.rt("OP|X|1|new|"),        "ER|01|") #Improper message
    t("ER 01 fd already in use",            (a.rt("OP|R|1|new|"), a.rt("OP|R|1|new|"))[1], "ER|01|")
    a.rt("CL|1|")
    t("ER 01 non-numeric fd",               a.rt("CL|abc|"),            "ER|01|")
    t("ER 01 WR not ending in bar",         (a.rt("OP|W|1|new|"), a.rt("WR|1|2|abc|"))[1], "ER|01|")
    a.rt("CL|1|")
    t("ER 10 file-related error (opening a directory)", a.rt("OP|R|1|adir|"), "ER|10|")
    t("ER 11 file not found",               a.rt("OP|R|1|nonexistent|"),    "ER|11|") #File not found
    t("ER 12 CL on unopened fd",            a.rt("CL|42|"),             "ER|12|")
    t("ER 12 RE on unopened fd",            a.rt("RE|42|1|"),           "ER|12|") #Try to do shit with an unopened file descriptor
    t("ER 12 WR on unopened fd",            a.rt("WR|42|1|x|"),         "ER|12|")
    a.rt("OP|R|1|new|")
    t("ER 12 WR on fd open for reading",    a.rt("WR|1|1|x|"),          "ER|12|")
    t("ER 13 open W while another reads",   b.rt("OP|W|1|new|"),        "ER|13|")
    a.rt("CL|1|"); a.rt("OP|W|1|new|")
    t("ER 14 open R while another writes",  b.rt("OP|R|1|new|"),        "ER|14|")
    t("ER 14 open W while another writes",  b.rt("OP|W|1|new|"),        "ER|14|")
    t("ER 12 RE on fd open for writing",    a.rt("RE|1|1|"),            "ER|12|")
    a.rt("CL|1|")
    t("ER 01 unknown message type (then closes)", Conn().rt("ZZ|"),     "ER|01|")
finally:
    srv.terminate()
print("\n%d failure(s)" % fails)
sys.exit(1 if fails else 0)