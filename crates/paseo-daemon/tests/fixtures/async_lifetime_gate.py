# Inserted only in the temporary offline peer by async_lifetime_tests.rs.
def audit_gate(text):
    import socket
    if text == "audit:tree":
        rd, wr = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(rd)
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            signal.alarm(25)
            os.write(wr, b"R")
            os.close(wr)
            signal.pause()
            os._exit(1)
        os.close(wr)
        assert os.read(rd, 1) == b"R"
        os.close(rd)
        log("descendant", pid=pid)
    with socket.socket(socket.AF_UNIX) as gate:
        gate.settimeout(20)
        gate.connect(str(Path(log_path).with_name("gate")))
        gate.sendall((text + "\n").encode())
        if gate.recv(1) != b"G":
            sys.exit(17)
