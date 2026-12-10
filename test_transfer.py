"""Exercise the shipped client and server over loopback in temporary folders."""

from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from prt_packet import FLAG_DATA, FLAG_FIN, FLAG_SYN, MAX_PAYLOAD_SIZE
from prt_socket import PRTSocket


ROOT = Path(__file__).resolve().parent


class TransferTests(unittest.TestCase):
    def check_transfers(self, loss, sizes):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.bind(("127.0.0.1", 0))
                port = str(probe.getsockname()[1])
            with (work / "server.log").open("wb") as log:
                server = subprocess.Popen(
                    [sys.executable, "-u", ROOT / "server.py", port, str(loss)],
                    cwd=work, stdout=log, stderr=subprocess.STDOUT,
                )
                try:
                    for index, size in enumerate(sizes):
                        visitor = work / str(index)
                        visitor.mkdir()
                        client = subprocess.run(
                            [sys.executable, ROOT / "client.py", "127.0.0.1", port, str(size), str(loss)],
                            cwd=visitor, capture_output=True, text=True, timeout=50,
                        )
                        self.assertEqual(client.returncode, 0, client.stdout + client.stderr)
                        deadline = time.monotonic() + 3
                        while not list(work.glob("received_file_*.dat")) and time.monotonic() < deadline:
                            time.sleep(0.02)
                        received, = work.glob("received_file_*.dat")
                        sent, = visitor.glob("test_file_*.dat")
                        self.assertEqual(received.read_bytes(), sent.read_bytes())
                        self.assertEqual(sent.stat().st_size, int(size * 1024 * 1024))
                        received.unlink()
                finally:
                    server.terminate()
                    server.wait(timeout=5)

    def test_sequential_clients_and_empty_file(self):
        self.check_transfers(0, [0, 0.1, 1])

    def test_control_and_final_data_retries(self):
        receiver = PRTSocket()
        sender = PRTSocket()
        receiver.bind(("127.0.0.1", 0))
        receiver.listen()
        payload = b"x" * MAX_PAYLOAD_SIZE + b"tail"
        dropped = set()
        transmit = sender._send_packet

        def lose_once(packet):
            for flag in (FLAG_SYN, FLAG_DATA, FLAG_FIN):
                if packet.has_flag(flag) and flag not in dropped:
                    if flag == FLAG_DATA and packet.payload != b"tail":
                        continue
                    dropped.add(flag)
                    return
            transmit(packet)

        try:
            with patch.object(sender, "_send_packet", side_effect=lose_once):
                sender.connect(receiver.udp_socket.getsockname())
                conn = receiver.accept()
                sender.send(payload)
                sender.close()
            self.assertEqual(dropped, {FLAG_SYN, FLAG_DATA, FLAG_FIN})
            self.assertGreater(sender.stats["retransmissions"], 0)
            self.assertEqual(conn.recv(7), payload[:7])
            self.assertEqual(conn.recv(), payload[7:])
            self.assertEqual(conn.recv(), b"")
        finally:
            if sender.running:
                sender.close()
            receiver.close()

    def test_loss_on_both_endpoints(self):
        self.check_transfers(0.1, [0.1])


if __name__ == "__main__":
    unittest.main()
