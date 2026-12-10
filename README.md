# Reliable transport over UDP

George and Raman built this file-transfer protocol for CMPT 371 in November 2025. The client generates a file, sends it over UDP, and prints its hash. The server writes the bytes it receives and prints its own hash so you can compare the two.

Each packet carries a sequence number and checksum. The receiver accepts data in order and acknowledges the next sequence number it expects. When the oldest outstanding packet times out, the sender retransmits the unacknowledged window and reduces its congestion window to one packet.

## Try a transfer

You need Python 3. The protocol and tests use the standard library. In one terminal, start the server from the repository directory.

```sh
python server.py 9999 0
```

In a second terminal, run the client from the same directory.

```sh
python client.py 127.0.0.1 9999 0.1 0
```

The client generates a 0.1 MiB file. Compare the MD5 printed by the client with the MD5 printed by the server. The server writes a file named for the client's source port and listens for the next transfer. Press Ctrl+C to stop it. The final argument on each command is the simulated outgoing packet-loss probability. Set both to 0.1 to try 10% loss at each endpoint.

## Run the tests

```sh
python -m unittest -v
```

The tests compare the sent and received files byte for byte on loopback. They cover an empty file, multiple clients in sequence, a 1 MiB file, and random loss at both ends. A separate test drops the first SYN, the final data packet, and the first FIN to check recovery at each stage.

## Recorded transfers

The two statistics files in [results](results/) came from the original submission. On the 0.1 MiB run the sender recorded 8 timeouts and 54 retransmissions. On the 1 MiB run it recorded 83 timeouts and 455 retransmissions. A timeout can trigger a retransmission of several packets. The chart uses the window updates recorded by the sender.

![Congestion window in packets versus elapsed time for the two submitted transfers](results/congestion-window.png)

## About this copy

The first commit contains the four submitted Python files and the original statistics. The portfolio revision adds tests, waits for data acknowledgments before reporting success, retries connection setup and teardown, and lets the server accept another transfer. The original team comments are preserved. The course report, desktop screenshots, and raw captures are omitted.

The demo handles one client at a time. Its 16-bit sequence numbers limit the size of a single transfer. The client generates sample data and the server listens on all IPv4 interfaces.
